# SPDX-License-Identifier: LGPL-3.0-only
"""Regression tests for the shutdown-only V2 adapter."""

import ast
from concurrent.futures import ThreadPoolExecutor
import gc
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import patch
from weakref import WeakSet, ref

from fixtures_guard import (
    ADDON, DB, OFFLINE, RID, UID, Conflict, ConnectionState, Cursor, Socket,
    Store, ThreadedServer, bus, environment, load_adapter, service,
)


adapter, core, shutdown = load_adapter()


class GuardTests(unittest.TestCase):
    def setUp(self):
        self.server = ThreadedServer()
        self.enterContext(patch.object(service, "server", self.server))
        self.enterContext(patch.object(bus, "_websocket_instances", WeakSet()))
        self.event = self.server.stop_event
        self.event.set()
        self.db = Store()
        self.socket = Socket()

    def close(self, cr=None, *, uid=UID, su=True, ids=(RID,), values=None, dirty=False,
              parent_error=False, hook=None):
        cr = cr or Cursor(self.db)
        env = environment(cr, uid, su)
        if dirty:
            field = type("Field", (), {"model_name": "mail.presence"})
            env.transaction.field_dirty[field] = {RID}
        record = adapter.MailPresence(env, ids)
        ws = adapter.IrWebsocket()
        ws.env = environment(cr, uid, False)
        cookies = object()
        calls = []

        def parent(received):
            calls.append(received)
            self.assertIs(received, cookies)
            self.assertTrue(record.write(OFFLINE.copy() if values is None else values))
            if hook:
                hook()
            if parent_error:
                raise ValueError("parent error")
            return "parent result"

        ws.parent = parent
        self.assertEqual(ws._on_websocket_closed(cookies), "parent result")
        self.assertEqual(calls, [cookies])
        self.assertIsNone(core.close_event(cr, uid))
        return cr

    def test_repeated_uncertain_closes_preserve_online_and_away(self):
        for status in ("online", "away"):
            with self.subTest(status=status):
                self.db = Store(status=status)
                original = self.db.row
                server = ThreadedServer()
                server.stop_event.set()
                with patch.object(service, "server", server):
                    pending = [self.close() for _ in range(3)]
                    with patch.object(bus, "_websocket_instances", None), \
                            self.assertLogs(adapter._logger, level="WARNING") as logs:
                        for cr in pending:
                            cr.commit()
                    self.assertEqual(len(logs.records), len(pending))
                    for item in logs.records:
                        self.assertIn("reason=registry_unavailable", item.getMessage())
                    self.assertEqual(self.db.row, original)
                    self.assertFalse(any(cr.writes or cr.postrollback for cr in pending))
                    self.assertFalse(self.db.commits)
                    # No reservation or replay. A new, clear close can still win.
                    self.close().commit()
                    self.assertEqual(self.db.commits, [DB])

    def test_no_uncertainty_warning_outside_shutdown(self):
        self.event.clear()
        with patch.object(bus, "_websocket_instances", None), \
                self.assertNoLogs(adapter._logger, level="WARNING"):
            cr = self.close()
            cr.commit()
        self.assertEqual(cr.reads, 0)
        self.assertEqual(cr.writes, [((RID,), OFFLINE)])

    def test_manifest_stays_disabled(self):
        manifest = ast.literal_eval((ADDON / "__manifest__.py").read_text(encoding="utf-8"))
        self.assertIs(manifest["installable"], False)
        self.assertIs(manifest["auto_install"], False)
        self.assertEqual(set(manifest["depends"]), {"bus", "mail"})
        self.assertEqual(manifest["license"], "LGPL-3")

    def test_regular_close_is_native_even_if_bus_flag_is_set(self):
        self.event.clear()
        with patch.object(bus, "_stopping", threading.Event(), create=True):
            bus._stopping.set()
            cr = self.close()
        self.assertEqual(cr.writes, [((RID,), OFFLINE)])
        self.assertEqual(cr.reads, 0)
        self.assertFalse(cr.precommit or cr.postcommit or cr.postrollback)

    def test_no_server_wrong_type_or_missing_event(self):
        no_event = ThreadedServer()
        del no_event.stop_event
        for other in (None, SimpleNamespace(stop_event=self.event), no_event):
            with self.subTest(server=other), patch.object(service, "server", other):
                cr = self.close()
                self.assertEqual(len(cr.writes), 1)
                self.assertEqual(cr.reads, 0)

    def test_close_after_bus_flag_clears(self):
        with patch.object(bus, "_stopping", threading.Event(), create=True):
            cr = self.close()
            cr.commit()
        self.assertEqual(self.db.commits, [DB])
        self.assertGreater(cr.reads, 0)

    def test_unrelated_or_unprivileged_writes_pass_through(self):
        for opts in (
            dict(su=False), dict(uid=None), dict(uid=UID + 1), dict(ids=()),
            dict(ids=(RID, RID + 1)), dict(dirty=True),
            dict(values={"status": "online"}), dict(values={"status": "away"}),
            dict(values={"status": "offline", "last_poll": object()}),
        ):
            with self.subTest(options=opts):
                cr = self.close(**opts)
                self.assertEqual(len(cr.writes), 1)
                self.assertFalse(cr.precommit or cr.postcommit or cr.postrollback)
        for row in (None, (None, UID, "online", "1", "(0,1)"),
                    (UID, None, "extension_status", "1", "(0,1)")):
            cr = Cursor(self.db)
            cr.row = row
            self.close(cr)
            self.assertEqual(len(cr.writes), 1)
            self.assertFalse(cr.precommit or cr.postcommit or cr.postrollback)

    def test_close_scope_cannot_leak_or_be_set_by_context(self):
        env = environment(Cursor(self.db))
        env.context = {"cit_presence_shutdown": True}
        record = adapter.MailPresence(env, (RID,))
        record.write(OFFLINE)
        with core.closing(Cursor(self.db), UID, self.event):
            record.write(OFFLINE)
        with core.closing(env.cr, UID + 1, self.event):
            record.write(OFFLINE)
        self.assertEqual(len(env.cr.writes), 3)
        self.assertEqual(env.cr.reads, 0)
        cr = Cursor(self.db)
        with self.assertRaisesRegex(ValueError, "parent error"):
            self.close(cr, parent_error=True)
        self.assertIsNone(core.close_event(cr, UID))
        cr.rollback()
        self.assertFalse(cr.writes or cr.precommit or cr.postcommit)

    def test_nested_callbacks_restore_scope(self):
        outer, nested = Cursor(self.db), Cursor(self.db)
        with core.closing(outer, UID, self.event):
            self.close(nested)
            self.assertIs(core.close_event(outer, UID), self.event)
            self.assertIsNone(core.close_event(nested, UID))
        nested.rollback()
        self.assertIsNone(core.close_event(outer, UID))

    def test_sockets_from_other_databases_and_users_are_independent(self):
        peers = [Socket(db="elsewhere", state=ConnectionState.OPEN),
                 Socket(uid=UID + 1, state=ConnectionState.OPEN)]
        self.close().commit()
        self.assertEqual(self.db.commits, [DB])
        self.assertTrue(all(peer.state is ConnectionState.OPEN for peer in peers))

    def test_running_and_closing_peers_defer_until_the_last_disconnect(self):
        peer = Socket(state=ConnectionState.OPEN)
        for state in (ConnectionState.OPEN, ConnectionState.CLOSING):
            peer.state = state
            self.close().commit()
            self.assertEqual(self.db.commits, [])
        peer.state = ConnectionState.CLOSED
        self.close().commit()
        self.assertEqual(self.db.commits, [DB])

    def test_shutdown_claims_do_not_leak_across_server_instances(self):
        def old_stop():
            old = ThreadedServer()
            old.stop_event.set()
            with patch.object(service, "server", old):
                self.close().commit()
            return ref(old.stop_event)

        previous = old_stop()
        gc.collect()
        self.assertIsNone(previous())
        self.db = Store()
        self.close().commit()
        self.assertEqual(self.db.commits, [DB])

    def test_duplicates_in_parallel_take_one_slot_per_stop(self):
        for count in (2, 3, 4):
            with self.subTest(count=count):
                server = ThreadedServer()
                server.stop_event.set()
                db = Store()
                sockets = [Socket() for _ in range(count)]
                barrier = threading.Barrier(count, timeout=5)

                def finish(socket):
                    cr = self.close(Cursor(db))
                    barrier.wait()
                    cr.commit()
                    return len(cr.writes)

                with patch.object(service, "server", server), ThreadPoolExecutor(count) as pool:
                    writes = list(pool.map(finish, sockets))
                self.assertEqual(sum(writes), 1)
                self.assertEqual(db.commits, [DB])

    def test_winner_covers_flush_without_blocking_others(self):
        ready, release = threading.Event(), threading.Event()

        def wait_before_commit(_cr):
            ready.set()
            if not release.wait(5):
                raise TimeoutError("test synchronization failed")

        first, next_close = self.close(), self.close()
        first.on_flush = wait_before_commit
        others = [Socket(db="elsewhere"), Socket(uid=UID + 1)]
        with ThreadPoolExecutor(2) as pool:
            worker = pool.submit(first.commit)
            try:
                self.assertTrue(ready.wait(5))
                pool.submit(next_close.commit).result(timeout=5)
                self.assertFalse(next_close.writes)
                db2 = Store()
                db3 = Store(uid=UID + 1)
                self.close(Cursor(db2, db=others[0]._db)).commit()
                self.close(Cursor(db3), uid=others[1]._session.uid).commit()
                self.assertEqual(db2.commits, ["elsewhere"])
                self.assertEqual(db3.commits, [DB])
            finally:
                release.set()
            worker.result(timeout=5)
        self.assertEqual(self.db.commits, [DB])

    def test_duplicate_after_success_cannot_overwrite_reconnect(self):
        self.close().commit()
        self.db.row = (UID, None, "online", "9", "(0,9)")
        self.close().commit()
        self.assertEqual(self.db.row[2], "online")
        self.assertEqual(self.db.commits, [DB])

    def test_reconnect_between_two_old_callbacks_in_both_orders(self):
        for reverse in (False, True):
            with self.subTest(reverse=reverse):
                self.db = Store()
                server = ThreadedServer()
                server.stop_event.set()
                with patch.object(service, "server", server):
                    a = self.close()
                    self.db.row = (UID, None, "online", "10", "(0,10)")
                    b = self.close()
                    for cr in ((b, a) if reverse else (a, b)):
                        cr.commit()
                self.assertEqual(self.db.commits, [])
                self.assertEqual(self.db.row[2], "online")

    def test_open_peer_appears_just_before_flush(self):
        cr = self.close()
        peer = Socket(state=ConnectionState.OPEN)
        cr.commit()
        self.assertFalse(self.db.commits)
        self.assertIs(peer.state, ConnectionState.OPEN)

    def test_later_snapshot_detects_same_second_refresh(self):
        for version in (("4", "(0,1)"), ("1", "(0,4)")):
            with self.subTest(version=version):
                self.db = Store()
                server = ThreadedServer()
                server.stop_event.set()
                with patch.object(service, "server", server):
                    peer = Socket(state=ConnectionState.CLOSING)
                    self.close().commit()
                    self.db.row = (UID, None, "online", *version)
                    peer.state = ConnectionState.CLOSED
                    self.close().commit()
                    self.assertFalse(self.db.commits)

    def test_own_pending_change_or_deletion_is_not_overwritten(self):
        for row in (None, (UID + 1, None, "online", "1", "(0,1)"),
                    (UID, None, "away", "4", "(0,1)")):
            with self.subTest(row=row):
                cr = self.close()
                cr.row = row
                cr.commit()
                self.assertFalse(cr.writes)

    def test_rollback_before_flush_discards_offline(self):
        discarded = self.close()
        discarded.rollback()
        self.assertFalse(discarded.writes or discarded.precommit or discarded.postcommit)
        self.close().commit()
        self.assertEqual(self.db.commits, [DB])

    def test_rollback_after_claim_releases_it_but_does_not_retry(self):
        def fail(_cr):
            raise Conflict("native failure")

        cr = self.close()
        cr.on_flush = fail
        with self.assertRaisesRegex(Conflict, "native failure"):
            cr.commit()
        self.assertFalse(self.db.commits)
        self.assertEqual(len(cr.writes), 1)
        self.close().commit()
        self.assertEqual(self.db.commits, [DB])

    def test_unseen_external_commit_remains_a_visible_database_conflict(self):
        cr = self.close()
        self.db.row = (UID, None, "online", "7", "(0,7)")
        with self.assertRaisesRegex(Conflict, "stale transaction"):
            cr.commit()
        self.assertFalse(self.db.commits)
        self.assertEqual(self.db.row[2], "online")
        self.close().commit()
        self.assertFalse(self.db.commits)

    def test_error_after_native_commit_does_not_replay_offline(self):
        def fail():
            raise ConnectionError("notification failed")

        cr = self.close()
        cr.postcommit.add(fail)
        with self.assertRaisesRegex(ConnectionError, "notification failed"):
            cr.commit()
        self.assertEqual(self.db.commits, [DB])
        self.assertEqual(len(cr.writes), 1)

    def test_no_extra_connection_or_postcommit_work(self):
        cr = self.close()
        self.assertEqual(len(cr.precommit), 1)
        self.assertFalse(cr.writes or cr.postcommit)
        cr.commit()
        self.assertFalse(cr.postcommit)
        self.assertEqual(self.db.commits, [DB])
        tree = ast.parse((ADDON / "models.py").read_text(encoding="utf-8"))
        attrs = {node.attr for node in ast.walk(tree) if isinstance(node, ast.Attribute)}
        self.assertFalse(attrs & {"cursor", "postcommit", "commit", "rollback", "sudo"})
        self.assertNotIn("acquire_cursor", (ADDON / "models.py").read_text(encoding="utf-8"))

    def test_away_can_be_closed_and_offline_is_idempotent(self):
        self.db = Store(status="away")
        self.close().commit()
        self.close().commit()
        self.assertEqual(self.db.commits, [DB])

    def test_normal_close_after_server_replacement_is_native(self):
        self.close().commit()
        with patch.object(service, "server", ThreadedServer()):
            cr = self.close()
            self.assertEqual(cr.reads, 0)
            self.assertEqual(len(cr.writes), 1)

    def test_native_bus_hooks_receive_one_transition(self):
        deliveries = []

        def native_write(cr):
            # The native bus can schedule its own work during precommit.
            cr.precommit.add(lambda: cr.postcommit.add(
                lambda: deliveries.append(self.db.row[2])
            ))

        first, second = self.close(), self.close()
        first.on_write = second.on_write = native_write
        first.commit()
        second.commit()
        self.assertEqual(deliveries, ["offline"])

    def test_native_write_error_releases_reservation(self):
        def fail(_cr):
            raise ValueError("native write failed")

        first = self.close()
        first.on_write = fail
        with self.assertRaisesRegex(ValueError, "native write failed"):
            first.commit()
        self.assertEqual(self.db.commits, [])
        self.close().commit()
        self.assertEqual(self.db.commits, [DB])

    def test_only_rollback_of_owner_can_release_its_slot(self):
        stamp = core.Revision(RID, *self.db.row)
        entry = core.observe(self.event, DB, stamp)
        owner = core.claim(entry)
        self.assertIsNotNone(owner)
        core.release(entry, object())
        self.assertIsNone(core.claim(entry))
        core.release(entry, owner)
        other = core.claim(entry)
        self.assertIsNotNone(other)
        core.release(entry, owner)
        self.assertIsNone(core.claim(entry))

    def test_uncertainty_logs_only_the_specific_reason_and_skips_write(self):
        class Mutating:
            def __iter__(self):
                raise RuntimeError("sensitive exception text")

        replacement = ThreadedServer()
        replacement.stop_event.set()
        cases = (
            (service, "server", replacement, "shutdown_context_changed"),
            (bus, "_websocket_instances", None, "registry_unavailable"),
            (bus, "_websocket_instances", Mutating(), "registry_snapshot_failed"),
            (bus, "_websocket_instances", (), "closed_socket_missing"),
            (bus, "_websocket_instances", [object()], "socket_metadata_unavailable"),
            (bus, "ConnectionState", None, "state_api_unavailable"),
            (self.socket, "state", object(), "unknown_socket_state"),
        )
        self.assertEqual({case[-1] for case in cases}, {r.value for r in shutdown.Uncertain})
        original = self.db.row
        for target, attr, value, reason in cases:
            with self.subTest(reason=reason):
                cr = self.close()
                with patch.object(target, attr, value), \
                        self.assertLogs(adapter._logger, level="WARNING") as logs:
                    cr.commit()
                self.assertEqual(
                    [(item.levelname, item.getMessage()) for item in logs.records],
                    [("WARNING", f"Preserving presence during shutdown (reason={reason})")],
                )
                self.assertFalse(cr.writes or cr.postcommit or cr.postrollback)
                self.assertEqual(self.db.row, original)
                self.assertFalse(self.db.commits)

    def test_registry_replaced_during_snapshot(self):
        class Replaced:
            def __iter__(inner):
                bus._websocket_instances = WeakSet()
                return iter([self.socket])

        with patch.object(bus, "_websocket_instances", Replaced()), \
                self.assertLogs(adapter._logger, level="WARNING") as logs:
            cr = self.close()
            cr.commit()
        self.assertIn("reason=registry_snapshot_failed", logs.records[0].getMessage())
        self.assertFalse(cr.writes or self.db.commits)

    def test_shutdown_ends_during_snapshot(self):
        class Interrupted:
            def __iter__(inner):
                self.event.clear()
                return iter([self.socket])

        with patch.object(bus, "_websocket_instances", Interrupted()), \
                self.assertLogs(adapter._logger, level="WARNING") as logs:
            cr = self.close()
            cr.commit()
        self.assertIn("reason=shutdown_context_changed", logs.records[0].getMessage())
        self.assertFalse(cr.writes or self.db.commits)

    def test_peer_must_match_both_database_and_user_to_establish_closed(self):
        peer = Socket(state=ConnectionState.CLOSING)
        unrelated = [Socket(db="elsewhere"), Socket(uid=UID + 1)]
        with patch.object(bus, "_websocket_instances", [peer, *unrelated]), \
                self.assertLogs(adapter._logger, level="WARNING") as logs:
            cr = self.close()
            cr.commit()
        self.assertIn("reason=closed_socket_missing", logs.records[0].getMessage())
        self.assertFalse(cr.writes or self.db.commits)

    def test_same_user_different_row_is_not_the_original_version(self):
        first = core.observe(self.event, DB, core.Revision(RID, *self.db.row))
        second = core.observe(self.event, DB, core.Revision(RID + 1, *self.db.row))
        self.assertIs(first, second)
        self.assertIsNone(core.claim(second))

    def test_already_offline_then_reconnected_skips_an_old_close(self):
        self.db = Store(status="offline")
        self.close().commit()
        self.db.row = (UID, None, "online", "9", "(0,9)")
        self.close().commit()
        self.assertEqual(self.db.row[2], "online")
        self.assertFalse(self.db.commits)

    def test_all_normal_writes_avoid_the_presence_registry(self):
        self.event.clear()
        with patch.object(shutdown, "peers", side_effect=AssertionError("unexpected scan")):
            for status in ("online", "away", "offline"):
                cr = self.close(values={"status": status})
                self.assertFalse(cr.precommit or cr.postcommit)
                self.assertEqual(cr.reads, 0)
                self.assertEqual(cr.writes, [((RID,), {"status": status})])


if __name__ == "__main__":
    unittest.main()
