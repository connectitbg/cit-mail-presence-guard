# SPDX-License-Identifier: LGPL-3.0-only
"""Synthetic tests of the real adapter with no Odoo import, DB, sockets or services."""

import ast
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
from types import SimpleNamespace
import sys
import threading
import unittest
from unittest.mock import patch


ADDON = Path(__file__).resolve().parents[1] / "cit_mail_presence_guard"
UID = 23
RID = 71
DB = "synthetic"
OFFLINE = {"status": "offline"}


class Conflict(Exception):
    """Stand-in for psycopg2.errors.SerializationFailure."""


class SQL:
    def __init__(self, query, table, row_id):
        if not query.startswith("SELECT ") or table != PresenceBase._table:
            raise AssertionError("Unexpected SQL")
        self.row_id = row_id

    @staticmethod
    def identifier(name):
        return name


class WebsocketBase:
    def _on_websocket_closed(self, cookies):
        return self.parent(cookies)


class PresenceBase:
    _name = "mail.presence"
    _table = "mail_presence"

    def __init__(self, env, ids=()):
        self.env = env
        self.ids = ids

    def __len__(self):
        return len(self.ids)

    @property
    def id(self):
        (row_id,) = self.ids
        return row_id

    def browse(self, row_id):
        return type(self)(self.env, (row_id,))

    def sudo(self):
        self.env.su = True
        return self

    def write(self, values):
        self.env.cr.writes.append((self.ids, values.copy()))
        return True


def environment(cr, uid, context):
    class Environment:
        def __getitem__(self, name):
            assert name == "mail.presence"
            return adapter.MailPresence(self)

    env = Environment()
    env.cr, env.uid, env.su = cr, uid, False
    env.transaction = SimpleNamespace(field_dirty={})
    return env


def load_adapter():
    # Bind local fakes only while importing the disabled addon.
    fake = {
        "psycopg2.errors": SimpleNamespace(SerializationFailure=Conflict),
        "odoo": SimpleNamespace(
            models=SimpleNamespace(AbstractModel=WebsocketBase, Model=PresenceBase),
            api=SimpleNamespace(Environment=environment),
        ),
        "odoo.tools": SimpleNamespace(SQL=SQL),
        "odoo.http.retrying": SimpleNamespace(MAX_TRIES_ON_CONCURRENCY_FAILURE=3),
        "odoo.addons.bus.tools.misc": SimpleNamespace(acquire_cursor=None),
    }
    spec = spec_from_file_location("guard_under_test", ADDON / "__init__.py")
    package = module_from_spec(spec)
    fake[spec.name] = package
    with patch.dict(sys.modules, fake):
        spec.loader.exec_module(package)
        return package.models, package.coordination


adapter, core = load_adapter()


class Callbacks(list):
    add = list.append

    def run(self):
        while self:
            self.pop(0)()


class Cursor:
    def __init__(self, row, db=DB):
        self.dbname = db
        self.row = row
        self.writes = []
        self.postcommit = Callbacks()

    def execute(self, query):
        assert query.row_id == RID

    def fetchone(self):
        return self.row


class Store:
    def __init__(self):
        self.reset()

    def reset(self):
        self.row = (UID, None, "online", "1", "(0,1)")
        self.opened = 0
        self.commits = []
        self.on_exit = lambda cr: None

    @contextmanager
    def transaction(self, dbname):
        assert dbname == DB
        cr = Cursor(self.row)
        self.opened += 1
        yield cr
        self.on_exit(cr)
        if cr.writes:
            assert cr.writes == [((RID,), OFFLINE)]
            self.row = (UID, None, "offline", "2", "(0,2)")
            self.commits.extend(cr.writes)
        cr.postcommit.run()


class GuardTests(unittest.TestCase):
    def setUp(self):
        self.db = Store()
        self.enterContext(patch.object(adapter, "acquire_cursor", self.db.transaction))
        self.ws = adapter.IrWebsocket()
        self.ws.env = environment(Cursor(self.db.row), UID, {})

    def close(self, cr, *, uid=UID, su=True, ids=(RID,), values=None, dirty=False):
        env = environment(cr, uid, {})
        env.su = su
        if dirty:
            field = type("Field", (), {"model_name": PresenceBase._name})
            env.transaction.field_dirty[field] = {RID}
        record = adapter.MailPresence(env, ids)
        ws = adapter.IrWebsocket()
        ws.env = env
        cookies = object()

        def parent(received):
            self.assertIs(received, cookies)
            self.assertTrue(record.write(OFFLINE.copy() if values is None else values))
            return "parent result"

        ws.parent = parent
        self.assertEqual(ws._on_websocket_closed(cookies), "parent result")
        return cr

    def pending(self):
        cr = self.close(Cursor(self.db.row))
        self.assertEqual(cr.writes, [])
        self.assertEqual(len(cr.postcommit), 1)
        return cr.postcommit

    def test_manifest_stays_disabled(self):
        manifest = ast.literal_eval((ADDON / "__manifest__.py").read_text(encoding="utf-8"))
        self.assertIs(manifest["installable"], False)
        self.assertIs(manifest["auto_install"], False)
        self.assertEqual(set(manifest["depends"]), {"bus", "mail"})
        self.assertEqual(manifest["license"], "LGPL-3")

    def test_commit_and_rollback(self):
        discarded = self.pending()
        discarded.clear()
        discarded.run()
        self.assertEqual(self.db.opened, 0)
        self.pending().run()
        self.assertEqual(len(self.db.commits), 1)
        self.assertEqual(self.db.row[2], "offline")
        cr = self.close(Cursor(self.db.row))
        self.assertFalse(cr.writes or cr.postcommit)

    def test_duplicate_closes_use_one_native_write(self):
        for count in (2, 3, 4):
            with self.subTest(count=count):
                self.db.reset()
                pending = [self.pending() for _ in range(count)]
                barrier = threading.Barrier(count, timeout=5)

                def finish(callbacks):
                    barrier.wait()
                    callbacks.run()

                with ThreadPoolExecutor(max_workers=count) as pool:
                    list(pool.map(finish, pending))
                self.assertEqual(len(self.db.commits), 1)

    def test_same_row_gate_covers_commit_and_is_not_global(self):
        first, second = self.pending(), self.pending()
        ready, release = threading.Event(), threading.Event()

        def wait_before_commit(cr):
            ready.set()
            self.assertTrue(release.wait(5))

        self.db.on_exit = wait_before_commit
        with ThreadPoolExecutor(max_workers=2) as pool:
            worker = pool.submit(first.run)
            try:
                self.assertTrue(ready.wait(5))
                self.assertFalse(core._gate((DB, RID)).acquire(blocking=False))
                for other in (("elsewhere", RID), (DB, RID + 1)):
                    gate = core._gate(other)
                    self.assertTrue(gate.acquire(blocking=False))
                    gate.release()
                follower = pool.submit(second.run)
            finally:
                release.set()
            worker.result(timeout=5)
            follower.result(timeout=5)
        self.assertEqual(len(self.db.commits), 1)

    def test_newer_activity_deleted_row_or_reassignment(self):
        for new_row in (
            (UID, None, "online", "3", "(0,1)"),
            (UID, None, "online", "1", "(0,3)"),
            (UID, None, "away", "3", "(0,3)"),
            (UID + 1, None, "online", "1", "(0,1)"),
            None,
        ):
            with self.subTest(row=new_row):
                self.db.reset()
                callbacks = self.pending()
                self.db.row = new_row
                callbacks.run()
                self.assertEqual(self.db.row, new_row)
                self.assertEqual(self.db.commits, [])

    def test_no_interception_of_unrelated_writes(self):
        for opts in (
            dict(su=False), dict(uid=None), dict(uid=UID + 1),
            dict(ids=()), dict(ids=(RID, RID + 1)), dict(dirty=True),
            dict(values={"status": "online"}), dict(values={"status": "away"}),
            dict(values={"status": "offline", "last_poll": object()}),
        ):
            with self.subTest(options=opts):
                cr = self.close(Cursor(self.db.row), **opts)
                self.assertEqual(len(cr.writes), 1)
                self.assertFalse(cr.postcommit)
        for row in (None, (None, UID, "online", "1", "(0,1)"),
                    (UID, None, "extension_status", "1", "(0,1)")):
            cr = self.close(Cursor(row))
            self.assertEqual(len(cr.writes), 1)
            self.assertFalse(cr.postcommit)

    def test_close_scope_cannot_leak_or_be_set_by_context(self):
        env = self.ws.env
        env.su = True
        env.context = {"cit_presence_close": True}
        record = adapter.MailPresence(env, (RID,))
        record.write(OFFLINE)
        with core.closing(Cursor(self.db.row), UID):
            record.write(OFFLINE)
        with core.closing(env.cr, UID + 1):
            record.write(OFFLINE)
        self.assertEqual(len(env.cr.writes), 3)
        self.assertFalse(env.cr.postcommit)

        def fail(_cookies):
            self.assertTrue(core.in_close(env.cr, UID))
            raise ValueError("parent error")

        self.ws.parent = fail
        with self.assertRaisesRegex(ValueError, "parent error"):
            self.ws._on_websocket_closed({})
        self.assertFalse(core.in_close(env.cr, UID))

    def test_conflict_at_flush_rechecks_snapshot(self):
        def new_activity(cr):
            if self.db.opened == 1:
                self.db.row = (UID, None, "online", "4", "(0,4)")
                raise Conflict()

        self.db.on_exit = new_activity
        self.pending().run()
        self.assertEqual(self.db.opened, 2)
        self.assertEqual(self.db.commits, [])

    def test_transient_failure_then_success(self):
        def transient(cr):
            if self.db.opened == 1:
                raise Conflict()

        self.db.on_exit = transient
        self.pending().run()
        self.assertEqual(self.db.opened, 2)
        self.assertEqual(len(self.db.commits), 1)

    def test_exhaustion_and_unexpected_errors_propagate(self):
        for error, attempts in ((Conflict, adapter.MAX_TRIES_ON_CONCURRENCY_FAILURE), (ValueError, 1)):
            def fail(cr):
                raise error()

            self.db.reset()
            self.db.on_exit = fail
            with self.assertRaises(error):
                self.pending().run()
            self.assertEqual(self.db.opened, attempts)
            self.assertFalse(self.db.commits)

    def test_notification_exception_after_commit_is_not_replayed(self):
        def fail():
            raise Conflict()

        self.db.on_exit = lambda cr: cr.postcommit.add(fail)
        with self.assertRaises(Conflict):
            self.pending().run()
        self.assertEqual(self.db.opened, 1)
        self.assertEqual(len(self.db.commits), 1)

    def test_existing_away_can_go_offline(self):
        self.db.row = (UID, None, "away", "7", "(0,7)")
        self.pending().run()
        self.assertEqual(len(self.db.commits), 1)
        self.assertEqual(self.db.row[2], "offline")

    def test_failed_or_rolled_back_close_cannot_block_next_one(self):
        dropped = self.pending()
        next_close = self.pending()
        dropped.clear()
        next_close.run()
        self.assertEqual(len(self.db.commits), 1)
        self.assertFalse(core._gates)


if __name__ == "__main__":
    unittest.main()
