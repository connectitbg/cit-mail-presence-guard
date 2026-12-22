# SPDX-License-Identifier: LGPL-3.0-only
"""V3 integration with the synthetic Odoo lifecycle. No SQL or real notifications."""

from concurrent.futures import ThreadPoolExecutor
from datetime import timedelta
from threading import Event
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from fixtures_guard import Conflict, Socket, ThreadedServer, bus, service
from fixtures_live import NOW, Row, Subject, Transaction, guard, live


log = guard.diagnostics._logger


class LiveTests(unittest.TestCase):
    def setUp(self):
        self.now = NOW
        self.enterContext(patch.object(live.fields.Datetime, "now", lambda: self.now))
        self.server = ThreadedServer()
        self.enterContext(patch.object(service, "server", self.server))
        self.cr = Transaction()
        self.model = Subject(self.cr)

    def tearDown(self):
        self.assertIsNone(live._active.get())
        self.assertFalse(live._queue._active)

    def test_native_user_away_then_online_then_duplicate(self):
        self.model.send(live.AWAY_TIMER * 1000 + 1)
        self.model.send(0)
        self.model.send(0)
        self.assertEqual(self.cr.signals, ["away", "online"])
        self.assertEqual(len(self.cr.writes), 2)
        self.assertEqual(self.cr.commits, 3)
        self.assertFalse(self.cr.postrollback or self.cr.postcommit)

    def test_create_guest_and_reconnect(self):
        self.cr.row = None
        guest = Subject(self.cr, "mail.guest")
        guest.send()
        self.assertIs(self.cr.writes[0][0], guest.actor)
        self.cr.row.status = "offline"
        guest.send()
        self.assertEqual(self.cr.signals, ["online", "online"])

    def test_direct_caller_owns_transaction(self):
        self.server.stop_event.set()
        result = self.model._update_presence(self.model.actor, 456)
        self.assertEqual(result, "native")
        self.assertEqual(self.cr.writes, [(self.model.actor, 456)])
        self.assertEqual((self.cr.commits, self.cr.rollbacks, self.cr.reads), (0, 0, 0))

    def test_invalid_input_and_unknown_actor_cannot_write(self):
        with self.assertLogs(log, "WARNING") as capture:
            self.model.send(-5)
            Subject(self.cr, "other").send()
            Subject(self.cr, identity=False).send()
            self.model._try_update_presence(Subject(Transaction()).actor)
        self.assertEqual(len(capture.records), 4)
        self.assertFalse(self.cr.calls)

    def test_shutdown_leaves_offline_path_to_v2(self):
        self.server.stop_event.set()
        with self.assertLogs(log, "INFO") as capture:
            self.model.send()
        self.assertIn("outcome=stopping", capture.output[0])
        self.assertFalse(self.cr.writes)

    def test_stale_poll_or_multiple_records_preserve_status(self):
        self.cr.row.last_poll = NOW + timedelta(seconds=1)
        with self.assertLogs(log, "INFO") as capture:
            self.model.send()
            self.cr.row = [Row(), Row()]
            self.model.send()
        self.assertIn("newer_poll", capture.output[0])
        self.assertIn("ambiguous_presence", capture.output[1])
        self.assertFalse(self.cr.writes)

    def test_websocket_and_http_have_distinct_events(self):
        token = bus.wsrequest_var.set(SimpleNamespace(ws=Socket()))
        try:
            with self.assertLogs(log, "DEBUG") as ws:
                self.model.send()
        finally:
            bus.wsrequest_var.reset(token)
        with patch.object(live, "request", True), self.assertLogs(log, "DEBUG") as http:
            self.model.send()
        self.assertIn("source=ws", ws.output[0])
        self.assertIn("source=http", http.output[0])
        self.assertNotEqual(ws.records[0].args[0], http.records[0].args[0])
        self.assertEqual(ws.records[0].args[0], ws.records[-1].args[0])
        self.assertIn("outcome=committed", ws.output[-1])

    def test_distinct_cursors_latest_is_processed_after_owner_commit(self):
        second = Transaction(backend=231)
        other = Subject(second)
        entered, release = Event(), Event()

        def blocked(cr):
            if not cr.commits:
                entered.set()
                self.assertTrue(release.wait(5))

        self.cr.before_commit = blocked
        with self.assertLogs(log, "DEBUG") as capture, ThreadPoolExecutor(2) as pool:
            first = pool.submit(self.model.send, 500)
            try:
                self.assertTrue(entered.wait(5))
                other.send(300)
                other.send(50)
                other.send(100)
                self.assertFalse(second.calls or second.writes or second.reads)
                self.assertEqual(self.cr.commits, 0)
                self.now += timedelta(seconds=1)
            finally:
                release.set()
            first.result(5)
        self.assertEqual(self.cr.writes, [(self.model.actor, 500), (self.model.actor, 1050)])
        self.assertEqual(self.cr.commits, 2)
        self.assertEqual(self.cr.row.last_presence, NOW - timedelta(milliseconds=50))
        self.assertIn("pg_pid=120", capture.output[-1])
        self.assertIn("outcome=committed", capture.output[-1])

    def test_non_concurrency_exception_is_visible_and_not_replayed(self):
        def error(cr):
            raise ValueError("private-text")
        self.cr.before = error
        with self.assertLogs(log, "WARNING") as capture, self.assertRaises(ValueError):
            self.model.send()
        self.assertNotIn("private-text", str(capture.output))
        self.assertEqual(len(self.cr.calls), 1)
        self.assertEqual((self.cr.commits, self.cr.rollbacks), (0, 0))
        self.cr.rollback()  # outer caller cleans up
        self.cr.before = lambda cr: None
        self.model.send()
        self.assertEqual(self.cr.commits, 1)

    def test_error_after_commit_does_not_repeat_a_committed_change(self):
        def notify():
            raise Conflict("notification failed after commit")
        self.cr.postcommit.add(notify)
        with self.assertLogs(log, "WARNING") as capture:
            self.model.send()
        self.assertIn("unconfirmed", capture.output[-1])
        self.assertEqual(len(self.cr.calls), 1)
        self.assertEqual((self.cr.commits, self.cr.rollbacks), (1, 1))

    def test_crossed_threshold_without_existing_presence(self):
        delayed = guard.activity.Observation.from_delay(NOW, live.AWAY_TIMER * 1000)
        later = NOW + timedelta(seconds=1)
        self.assertEqual(delayed.skip_reason(None, later, live.AWAY_TIMER), "threshold_crossed")

    def test_submillisecond_delay_preserved(self):
        self.model.send(1.75)
        self.assertEqual(self.cr.row.last_presence, NOW - timedelta(milliseconds=1.75))
