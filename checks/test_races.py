# SPDX-License-Identifier: LGPL-3.0-only
"""Controlled transaction races. The lock table and both worker queues are synthetic."""

from datetime import timedelta
import unittest
from unittest.mock import patch

from fixtures_guard import Conflict, RID, UID
from fixtures_live import NOW, Native, Row, Subject, Transaction, guard, live


log = guard.diagnostics._logger


def conflict(cr):
    raise Conflict("synthetic concurrency error")


def once(cr):
    if cr.rollbacks == 0:
        conflict(cr)


class RaceTests(unittest.TestCase):
    def setUp(self):
        self.now = NOW
        self.enterContext(patch.object(live.fields.Datetime, "now", lambda: self.now))
        self.cr = Transaction()
        self.subject = Subject(self.cr)
        self.logs = self.enterContext(self.assertLogs(log, "DEBUG"))

    def tearDown(self):
        self.assertIsNone(live._active.get())
        self.assertFalse(live._queue._active)
        self.assertFalse(self.cr.locks.held)

    def has(self, outcome):
        self.assertIn(outcome, [record.args[-1] for record in self.logs.records])

    def test_write_and_flush_conflicts_retry_in_fresh_transaction(self):
        for stage in ("before", "before_commit"):
            with self.subTest(stage=stage):
                self.now = NOW
                cr = Transaction()
                subject = Subject(cr)
                setattr(cr, stage, once)

                def after_rollback(cursor):
                    self.assertFalse(cursor.locks.held or cursor.pending)
                    self.assertEqual(len(cursor.calls), 1)
                    self.now += timedelta(seconds=1)

                cr.after_rollback = after_rollback
                subject.send(250)
                self.assertEqual((cr.commits, cr.rollbacks, cr.reads), (1, 1, 2))
                self.assertEqual(len(cr.claims), 2)
                self.assertEqual(cr.row.last_presence, NOW - timedelta(milliseconds=250))
                self.assertFalse(cr.locks.held)
                self.has("rolled_back")
                self.has("recheck")
                self.has("committed")
                self.assertEqual(self.logs.records[-1].args[-2], 2)
        self.assertEqual(len({record.args[0] for record in self.logs.records}), 2)

    def test_second_conflict_exhausts_retry_and_next_event_works(self):
        original = self.cr.row
        self.cr.before_commit = conflict
        self.subject.send()
        self.assertEqual(len(self.cr.calls), 2)
        self.assertEqual((self.cr.commits, self.cr.rollbacks), (0, 2))
        self.has("retry_exhausted")
        self.assertIs(self.cr.row, original)
        self.assertFalse(self.cr.signals)
        self.assertFalse(self.cr.locks.held)
        self.cr.before_commit = lambda cr: None
        self.subject.send()
        self.assertEqual(len(self.cr.calls), 3)
        self.assertEqual(self.cr.commits, 1)

    def test_retry_rechecks_winner_before_updating(self):
        for reason, winner in (
                ("newer_activity", Row(age=0)),
                ("newer_poll", Row(age=-1)),
                ("closed_after_conflict", Row("offline")),
                ("presence_replaced", None),
                ("presence_replaced", Row(row_id=RID + 1)),
                ("unknown_status", Row("unknown"))):
            with self.subTest(reason=reason):
                cr = Transaction()
                cr.before_commit = once
                cr.after_rollback = lambda c: setattr(c, "row", winner)
                Subject(cr).send(500)
                self.assertIs(cr.row, winner)
                self.assertEqual(len(cr.writes), 1)
                self.assertEqual((cr.reads, cr.rollbacks, cr.commits), (2, 1, 1))
                self.has(reason)
                self.assertEqual(self.logs.records[-1].args[-1], "committed_without_update")

    def test_threshold_crossed_during_rollback(self):
        self.cr.before_commit = once
        self.cr.after_rollback = lambda cr: setattr(self, "now", NOW + timedelta(seconds=1))
        self.subject.send(live.AWAY_TIMER * 1000)
        self.assertEqual(len(self.cr.writes), 1)
        self.has("threshold_crossed")

    def test_equal_timestamps_with_conflicting_status_do_not_authorize_replay(self):
        self.cr.before_commit = once
        winner = Row("away", age=0)
        self.cr.after_rollback = lambda cr: setattr(cr, "row", winner)
        self.subject.send()
        self.has("ambiguous_same_time")
        self.assertIs(self.cr.row, winner)
        self.assertEqual(len(self.cr.writes), 1)

    def test_newer_pending_notice_avoids_retrying_superseded_work(self):
        self.cr.before_commit = once
        peer = Subject(Transaction())
        self.cr.after_rollback = lambda cr: peer.send(0)
        self.subject.send(300)
        self.has("superseded_before_retry")
        self.assertEqual([delay for actor, delay in self.cr.writes], [300, 0])
        self.assertEqual((self.cr.rollbacks, self.cr.commits), (1, 1))
        self.assertEqual(self.cr.row.last_presence, NOW)
        self.assertFalse(peer.env.cr.claims)

    def test_closed_cursor_cannot_execute_sql(self):
        self.cr.closed = True
        self.cr.connection.get_backend_pid = self.fail
        self.subject.send()
        self.assertFalse(self.cr.calls or self.cr.claims)
        self.has("closed_cursor")

    def test_first_creation_conflict_cannot_blindly_duplicate(self):
        self.cr.row = None
        self.cr.before_commit = conflict
        self.subject.send()
        self.has("unsafe_retry")
        self.assertEqual(len(self.cr.calls), 1)

    def test_dirty_transaction_or_closed_cursor_cannot_repeat(self):
        for reason in ("dirty", "existing_hook", "closed"):
            with self.subTest(reason=reason):
                cr = Transaction()
                subject = Subject(cr)
                if reason == "dirty":
                    subject.env.transaction.field_dirty[object()] = {1}
                elif reason == "existing_hook":
                    cr.precommit.add(self.fail)
                else:
                    cr.after_rollback = lambda c: setattr(c, "closed", True)
                cr.before = conflict
                subject.send()
                self.assertEqual(len(cr.calls), 1)
                self.has("unsafe_retry")

    def test_ordinary_rollback_never_retried(self):
        def cancel(model, actor, delay):
            model._update_presence(actor, delay)
            model.env.cr.rollback()

        with patch.object(Native, "_try_update_presence", cancel):
            self.subject.send()
        self.assertEqual(self.cr.rollbacks, 1)
        self.assertEqual(len(self.cr.writes), 1)
        self.has("rolled_back")

    def test_no_callback_means_no_proof_of_commit(self):
        def unknown(model, actor, delay):
            model._update_presence(actor, delay)
            Subject(Transaction()).send(0)

        with patch.object(Native, "_try_update_presence", unknown):
            self.subject.send(300)
        self.has("unconfirmed")
        self.has("owner_uncertain")
        self.assertEqual(len(self.cr.writes), 1)
        self.cr.rollback()

    def test_queued_signal_cannot_resurrect_closed_or_replaced_presence(self):
        for current in (Row("offline"), None, Row(row_id=RID + 2)):
            with self.subTest(current=current):
                cr = Transaction()
                other = Subject(Transaction())
                def queue(cursor):
                    if not cursor.commits:
                        other.send()
                        cursor.postcommit.add(lambda: setattr(cursor, "row", current))
                cr.before_commit = queue
                Subject(cr).send(1000)
                self.assertIs(cr.row, current)
                self.assertEqual(len(cr.writes), 1)
                self.assertEqual(len(cr.calls), 2)
                self.assertFalse(other.env.cr.calls)

    def test_two_workers_and_database_and_actor_namespaces(self):
        locks = self.cr.locks
        second = Transaction(locks=locks)
        guest = Transaction(locks=locks)
        other = Transaction(locks=locks)
        another_db = Transaction(db="another", locks=locks)

        def concurrent(cr):
            # Two independent process-local queues sharing one simulated PG lock space.
            with patch.object(live, "_queue", guard.coalescing.Coalescer()):
                Subject(second).send()
                self.assertFalse(second.reads or second.writes)
                self.assertEqual(len(second.claims), 1)
                self.has("busy")
                Subject(guest, "mail.guest").send()
                Subject(other, identity=UID + 1).send()
                Subject(another_db).send()
                self.assertEqual([len(c.writes) for c in (guest, other, another_db)], [1, 1, 1])
                self.assertEqual(len(locks.held), 1)

        self.cr.before_commit = concurrent
        self.subject.send(100)
        self.assertEqual(self.cr.claims, second.claims)
        self.assertEqual(guest.claims[0][-1], -self.cr.claims[0][-1])
        self.assertFalse(locks.held)
        Subject(second).send()
        self.assertEqual(len(second.writes), 1)

    def test_competing_worker_wins_between_rollback_and_retry(self):
        other = Transaction(locks=self.cr.locks)
        self.cr.before_commit = once
        def win(cr):
            self.assertTrue(live._claim(other, self.subject._table, self.subject.actor))
        self.cr.after_rollback = win
        try:
            self.subject.send()
            self.assertEqual(len(self.cr.claims), 2)
            self.assertEqual(len(self.cr.writes), 1)
            self.has("busy")
        finally:
            other.rollback()

    def test_notifications_once_despite_first_flush_failure(self):
        self.cr.before_commit = once
        self.subject.send(live.AWAY_TIMER * 1000 + 1)
        self.assertEqual(self.cr.signals, ["away"])
        self.assertEqual(len(self.cr.writes), 2)
