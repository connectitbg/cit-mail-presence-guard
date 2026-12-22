# SPDX-License-Identifier: LGPL-3.0-only
"""Compare the same forced overlap with and without live coordination."""

import ast
from datetime import timedelta
import unittest
from unittest.mock import patch

from fixtures_guard import ADDON, Conflict, UID, environment
from fixtures_live import Actor, NOW, Native, Subject, Transaction, guard, live


class ShutdownOnly(Native, guard.models.MailPresence):
    def __init__(self, cr):
        super().__init__(environment(cr, UID, False), ())
        self.actor = Actor(self.env, "res.users", UID)

    def send(self, delay):
        self._try_update_presence(self.actor, delay)


def overlap(model, first_age, second_age):
    first, second = Transaction(), Transaction(backend=231)
    first.row = second.row
    committed = first.row
    owner, peer = model(first), model(second)

    def publish(cursor):
        nonlocal committed
        if cursor is first and not first.commits:
            peer.send(second_age)
        if cursor.row is not committed:
            raise Conflict("snapshot lost the race")
        committed = cursor.pending

    first.before_commit = second.before_commit = publish
    owner.send(first_age)
    return (first.rollbacks + second.rollbacks, first.commits + second.commits,
            committed.last_presence, committed.status)


class ComparisonTests(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.object(live.fields.Datetime, "now", lambda: NOW))

    def test_incoming_fresher_activity(self):
        self.assertEqual(overlap(ShutdownOnly, 500, 0), (1, 1, NOW, "online"))
        self.assertEqual(overlap(Subject, 500, 0), (0, 2, NOW, "online"))

    def test_late_away_must_not_win_by_finishing_first(self):
        stale = (live.AWAY_TIMER + 1) * 1000
        self.assertEqual(overlap(ShutdownOnly, 0, stale),
                         (1, 1, NOW - timedelta(milliseconds=stale), "away"))
        self.assertEqual(overlap(Subject, 0, stale), (0, 1, NOW, "online"))

    def test_equal_events_need_only_one_write(self):
        self.assertEqual(overlap(ShutdownOnly, 0, 0), (1, 1, NOW, "online"))
        self.assertEqual(overlap(Subject, 0, 0), (0, 1, NOW, "online"))

    def test_adapter_does_not_take_over_chat_routes_or_transactions(self):
        tree = ast.parse((ADDON / "live.py").read_text(encoding="utf-8"))
        model = next(obj for obj in tree.body if isinstance(obj, ast.ClassDef)
                     and obj.name == "MailPresenceLive")
        self.assertEqual({method.name for method in model.body if isinstance(method, ast.FunctionDef)},
                         {"_try_update_presence", "_update_presence"})
        calls = {node.func.attr for node in ast.walk(tree)
                 if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute)}
        self.assertFalse(calls & {"commit", "rollback", "cursor", "connect", "sleep",
                                  "create", "write", "unlink", "_sendone", "_sendmany"})
        self.assertFalse(live._queue._active)
