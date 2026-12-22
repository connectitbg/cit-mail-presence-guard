# SPDX-License-Identifier: LGPL-3.0-only
"""Separate Python processes and a local stand-in for a single advisory key."""

import multiprocessing
import unittest
from unittest.mock import patch

from fixtures_guard import DB, UID
from fixtures_live import NOW, Subject, Transaction, live


class SharedKey:
    """One real OS semaphore. No PostgreSQL or other service is started."""

    def __init__(self, mutex):
        self.mutex = mutex
        self.owner = None

    def claim(self, key, owner):
        if key != (DB, Subject._table, UID):
            raise AssertionError("Unexpected simulated lock key")
        if self.owner is owner:
            return True
        if not self.mutex.acquire(False):
            return False
        self.owner = owner
        return True

    def release(self, owner):
        if self.owner is owner:
            self.owner = None
            self.mutex.release()


def worker(mutex, ready, proceed, counts):
    cr = Transaction(locks=SharedKey(mutex))
    with patch.object(live.fields.Datetime, "now", lambda: NOW):
        actor = Subject(cr)
        actor.send()
        counts[:3] = [len(cr.claims), cr.reads, len(cr.writes)]
        ready.set()
        if not proceed.wait(15):
            raise TimeoutError("Missing signal after first transaction")
        actor.send()
        counts[3:] = [len(cr.claims), cr.reads, len(cr.writes)]


class WorkerTests(unittest.TestCase):
    def test_second_process_skips_busy_key_and_accepts_next_update(self):
        ctx = multiprocessing.get_context("spawn")
        mutex, ready, proceed = ctx.Lock(), ctx.Event(), ctx.Event()
        counts = ctx.Array("i", 6, lock=False)
        cr = Transaction(locks=SharedKey(mutex))
        peer = ctx.Process(target=worker, args=(mutex, ready, proceed, counts))

        def overlap(cursor):
            self.assertIs(cursor.locks.owner, cursor)
            peer.start()
            self.assertTrue(ready.wait(15))
            self.assertEqual(list(counts[:3]), [1, 0, 0])

        cr.before_commit = overlap
        try:
            with patch.object(live.fields.Datetime, "now", lambda: NOW):
                Subject(cr).send()
            self.assertEqual(len(cr.writes), 1)
            self.assertIsNone(cr.locks.owner)
        finally:
            proceed.set()
            if peer.pid is not None:
                peer.join(15)
        self.assertEqual(peer.exitcode, 0)
        self.assertEqual(list(counts[3:]), [2, 1, 1])
        peer.close()
