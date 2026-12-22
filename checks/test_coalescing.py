# SPDX-License-Identifier: LGPL-3.0-only
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
from threading import Barrier, Event
import unittest

from fixtures_guard import load_package


adapter = load_package()
co = adapter.coalescing
now = datetime(2026, 1, 1, 12)


def signal(age, seconds=0):
    return co.Notice(co.Observation.from_delay(now + timedelta(seconds=seconds), age),
                     co.Trace.begin(None))


class CoalescingTests(unittest.TestCase):
    def setUp(self):
        self.run_events = co.Coalescer()
        self.key = ("a", "res.users", 3)

    def test_burst_keeps_only_latest_activity_without_sharing_worker(self):
        first = signal(2000)
        entered, finish = Event(), Event()
        seen = []

        def write(item):
            seen.append(item)
            entered.set()
            self.assertTrue(finish.wait(5))
            return True

        submit = self.run_events.submit
        with ThreadPoolExecutor(12) as pool:
            task = pool.submit(submit, self.key, first, write)
            try:
                self.assertTrue(entered.wait(5))
                futures = [pool.submit(submit, self.key, signal(age), self.fail)
                           for age in list(range(100)) + [2000, 100000]]
                for result in futures:
                    result.result(5)
                self.assertEqual(len(self.run_events._active), 1)
            finally:
                finish.set()
            task.result(5)
        self.assertEqual([n.observation.active for n in seen], [first.observation.active, now])
        self.assertFalse(self.run_events._active)

    def test_separate_databases_and_personas(self):
        keys = [self.key, ("b", "res.users", 3), ("a", "mail.guest", 3), ("a", "res.users", 4)]
        barrier = Barrier(len(keys), timeout=5)

        def write(item):
            barrier.wait()
            return True

        with ThreadPoolExecutor(len(keys)) as pool:
            tasks = [pool.submit(self.run_events.submit, k, signal(0), write) for k in keys]
            for task in tasks:
                task.result(6)
        self.assertFalse(self.run_events._active)

    def test_same_time_can_become_away_later(self):
        seen = []
        def write(item):
            seen.append(item)
            if len(seen) == 1:
                self.run_events.submit(self.key, signal(60000, seconds=60), self.fail)
            return True
        self.run_events.submit(self.key, signal(0), write)
        self.assertEqual(len(seen), 2)

    def test_uncertain_or_failed_owner_drops_pending_without_leaking(self):
        for fail in (True, False):
            def write(item):
                self.run_events.submit(self.key, signal(0), self.fail)
                if fail:
                    raise RuntimeError("no repeat")
                return False
            with self.assertLogs(adapter.diagnostics._logger, "WARNING") as logs:
                if fail:
                    with self.assertRaises(RuntimeError):
                        self.run_events.submit(self.key, signal(1000), write)
                else:
                    self.run_events.submit(self.key, signal(1000), write)
            self.assertEqual(len(logs.records), 1)
            self.assertFalse(self.run_events._active)
