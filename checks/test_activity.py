# SPDX-License-Identifier: LGPL-3.0-only
from datetime import datetime, timedelta
from types import SimpleNamespace
import unittest

from fixtures_guard import load_package


adapter = load_package()
Observation = adapter.activity.Observation


class ActivityTests(unittest.TestCase):
    def setUp(self):
        self.now = datetime(2026, 1, 1, 12)
        self.threshold = 30
        self.event = Observation.from_delay(self.now, 500)
        self.state = SimpleNamespace(status="online", last_poll=self.now,
                                     last_presence=self.event.active)

    def test_invalid_times(self):
        for value in (True, None, "20", -1, float("nan"), float("inf"), 10 ** 40):
            self.assertIsNone(Observation.from_delay(self.now, value))

    def test_same_second_and_exact_duplicate(self):
        self.assertEqual(self.event.skip_reason(self.state, self.now, self.threshold), "duplicate")
        self.state.last_presence += timedelta(milliseconds=1)
        self.assertEqual(self.event.skip_reason(self.state, self.now, self.threshold), "newer_activity")
        self.state.last_presence -= timedelta(milliseconds=2)
        self.assertIsNone(self.event.skip_reason(self.state, self.now, self.threshold))

    def test_late_away_cannot_replace_newer_online_activity(self):
        old = Observation.from_delay(self.now, (self.threshold + 1) * 1000)
        self.assertEqual(old.skip_reason(self.state, self.now, self.threshold), "newer_activity")
        self.state.last_poll += timedelta(seconds=1)
        self.assertEqual(self.event.skip_reason(self.state, self.now, self.threshold), "newer_poll")

    def test_threshold_uses_the_native_strict_inequality(self):
        self.state.last_presence -= timedelta(minutes=5)
        for offset in (-1, 0, 1):
            event = Observation.from_delay(self.now, self.threshold * 1000 + offset)
            self.assertIsNone(event.skip_reason(self.state, self.now, self.threshold))
            self.state.status = "away" if offset > 0 else "online"
            self.state.last_presence = event.active
            self.assertEqual(event.skip_reason(self.state, self.now, self.threshold), "duplicate")
            self.state.last_presence -= timedelta(minutes=5)

    def test_elapsed_time_does_not_invent_new_activity(self):
        self.assertEqual(self.event.elapsed_ms(self.now + timedelta(seconds=1)), 1500)
        later = self.now + timedelta(seconds=self.threshold)
        self.assertEqual(self.event.skip_reason(self.state, later, self.threshold), "threshold_crossed")
        self.assertEqual(self.event.skip_reason(self.state, self.now - timedelta(seconds=1),
                                                self.threshold), "clock_reversed")

    def test_reconnect_and_closed_or_missing_row(self):
        self.state.status = "offline"
        self.assertIsNone(self.event.skip_reason(self.state, self.now, self.threshold))
        self.assertEqual(self.event.skip_reason(self.state, self.now, self.threshold, retry=True),
                         "closed_after_conflict")
        self.assertIsNone(self.event.skip_reason(None, self.now, self.threshold))
        self.assertEqual(self.event.skip_reason(None, self.now, self.threshold, retry=True),
                         "missing_after_conflict")
        self.state.status = "other"
        self.assertEqual(self.event.skip_reason(self.state, self.now, self.threshold), "unknown_status")
        self.state.status, self.state.last_presence = "away", None
        self.assertEqual(self.event.skip_reason(self.state, self.now, self.threshold), "missing_timestamps")
