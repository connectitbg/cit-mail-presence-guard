# SPDX-License-Identifier: LGPL-3.0-only
"""Pure comparison of an activity observation with the currently visible presence."""

from dataclasses import dataclass
from datetime import datetime, timedelta


@dataclass(frozen=True)
class Observation:
    received: datetime
    active: datetime

    @classmethod
    def from_delay(cls, received, milliseconds):
        # The WebSocket client supplies a duration. Never trust a client clock or actor ID.
        if type(milliseconds) not in (int, float) or not milliseconds >= 0:
            return None
        try:
            return cls(received, received - timedelta(milliseconds=milliseconds))
        except (OverflowError, ValueError):
            return None

    def elapsed_ms(self, now):
        # A waiting or retried event must not look like a fresh user action.
        return (now - self.active) / timedelta(milliseconds=1)

    def skip_reason(self, current, now, away_seconds, *, retry=False):
        if now < self.received:
            return "clock_reversed"
        if current is None:
            if retry:
                return "missing_after_conflict"
            return self._threshold_check(now, away_seconds)
        if current.status not in ("online", "away", "offline"):
            return "unknown_status"
        if retry and current.status == "offline":
            return "closed_after_conflict"
        if not current.last_poll or not current.last_presence:
            return "missing_timestamps"
        if current.last_poll > self.received:
            return "newer_poll"
        if current.last_presence > self.active:
            return "newer_activity"
        if self._threshold_check(now, away_seconds):
            return "threshold_crossed"
        expected = "away" if now - self.active > timedelta(seconds=away_seconds) else "online"
        if current.last_poll == self.received and current.last_presence == self.active:
            if current.status == expected:
                return "duplicate"
            if retry:
                return "ambiguous_same_time"
        return None

    def _threshold_check(self, now, away_seconds):
        away = timedelta(seconds=away_seconds)
        if self.received - self.active <= away < now - self.active:
            return "threshold_crossed"
        return None
