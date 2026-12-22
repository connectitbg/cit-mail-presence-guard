# SPDX-License-Identifier: LGPL-3.0-only
"""At most one live owner and one pending observation per database and persona."""

from dataclasses import dataclass
import logging
from threading import Lock

from .activity import Observation
from .diagnostics import Trace


@dataclass(frozen=True)
class Notice:
    observation: Observation
    trace: Trace

    @property
    def order(self):
        return self.observation.active, self.observation.received


@dataclass
class _Slot:
    current: Notice
    pending: Notice | None = None


class Coalescer:
    """Only immutable times and anonymous tags can pass between requests."""

    def __init__(self):
        self._active = {}
        self._lock = Lock()

    def has_newer(self, key):
        with self._lock:
            slot = self._active.get(key)
            return slot is not None and slot.pending is not None

    def submit(self, key, notice, apply):
        # Never hold the process mutex during logging, an ORM call or a commit.
        with self._lock:
            slot = self._active.get(key)
            owner = slot is None
            if owner:
                slot = self._active[key] = _Slot(notice)
            elif notice.order > (slot.pending or slot.current).order:
                replaced, slot.pending = slot.pending, notice
                outcome = "pending"
            else:
                replaced, outcome = None, "coalesced"
        if not owner:
            notice.trace.log(0, outcome)
            if replaced:
                replaced.trace.log(0, "superseded")
            return

        try:
            while True:
                # The worker must close the transaction before processing another notice.
                completed = apply(slot.current)
                with self._lock:
                    pending = slot.pending
                    if not completed or pending is None:
                        del self._active[key]
                        break
                    slot.current, slot.pending = pending, None
        except BaseException:
            with self._lock:
                del self._active[key]
                pending = slot.pending
            if pending:
                pending.trace.log(0, "owner_failed", logging.WARNING)
            raise
        if pending:
            pending.trace.log(0, "owner_uncertain", logging.WARNING)
