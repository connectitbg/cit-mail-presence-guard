# SPDX-License-Identifier: LGPL-3.0-only
"""In-process coordination for a single ThreadedServer shutdown."""

from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from threading import Lock
from weakref import WeakKeyDictionary


@dataclass(frozen=True)
class Revision:
    record_id: int
    user_id: int | None
    guest_id: int | None
    status: str
    xmin: str
    ctid: str


@dataclass
class _Entry:
    first: Revision
    owner: object | None = None
    changed: bool = False


_scope = ContextVar("cit_presence_shutdown", default=None)
_rounds = WeakKeyDictionary()
_lock = Lock()


@contextmanager
def closing(cursor, uid, event):
    """Only trusted, nested calls with this exact cursor and uid are eligible."""
    token = _scope.set((cursor, uid, event))
    try:
        yield
    finally:
        _scope.reset(token)


def close_event(cursor, uid):
    frame = _scope.get()
    if frame and uid and frame[0] is cursor and frame[1] == uid:
        return frame[2]
    return None


def observe(event, dbname, revision):
    """Keep the original version for the whole stop, including late closes."""
    with _lock:
        rows = _rounds.setdefault(event, {})
        entry = rows.setdefault((dbname, revision.user_id), _Entry(revision))
        if entry.first != revision:
            entry.changed = True
        return entry


def claim(entry):
    """Return one ownership token. Never wait for another database cursor."""
    with _lock:
        if entry.owner is not None or entry.changed:
            return None
        entry.owner = object()
        return entry.owner


def release(entry, token):
    """Only the corresponding rollback may release an in-flight claim."""
    with _lock:
        if entry.owner is token:
            entry.owner = None
