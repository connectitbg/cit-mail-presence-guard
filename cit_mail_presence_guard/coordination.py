# SPDX-License-Identifier: LGPL-3.0-only
"""In-process coordination for short-lived, versioned close requests."""

from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
from threading import Lock, RLock
from weakref import WeakValueDictionary


@dataclass(frozen=True)
class Revision:
    user_id: int | None
    guest_id: int | None
    status: str
    xmin: str
    ctid: str


@dataclass(frozen=True)
class CloseRequest:
    dbname: str
    presence_id: int
    observed: Revision


_scope = ContextVar("cit_presence_close", default=None)
_gates = WeakValueDictionary()
_index_lock = Lock()


@contextmanager
def closing(cursor, uid):
    """Mark only the dynamic extent of the parent close callback."""
    token = _scope.set((cursor, uid))
    try:
        yield
    finally:
        _scope.reset(token)


def in_close(cursor, uid):
    frame = _scope.get()
    return bool(frame and uid and frame[0] is cursor and frame[1] == uid)


def _gate(key):
    # The caller holds a strong reference while waiting and running. Idle
    # entries disappear without a timer or a growing list of user IDs.
    with _index_lock:
        gate = _gates.get(key)
        if gate is None:
            gate = _gates[key] = RLock()
        return gate


def run_close(request, transaction, attempt, conflict, max_attempts):
    """Start each snapshot inside the gate, including any retry after 40001."""
    if max_attempts < 1:
        raise ValueError("A positive transaction attempt limit is required")
    with _gate((request.dbname, request.presence_id)):
        for number in range(1, max_attempts + 1):
            committed = False

            def mark_committed():
                nonlocal committed
                committed = True

            try:
                with transaction(request.dbname) as cursor:
                    # An exception from a later notification must never cause
                    # the write to be replayed after a successful commit.
                    cursor.postcommit.add(mark_committed)
                    return attempt(cursor, request)
            except conflict:
                if committed or number == max_attempts:
                    raise
