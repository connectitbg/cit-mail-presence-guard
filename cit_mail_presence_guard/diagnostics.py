# SPDX-License-Identifier: LGPL-3.0-only
"""Short-lived correlation for presence events. No request or actor data in logs."""

from dataclasses import dataclass
import logging
from threading import Lock
from uuid import uuid4
from weakref import WeakKeyDictionary


_logger = logging.getLogger(__name__)
_connections = WeakKeyDictionary()
_lock = Lock()


def connection_tag(socket):
    if socket is None:
        return None
    try:
        with _lock:
            tag = _connections.get(socket)
            if tag is None:
                tag = _connections[socket] = uuid4().hex
            return tag
    except TypeError:
        # A future socket class may not support weak references.
        return None


@dataclass(frozen=True)
class Trace:
    event: str
    transport: str
    connection: str | None
    backend: int | None

    @classmethod
    def begin(cls, cursor, *, socket=None, http=False):
        connection = getattr(cursor, "connection", None)
        get_pid = getattr(connection, "get_backend_pid", None)
        pid = get_pid() if callable(get_pid) else None
        return cls(
            uuid4().hex, "ws" if socket is not None else "http" if http else "other",
            connection_tag(socket), pid if type(pid) is int else None,
        )

    def log(self, attempt, outcome, level=logging.DEBUG):
        _logger.log(
            level, "presence event=%s source=%s connection=%s pg_pid=%s attempt=%s outcome=%s",
            self.event, self.transport, self.connection or "-", self.backend or "-", attempt, outcome,
        )
