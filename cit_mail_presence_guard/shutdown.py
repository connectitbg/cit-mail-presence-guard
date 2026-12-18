# SPDX-License-Identifier: LGPL-3.0-only
"""Read Odoo 20 shutdown state without registering extra lifecycle callbacks."""

from enum import Enum, auto
from threading import Event

from odoo.addons.bus import websocket
from odoo.service import server as service


class Peers(Enum):
    LAST = auto()
    ACTIVE = auto()
    CLOSING = auto()


class Uncertain(Enum):
    """Fixed diagnostic codes only. No session data or exception text."""

    CONTEXT = "shutdown_context_changed"
    REGISTRY = "registry_unavailable"
    SNAPSHOT = "registry_snapshot_failed"
    STATES = "state_api_unavailable"
    METADATA = "socket_metadata_unavailable"
    STATE = "unknown_socket_state"
    CLOSED = "closed_socket_missing"


def stopping():
    """Only a live ThreadedServer's stop event spans the whole shutdown."""
    instance = getattr(service, "server", None)
    if type(instance) is not getattr(service, "ThreadedServer", None):
        return None
    event = getattr(instance, "stop_event", None)
    return event if isinstance(event, Event) and event.is_set() else None


def peers(dbname, uid) -> Peers | Uncertain:
    """Observe the process registry. Never keep a socket, cookie or session."""
    sockets = getattr(websocket, "_websocket_instances", None)
    states = getattr(websocket, "ConnectionState", None)
    if sockets is None:
        return Uncertain.REGISTRY
    try:
        opened, closing, closed = states.OPEN, states.CLOSING, states.CLOSED
    except AttributeError:
        return Uncertain.STATES
    try:
        snapshot = tuple(sockets)
    except (AttributeError, KeyError, RuntimeError, TypeError, ReferenceError):
        # A WeakSet can change during iteration.
        return Uncertain.SNAPSHOT

    # _terminate still owns its CLOSED socket while it runs the ORM hook.
    # Its presence is evidence that we are seeing the expected registry.
    saw_closed = saw_closing = saw_open = False
    try:
        for ws in snapshot:
            if ws._db != dbname or ws._session.uid != uid:
                continue
            state = ws.state
            if state is opened:
                saw_open = True
            elif state is closing:
                saw_closing = True
            elif state is closed:
                saw_closed = True
            else:
                return Uncertain.STATE
    except (AttributeError, KeyError, RuntimeError, TypeError, ReferenceError):
        return Uncertain.METADATA
    if getattr(websocket, "_websocket_instances", None) is not sockets:
        return Uncertain.SNAPSHOT
    if getattr(websocket, "ConnectionState", None) is not states:
        return Uncertain.STATES
    if not saw_closed:
        return Uncertain.CLOSED
    if saw_open:
        return Peers.ACTIVE
    return Peers.CLOSING if saw_closing else Peers.LAST
