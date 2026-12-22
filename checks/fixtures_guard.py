# SPDX-License-Identifier: LGPL-3.0-only
"""In-memory substitutes for the Odoo hooks. No server, network or database."""

from collections import deque
from contextvars import ContextVar
from datetime import datetime
from enum import IntEnum, auto
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
from types import SimpleNamespace
import sys
import threading
from unittest.mock import patch
from weakref import WeakSet


ADDON = Path(__file__).resolve().parents[1] / "cit_mail_presence_guard"
UID, RID, DB = 23, 71, "synthetic"
OFFLINE = {"status": "offline"}


class Conflict(Exception):
    """A synthetic conflict at the native flush boundary."""


class SQL:
    def __init__(self, query, table, row_id):
        if not query.startswith("SELECT ") or table != PresenceBase._table:
            raise AssertionError("Unexpected SQL")
        self.query = query
        self.table = table
        self.row_id = row_id

    @staticmethod
    def identifier(name):
        return name


class WebsocketBase:
    def _on_websocket_closed(self, cookies):
        return self.parent(cookies)


class PresenceBase:
    _name = "mail.presence"
    _table = "mail_presence"

    def __init__(self, env, ids):
        self.env = env
        self.ids = ids

    def __len__(self):
        return len(self.ids)

    @property
    def id(self):
        (row_id,) = self.ids
        return row_id

    def write(self, values):
        cr = self.env.cr
        cr.writes.append((self.ids, dict(values)))
        cr.on_write(cr)
        return True


class ThreadedServer:
    def __init__(self):
        self.stop_event = threading.Event()


class ConnectionState(IntEnum):
    OPEN = 0
    CLOSING = auto()
    CLOSED = auto()


class Socket:
    def __init__(self, db=DB, uid=UID, state=ConnectionState.CLOSED):
        self._db = db
        self._session = SimpleNamespace(uid=uid)
        self.state = state
        bus._websocket_instances.add(self)


bus = SimpleNamespace(ConnectionState=ConnectionState, _websocket_instances=WeakSet(),
                      wsrequest_var=ContextVar("wsrequest"))
service = SimpleNamespace(ThreadedServer=ThreadedServer, server=None)


def load_package():
    fake = {
        "odoo": SimpleNamespace(
            api=SimpleNamespace(model=lambda method: method),
            fields=SimpleNamespace(Datetime=SimpleNamespace(now=datetime.now)),
            models=SimpleNamespace(AbstractModel=WebsocketBase, Model=PresenceBase),
        ),
        "odoo.http": SimpleNamespace(request=False),
        "odoo.sql_db": SimpleNamespace(PG_CONCURRENCY_EXCEPTIONS_TO_RETRY=(Conflict,)),
        "odoo.addons.mail.models.mail_presence": SimpleNamespace(AWAY_TIMER=30),
        "odoo.tools": SimpleNamespace(SQL=SQL),
        "odoo.addons.bus": SimpleNamespace(websocket=bus),
        "odoo.service": SimpleNamespace(server=service),
    }
    spec = spec_from_file_location("guard_under_test", ADDON / "__init__.py")
    package = module_from_spec(spec)
    fake[spec.name] = package
    with patch.dict(sys.modules, fake):
        spec.loader.exec_module(package)
        return package


def load_adapter():
    package = load_package()
    return package.models, package.coordination, package.shutdown


class Callbacks(deque):
    add = deque.append

    def run(self):
        while self:
            self.popleft()()


class Cursor:
    def __init__(self, store, db=DB):
        self.dbname = db
        self.store = store
        self.row = store.row
        self.writes = []
        self.reads = 0
        self.precommit = Callbacks()
        self.postcommit = Callbacks()
        self.postrollback = Callbacks()
        self.on_write = lambda cr: None
        self.on_flush = lambda cr: None

    def execute(self, query):
        if query.row_id != RID:
            raise AssertionError("Unexpected presence lookup")
        self.reads += 1

    def fetchone(self):
        # A concurrent commit does not update a repeatable-read snapshot.
        return self.row

    def rollback(self):
        self.precommit.clear()
        self.postcommit.clear()
        self.postrollback.run()

    def commit(self):
        try:
            self.precommit.run()
            if self.writes:
                self.on_flush(self)
                self.store.flush(self)
        except BaseException:
            self.rollback()
            raise
        self.postrollback.clear()
        self.postcommit.run()


class Store:
    def __init__(self, status="online", uid=UID):
        self.row = (uid, None, status, "1", "(0,1)")
        self.commits = []
        self.lock = threading.Lock()

    def flush(self, cr):
        with self.lock:
            if self.row != cr.row:
                raise Conflict("stale transaction")
            if cr.writes != [((RID,), OFFLINE)]:
                raise AssertionError("Expected one native offline write")
            self.row = (*self.row[:2], "offline", "2", "(0,2)")
            self.commits.append(cr.dbname)


def environment(cursor, uid=UID, su=True):
    return SimpleNamespace(
        cr=cursor, uid=uid, su=su, transaction=SimpleNamespace(field_dirty={}),
    )
