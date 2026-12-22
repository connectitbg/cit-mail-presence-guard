# SPDX-License-Identifier: LGPL-3.0-only
"""In-memory transaction lifecycle for the reviewed mail.presence method pair."""

from datetime import datetime, timedelta
from threading import Lock
from types import SimpleNamespace

from fixtures_guard import Callbacks, Conflict, DB, RID, UID, environment, load_package


guard = load_package()
live = guard.live
NOW = datetime(2026, 1, 1, 12)


class Row:
    def __init__(self, status="online", age=60, row_id=RID):
        self.id = row_id
        self.status = status
        self.last_presence = NOW - timedelta(seconds=age)
        self.last_poll = self.last_presence

    def __len__(self):
        return 1


class Actor:
    def __init__(self, env, model, identity):
        self.env = env
        self.id = identity
        self._name = model

    def __len__(self):
        return 1

    def sudo(self):
        return self

    @property
    def presence_ids(self):
        cr = self.env.cr
        cr.reads += 1
        return cr.row or ()


class Locks:
    def __init__(self):
        self.held = {}
        self.mutex = Lock()

    def claim(self, key, owner):
        with self.mutex:
            return self.held.setdefault(key, owner) is owner

    def release(self, owner):
        with self.mutex:
            self.held = {k: v for k, v in self.held.items() if v is not owner}


class Transaction:
    def __init__(self, db=DB, backend=120, locks=None):
        self.dbname = db
        self.locks = locks or Locks()
        self.claims = []
        self.precommit = Callbacks()
        self.connection = SimpleNamespace(get_backend_pid=lambda: backend)
        self.row = Row()
        self.pending = None
        self.postcommit, self.postrollback = Callbacks(), Callbacks()
        self.calls, self.writes, self.signals = [], [], []
        self.reads = self.commits = self.rollbacks = 0
        self.before = self.before_commit = self.after_rollback = lambda cr: None
        self.closed = False

    def execute(self, sql):
        if sql.query != "SELECT pg_try_advisory_xact_lock(%s::regclass::oid::int, %s::int)":
            raise AssertionError("Only a transaction-scoped nonblocking claim is expected")
        key = self.dbname, sql.table, sql.row_id
        self.claims.append(key)
        self.result = (self.locks.claim(key, self),)

    def fetchone(self):
        return self.result

    def commit(self):
        self.precommit.run()
        self.before_commit(self)
        self.commits += 1
        if self.pending is not None:
            if not self.row or self.row.status != self.pending.status:
                self.signals.append(self.pending.status)
            self.row, self.pending = self.pending, None
        self.postrollback.clear()
        self.locks.release(self)
        self.postcommit.run()

    def rollback(self):
        self.rollbacks += 1
        self.pending = None
        self.precommit.clear()
        self.postcommit.clear()
        self.locks.release(self)
        self.postrollback.run()
        self.after_rollback(self)


class Native:
    """Only this fake native parent owns commit/rollback and status notifications."""

    def _try_update_presence(self, actor, inactivity_period=0):
        cr = self.env.cr
        cr.calls.append((actor, inactivity_period))
        try:
            self._update_presence(actor, inactivity_period)
            cr.commit()
        except Conflict:
            cr.rollback()

    def _update_presence(self, actor, inactivity_period=0):
        cr = self.env.cr
        cr.before(cr)
        cr.writes.append((actor, inactivity_period))
        active = live.fields.Datetime.now() - timedelta(milliseconds=inactivity_period)
        status = "away" if inactivity_period > live.AWAY_TIMER * 1000 else "online"
        cr.pending = Row(status)
        cr.pending.last_presence, cr.pending.last_poll = active, live.fields.Datetime.now()
        return "native"


class Subject(live.MailPresenceLive, Native, guard.models.MailPresence):
    def __init__(self, cr, model="res.users", identity=UID):
        super().__init__(environment(cr, identity, False), ())
        self.actor = Actor(self.env, model, identity)

    def send(self, delay=0):
        return self._try_update_presence(self.actor, delay)
