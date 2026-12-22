# SPDX-License-Identifier: LGPL-3.0-only
"""Coordinate Odoo's dedicated, self-committing presence calls only."""

from contextvars import ContextVar
from dataclasses import dataclass, replace
import logging
from sys import exc_info

from odoo import api, fields, models
from odoo.addons.bus import websocket
from odoo.addons.mail.models.mail_presence import AWAY_TIMER
from odoo.http import request
from odoo.sql_db import PG_CONCURRENCY_EXCEPTIONS_TO_RETRY
from odoo.tools import SQL

from . import shutdown
from .activity import Observation
from .coalescing import Coalescer, Notice
from .diagnostics import Trace


_queue = Coalescer()
_active = ContextVar("cit_live_presence", default=None)


def _claim(cr, table, actor):
    # PostgreSQL scopes the lock to this database. Use the actual relation
    # OID as a namespace and disjoint signed IDs for users and guests.
    signed_id = actor.id if actor._name == "res.users" else -actor.id
    cr.execute(SQL(
        "SELECT pg_try_advisory_xact_lock(%s::regclass::oid::int, %s::int)",
        table, signed_id,
    ))
    return cr.fetchone() == (True,)


@dataclass
class _Attempt:
    cursor: object
    actor: object
    notice: Notice
    number: int
    deferred: bool
    expected_id: int | None
    observed_id: int | None = None
    entered: bool = False
    writing: bool = False
    conflict: bool = False
    reason: str | None = None
    outcome: str | None = None

    def committed(self):
        self.outcome = "committed"

    def rolled_back(self):
        self.outcome = "rolled_back"
        # Odoo calls rollback inside its concurrency exception handler.
        # Store only a boolean. An ordinary rollback cannot authorize a replay.
        self.conflict = isinstance(exc_info()[1], PG_CONCURRENCY_EXCEPTIONS_TO_RETRY)

    def run(self, native):
        trace = self.notice.trace
        self.cursor.postcommit.add(self.committed)
        self.cursor.postrollback.add(self.rolled_back)
        token = _active.set(self)
        try:
            trace.log(self.number, "begin")
            observation = self.notice.observation
            native(self.actor, observation.elapsed_ms(observation.received))
        except BaseException:
            trace.log(self.number, "exception_after_commit" if self.outcome == "committed"
                      else "exception", logging.WARNING)
            raise
        finally:
            _active.reset(token)
        if self.reason:
            level = logging.DEBUG if self.reason == "duplicate" else logging.INFO
            trace.log(self.number, self.reason, level)
        if not self.entered:
            trace.log(self.number, "unverified_handler", logging.WARNING)
        if self.outcome != "committed":
            trace.log(self.number, self.outcome or "unconfirmed", logging.WARNING)
        else:
            result = "committed" if self.writing else "committed_without_update"
            trace.log(self.number, result, logging.INFO if self.number > 1 else logging.DEBUG)


class MailPresenceLive(models.Model):
    _inherit = "mail.presence"

    @api.model
    def _try_update_presence(self, user_or_guest, inactivity_period=0):
        cr = self.env.cr
        ws = getattr(websocket.wsrequest_var.get(None), "ws", None)
        if cr.closed:
            Trace.begin(None, socket=ws, http=bool(request)).log(0, "closed_cursor", logging.WARNING)
            return
        trace = Trace.begin(cr, socket=ws, http=bool(request))
        observation = Observation.from_delay(fields.Datetime.now(), inactivity_period)
        if observation is None:
            trace.log(0, "invalid_inactivity", logging.WARNING)
            return
        if (user_or_guest._name not in ("res.users", "mail.guest")
                or len(user_or_guest) != 1 or type(user_or_guest.id) is not int
                or user_or_guest.id <= 0 or user_or_guest.env.cr is not cr or not cr.dbname):
            trace.log(0, "ambiguous_actor", logging.WARNING)
            return
        key = cr.dbname, user_or_guest._name, user_or_guest.id
        native = super()._try_update_presence
        first = Notice(observation, trace)
        last_id = None

        def apply(notice):
            nonlocal last_id
            deferred = notice is not first
            # A queued observation uses the owner's connection and original actor.
            if notice.trace.backend != trace.backend:
                notice = replace(notice, trace=replace(notice.trace, backend=trace.backend))
            if cr.closed:
                notice.trace.log(0, "closed_cursor", logging.WARNING)
                return False
            dirty = self.env.transaction.field_dirty
            clean = not any(dirty.values()) and not cr.precommit
            attempt = _Attempt(cr, user_or_guest, notice, 1, deferred, last_id)
            attempt.run(native)
            # The native handler has returned, including all rollback hooks.
            # Only retry this existing presence, never the outer request or a create.
            if attempt.outcome == "rolled_back" and attempt.conflict and attempt.writing:
                if _queue.has_newer(key):
                    notice.trace.log(1, "superseded_before_retry", logging.INFO)
                elif clean and attempt.observed_id is not None and not cr.closed:
                    notice.trace.log(2, "recheck", logging.INFO)
                    attempt = _Attempt(cr, user_or_guest, notice, 2, deferred, attempt.observed_id)
                    attempt.run(native)
                    if attempt.outcome == "rolled_back" and attempt.conflict:
                        notice.trace.log(2, "retry_exhausted", logging.WARNING)
                else:
                    notice.trace.log(1, "unsafe_retry", logging.WARNING)
            last_id = attempt.observed_id
            return (attempt.entered and attempt.outcome is not None
                    and attempt.reason not in ("ambiguous_presence", "presence_replaced", "stopping"))

        _queue.submit(key, first, apply)

    @api.model
    def _update_presence(self, user_or_guest, inactivity_period=0):
        attempt = _active.get()
        if (attempt is None or attempt.entered or attempt.cursor is not self.env.cr
                or attempt.actor is not user_or_guest):
            # Direct callers (including survey) own their own transaction.
            return super()._update_presence(user_or_guest, inactivity_period)
        attempt.entered = True
        if shutdown.stopping() is not None:
            attempt.reason = "stopping"
            return
        if not _claim(self.env.cr, self._table, user_or_guest):
            attempt.reason = "busy"
            return
        current = user_or_guest.sudo().presence_ids
        if len(current) > 1:
            attempt.reason = "ambiguous_presence"
            return
        attempt.observed_id = current.id if current else None
        if attempt.expected_id is not None and attempt.observed_id != attempt.expected_id:
            attempt.reason = "presence_replaced"
            return
        if attempt.deferred and (not current or current.status == "offline"):
            attempt.reason = "closed_while_queued"
            return
        now = fields.Datetime.now()
        observation = attempt.notice.observation
        attempt.reason = observation.skip_reason(current or None, now, AWAY_TIMER,
                                                 retry=attempt.number > 1)
        if attempt.reason is None:
            attempt.writing = True
            return super()._update_presence(user_or_guest, observation.elapsed_ms(now))
