# SPDX-License-Identifier: LGPL-3.0-only
"""Odoo 20 ThreadedServer shutdown-only prototype. Installation stays disabled."""

from functools import partial
import logging

from odoo import models
from odoo.tools import SQL

from . import shutdown
from .coordination import Revision, claim, close_event, closing, observe, release


_logger = logging.getLogger(__name__)
_OFFLINE = {"status": "offline"}


def _revision(record):
    # This cursor uses REPEATABLE READ. A second SELECT can detect our own
    # changes, but cannot see a later commit by an independent transaction.
    record.env.cr.execute(SQL(
        "SELECT user_id, guest_id, status, xmin::text, ctid::text "
        "FROM %s WHERE id = %s",
        SQL.identifier(record._table), record.id,
    ))
    row = record.env.cr.fetchone()
    return Revision(record.id, *row) if row else None


def _dirty(record):
    return any(
        record.id in ids
        for field, ids in record.env.transaction.field_dirty.items()
        if field.model_name == record._name
    )


def _before_commit(record, native_write, event, seen, entry):
    # Still inside the *original* WebSocket cursor. Its normal ORM flush
    # drives notifications. No second cursor, manual commit or replay.
    cr = record.env.cr
    if shutdown.stopping() is not event:
        peers = shutdown.Uncertain.CONTEXT
    else:
        peers = shutdown.peers(cr.dbname, seen.user_id)
        if shutdown.stopping() is not event:
            peers = shutdown.Uncertain.CONTEXT
    if isinstance(peers, shutdown.Uncertain):
        _logger.warning("Preserving presence during shutdown (reason=%s)", peers.value)
        return
    if peers is not shutdown.Peers.LAST:
        _logger.debug("Skipping offline while another connection is %s", peers.name)
        return
    if _dirty(record):
        _logger.info("Skipping offline with pending presence changes")
        return
    if _revision(record) != seen:
        _logger.info("Skipping offline after a change in the close transaction")
        return

    # Reserve through the native flush and commit, including failures.
    token = claim(entry)
    if token is None:
        _logger.info("Skipping duplicate offline or changed presence version")
        return
    cr.postrollback.add(partial(release, entry, token))
    native_write(_OFFLINE.copy())


class IrWebsocket(models.AbstractModel):
    _inherit = "ir.websocket"

    def _on_websocket_closed(self, cookies):
        event = shutdown.stopping()
        if event is None:
            return super()._on_websocket_closed(cookies)
        with closing(self.env.cr, self.env.uid, event):
            return super()._on_websocket_closed(cookies)


class MailPresence(models.Model):
    _inherit = "mail.presence"

    def write(self, vals):
        env = self.env
        if vals != _OFFLINE or not env.su:
            return super().write(vals)
        event = close_event(env.cr, env.uid)
        if (event is None or len(self) != 1
                or not isinstance(self.id, int) or _dirty(self)):
            return super().write(vals)

        seen = _revision(self)
        if not seen or seen.user_id != env.uid or seen.guest_id is not None:
            return super().write(vals)
        if seen.status not in ("online", "away", "offline"):
            return super().write(vals)

        entry = observe(event, env.cr.dbname, seen)
        if seen.status != _OFFLINE["status"]:
            env.cr.precommit.add(partial(
                _before_commit, self, super().write, event, seen, entry,
            ))
        return True
