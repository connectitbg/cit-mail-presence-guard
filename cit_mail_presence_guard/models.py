# SPDX-License-Identifier: LGPL-3.0-only
"""Experimental Odoo 20 adapter. Installation is intentionally disabled."""

from functools import partial

from psycopg2.errors import SerializationFailure

from odoo import api, models
from odoo.addons.bus.tools.misc import acquire_cursor
from odoo.http.retrying import MAX_TRIES_ON_CONCURRENCY_FAILURE
from odoo.tools import SQL

from .coordination import CloseRequest, Revision, closing, in_close, run_close


_OFFLINE = {"status": "offline"}


def _revision(record):
    # Primary-key lookup only. xmin and ctid are compared briefly for equality,
    # never used as permanent identifiers or ordered as timestamps.
    record.env.cr.execute(SQL(
        "SELECT user_id, guest_id, status, xmin::text, ctid::text "
        "FROM %s WHERE id = %s",
        SQL.identifier(record._table), record.id,
    ))
    row = record.env.cr.fetchone()
    return Revision(*row) if row else None


def _apply(cursor, request):
    env = api.Environment(cursor, request.observed.user_id, {})
    presence = env["mail.presence"].sudo().browse(request.presence_id)
    if _revision(presence) != request.observed:
        return False
    # Invoke the normal ORM chain, including the standard bus notifications.
    return presence.write(_OFFLINE.copy())


def _finish(request):
    return run_close(
        request, acquire_cursor, _apply,
        SerializationFailure, MAX_TRIES_ON_CONCURRENCY_FAILURE,
    )


class IrWebsocket(models.AbstractModel):
    _inherit = "ir.websocket"

    def _on_websocket_closed(self, cookies):
        with closing(self.env.cr, self.env.uid):
            return super()._on_websocket_closed(cookies)


class MailPresence(models.Model):
    _inherit = "mail.presence"

    def write(self, vals):
        env = self.env
        if not (
            vals == _OFFLINE
            and env.su
            and in_close(env.cr, env.uid)
            and len(self) == 1
            and isinstance(self.id, int)
        ):
            return super().write(vals)

        # A custom hook may already have modified this row in the same unit
        # of work. Never separate those writes or flush the parent's cursor.
        if any(self.id in ids for field, ids in env.transaction.field_dirty.items()
               if field.model_name == self._name):
            return super().write(vals)

        seen = _revision(self)
        if not seen or seen.user_id != env.uid or seen.guest_id is not None:
            return super().write(vals)
        if seen.status == _OFFLINE["status"]:
            return True
        if seen.status not in ("online", "away"):
            return super().write(vals)

        # No recordset, session, cookie or elevated environment outlives the
        # original transaction. Odoo clears this callback on rollback.
        request = CloseRequest(env.cr.dbname, self.id, seen)
        env.cr.postcommit.add(partial(_finish, request))
        return True
