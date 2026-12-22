# CIT Mail Presence Guard V3

[Български](README.bg.md) · [Live updates](cit_mail_presence_guard/live.py) · [Shutdown](cit_mail_presence_guard/models.py) · [Tests](checks/test_live.py)

**Research preview 20.0.3.0.0 for Odoo 20.0.** The [manifest](cit_mail_presence_guard/__manifest__.py) disables installation and automatic activation. Verification covers synthetic Python tests and source review. Validation against a running Odoo server and PostgreSQL is still pending.

## Live updates in V3

[Odoo's presence handler](https://github.com/odoo/odoo/blob/584274055470c2b7c068658e8ac4aaef51cce558/addons/mail/models/mail_presence.py#L62-L94) handles concurrency errors inside its own transaction. A normal return alone does not establish a successful update. [V3](cit_mail_presence_guard/live.py) observes the [cursor's commit and rollback hooks](https://github.com/odoo/odoo/blob/584274055470c2b7c068658e8ac4aaef51cce558/odoo/sql_db.py#L554-L601) and leaves the transaction boundary and notifications with Odoo.

1. For each database, actor type and actor ID, the [local queue](cit_mail_presence_guard/coalescing.py) keeps one running observation and at most one newer observation. Queued data contain only immutable timestamps and diagnostic metadata. The submitting request retains its own cursor and ORM environment. The owner processes the newer observation after a known transaction outcome. A direct call to `_update_presence` outside the dedicated handler keeps its native behavior.
2. Before reading the presence, each attempt requests a [nonblocking transaction lock](https://www.postgresql.org/docs/17/functions-admin.html#FUNCTIONS-ADVISORY-LOCKS) on the current cursor. Its keys are the presence relation OID and the signed user or guest ID. A busy key skips this event immediately. The next regular update can refresh the status.
3. On a confirmed concurrency rollback of an existing row, one further attempt is possible after the native handler returns. It checks the lock, row identity, timestamps and status again. A superseding observation takes precedence. Uncertain outcomes, creation failures, pending ORM changes or existing precommit work prevent a retry. The guard never replays the outer request.
4. [Activity checks](cit_mail_presence_guard/activity.py) preserve the original activity time and use Odoo's inactivity threshold. Stale, ambiguous or delayed observations crossing the threshold are skipped. A queued or retried observation cannot reopen a closed row. A new connection can update it normally.

[Diagnostic records](cit_mail_presence_guard/diagnostics.py) use the logger timestamp, event tag, source, short-lived socket tag when available, database backend PID, attempt and outcome. No user ID, guest ID, database name, IP, cookie or message is added to the diagnostic payload. DEBUG includes the ordinary path. INFO includes skips and retry results. WARNING includes rollbacks and uncertain outcomes. `committed_without_update` means the transaction ended without applying the observation. A commit alone does not prove delivery of a chat notification.

The [comparison](checks/test_comparison.py) forces three overlaps in memory. The [race tests](checks/test_races.py) model two separate worker queues with a shared lock table. The [process test](checks/test_workers.py) exercises two Python processes using a local semaphore for a single simulated database key. Real SQL, Odoo workers, bus delivery and shutdown behavior need separate integration checks. An advisory lock coordinates cooperating writers only. Odoo may have taken a snapshot earlier in the request. This guard cannot guarantee the absence of serialization failures.

## Existing V2 shutdown protection

V2 aims to prevent several WebSocket close handlers from marking the same user offline at the same time during a graceful shutdown. **If a qualifying close cannot be verified, the guard leaves the status alone and logs a warning.** The displayed status may remain stale until Odoo receives another presence update.

## Why shutdown matters

[ThreadedServer.stop](https://github.com/odoo/odoo/blob/584274055470c2b7c068658e8ac4aaef51cce558/odoo/service/server.py#L533-L577) sets the stop event. The [bus shutdown handler](https://github.com/odoo/odoo/blob/584274055470c2b7c068658e8ac4aaef51cce558/addons/bus/websocket.py#L993-L1022) asks multiple sockets to disconnect. Each [socket termination](https://github.com/odoo/odoo/blob/584274055470c2b7c068658e8ac4aaef51cce558/addons/bus/websocket.py#L524-L547) marks the socket closed before calling the [mail hook](https://github.com/odoo/odoo/blob/584274055470c2b7c068658e8ac4aaef51cce558/addons/mail/models/ir_websocket.py#L92-L100) with its own cursor. Several sockets can share [one presence row](https://github.com/odoo/odoo/blob/584274055470c2b7c068658e8ac4aaef51cce558/addons/mail/models/mail_presence.py#L37-L56).

Concurrent updates under [PostgreSQL repeatable read](https://www.postgresql.org/docs/17/transaction-iso.html) can cause a serialization failure (`40001`). The error may surface during a deferred flush. A database error and a WebSocket traceback can refer to the same write.

## How V2 handles a close

1. Only a recognized `ThreadedServer` with its `stop_event` set enters the guard. On an ordinary disconnect the original handler runs directly. V2 calls the parent once with the original cookies.
2. Within that call, the guard considers only a privileged, single-row `status=offline` write for the same cursor and authenticated user. Guest writes, custom statuses, extra fields, records already dirty at entry, and ordinary online and away updates retain Odoo's behavior.
3. The first observed row version for the database and user is retained for that shutdown in this process. A read-only SELECT captures the ID, owner, guest, status and [xmin and ctid](https://www.postgresql.org/docs/17/ddl-system-columns.html). The last two are temporary change indicators. An already offline row needs no new write.
4. During [precommit on the original cursor](https://github.com/odoo/odoo/blob/584274055470c2b7c068658e8ac4aaef51cce558/odoo/sql_db.py#L295-L306), V2 checks the stop event and the process socket registry again. It requires a matching closed socket. An open or closing peer for the same user and database prevents this callback from writing. A changed row version or a pending local change also cancels the write.
5. One callback can reserve the write for this user and database. It calls the native ORM so Odoo can send its usual notifications. Rollback releases the reservation. Skipped callbacks are never replayed. Database and notification errors propagate.

V2 removes V1's extra transaction after commit. This shutdown path opens no cursor, issues no SQL updates, and performs no manual commits or retries. Odoo's own [bus notification callback](https://github.com/odoo/odoo/blob/584274055470c2b7c068658e8ac4aaef51cce558/addons/bus/models/bus.py#L148-L169) can still open a connection after commit.

## Reading the warning

The guard emits one `WARNING` per uncertain callback with a fixed reason code. Its message excludes identifiers, cookies, session contents and exception text.

```text
Preserving presence during shutdown (reason=registry_unavailable)
```

| Reason | What the guard observed |
| --- | --- |
| `shutdown_context_changed` | Shutdown ended or the stop event changed before the decision. |
| `registry_unavailable` | The process socket registry was unavailable. |
| `registry_snapshot_failed` | Reading the registry failed or the registry was replaced during the check. |
| `state_api_unavailable` | The expected connection state definitions were unavailable or changed. |
| `socket_metadata_unavailable` | The guard could not read required socket or session attributes. |
| `unknown_socket_state` | A matching socket had an unrecognized state. |
| `closed_socket_missing` | No closed socket matched both the database and user. |

For recurring warnings, compare the installed sources with the reviewed files below and inspect overrides of `ir.websocket` and `mail.presence`. A confirmed active or closing peer is a routine skip logged at `DEBUG`. Duplicate claims and changed records are logged at `INFO`.

## Compatibility and limits

| Area | Scope |
| --- | --- |
| Addon | `cit_mail_presence_guard` · `20.0.3.0.0` · LGPL-3.0-only |
| Target | Odoo 20.0, single-process `ThreadedServer`, PostgreSQL 17 at repeatable read |
| Dependencies | Odoo `bus` and `mail`, ORM and tools, Python standard library. No extra Python packages |
| Changes | No schema, cron, routes, access rules, core patches or server configuration |
| Unverified | Gevent, multiple workers, other releases and third-party overrides |

V2 close coordination is process-local. Reading a private weak registry cannot atomically exclude a new connection. A later SELECT in the same snapshot may miss an independent commit. An external writer can still cause `40001`. A row rewrite can cause a conservative skip. If the winning transaction fails, an earlier duplicate will not retry it.

## Reproduce the local checks

Use Python 3.12 from the repository root. The first command runs synthetic tests with in-memory stand-ins for sockets, cursors, ORM and notifications. It needs no network or server. The optional second command reads an existing Odoo source directory containing `addons/` and `odoo/`.

```sh
python -B -m unittest discover -s checks -p "test_*.py" -v
python -B checks/check_source.py /path/to/odoo
```

The tests cover overlapping closes, different users and databases, reconnects, changes within one second, rollback, notification failures, uncertainty and log contents. They simulate database conflicts without executing SQL or sending real bus events.

The source check compares [11 files](checks/reviewed.json) with [the reviewed upstream revision](https://github.com/odoo/odoo/commit/584274055470c2b7c068658e8ac4aaef51cce558) after normalizing CRLF. Missing or changed files produce a nonzero exit code. Matching files alone cannot validate runtime behavior.

## Before enabling installation

A separate integration run still needs to compare normal disconnects and shutdowns with one to four sockets per user, unrelated users and guests. Verify active peers, rapid reconnects, real notifications, chat, automatic refresh, shutdown time, pool usage and both Odoo and PostgreSQL logs. Recheck private APIs and installed overrides after an upgrade.

[LGPL version 3](LICENSE) incorporates [GPL version 3](COPYING). Independent project with no affiliation to Odoo S.A.
