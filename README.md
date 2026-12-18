# CIT Mail Presence Guard

[Български](README.bg.md) · [Code](cit_mail_presence_guard/models.py) · [Tests](checks/test_guard.py)

**Research preview for Odoo 20.0. Installation and automatic activation are disabled.** Only offline Python tests with synthetic records have run. This repository provides no assurance of compatibility with a running Odoo server.

## What fails

Different WebSockets can share a single user presence. During a graceful shutdown, several independent transactions can try to mark the same row offline. PostgreSQL may abort one of them with SQLSTATE `40001` at repeatable read. A PostgreSQL error and the corresponding WebSocket traceback can describe the same failed write.

1. [The bus shutdown handler](https://github.com/odoo/odoo/blob/584274055470c2b7c068658e8ac4aaef51cce558/addons/bus/websocket.py#L993-L1022) asks multiple sockets to close. [Termination](https://github.com/odoo/odoo/blob/584274055470c2b7c068658e8ac4aaef51cce558/addons/bus/websocket.py#L543-L547) gives each close callback a cursor.
2. [Mail's close hook](https://github.com/odoo/odoo/blob/584274055470c2b7c068658e8ac4aaef51cce558/addons/mail/models/ir_websocket.py#L92-L100) assigns the offline status. [Presence constraints and write](https://github.com/odoo/odoo/blob/584274055470c2b7c068658e8ac4aaef51cce558/addons/mail/models/mail_presence.py#L37-L56) associate each user or guest with a single row and notify changes.
3. [Cursor exit](https://github.com/odoo/odoo/blob/584274055470c2b7c068658e8ac4aaef51cce558/odoo/sql_db.py#L331-L337) can [flush and commit](https://github.com/odoo/odoo/blob/584274055470c2b7c068658e8ac4aaef51cce558/odoo/sql_db.py#L554-L574) after the hook returns. Catching an exception only around the assignment misses a deferred failure. [Activity updates](https://github.com/odoo/odoo/blob/584274055470c2b7c068658e8ac4aaef51cce558/addons/mail/models/mail_presence.py#L63-L94) have their own transaction handling.

## Prototype behavior

* The inherited close method calls its parent once, with the original cookies. A scoped marker identifies this cursor and user. A context flag supplied by a client cannot activate it.
* Intercept only a standard privileged, single-row write of `status=offline` for the same authenticated user during that call. Skip a redundant offline write. Guests, other users, pending changes, custom statuses and unrelated writes follow the original path.
* Capture the primary key and a short-lived version from a parameterized SELECT. Register a callback after commit. A rollback clears it. No cookies or original recordsets are retained by the callback.
* Serialize callbacks per database and presence ID within the process. Open a fresh transaction **after** acquiring the lock. Compare the row's owner, status, [xmin and ctid](https://www.postgresql.org/docs/17/ddl-system-columns.html) to the observed version. A missing or changed row cancels the stale update. Only the primary key identifies the row.
* Use a regular ORM write for an unchanged row so the native notification code can run. On a serialization failure, [retry the entire fresh transaction](https://www.postgresql.org/docs/17/mvcc-serialization-failure-handling.html) up to [Odoo's attempt limit](https://github.com/odoo/odoo/blob/584274055470c2b7c068658e8ac4aaef51cce558/odoo/http/retrying.py#L23). Surface exhausted retries, other errors and failures after commit. Never replay the original WebSocket handler.

## Compatibility and limits

| Area | Scope |
| --- | --- |
| Addon | `cit_mail_presence_guard` · `20.0.1.0.0` · LGPL-3.0-only |
| Target | Odoo 20.0, single threaded-server process, PostgreSQL 17 at repeatable read |
| Runtime imports | Odoo `bus`, `mail`, Odoo ORM and tools, psycopg2, Python standard library |
| Offline checks | Python 3.12 standard library. No service, database, network or installation needed |
| Changes | No schema, cron, routes, access rules, core patches or server configuration |

**Known trade-offs.** The hook runs on ordinary disconnects too. The new status becomes visible after the parent transaction commits. There is a gap if the process exits or a callback fails. Each eligible close costs extra reads and potentially an additional transaction. Other extensions may assume synchronous writes, depend on the original context, or have side effects when called twice. Review any custom close and presence overrides before considering installation.

The guard detects changes visible after its initial snapshot. It cannot infer whether a second socket is still active, or whether activity already visible in that snapshot belongs to a reconnect. A physical row rewrite can also cause a conservative skip. It does not coordinate locks across processes or prevent database logs from independent writers. Normal online and away polling remains unchanged. Gevent, multiple workers, guest-specific behavior, other releases and third-party extensions have no integration coverage.

## Run the offline checks

From the repository root, run the first command for the synthetic suite. The optional second command compares nine source files from a local Odoo checkout with [the reviewed upstream revision](https://github.com/odoo/odoo/commit/584274055470c2b7c068658e8ac4aaef51cce558). It reads files only. A changed or missing file returns a nonzero exit code and warrants review. Matching files alone cannot validate runtime behavior.

```sh
python -B -m unittest discover -s checks -p "test_*.py" -v
python -B checks/check_source.py /path/to/odoo
```

The tests exercise the adapter using fake cursors and native-write stand-ins. They cover competing closes, independent keys, rollback, newer activity, reuse of IDs, retry exhaustion, late notification failures and scope isolation. They do not execute SQL or deliver bus events.

## Evidence needed before release

In an explicitly authorized integration run, compare one socket with two to four independent sockets for the same user, plus unrelated users and guests. Verify the last disconnect, a still-active client, rapid reconnects, native notifications, chat, automatic refresh, shutdown latency, connection usage and errors in both Odoo and PostgreSQL. Recheck installed overrides and source drift after upgrades. Installation should remain disabled pending those results.

[LGPL version 3](LICENSE) incorporates [GPL version 3](COPYING). Independent project. No affiliation with Odoo S.A.
