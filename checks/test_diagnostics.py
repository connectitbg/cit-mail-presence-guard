# SPDX-License-Identifier: LGPL-3.0-only
"""Correlation is per socket and event, with no identity, credentials or message content."""

import gc
from types import SimpleNamespace
import unittest
from weakref import ref

from fixtures_guard import load_package


adapter = load_package()
diag = adapter.diagnostics


class Socket:
    def __init__(self):
        self._session = "private-session"
        self.cookie = "private-cookie"
        self.body = "private-body"


class DiagnosticTests(unittest.TestCase):
    def test_trace_has_random_event_and_weak_connection(self):
        cursor = SimpleNamespace(connection=SimpleNamespace(get_backend_pid=lambda: 145))
        socket = Socket()
        seen = ref(socket)
        a = diag.Trace.begin(cursor, socket=socket)
        b = diag.Trace.begin(cursor, socket=socket)
        self.assertNotEqual(a.event, b.event)
        self.assertEqual(a.connection, b.connection)
        self.assertNotEqual(a.connection, diag.Trace.begin(cursor, socket=Socket()).connection)
        del socket
        gc.collect()
        self.assertIsNone(seen())
        self.assertFalse(diag._connections)
        with self.assertLogs(diag._logger, "DEBUG") as capture:
            a.log(1, "rolled_back")
            a.log(2, "committed")
        for line in capture.output:
            self.assertNotIn("private-", line)
            self.assertIn("pg_pid=145", line)
            self.assertIn("source=ws", line)
            self.assertIn(a.event, line)
            self.assertIn(a.connection, line)

    def test_no_socket_http_and_untraceable_connections(self):
        self.assertEqual(diag.Trace.begin(None).transport, "other")
        self.assertEqual(diag.Trace.begin(None, http=True).transport, "http")
        self.assertIsNone(diag.Trace.begin(None, socket=object()).connection)
        self.assertIsNone(diag.Trace.begin(None).backend)
