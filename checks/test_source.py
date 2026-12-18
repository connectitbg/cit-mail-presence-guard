# SPDX-License-Identifier: LGPL-3.0-only

import json
from pathlib import Path
import tempfile
import unittest

from check_source import compare


class SourceTests(unittest.TestCase):
    def test_change_missing_and_crlf(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / "plain").write_bytes(b"test content\n")
            (root / "windows").write_bytes(b"test content\r\n")
            (root / "changed").write_bytes(b"changed")
            # Git's published example blob for "test content" followed by LF.
            files = dict.fromkeys(("plain", "windows", "changed", "absent"),
                                  "d670460b4b4aece5915caf5c68d12f560a9fe3e4")
            self.assertEqual(dict(compare(root, files)), {
                "plain": "match", "windows": "match", "changed": "changed", "absent": "missing",
            })

    def test_review_map_has_relative_paths_and_full_git_ids(self):
        data = json.loads(Path(__file__).with_name("reviewed.json").read_text(encoding="utf-8"))
        self.assertRegex(data["ref"], r"^[0-9a-f]{40}$")
        self.assertTrue(data["blobs"])
        for name, blob in data["blobs"].items():
            self.assertFalse(Path(name).is_absolute())
            self.assertNotIn("..", Path(name).parts)
            self.assertRegex(blob, r"^[0-9a-f]{40}$")
