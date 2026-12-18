# SPDX-License-Identifier: LGPL-3.0-only
"""Compare a source directory to the reviewed Git blobs without importing Odoo."""

import argparse
import hashlib
import json
from pathlib import Path


def blob_id(path):
    data = path.read_bytes().replace(b"\r\n", b"\n")
    header = f"blob {len(data)}\0".encode("ascii")
    return hashlib.sha1(header + data, usedforsecurity=False).hexdigest()


def compare(root, blobs):
    for name, expected in blobs.items():
        path = root / name
        if not path.is_file():
            yield name, "missing"
        elif blob_id(path) != expected:
            yield name, "changed"
        else:
            yield name, "match"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("source", type=Path, help="Odoo source root containing addons/ and odoo/")
    source = parser.parse_args().source
    review = json.loads(Path(__file__).with_name("reviewed.json").read_text(encoding="utf-8"))
    print("Reviewed upstream revision", review["ref"])
    results = list(compare(source, review["blobs"]))
    for name, outcome in results:
        print(outcome, name)
    return int(any(outcome != "match" for _, outcome in results))


if __name__ == "__main__":
    raise SystemExit(main())
