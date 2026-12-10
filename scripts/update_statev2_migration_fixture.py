#!/usr/bin/env python3
"""Regenerates tests/fixtures/statev2_migration/expected.json from the pinned reference.

The reference's own migrator migrates the fixture home (schema_119.sql plus seed.sql) from 119,
120 and 121 to its head (see scripts/reference_statev2_migrate.mjs), and the database it leaves is
written as the expected result. src/statev2/migrate_tests.rs migrates the same home with this
server's port of those migrations and compares the two.

Usage: scripts/update_statev2_migration_fixture.py <reference checkout> [--check]
"""
import pathlib
import subprocess
import sys
import tempfile

ROOT = pathlib.Path(__file__).resolve().parent.parent
TARGET = ROOT / "tests/fixtures/statev2_migration/expected.json"


def main() -> int:
    checkout = sys.argv[1]
    check = "--check" in sys.argv[2:]
    with tempfile.TemporaryDirectory() as directory:
        output = pathlib.Path(directory) / "expected.json"
        subprocess.run(
            ["node", str(ROOT / "scripts/reference_statev2_migrate.mjs"), checkout, directory, str(output)],
            check=True,
            stdout=subprocess.DEVNULL,
        )
        text = output.read_bytes()
    if check:
        if TARGET.read_bytes() != text:
            print(f"{TARGET.relative_to(ROOT)} is out of date; run {sys.argv[0]} {checkout}")
            return 1
        return 0
    TARGET.write_bytes(text)
    return 0


if __name__ == "__main__":
    sys.exit(main())
