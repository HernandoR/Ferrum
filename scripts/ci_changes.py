#!/usr/bin/env python3
"""Decide which CI jobs a pull request or a push to main needs, from the files it changes.

Prints, and appends to $GITHUB_OUTPUT when set, three lines:

  rust=true|false     Rust validation (fmt, clippy, tests, inventories), .github/workflows/parity.yml
  parity=true|false   the parity shards, .github/workflows/parity.yml
  workers=true|false  the wasm32 build and its parity suites, .github/workflows/workers.yml

A job is skipped only when every changed file is known not to affect it; an unknown path runs
everything. The nightly run, manual runs, a push that is not a fast-forward of main, and a compare
that lists its 300-file maximum run everything.

Usage in CI: scripts/ci_changes.py (reads EVENT, PULL_REQUEST, BEFORE, AFTER and REPOSITORY, and
calls `gh api`). Locally: scripts/ci_changes.py --files < list-of-paths
"""

import argparse
import json
from fnmatch import fnmatch
import os
import subprocess
import sys

JOBS = ("rust", "parity", "workers")

# Narrow exceptions only. Shared scripts can load other files dynamically.
NO_JOB = ("README.md", "docs/*.md", "LICENSE")

# Paths that only some jobs read. Anything else (src/, contracts/, tests/, Cargo.*, ...) needs all.
ONLY = {
    # A separate Cargo project with its own lock file, built only by workers.yml.
    "workers/*": {"workers"},
    ".github/workflows/workers.yml": {"workers"},
    # The workers suites run only in workers.yml; check_parity_shards.py (rust job) reads them.
    "scripts/workers_*.py": {"rust", "workers"},
    # Not a dependency of the server the parity shards build.
    "agentd/*": {"rust"},
    # Checked by the inventory, shard coverage, and performance gate steps.
    "docs/agent-tools.md": {"rust"},
    "scripts/perf_compare.py": {"rust"},
    "scripts/perf_compare_test.py": {"rust"},
    "scripts/perf_gate.sh": {"rust"},
    "scripts/perf_gate_test.sh": {"rust"},
    ".github/workflows/parity.yml": {"rust", "parity"},
}


def jobs_for(path):
    for pattern, jobs in ONLY.items():
        if fnmatch(path, pattern):
            return jobs
    if any(fnmatch(path, pattern) for pattern in NO_JOB):
        return set()
    return set(JOBS)


def classify(paths):
    needed = set().union(*(jobs_for(path) for path in paths)) if paths else set(JOBS)
    return {job: job in needed for job in JOBS}


def changed_files():
    """Count both sides of renames. A truncated or unavailable list must run every job."""
    event = os.environ.get("EVENT")
    repo = os.environ.get("REPOSITORY")
    try:
        if event == "pull_request":
            endpoint = f"repos/{repo}/pulls/{os.environ['PULL_REQUEST']}/files?per_page=100"
            pages = json.loads(subprocess.check_output(["gh", "api", endpoint, "--paginate", "--slurp"]))
            files = [file for page in pages for file in page]
            if len(files) >= 3000:
                return None
        elif event == "push":
            endpoint = f"repos/{repo}/compare/{os.environ['BEFORE']}...{os.environ['AFTER']}"
            comparison = json.loads(subprocess.check_output(["gh", "api", endpoint]))
            files = comparison["files"]
            if comparison["status"] != "ahead" or len(files) >= 300:
                return None
        else:
            return None
        return [name for file in files for name in (file["filename"], file.get("previous_filename")) if name]
    except (subprocess.CalledProcessError, KeyError, ValueError, TypeError):
        return None


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--files", action="store_true", help="read the changed paths from stdin")
    args = parser.parse_args()
    paths = [line.strip() for line in sys.stdin if line.strip()] if args.files else changed_files()
    result = classify(paths)
    lines = [f"{job}={str(result[job]).lower()}" for job in JOBS]
    print(*lines, sep="\n")
    if os.environ.get("GITHUB_OUTPUT"):
        with open(os.environ["GITHUB_OUTPUT"], "a") as out:
            out.write("".join(f"{line}\n" for line in lines))


if __name__ == "__main__":
    main()
