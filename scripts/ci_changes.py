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
import ast
from fnmatch import fnmatch
import os
from pathlib import Path
import re
import subprocess
import sys

ROOT = Path(__file__).resolve().parent.parent
SCRIPTS = ROOT / "scripts"
JOBS = ("rust", "parity", "workers")

# Files no CI job reads: prose, the license, the install script (scripts/install_test.py runs by
# hand), and the Performance workflow's own files. Markdown under src/ is compiled in
# (include_str!), so only README.md, docs/ and other top-level Markdown count as prose.
NO_JOB = (
    "README.md",
    "docs/*",
    "LICENSE",
    "install",
    "scripts/install_test.py",
    "scripts/preswap_smoke.py",
    ".gitignore",
    ".gitattributes",
    ".github/workflows/perf.yml",
    "scripts/perf_compare.py",
    "scripts/perf_compare_test.py",
)

# Paths that only some jobs read. Anything else (src/, contracts/, tests/, Cargo.*, ...) needs all.
ONLY = {
    # A separate Cargo project with its own lock file, built only by workers.yml.
    "workers/*": {"workers"},
    ".github/workflows/workers.yml": {"workers"},
    # The workers suites run only in workers.yml; check_parity_shards.py (rust job) reads them.
    "scripts/workers_*.py": {"rust", "workers"},
    # Not a dependency of the server the parity shards build.
    "agentd/*": {"rust"},
    # Tested by the rust job (scripts/perf_gate_test.sh); run by the Performance workflow.
    "scripts/perf_gate.sh": {"rust"},
    "scripts/perf_gate_test.sh": {"rust"},
    ".github/workflows/parity.yml": {"rust", "parity"},
}


def workers_scripts():
    """The scripts/ files the workers parity suites use: the modules they import, and the other
    files (drivers, fixtures, fakes) their modules name."""
    names = {path.name for path in SCRIPTS.iterdir() if path.is_file()}
    pending = sorted(name for name in names if re.fullmatch(r"workers_\w+\.py", name))
    seen = set()
    while pending:
        name = pending.pop()
        if name in seen:
            continue
        seen.add(name)
        text = (SCRIPTS / name).read_text(errors="replace")
        # A named .py file is only mentioned (a suite list, a docstring); imports are what count.
        used = {token for token in re.findall(r"[\w.-]+", text) if token in names and not token.endswith(".py")}
        if name.endswith(".py"):
            for node in ast.walk(ast.parse(text)):
                if isinstance(node, ast.Import):
                    used.update(f"{alias.name}.py" for alias in node.names)
                elif isinstance(node, ast.ImportFrom) and node.module:
                    used.add(f"{node.module}.py")
        pending.extend(sorted((used & names) - seen))
    return {f"scripts/{name}" for name in seen}


def jobs_for(path, workers_files):
    """The jobs a change to `path` needs."""
    if path == "scripts/ci_changes.py":
        return set(JOBS)
    if any(fnmatch(path, pattern) for pattern in NO_JOB) or ("/" not in path and path.endswith(".md")):
        return set()
    for pattern, jobs in ONLY.items():
        if fnmatch(path, pattern):
            return set(jobs)
    if path.startswith("scripts/"):
        # check_parity_shards.py (rust job) reads every script; the workers job uses only the files
        # its suites import or name.
        return {"rust", "parity"} | ({"workers"} if path in workers_files else set())
    return set(JOBS)


def classify(paths):
    if paths is None:
        return dict.fromkeys(JOBS, True)
    workers_files = workers_scripts()
    needed = set()
    for path in paths:
        needed |= jobs_for(path, workers_files)
    return {job: job in needed for job in JOBS}


def gh_lines(*args):
    out = subprocess.run(["gh", "api", *args], check=True, capture_output=True, text=True).stdout
    return [line for line in out.splitlines() if line]


def changed_files():
    """The changed paths (both sides of a rename), or None to run everything."""
    event = os.environ.get("EVENT")
    repo = os.environ.get("REPOSITORY")
    files = ".filename, (.previous_filename // empty)"
    if event == "pull_request":
        return gh_lines(f"repos/{repo}/pulls/{os.environ['PULL_REQUEST']}/files", "--paginate", "--jq", f".[] | {files}")
    if event == "push":
        compare = f"repos/{repo}/compare/{os.environ['BEFORE']}...{os.environ['AFTER']}"
        try:
            status = gh_lines(compare, "--jq", ".status")
        except subprocess.CalledProcessError:
            status = []
        # A new branch (an all-zero `before`) or a force push is not "ahead".
        if status != ["ahead"]:
            print(f"Push not comparable to its previous commit ({status or 'no answer'}): running everything.")
            return None
        paths = gh_lines(compare, "--paginate", "--jq", f".files[] | {files}")
        return None if len(paths) >= 300 else paths
    print(f"Event {event!r}: running everything.")
    return None


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--files", action="store_true", help="read the changed paths from stdin")
    args = parser.parse_args()
    paths = [line.strip() for line in sys.stdin if line.strip()] if args.files else changed_files()
    if paths is not None:
        print("Changed files:", *paths, sep="\n  ")
        if not paths:
            paths = None  # Nothing listed: run everything rather than trust an empty answer.
    result = classify(paths)
    lines = [f"{job}={str(result[job]).lower()}" for job in JOBS]
    print(*lines, sep="\n")
    if os.environ.get("GITHUB_OUTPUT"):
        with open(os.environ["GITHUB_OUTPUT"], "a") as out:
            out.write("".join(f"{line}\n" for line in lines))


if __name__ == "__main__":
    main()
