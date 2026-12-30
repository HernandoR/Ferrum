#!/usr/bin/env python3
"""Compare `workspace.scanFolders` and `workspace.listFolders` on the reference and the Rust server.

The fixture is a project folder that holds repositories, alongside the cases each RPC leaves out
or treats in its own way:
- `a` and `b`: repositories directly inside it.
- `services/api`: a repository one level down, inside a plain folder.
- A hidden repository is included, hidden wrappers and Mix dependencies are skipped.
- `linked`: a linked worktree of `a` (its `.git` is a file).
- `vendor/sub`: a repository the project's `.gitmodules` lists as a submodule.
- `alias`: a link to `a`.
- `ignored`: a repository the project's `t3.json` `ignoreRepositories` names.
- a `.code-workspace` file (JSON with comments) listing `../outside` (a repository outside the
  project), `a` again, `notes` (a plain folder, renamed) and a missing folder.

The checks:
- scan of the project folder, of a plain folder holding one repository, and of a folder that
  does not exist;
- list of the project, and of a project that does not exist.

Paths are compared relative to each server's home. All data is local and fake.
"""
import argparse
from contextlib import ExitStack
import json
import os
from pathlib import Path
import subprocess
from tempfile import TemporaryDirectory

from parity_harness import assert_nothing_escaped, isolated_git_env
from project_favicon_parity import Server

GIT_ENV = {}


def git(*args):
    subprocess.run(["git", *args], env={**os.environ, **GIT_ENV},  # parity-env: git, not a T3 server
                   check=True, capture_output=True, text=True)


def repository(path):
    path.mkdir(parents=True, exist_ok=True)
    git("init", "-qb", "main", str(path))
    (path / "README.md").write_text(f"{path.name}\n")
    git("-C", str(path), "add", ".")
    git("-C", str(path), "-c", "user.email=test@example.test", "-c", "user.name=Parity", "commit", "-qm", "Fixture")


def fixture(home):
    project = home / "projects" / "workspace"
    for name in ("a", "b", "services/api", ".hidden", ".cache/nested", "deps/package", "node_modules/dep", "vendor/sub", "ignored"):
        repository(project / name)
    git("-C", str(project / "a"), "worktree", "add", "-q", str(project / "linked"), "-b", "linked")
    (project / ".gitmodules").write_text('[submodule "sub"]\n\tpath = vendor/sub\n\turl = ./vendor/sub\n')
    (project / "t3.json").write_text(json.dumps({"ignoreRepositories": ["ignored"]}))
    (project / "alias").symlink_to(project / "a")
    (project / "notes").mkdir()
    (project / "notes" / "todo.md").write_text("todo\n")
    repository(home / "projects" / "outside")
    (project / "mix.exs").touch()
    (project / "a.code-workspace").write_text("{")
    (project / "team.code-workspace").write_text(
        '{\n  // the team\'s folders\n  "folders": [\n    {"path": "../outside"},\n    {"path": "a"},\n'
        '    {"path": "notes", "name": "  Notes  "},\n    {"path": "gone"},\n  ],\n}\n')
    plain = home / "projects" / "plain"
    repository(plain / "one")
    return project, plain


def observe(command, home):
    project, plain = fixture(home)
    with ExitStack() as stack:
        server = Server(stack, command, home, {**GIT_ENV})
        server.mutate({"type": "project.create", "commandId": "create-folders", "projectId": "folders",
                       "title": "Folders", "workspaceRoot": str(project)})
        result = {
            "scan project": server.rpc("workspace.scanFolders", {"workspaceRoot": str(project)}),
            "scan plain folder": server.rpc("workspace.scanFolders", {"workspaceRoot": str(plain)}),
            "scan missing folder": server.rpc("workspace.scanFolders", {"workspaceRoot": str(home / "nowhere")}),
            "list project": server.rpc("workspace.listFolders", {"projectId": "folders"}),
            "list missing project": server.rpc("workspace.listFolders", {"projectId": "missing"}),
        }
    return json.loads(json.dumps(result).replace(str(home), "<home>"))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--original-command", required=True)
    parser.add_argument("--rust-command", required=True)
    args = parser.parse_args()
    with TemporaryDirectory() as directory:
        root = Path(directory)
        GIT_ENV.update(isolated_git_env(root / "git"))
        reference = observe(args.original_command, root / "reference")
        rust = observe(args.rust_command, root / "rust")
    assert_nothing_escaped()
    failures = 0
    for key in reference:
        same = reference[key] == rust.get(key)
        failures += not same
        print(f"{'PASS' if same else 'FAIL'} {key}")
        if not same:
            print(f"  reference {json.dumps(reference[key])[:2500]}\n  rust      {json.dumps(rust.get(key))[:2500]}")
    print(f"{len(reference) - failures}/{len(reference)} workspace folder checks matched")
    return int(failures != 0)


if __name__ == "__main__":
    raise SystemExit(main())
