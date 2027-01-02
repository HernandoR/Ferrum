#!/usr/bin/env python3
"""A thread launched in a new worktree from the client (orchestration.launchThread with
workspaceStrategy {type: "worktree"}), as the desktop's "new worktree" send does, on the reference
and on the Rust server, and both must answer the same.

Each flow makes a project folder, launches a thread there with a first message to a fake Codex,
and waits for its run to end. Compared: the launch's reply, the thread's worktree path (relative
to the server's home) and branch, the run's workspace preparation and status, the folder the
fake CLI ran in, and what is on disk at the worktree path (a Git worktree of the project on the
named branch). All data is fake: temporary homes, local repositories and a fake CLI.

Flows:
- single repository: the project folder is a Git repository on `main`; the launch names
  `baseRef: "main"` and `branch: "feature"`.
- generated branch: the same, naming no branch: the worktree gets a temporary branch under the respective brand.
- missing base: `baseRef` names no branch, tag or commit: refused, and no thread is made.
- existing branch: the named branch already exists in the project: refused the same way.
- task folder: the project folder is no repository but holds three (`a`, `b`, `services/api`),
  a file and a plain folder; `baseRef: "HEAD"`, `branch: "feature"`. Compared too: the
  folder `workspace.taskFolder` names (its repositories sorted), and its layout: links to the
  project's other entries, and each repository a worktree on `feature`.
- task folder with one repository: the same with `repositories: [a]`: the others are absent.
- task folder in a repository: the project folder is itself a repository (its nested
  repositories `a` and `services/api` untracked in it): the folder is the project's own
  worktree on `feature`, with the nested repositories' worktrees inside.
- remove task folder: the task folder flow's folder removed with `vcs.removeWorktree` (as the
  desktop removes a thread's worktree): every repository's worktree goes, and the folder and
  its record, but not the branches.
- remove dirty task folder: the same with a file changed in `b`'s worktree: refused without
  `force` (`b` kept with the reason, the others removed), then removed with it.
- remove task folder in a repository: the repository project's folder removed the same way.
- add repository: the task folder flow with `repositories: [a]`, then
  `workspace.addTaskFolderRepository` adds `b` (started at its default branch) and
  `services/api` (whose `feature` branch already exists, so it is checked out). Refused: `a`
  again, a folder that is no repository, and a thread that does not exist.
"""
import argparse
from contextlib import ExitStack
import json
import os
from pathlib import Path
import re
import secrets
import subprocess
from tempfile import TemporaryDirectory
import time

from client_thread_parity import FIXTURES, GIT_ISOLATION, write_fake_clis
from link_request_parity import TIME, UUID, Server
from parity_harness import PROVIDER_CLIS, RELAY_TOOLS, encode, http, isolated_git_env, path_without

PROJECT = "project:launch"
LAUNCHED = "thread:launched"


def git(*args, cwd=None):
    return subprocess.run(["git", *args], cwd=cwd, env={**os.environ, **GIT_ISOLATION},  # parity-env: git, not a T3 server
                          check=True, capture_output=True, text=True).stdout.strip()


def repository(path, files=("README.md",)):
    path.mkdir(parents=True, exist_ok=True)
    git("init", "-qb", "main", str(path))
    for name in files:
        (path / name).write_text(f"{name} in {path.name}\n")
    git("-C", str(path), "add", ".")
    git("-C", str(path), "-c", "user.email=test@example.test", "-c", "user.name=Parity",
        "commit", "-qm", "Fixture")


def projection(server, thread):
    return server.rpc("orchestration.getThreadProjection", {"threadId": thread}).get("value", {})


def wait_for(server, thread, done, seconds=60):
    deadline = time.monotonic() + seconds
    while True:
        current = projection(server, thread)
        if done(current) or time.monotonic() > deadline:
            return current
        time.sleep(0.25)


def settled(current):
    runs = current.get("runs", [])
    return bool(runs) and all(
        r.get("status") not in ("preparing", "starting", "running", "waiting", "queued") for r in runs)


def on_disk(path):
    """What is at a worktree path: whether it exists, is a Git worktree (a `.git` file) and on
    which branch, and its top-level entries (a link shown with its target)."""
    if not path or not Path(path).exists():
        return {"exists": False}
    root = Path(path)
    entries = {}
    for entry in sorted(root.iterdir()):
        if entry.name == ".git":
            continue
        entries[entry.name] = (f"link -> {os.readlink(entry)}" if entry.is_symlink()
                               else "dir" if entry.is_dir() else "file")
    git_entry = root / ".git"
    branch = None
    if git_entry.exists():
        try:
            branch = git("-C", str(root), "rev-parse", "--abbrev-ref", "HEAD")
        except subprocess.CalledProcessError:
            branch = "<unreadable>"
    return {"exists": True, "git": "file" if git_entry.is_file() else "dir" if git_entry.is_dir() else None,
            "branch": branch, "entries": entries}


def launch_in(server, root, log, folder, strategy):
    status, _, _ = http(server.url, "POST", "/api/projects/mutate", encode({
        "type": "project.create", "commandId": "create-project", "projectId": PROJECT,
        "title": "Launch", "workspaceRoot": str(folder)}),
        {"Cookie": server.cookie, "Content-Type": "application/json"})
    record = {"project created": status}
    launched = server.rpc("orchestration.launchThread", {
        "commandId": "launch", "threadId": LAUNCHED, "projectId": PROJECT, "title": "Launched",
        "modelSelection": {"instanceId": "codex", "model": "fixture"}, "runtimeMode": "full-access",
        "interactionMode": "default", "workspaceStrategy": strategy,
        "initialMessage": {"text": "Hello from the worktree", "attachments": []}})
    record["launch"] = {"_tag": launched.get("_tag"), "threadId": launched.get("value", {}).get("threadId"),
                        "error": launched.get("cause") if launched.get("_tag") != "Success" else None}
    final = wait_for(server, LAUNCHED, settled, seconds=60 if launched.get("_tag") == "Success" else 1)
    thread = final.get("thread", {})
    record["thread"] = {"worktreePath": thread.get("worktreePath"), "branch": thread.get("branch")}
    record["runs"] = [{"status": r.get("status"), "workspacePreparation": r.get("workspacePreparation")}
                      for r in final.get("runs", [])]
    record["worktree on disk"] = on_disk(thread.get("worktreePath"))
    return record


def single_repository(server, root, log, tmp):
    folder = root / "projects" / "app"
    repository(folder)
    return launch_in(server, root, log, folder,
                  {"type": "worktree", "baseRef": "main", "branch": "feature"})


def generated_branch(server, root, log, tmp):
    folder = root / "projects" / "app"
    repository(folder)
    return launch_in(server, root, log, folder, {"type": "worktree", "baseRef": "main"})


def missing_base(server, root, log, tmp):
    folder = root / "projects" / "app"
    repository(folder)
    record = launch_in(server, root, log, folder,
                    {"type": "worktree", "baseRef": "no-such-branch", "branch": "feature"})
    # Refused before any thread exists.
    record["thread read"] = server.rpc("orchestration.getThreadProjection",
                                       {"threadId": LAUNCHED}).get("_tag")
    return record


def existing_branch(server, root, log, tmp):
    folder = root / "projects" / "app"
    repository(folder)
    git("-C", str(folder), "branch", "feature")
    record = launch_in(server, root, log, folder,
                    {"type": "worktree", "baseRef": "main", "branch": "feature"})
    record["thread read"] = server.rpc("orchestration.getThreadProjection",
                                       {"threadId": LAUNCHED}).get("_tag")
    return record


def layout(path, depth=0):
    """A task folder's tree, two levels deep: each entry a link (with its target), a worktree
    (with its branch), or a folder (with what it holds)."""
    root = Path(path)
    out = {}
    for entry in sorted(root.iterdir()) if root.is_dir() else []:
        if entry.name == ".git":
            continue
        if entry.is_symlink():
            out[entry.name] = f"link -> {os.readlink(entry)}"
        elif (entry / ".git").is_file():
            out[entry.name] = f"worktree on {git('-C', str(entry), 'rev-parse', '--abbrev-ref', 'HEAD')}"
        elif entry.is_dir():
            out[entry.name] = layout(entry, depth + 1) if depth < 2 else "dir"
        else:
            out[entry.name] = "file"
    return out


def plain_folder_with_repositories(root):
    folder = root / "projects" / "workspace"
    folder.mkdir(parents=True)
    (folder / "AGENTS.md").write_text("Notes for agents\n")
    (folder / "notes").mkdir()
    (folder / "notes" / "todo.md").write_text("todo\n")
    for name in ("a", "b", "services/api"):
        repository(folder / name)
    (folder / "services" / "README.md").write_text("services\n")
    return folder


def task_folder_flow(server, root, log, strategy):
    folder = plain_folder_with_repositories(root)
    record = launch_in(server, root, log, folder, strategy)
    path = record["thread"]["worktreePath"]
    found = server.rpc("workspace.taskFolder", {"worktreePath": path or ""}).get("value", {})
    task = found.get("taskFolder")
    if isinstance(task, dict):
        task = {**task, "repositories": sorted(task.get("repositories", []), key=lambda r: r["worktreePath"])}
    record["task folder"] = task
    record["task folder layout"] = layout(path) if path else None
    # Not a Git repository itself, so the project's own checkout has no worktree list to show.
    record["worktree on disk"] = {"exists": bool(path) and Path(path).exists()}
    return record


def task_folder(server, root, log, tmp):
    return task_folder_flow(server, root, log, {"type": "worktree", "baseRef": "HEAD", "branch": "feature"})


def task_folder_selected(server, root, log, tmp):
    folder_path = root / "projects" / "workspace" / "a"
    return task_folder_flow(server, root, log, {"type": "worktree", "baseRef": "HEAD", "branch": "feature",
                                                "repositories": [{"path": str(folder_path)}]})


def task_folder_in_repository(server, root, log, tmp):
    folder = root / "projects" / "monorepo"
    repository(folder, files=("README.md", "AGENTS.md"))
    for name in ("a", "services/api"):
        repository(folder / name)
    (folder / "scratch.txt").write_text("untracked\n")
    record = launch_in(server, root, log, folder, {"type": "worktree", "baseRef": "main", "branch": "feature"})
    path = record["thread"]["worktreePath"]
    found = server.rpc("workspace.taskFolder", {"worktreePath": path or ""}).get("value", {})
    task = found.get("taskFolder")
    if isinstance(task, dict):
        task = {**task, "repositories": sorted(task.get("repositories", []), key=lambda r: r["worktreePath"])}
    record["task folder"] = task
    record["task folder layout"] = layout(path) if path else None
    record["project worktrees"] = sorted(
        line.split(" ", 1)[1].replace(str(root), "<root>")
        for line in git("-C", str(folder), "worktree", "list", "--porcelain").splitlines()
        if line.startswith("branch "))
    return record


def removal_state(server, folder, path, repositories):
    """After a removal: the folder's record, what is left at its path, and each repository's
    registered worktrees and whether it still has the thread's branch."""
    found = server.rpc("workspace.taskFolder", {"worktreePath": path or ""}).get("value", {})
    # As on launch, discovery order varies even between reference reads.
    # Compare every repository field, retaining duplicate entries.
    task = found.get("taskFolder")
    if isinstance(task, dict) and isinstance(task.get("repositories"), list):
        task = {**task, "repositories": sorted(task["repositories"], key=lambda r: r["worktreePath"])}
    state = {"task folder": task, "folder exists": bool(path) and Path(path).exists(),
             "layout": layout(path) if path and Path(path).exists() else None}
    for name in repositories:
        repo = folder / name if name != "." else folder
        listed = git("-C", str(repo), "worktree", "list", "--porcelain").splitlines()
        state[f"{name} worktrees"] = len([line for line in listed if line.startswith("worktree ")])
        state[f"{name} has feature"] = bool(git("-C", str(repo), "branch", "--list", "feature"))
    return state


def remove_folder(server, folder, path, force):
    removed = server.rpc("vcs.removeWorktree", {"cwd": str(folder), "path": path or "", "force": force})
    return {"_tag": removed.get("_tag"), "value": removed.get("value"),
            "error": removed.get("cause") if removed.get("_tag") != "Success" else None}


def remove_task_folder(server, root, log, tmp):
    record = task_folder(server, root, log, tmp)
    folder = root / "projects" / "workspace"
    path = record["thread"]["worktreePath"]
    record["remove"] = remove_folder(server, folder, path, False)
    record["after remove"] = removal_state(server, folder, path, ("a", "b", "services/api"))
    return record


def remove_dirty_task_folder(server, root, log, tmp):
    record = task_folder(server, root, log, tmp)
    folder = root / "projects" / "workspace"
    path = record["thread"]["worktreePath"]
    if path:
        (Path(path) / "b" / "README.md").write_text("changed in the task folder\n")
    record["remove"] = remove_folder(server, folder, path, False)
    record["after remove"] = removal_state(server, folder, path, ("a", "b", "services/api"))
    record["forced remove"] = remove_folder(server, folder, path, True)
    record["after forced remove"] = removal_state(server, folder, path, ("a", "b", "services/api"))
    return record


def remove_task_folder_in_repository(server, root, log, tmp):
    record = task_folder_in_repository(server, root, log, tmp)
    folder = root / "projects" / "monorepo"
    path = record["thread"]["worktreePath"]
    record["remove"] = remove_folder(server, folder, path, False)
    record["after remove"] = removal_state(server, folder, path, (".", "a", "services/api"))
    return record


def sorted_folder(found):
    task = found.get("value") if found.get("_tag") == "Success" else None
    if isinstance(task, dict):
        task = {**task, "repositories": sorted(task.get("repositories", []), key=lambda r: r["worktreePath"])}
    return {"_tag": found.get("_tag"), "value": task,
            "error": found.get("cause") if found.get("_tag") != "Success" else None}


def add_repository(server, root, log, tmp):
    record = task_folder_selected(server, root, log, tmp)
    folder = root / "projects" / "workspace"
    path = record["thread"]["worktreePath"]
    git("-C", str(folder / "services" / "api"), "branch", "feature")

    def add(thread, repository):
        return sorted_folder(server.rpc("workspace.addTaskFolderRepository",
                                        {"threadId": thread, "repositoryPath": str(repository)}))

    record["add b"] = add(LAUNCHED, folder / "b")
    record["add services/api"] = add(LAUNCHED, folder / "services" / "api")
    record["add a again"] = add(LAUNCHED, folder / "a")
    record["add a plain folder"] = add(LAUNCHED, folder / "notes")
    record["add to a missing thread"] = add("thread:missing", folder / "b")
    record["layout after adding"] = layout(path) if path else None
    record["branches after adding"] = {
        name: bool(git("-C", str(folder / name), "branch", "--list", "feature"))
        for name in ("a", "b", "services/api")}
    return record


FLOWS = (("single repository", single_repository),
         ("add repository", add_repository),
         ("remove task folder", remove_task_folder),
         ("remove dirty task folder", remove_dirty_task_folder),
         ("remove task folder in a repository", remove_task_folder_in_repository),
         ("task folder in a repository", task_folder_in_repository),
         ("task folder", task_folder),
         ("task folder with one repository", task_folder_selected),
         ("existing branch", existing_branch),
         ("generated branch", generated_branch),
         ("missing base", missing_base))


def mask(value, tmp):
    text = json.dumps(value, sort_keys=True)
    for side in ("original", "rust"):
        text = text.replace(f"{tmp}/{side}", "<home>")
    # The worktree folder's own name carries a hash of the project and branch; a branch the
    # launch did not name is random, under not3 in the fork and t3 in the reference.
    text = re.sub(r"-[0-9a-f]{16}(-\d+)?", "-<hash>", text)
    text = re.sub(r"(?:not3|t3)([/-])[0-9a-f]{8}", r"t3\1<hex>", text)
    return json.loads(TIME.sub("<time>", UUID.sub("<uuid>", text)))


def start(stack, side, flow, command, tmp):
    fake_bin = tmp / f"{side}-{flow}-bin"
    write_fake_clis(fake_bin, {"codex"})
    log = tmp / f"{side}-{flow}-provider.log"
    env = {**GIT_ISOLATION, "FAKE_PROVIDER_CLI": str(FIXTURES / "fake_cli.py"), "FAKE_PROVIDER_LOG": str(log),
           "FAKE_PROVIDER_SCENARIO": str(FIXTURES / "codex_turn.json"),
           "PATH": os.pathsep.join([str(fake_bin), path_without(PROVIDER_CLIS | RELAY_TOOLS, tmp / f"{side}-{flow}-hidden")])}
    root = tmp / side / flow
    return Server(stack, command, root, secrets.token_urlsafe(32), secrets.token_bytes(32), env), root, log


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--original-command", required=True)
    parser.add_argument("--rust-command", required=True)
    parser.add_argument("--dump", type=Path, help="write both servers' answers here as JSON")
    args = parser.parse_args()
    results = {}
    with TemporaryDirectory() as tmp:
        tmp = Path(tmp)
        GIT_ISOLATION.update(isolated_git_env(tmp / "git"))
        for side, command in (("original", args.original_command), ("rust", args.rust_command)):
            record = {}
            for flow, run in FLOWS:
                with ExitStack() as stack:
                    server, root, log = start(stack, side, flow.replace(" ", "-"), command, tmp)
                    record.update({f"{flow}: {name}": value for name, value in run(server, root, log, tmp).items()})
            results[side] = mask(record, tmp)
    if args.dump:
        args.dump.write_text(json.dumps(results, indent=1, sort_keys=True))
    failures = 0
    original, rust = results["original"], results["rust"]
    for name in original:
        same = original[name] == rust.get(name)
        failures += not same
        print(f"{'PASS' if same else 'FAIL'} {name}")
        if not same:
            print(f"  original {json.dumps(original[name])[:2500]}\n  rust     {json.dumps(rust.get(name))[:2500]}")
    print(f"{len(original) - failures}/{len(original)} worktree launch checks matched across the reference and the Rust server")
    return int(failures != 0)


if __name__ == "__main__":
    raise SystemExit(main())
