#!/usr/bin/env python3
"""Rolling a conversation back to an earlier turn (`checkpoint.rollback`), on the reference and on
the Rust server.

A thread is launched in a new worktree of a project repository, and two fake Codex turns run in
it: the first writes `one.txt`, the second `two.txt`. The thread is then rolled back to the
first turn's checkpoint. The later turn is undone: its run becomes `rolled_back`, its checkpoint
`stale`, the provider thread's last run is the first again, and its turn items leave the
visible timeline. With files restored, `two.txt` is gone again.

Flows:
- rewind to turn 1: `restoreFiles` omitted.
- rewind to turn 1 without files: `restoreFiles: false`: the files stay.
- claude rewind to turn 1: the same two turns on a fake Claude Code (whose CLI stays running
  between turns), rolled back without files, then a third turn. Claude is sent nothing at the
  rollback: its CLI closes, the provider thread's head becomes turn 1's last message, and the
  third turn's new CLI resumes the session at it (`--resume-session-at`). Compared too: the
  head after the rollback and after the third turn (named by its turn), and each launch's
  session arguments.

Compared after the rollback settles: the requests that rewound the fake Codex's own thread
(`thread/read`, `thread/resume`, `thread/turns/list`, `thread/revert`, with what they named),
the dispatch reply, the files in the worktree, the runs'
statuses, the checkpoints' statuses (from the first turn's on; a worktree thread's thread-start
baseline is a separate gap), the active provider thread's `lastRunOrdinal`, the runs whose items
the served timeline keeps, and the thread's rollback fields. All data is fake: temporary homes,
local repositories and a fake CLI.
"""
import argparse
from contextlib import ExitStack
import json
import os
import re
from pathlib import Path
import secrets
import subprocess
from tempfile import TemporaryDirectory
import time
from urllib.parse import quote

from client_thread_parity import FIXTURES, GIT_ISOLATION, write_fake_clis
from link_request_parity import TIME, UUID, Server
from parity_harness import PROVIDER_CLIS, RELAY_TOOLS, encode, http, isolated_git_env, path_without

PROJECT = "project:rewind"
THREAD = "thread:rewind"
TURN_FILES = ({"one.txt": "first turn\n"}, {"two.txt": "second turn\n"})


def git(*args):
    return subprocess.run(["git", *args], env={**os.environ, **GIT_ISOLATION},  # parity-env: git, not a T3 server
                          check=True, capture_output=True, text=True).stdout.strip()


def project_repository(folder):
    folder.mkdir(parents=True)
    git("init", "-qb", "main", str(folder))
    (folder / "README.md").write_text("committed\n")
    git("-C", str(folder), "add", ".")
    git("-C", str(folder), "-c", "user.email=test@example.test", "-c", "user.name=Parity", "commit", "-qm", "Fixture")


def projection(server):
    return server.rpc("orchestration.getThreadProjection", {"threadId": THREAD}).get("value", {})


def wait_for(server, done, seconds):
    deadline = time.monotonic() + seconds
    while True:
        current = projection(server)
        if done(current) or time.monotonic() > deadline:
            return current
        time.sleep(0.25)


def settled_with(count):
    def done(current):
        runs = current.get("runs", [])
        return len(runs) == count and all(
            r.get("status") not in ("preparing", "starting", "running", "waiting", "queued") for r in runs) \
            and any(c.get("appRunOrdinal") == count for c in current.get("checkpoints", []))
    return done


def files(folder):
    out = {}
    for path in sorted(Path(folder).rglob("*")):
        if not path.is_file() or ".git" in path.relative_to(folder).parts:
            continue
        # A restore under way may remove a file between the listing and the read.
        try:
            out[str(path.relative_to(folder))] = path.read_text()
        except FileNotFoundError:
            continue
    return out


def summary(current):
    thread = current.get("thread", {})
    runs = {run.get("id"): run.get("ordinal") for run in current.get("runs", [])}
    active = thread.get("activeProviderThreadId")
    return {
        "runs": [(run.get("ordinal"), run.get("status")) for run in current.get("runs", [])],
        "checkpoints": [(c.get("ordinalWithinScope"), c.get("status")) for c in current.get("checkpoints", [])
                        if (c.get("ordinalWithinScope") or 0) >= 1],
        "lastRunOrdinal": [p.get("lastRunOrdinal") for p in current.get("providerThreads", []) if p.get("id") == active],
        # The timeline a client draws: the served turn items, by the run they belong to.
        "turn item runs": sorted({runs.get(item.get("runId")) for item in current.get("turnItems", [])
                                  if item.get("runId") in runs}),
        "visibleTurnItems": "visibleTurnItems" in current,
        "rollbackFailure": thread.get("rollbackFailure"),
        "rollbackUnrestored": thread.get("rollbackUnrestored", "<absent>"),
    }


REWIND_METHODS = ("thread/read", "thread/resume", "thread/turns/list", "thread/revert")


def rewind_requests(log):
    """The requests the server sent the fake Codex to rewind its thread, in order, with the
    params that say how (ids masked to their role)."""
    out = []
    if not Path(log).exists():
        return out
    for line in Path(log).read_text().splitlines():
        try:
            message = json.loads(line)
        except ValueError:
            continue
        if not isinstance(message, dict) or message.get("method") not in REWIND_METHODS:
            continue
        params = message.get("params") or {}
        out.append({"method": message["method"],
                    **{key: params.get(key) for key in ("includeTurns", "excludeTurns", "cursor", "limit",
                                                        "sortDirection", "itemsView", "beforeTurnId")
                       if key in params}})
    return out


def opencode_rewind_requests(log):
    """The requests the server sent the fake OpenCode 1.x to rewind its session, in order: listing
    its messages, forking it at the boundary, and the fork's permission rules."""
    out = []
    path = Path(str(log) + ".http")
    for line in (path.read_text().splitlines() if path.exists() else []):
        if not line.startswith("{"):
            continue
        request = json.loads(line)
        rewinding = (request["method"] == "GET" and request["path"].endswith("/message")) or \
            (request["method"] == "POST" and request["path"].endswith("/fork")) or \
            (request["method"] == "PATCH" and request["path"].startswith("/session/ses_fork"))
        if rewinding:
            body = request.get("body")
            if isinstance(body, dict) and isinstance(body.get("messageID"), str):
                body = {**body, "messageID": "<prompt>"}
            out.append({"method": request["method"], "path": request["path"], "body": body})
    return out


def opencode2_rewind_requests(log):
    """The requests the server sent the fake OpenCode 2 to rewind its session, in order: its
    messages (with the query that pages them), the revert's stage and commit, and whether the
    session still works."""
    out = []
    path = Path(str(log) + ".http")
    for line in (path.read_text().splitlines() if path.exists() else []):
        if not line.startswith("{"):
            continue
        request = json.loads(line)
        if (request["method"] == "GET" and (request["path"].endswith("/message")
                                            or "/message/" in request["path"]
                                            or request["path"] == "/api/session/active")) \
                or (request["method"] == "POST" and "/revert/" in request["path"]):
            out.append({"method": request["method"], "path": request["path"],
                        "query": request.get("query"), "body": request.get("body")})
    return out


def pi_rewind_requests(log, offset):
    """The commands the server sent the fake Pi from the rollback on, in order: their type, and the
    entry a fork names."""
    out = []
    if not Path(log).exists():
        return out
    for line in Path(log).read_text()[offset:].splitlines():
        try:
            message = json.loads(line)
        except ValueError:
            continue
        if isinstance(message, dict) and isinstance(message.get("type"), str) and "id" in message:
            out.append({"type": message["type"], **({"entryId": message["entryId"]} if "entryId" in message else {})})
    return out


def provider_thread(current):
    """The active provider thread's native session and conversation head: the head by the run whose
    provider turn it names (its native ref), as "turn N", else as it is (a fake's own entry id)."""
    active = (current.get("thread") or {}).get("activeProviderThreadId")
    ordinals = {run.get("id"): run.get("ordinal") for run in current.get("runs", [])}
    attempts = {attempt.get("id"): ordinals.get(attempt.get("runId")) for attempt in current.get("attempts", [])}
    turns = {(turn.get("nativeTurnRef") or {}).get("nativeId"): attempts.get(turn.get("runAttemptId"))
             for turn in current.get("providerTurns", [])}
    for record in current.get("providerThreads", []):
        if record.get("id") == active:
            head = (record.get("nativeConversationHeadRef") or {}).get("nativeId")
            return {"nativeThreadRef": (record.get("nativeThreadRef") or {}).get("nativeId"),
                    "nativeConversationHeadRef": None if head is None
                    else f"turn {turns[head]}" if turns.get(head) else head}
    return None


def flow(server, root, restore_files, log=None, provider="codex"):
    folder = root / "projects" / "app"
    project_repository(folder)
    http(server.url, "POST", "/api/projects/mutate", encode({
        "type": "project.create", "commandId": "create-project", "projectId": PROJECT,
        "title": "Rewind", "workspaceRoot": str(folder)}),
        {"Cookie": server.cookie, "Content-Type": "application/json"})
    if provider.startswith("opencode") or provider == "pi":
        instance = "pi" if provider == "pi" else "opencode"
        server.rpc("server.updateSettings", {"patch": {"providerInstances": {
            instance: {"driver": instance, "enabled": True}}}})
    model = {"instanceId": "opencode", "model": "anthropic/claude-opus-5-5"} if provider.startswith("opencode") \
        else {"instanceId": "pi", "model": "default"} if provider == "pi" \
        else {"instanceId": "claudeAgent", "model": "claude-opus-5-5"} if provider == "claude" \
        else {"instanceId": "codex", "model": "fixture"}
    launched = server.rpc("orchestration.launchThread", {
        "commandId": "launch", "threadId": THREAD, "projectId": PROJECT, "title": "Rewind",
        "modelSelection": model, "runtimeMode": "full-access",
        "interactionMode": "default", "workspaceStrategy": {"type": "worktree", "baseRef": "main", "branch": "feature"},
        "initialMessage": {"text": "First turn", "attachments": []}})
    wait_for(server, settled_with(1), 60)
    server.rpc("orchestration.dispatchCommand", {
        "type": "message.dispatch", "commandId": "second-message", "threadId": THREAD,
        "messageId": "message:second", "text": "Second turn", "attachments": [],
        "createdBy": "user", "creationSource": "web", "dispatchMode": {"type": "start_immediately"}})
    current = wait_for(server, settled_with(2), 60)
    worktree = Path(current.get("thread", {}).get("worktreePath") or folder)
    record = {"launch": launched.get("_tag"), "before the rollback": {"files": files(worktree), **summary(current)}}
    target = next((c for c in current.get("checkpoints", []) if c.get("appRunOrdinal") == 1), {})
    command = {"type": "checkpoint.rollback", "commandId": "rollback-1", "threadId": THREAD,
               "scopeId": target.get("scopeId"), "checkpointId": target.get("id")}
    if restore_files is not None:
        command["restoreFiles"] = restore_files
    offset = len(Path(log).read_text()) if log and Path(log).exists() else 0
    reply = server.rpc("orchestration.dispatchCommand", command)
    record["dispatch"] = {"_tag": reply.get("_tag"), "cause": reply.get("cause") if reply.get("_tag") != "Success" else None}
    final = wait_for(server, lambda p: any(r.get("status") == "rolled_back" for r in p.get("runs", []))
                     or (p.get("thread") or {}).get("rollbackFailure"), 15)
    time.sleep(0.5)
    final = projection(server)
    record["after the rollback"] = {"files": files(worktree), **summary(final)}
    if provider == "opencode":
        record["provider rewind requests"] = opencode_rewind_requests(log)
        record["provider thread after the rollback"] = provider_thread(final)
    elif provider == "opencode2":
        record["provider rewind requests"] = opencode2_rewind_requests(log)
        record["provider thread after the rollback"] = provider_thread(final)
    elif provider == "claude":
        record["head after the rollback"] = claude_head(final)
    elif provider == "pi":
        record["provider rewind requests"] = pi_rewind_requests(log, offset)
        record["provider thread after the rollback"] = provider_thread(final)
    else:
        record["provider rewind requests"] = rewind_requests(log)
    return record


def rewind(server, root, log):
    return flow(server, root, None, log)


def rewind_without_files(server, root, log):
    return flow(server, root, False, log)


def rewind_opencode(server, root, log):
    return flow(server, root, None, log, provider="opencode")


def rewind_opencode2(server, root, log):
    return flow(server, root, None, log, provider="opencode2")


def rewind_pi(server, root, log):
    return flow(server, root, None, log, provider="pi")


def claude_scenario():
    """claude_two_turns.json with the second turn's message uuids its own, and each turn's
    cursor (the uuid of its last root assistant message) named by its turn."""
    steps = json.loads((FIXTURES / "claude_two_turns.json").read_text())["steps"]
    second = [i for i, step in enumerate(steps) if step.get("expect") == "user"][1]

    def renamed(value):
        if isinstance(value, dict):
            return {k: (v[:-4] + "beef" if k == "uuid" and isinstance(v, str) else renamed(v))
                    for k, v in value.items()}
        if isinstance(value, list):
            return [renamed(v) for v in value]
        return value
    steps = steps[:second] + [renamed(step) for step in steps[second:]]

    def cursor(part):
        frames = [step["send"] for step in part if isinstance(step.get("send"), dict)]
        return [f.get("uuid") for f in frames
                if f.get("type") == "assistant" and f.get("parent_tool_use_id") is None][-1]
    return steps, {cursor(steps[:second]): "turn 1", cursor(steps[second:]): "turn 2"}


CLAUDE_STEPS, CLAUDE_CURSORS = claude_scenario()


def claude_head(current):
    """The active provider thread's head, named by the turn whose cursor it is."""
    active = (current.get("thread") or {}).get("activeProviderThreadId")
    for record in current.get("providerThreads", []):
        if record.get("id") == active:
            ref = record.get("nativeConversationHeadRef")
            if ref is None:
                return None
            return {**ref, "nativeId": CLAUDE_CURSORS.get(ref.get("nativeId"), "<another id>")}
    return "<no provider thread>"


def claude_launches(log):
    """Each Claude CLI launch's session arguments, a cursor named by its turn."""
    path = Path(str(log) + ".launch")
    out = []
    for line in path.read_text().splitlines() if path.exists() else []:
        try:
            argv = json.loads(line).get("argv") or []
        except ValueError:
            continue
        flags = {}
        for arg in argv:
            for flag in ("--resume", "--resume-session-at", "--session-id", "--fork-session"):
                if arg == flag or arg.startswith(flag + "="):
                    value = arg.partition("=")[2]
                    flags[flag] = CLAUDE_CURSORS.get(value, "<id>") if value else True
        out.append(flags)
    return out


def rewind_claude(server, root, log):
    record = flow(server, root, False, log, provider="claude")
    server.rpc("orchestration.dispatchCommand", {
        "type": "message.dispatch", "commandId": "third-message", "threadId": THREAD,
        "messageId": "message:third", "text": "Third turn", "attachments": [],
        "createdBy": "user", "creationSource": "web", "dispatchMode": {"type": "start_immediately"}})
    third = wait_for(server, settled_with(3), 60)
    record["after the third turn"] = {"head": claude_head(third),
                                      **{k: v for k, v in summary(third).items() if k in ("runs", "lastRunOrdinal")}}
    record["claude launches"] = claude_launches(log)
    return record


FLOWS = (("rewind to turn 1", rewind, "codex"),
         ("rewind to turn 1 without files", rewind_without_files, "codex"),
         # OpenCode 1.x forks its session before the second turn's prompt and the thread goes on
         # in the fork.
         ("opencode rewind to turn 1", rewind_opencode, "opencode"),
         # OpenCode 2 reverts its session in place before the second turn's prompt.
         ("opencode2 rewind to turn 1", rewind_opencode2, "opencode2"),
         # Claude is sent nothing: its CLI closes, and the third turn resumes at turn 1's message.
         ("claude rewind to turn 1", rewind_claude, "claude"),
         # Pi forks its session file before the second turn's prompt, and the thread goes on in
         # the fork.
         ("pi rewind to turn 1", rewind_pi, "pi"))


def scenario(tmp, name, provider="codex"):
    if provider == "pi":
        steps = json.loads((FIXTURES / "pi_two_turns.json").read_text())
        steps["piSession"] = True
        path = tmp / f"{name}.json"
        path.write_text(json.dumps(steps))
        return path
    if provider.startswith("opencode"):
        steps = json.loads((FIXTURES / f"{provider}_two_turns.json").read_text())
        steps["serve"]["conversations"] = True
        path = tmp / f"{name}.json"
        path.write_text(json.dumps(steps))
        return path
    if provider == "claude":
        steps = {"steps": json.loads(json.dumps(CLAUDE_STEPS))}
        starts = [i for i, step in enumerate(steps["steps"]) if step.get("expect") == "user"]
    else:
        steps = json.loads((FIXTURES / "codex_two_turns_rollback.json").read_text())
        starts = [i for i, step in enumerate(steps["steps"]) if step.get("expect") == "turn/start"]
    for at, written in reversed(list(zip(starts, TURN_FILES))):
        steps["steps"].insert(at + 1, {"writeFiles": written})
    path = tmp / f"{name}.json"
    path.write_text(json.dumps(steps))
    return path


def mask(value, tmp):
    text = json.dumps(value, sort_keys=True)
    for side in ("original", "rust"):
        home = f"{tmp}/{side}"
        once = quote(home, safe="-_.!~*'()")
        text = text.replace(quote(once, safe="-_.!~*'()"), "<home>").replace(once, "<home>").replace(home, "<home>")
    # OpenCode 2 includes the sending time in its prompt id, both in the URL
    # and the revert body. Keep the id prefix and compare the repeated stamp.
    stamps = {}
    def sent_at(match):
        stamp = stamps.setdefault(match[2], len(stamps))
        return f"{match[1]}<sent-{stamp}>"
    text = re.sub(r'(msg_t3_turn_[A-Za-z0-9_%:-]+?(?::|%3A))(\d{13})(?=")', sent_at, text)
    return json.loads(TIME.sub("<time>", UUID.sub("<uuid>", text)))


def start(stack, side, name, command, tmp, provider="codex"):
    fake_bin = tmp / f"{side}-{name}-bin"
    write_fake_clis(fake_bin, {"opencode" if provider.startswith("opencode") else provider})
    log = tmp / f"{side}-{name}-provider.log"
    env = {**GIT_ISOLATION, "FAKE_PROVIDER_CLI": str(FIXTURES / "fake_cli.py"), "FAKE_PROVIDER_LOG": str(log),
           "FAKE_PROVIDER_SCENARIO": str(scenario(tmp, f"{side}-{name}", provider)),
           "PATH": os.pathsep.join([str(fake_bin), path_without(PROVIDER_CLIS | RELAY_TOOLS, tmp / f"{side}-{name}-hidden")])}
    root = tmp / side / name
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
            for name, run, provider in FLOWS:
                with ExitStack() as stack:
                    server, root, log = start(stack, side, name.replace(" ", "-"), command, tmp, provider)
                    record.update({f"{name}: {key}": value for key, value in run(server, root, log).items()})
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
    print(f"{len(original) - failures}/{len(original)} conversation rewind checks matched across the reference and the Rust server")
    return int(failures != 0)


if __name__ == "__main__":
    raise SystemExit(main())
