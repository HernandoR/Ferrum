#!/usr/bin/env python3
"""Compare the windows the reference and the Rust server give of one long thread, read from the
same database.

The reference runs a thread of `--turns` fake Codex turns (`codex_long_turns.json`): each turn
updates a todo list, runs a command, changes a file and answers, so the thread holds plans,
nodes, provider turns, checkpoints and messages for every turn. The reference then stops, and its
database is copied to a fresh home for the Rust server. The reference starts again on its own home
and the Rust server on the copy: both read the same thread back from the same rows.

Each server's answers are then compared whole (sequences included, which both read from the same
rows):

- `orchestration.subscribeThread`'s bounded snapshot, for every combination of the client's
  options (`acceptDeferredWork`, `acceptCompactTurnItems`, `acceptDedupedBodies`,
  `acceptCompactIds`);
- `orchestration.getThreadProjection`;
- `GET /api/orchestration/threads/:id/bounded`, for every combination of its query
  (`deferWork`, `compactTurnItems`, `dedupeBodies`, `compactIds`).

A window keeps only the records its rows name and the live ones, so on a thread longer than its
window these show what each server keeps of every collection.

A second thread, on a Codex instance of its own (`codex_long_work.json`), runs 3 turns of 160
commands each: finished work long enough to fold (deferred work). It is compared the same way, and
its history as the client reads it: older pages with `deferWork=1` (and with compact ids), and each
folded group's rows (`view=work` through the group's first row, page after page).

Answers are compared with their snapshot sequences masked (in `snapshotSequence` and in cursors):
the reference numbers a thread's snapshot by its own last event, Rust by the database's.

All data is fake. Nothing may leave loopback: every server runs behind the harness's loopback
proxy, which forwards nothing (parity_harness.assert_nothing_escaped).
"""
import argparse
import base64
from contextlib import ExitStack
import itertools
import json
from pathlib import Path
import secrets
import shlex
import sqlite3
import sys
from tempfile import TemporaryDirectory
import time
from urllib.parse import quote, urlencode

from websockets.sync.client import connect

import parity_harness
from client_initial_sync_parity import rpc
from client_thread_parity import FIXTURES, make_checkout, write_fake_clis
from parity_harness import (PROVIDER_CLIS, RELAY_TOOLS, encode, http, isolated_git_env, managed_server, path_without,
                            recv_frame)

THREAD = "thread:long-thread"
# A thread whose turns each run 160 commands: finished work long enough to fold (deferred work).
WORK_THREAD = "thread:long-work"
WORK_INSTANCE = "codex-work"
PROJECT = "project:long-thread"
SUBSCRIBE_OPTIONS = ("acceptDeferredWork", "acceptCompactTurnItems", "acceptDedupedBodies", "acceptCompactIds")
BOUNDED_QUERY = ("deferWork", "compactTurnItems", "dedupeBodies", "compactIds")
# Differences this suite knows of, by check name part: each must still differ (strict).
XFAIL = {}
ACTIVE = {"queued", "preparing", "starting", "running", "waiting"}


def server_env(temporary, name):
    fake_bin = temporary / f"{name}-fake-bin"
    write_fake_clis(fake_bin, {"codex"})
    return {**isolated_git_env(temporary / "git"),
            "PATH": ":".join([str(fake_bin), path_without(PROVIDER_CLIS | RELAY_TOOLS, temporary / "bin")]),
            "FAKE_PROVIDER_CLI": str(FIXTURES / "fake_cli.py"),
            "FAKE_PROVIDER_LOG": str(temporary / f"{name}-provider.log"),
            "FAKE_PROVIDER_SCENARIO": str(FIXTURES / "codex_long_turns.json")}


def start(stack, command, home, env, stop_timeout=5):
    return managed_server(stack, shlex.split(command), home, secrets.token_urlsafe(32), secrets.token_bytes(32),
                          env=env, stop_timeout=stop_timeout)


def settle(database):
    """Waits until every run of both threads has its checkpoint: a turn's checkpoint is captured
    after its run settles, and a server started on rows that lack one captures it then, which
    moves the thread's updatedAt to when that server started."""
    deadline = time.monotonic() + 90
    while True:
        connection = sqlite3.connect(f"file:{database}?mode=ro", uri=True)
        owed = connection.execute(
            "SELECT run_id FROM orchestration_v2_projection_runs WHERE thread_id IN (?, ?) "
            "AND json_extract(payload_json, '$.checkpointId') IS NULL", (THREAD, WORK_THREAD)).fetchall()
        connection.close()
        if not owed:
            return
        assert time.monotonic() < deadline, f"runs still owe their checkpoints: {owed}"
        time.sleep(0.3)


def max_sequence(database):
    connection = sqlite3.connect(f"file:{database}?mode=ro", uri=True)
    sequence = connection.execute("SELECT COALESCE(MAX(sequence), 0) FROM orchestration_events").fetchone()[0]
    connection.close()
    return sequence


def events_after(database, sequence):
    connection = sqlite3.connect(f"file:{database}?mode=ro", uri=True)
    rows = connection.execute(
        "SELECT sequence, event_type, stream_id, occurred_at, substr(payload_json, 1, 300) FROM orchestration_events "
        "WHERE sequence > ? ORDER BY sequence", (sequence,)).fetchall()
    connection.close()
    return rows


def assert_stopped_cleanly(database):
    """The reference stopped its provider sessions as it shut down. One it was killed before
    stopping would be stopped by whichever server starts next, at that server's own start time,
    and that write moves the thread's updatedAt: the two servers would then differ by when each
    started, not by what they read."""
    connection = sqlite3.connect(f"file:{database}?mode=ro", uri=True)
    open_sessions = connection.execute(
        "SELECT provider_session_id, status FROM orchestration_v2_projection_provider_sessions "
        "WHERE status NOT IN ('stopped', 'error')").fetchall()
    connection.close()
    assert not open_sessions, f"the reference did not stop its provider sessions: {open_sessions}"


def run_turns(url, cookie, thread, instance, turns):
    """The thread and its turns, each sent once the one before it settled."""
    rpc(url, cookie, "orchestration.dispatchCommand", {
        "type": "thread.create", "commandId": f"create-{thread}", "threadId": thread, "projectId": PROJECT,
        "title": "Long thread", "modelSelection": {"instanceId": instance, "model": "fixture"},
        "runtimeMode": "full-access", "interactionMode": "default", "branch": None, "worktreePath": None,
        "createdBy": "user", "creationSource": "web"})
    for turn in range(turns):
        message = f"message:{thread.split(':')[1]}-{turn}"
        rpc(url, cookie, "orchestration.dispatchCommand", {
            "type": "message.dispatch", "commandId": f"turn-{thread}-{turn}", "threadId": thread,
            "messageId": message, "text": f"Run echo hi and write notes.txt ({turn})", "attachments": [],
            "createdBy": "user", "creationSource": "web", "dispatchMode": {"type": "start_immediately"}})
        deadline = time.monotonic() + 120
        while True:
            runs = rpc(url, cookie, "orchestration.getThreadProjection", {"threadId": thread}).get("runs", [])
            run = next((r for r in runs if r.get("userMessageId") == message), None)
            if run is not None and run.get("status") not in ACTIVE and not any(r.get("status") in ACTIVE for r in runs):
                assert run["status"] == "completed", run
                break
            assert time.monotonic() < deadline, f"{thread} turn {turn} did not settle: {run}"
            time.sleep(0.3)


def seed(url, cookie, workspace, turns):
    """The project, a long thread of short turns, and a thread whose turns run long work on an
    instance of its own (`codex_long_work.json`)."""
    make_checkout(workspace, "https://github.com/example/long-thread.git")
    status, _, body = http(url, "POST", "/api/projects/mutate", encode({
        "type": "project.create", "commandId": "create-project", "projectId": PROJECT, "title": "Long thread",
        "workspaceRoot": str(workspace)}), {"Cookie": cookie, "Content-Type": "application/json"})
    assert status == 200, (status, body[:300])
    run_turns(url, cookie, THREAD, "codex", turns)
    rpc(url, cookie, "server.updateSettings", {"patch": {"providerInstances": {WORK_INSTANCE: {
        "driver": "codex", "enabled": True, "displayName": "Long work",
        "environment": [{"name": "FAKE_PROVIDER_SCENARIO", "value": str(FIXTURES / "codex_long_work.json")}]}}}})
    run_turns(url, cookie, WORK_THREAD, WORK_INSTANCE, 3)


def subscribe(url, cookie, options, thread=THREAD):
    with connect(url.replace("http", "ws", 1) + "/ws?orchestrationProtocol=2", additional_headers={"Cookie": cookie},
                 proxy=None, compression=None, max_size=None) as ws:
        ws.send(encode({"_tag": "Request", "id": "thread", "tag": "orchestration.subscribeThread",
                        "payload": {"threadId": thread, "requestCompletionMarker": True, "acceptBoundedSnapshot": True,
                                    **options}, "headers": []}).decode())
        while True:
            frame = json.loads(recv_frame(ws, timeout=30))
            if frame.get("_tag") == "Chunk":
                ws.send(encode({"_tag": "Ack", "requestId": "thread"}).decode())
                for value in frame["values"]:
                    if value.get("kind") == "snapshot":
                        return value
            elif frame.get("_tag") == "Exit":
                raise AssertionError(f"subscribeThread ended: {frame}")


def history(url, cookie, thread, query):
    status, _, body = http(url, "GET", f"/api/orchestration/threads/{quote(thread)}/history?{urlencode(query)}",
                           None, {"Cookie": cookie, "x-t3-orchestration-protocol": "2"})
    return {"status": status, "body": json.loads(body)}


def anchors(rows):
    """The rows that fold work: (item id, deferredWork)."""
    return [(row["item"]["id"], row["item"]["deferredWork"]) for row in rows
            if isinstance(row.get("item"), dict) and isinstance(row["item"].get("deferredWork"), dict)]


def answers(url, cookie):
    out = {}
    for thread in (THREAD, WORK_THREAD):
        label = "" if thread == THREAD else f"{thread}: "
        for flags in itertools.product((False, True), repeat=len(SUBSCRIBE_OPTIONS)):
            options = {name: True for name, on in zip(SUBSCRIBE_OPTIONS, flags) if on}
            out[f"{label}subscribeThread {sorted(options) or ['bounded only']}"] = subscribe(url, cookie, options,
                                                                                           thread)
        out[f"{label}getThreadProjection"] = rpc(url, cookie, "orchestration.getThreadProjection",
                                                 {"threadId": thread})
        for flags in itertools.product((False, True), repeat=len(BOUNDED_QUERY)):
            query = {name: "1" for name, on in zip(BOUNDED_QUERY, flags) if on}
            status, _, body = http(url, "GET",
                                   f"/api/orchestration/threads/{quote(thread)}/bounded?{urlencode(query)}",
                                   None, {"Cookie": cookie, "x-t3-orchestration-protocol": "2"})
            out[f"{label}/bounded {sorted(query) or ['no query']}"] = {"status": status, "body": json.loads(body)}
    # The long work thread's history as the client reads it: older pages with deferred work, then
    # each folded group's rows (`view=work` through its first row, page after page). A folded
    # snapshot holds the whole of this thread, so the pages start at the unfolded snapshot's cursor.
    snapshot = subscribe(url, cookie, {"acceptDeferredWork": True}, WORK_THREAD)
    folded = anchors(snapshot["projection"]["visibleTurnItems"])
    cursor, number = subscribe(url, cookie, {}, WORK_THREAD).get("historyCursor"), 0
    while cursor is not None and number < 10:
        number += 1
        for compact in (False, True):
            page = history(url, cookie, WORK_THREAD, {"cursor": cursor, "deferWork": "1",
                                                      **({"compactIds": "1"} if compact else {})})
            out[f"{WORK_THREAD}: /history page {number}{' (compact ids)' if compact else ''}"] = page
        assert page["status"] == 200, page
        folded += anchors(history(url, cookie, WORK_THREAD, {"cursor": cursor, "deferWork": "1"})["body"]["items"])
        cursor = page["body"]["nextCursor"]
    for anchor, work in folded:
        cursor, number = work["cursor"], 0
        while cursor is not None and number < 10:
            number += 1
            page = history(url, cookie, WORK_THREAD, {"cursor": cursor, "throughEntryId": anchor, "view": "work"})
            out[f"{WORK_THREAD}: work of {anchor} page {number}"] = page
            cursor = page["body"].get("nextCursor") if page["status"] == 200 else None
    out[f"{WORK_THREAD}: folded groups"] = [anchor for anchor, _ in folded]
    return out


def masked(value):
    """`value` without its snapshot sequences: the reference numbers a thread's snapshot by its own
    last event, Rust by the database's (a known difference); both read the same rows."""
    if isinstance(value, dict):
        out = {}
        for key, entry in value.items():
            if key == "snapshotSequence":
                continue
            if key == "eventLogId":
                # IDs are fresh for each server boot. Keep checking presence and shape.
                assert isinstance(entry, str) and len(entry) == 16 and all(c in "0123456789abcdef" for c in entry), entry
                out[key] = "<server-run>"
                continue
            if key in ("historyCursor", "nextCursor", "cursor") and isinstance(entry, str):
                decoded = parity_cursor(entry)
                out[key] = decoded if decoded is not None else entry
            else:
                out[key] = masked(entry)
        return out
    if isinstance(value, list):
        return [masked(entry) for entry in value]
    return value


def parity_cursor(cursor):
    try:
        payload = json.loads(base64.urlsafe_b64decode(cursor + "=" * (-len(cursor) % 4)))
    except ValueError:
        return None
    if not isinstance(payload, dict):
        return None
    payload.pop("seq", None)
    return payload


def first_difference(a, b, path="$"):
    if type(a) is not type(b):
        return f"{path}: {json.dumps(a)[:160]} != {json.dumps(b)[:160]}"
    if isinstance(a, dict):
        for key in list(a) + [k for k in b if k not in a]:
            if key not in a or key not in b:
                return f"{path}.{key}: only in {'the reference' if key in a else 'Rust'}"
            found = first_difference(a[key], b[key], f"{path}.{key}")
            if found:
                return found
        return None
    if isinstance(a, list):
        for index, (x, y) in enumerate(zip(a, b)):
            found = first_difference(x, y, f"{path}[{index}]")
            if found:
                return found
        if len(a) != len(b):
            ids = lambda items: [i.get("id") if isinstance(i, dict) else i for i in items]
            return f"{path}: {len(a)} entries != {len(b)}; ids {ids(a)[:12]} vs {ids(b)[:12]}"
        return None
    return None if a == b else f"{path}: {json.dumps(a)[:160]} != {json.dumps(b)[:160]}"


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--original-command", required=True)
    parser.add_argument("--rust-command", required=True)
    parser.add_argument("--reference-root")
    parser.add_argument("--turns", type=int, default=16)
    args = parser.parse_args()
    with TemporaryDirectory() as temporary:
        temporary = Path(temporary)
        reference_home, rust_home = temporary / "reference-home", temporary / "rust-home"
        reference_env, rust_env = server_env(temporary, "reference"), server_env(temporary, "rust")
        with ExitStack() as stack:
            # A graceful stop, however slow a loaded runner makes it: see assert_stopped_cleanly.
            url, cookie = start(stack, args.original_command, reference_home, reference_env, stop_timeout=60)
            seed(url, cookie, temporary / "workspace", args.turns)
            settle(reference_home / "userdata/statev2.sqlite")
        assert_stopped_cleanly(reference_home / "userdata/statev2.sqlite")
        # The reference's rows, for the Rust server's home.
        (rust_home / "userdata").mkdir(parents=True)
        source = sqlite3.connect(reference_home / "userdata/statev2.sqlite")
        target = sqlite3.connect(rust_home / "userdata/statev2.sqlite")
        source.backup(target)
        target.close()
        source.close()
        copied = max_sequence(rust_home / "userdata/statev2.sqlite")
        found = {}
        with ExitStack() as stack:
            for name, command, home, env in (("reference", args.original_command, reference_home, reference_env),
                                             ("rust", args.rust_command, rust_home, rust_env)):
                url, cookie = start(stack, command, home, env)
                found[name] = answers(url, cookie)
        # What each server wrote after the rows were copied: what a difference can come from.
        written = {name: events_after(home / "userdata/statev2.sqlite", copied)
                   for name, home in (("reference", reference_home), ("rust", rust_home))}
        parity_harness.assert_nothing_escaped()
    assert found["reference"][f"{WORK_THREAD}: folded groups"], "the long work thread must fold some work"
    assert f"{WORK_THREAD}: /history page 1" in found["reference"], "the long work thread must have older pages"
    failed = 0
    for check, original in found["reference"].items():
        difference = first_difference(masked(original), masked(found["rust"].get(check)))
        expected = next((reason for part, reason in XFAIL.items() if part in check), None)
        if difference is None and expected is None:
            print(f"PASS {check}")
        elif difference is None:
            print(f"XPASS {check}: matched, but this suite expects: {expected}")
            failed += 1
        elif expected is not None:
            print(f"XFAIL {check}: {expected}")
        else:
            print(f"FAIL {check}: {difference}")
            failed += 1
    if failed:
        for name, events in written.items():
            for event in events:
                print(f"  {name} wrote after the copy: {event}")
    print(f"{len(found['reference']) - failed}/{len(found['reference'])} long thread checks as expected")
    sys.exit(1 if failed else 0)


if __name__ == "__main__":
    main()
