#!/usr/bin/env python3
"""Compare v0.1.17 statev2 writes, upgrades and replay in isolated homes."""
import json
import argparse
from contextlib import ExitStack, closing
from pathlib import Path
import secrets
import shlex
import shutil
import sqlite3
import subprocess
import sys
import time
from tempfile import TemporaryDirectory
from types import SimpleNamespace

from client_initial_sync_parity import PROJECT, THREAD, rpc, seed, socket as ws_socket
from parity_harness import http, encode, recv_frame, managed_server, server_env, assert_nothing_escaped
from long_thread_parity import subscribe, parity_cursor, history
from peer_link_routes_parity import link, reconnect
from secret_request_parity import first_chunk
from v0116_features_parity import mcp_session, rpc_exit


def terminal_browser(call, home):
    # Exercise the PTY environment itself, including tools that explicitly clear BROWSER.
    for i, env in enumerate(({}, {"BROWSER": ""}, {"BROWSER": "/fixture/custom"})):
        key = dict(threadId=THREAD, terminalId=f"term-{i+1}")
        call("terminal.open", dict(key, cwd=str(home), env=env))
        try:
            path = home / f"terminal-{i}"
            command = """printf '%s|%s' "$T3CODE_THREAD_ID" "${BROWSER-unset}" """
            # Publish complete output. Redirection creates an empty file before printf runs.
            target = shlex.quote(str(path))
            call("terminal.write", dict(key, data=f"{command} > {target}.tmp && mv {target}.tmp {target}\r"))
            deadline = time.monotonic() + 10
            while not path.exists() and time.monotonic() < deadline:
                time.sleep(.05)
            browser = str(home / "userdata/bin/t3-browser") if sys.platform == "linux" else "unset"
            assert path.read_text() == THREAD + "|" + env.get("BROWSER", browser), path.read_text()
        finally:
            call("terminal.close", key)
    if sys.platform != "linux":  # The automatic BROWSER helper is Linux only.
        return
    url = "http://127.0.0.1:1/fixture?a=1&b=2"
    done = subprocess.run([browser, url], capture_output=True, text=True, timeout=45,
                          env=server_env(home, {"T3CODE_THREAD_ID": THREAD}))
    assert done.returncode == 0 and "Opened in T3 Code's browser" in done.stderr, done.stderr[-350:]
    assert url in done.stderr


def server_features(url, cookie, call, home):
    headers = {"Cookie": cookie, "Content-Type": "application/json"}
    def preview(body, auth=True):
        status, _, raw = http(url, "POST", "/api/preview/open", encode(body),
                              headers if auth else {"Content-Type": "application/json"})
        return status, raw[:300] if status != 200 else json.loads(raw)

    open_tab = dict(threadId=THREAD, url="http://127.0.0.1:1/fixture")
    assert preview(open_tab, False)[0] == 401
    for invalid in ["javascript:alert(1)", "example.com", "file:///tmp/test", " ", "https://example.invalid/" + "x"*2048]:
        assert preview(dict(open_tab, url=invalid))[0] == 400
    opened = preview(open_tab)
    assert opened == (200, {"target": "system"}), opened
    (home / "userdata/client-settings.json").write_text(json.dumps({"settings": {"browserLinkTarget": "app"}}))
    opened = preview(open_tab)
    assert opened == (200, {"target": "app"}), opened

    terminal_browser(call, home)
    config = call("server.getConfig", {})
    checkout = {row["driver"]: row["investigatesCheckout"] for row in config["providers"]
                if row["driver"] in ("codex", "claudeAgent", "pi")}
    assert checkout == {"codex": True, "claudeAgent": True, "pi": False}, checkout
    assert config["pastedSecretFiles"] is True
    assert config["featureFlags"] == {"secretProviders": False}
    status, _, body = http(url, "GET", "/.well-known/t3/environment", headers=headers)
    assert status == 200
    capabilities = json.loads(body)["capabilities"]
    for key in ["gitLabIssueSummaries", "worktreeLaunchWithoutBaseRef", "agentMcpServerUpdates",
                "scheduledTaskSendMode", "threadHandoffBlocked"]:
        assert capabilities[key] is True, key
    assert isinstance(capabilities["windowsDrivePaths"], bool)

    paths = []
    for _ in range(2):
        file = Path(call("secrets.storePasted", dict(threadId=THREAD, value="  synthetic fixture  "))["file"])
        assert file.resolve().is_relative_to(home.resolve())
        assert file.stat().st_mode & 0o077 == 0
        assert file.read_text() == "synthetic fixture"
        paths.append(file)
    assert paths[0] != paths[1]
    for file in paths:
        file.unlink()
    return {"checkout": checkout, **{key: capabilities[key] for key in ["windowsDrivePaths", "scheduledTaskSendMode"]}}


def widgets(url, cookie, call_tool):
    with ws_socket(url, cookie) as ws:
        ws.send(encode(dict(_tag="Request", id="widgets", tag="homeWidgets.subscribe",
                            payload={}, headers=[])).decode())
        return widget_changes(ws, url, cookie, call_tool)


def widget_changes(ws, url, cookie, call_tool):
    def listing():
        frame = json.loads(recv_frame(ws, timeout=20))
        assert frame["_tag"] == "Chunk", frame
        ws.send(encode(dict(_tag="Ack", requestId="widgets")).decode())
        return frame["values"][0]["widgets"]

    assert listing() == []
    elements = [
        dict(type="list", toggleable=True, items=[dict(text="Task")]),
        dict(type="counter", label="Count", value=0),
        dict(type="list", items=[dict(text="Static")]),
    ]
    created = call_tool("t3_widget_set", title="Fixture", elements=elements)
    widget = created["widget"]
    assert widget["id"].startswith("home-widget:") and widget["elements"] == elements
    assert listing() == [widget]
    widget_id = widget["id"]
    def edits(items, counters):
        return rpc(url, cookie, "homeWidgets.applyEdits",
                   dict(id=widget_id, items=items, counters=counters))

    assert edits([dict(element=2, item=0, text="Static", done=True)],
                 [dict(element=1, label="Old", value=9)]) == {"applied": 0}
    change = edits([dict(element=0, item=0, text="Task", done=True)],
                   [dict(element=1, label="Count", value=n) for n in (2, 3)])
    assert change["applied"] == 2 and change["updatedAt"] > widget["updatedAt"]
    elements[0]["items"][0]["done"] = True
    elements[1]["value"] = 3
    updated = dict(widget, elements=elements, updatedAt=change["updatedAt"])
    assert listing() == [updated] == call_tool("t3_widget_list")["widgets"]
    assert rpc(url, cookie, "homeWidgets.delete", {"id": widget_id}) == {"id": widget_id}
    assert listing() == []
    other = call_tool("t3_widget_set", title="Another", elements=[dict(type="text", text="Hello")])
    assert listing() == [other["widget"]]
    other_id = other["widget"]["id"]
    assert call_tool("t3_widget_delete", id=other_id) == {"id": other_id}
    assert listing() == []
    return created["placement"], elements



def inspect(path, upgraded):
    with closing(sqlite3.connect(path)) as db:
        ledger = db.execute("SELECT migration_id,name FROM effect_sql_migrations ORDER BY 1").fetchall()
        assert len(ledger) == 185 and ledger[-1] == (185, "FewerEventIndexWrites")
        if upgraded:
            assert db.execute("SELECT send_mode,last_run_queued FROM scheduled_tasks WHERE task_id='legacy'").fetchone() == ("queue", 0)
            assert db.execute("SELECT cjk_bigrams FROM orchestration_v2_projection_messages WHERE message_id='legacy'").fetchone() == ("東京 京駅",)
        return ledger, db.execute("SELECT type,name FROM sqlite_schema WHERE name NOT LIKE 'sqlite_%' ORDER BY 1,2").fetchall()


def gitlab_routes(command, home):
    import os
    home.mkdir(parents=True)
    repo = home / "project"
    subprocess.run(["git", "init", "-q", repo], check=True, env=server_env(home))
    subprocess.run(["git", "-C", repo, "remote", "add", "origin",
                    "https://gitlab.com/example/parity.git"], check=True, env=server_env(home))
    cli = home / "glab"
    cli.write_text("""#!/usr/bin/env python3
import json, sys
from urllib.parse import parse_qs, urlsplit
args = sys.argv[1:]
if args == ["auth", "status"]:
    print("gitlab.com")
    print("  ✓ Logged in to gitlab.com as fixture")
elif args[0] == "api":
    target = next(urlsplit(a) for a in args if "issues?" in a)
    assert target.path == "projects/example%2Fparity/issues"
    assert parse_qs(target.query) == {"scope":["all"], "per_page":["1"], "iids[]":["12"]}
    print(json.dumps([dict(iid=n, title="fixture", web_url="https://gitlab.com/example/parity/-/issues/" + str(n),
          created_at="2026-12-01T00:00:00.000Z", updated_at="2026-12-02T00:00:00.000Z",
          author={"username":"tester"}, labels=["one"], state="closed") for n in (12, 13)]))
else:
    sys.exit(1)
""")
    cli.chmod(0o755)
    with ExitStack() as stack:
        url, cookie = managed_server(stack, shlex.split(command), home, secrets.token_urlsafe(32),
                                     secrets.token_bytes(32), env={"PATH": str(home) + os.pathsep + os.environ["PATH"]})
        seed(url, cookie, repo)
        publish = dict(provider="gitlab", cwd=str(repo))
        assert rpc(url, cookie, "sourceControl.publishHost", publish) == {"host": "gitlab.com"}
        query = dict(projectId=PROJECT, scope="example/parity", tracker="gitlab", host="gitlab.com")
        assert rpc(url, cookie, "issues.summaries", dict(query, keys=["invalid"])) == []
        rows = rpc(url, cookie, "issues.summaries", dict(query, keys=["12", "invalid", "12"]))
        assert [row["key"] for row in rows] == ["12"]
        subprocess.run(["git", "-C", repo, "remote", "add", "other",
                        "https://gitlab.example.org/example/parity.git"], check=True, env=server_env(home))
        assert rpc(url, cookie, "sourceControl.publishHost", publish) == {"host": None}
        return rows


def account_routes(command, home):
    """A fake gh selects the login. Its API traffic goes to a Unix socket."""
    from github_provider_parity import PR, Provider, github_fixture
    import os

    class Accounts(Provider):
        def do_POST(self):
            if self.path != "/graphql":
                return self.reply(404, {})
            login = self.headers.get("Authorization", "").split()[-1]
            data = self.read_json()
            if login != "repo":
                return self.reply(401, {})
            if "search(" in data["query"]:
                item = dict(PR, repository={"nameWithOwner": "example/parity"})
                return self.reply(200, {"data": {"search": {"nodes": [item],
                    "pageInfo": {"hasNextPage": False, "endCursor": None}}}})
            return self.reply(200, {"data": {"viewer": {"login": login}}})

        def do_GET(self):
            if self.path == "/user":
                login = self.headers.get("Authorization", "").split()[-1]
                if login in ("host", "owner", "repo"):
                    return self.reply(200, {"id": len(login) + ord(login[0]), "login": login})
                return self.reply(401, {})
            super().do_GET()

    home.mkdir(parents=True)
    checkout = home / "checkout"
    subprocess.run(["git", "init", "-q", checkout], check=True, env=server_env(home))
    subprocess.run(["git", "-C", checkout, "remote", "add", "origin",
                    "https://github.com/example/parity.git"], check=True, env=server_env(home))
    with ExitStack() as stack:
        _, env = github_fixture(stack, home / "config", handler=Accounts)
        del env["GH_TOKEN"]
        cli = home / "gh"
        cli.write_text("""#!/bin/sh
if [ "$1 $2" = "auth token" ]; then
    case "$6" in
        host|owner|repo) echo "$6" ;;
        *) exit 1 ;;
    esac
elif [ "$1" = api ] || [ "$1 $2 $3" = "config get http_unix_socket" ]; then
    exec "$FIXTURE_GH" "$@"
else
    exit 1
fi
""")
        cli.chmod(0o755)
        env.update(PATH=str(home) + os.pathsep + os.environ["PATH"], FIXTURE_GH=shutil.which("gh"))
        url, cookie = managed_server(stack, shlex.split(command), home, secrets.token_urlsafe(32),
                                     secrets.token_bytes(32), env=env)
        seed(url, cookie, checkout)
        choice = dict(account="host", owners={"example": "owner"},
                      repositories={"example/parity": "repo", "example/missing": "absent"})
        rpc(url, cookie, "server.updateSettings", {"patch": {
            "sourceControlHosts": {"github": {"hosts": {"github.com": choice}}}}})
        rows = []
        for repository, expected in [(None, "host"), ("Example/Parity", "repo"),
                                     ("example/other", "owner"), ("example/missing", "owner"),
                                     ("other/parity", "host")]:
            query = {"host": "github.com"}
            if repository:
                query["repository"] = repository
            row = rpc(url, cookie, "pullRequests.routingIdentity", query)
            assert row["viewer"] == expected, (repository, row)
            rows.append(row)
        listing = rpc(url, cookie, "pullRequests.list", {"projectId": PROJECT, "state": "open"})
        assert listing["viewers"] == {"github.com": "repo"}, listing["viewers"]
        assert [item["viewer"] for item in listing["entries"]] == ["repo"], listing
        for item in listing["entries"]:
            item.pop("observedAt")
        rows.append(listing)
        return rows


def run(command, home, legacy):
    db = home / "userdata/statev2.sqlite"
    if legacy:
        db.parent.mkdir(parents=True)
        shutil.copyfile(legacy, db)
    workspace = home / "workspace"
    workspace.mkdir(parents=True)
    task = dict(id="task:send", projectId=PROJECT, title="Check", prompt="Synthetic",
                enabled=False, schedule=dict(type="interval", everyMs=60000),
                threadId=THREAD, threadMode="continue", workspaceStrategy=dict(type="root"),
                modelSelection=dict(instanceId="codex", model="fixture"),
                runtimeMode="full-access", interactionMode="default")
    fork = dict(type="thread.fork", commandId="fork", sideChat=True, sourceThreadId=THREAD,
                targetThreadId="thread:fork", sourcePoint=dict(type="latest_stable"),
                createdBy="user", creationSource="web")
    observations = {}
    for restart in (False, True):
        with ExitStack() as stack:
            url, cookie = managed_server(stack, shlex.split(command), home,
                                         secrets.token_urlsafe(32), secrets.token_bytes(32),
                                         env={"T3CODE_FEATURE_FLAGS": "home_widgets" if not legacy else ""})
            def call(method, payload):
                return rpc(url, cookie, method, payload)

            dispatch = "orchestration.dispatchCommand"
            if not restart:
                seed(url, cookie, workspace)
                local = dict(enabled=True, transport=dict(type="stdio", command="echo", args=[], env=[]))
                owned = dict(enabled=True, transport=dict(type="stdio", command="echo", args=[],
                             env=[dict(name="EXAMPLE", value="synthetic-marker", sensitive=True)]))
                overrides = {PROJECT: dict(mcpServers={"owned": owned, "global": {"enabled": False}})}
                updated = call("server.updateSettings", dict(patch=dict(
                    mcpGatewayEnabled=True, mcpServers={"global": local}, projectSettingsOverrides=overrides)))
                assert "synthetic-marker" not in json.dumps(updated)
                assert "synthetic-marker" not in (db.parent / "settings.json").read_text()
                observations["handoff"] = call("threadHandoff.options", dict(threadId=THREAD))
                observations["gateway"] = call("mcpGateway.servers", dict(projectId=PROJECT))
                assert [s["name"] for s in observations["gateway"]["servers"]] == ["owned"]
                observations["gateway errors"] = [
                    rpc_exit(url, cookie, "mcpGateway.signIn.start", dict(server="global", projectId=PROJECT)),
                    rpc_exit(url, cookie, "mcpGateway.signIn.complete", dict(
                        server="global", projectId=PROJECT, callbackUrl="http://127.0.0.1:1/fixture")),
                    rpc_exit(url, cookie, "mcpGateway.signOut", dict(server="global", removingFrom=PROJECT)),
                    rpc_exit(url, cookie, "mcpGateway.signOut", dict(server="owned", projectId=PROJECT, removingFrom=None)),
                ]
                assert all(e["_tag"] == "Failure" for e in observations["gateway errors"])
                call("server.updateSettings", dict(patch=dict(
                    removeProjectMcpServer=dict(projectId=PROJECT, name="owned"))))
                observations["removed"] = call("mcpGateway.servers", dict(projectId=PROJECT))
                assert observations["removed"]["servers"] == []
                observations["linked snapshot"] = reconnect(url, link(url, cookie, "auto"), THREAD)["kind"]
                tool, names = mcp_session(url, cookie)
                enabled = sorted(n for n in names() if n.startswith("t3_widget_"))
                assert enabled == ([] if legacy else ["t3_widget_delete", "t3_widget_list", "t3_widget_set"])
                if not legacy:
                    def invoke(name, **args):
                        result = tool(name, args)["result"]
                        assert not result.get("isError"), result
                        return result["content"][0]["text"]
                    observations["widgets"] = widgets(url, cookie, invoke)
                    refused = tool("t3_widget_set", {"title": "Prompt", "elements": [
                        dict(type="button", label="Ask", action=dict(type="prompt", text="Hello"))]})
                    assert refused["result"]["isError"]
                    observations["prompt_without_thread"] = refused
                    stock = invoke("t3_theme_read")["sidebarRowLayout"]
                    layout = dict(stock, middle=["title:wrap"])
                    assert invoke("t3_theme_set", sidebarRowLayout=layout) == {"published": False}
                    assert invoke("t3_theme_read")["sidebarRowLayout"] == layout
                    rejected = tool("t3_theme_set", {"sidebarRowLayout": {"hidden": ["title"]}})
                    assert rejected["result"]["isError"]
                    observations["invalid_layout"] = rejected
                    invoke("t3_theme_set", sidebarRowLayout={})
                    assert invoke("t3_theme_read")["sidebarRowLayout"] == stock
                    observations["stock"] = stock
                    observations["server"] = server_features(url, cookie, call, home)
                    observations["refusals"] = [
                        rpc_exit(url, cookie, "secrets.storePasted", dict(threadId=THREAD, value=value))
                        for value in ["  ", "x"*4097]
                    ] + [rpc_exit(url, cookie, "homeWidgets.delete", dict(id="missing"))]
                    assert all(e["_tag"] == "Failure" for e in observations["refusals"])
                for mode in (None, "auto", None):
                    saved = call("scheduledTasks.upsert", {**task, **({"sendMode": mode} if mode else {})})
                    observations.setdefault("modes", []).append(saved["task"]["sendMode"])
                assert observations["modes"] == ["queue", "auto", "auto"]
                call(dispatch, dict(type="thread.pull-request.link", commandId="link", threadId=THREAD,
                                    host="github.com", repository="Example/Repo", number=23,
                                    url="https://github.com/Example/Repo/pull/23", source="manual"))
                call(dispatch, fork)
                other = home / "other"
                other.mkdir()
                call("projects.mutate", dict(type="project.create", commandId="other",
                     projectId="project:other", title="Other", workspaceRoot=str(other)))
                call("threads.moveWorkspace", dict(threadId=THREAD, target=dict(type="project", projectId="project:other")))
                if not legacy:
                    # The offline fake home has no provider. Wait for the terminal error
                    # before extending this synthetic turn with more timeline entries.
                    call(dispatch, dict(type="message.dispatch", commandId="turn", threadId=THREAD,
                         messageId="message:1", text="東京駅 東京", attachments=[], createdBy="user",
                         creationSource="web", dispatchMode=dict(type="start_immediately")))
                    deadline = time.monotonic() + 30
                    while True:
                        projection = call("orchestration.getThreadProjection", {"threadId": THREAD})
                        if projection["turnItems"] and projection["turnItems"][-1]["type"] == "error":
                            break
                        assert time.monotonic() < deadline, "synthetic turn did not settle"
                        time.sleep(0.2)
            else:
                call(dispatch, fork)  # command receipt must survive a process restart
            if not legacy:
                projection = call("orchestration.getThreadProjection", {"threadId": THREAD})
                for collection in ("runs", "attempts", "nodes"):
                    entry = projection[collection][0]
                    assert entry["status"] == "failed" and entry["startedAt"] is None, collection
                run_row = projection["runs"][0]
                keys = ("id", "activeAttemptId", "rootNodeId", "providerThreadId")
                ids = tuple(run_row[key] for key in keys)
                assert ids == observations.setdefault("record_ids", ids)
            tasks = first_chunk(SimpleNamespace(url=url, cookie=cookie), "scheduledTasks.subscribe")["tasks"]
            current = next(t for t in tasks if t["id"] == task["id"])
            assert current["projectId"] == "project:other" and current["sendMode"] == "auto"
            assert "lastRunQueued" not in current
            found = call("orchestration.getThreadProjection", {"threadId": "thread:fork"})
            links = found.get("projection", found)["thread"]["pullRequests"]
            assert [link["number"] for link in links] == [23]
            observations[restart] = [{k: v for k, v in link.items() if k != "linkedAt"} for link in links]
            error = rpc_exit(url, cookie, "threads.moveWorkspace",
                             dict(threadId="unknown", target=dict(type="scratch")))
            assert error["_tag"] == "Failure"
            observations["missing"] = error
            if restart:
                # v0.1.18 keeps a side chat attached to its parent's project.
                refused = rpc_exit(url, cookie, "threads.moveWorkspace",
                                   dict(threadId="thread:fork", target=dict(type="scratch")))
                assert refused["_tag"] == "Failure" and "Side chats cannot change projects." in str(refused)
                observations["side chat move"] = refused
                call(dispatch, dict(type="thread.create", commandId="create-normal", threadId="thread:normal",
                     projectId=PROJECT, title="Movable", modelSelection=dict(instanceId="codex",model="fixture"),
                     runtimeMode="full-access", interactionMode="default", branch=None, worktreePath=None,
                     createdBy="user", creationSource="web"))
                call("threads.moveWorkspace", dict(threadId="thread:normal", target=dict(type="scratch")))
                observations["scratch"] = call("threadHandoff.options", dict(threadId="thread:normal"))
                assert observations["scratch"] == {"options": [], "scratch": True}
        observations["schema"] = inspect(db, legacy is not None)
        if not restart and not legacy:
            with closing(sqlite3.connect(db)) as conn:
                pairs = conn.execute("SELECT cjk_bigrams FROM orchestration_v2_projection_messages WHERE message_id='message:1'").fetchone()
                assert pairs == ("東京 京駅",), pairs
    return observations


def gap_read(command, home, fixture):
    db = home / "userdata/statev2.sqlite"
    db.parent.mkdir(parents=True)
    with closing(sqlite3.connect(fixture)) as source, closing(sqlite3.connect(db)) as target:
        source.backup(target)
    with ExitStack() as stack:
        url, cookie = managed_server(stack, shlex.split(command), home,
                                     secrets.token_urlsafe(32), secrets.token_bytes(32))
        snapshot = subscribe(url, cookie, {"acceptHistoryGap": True}, THREAD)
        linked = reconnect(url, link(url, cookie, "auto"), THREAD, compactItemBodies=1,
                           compactTurnItems=1, textDeltas=1)
        def last_reasoning(item):
            return next(row["item"] for row in item["projection"]["visibleTurnItems"]
                        if row["item"]["id"] == "extra:510")
        full, preview = last_reasoning(snapshot), last_reasoning(linked)
        assert len(full["text"]) > 240 and "textOmitted" not in full
        assert preview["textOmitted"] and preview["text"].endswith("…")
        assert linked["turnItemsOmitLocalVisible"]
        gap = snapshot["historyGapCursor"]
        rows = snapshot["projection"]["visibleTurnItems"]
        assert rows[0]["item"]["type"] == "user_message"
        assert "historyGapCursor" not in subscribe(url, cookie, {}, THREAD)
        page = history(url, cookie, THREAD, {"cursor": gap})
        assert page["status"] == 200 and page["body"]["items"]
        return (parity_cursor(gap), preview["text"], snapshot["hasMoreHistory"],
            [r["sourceItemId"] for r in rows],
            [r["sourceItemId"] for r in page["body"]["items"]])


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--original-command", required=True)
    parser.add_argument("--rust-command", required=True)
    args = parser.parse_args()
    with TemporaryDirectory() as temp:
        root = Path(temp)
        server = next(Path(arg).resolve().parents[1] for arg in shlex.split(args.original_command)
                      if arg.endswith("/src/bin.ts"))
        legacy = root / "legacy.sqlite"
        subprocess.run(["node", str(Path(__file__).with_name("v0117_upgrade.mjs")), server, legacy],
                       env=server_env(root), check=True, stdout=subprocess.DEVNULL)
        assert gitlab_routes(args.original_command, root / "original-gl") == gitlab_routes(
            args.rust_command, root / "rust-gl")
        print("GitLab publish target and batched issue summaries matched")
        assert account_routes(args.original_command, root / "original-gh") == account_routes(
            args.rust_command, root / "rust-gh")
        print("GitHub host, owner, repository and unavailable login fallback matched")
        for label, source in [("fresh", None), ("upgraded", legacy)]:
            reference = run(args.original_command, root / label / "reference", source)
            rust = run(args.rust_command, root / label / "rust", source)
            for key in reference:
                assert reference[key] == rust[key], (key, reference[key], rust[key])
            print(f"{label}: schema, widget gate, scheduled tasks, workspace move, fork, restart, replay and refusal matched")

        # Give both readers identical timeline rows, independent of any local event log.
        fixture = root / "fresh/reference/userdata/statev2.sqlite"
        subprocess.run(["node", str(Path(__file__).with_name("v0117_long_turn.mjs")), fixture, THREAD],
                       env=server_env(root), check=True)
        expected = gap_read(args.original_command, root / "gap/reference", fixture)
        actual = gap_read(args.rust_command, root / "gap/rust", fixture)
        assert actual == expected, (expected[0], actual[0])
        print("long turn: linked compact reasoning, reconnect, opt-in prompt, gap cursor and older page matched")
        assert_nothing_escaped()


if __name__ == "__main__":
    main()
