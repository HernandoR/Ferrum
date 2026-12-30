#!/usr/bin/env python3
"""A stand-in for the Codex and Claude Code CLIs in provider turn tests.

It plays the scenario named by FAKE_PROVIDER_SCENARIO: messages recorded from
a real `codex app-server` or `claude --output-format stream-json` session,
with steps that wait for what the client sends. Every line it receives is
appended to FAKE_PROVIDER_LOG (and, with its process id, to
FAKE_PROVIDER_LOG.messages), its arguments to FAKE_PROVIDER_LOG.args, and its
arguments, launch environment and process id as JSON to FAKE_PROVIDER_LOG.launch.

A scenario is {"steps": [...]} or {"variants": [{"argsContain": "...",
"steps": [...]}, ...]}, where the first variant whose argsContain is in the
arguments (or that has none), and whose envContains {NAME: part} parts are
all in those variables (a delegated child's T3CODE_THREAD_ID, say), plays. A variant may name another scenario file
in this directory ("scenario": "claude_turn.json") to play its steps instead.
With "repeat": true (on the scenario or the variant) the steps play again
from the start after the last, so one long-lived CLI answers every prompt; with
"repeatFrom": N on the scenario, from step N instead (so setup steps play once).
"$round" in a string sent becomes how many times the steps have wrapped (0 on
the first pass), so each repeated turn's ids differ.
Steps:

  {"expect": "turn/start"}   read until a message whose method, type or
                             request.subtype matches; remember it
  {"remember": "name"}      keep a copy of the remembered message under that
                             name, for "$named.name.path" in a later step
  {"expectReply": "id"}      read until the reply to request "id"
  {"branch": {"thread/start": "codex_turn.json",
              "thread/resume": "codex_resume.json"}}
                             read until a message one of the keys matches,
                             then play the named scenario from the step after
                             its first {"expect"} of that key (so one Codex
                             session can start or resume its thread)
  {"branchOnUser": [{"contains": "text", "steps": [...]}, {"steps": [...]}]}
                             read until a user message, then play the steps
                             of the first case whose text is in its content
                             (or that has none), so one Claude CLI can take a
                             first prompt or a later delivery; with
                             "resume": true, the steps after this one play
                             once the case's steps end (so a repeated
                             branchOnUser takes prompts in any order)
  {"send": {...}}            write a message; "$id" becomes the remembered
                             message's id, "$id:session/prompt" the id of
                             the last request with that method ("$request_id" its control
                             request_id, "$uuid" its uuid), "$params.x" its params.x,
                             "$params:<method>.x" params.x of the last request with that
                             method (a Muse turn's id after later requests), and
                             "$session" the Claude session the CLI was
                             started on
  {"sendTogether": [...]}    write several protocol lines together so a control callback
                             and stream output are available in the same read
  {"transcript": {"agent": "<task id>", "lines": [...]}}
                             append the lines (filled as "send" frames are) to the
                             Claude subagent transcript
                             <config>/projects/fixture/<session>/subagents/agent-<id>.jsonl,
                             where <config> is CLAUDE_CONFIG_DIR (from the working
                             directory) or ~/.claude, as Claude Code writes a fork's
  {"stderr": "text"}         write a line to standard error
  {"sleep": seconds}                    (a tool call's end also waits "toolGap" seconds,
                                        0.5 unless the scenario sets it; see TOOL_GAP)
  {"exit": code}
  {"mcp": {"tool": "t3_thread_list", "arguments": {...}}}
                             call a tool on the T3 MCP server the client gave
                             this CLI (Codex: `mcp_servers.t3-code` in
                             thread/start; Muse: `config.mcpServers.t3-code` in
                             session/start; Claude: `mcp_set_servers`; an ACP
                             agent: the stdio server `session/new` names, which
                             it starts), as the real CLI would; {"mcp": {"method": "tools/list"}}
                             lists its tools. The request and the answer are
                             appended to FAKE_PROVIDER_LOG.mcp as JSON. With
                             "as": "name", the tool's answer is kept, and a
                             later argument "$mcp.name.a.b" is its field a.b (a
                             number indexes a list: "$mcp.name.items.0.itemId");
                             "$env.NAME" is an environment variable, and
                             "headers" are sent with that request only.
                             With "background": true the call runs while
                             later steps play; {"await": "<as>"} waits for it.
                             With "retryWhenText": "..." and "retries": n, the
                             call is made again while its answer holds that
                             text, up to n more times ("retried" in the log),
                             "retryDelay" seconds apart (default none); with
                             "retryUntilText" instead, while it does not.
  {"writeFiles": {"path": "text"}}  write files the turn changes: absolute, or
                             relative to the turn's folder (the `cwd` of the
                             last turn/start or thread/start, else the folder
                             the CLI runs in)
  {"git": ["clone", ...]}    run git with these arguments in that folder, as an
                             agent's command would (it must succeed)

A request the scenario does not expect is answered from SIDE_REPLIES (or the
scenario's own "replies" by method; a Pi RPC command from "piReplies" by type; with
"piSession": true, Pi's get_state, get_entries and fork from a session tree each prompt adds to), so a client that reads its config or
account first still reaches the scripted steps. A Claude control request is
answered from CONTROL_REPLIES (or "controlReplies" by subtype). A scenario
with "silent": true answers nothing, as a CLI that hangs. "sideNotifications" are
plain protocol messages sent after the reply they belong to; "sideNotificationDelays"
names, by position, the seconds one waits first (Codex's MCP sign-in verdict arrives
once the browser finishes).

After the last step the CLI waits for its input to close, as the real ones do.
"""
import contextlib
import json
import os
import re
import sys
import threading
import time
import urllib.error
import urllib.request

args = sys.argv[1:]
log_path = os.environ["FAKE_PROVIDER_LOG"]


def wait_for_title_gate():
    """With FAKE_TITLE_GATE set (a scenario's "titleAfterTurn"), answer a title only once that
    file exists: the parity driver creates it when the turn settled, so the title lands after
    the same events on both servers instead of racing the turn."""
    gate = os.environ.get("FAKE_TITLE_GATE")
    deadline = time.monotonic() + 60
    while gate and not os.path.exists(gate) and time.monotonic() < deadline:
        time.sleep(0.05)


def title_generation():
    """Answer a one-shot text generation run (a thread title) and exit.

    `codex ... mcp list --json` prints the scenario's "mcpServers" (default
    none). `codex exec ... -` and `claude -p ...` read the prompt from standard
    input, append {argv, prompt, schema, env} to FAKE_PROVIDER_LOG.title, and
    answer the scenario's "title" output ({"title", "needsRefinement"}), or its "branchName"
    output ({"branch"}) for a branch name prompt; a
    scenario without one fails at once, as a CLI that cannot run. With
    "titleDelayFirst", the first run answers after that many seconds.
    """
    with open(os.environ["FAKE_PROVIDER_SCENARIO"]) as source:
        scenario = json.load(source)
    if "mcp" in args and args[args.index("mcp") + 1:args.index("mcp") + 3] == ["list", "--json"]:
        sys.stdout.write(json.dumps(scenario.get("mcpServers", [])) + "\n")
        sys.exit(0)
    prompt = sys.stdin.read()
    schema = None
    for flag in ("--output-schema", "--json-schema"):
        if flag in args:
            value = args[args.index(flag) + 1]
            schema = open(value).read() if flag == "--output-schema" else value
    env = {k: v for k, v in os.environ.items()
           if k.startswith(("CODEX_INTERNAL_", "CODEX_HOME", "CLAUDE_CODE_ENTRYPOINT", "CLAUDE_CONFIG_DIR"))}
    # "titleDelayFirst": the first run takes that many seconds, so a server stopped meanwhile
    # leaves its title request to the next.
    first = not os.path.exists(log_path + ".title")
    with open(log_path + ".title", "a") as out:
        out.write(json.dumps({"argv": args, "prompt": prompt, "schema": schema, "env": env}) + "\n")
    if first and scenario.get("titleDelayFirst"):
        time.sleep(scenario["titleDelayFirst"])
    wait_for_title_gate()
    # A worktree's branch name ("branchName", {"branch"}) or a thread title ("title").
    branch_name = prompt.startswith("You generate concise git branch names.")
    output = scenario.get("branchName" if branch_name else "title")
    if output is None:
        sys.stderr.write("fake provider: this scenario generates no " + ("branch name" if branch_name else "title") + "\n")
        sys.exit(1)
    if args[0] == "exec":
        with open(args[args.index("--output-last-message") + 1], "w") as out:
            out.write(json.dumps(output))
    else:
        sys.stdout.write(json.dumps({"type": "result", "subtype": "success", "is_error": False,
                                     "result": "", "structured_output": output}) + "\n")
    sys.exit(0)


if args[:1] in (["exec"], ["-p"]) or ("mcp" in args and "--json" in args and "app-server" not in args):
    title_generation()

with open(log_path + ".args", "a") as out:
    out.write(" ".join(args) + "\n")
# The launch as JSON: the arguments and the environment a server sets for its CLIs.
LAUNCH_ENV = ("T3CODE_THREAD_ID", "CLAUDE_CODE_", "CLAUDE_AGENT_SDK_", "CODEX_INTERNAL_", "ENABLE_CLAUDEAI_",
              "MUSE_", "META_API_KEY")
with open(log_path + ".launch", "a") as out:
    env = {k: v for k, v in os.environ.items() if k.startswith(LAUNCH_ENV)}
    # A login-shell scenario also records the PATH the server gave its CLI.
    if os.environ.get("FAKE_PROVIDER_LAUNCH_PATH"):
        env.update({k: os.environ[k] for k in ("PATH", "__MISE_DIFF", "JAVA_HOME") if k in os.environ})
    out.write(json.dumps({"argv": args, "env": env, "pid": os.getpid()}) + "\n")
with open(os.environ["FAKE_PROVIDER_SCENARIO"]) as source:
    scenario = json.load(source)

repeat = bool(scenario.get("repeat"))
if "variants" in scenario:
    variant = next(
        v
        for v in scenario["variants"]
        if ("argsContain" not in v or v["argsContain"] in " ".join(args))
        and all(part in os.environ.get(name, "") for name, part in v.get("envContains", {}).items())
    )
    repeat = bool(variant.get("repeat", repeat))
    if "scenario" in variant:
        directory = os.path.dirname(os.path.abspath(os.environ["FAKE_PROVIDER_SCENARIO"]))
        with open(os.path.join(directory, variant["scenario"])) as source:
            played = json.load(source)
        steps = played["steps"]
        scenario = {**played, **{k: v for k, v in scenario.items() if k != "variants"}}
    else:
        steps = variant["steps"]
else:
    steps = scenario["steps"]

remembered = {}
# The T3 MCP server the client configured: {"url", "authorization"}, and its session.
mcp_server = {}
mcp_servers = {}

# Answers to requests a client may make between the scripted ones.
# How long a tool runs: the CLI waits this long before it reports a tool call's end
# (half a second leaves room for a server that lags behind the CLI under load)
# (a Codex command or file change's item/completed, a Claude tool_result). Well over
# the time either server takes to commit the call's start (the reference's provider
# commit batch only combines snapshots that queue while it commits), so neither
# combines a tool's start with its end, on any run. A scenario sets "toolGap" (0 for
# none) where something else must happen while its tools run, such as a steer or a
# delegated task, whose timing the gap would change.
TOOL_GAP = float(scenario.get("toolGap", 0.5))


def ends_tool(frame):
    """Whether `frame` reports the end of a tool call."""
    if frame.get("method") == "item/completed":
        item = (frame.get("params") or {}).get("item", {})
        # A Codex command or file change; a Muse tool call.
        return item.get("type") in ("commandExecution", "fileChange") or item.get("kind") == "toolCall"
    if frame.get("type") == "user":
        content = (frame.get("message") or {}).get("content")
        return isinstance(content, list) and any(
            isinstance(part, dict) and part.get("type") == "tool_result" for part in content)
    return False


SIDE_REPLIES = {
    "account/read": {"account": {"type": "apiKey"}, "requiresOpenaiAuth": False},
    "config/read": {"config": {}, "origins": {}},
    "thread/unsubscribe": {},
    # Codex names a thread after its T3 thread (thread/name/set, upstream #37442).
    "thread/name/set": {},
    "thread/goal/get": {"goal": None},
    "thread/backgroundTerminals/terminate": {"terminated": True},
    "turn/interrupt": {},
    **scenario.get("replies", {}),
}
# Answers to Claude control requests by subtype; any other succeeds empty.
CONTROL_REPLIES = {
    "initialize": {"commands": [], "agents": [], "output_style": "default", "available_output_styles": ["default"],
                   "models": [], "account": {}},
    "mcp_set_servers": {"added": [], "removed": [], "errors": {}},
    **scenario.get("controlReplies", {}),
}


def answer(message):
    """Reply to an unscripted request this CLI knows an answer to."""
    global remembered
    if scenario.get("silent"):
        return
    method = message.get("method")
    kind = message.get("type")
    if method is None and scenario.get("piSession") and kind in ("get_state", "get_entries", "fork"):
        # Pi's RPC mode with a session tree (see `pi_session_reply`).
        sys.stdout.write(json.dumps({"type": "response", "id": message.get("id"), "command": kind,
                                     "success": True, "data": pi_session_reply(kind, message)}) + "\n")
        sys.stdout.flush()
        return
    if method is None and isinstance(kind, str) and kind in scenario.get("piReplies", {}):
        # Pi's RPC mode: a {"type": ..., "id": ...} command answered with a response record.
        sys.stdout.write(json.dumps({"type": "response", "id": message.get("id"), "command": kind,
                                     "success": True, "data": scenario["piReplies"][kind]}) + "\n")
        sys.stdout.flush()
        return
    if "id" in message and method in SIDE_REPLIES:
        # A JSON-RPC 2.0 client (ACP) gets the version back.
        version = {"jsonrpc": message["jsonrpc"]} if "jsonrpc" in message else {}
        sys.stdout.write(json.dumps({**version, "id": message["id"], "result": SIDE_REPLIES[method]}) + "\n")
        notes = scenario.get("sideNotifications", {}).get(method, [])
        # A note that arrives later than the reply, as Codex's MCP sign-in
        # verdict does once the browser finishes: "sideNotificationDelays" gives
        # the seconds to wait per note, by its position (none: with the reply).
        delays = scenario.get("sideNotificationDelays", {}).get(method, [])
        for at, note in enumerate(notes):
            previous = remembered
            remembered = message
            try:
                frame = json.dumps(fill(note)) + "\n"
            finally:
                remembered = previous
            delay = delays[at] if at < len(delays) else 0
            if delay:
                threading.Timer(delay, lambda frame=frame: (
                    sys.stdout.write(frame), sys.stdout.flush())).start()
            else:
                sys.stdout.write(frame)
        sys.stdout.flush()
    subtype = (message.get("request") or {}).get("subtype")
    if message.get("type") == "control_request":
        reply = {"type": "control_response", "response": {
            "subtype": "success", "request_id": message.get("request_id"),
            "response": CONTROL_REPLIES.get(subtype, {})}}
        sys.stdout.write(json.dumps(reply) + "\n")
        sys.stdout.flush()


# With "piSession": true, Pi's session tree: each session file's entries, and the current one.
# A prompt adds its user entry and the reply's; `fork` starts a session file holding the entries
# before the one named.
pi_files = {"/pi-sessions/session-1.jsonl": [{"type": "model_change", "id": "e0", "parentId": None,
                                               "timestamp": "2026-01-01T00:00:00.000Z"}]}
pi_current = ["/pi-sessions/session-1.jsonl"]
pi_next = [1]


def pi_entry(role):
    entries = pi_files[pi_current[0]]
    entry = {"type": "message", "id": f"{role[0]}{pi_next[0]}", "parentId": entries[-1]["id"] if entries else None,
             "timestamp": f"2026-01-01T00:00:{pi_next[0]:02d}.000Z", "message": {"role": role}}
    pi_next[0] += 1
    entries.append(entry)


def pi_session_reply(kind, message):
    entries = pi_files[pi_current[0]]
    if kind == "get_state":
        return {**scenario.get("piReplies", {}).get("get_state", {}), "sessionFile": pi_current[0]}
    if kind == "get_entries":
        return {"entries": entries, "leafId": entries[-1]["id"] if entries else None}
    ids = [entry["id"] for entry in entries]
    kept = entries[:ids.index(message.get("entryId"))] if message.get("entryId") in ids else list(entries)
    fork = f"/pi-sessions/session-{len(pi_files) + 1}.jsonl"
    pi_files[fork] = [dict(entry) for entry in kept]
    pi_current[0] = fork
    return {"text": "prompt", "cancelled": False}


# The last request read with each method (for "$id:<method>").
last_by_method = {}


def turn_folder():
    """The folder the server named for the turn (its `turn/start` or `thread/start` `cwd`), else
    the one the CLI runs in: relative writes and commands run there."""
    return next((params["cwd"] for params in (
        last_by_method.get(method, {}).get("params") for method in ("turn/start", "thread/start"))
        if isinstance(params, dict) and isinstance(params.get("cwd"), str)), os.getcwd())


def receive():
    line = sys.stdin.readline()
    if not line:
        sys.exit(0)
    with open(log_path, "a") as out:
        out.write(line if line.endswith("\n") else line + "\n")
    # Each line again with the process that read it: a server runs several CLIs at once (a
    # status probe beside a turn's session), and their lines interleave in the log.
    with open(log_path + ".messages", "a") as out:
        out.write(json.dumps({"pid": os.getpid(), "line": line.rstrip("\n")}) + "\n")
    try:
        message = json.loads(line)
    except ValueError:
        return {}
    note_mcp_server(message)
    if scenario.get("piSession") and isinstance(message, dict) and message.get("type") == "prompt":
        pi_entry("user")
        pi_entry("assistant")
    if isinstance(message, dict) and isinstance(message.get("method"), str) and "id" in message:
        last_by_method[message["method"]] = message
    return message


def note_mcp_server(message):
    """Remember the T3 MCP server a client hands its CLI."""
    if not isinstance(message, dict):
        return
    if message.get("method") in ("thread/start", "thread/resume"):
        params = message.get("params") or {}
        server = (params.get("config") or {}).get("mcp_servers.t3-code")
        if isinstance(server, dict):
            entry = {"url": server.get("url"),
                     "authorization": (server.get("http_headers") or {}).get("Authorization")}
            thread_id = params.get("threadId")
            if thread_id:
                mcp_servers[thread_id] = dict(entry)
            # A shared app-server keeps each thread's MCP server apart; the steps act as the first
            # thread, so a later thread (a delegated child) does not take its credential.
            if not mcp_server.get("url"):
                mcp_server.update(entry)
    if message.get("method") in ("session/start", "session/resume") and not mcp_server.get("url"):
        # Muse: its session's config names the streamable HTTP server.
        server = (((message.get("params") or {}).get("config") or {}).get("mcpServers") or {}).get("t3-code")
        if isinstance(server, dict):
            mcp_server.update(url=server.get("url"),
                              authorization=(server.get("headers") or {}).get("Authorization"))
    if message.get("method") in ("session/new", "session/load") and not mcp_server.get("command"):
        # An ACP agent runs the stdio MCP servers its client names.
        for server in (message.get("params") or {}).get("mcpServers") or []:
            if isinstance(server, dict) and server.get("name") == "t3-code" and server.get("command"):
                mcp_server.update(command=server["command"], args=server.get("args") or [],
                                  env={e["name"]: e["value"] for e in server.get("env") or []})
    request = message.get("request") or {}
    if message.get("type") == "control_request" and request.get("subtype") == "mcp_set_servers":
        server = (request.get("servers") or {}).get("t3-code")
        if isinstance(server, dict):
            mcp_server.update(url=server.get("url"), authorization=(server.get("headers") or {}).get("Authorization"))


def mcp_post(body, extra=None, server=None):
    target = mcp_server if server is None else server
    headers = {"content-type": "application/json", "accept": "application/json, text/event-stream"}
    headers.update(extra or {})
    if target.get("authorization"):
        headers["authorization"] = target["authorization"]
    if target.get("session"):
        headers["mcp-session-id"] = target["session"]
        headers["mcp-protocol-version"] = "2025-06-18"
    request = urllib.request.Request(target["url"], data=json.dumps(body).encode(), headers=headers, method="POST")
    try:
        with urllib.request.urlopen(request, timeout=60) as response:
            status, received, text = response.status, dict(response.headers), response.read().decode()
    except urllib.error.HTTPError as error:
        status, received, text = error.code, dict(error.headers), error.read().decode()
    received = {k.lower(): v for k, v in received.items()}
    if "text/event-stream" in received.get("content-type", ""):
        # One message per event: notifications the call raised, then its answer.
        messages = []
        for line in text.splitlines():
            if line.startswith("data:"):
                try:
                    messages.append(json.loads(line[5:].strip()))
                except ValueError:
                    messages.append(line[5:].strip())
        answers = [m for m in messages if not (isinstance(m, dict) and "method" in m and "id" not in m)]
        notes = [m["method"] for m in messages if isinstance(m, dict) and "method" in m and "id" not in m]
        answer = answers[-1] if answers else None
        if notes:
            received["x-notifications"] = notes
        return status, received, answer
    try:
        answer = json.loads(text) if text else None
    except ValueError:
        answer = text
    return status, received, answer


def mcp_stdio(body):
    """Send one message to the ACP agent's stdio MCP server (started on first use); its answer, or
    None for a notification."""
    if "process" not in mcp_server:
        import subprocess
        mcp_server["process"] = subprocess.Popen(
            [mcp_server["command"], *mcp_server["args"]], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
            env={**os.environ, **mcp_server["env"]}, text=True)
    process = mcp_server["process"]
    process.stdin.write(json.dumps(body) + "\n")
    process.stdin.flush()
    if "id" not in body:
        return None
    while True:
        line = process.stdout.readline()
        if not line:
            return None
        with contextlib.suppress(ValueError):
            answer = json.loads(line)
            if isinstance(answer, dict) and answer.get("id") == body["id"] and "method" not in answer:
                return answer


def mcp_call(step):
    """One call to the client's T3 MCP server, opening a session first."""
    record = {"request": step}
    target = mcp_servers.get(step["thread"], mcp_server) if "thread" in step else mcp_server
    if target.get("command"):
        if not mcp_server.get("session"):
            answer = mcp_stdio({"jsonrpc": "2.0", "id": 0, "method": "initialize", "params": {
                "protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": {"name": "fake-cli", "version": "1"}}})
            record["initialize"] = "stdio" if answer and "result" in answer else answer
            mcp_server["session"] = "stdio"
            mcp_stdio({"jsonrpc": "2.0", "method": "notifications/initialized"})
        method = step.get("method", "tools/call")
        params = {"name": step["tool"], "arguments": fill_mcp(step.get("arguments", {}))} \
            if method == "tools/call" else {}
        mcp_server["next"] = mcp_server.get("next", 0) + 1
        answer = mcp_stdio({"jsonrpc": "2.0", "id": mcp_server["next"], "method": method, "params": params})
        if isinstance(answer, dict):
            answer = {key: value for key, value in answer.items() if key != "id"}
        record.update(status="stdio", answer=answer)
        if "as" in step:
            result = (answer or {}).get("result") if isinstance(answer, dict) else None
            text = "".join(part.get("text", "") for part in (result or {}).get("content", []))
            try:
                mcp_answers[step["as"]] = json.loads(text)
            except ValueError:
                mcp_answers[step["as"]] = None
    elif not target.get("url"):
        record["error"] = "no T3 MCP server was configured"
    else:
        if not target.get("session"):
            status, headers, answer = mcp_post({"jsonrpc": "2.0", "id": 0, "method": "initialize", "params": {
                "protocolVersion": "2025-06-18", "capabilities": {}, "clientInfo": {"name": "fake-cli", "version": "1"}}},
                server=target)
            record["initialize"] = status
            if status == 200:
                target["session"] = headers.get("mcp-session-id")
                mcp_post({"jsonrpc": "2.0", "method": "notifications/initialized"}, server=target)
        method = step.get("method", "tools/call")
        arguments = fill_mcp(step.get("arguments", {}))
        params = {"name": step["tool"], "arguments": arguments} if method == "tools/call" else {}
        status, received, answer = mcp_post({"jsonrpc": "2.0", "id": 1, "method": method, "params": params},
                                            step.get("headers"), server=target)
        # "retryWhenText": the same call again, up to "retries" more times, while its answer
        # holds that text (a known flake of one server); the record counts the retries.
        retrying = step.get("retryWhenText") or step.get("retryUntilText")
        for _ in range(step.get("retries", 0) if retrying else 0):
            if ("retryWhenText" in step) == (retrying not in json.dumps(answer)):
                break
            time.sleep(step.get("retryDelay", 0))
            status, received, answer = mcp_post({"jsonrpc": "2.0", "id": 1, "method": method, "params": params},
                                                step.get("headers"), server=target)
            record["retried"] = record.get("retried", 0) + 1
        record.update(status=status, answer=answer)
        if received.get("x-notifications"):
            record["notifications"] = received["x-notifications"]
        if "as" in step:
            result = (answer or {}).get("result") if isinstance(answer, dict) else None
            text = "".join(part.get("text", "") for part in (result or {}).get("content", []))
            try:
                mcp_answers[step["as"]] = json.loads(text)
            except ValueError:
                mcp_answers[step["as"]] = None
    with mcp_log_lock, open(log_path + ".mcp", "a") as out:
        out.write(json.dumps(record) + "\n")


mcp_answers = {}
mcp_calls = {}
mcp_log_lock = threading.Lock()


def delivered_task_id():
    """Resolve a compact completion label against the task IDs this CLI received.
    The delivery can resume in a new process, so use the shared MCP transcript.
    Follow-up work has its own ID, returned by t3_thread_send.
    """
    content = (remembered.get("message") or {}).get("content")
    text = content if isinstance(content, str) else json.dumps(content, ensure_ascii=False)
    label = re.search(r"Delegated task [^\n]*?\(…(.{4})\)", text)
    if not label:
        raise ValueError("expected a compact delegated completion label")
    matches = set()
    with mcp_log_lock, open(log_path + ".mcp") as transcript:
        for line in transcript:
            record = json.loads(line)
            if record["request"].get("tool") not in ("delegate_task", "t3_thread_send"):
                continue
            result = (record.get("answer") or {}).get("result") or {}
            if result.get("isError"):
                continue
            answer = "".join(part.get("text", "") for part in result.get("content", []))
            task_id = (json.loads(answer) if answer else {}).get("taskId")
            if task_id and task_id.endswith(label.group(1)):
                matches.add(task_id)
    if len(matches) != 1:
        raise ValueError(f"expected one task ID for the completion label, got {len(matches)}")
    return matches.pop()


def fill_mcp(value):
    """Arguments with "$mcp.name.path", "$env.NAME" and "$match:REGEX" (the first group
    REGEX finds in the last expected message's user content, such as a task id in a
    delivery prompt) filled in."""
    if isinstance(value, str):
        if value == "$deliveredTaskId":
            return delivered_task_id()
        if value.startswith("$match:"):
            content = (remembered.get("message") or {}).get("content")
            if content is None:
                content = (remembered.get("params") or {}).get("input")
            found = re.search(value[len("$match:"):], content if isinstance(content, str) else json.dumps(content))
            return found.group(1) if found else value
        if value.startswith("$env."):
            return os.environ.get(value[len("$env."):])
        if value.startswith("$mcp."):
            # Left as written when the answer lacks it, so a failed step cannot
            # turn a later call into one on the caller's own thread.
            name, *path = value[len("$mcp."):].split(".")
            found = mcp_answers.get(name)
            for key in path:
                if isinstance(found, list) and key.isdigit():
                    found = found[int(key)] if int(key) < len(found) else None
                else:
                    found = found.get(key) if isinstance(found, dict) else None
            return value if found is None else found
        return value
    if isinstance(value, list):
        return [fill_mcp(v) for v in value]
    if isinstance(value, dict):
        return {k: fill_mcp(v) for k, v in value.items()}
    return value


def claude_session():
    """The Claude session this process was started on (--session-id or --resume)."""
    for arg in args:
        for flag in ("--session-id=", "--resume="):
            if arg.startswith(flag):
                return arg[len(flag):]
    return None


def fill(value):
    if isinstance(value, str) and "$round" in value:
        value = value.replace("$round", str(rounds))
    if isinstance(value, str):
        if value == "$id":
            return remembered.get("id")
        if value.startswith("$id:"):
            # The id of the last request with that method: an ACP prompt's, answered after the
            # `session/cancel` notification that ends it.
            return last_by_method.get(value[len("$id:"):], {}).get("id")
        if value.startswith("$params.") or value.startswith("$params:"):
            # A dotted path, with list indices: "$params.input.0.text"; "$params:<method>.<path>"
            # reads the last request with that method instead of the remembered one.
            if value.startswith("$params:"):
                method, _, path = value[len("$params:"):].partition(".")
                found = last_by_method.get(method, {}).get("params", {})
            else:
                found, path = remembered.get("params", {}), value[len("$params."):]
            for key in path.split("."):
                if isinstance(found, list) and key.isdigit() and int(key) < len(found):
                    found = found[int(key)]
                elif isinstance(found, dict):
                    found = found.get(key)
                else:
                    found = None
            return found
        if value == "$session":
            return claude_session()
        if value == "$request_id":
            return remembered.get("request_id")
        if value.startswith("$named."):
            # A dotted path into a message a {"remember": "name"} step kept.
            name, _, path = value[len("$named."):].partition(".")
            found = remembered_by_name.get(name)
            for key in path.split(".") if path else []:
                if isinstance(found, list) and key.isdigit() and int(key) < len(found):
                    found = found[int(key)]
                elif isinstance(found, dict):
                    found = found.get(key)
                else:
                    found = None
            return found
        if value == "$uuid":
            return remembered.get("uuid")
        return value
    if isinstance(value, list):
        return [fill(v) for v in value]
    if isinstance(value, dict):
        return {k: fill(v) for k, v in value.items()}
    return value


def load(name):
    directory = os.path.dirname(os.path.abspath(os.environ["FAKE_PROVIDER_SCENARIO"]))
    with open(os.path.join(directory, name)) as source:
        return json.load(source)

index = 0
repeat_from = int(scenario.get("repeatFrom", 0))
# Messages a {"remember": "name"} step kept, by name ("$named.name.path").
remembered_by_name = {}
rounds = 0
# The steps wrapped: the next step taken starts the next round.
wrapped = False
# The steps a branchOnUser case with "resume" returns to once its own end.
resumes = []
while index < len(steps) or resumes:
    if index >= len(steps):
        steps, index = resumes.pop()
        if index >= len(steps) and repeat:
            index = repeat_from
            wrapped = True
        continue
    if wrapped:
        rounds += 1
        wrapped = False
    step = steps[index]
    index += 1
    if index >= len(steps) and repeat and not resumes:
        index = repeat_from
        wrapped = True
    if "branch" in step:
        while True:
            message = receive()
            names = (
                message.get("method"),
                message.get("type"),
                (message.get("request") or {}).get("subtype"),
            )
            matched = next((name for name in names if name in step["branch"]), None)
            if matched is not None:
                remembered = message
                break
            answer(message)
        played = load(step["branch"][matched])
        SIDE_REPLIES.update(played.get("replies", {}))
        CONTROL_REPLIES.update(played.get("controlReplies", {}))
        after = next(i for i, s in enumerate(played["steps"]) if s.get("expect") == matched)
        steps, index = played["steps"], after + 1
    elif "branchOnUser" in step:
        # Read until a user message, then play the steps of the first case whose
        # "contains" is in its content (or that has none).
        while True:
            message = receive()
            if message.get("type") == "user":
                remembered = message
                break
            answer(message)
        content = json.dumps((message.get("message") or {}).get("content"))
        case = next(c for c in step["branchOnUser"] if c.get("contains", "") in content)
        if step.get("resume"):
            resumes.append((steps, index))
        steps, index = case["steps"], 0
    elif "expect" in step:
        while True:
            message = receive()
            names = (
                message.get("method"),
                message.get("type"),
                (message.get("request") or {}).get("subtype"),
            )
            if step["expect"] in names:
                remembered = message
                break
            answer(message)
    elif "expectReply" in step:
        while True:
            message = receive()
            if message.get("id") == step["expectReply"] and "method" not in message:
                break
            answer(message)
    elif "remember" in step:
        remembered_by_name[step["remember"]] = dict(remembered)
    elif "send" in step or "sendTogether" in step:
        frames = [step["send"]] if "send" in step else step["sendTogether"]
        if any(ends_tool(frame) for frame in frames):
            time.sleep(TOOL_GAP)
        sys.stdout.write("".join(json.dumps(fill(frame)) + "\n" for frame in frames))
        sys.stdout.flush()
    elif "transcript" in step:
        spec = step["transcript"]
        config = os.environ.get("CLAUDE_CONFIG_DIR", "").strip()
        base = os.path.join(os.getcwd(), config) if config else os.path.expanduser("~/.claude")
        folder = os.path.join(base, "projects", "fixture", str(fill("$session")), "subagents")
        os.makedirs(folder, exist_ok=True)
        with open(os.path.join(folder, f"agent-{spec['agent']}.jsonl"), "a") as handle:
            handle.write("".join(json.dumps(fill(line)) + "\n" for line in spec["lines"]))
    elif "writeFiles" in step:
        # Files the turn changes: absolute, or relative to the folder the server named for the
        # turn (its `turn/start` or `thread/start` `cwd`), else the one it runs in.
        base = turn_folder()
        for relative, content in step["writeFiles"].items():
            target = os.path.join(base, relative)
            os.makedirs(os.path.dirname(target), exist_ok=True)
            with open(target, "w") as handle:
                handle.write(content)
    elif "git" in step:
        import subprocess
        subprocess.run(["git", *step["git"]], cwd=turn_folder(), check=True, capture_output=True)
    elif "stderr" in step:
        sys.stderr.write(step["stderr"] + "\n")
        sys.stderr.flush()
    elif "waitForCheckpoint" in step or "waitForProviderTurn" in step:
        ordinal = (f"turn-{step['waitForProviderTurn']}" if "waitForProviderTurn" in step
                   else str(step["waitForCheckpoint"]))
        marker = os.path.join(os.environ["FAKE_CHECKPOINT_MARKERS"], ordinal)
        deadline = time.monotonic() + 30
        while not os.path.exists(marker):
            if time.monotonic() >= deadline:
                raise TimeoutError(f"Target marker {ordinal} did not arrive")
            time.sleep(0.05)
    elif "sleep" in step:
        time.sleep(step["sleep"])
    elif "exit" in step:
        sys.exit(step["exit"])
    elif "mcp" in step:
        if step["mcp"].get("background"):
            # The server may need this CLI to answer it before the call returns, as a real
            # CLI does while a tool call is in flight; {"await": "<as>"} waits for it.
            call = threading.Thread(target=mcp_call, args=(step["mcp"],), daemon=True)
            call.start()
            mcp_calls[step["mcp"].get("as", "")] = call
        else:
            mcp_call(step["mcp"])
    elif "await" in step:
        mcp_calls.pop(step["await"]).join(timeout=120)

while True:
    answer(receive())
