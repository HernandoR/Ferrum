#!/usr/bin/env python3
"""Open a seeded thread with the pinned reference client against both servers.

Each server runs in its own temporary home with two projects on git checkouts
whose remotes are on Bitbucket and GitHub, and one thread that has had a user
message dispatched. The Node driver (client_thread.mjs) uses the reference
client-runtime, so every reply is decoded with the client's own schemas, and
records:

- `orchestration.subscribeThread` up to `synchronized`, with the options the
  0.1.10 client sends and without them, and for a missing thread;
- `subscribeWorktreeSetup` and `worktreeSetupCancel` for the thread;
- each project's repository identity on the shell subscription;
- `pullRequests.list` for each project, without host credentials.

Each step must end the same way on both servers. Decoded values are compared
by shape (every key path and value type) and, where the value does not depend
on time or generated ids, exactly.

Then each provider turn scenario (PROVIDER_SCENARIOS) runs on a fresh pair of
servers with fake `codex` and `claude` executables on PATH. They replay the
recorded protocol sessions in tests/fixtures/providers, so no model is called.
The driver subscribes to the thread, dispatches a message, and keeps what
streams in until the run settles; the turn's projection is then compared the
same way, along with the turn as the client renders it: items in order with
their types, statuses and text, the messages, and the run, attempt, provider
turn, provider thread and provider session states. Scenarios with runtime
requests set the thread's runtime mode and answer (`respond`) or interrupt the
first request once its card shows; the `cli approvals` check compares what each
server told the fake CLI: the runtime policy of its thread and turn, and its
answer to each request.

Restart scenarios (those with "restart") stop the server the way a service
manager does (SIGTERM) once the turn has started, is running or has settled
(after queueing more messages, if the scenario says), change what the scenario
says (settings, or the CLI removed), start the server again on the same home,
wait for whatever it continues to settle (putting the CLI back for a retry, if
the scenario says), and then compare the thread: how the cut-off run ended, the
notice and the continuation run, the provider session, each turn launch of the
CLI (`cli launches`: a new session or a resumed one), and how soon after the
server listened it sent the continuation (`continuation timing`). Known differences are listed
in client_thread_parity_xfail.json; an entry that starts matching fails the
suite until it is removed, unless its reason starts with "Racy:" (a race
either server can win, so the check matches on some runs only).

A restarted server has settled once it says its recovery has finished: its
`server.startup` span in userdata/logs/server.trace.ndjson, which both servers
end once their recovery has decided what to continue, and then nothing left
to do now: no run active and, for the reference, no effect due or running in
its outbox. With --faketime-lib, the reference's continuation retry a minute
after a failed start (`cli restored`) is reached by moving both servers'
clocks on instead of waiting. --real-time waits the minute instead, and also
lets every restarted server run for at least 8 seconds before the thread is
read, so a continuation sent late is still seen; CI runs it nightly and on
pushes to main.
"""
import argparse
import contextlib
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import secrets
import shlex
import urllib.parse
import sqlite3
import subprocess
import tempfile
import threading
import time

from client_initial_sync_parity import rpc
from remote_task_peer import RemoteTaskPeer
from parity_harness import PROVIDER_CLIS, RELAY_TOOLS, encode, http, isolated_git_env, managed_server, path_without

ROOT = Path(__file__).resolve().parents[1]
# The start of an expected failure's reason that marks it a race: the check
# matches on some runs and not on others, so matching does not fail the suite.
RACY = "Racy:"
FIXTURES = ROOT / "tests/fixtures/providers"
# Each scenario: the thread's provider instance and model, and the recorded session its CLI replays.
# A signed-in Grok (as provider_status_parity.py has it) whose ACP sessions answer a prompt with a title.
_GROK_INITIALIZE = {"protocolVersion": 1, "agentCapabilities": {"loadSession": True}, "authMethods": [], "_meta": {
    "modelState": {"currentModelId": "grok-build", "availableModels": [
        {"modelId": "grok-build", "name": "Grok Build"}, {"modelId": "grok-4-fast", "name": "Grok 4 Fast"}]}}}
_GROK_ACP = {"rpc": {
    "initialize": _GROK_INITIALIZE,
    "session/new": {"sessionId": "grok-session-1", "models": {
        "currentModelId": "grok-build",
        "availableModels": [{"modelId": "grok-build", "name": "Grok Build"},
                            {"modelId": "grok-4-fast", "name": "Grok 4 Fast"}]}},
    "session/set_model": {}, "session/set_config_option": {}, "session/prompt": {"stopReason": "end_turn"},
    "session/cancel": {}},
    "notifyBefore": {"session/prompt": [{"method": "session/update", "params": {
        "sessionId": "grok-session-1", "update": {"sessionUpdate": "agent_message_chunk", "content": {
            "type": "text", "text": '{"title": "Echo Greeting via Grok", "needsRefinement": false}'}}}}]}}
GROK_TITLE_SPEC = {"commands": [
    {"args": ["--version"], "stdout": "grok 1.0.52", "stderr": "", "exit": 0},
    # A text generation run asks for approvals (approval-required).
    {"prefix": ["--permission-mode", "default", "agent", "stdio"], **_GROK_ACP},
    {"args": ["models"], "stdout": "You are logged in as dev@example.com.\n\nModels:\n  * grok-build (default)\n  * grok-4-fast\n",
     "stderr": "", "exit": 0},
    {"args": ["inspect", "--json"], "stdout": '{"skills": []}', "stderr": "", "exit": 0},
    {"prefix": ["agent", "stdio"], **_GROK_ACP}]}

# A signed-in OpenCode 1.x (as provider_status_parity.py has it) whose server answers a title session.
_OC_PROVIDERS = {"all": [{"id": "anthropic", "name": "Anthropic", "models": {
    "claude-opus-5-5": {"id": "claude-opus-5-5", "name": "Claude Opus 5.5", "release_date": "2026-09-01",
                        "status": "active", "variants": {"low": {}, "high": {}}}}}],
    "default": {"anthropic": "claude-opus-5-5"}, "connected": ["anthropic"]}
OPENCODE_TITLE_SPEC = {"version": {"stdout": "1.15.0"}, "serve": {"routes": {
    "GET /global/health": {"body": {"healthy": True, "version": "1.15.0"}},
    "GET /provider": {"body": _OC_PROVIDERS},
    "GET /agent": {"body": [{"name": "build", "mode": "primary"}]},
    "GET /skill": {"body": []}, "GET /command": {"body": []},
    "POST /session": {"body": {"id": "ses_title", "title": "T3 Code generateThreadTitle", "version": "1.15.0",
                               "time": {"created": 1767225600000, "updated": 1767225600000}}},
    "POST /session/ses_title/message": {"body": {"info": {"id": "msg_title", "role": "assistant", "sessionID": "ses_title"},
        "parts": [{"type": "text", "text": '{"title": "Echo Greeting via OpenCode", "needsRefinement": false}'}]}},
    "DELETE /session/ses_title": {"body": True}, "POST /session/ses_title/abort": {"body": True}}}}
# OpenCode 2: its event stream carries the reply. After the prompt it asks for a tool (which both
# servers must reject), ends the title's text, and ends the execution. Every body is one the
# reference's OpenCode 2 schemas decode.
_OC2_EVENT = {"created": 1767225600000, "durable": {"aggregateID": "ses_title", "seq": 1, "version": 1}}
OPENCODE2_TITLE_SPEC = {"version": {"stdout": "2.2.5"}, "serve": {"routes": {
    "GET /api/info": {"body": {"version": "2.2.5", "pid": 4242, "urls": [], "paths": {"tmp": "/tmp"}}},
    "GET /api/model": {"body": {"location": {"directory": "/"}, "data": [
        {"id": "claude-opus-5-5", "modelID": "claude-opus-5-5", "providerID": "anthropic", "name": "Claude Opus 5.5",
         "capabilities": {"tools": True, "input": ["text"], "output": ["text"]}, "variants": [{"id": "high"}],
         "time": {"released": 1767225600000}, "cost": [], "status": "active", "enabled": True,
         "limit": {"context": 200000, "output": 32000}}]}},
    "GET /api/provider": {"body": {"location": {"directory": "/"}, "data": [
        {"id": "anthropic", "name": "Anthropic", "activation": "auto", "package": ""}]}},
    "GET /api/event": {"sse": True},
    "POST /api/session": {"body": {"data": {
        "id": "ses_title", "projectID": "prj_fixture", "title": "T3 Code generateThreadTitle", "cost": 0,
        "tokens": {"input": 0, "output": 0, "reasoning": 0, "cache": {"read": 0, "write": 0}},
        "time": {"created": 1767225600000, "updated": 1767225600000}, "location": {"directory": "/tmp"}}}},
    "POST /api/session/ses_title/prompt": {"body": {"data": {
        "id": "msg_title", "sessionID": "ses_title", "type": "user", "time": {"created": 1767225600000},
        "payload": {"text": "title"}, "delivery": "queue"}}},
    "POST /api/session/ses_title/permission/per_title/reply": {"status": 204, "body": None},
    "POST /api/session/ses_title/interrupt": {"body": {"data": {"interrupted": True}}},
    "DELETE /api/session/ses_title": {"status": 204, "body": None}},
    "events": {"POST /api/session/ses_title/prompt": [
        {**_OC2_EVENT, "id": "evt_ask", "type": "permission.asked", "durable": None, "data": {
            "id": "per_title", "sessionID": "ses_title", "action": "read", "resources": ["/etc/hosts"],
            "source": {"type": "tool", "messageID": "msg_reply", "id": "call_1"}}},
        {**_OC2_EVENT, "id": "evt_text", "type": "session.text.ended", "data": {
            "sessionID": "ses_title", "assistantMessageID": "msg_reply", "ordinal": 0, "state": {},
            "text": '{"title": "Echo Greeting via OpenCode 2", "needsRefinement": false}'}},
        {**_OC2_EVENT, "id": "evt_done", "type": "session.execution.succeeded", "data": {"sessionID": "ses_title"}}]}}}
for _event in OPENCODE2_TITLE_SPEC["serve"]["events"]["POST /api/session/ses_title/prompt"]:
    if _event.get("durable") is None:
        _event.pop("durable", None)
# An Antigravity agy CLI on PATH (as provider_status_parity.py has it) serving ACP, whose session
# answers a prompt with a title.
_AGY_SESSION = "0b6a3c1e-5d2f-4a8b-9c7d-1e2f3a4b5c6d"
_AGY_ACP = {"rpc": {
    "initialize": {"protocolVersion": 1, "agentCapabilities": {"loadSession": True},
                   "authMethods": [{"id": "oauth-personal", "name": "Google"}]},
    "authenticate": {},
    "session/new": {"sessionId": _AGY_SESSION,
                    "modes": {"currentModeId": "default", "availableModes": [{"id": "default", "name": "Default"}]},
                    "models": {"currentModelId": "antigravity-default",
                               "availableModels": [{"modelId": "antigravity-default", "name": "Default"}]}},
    "session/set_mode": {}, "session/set_model": {}, "session/set_config_option": {"configOptions": []},
    "session/prompt": {"stopReason": "end_turn"}, "session/cancel": {}},
    "notifyBefore": {"session/prompt": [{"method": "session/update", "params": {
        "sessionId": _AGY_SESSION, "update": {"sessionUpdate": "agent_message_chunk", "content": {
            "type": "text", "text": '{"title": "Echo Greeting via Antigravity", "needsRefinement": false}'}}}}]}}
AGY_TITLE_SPEC = {"logEnv": ["GEMINI_HOME", "AGY_ACP_FORCE_FILE_STORAGE", "BROWSER", "PYTHONUNBUFFERED",
                              "ELECTRON_RUN_AS_NODE", "TMPDIR", "SSL_CERT_FILE", "GEMINI_API_KEY", "GOOGLE_API_KEY",
                              "ANTIGRAVITY_HARNESS_PATH", "GOOGLE_CLOUD_PROJECT"], "commands": [
    {"args": ["--version"], "stdout": "agy 1.6.2", "stderr": "", "exit": 0},
    {"prefix": ["acp"], **_AGY_ACP}]}

# The same CLI naming a release the manifest rates broken (anything before 1.5): the runtime is
# refused once it answers `initialize` (#38970).
AGY_BROKEN_TITLE_SPEC = {**AGY_TITLE_SPEC, "commands": [
    {"args": ["--version"], "stdout": "agy 1.4.5", "stderr": "", "exit": 0},
    {"prefix": ["acp"], **{**_AGY_ACP, "rpc": {**_AGY_ACP["rpc"], "initialize": {
        **_AGY_ACP["rpc"]["initialize"], "agentInfo": {"name": "agy", "version": "1.4.5"}}}}}]}

# A signed-in Pi (as provider_status_parity.py has it) whose text generation runs answer with a title.
_PI_STATE = {"model": {"provider": "openai", "id": "gpt-5.6"}, "thinkingLevel": "minimal"}
_PI_MODELS = {"models": [{"provider": "openai", "id": "gpt-5.6", "reasoning": False}]}
PI_TITLE_SPEC = {"commands": [
    {"args": ["--version"], "stdout": "pi 0.85.0", "stderr": "", "exit": 0},
    {"prefix": ["--mode", "rpc", "--no-session", "--offline", "--no-extensions"],
     "pi": {"get_available_models": _PI_MODELS, "set_model": {}, "set_thinking_level": {}, "prompt": {},
            "get_last_assistant_text": {"text": '{"title": "Echo Greeting via Pi", "needsRefinement": false}'}},
     "piEvents": {"prompt": [
         {"type": "message_end", "message": {"role": "assistant", "stopReason": "stop"}},
         {"type": "agent_settled"}]}},
    {"prefix": ["--mode", "rpc"], "pi": {"get_state": _PI_STATE, "get_available_models": _PI_MODELS,
                                         "get_commands": {"commands": []}}}]}

# A 1x1 PNG and a text file a client uploads and sends with the turn's message.
_ATTACHMENT_PNG = bytes.fromhex(
    "89504e470d0a1a0a0000000d4948445200000001000000010806000000"
    "1f15c4890000000d49444154789c63f8cfc0f01f0005000201a5f5cc2a0000000049454e44ae426082")
# A short PCM recording and an invalid file claiming the same type.
_WAV = bytes.fromhex("524946462600000057415645666d74201000000001000100803e0000007d0000"
                     "0200100064617461020000000000")
_AUDIO = [
    {"type": "file", "name": "sample.wav", "mimeType": "audio/wav", "content": _WAV},
    {"type": "file", "name": "song.mp3", "mimeType": "audio/mpeg",
     "content": b"ID3\x04" + bytes(6) + bytes.fromhex("fffb9000") + bytes(413)},
    {"type": "file", "name": "recording.m4a", "mimeType": "audio/mp4",
     "content": bytes.fromhex("00000008667479700000001c6d6f6f760000001468646c72") + bytes(8) + b"soun"},
    {"type": "file", "name": "clip.webm", "mimeType": "audio/webm",
     "content": bytes.fromhex("1a45dfa3847765626d18538067ff1654ae6b85ae83838102")},
    {"type": "file", "name": "speech.ogg", "mimeType": "audio/ogg",
     "content": b"OggS\0\x02" + bytes(20) + b"\x01\x08OpusHeadOggS" + bytes(23)},
    {"type": "file", "name": "broken.wav", "mimeType": "audio/wav", "content": _WAV[:-2]},
]
_UPLOADS = [
    {"type": "image", "name": "pixel.png", "mimeType": "image/png", "content": _ATTACHMENT_PNG},
    {"type": "file", "name": "notes.md", "mimeType": "text/markdown", "content": "# Notes\nFixture file.\n"},
]

# A local ACP Registry agent instance, run as `fixture-acp --acp` from PATH.
_ACP_LOCAL = {"driver": "acpRegistry", "displayName": "Fixture ACP",
              "config": {"source": "local", "commandPath": "fixture-acp", "commandArgs": ["--acp"]}}
PROVIDER_SCENARIOS = [
    {"name": "codex turn", "instance": "codex", "model": "fixture", "scenario": "codex_turn.json"},
    {"name": "codex scheduled trigger", "instance": "codex", "model": "fixture", "scenario": "codex_turn.json",
     "dispatch": {"scheduledTaskId": "scheduled-task:fixture"}},
    {"name": "codex client claiming agent", "instance": "codex", "model": "fixture", "scenario": "codex_turn.json",
     "dispatch": {"createdBy": "agent", "creationSource": "mcp"}},
    {"name": "codex native audio", "instance": "codex", "model": "fixture", "scenario": "codex_audio.json",
     "statusBeforeTurn": True, "uploads": _AUDIO},
    {"name": "codex audio unsupported", "instance": "codex", "model": "text-only", "scenario": "codex_audio.json",
     "statusBeforeTurn": True, "uploads": _AUDIO[:1]},
    # The message carries uploads: claimed for the thread, shown on it, and sent to the CLI.
    {"name": "codex attachments", "instance": "codex", "model": "fixture", "scenario": "codex_turn.json",
     "uploads": _UPLOADS},
    {"name": "claude attachments", "instance": "claudeAgent", "model": "claude-opus-5-5",
     "scenario": "claude_turn.json", "uploads": _UPLOADS},
    # The turn calls T3's tools on the MCP server the server gave its CLI.
    {"name": "codex agent mcp", "instance": "codex", "model": "fixture", "scenario": "codex_mcp.json"},
    {"name": "claude agent mcp", "instance": "claudeAgent", "model": "claude-opus-5-5", "scenario": "claude_mcp.json"},
    # The thread toolkit, called by the thread on itself and on a thread it forks.
    {"name": "codex thread tools", "instance": "codex", "model": "fixture", "scenario": "codex_thread_tools.json"},
    # A delegated task the parent waits on: its child runs in a process of its own (Claude runs one
    # per thread on both servers), and its result answers the wait.
    {"name": "claude delegate", "instance": "claudeAgent", "model": "claude-opus-5-5",
     "scenario": "claude_delegate.json", "awaitStatus": True},
    # A delegated task in its own worktree (`isolation: "worktree"`): the child waits, preparing,
    # while the server checks out the parent's commit on a temporary branch and renames it to a
    # generated name, then runs in that checkout.
    {"name": "claude delegate worktree", "instance": "claudeAgent", "model": "claude-opus-5-5",
     "scenario": "claude_delegate_worktree.json", "awaitStatus": True},
    # A thread the agent launches in a new worktree (`workspaceStrategy: {type: "worktree"}`): its
    # run waits, preparing, while the server checks out the base on the named branch, then runs
    # there; a base that resolves to no commit, or a branch that exists, is refused first.
    {"name": "claude launch worktree", "instance": "claudeAgent", "model": "claude-opus-5-5",
     "scenario": "claude_launch_worktree.json", "awaitStatus": True},
    # A delegated task in a linked environment (`target.environmentId`): the task's thread is
    # launched there through the link, followed until its run ends, and its reply becomes the
    # task's result here.
    {"name": "claude delegate remote", "instance": "claudeAgent", "model": "claude-opus-5-5",
     "scenario": "claude_delegate_remote.json", "awaitStatus": True, "peer": {"finish_after": 1}},
    {"name": "claude delegate remote worktree", "instance": "claudeAgent", "model": "claude-opus-5-5",
     "scenario": "claude_delegate_remote.json", "awaitStatus": True, "remoteWorktree": True,
     "peer": {"finish_after": 1}},
    {"name": "claude delegate remote question", "instance": "claudeAgent", "model": "claude-opus-5-5",
     "scenario": "claude_delegate_remote.json", "awaitStatus": True,
     "peer": {"finish_after": 2, "question": True}},
    # A follow-up to a finished task in a linked environment (t3_thread_send there): it becomes a task
    # of its own, recorded with the run the send started there and followed through the link.
    {"name": "claude delegate remote followup", "instance": "claudeAgent", "model": "claude-opus-5-5",
     "scenario": "claude_delegate_remote_followup.json", "awaitStatus": True, "settleRuns": 2,
     # The follow-up's run there ends a few seconds after the parent's turn, and its result wakes
     # the idle parent, whose running CLI reads it with task_status.
     "peer": {"finish_after": 1, "follow_up_after": 3}},
    # A task in a linked environment cancelled while its thread there runs: the thread there is
    # stopped through the link, and cancelling it again stops it there again. The cancelled result
    # is steered into the parent's turn, which ends before reading it; the CLI then answers it as
    # its next turn, as Claude Code does.
    {"name": "claude delegate remote cancel", "instance": "claudeAgent", "model": "claude-opus-5-5",
     "scenario": "claude_delegate_remote_cancel.json", "awaitStatus": True, "peer": {"finish_after": None},
     "settleRuns": 2},
    # The user stops a parent whose task in a linked environment still runs: the task ends here
    # as interrupted ("Stopped with its parent"), and its follower stops it there.
    {"name": "claude delegate remote stop", "instance": "claudeAgent", "model": "claude-opus-5-5",
     "scenario": "claude_delegate_remote_stop.json", "awaitStatus": True, "peer": {"finish_after": None},
     "change": {"type": "thread.stop"}, "changeAfter": "subagent"},
    # A delegated task that runs on after the parent's turn: its result wakes the idle parent
    # with a delivery turn, which reads it with task_status.
    {"name": "claude delegate async", "instance": "claudeAgent", "model": "claude-opus-5-5",
     "scenario": "claude_delegate_async.json", "awaitStatus": True, "settleRuns": 2},
    # A delegated task the parent cancels while its child runs: the child is interrupted, the
    # task ends interrupted without waking the parent, and cancelling it again keeps its result.
    {"name": "claude delegate cancel", "instance": "claudeAgent", "model": "claude-opus-5-5",
     "scenario": "claude_delegate_cancel.json", "awaitStatus": True},
    # The user stops a parent whose delegated task still runs: the stop reaches the child too.
    {"name": "claude delegate stop", "instance": "claudeAgent", "model": "claude-opus-5-5",
     "scenario": "claude_delegate_stop.json", "awaitStatus": True,
     "change": {"type": "thread.stop"}, "changeAfter": "subagent"},
    # Threads the agent creates: one started with its prompt, one left idle, each a card on the
    # parent's timeline.
    {"name": "claude create threads", "instance": "claudeAgent", "model": "claude-opus-5-5",
     "scenario": "claude_create_threads.json", "awaitStatus": True},
    # A follow-up to a finished child: the parent sends it more work, which becomes a follow-up
    # task whose result wakes the parent.
    {"name": "claude delegate followup", "instance": "claudeAgent", "model": "claude-opus-5-5",
     "scenario": "claude_delegate_followup.json", "awaitStatus": True, "settleRuns": 2},
    # A restart while a delegated task's child runs: the child's work continues after the
    # restart, and its result reaches the parent.
    # A delegated task that finishes while its parent's Claude turn still runs: its result waits
    # behind that turn (steering a Claude turn would interrupt its tools) and runs next.
    {"name": "claude delegate live", "instance": "claudeAgent", "model": "claude-opus-5-5",
     "scenario": "claude_delegate_live.json", "awaitStatus": True, "settleRuns": 2, "awaitCheckpoint": True},
    # A delegated task that finishes while its parent's Codex turn still runs: its result steers
    # into that turn (turn/steer), which reads it.
    {"name": "codex delegate live", "instance": "codex", "model": "fixture",
     "scenario": "codex_delegate_live.json", "awaitStatus": True},
    # A Claude agent runs a native subagent (the Agent tool) in the foreground: the subagent shows
    # on the parent, on a child thread of its own with its prompt.
    {"name": "claude native subagent", "instance": "claudeAgent", "model": "claude-opus-5-5",
     "scenario": "claude_subagent.json", "children": True},
    # A Claude agent runs a native subagent in the background: the turn ends while the child runs,
    # and the child's end, with no turn running, wakes Claude with a run that names the subagent.
    {"name": "claude native subagent background", "instance": "claudeAgent", "model": "claude-opus-5-5",
     "scenario": "claude_subagent_background.json", "children": True, "settleRuns": 2},
    # A `context: fork` skill runs as a native subagent too: its task names no tool call, and its
    # frames, which follow its task's end, name `forked-command-<skill>`; its report is its last reply.
    {"name": "claude forked skill", "instance": "claudeAgent", "model": "claude-opus-5-5",
     "scenario": "claude_forked_skill.json", "children": True},
    # The same fork with its transcript: shown while the fork runs, its report only there.
    {"name": "claude forked skill transcript", "instance": "claudeAgent", "model": "claude-opus-5-5",
     "scenario": "claude_forked_skill_transcript.json", "children": True},
    # The same with the child's own tool call: the child's command shows on its child thread.
    {"name": "claude native subagent tools", "instance": "claudeAgent", "model": "claude-opus-5-5",
     "scenario": "claude_subagent_tools.json", "children": True},
    # A Codex agent spawns a native subagent on a child thread of its own (collabAgentToolCall
    # spawnAgent), waits for it and reports its answer.
    {"name": "codex native subagent", "instance": "codex", "model": "fixture",
     "scenario": "codex_subagent.json", "children": True},
    # The same as Codex 0.170 reports it: subAgentActivity started and completed around a wait
    # that names no agents, the child's own notifications going to its thread only.
    {"name": "codex native subagent activity", "instance": "codex", "model": "fixture",
     "scenario": "codex_subagent_activity.json", "children": True},
    # A subagent that finishes after its parent's turn ended wakes the idle parent: its next run
    # takes the subagent's result as its message (a subagent notification).
    {"name": "codex native subagent wake", "instance": "codex", "model": "fixture",
     "scenario": "codex_subagent_wake.json", "children": True, "settleRuns": 2},
    # The user stops a parent whose native subagent still runs: Codex interrupts the child too,
    # whose turn and the parent's subagent end interrupted (the child's after the parent's).
    {"name": "codex native subagent stop", "instance": "codex", "model": "fixture",
     "scenario": "codex_subagent_stop.json", "children": True, "interrupt": "subagent"},
    # The user stops the parent before its subagent's turn starts: the child's turn, starting
    # after the parent's turn ended, is interrupted at once and recorded nowhere.
    {"name": "codex native subagent late stop", "instance": "codex", "model": "fixture",
     "scenario": "codex_subagent_late_stop.json", "children": True, "interrupt": "subagent"},
    # Codex delegation counterparts: parent and child share the instance's app-server.
    {"name": "codex delegate", "instance": "codex", "model": "fixture",
     "scenario": "codex_delegate.json", "awaitStatus": True},
    {"name": "codex delegate async", "instance": "codex", "model": "fixture",
     "scenario": "codex_delegate_async.json", "awaitStatus": True, "settleRuns": 2},
    {"name": "codex delegate followup", "instance": "codex", "model": "fixture",
     "scenario": "codex_delegate_followup.json", "awaitStatus": True, "settleRuns": 2},
    {"name": "codex delegate cancel", "instance": "codex", "model": "fixture",
     "scenario": "codex_delegate_cancel.json", "awaitStatus": True},
    {"name": "codex delegate stop", "instance": "codex", "model": "fixture",
     "scenario": "codex_delegate_stop.json", "awaitStatus": True,
     "change": {"type": "thread.stop"}, "changeAfter": "command"},
    {"name": "codex delegate restart", "instance": "codex", "model": "fixture",
     "scenario": "codex_delegate_restart.json", "awaitStatus": True, "settleRuns": 2,
     "restart": {"after": "settled"}},
    {"name": "claude delegate restart", "instance": "claudeAgent", "model": "claude-opus-5-5",
     "scenario": "claude_delegate_restart.json", "awaitStatus": True, "settleRuns": 2,
     "restart": {"after": "settled"}},
    # Codex keeps a rejected recording in the native thread. The next request must
    # start a fresh thread and recover its context before sending the follow-up.
    {"name": "codex rejected audio recovery", "instance": "codex", "model": "fixture",
     "scenario": "codex_rejected_audio.json", "followUp": "Try again without the audio", "comparePrompt": True},
    {"name": "codex failed turn", "instance": "codex", "model": "fixture", "scenario": "codex_failed.json"},
    # Codex retries a dropped stream (`error` with willRetry): a provider retry item shows,
    # then recovers when output resumes, or becomes the failure the turn ends with.
    {"name": "codex retry recovers", "instance": "codex", "model": "fixture",
     "scenario": "codex_retry_recovers.json"},
    {"name": "codex retry fails", "instance": "codex", "model": "fixture", "scenario": "codex_retry_fails.json"},
    # Runtime requests: what each server asks the user, and what it answers the CLI.
    {"name": "codex approval", "instance": "codex", "model": "fixture", "scenario": "codex_approval.json",
     "respond": {"decision": "accept"}},
    {"name": "codex approval for session", "instance": "codex", "model": "fixture",
     "scenario": "codex_approval.json", "respond": {"decision": "acceptForSession"}},
    {"name": "codex approval declined", "instance": "codex", "model": "fixture", "scenario": "codex_approval.json",
     "respond": {"decision": "decline"}},
    {"name": "codex approval interrupted", "instance": "codex", "model": "fixture",
     "scenario": "codex_approval_interrupt.json", "interrupt": "request"},
    {"name": "codex approval-required", "instance": "codex", "model": "fixture", "scenario": "codex_approval.json",
     "runtimeMode": "approval-required", "respond": {"decision": "accept"}},
    {"name": "codex auto-accept-edits", "instance": "codex", "model": "fixture", "scenario": "codex_approval.json",
     "runtimeMode": "auto-accept-edits", "respond": {"decision": "decline"}},
    {"name": "codex user input", "instance": "codex", "model": "fixture", "scenario": "codex_user_input.json",
     "respond": {"answers": {"color": "Blue"}}},
    {"name": "codex crash", "instance": "codex", "model": "fixture", "scenario": "codex_crash.json"},
    # A turn that completes while its command still runs: the command is background work.
    {"name": "codex background command", "instance": "codex", "model": "fixture",
     "scenario": "codex_background.json"},
    {"name": "codex missing", "instance": "codex", "model": "fixture", "scenario": None},
    {"name": "codex interrupt", "instance": "codex", "model": "fixture", "scenario": "codex_interrupt.json",
     "interrupt": "command"},
    # An ACP Registry agent run from a local command (`source: local`), in the generic ACP flavor.
    {"name": "acp local turn", "instance": "acp-local", "model": "default", "scenario": "acp_turn.json",
     "enable": _ACP_LOCAL},
    # A model the session lists and is not on is set before the prompt (`session/set_model`).
    {"name": "acp model", "instance": "acp-local", "model": "fixture-large", "scenario": "acp_turn.json",
     "enable": _ACP_LOCAL},
    # A second turn prompts the session the thread's agent keeps.
    {"name": "acp second turn", "instance": "acp-local", "model": "default", "scenario": "acp_two_turns.json",
     "enable": _ACP_LOCAL, "followUp": "Now append a line"},
    # Supervised: the agent's permission requests go to the user, with the default decisions.
    {"name": "acp approval", "instance": "acp-local", "model": "default", "scenario": "acp_approval.json",
     "enable": _ACP_LOCAL, "runtimeMode": "approval-required", "respond": {"decision": "accept"}},
    {"name": "acp approval for session", "instance": "acp-local", "model": "default",
     "scenario": "acp_approval.json", "enable": _ACP_LOCAL, "runtimeMode": "approval-required",
     "respond": {"decision": "acceptForSession"}},
    {"name": "acp approval declined", "instance": "acp-local", "model": "default", "scenario": "acp_approval.json",
     "enable": _ACP_LOCAL, "runtimeMode": "approval-required", "respond": {"decision": "decline"}},
    # Auto: the generic flavor answers the agent's requests itself (Grok's asks).
    {"name": "acp auto", "awaitCheckpoint": True, "instance": "acp-local", "model": "default", "scenario": "acp_approval.json",
     "enable": _ACP_LOCAL, "runtimeMode": "auto"},
    # Stop cancels the prompt (`session/cancel`), and the agent keeps running for the next turn.
    {"name": "acp interrupt", "instance": "acp-local", "model": "default", "scenario": "acp_interrupt.json",
     "enable": _ACP_LOCAL, "interrupt": "command"},
    {"name": "acp approval interrupted", "instance": "acp-local", "model": "default",
     "scenario": "acp_approval_interrupt.json", "enable": _ACP_LOCAL, "runtimeMode": "approval-required",
     "interrupt": "request"},
    {"name": "acp stop then turn", "instance": "acp-local", "model": "default",
     "scenario": "acp_stop_then_turn.json", "enable": _ACP_LOCAL, "interrupt": "command",
     "followUp": "Now append a line"},
    # A prompt the agent fails fails the turn with its message.
    {"name": "acp failed turn", "awaitCheckpoint": True, "instance": "acp-local", "model": "default", "scenario": "acp_failed.json",
     "enable": _ACP_LOCAL},
    # A local executable that is not on PATH.
    {"name": "acp local missing", "instance": "acp-local", "model": "default", "scenario": None,
     "enable": _ACP_LOCAL},
    # An agent from the ACP Registry: its downloaded command, with its distribution's arguments
    # and environment.
    {"name": "acp registry turn", "instance": "acp-registry", "model": "default", "scenario": "acp_turn.json",
     "enable": {"driver": "acpRegistry", "displayName": "Fixture Agent",
                "config": {"source": "registry", "agentId": "fixture-agent"}}, "registryAgent": True},
    # Pi over its RPC mode: a turn streams thinking, a bash command and the reply, and settles once
    # Pi is idle; the session file is the native thread.
    {"name": "pi turn", "instance": "pi", "enable": "pi", "model": "default", "scenario": "pi_turn.json"},
    # A second turn prompts the process the thread keeps.
    {"name": "pi second turn", "instance": "pi", "enable": "pi", "model": "default",
     "scenario": "pi_two_turns.json", "followUp": "Now append a line"},
    # A selected model is set before the first prompt (`set_model`).
    {"name": "pi model", "instance": "pi", "enable": "pi", "model": "openai/gpt-5.6", "scenario": "pi_turn.json"},
    # Stop: Pi's queue is cleared and its run aborted, then the process is stopped; the next turn's
    # process resumes the session file (`--session`).
    {"name": "pi interrupt", "instance": "pi", "enable": "pi", "model": "default", "scenario": "pi_interrupt.json",
     "interrupt": "command"},
    {"name": "pi stop then resume", "instance": "pi", "enable": "pi", "model": "default",
     "scenario": "pi_stop_resume.json", "interrupt": "command", "followUp": "Now append a line"},
    # Supervised: T3's extension asks before a command runs (`extension_ui_request` confirm), and
    # the answer goes back as `extension_ui_response`.
    {"name": "pi approval", "instance": "pi", "enable": "pi", "model": "default", "scenario": "pi_approval.json",
     "runtimeMode": "approval-required", "respond": {"decision": "accept"}},
    {"name": "pi approval declined", "instance": "pi", "enable": "pi", "model": "default",
     "scenario": "pi_approval.json", "runtimeMode": "approval-required", "respond": {"decision": "decline"}},
    {"name": "pi approval for session", "instance": "pi", "enable": "pi", "model": "default",
     "scenario": "pi_approval.json", "runtimeMode": "approval-required", "respond": {"decision": "acceptForSession"}},
    # A message steers the running turn: another prompt (`streamingBehavior: "steer"`) Pi reads at
    # its next step.
    {"name": "pi steer", "instance": "pi", "enable": "pi", "model": "default", "scenario": "pi_steer.json",
     "steer": {"text": "Also print the date", "ack": "Steered: printing the date too"}},
    # A model error fails the turn with Pi's message.
    {"name": "pi failed turn", "instance": "pi", "enable": "pi", "model": "default", "scenario": "pi_failed.json"},
    {"name": "pi failed turn with a running tool", "instance": "pi", "enable": "pi", "model": "default", "scenario": "pi_failed_tool.json"},
    {"name": "pi missing", "instance": "pi", "enable": "pi", "model": "default", "scenario": None},
    # OpenCode 1.x on an `opencode serve` of the session's own: T3's MCP server is registered, the
    # prompt goes to `prompt_async` and the event stream carries reasoning, a command, an edit and
    # the reply until the session is idle; the OpenCode session is the native thread.
    {"name": "opencode turn", "instance": "opencode", "enable": "opencode", "model": "anthropic/claude-opus-5-5", "scenario": "opencode_turn.json"},
    # A second turn prompts the session the thread keeps.
    {"name": "opencode second turn", "instance": "opencode", "enable": "opencode", "model": "anthropic/claude-opus-5-5", "scenario": "opencode_two_turns.json", "followUp": "Now append a line"},
    # Stop aborts the session's run; the turn ends when OpenCode reports it idle.
    {"name": "opencode interrupt", "instance": "opencode", "enable": "opencode", "model": "anthropic/claude-opus-5-5", "scenario": "opencode_interrupt.json", "interrupt": "command"},
    # Supervised: the session's rules ask before a command runs (`permission.asked`), and the
    # answer goes to `POST /permission/<id>/reply`.
    {"name": "opencode approval", "instance": "opencode", "enable": "opencode", "model": "anthropic/claude-opus-5-5", "scenario": "opencode_approval.json",
     "runtimeMode": "approval-required", "respond": {"decision": "accept"}},
    {"name": "opencode approval declined", "instance": "opencode", "enable": "opencode", "model": "anthropic/claude-opus-5-5", "scenario": "opencode_approval_declined.json",
     "runtimeMode": "approval-required", "respond": {"decision": "decline"}},
    {"name": "opencode approval for session", "instance": "opencode", "enable": "opencode", "model": "anthropic/claude-opus-5-5", "scenario": "opencode_approval.json",
     "runtimeMode": "approval-required", "respond": {"decision": "acceptForSession"}},
    # A message steers the running turn: another `prompt_async` with the turn's model and system text.
    {"name": "opencode steer", "instance": "opencode", "enable": "opencode", "model": "anthropic/claude-opus-5-5", "scenario": "opencode_steer.json",
     "steer": {"text": "Also print the date", "ack": "Steered: printing the date too"}},
    # A provider error fails the turn with its message (a 429 is a usage limit).
    {"name": "opencode failed turn", "instance": "opencode", "enable": "opencode", "model": "anthropic/claude-opus-5-5", "scenario": "opencode_failed.json"},
    {"name": "opencode failed turn with a running tool", "instance": "opencode", "enable": "opencode", "model": "anthropic/claude-opus-5-5", "scenario": "opencode_failed_tool.json"},
    {"name": "opencode missing", "instance": "opencode", "enable": "opencode", "model": "anthropic/claude-opus-5-5", "scenario": None},
    # Antigravity's `agy acp`: the prepared profile's environment, eager sign-in, its session's
    # modes, its command shapes (`CommandLine`, `combinedOutput`) and the reply.
    {"name": "antigravity turn", "instance": "antigravity", "enable": "antigravity", "model": "antigravity-default", "scenario": "agy_turn.json"},
    # A second turn prompts the agent the thread keeps.
    {"name": "antigravity second turn", "instance": "antigravity", "enable": "antigravity", "model": "antigravity-default", "scenario": "agy_two_turns.json", "followUp": "Now append a line"},
    # Supervised: agy asks, with its labels (Allow once, Allow for this thread, Deny, Cancel).
    # Auto-accept-edits: agy's edit request is allowed without asking (the generic flavor's
    # `acpOperationDisposition` with no sandbox lets a mutation through); the file is written and
    # the turn ends, as the reference's does. Live, every edit waited on an approval.
    {"name": "antigravity auto-accept-edits", "instance": "antigravity", "enable": "antigravity",
     "model": "antigravity-default", "scenario": "agy_edit_auto.json", "runtimeMode": "auto-accept-edits"},
    # Not in the reference (user decision): in Auto-accept edits Antigravity runs an allowlisted
    # read-only command line unasked, where the reference asks (expected differences, listed).
    {"name": "antigravity auto-accept-edits read-only command", "instance": "antigravity", "enable": "antigravity", "model": "antigravity-default", "scenario": "agy_command_ls.json",
     "runtimeMode": "auto-accept-edits", "respond": {"decision": "accept"}},
    # Anything else still asks, as in the reference: a write, a redirection, a chain, a
    # substitution, a pipe into a shell, and a read-only command in approval-required.
    {"name": "antigravity auto-accept-edits write command", "instance": "antigravity", "enable": "antigravity", "model": "antigravity-default", "scenario": "agy_command_touch.json",
     "runtimeMode": "auto-accept-edits", "respond": {"decision": "accept"}},
    {"name": "antigravity auto-accept-edits redirection", "instance": "antigravity", "enable": "antigravity", "model": "antigravity-default", "scenario": "agy_command_redirect.json",
     "runtimeMode": "auto-accept-edits", "respond": {"decision": "accept"}},
    {"name": "antigravity auto-accept-edits chained command", "instance": "antigravity", "enable": "antigravity", "model": "antigravity-default", "scenario": "agy_command_chain.json",
     "runtimeMode": "auto-accept-edits", "respond": {"decision": "accept"}},
    {"name": "antigravity auto-accept-edits substitution", "instance": "antigravity", "enable": "antigravity", "model": "antigravity-default", "scenario": "agy_command_substitution.json",
     "runtimeMode": "auto-accept-edits", "respond": {"decision": "accept"}},
    {"name": "antigravity auto-accept-edits pipe into a shell", "instance": "antigravity", "enable": "antigravity", "model": "antigravity-default", "scenario": "agy_command_pipe_shell.json",
     "runtimeMode": "auto-accept-edits", "respond": {"decision": "accept"}},
    {"name": "antigravity approval read-only command", "instance": "antigravity", "enable": "antigravity", "model": "antigravity-default", "scenario": "agy_command_ls.json",
     "runtimeMode": "approval-required", "respond": {"decision": "accept"}},
    # A turn's session gives the instance its models, runtime modes and version
    # (`onSessionStarted`), so the instance's status lists them after the turn.
    {"name": "antigravity models from a turn", "instance": "antigravity", "enable": "antigravity",
     "model": "antigravity-default", "scenario": "agy_turn.json", "status": True},
    {"name": "antigravity approval", "instance": "antigravity", "enable": "antigravity", "model": "antigravity-default", "scenario": "agy_approval.json",
     "runtimeMode": "approval-required", "respond": {"decision": "accept"}},
    {"name": "antigravity approval declined", "instance": "antigravity", "enable": "antigravity", "model": "antigravity-default", "scenario": "agy_approval.json",
     "runtimeMode": "approval-required", "respond": {"decision": "decline"}},
    {"name": "antigravity approval for session", "instance": "antigravity", "enable": "antigravity", "model": "antigravity-default", "scenario": "agy_approval.json",
     "runtimeMode": "approval-required", "respond": {"decision": "acceptForSession"}},
    # Auto: agy's own Auto decided what it asks, so its requests go to the user.
    {"name": "antigravity auto", "instance": "antigravity", "enable": "antigravity", "model": "antigravity-default", "scenario": "agy_approval.json", "runtimeMode": "auto",
     "respond": {"decision": "accept"}},
    # Stop cancels the prompt (`session/cancel`); the agent is kept.
    {"name": "antigravity interrupt", "instance": "antigravity", "enable": "antigravity", "model": "antigravity-default", "scenario": "agy_interrupt.json", "interrupt": "command"},
    {"name": "antigravity failed turn", "instance": "antigravity", "enable": "antigravity", "model": "antigravity-default", "scenario": "agy_failed.json"},
    {"name": "antigravity missing", "instance": "antigravity", "enable": "antigravity", "model": "antigravity-default", "scenario": None},
    # OpenCode 2: one `opencode serve` for the instance, its event stream (`GET /api/event`) routed by
    # session; T3's MCP server and instructions are written for the thread, the prompt goes to
    # `POST /api/session/<id>/prompt` with T3's own id, and the execution's end ends the turn.
    {"name": "opencode2 turn", "instance": "opencode", "enable": "opencode", "model": "anthropic/claude-opus-5-5", "scenario": "opencode2_turn.json"},
    # A second turn prompts the session the instance's provider session keeps for the thread.
    {"name": "opencode2 second turn", "instance": "opencode", "enable": "opencode", "model": "anthropic/claude-opus-5-5", "scenario": "opencode2_two_turns.json", "followUp": "Now append a line"},
    # Stop asks OpenCode to interrupt; the turn ends with session.execution.interrupted.
    {"name": "opencode2 interrupt", "instance": "opencode", "enable": "opencode", "model": "anthropic/claude-opus-5-5", "scenario": "opencode2_interrupt.json", "interrupt": "command"},
    # Supervised: the session's rules ask before a shell command (`permission.asked`); the answer is a
    # reply decision ("once"), a decline also steers a note to the model first, and an allow for the
    # session adds the command's patterns to the session's rules, then replies "once".
    {"name": "opencode2 approval", "instance": "opencode", "enable": "opencode", "model": "anthropic/claude-opus-5-5", "scenario": "opencode2_approval.json",
     "runtimeMode": "approval-required", "respond": {"decision": "accept"}},
    {"name": "opencode2 approval declined", "instance": "opencode", "enable": "opencode", "model": "anthropic/claude-opus-5-5", "scenario": "opencode2_approval_declined.json",
     "runtimeMode": "approval-required", "respond": {"decision": "decline"}},
    {"name": "opencode2 approval for session", "instance": "opencode", "enable": "opencode", "model": "anthropic/claude-opus-5-5", "scenario": "opencode2_approval.json",
     "runtimeMode": "approval-required", "respond": {"decision": "acceptForSession"}},
    # OpenCode's question tool asks through a form, answered with `POST .../form/<id>/reply`.
    {"name": "opencode2 question", "instance": "opencode", "enable": "opencode", "model": "anthropic/claude-opus-5-5", "scenario": "opencode2_question.json",
     "respond": {"answers": {"q0": "Blue"}}},
    # A message steers the running turn: another prompt with `delivery: "steer"`.
    {"name": "opencode2 steer", "instance": "opencode", "enable": "opencode", "model": "anthropic/claude-opus-5-5", "scenario": "opencode2_steer.json",
     "steer": {"text": "Also print the date", "ack": "Steered: printing the date too"}},
    # A provider error fails the turn with its message (a rate limit is a usage limit); the session stays ready.
    {"name": "opencode2 failed turn", "instance": "opencode", "enable": "opencode", "model": "anthropic/claude-opus-5-5", "scenario": "opencode2_failed.json"},
    {"name": "opencode2 failed turn with a running tool", "instance": "opencode", "enable": "opencode", "model": "anthropic/claude-opus-5-5", "scenario": "opencode2_failed_tool.json"},
    # Kiro's `kiro-cli acp` (V3): its hooks opt-in, Kiro's default model kept (no option writes in
    # Full access), its cloud-config call dropped, and its outputs (`rawOutput.message`).
    {"name": "kiro turn", "instance": "kiro", "enable": "kiro", "model": "default", "scenario": "kiro_turn.json"},
    # A second turn prompts the agent the thread keeps.
    {"name": "kiro second turn", "instance": "kiro", "enable": "kiro", "model": "default", "scenario": "kiro_two_turns.json",
     "followUp": "Now append a line"},
    # A named model is written to Kiro's `model` option, then the effort Kiro advertises for it.
    {"name": "kiro model and effort", "instance": "kiro", "enable": "kiro", "model": "claude-opus-5.5",
     "modelOptions": [{"id": "reasoningEffort", "value": "high"}], "scenario": "kiro_model.json"},
    # Supervised: Autopilot goes off and Kiro asks, with its labels (Allow once, Deny, Cancel).
    {"name": "kiro approval", "instance": "kiro", "enable": "kiro", "model": "default", "scenario": "kiro_approval.json",
     "runtimeMode": "approval-required", "respond": {"decision": "accept"}},
    {"name": "kiro approval declined", "instance": "kiro", "enable": "kiro", "model": "default", "scenario": "kiro_approval.json",
     "runtimeMode": "approval-required", "respond": {"decision": "decline"}},
    # Kiro's card offers no "this session" (its allow_always saves a workspace rule): allow once.
    {"name": "kiro approval for session", "instance": "kiro", "enable": "kiro", "model": "default", "scenario": "kiro_approval.json",
     "runtimeMode": "approval-required", "respond": {"decision": "acceptForSession"}},
    # Auto: Kiro has no auto mode, so it runs Supervised (Autopilot off) and its request goes to the user.
    {"name": "kiro auto", "instance": "kiro", "enable": "kiro", "model": "default", "scenario": "kiro_approval.json",
     "runtimeMode": "auto", "respond": {"decision": "accept"}},
    # Stop once Kiro started the prompt: `session/cancel`, and the agent is kept.
    {"name": "kiro interrupt", "instance": "kiro", "enable": "kiro", "model": "default", "scenario": "kiro_interrupt.json",
     "interrupt": "command"},
    # A message steers the running turn (`_session/steer`); its `[STEERING …]` note is not shown.
    {"name": "kiro steer", "instance": "kiro", "enable": "kiro", "model": "default", "scenario": "kiro_steer.json",
     "steer": {"text": "Also print the date", "ack": "Steered: printing the date too"}},
    {"name": "kiro failed turn", "instance": "kiro", "enable": "kiro", "model": "default", "scenario": "kiro_failed.json"},
    {"name": "kiro missing", "instance": "kiro", "enable": "kiro", "model": "default", "scenario": None},
    # fx's `fx acp`: its session `_meta` (profile MCP servers), Default resolved by `fx status --json`
    # in the thread's folder (the session's own model: nothing written), the effort at medium, and
    # the mode Full access asks for.
    {"name": "fx turn", "instance": "fx", "enable": "fx", "model": "default", "scenario": "fx_turn.json"},
    # A second turn prompts the agent the thread keeps, setting nothing again.
    {"name": "fx second turn", "instance": "fx", "enable": "fx", "model": "default", "scenario": "fx_two_turns.json",
     "followUp": "Now append a line"},
    # Default on a session running another model: fx's default model is written.
    {"name": "fx default model", "instance": "fx", "enable": "fx", "model": "default", "scenario": "fx_default.json"},
    # `backend:model` writes the backend, then the model from its list, then the effort; a follow-up on
    # another backend switches back, its effort (none chosen) at medium.
    {"name": "fx model and effort", "instance": "fx", "enable": "fx", "model": "codex:gpt-6-astra",
     "modelOptions": [{"id": "effort", "value": "high"}], "scenario": "fx_model.json",
     "followUp": "Now append a line", "followUpModel": {"instanceId": "fx", "model": "gateway:fx-small"}},
    # Supervised runs fx's `ask` mode, and fx's request goes to the user.
    {"name": "fx approval", "instance": "fx", "enable": "fx", "model": "default", "scenario": "fx_approval.json",
     "runtimeMode": "approval-required", "respond": {"decision": "accept"}},
    {"name": "fx approval declined", "instance": "fx", "enable": "fx", "model": "default", "scenario": "fx_approval.json",
     "runtimeMode": "approval-required", "respond": {"decision": "decline"}},
    {"name": "fx approval for session", "instance": "fx", "enable": "fx", "model": "default", "scenario": "fx_approval.json",
     "runtimeMode": "approval-required", "respond": {"decision": "acceptForSession"}},
    # Auto runs fx's automatic review, which asks only about what it refused: the user answers.
    {"name": "fx auto", "instance": "fx", "enable": "fx", "model": "default", "scenario": "fx_approval.json",
     "runtimeMode": "auto", "respond": {"decision": "accept"}},
    # Full access runs fx's `full-access`; T3 answers a request itself with `allow_once`.
    {"name": "fx full access", "instance": "fx", "enable": "fx", "model": "default", "scenario": "fx_approval.json"},
    # fx 0.0.13 advertises no full-access mode: the session does not open.
    {"name": "fx no full access", "instance": "fx", "enable": "fx", "model": "default",
     "scenario": "fx_no_full_access.json"},
    # Stop mid-command: cancel the prompt, then close the fx session and its children.
    {"name": "fx interrupt", "instance": "fx", "enable": "fx", "model": "default", "scenario": "fx_interrupt.json",
     "interrupt": "command"},
    # A steer: the reference cancels and prompts again with it; Rust queues it for the next turn.
    {"name": "fx steer", "instance": "fx", "enable": "fx", "model": "default", "scenario": "fx_steer.json",
     "steer": {"text": "Also print the date", "ack": "Steered: printing the date too"}},
    {"name": "fx failed turn", "instance": "fx", "enable": "fx", "model": "default", "scenario": "fx_failed.json"},
    {"name": "fx signed out", "instance": "fx", "enable": "fx", "model": "default", "scenario": "fx_signed_out.json"},
    {"name": "fx missing", "instance": "fx", "enable": "fx", "model": "default", "scenario": None},
    # Muse Code's `muse serve` over MSP, in Full access: the session starts on the catalog's default
    # model (`allowAll`, `:unrestricted`, T3's MCP server optional), and the turn carries the runtime
    # notes and the model's default effort. Reminder children stay hidden. Each waits for the status
    # check, whose catalog resolves "default".
    {"name": "muse turn", "instance": "muse", "enable": "muse", "model": "default", "scenario": "muse_turn.json",
     "statusBeforeTurn": True},
    # A second turn goes to the host the thread keeps, with its runtime notes again.
    {"name": "muse second turn", "instance": "muse", "enable": "muse", "model": "default",
     "scenario": "muse_two_turns.json", "followUp": "Now append a line", "statusBeforeTurn": True},
    # A named model and effort start the session; a follow-up on Default switches the model back.
    {"name": "muse model and effort", "instance": "muse", "enable": "muse", "model": "muse-spark-pro",
     "modelOptions": [{"id": "reasoningEffort", "value": "max"}], "scenario": "muse_two_turns.json",
     "followUp": "Now append a line", "followUpModel": {"instanceId": "muse", "model": "default"},
     "statusBeforeTurn": True},
    # An effort the model does not list falls back to the model's default.
    {"name": "muse effort unlisted", "instance": "muse", "enable": "muse", "model": "muse-spark-pro",
     "modelOptions": [{"id": "reasoningEffort", "value": "xhigh"}], "scenario": "muse_turn.json",
     "statusBeforeTurn": True},
    # Supervised: `promptUnmatched` and `:ask-me`, no `--disable-sandbox`; Muse's shell approval goes
    # to the user with its own choices (no separate cancel), and the answer is `approval/decide`.
    {"name": "muse approval", "instance": "muse", "enable": "muse", "model": "default",
     "scenario": "muse_approval.json", "runtimeMode": "approval-required", "respond": {"decision": "accept"},
     "statusBeforeTurn": True},
    {"name": "muse approval declined", "instance": "muse", "enable": "muse", "model": "default",
     "scenario": "muse_approval_declined.json", "runtimeMode": "approval-required",
     "respond": {"decision": "decline"}, "statusBeforeTurn": True},
    {"name": "muse approval always", "instance": "muse", "enable": "muse", "model": "default",
     "scenario": "muse_approval.json", "runtimeMode": "approval-required",
     "respond": {"decision": "acceptAlways"}, "statusBeforeTurn": True},
    # Muse's card offers no "this session": the answer is refused, nothing is decided, and Muse
    # settles the approval itself.
    {"name": "muse approval for session", "instance": "muse", "enable": "muse", "model": "default",
     "scenario": "muse_approval_session.json", "runtimeMode": "approval-required",
     "respond": {"decision": "acceptForSession"}, "statusBeforeTurn": True},
    # Auto runs as Supervised.
    {"name": "muse auto", "instance": "muse", "enable": "muse", "model": "default", "scenario": "muse_approval.json",
     "runtimeMode": "auto", "respond": {"decision": "accept"}, "statusBeforeTurn": True},
    # Stop mid-command: `turn/interrupt`, Muse's cancelled end, and the host is kept.
    {"name": "muse interrupt", "instance": "muse", "enable": "muse", "model": "default",
     "scenario": "muse_interrupt.json", "interrupt": "command", "statusBeforeTurn": True},
    # A message steers the running turn (`turn/steer` with the turn's id).
    {"name": "muse steer", "instance": "muse", "enable": "muse", "model": "default", "scenario": "muse_steer.json",
     "steer": {"text": "Also print the date", "ack": "Steered: printing the date too"}, "statusBeforeTurn": True},
    {"name": "muse failed turn", "instance": "muse", "enable": "muse", "model": "default",
     "scenario": "muse_failed.json", "statusBeforeTurn": True},
    {"name": "muse failed turn with a running tool", "instance": "muse", "enable": "muse", "model": "default",
     "scenario": "muse_failed_tool.json", "statusBeforeTurn": True},
    # A 429 refusal with its quota: a usage limit, with when it resets.
    {"name": "muse usage limit", "instance": "muse", "enable": "muse", "model": "default",
     "scenario": "muse_usage_limit.json", "statusBeforeTurn": True},
    # Muse exits mid-turn: the host fails, and the turn with it, broken.
    {"name": "muse crash", "instance": "muse", "enable": "muse", "model": "default", "scenario": "muse_crash.json",
     "statusBeforeTurn": True},
    {"name": "muse missing", "instance": "muse", "enable": "muse", "model": "default", "scenario": None},
    # The turn calls T3's tools on the MCP server its session's config names.
    {"name": "muse agent mcp", "instance": "muse", "enable": "muse", "model": "default", "scenario": "muse_mcp.json",
     "statusBeforeTurn": True},
    # Legacy Grok Build ACP was retired in T3 Code v0.1.15: both servers refuse
    # turns on a `grok` thread with the retirement error and launch no CLI.
    {"name": "grok retired", "instance": "grok", "enable": "grok", "model": "grok-build", "scenario": "grok_turn.json"},
    # OpenCode 1.x after a server restart: the fake `opencode serve` keeps its sessions and event
    # sequences (`serve.persist`), and the follow-up turn resumes ses_1 in its own directory.
    {"name": "opencode restart idle", "instance": "opencode", "enable": "opencode",
     "model": "anthropic/claude-opus-5-5", "scenario": "opencode_restart.json",
     "restart": {"after": "settled", "followUp": "Now append a line"}},
    # The resumed session lives in another directory than the server's (a thread handed to a
    # worktree): the reference moves it there (`move-session`) before the follow-up turn.
    {"name": "opencode restart moved", "instance": "opencode", "enable": "opencode",
     "model": "anthropic/claude-opus-5-5", "scenario": "opencode_resume_move.json",
     "restart": {"after": "settled", "followUp": "Now append a line"}},
    # A Claude turn that fails while its Bash call still runs.
    {"name": "claude failed turn with a running tool", "instance": "claudeAgent", "model": "claude-opus-5-5",
     "scenario": "claude_failed_tool.json"},
    {"name": "claude turn", "instance": "claudeAgent", "model": "claude-opus-5-5", "scenario": "claude_turn.json"},
    # A second turn on the same server runs in the instance's shared app-server, on the thread it
    # still has loaded.
    # A second Claude turn goes to the CLI the thread keeps running, as on the reference.
    {"name": "claude second turn", "instance": "claudeAgent", "model": "claude-opus-5-5",
     "scenario": "claude_two_turns.json", "followUp": "Now append a line"},
    {"name": "codex second turn", "instance": "codex", "model": "fixture", "scenario": "codex_two_turns.json",
     "followUp": "Now append a line"},
    # The follow-up picks another model of the thread's provider: the thread switches to it, the
    # running Claude CLI takes it in place (set_model, apply_flag_settings), Codex resumes its
    # thread with it, and the follow-up's prompt shows the switch (modelSwitch).
    # The thread is forked after its turn and the fork sent a message: the reference forks the
    # Claude session natively when it can, else hands the fork the source's history
    # (full_thread_summary). A side chat also gets the parent's activity since it started as
    # manual context.
    {"name": "claude fork", "instance": "claudeAgent", "model": "claude-opus-5-5", "scenario": "claude_fork.json",
     "fork": {"text": "Continue on the fork"}},
    {"name": "claude side chat", "instance": "claudeAgent", "model": "claude-opus-5-5",
     "scenario": "claude_fork.json", "fork": {"text": "Ask on the side", "sideChat": True}},
    # The fork merged back: the thread's next run takes what the fork did (fork_delta_summary).
    {"name": "claude fork merge back", "instance": "claudeAgent", "model": "claude-opus-5-5",
     "scenario": "claude_fork.json", "fork": {"text": "Continue on the fork", "mergeBack": "Back on the main thread"}},
    # The follow-up switches the thread to another provider: the reference opens a provider
    # thread for it and hands it the thread's history (a full_thread_summary context handoff).
    {"name": "codex then claude", "instance": "codex", "model": "fixture", "scenario": "switch_codex_claude.json",
     "followUp": "Now append a line", "followUpModel": {"instanceId": "claudeAgent", "model": "claude-opus-5-5"}},
    # Back on Codex, its own thread resumes and takes only what happened since it last ran
    # (delta_since_target_last_seen), as native items.
    {"name": "codex then claude then codex", "instance": "codex", "model": "fixture",
     "scenario": "switch_back_codex.json", "followUp": ["Now append a line", "And one more"],
     "followUpModel": [{"instanceId": "claudeAgent", "model": "claude-opus-5-5"},
                       {"instanceId": "codex", "model": "fixture"}]},
    # The other way, Codex takes the history as native items (thread/inject_items) before the prompt.
    {"name": "claude then codex", "instance": "claudeAgent", "model": "claude-opus-5-5",
     "scenario": "switch_codex_claude.json", "followUp": "Now append a line",
     "followUpModel": {"instanceId": "codex", "model": "fixture"}},
    {"name": "claude model switch", "instance": "claudeAgent", "model": "claude-opus-5-5",
     "scenario": "claude_two_turns.json", "followUp": "Now append a line",
     "followUpModel": {"instanceId": "claudeAgent", "model": "claude-sonnet-5-5"}},
    {"name": "codex model switch", "instance": "codex", "model": "fixture", "scenario": "codex_model_switch.json",
     "followUp": "Now append a line", "followUpModel": {"instanceId": "codex", "model": "fixture-mini"}},
    # With no turn running, the thread's Claude CLI wakes on its own and writes a turn of its own:
    # it opens a continuation run ("Background task completed.", a background-activity
    # notification from the provider) that shows that turn.
    {"name": "claude wake", "instance": "claudeAgent", "model": "claude-opus-5-5", "scenario": "claude_wake.json",
     "settleRuns": 2},
    # A command Claude started in the background finishes while no turn runs: Claude reports it
    # (task_notification) and wakes; the continuation run names the command and how it ended.
    {"name": "claude background wake", "instance": "claudeAgent", "model": "claude-opus-5-5",
     "scenario": "claude_background_wake.json", "settleRuns": 2},
    # Claude runs a sleep timer in the background (`sleep 30 && echo checked`) and the turn ends
    # while it runs: the provider thread lists it as awaited work, as a monitor.
    {"name": "claude sleep timer", "instance": "claudeAgent", "model": "claude-opus-5-5",
     "scenario": "claude_sleep_timer.json"},
    # A Monitor event wakes Claude with a bare turn while its monitor runs: the continuation run
    # shows the monitor reporting new output.
    {"name": "claude monitor wake", "instance": "claudeAgent", "model": "claude-opus-5-5",
     "scenario": "claude_monitor_wake.json", "settleRuns": 2},
    # A message steers the running turn (Codex `turn/steer`), which then answers it, and Stop
    # interrupts it.
    # A message steers the running Claude turn: it goes to the CLI the turn runs (priority
    # "next"), pending until Claude echoes its uuid, and the turn goes on to complete.
    {"name": "claude steer", "instance": "claudeAgent", "model": "claude-opus-5-5", "scenario": "claude_steer.json",
     "steer": {"text": "Also print the date", "ack": "Steered: printing the date too"}},
    # A steer Claude has not taken when the user stops the turn: it ends cancelled.
    {"name": "claude steer then stop", "instance": "claudeAgent", "model": "claude-opus-5-5",
     "scenario": "claude_steer_stop.json", "interrupt": "steer",
     "steer": {"text": "Also print the date", "ack": "<no answer: Claude never takes it>"}},
    {"name": "codex steer then stop", "instance": "codex", "model": "fixture", "scenario": "codex_steer.json",
     "steer": {"text": "Also print the date", "ack": "Steered: printing the date too"}, "interrupt": "steer"},
    # A restart of the running Codex turn (restart_active): Codex restarts a turn with new input
    # (supportsSteeringByInterruptRestart), so the turn is interrupted and the message runs in the
    # same run, as its next attempt.
    {"name": "codex restart running", "instance": "codex", "model": "fixture", "scenario": "codex_restart_running.json",
     "steer": {"text": "Also print the date", "ack": "Restarted: printing the date", "mode": "restart"}},
    # A seeded first message titles the thread with the text generation model (Codex), and a
    # regenerate request titles it again from the whole conversation.
    {"name": "codex title", "instance": "codex", "model": "fixture", "scenario": "codex_title.json",
     "dispatch": {"titleSeed": "Run echo hi and write notes.txt"}, "title": "regenerate", "titleAfterTurn": True},
    # Without Codex installed, the title falls back to Claude's text generation model.
    {"name": "claude title fallback", "instance": "claudeAgent", "model": "claude-opus-5-5",
     "scenario": "claude_title.json", "dispatch": {"titleSeed": "Run echo hi and write notes.txt"},
     "title": "initial", "titleAfterTurn": True},
    # Titles from another provider's text generation model, which the thread's turns never run on:
    # Pi over its RPC mode.
    {"name": "pi title", "instance": "codex", "model": "fixture", "scenario": "codex_turn.json",
     "dispatch": {"titleSeed": "Run echo hi and write notes.txt"}, "title": "regenerate", "titleAfterTurn": True,
     "textProvider": {"instance": "pi", "driver": "pi", "cli": "pi", "model": "openai/gpt-5.6",
                      # get_available_models is the status probe's too.
                      "launch": "--no-tools", "records": ["set_model", "set_thinking_level", "prompt",
                                                          "get_last_assistant_text"],
                      "spec": PI_TITLE_SPEC}},
    # OpenCode 1.x through the server T3 starts for it.
    {"name": "opencode title", "instance": "codex", "model": "fixture", "scenario": "codex_turn.json",
     "dispatch": {"titleSeed": "Run echo hi and write notes.txt"}, "title": "regenerate", "titleAfterTurn": True,
     "textProvider": {"instance": "opencode", "driver": "opencode", "cli": "opencode", "opencode": True,
                      "model": "anthropic/claude-opus-5-5", "options": [{"id": "variant", "value": "high"}],
                      "launch": "serve", "spec": OPENCODE_TITLE_SPEC}},
    # OpenCode 2 through the server T3 starts for it: a session, its event stream, a refused tool.
    {"name": "opencode2 title", "instance": "codex", "model": "fixture", "scenario": "codex_turn.json",
     "dispatch": {"titleSeed": "Run echo hi and write notes.txt"}, "title": "regenerate", "titleAfterTurn": True,
     "textProvider": {"instance": "opencode", "driver": "opencode", "cli": "opencode", "opencode": True,
                      "model": "anthropic/claude-opus-5-5", "options": [{"id": "variant", "value": "high"}],
                      "launch": "serve", "spec": OPENCODE2_TITLE_SPEC}},
    # Antigravity's agy CLI over ACP.
    {"name": "antigravity title", "instance": "codex", "model": "fixture", "scenario": "codex_turn.json",
     "dispatch": {"titleSeed": "Run echo hi and write notes.txt"}, "title": "regenerate", "titleAfterTurn": True,
     "textProvider": {"instance": "antigravity", "driver": "antigravity", "cli": "agy", "model": "antigravity-default",
                      "launch": "acp", "spec": AGY_TITLE_SPEC,
                      "records": ["initialize", "authenticate", "session/new", "session/set_mode", "session/set_model",
                                  "session/set_config_option", "session/prompt", "session/cancel"]}},
    {"name": "antigravity title refused for a broken runtime", "instance": "codex", "model": "fixture",
     "scenario": "codex_turn.json", "dispatch": {"titleSeed": "Run echo hi and write notes.txt"},
     "title": "regenerate", "titleAfterTurn": True,
     "textProvider": {"instance": "antigravity", "driver": "antigravity", "cli": "agy", "model": "antigravity-default",
                      "launch": "acp", "spec": AGY_BROKEN_TITLE_SPEC,
                      "records": ["initialize", "authenticate", "session/new", "session/set_mode", "session/set_model",
                                  "session/set_config_option", "session/prompt", "session/cancel"]}},
    # A title the provider cannot generate leaves the seed, and a regenerate reports why.
    {"name": "codex title failed", "instance": "codex", "model": "fixture", "scenario": "codex_turn.json",
     "dispatch": {"titleSeed": "Run echo hi and write notes.txt"}, "title": "regenerate"},
    {"name": "claude crash", "instance": "claudeAgent", "model": "claude-opus-5-5", "scenario": "claude_crash.json"},
    {"name": "claude missing", "instance": "claudeAgent", "model": "claude-opus-5-5", "scenario": None},
    # Installed where the user's login shell, not the server's own PATH, finds it.
    {"name": "claude in the login shell PATH", "instance": "claudeAgent", "model": "claude-opus-5-5",
     "scenario": "claude_turn.json", "install": "login-shell", "status": True},
    {"name": "codex in the login shell PATH", "instance": "codex", "model": "fixture", "scenario": "codex_turn.json",
     "install": "login-shell"},
    {"name": "claude missing from the login shell", "instance": "claudeAgent", "model": "claude-opus-5-5",
     "scenario": None, "install": "login-shell", "status": True},
    {"name": "claude interrupt", "instance": "claudeAgent", "model": "claude-opus-5-5",
     "scenario": "claude_interrupt.json", "interrupt": "command"},
    # A thread change sent over the WebSocket while the turn runs: what each server does to the
    # turn and its provider session (detach, interrupt, or refuse the change).
    {"name": "codex archive mid-turn", "instance": "codex", "model": "fixture",
     "scenario": "codex_interrupt.json", "change": {"type": "thread.archive"}, "changeAfter": "quiet"},
    {"name": "codex model change mid-turn", "instance": "codex", "model": "fixture",
     "scenario": "codex_interrupt.json", "change": {"type": "thread.model-selection.set",
                                                    "modelSelection": {"instanceId": "codex", "model": "other"}}, "changeAfter": "quiet"},
    {"name": "codex provider change mid-turn", "instance": "codex", "model": "fixture",
     "scenario": "codex_interrupt.json", "change": {"type": "thread.model-selection.set",
                                                    "modelSelection": {"instanceId": "claudeAgent",
                                                                       "model": "claude-opus-5-5"}}, "changeAfter": "quiet"},
    {"name": "codex settle mid-turn", "instance": "codex", "model": "fixture",
     "scenario": "codex_interrupt.json", "change": {"type": "thread.settle"}, "changeAfter": "quiet"},
    {"name": "codex runtime mode change mid-turn", "instance": "codex", "model": "fixture",
     "scenario": "codex_interrupt.json", "change": {"type": "thread.runtime-mode.set",
                                                    "runtimeMode": "approval-required"}, "changeAfter": "quiet"},
    {"name": "claude archive mid-turn", "instance": "claudeAgent", "model": "claude-opus-5-5",
     "scenario": "claude_interrupt.json", "change": {"type": "thread.archive"}, "changeAfter": "quiet"},
    {"name": "claude model change mid-turn", "instance": "claudeAgent", "model": "claude-opus-5-5",
     "scenario": "claude_interrupt.json", "change": {"type": "thread.model-selection.set",
                                                     "modelSelection": {"instanceId": "claudeAgent",
                                                                        "model": "claude-sonnet-5-5"}}, "changeAfter": "quiet"},
    {"name": "claude runtime mode change mid-turn", "instance": "claudeAgent", "model": "claude-opus-5-5",
     "scenario": "claude_interrupt.json", "change": {"type": "thread.runtime-mode.set",
                                                     "runtimeMode": "approval-required"}, "changeAfter": "quiet"},
    # Plan mode: Claude proposes its plan with ExitPlanMode, which T3 denies ("The client captured
    # your proposed plan"), showing the plan as a proposed_plan item, as the reference does.
    {"name": "claude plan mode", "instance": "claudeAgent", "model": "claude-opus-5-5",
     "scenario": "claude_plan.json", "interactionMode": "plan"},
    {"name": "claude approval", "instance": "claudeAgent", "model": "claude-opus-5-5",
     "scenario": "claude_approval.json", "respond": {"decision": "accept"}},
    {"name": "claude approval declined", "instance": "claudeAgent", "model": "claude-opus-5-5",
     "scenario": "claude_approval.json", "respond": {"decision": "decline"}},
    {"name": "claude approval interrupted", "instance": "claudeAgent", "model": "claude-opus-5-5",
     "scenario": "claude_approval_interrupt.json", "interrupt": "request"},
    {"name": "claude question", "instance": "claudeAgent", "model": "claude-opus-5-5",
     "scenario": "claude_question.json", "respond": {"answers": {"Which color?": "Blue"}}},
    {"name": "claude approval-required", "instance": "claudeAgent", "model": "claude-opus-5-5",
     "scenario": "claude_approval.json", "runtimeMode": "approval-required", "respond": {"decision": "acceptForSession"}},
    {"name": "claude auto-accept-edits", "instance": "claudeAgent", "model": "claude-opus-5-5",
     "scenario": "claude_approval.json", "runtimeMode": "auto-accept-edits", "respond": {"decision": "cancel"}},
    # Server restarts: the reference's ProviderRuntimeRecoveryService and restart continuation.
    {"name": "claude restart mid-turn", "instance": "claudeAgent", "model": "claude-opus-5-5",
     "scenario": "claude_restart.json", "restart": {"after": "running", "transcript": "conversation"}},
    {"name": "claude restart idle", "instance": "claudeAgent", "model": "claude-opus-5-5",
     "scenario": "claude_restart_idle.json", "restart": {"after": "settled"}},
    {"name": "claude restart continuation off", "instance": "claudeAgent", "model": "claude-opus-5-5",
     "scenario": "claude_restart.json",
     "restart": {"after": "running", "settings": {"continueThreadsAfterServerUpdate": False}}},
    {"name": "claude restart instance disabled", "instance": "claudeAgent", "model": "claude-opus-5-5",
     "scenario": "claude_restart.json", "restart": {"after": "running", "transcript": "conversation", "settings": {
         "providerInstances": {"claudeAgent": {"driver": "claudeAgent", "enabled": False}}}}},
    {"name": "claude restart cli missing", "instance": "claudeAgent", "model": "claude-opus-5-5",
     "scenario": "claude_restart.json", "restart": {"after": "running", "transcript": "conversation", "removeCli": True}},
    # The restarted server resumes the idle thread's session for a follow-up, and Claude Code no
    # longer has it: the reference starts a fresh session.
    {"name": "claude restart resume missing", "instance": "claudeAgent", "model": "claude-opus-5-5",
     "scenario": "claude_restart_resume_missing.json", "restart": {"after": "settled", "transcript": "conversation",
                                                                     "followUp": "Now append a line"}},
    # Sent again, the message goes to a fresh session with the thread's history: Claude Code
    # said it no longer has the old one.
    {"name": "claude restart resume missing retried", "instance": "claudeAgent", "model": "claude-opus-5-5",
     "scenario": "claude_restart_resume_missing.json", "restart": {"after": "settled", "transcript": "conversation",
                                                                     "followUp": ["Now append a line", "Now append a line again"]}},
    # Codex no longer has the thread the restarted server resumes for a follow-up: a fresh thread
    # takes the thread's history as native items (thread/inject_items), then the follow-up.
    {"name": "codex restart resume missing", "instance": "codex", "model": "fixture",
     "scenario": "codex_restart_resume_missing.json",
     "restart": {"after": "settled", "followUp": "Now append a line"}},
    # The thread's saved session holds no conversation: the reference recovers its context in a
    # fresh session, with a summary of the thread (full_thread_summary).
    {"name": "claude restart transcript missing", "instance": "claudeAgent", "model": "claude-opus-5-5",
     "scenario": "claude_restart_resume_missing.json",
     "restart": {"after": "settled", "followUp": "Now append a line"}, "comparePrompt": True},
    {"name": "claude restart transcript empty", "instance": "claudeAgent", "model": "claude-opus-5-5",
     "scenario": "claude_restart_resume_missing.json", "restart": {"after": "settled", "transcript": "empty",
                                                                     "followUp": "Now append a line"}},
    # A continuation that fails to start (no CLI) is tried again a minute later.
    {"name": "claude restart cli restored", "instance": "claudeAgent", "model": "claude-opus-5-5",
     "scenario": "claude_restart.json", "restart": {"after": "running", "transcript": "conversation", "removeCli": True, "restoreCli": True}},
    # What a client watching the thread sees when the server stops mid-turn.
    {"name": "claude restart live", "instance": "claudeAgent", "model": "claude-opus-5-5",
     "scenario": "claude_restart.json", "restart": {"after": "running", "transcript": "conversation", "live": True}},
    {"name": "codex restart live", "instance": "codex", "model": "fixture",
     "scenario": "codex_restart.json", "restart": {"after": "running", "live": True}},
    {"name": "codex restart mid-turn", "instance": "codex", "model": "fixture",
     "scenario": "codex_restart.json", "restart": {"after": "running"}},
    # Every app-server answers initialize late, so the restarted server's status probe starts
    # while the continuation's session is still initializing: the session's
    # initialize (with the MCP app extension and turn/diff/updated opt-out) and theirs (without)
    # interleave in the log, and `cli launch` must still tell them apart.
    {"name": "codex restart probe overlap", "instance": "codex", "model": "fixture",
     # Recovery can be recorded between cancelling the old run and starting its
     # continuation. Observe both terminal runs before inspecting the launch log.
     "scenario": "codex_restart_slow_initialize.json", "restart": {"after": "running"}, "settleRuns": 2},
    {"name": "codex restart idle", "instance": "codex", "model": "fixture",
     "scenario": "codex_restart_idle.json", "restart": {"after": "settled"}},
    # A run whose provider never took its prompt is sent again: a user's message waits in the
    # queue, held; an agent's is sent again.
    {"name": "codex restart unaccepted", "instance": "codex", "model": "fixture",
     "scenario": "codex_restart_unaccepted.json", "restart": {"after": "started"}},
    # The reference takes a client's message as a user's, wherever it came from.
    {"name": "codex restart unaccepted mcp", "instance": "codex", "model": "fixture",
     "scenario": "codex_restart_unaccepted.json", "restart": {"after": "started"},
     "dispatch": {"createdBy": "agent", "creationSource": "mcp"}},
    # Nobody reviews a scheduled prompt, so the reference sends it again instead of holding it,
    # unless continuation is off.
    {"name": "codex restart unaccepted scheduled", "instance": "codex", "model": "fixture",
     "scenario": "codex_restart_unaccepted.json", "restart": {"after": "started"},
     "dispatch": {"scheduledTaskId": "scheduled-task:fixture"}},
    {"name": "codex restart unaccepted scheduled continuation off", "instance": "codex",
     "model": "fixture", "scenario": "codex_restart_unaccepted.json",
     "restart": {"after": "started", "settings": {"continueThreadsAfterServerUpdate": False}},
     "dispatch": {"scheduledTaskId": "scheduled-task:fixture"}},
    # A command still running after its turn completed is background work the restart cuts off.
    # Queued messages wait, held, behind a cut-off turn or one put back in the queue.
    {"name": "codex restart queued", "instance": "codex", "model": "fixture",
     "scenario": "codex_restart.json", "restart": {"after": "running", "queue": ["and then this"]}},
    {"name": "codex restart unaccepted queued", "instance": "codex", "model": "fixture",
     "scenario": "codex_restart_unaccepted.json",
     "restart": {"after": "started", "queue": ["and then this"]}},
    {"name": "codex restart background", "instance": "codex", "model": "fixture",
     "scenario": "codex_restart_background.json", "restart": {"after": "settled"}},
    {"name": "codex restart continuation off", "instance": "codex", "model": "fixture",
     "scenario": "codex_restart.json",
     "restart": {"after": "running", "settings": {"continueThreadsAfterServerUpdate": False}}},
]
# The fake CLIs: version probes answer as a supported release would, and protocol sessions replay
# the scenario. Anything else exits quietly.
FAKE_CODEX = """#!/bin/sh
case "$1 $2" in
  "--version "*) echo "codex-cli 0.170.0"; exit 0;;
  "app-server --help") echo "Usage: codex app-server"; exit 0;;
  "app-server "*) exec python3 "$FAKE_PROVIDER_CLI" "$@";;
  "exec "*) exec python3 "$FAKE_PROVIDER_CLI" "$@";;
esac
case "$*" in
  *"mcp list --json") exec python3 "$FAKE_PROVIDER_CLI" "$@";;
esac
exit 0
"""
FAKE_CLAUDE = """#!/bin/sh
case "$*" in
  --version*) echo "2.1.200 (Claude Code)"; exit 0;;
  "-p "*) exec python3 "$FAKE_PROVIDER_CLI" "$@";;
  *--output-format*stream-json*) exec python3 "$FAKE_PROVIDER_CLI" "$@";;
esac
exit 0
"""
# The fake Grok: a turn's ACP session (`agent --always-approve stdio` and the other runtime modes'
# launches) replays the scenario; the status checks (version, models, skills, the plain
# `agent stdio` probe) answer from GROK_STATUS_SPEC.
FAKE_GROK = """#!/bin/sh
case "$*" in
  "agent --always-approve stdio"|"--permission-mode auto agent stdio"|"--permission-mode default agent stdio")
    exec python3 "$FAKE_PROVIDER_CLI" "$@";;
esac
FAKE_PROVIDER_LOG="$FAKE_PROVIDER_LOG.text" exec python3 "$FAKE_STATUS_CLI" "$FAKE_GROK_STATUS" "$@"
"""
GROK_STATUS_SPEC = {"commands": [command for command in GROK_TITLE_SPEC["commands"]
                                 if command.get("prefix") != ["--permission-mode", "default", "agent", "stdio"]]}
# Each driver's CLI on PATH, by the thread's provider instance.
# The fake Pi: a turn's RPC session (`--mode rpc` without `--no-session`) replays the scenario; the
# status checks (version, the `--no-session` probes) answer from PI_STATUS_SPEC.
FAKE_PI = """#!/bin/sh
case "$*" in
  *--no-session*|--version*) ;;
  "--mode rpc"*) exec python3 "$FAKE_PROVIDER_CLI" "$@";;
esac
FAKE_PROVIDER_LOG="$FAKE_PROVIDER_LOG.text" exec python3 "$FAKE_STATUS_CLI" "$FAKE_PI_STATUS" "$@"
"""
PI_STATUS_SPEC = {"commands": [command for command in PI_TITLE_SPEC["commands"]
                               if command.get("prefix") == ["--mode", "rpc"] or command.get("args") == ["--version"]]}
# The fake OpenCode: `opencode --version` and `opencode serve` answer from the scenario's
# fake_opencode.py spec, for the status checks and the turn's server alike.
FAKE_OPENCODE = """#!/bin/sh
exec python3 "$(dirname "$FAKE_PROVIDER_CLI")/fake_opencode.py" "$FAKE_PROVIDER_SCENARIO" "$@"
"""
# A local ACP Registry agent: the executable its instance names (`commandPath`), which plays the
# scenario whatever its arguments.
FAKE_ACP_AGENT = """#!/bin/sh
exec python3 "$FAKE_PROVIDER_CLI" "$@"
"""
# The fake agy: a turn's runtime (`agy acp ...`) replays the scenario; its other commands
# (`--version`) answer from AGY_STATUS_SPEC.
FAKE_AGY = """#!/bin/sh
case "$1" in
  acp) exec python3 "$FAKE_PROVIDER_CLI" "$@";;
esac
FAKE_PROVIDER_LOG="$FAKE_PROVIDER_LOG.text" exec python3 "$FAKE_STATUS_CLI" "$FAKE_AGY_STATUS" "$@"
"""
AGY_STATUS_SPEC = {"commands": [command for command in AGY_TITLE_SPEC["commands"] if command.get("args") == ["--version"]]}
# The fake Kiro: a turn's runtime (`kiro-cli acp ...` with the thread in its environment) replays
# the scenario; the status check (its version, account, models, and the agent probe that runs the
# same `acp` command line without a thread) answers from KIRO_STATUS_SPEC, signed in with
# `auto` as Kiro's default model (as provider_status_parity.py has it).
FAKE_KIRO = """#!/bin/sh
if [ "$1" = acp ] && [ -n "$T3CODE_THREAD_ID" ]; then
  exec python3 "$FAKE_PROVIDER_CLI" "$@"
fi
FAKE_PROVIDER_LOG="$FAKE_PROVIDER_LOG.text" exec python3 "$FAKE_STATUS_CLI" "$FAKE_KIRO_STATUS" "$@"
"""
KIRO_STATUS_SPEC = {"commands": [
    {"args": ["--version"], "stdout": "kiro-cli 2.32.0", "stderr": "", "exit": 0},
    {"args": ["whoami", "--format", "json"], "stdout": '{"accountType": "BuilderId", "email": "dev@example.com"}\nProfile: default',
     "stderr": "", "exit": 0},
    {"args": ["chat", "--list-models", "--format", "json"], "stdout": json.dumps({
        "models": [{"model_id": "auto", "model_name": "Auto"}, {"model_id": "claude-haiku-4.5", "model_name": "Haiku 4.5"},
                   {"model_id": "claude-opus-5.5", "model_name": "Opus 5.5"}], "default_model": "auto"}),
     "stderr": "", "exit": 0},
    {"prefix": ["acp"], "rpc": {
        "initialize": {"protocolVersion": 2, "agentCapabilities": {"loadSession": True}, "authMethods": []},
        "_kiro/config/template": {"configOptions": [{"id": "mode", "type": "select", "currentValue": "vibe", "options": [
            {"value": "vibe", "name": "Default"}, {"value": "spec", "name": "Spec"}, {"value": "plan", "name": "Plan"}]}]}}}]}
# The fake fx: `fx acp` is always a turn's runtime (the status check never opens a session), which
# replays the scenario; its other commands (the status check's, and the `fx status --json` a turn on
# Default runs in the thread's folder) answer from FX_STATUS_SPEC, as provider_status_parity.py has
# it: fx-large on the gateway is the default, and fx lists Full access.
FAKE_FX = """#!/bin/sh
if [ "$1" = acp ]; then
  exec python3 "$FAKE_PROVIDER_CLI" "$@"
fi
FAKE_PROVIDER_LOG="$FAKE_PROVIDER_LOG.text" exec python3 "$FAKE_STATUS_CLI" "$FAKE_FX_STATUS" "$@"
"""


def _fx_ok(args, stdout, backend=None):
    return {"args": args, "env": {"FX_PROVIDER": backend}, "stdout": stdout, "stderr": "", "exit": 0}


FX_STATUS_SPEC = {"commands": [
    {"args": ["--version"], "stdout": "fx 0.0.15", "stderr": "", "exit": 0},
    _fx_ok(["status", "--json"], json.dumps({"auth": "oauth", "model": "fx-large", "modes": [
        {"id": "auto"}, {"id": "ask"}, {"id": "full-access"}]})),
    _fx_ok(["status", "--json"], '{"auth": "oauth"}', "gateway"),
    _fx_ok(["models", "--json"], json.dumps({"ids": ["fx-large", "fx-small"]}), "gateway"),
    _fx_ok(["status", "--json"], '{"auth": "chatgpt"}', "codex"),
    _fx_ok(["models", "--json"], json.dumps({"ids": ["gpt-6.1-sol", "gpt-6-astra"]}), "codex"),
    _fx_ok(["status", "--json"], '{"auth": "missing"}', "grok")]}
# The fake Muse: a turn's host runs `muse serve --trust-workspace [...]`, which replays the scenario
# (the reference gives Muse no T3CODE_THREAD_ID, so its argv tells them apart); the status check's
# version and read-only `serve --disable-shell ...` answer from MUSE_STATUS_SPEC: two models, the
# first the default.
FAKE_MUSE = """#!/bin/sh
case "$*" in
  "serve --trust-workspace"*) exec python3 "$FAKE_PROVIDER_CLI" "$@";;
esac
FAKE_PROVIDER_LOG="$FAKE_PROVIDER_LOG.text" exec python3 "$FAKE_STATUS_CLI" "$FAKE_MUSE_STATUS" "$@"
"""
MUSE_STATUS_SPEC = {"commands": [
    {"args": ["--version"], "stdout": "muse 1.4.3-R5018.1", "stderr": "", "exit": 0},
    {"prefix": ["serve", "--disable-shell"], "rpc": {
        "initialize": {"schema": {"version": 1, "fingerprint": "sha256:fixture"}, "grantedCapabilities": []},
        "model/list": {"providerId": "meta", "models": [
            {"modelId": "muse-spark-1.3-contributor", "displayLabel": "Muse Spark", "providerId": "meta",
             "isDefault": True, "variants": ["low", "medium", "high", "xhigh", "max"], "defaultReasoningEffort": "high"},
            {"modelId": "muse-spark-pro", "displayLabel": "Muse Spark Pro", "providerId": "meta", "isDefault": False,
             "variants": ["medium", "high", "max"], "defaultReasoningEffort": "medium"}]}}}]}
TURN_CLIS = {"codex": "codex", "claudeAgent": "claude", "grok": "grok", "pi": "pi", "acp-local": "fixture-acp",
             "opencode": "opencode",
             "antigravity": "agy",
             "kiro": "kiro-cli",
             "fx": "fx",
             "muse": "muse",
             # Installed in the server's home (`registryAgent`), not on PATH.
             "acp-registry": "registry-agent"}
# The ACP Registry agent a `registryAgent` scenario's servers find in their cached index, already
# downloaded into `<home>/tools` (its archive's HTTPS URL is refused), so a turn reuses it.
REGISTRY_TARGET = {("Linux", "x86_64"): "linux-x86_64", ("Linux", "aarch64"): "linux-aarch64"}.get(
    (platform.system(), platform.machine()))
REGISTRY_AGENT = {"id": "fixture-agent", "name": "Fixture Agent", "version": "1.0.0",
                  "description": "A downloaded fixture agent", "distribution": {"binary": {REGISTRY_TARGET: {
                      "archive": "https://example.invalid/fixture-agent.tar.gz", "cmd": "./run",
                      "args": ["--acp", "--registry"], "env": {"FIXTURE_AGENT_MODE": "registry"}}}}}


def seed_registry_agent(home):
    """The cached registry index and the agent's downloaded command (the fake CLI) in `home`."""
    cache = home / "caches" / "acp-registry"
    cache.mkdir(parents=True, exist_ok=True)
    (cache / "registry.json").write_text(json.dumps({"version": "1.0.0", "agents": [REGISTRY_AGENT]}))
    run = home / "tools" / "fixture-agent" / "1.0.0" / REGISTRY_TARGET / "run"
    run.parent.mkdir(parents=True, exist_ok=True)
    run.write_text('#!/bin/sh\nexec python3 "$FAKE_PROVIDER_CLI" "$@"\n')
    run.chmod(0o755)
THREAD = "thread:client-thread"
REMOTES = {
    "project:bitbucket": ("Bitbucket checkout", "git@ssh.bitbucket.org:example-org/example-repo.git"),
    "project:github": ("GitHub checkout", "https://github.com/Example-Org/Example.Repo.git"),
}
GENERATED = re.compile(r"^(\d{4}-\d\d-\d\dT[\d:.]+Z|[0-9a-f]{40}|[0-9a-f-]{36}|.*:[0-9a-f-]{36}.*)$")


# Set in main: the Git configuration both servers and the seeded checkouts use.
GIT_ISOLATION = {}
# Set in main: the hosts both servers ask instead of real ones (a loopback Bitbucket API).
HOST_FAKES = {}


def fake_bitbucket():
    """A loopback Bitbucket API that answers every request as Bitbucket answers an anonymous
    `/user`: HTTP 401. Neither server is given a Bitbucket credential, so both list a Bitbucket
    project as unauthenticated without leaving the machine."""
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

    class Unauthorized(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_GET(self):
            body = encode({"type": "error", "error": {"message": "Unauthorized"}})
            self.send_response(401)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        do_POST = do_PUT = do_DELETE = do_GET

    server = ThreadingHTTPServer(("127.0.0.1", 0), Unauthorized)
    server.daemon_threads = True
    threading.Thread(target=server.serve_forever, daemon=True).start()
    url = f"http://127.0.0.1:{server.server_port}/2.0"
    assert url.startswith("http://127.0.0.1:")
    return url


def git(*args, cwd=None):
    # parity-env: git, not a T3 server
    subprocess.run(["git", *args], cwd=cwd, check=True, capture_output=True, env={**os.environ, **GIT_ISOLATION})


def make_checkout(path, remote):
    git("init", "-qb", "main", str(path))
    git("-C", str(path), "remote", "add", "origin", remote)
    (path / "README.md").write_text("fixture\n")
    git("-C", str(path), "add", "README.md")
    git("-C", str(path), "-c", "user.email=test@example.test", "-c", "user.name=Parity", "commit", "-qm", "Fixture")


def seed(url, cookie, root):
    headers = {"Cookie": cookie, "Content-Type": "application/json"}
    for project_id, (title, remote) in REMOTES.items():
        checkout = root / project_id.split(":")[1]
        make_checkout(checkout, remote)
        status, _, body = http(url, "POST", "/api/projects/mutate", encode({
            "type": "project.create", "commandId": f"create-{project_id}", "projectId": project_id,
            "title": title, "workspaceRoot": str(checkout)}), headers)
        if status != 200:
            raise RuntimeError(f"project.create failed on {url}: HTTP {status} {body[:400]!r}")
    rpc(url, cookie, "orchestration.dispatchCommand", {
        "type": "thread.create", "commandId": "seed-thread", "threadId": THREAD, "projectId": "project:bitbucket",
        "title": "Thread", "modelSelection": {"instanceId": "codex", "model": "fixture"},
        "runtimeMode": "full-access", "interactionMode": "default", "branch": None, "worktreePath": None,
        "createdBy": "user", "creationSource": "web"})
    # No provider is installed in the sandbox, so the turn ends as soon as it starts.
    rpc(url, cookie, "orchestration.dispatchCommand", {
        "type": "message.dispatch", "commandId": "seed-message", "threadId": THREAD,
        "messageId": "message:seed", "text": "Hello from the parity fixture", "attachments": [],
        "createdBy": "user", "creationSource": "web", "dispatchMode": {"type": "start_immediately"}})
    return {"threadId": THREAD, "projectIds": list(REMOTES), "hosts": ["ssh.bitbucket.org", "github.com"]}


def run_client(args, url, cookie, seeded):
    env = {**os.environ, "T3_CLIENT_SYNC_COOKIE": cookie, "T3_CLIENT_THREAD_SEED": json.dumps(seeded),
           "T3_CLIENT_THREAD_WAIT_MS": str(args.reply_ms)}
    # parity-env: the Node client driver, not a T3 server
    result = subprocess.run([args.node, str(ROOT / "scripts/client_thread.mjs"), args.reference_root, url],
                            capture_output=True, text=True, env=env, timeout=args.reply_ms / 1000 + 120)
    lines = [line for line in result.stdout.splitlines() if line.startswith("{")]
    if not lines:
        raise RuntimeError(f"client driver produced no result (exit {result.returncode}):\n{result.stderr[-4000:]}")
    return json.loads(lines[-1])


def shape(value, path="$", out=None):
    """Every key path with its value type; array elements share one path."""
    out = {} if out is None else out
    if isinstance(value, dict):
        out.setdefault(path, set()).add("object")
        for key, item in value.items():
            shape(item, f"{path}.{key}", out)
    elif isinstance(value, list):
        out.setdefault(path, set()).add("array")
        for item in value:
            shape(item, f"{path}[]", out)
    else:
        out.setdefault(path, set()).add(type(value).__name__)
    return out


def stable(value, root):
    """The value with times, generated ids and the temporary home masked."""
    if isinstance(value, dict):
        return {key: stable(item, root) for key, item in value.items()}
    if isinstance(value, list):
        return [stable(item, root) for item in value]
    if isinstance(value, str):
        value = value.replace(str(root), "<home>")
        return "<generated>" if GENERATED.match(value) else value
    return value


def variants(projection):
    """Each projection record by collection and, for turn items, by type."""
    out = {"thread": [projection.get("thread")]}
    for key, value in projection.items():
        if not isinstance(value, list):
            continue
        for record in value:
            if key == "turnItems":
                out.setdefault(f"turnItems:{record.get('type')}", []).append(record)
            elif key == "visibleTurnItems":
                item = record.get("item", {})
                row = {k: v for k, v in record.items() if k != "item"}
                out.setdefault(f"visibleTurnItems:{item.get('type')}", []).append(row)
                out.setdefault(f"visibleTurnItems.item:{item.get('type')}", []).append(item)
            else:
                out.setdefault(key, []).append(record)
    return out


def comparable_shape(records):
    """Key paths with value types, where a null matches any type."""
    merged = {}
    for record in records:
        for path, types in shape(record).items():
            merged.setdefault(path, set()).update(types)
    return merged


# Fields a client shows that do not depend on time, generated ids or how far the run got.
STABLE_FIELDS = {
    "messages": ["role", "text", "attachments", "streaming", "createdBy", "creationSource"],
    "turnItems:user_message": ["text", "textOmitted", "inputIntent", "attachments", "createdBy",
                               "creationSource", "status", "title"],
    "visibleTurnItems.item:command_execution": ["description"],
    "visibleTurnItems.item:file_change": ["operation"],
    "visibleTurnItems:user_message": ["position", "visibility"],
    "visibleTurnItems:error": ["position", "visibility"],
    "turnItems:error": ["status"],
    "runs": ["status", "ordinal", "queuePosition"],
    "thread": ["title", "projectId", "runtimeMode", "interactionMode", "modelSelection", "branch", "worktreePath"],
}
STABLE_FIELDS["visibleTurnItems.item:user_message"] = STABLE_FIELDS["turnItems:user_message"]


def compare_thread(original, rust):
    """Problems with Rust's thread stream as the reference client decodes it.

    The reference records its provider runtime's work in the projection (attempts, nodes,
    provider threads), which Rust does not model. Each kind of record both servers send must
    have the same fields and types; values are compared where they do not depend on timing.
    """
    problems = []
    kinds = [[item.get("kind") for item in side] for side in (original, rust)]
    if kinds[0] != kinds[1]:
        return [f"items {kinds[0]} != {kinds[1]}"]
    for left, right in zip(original, rust):
        if left.get("kind") != "snapshot":
            continue
        outer = [sorted(k for k in item if k != "projection") for item in (left, right)]
        if outer[0] != outer[1]:
            problems.append(f"snapshot fields {outer[0]} != {outer[1]}")
        for field in ("historyCursor", "hasMoreHistory", "turnItemsOmitLocalVisible", "idTable"):
            if left.get(field) != right.get(field):
                problems.append(f"snapshot {field}: original {left.get(field)!r} rust {right.get(field)!r}")
        projections = left["projection"], right["projection"]
        if sorted(projections[0]) != sorted(projections[1]):
            problems.append(f"projection fields {sorted(projections[0])} != {sorted(projections[1])}")
        ours, theirs = variants(projections[0]), variants(projections[1])
        for name in sorted(set(ours) & set(theirs)):
            a, b = comparable_shape(ours[name]), comparable_shape(theirs[name])
            for path in sorted(set(a) | set(b)):
                left_types, right_types = a.get(path, set()) - {"NoneType"}, b.get(path, set()) - {"NoneType"}
                if path not in a or path not in b or (left_types and right_types and left_types != right_types):
                    problems.append(f"{name} {path}: original {sorted(a.get(path, []))} rust {sorted(b.get(path, []))}")
            for field in STABLE_FIELDS.get(name, []):
                # An attachment's id holds a generated uuid.
                values = [[json.loads(UUID.sub("<uuid>", json.dumps(record.get(field))))
                           if field == "attachments" else record.get(field)
                           for record in side[name]] for side in (ours, theirs)]
                if values[0] != values[1]:
                    problems.append(f"{name}.{field}: original {values[0]!r} rust {values[1]!r}")
        for name in sorted(set(ours) - set(theirs)):
            if name.endswith(("user_message", "error")) or name in ("messages", "runs", "thread"):
                problems.append(f"rust sends no {name}")
    return problems


def write_fake_clis(directory, drivers):
    directory.mkdir(parents=True, exist_ok=True)
    for name, script in (("codex", FAKE_CODEX), ("claude", FAKE_CLAUDE), ("grok", FAKE_GROK),
                         ("fixture-acp", FAKE_ACP_AGENT), ("pi", FAKE_PI), ("opencode", FAKE_OPENCODE),
                         ("agy", FAKE_AGY), ("kiro-cli", FAKE_KIRO), ("fx", FAKE_FX),
                         ("muse", FAKE_MUSE)):
        if name in drivers:
            (directory / name).write_text(script)
            (directory / name).chmod(0o755)
    if "grok" in drivers:
        (directory / "grok.status.json").write_text(json.dumps(GROK_STATUS_SPEC))
    if "pi" in drivers:
        (directory / "pi.status.json").write_text(json.dumps(PI_STATUS_SPEC))
    if "agy" in drivers:
        (directory / "agy.status.json").write_text(json.dumps(AGY_STATUS_SPEC))
    if "kiro-cli" in drivers:
        (directory / "kiro-cli.status.json").write_text(json.dumps(KIRO_STATUS_SPEC))
    if "fx" in drivers:
        (directory / "fx.status.json").write_text(json.dumps(FX_STATUS_SPEC))
    if "muse" in drivers:
        (directory / "muse.status.json").write_text(json.dumps(MUSE_STATUS_SPEC))


def write_text_provider(directory, provider):
    """The fake CLI of a scenario's text generation provider (`textProvider`): `status_cli.py`
    (or `fake_opencode.py` with "opencode") answering from its spec, logging to the provider log's
    `.text` files."""
    directory.mkdir(parents=True, exist_ok=True)
    spec = directory / f"{provider['cli']}.spec.json"
    spec.write_text(json.dumps(provider["spec"]))
    fake = FIXTURES / ("fake_opencode.py" if provider.get("opencode") else "status_cli.py")
    target = directory / provider["cli"]
    target.write_text(f'#!/bin/sh\nFAKE_PROVIDER_LOG="$FAKE_PROVIDER_LOG.text" exec python3 '
                      f'{shlex.quote(str(fake))} {shlex.quote(str(spec))} "$@"\n')
    target.chmod(0o755)


def seed_turn(url, cookie, root, scenario, remote=None):
    """A project on a git checkout and a thread on the scenario's provider, with the message to send."""
    checkout = root / "checkout"
    make_checkout(checkout, remote or ("https://github.com/example/parity.git" if scenario["name"] == "codex thread tools" else REMOTES["project:github"][1]))
    status, _, body = http(url, "POST", "/api/projects/mutate", encode({
        "type": "project.create", "commandId": "create-project", "projectId": "project:github",
        "title": "Provider turn", "workspaceRoot": str(checkout)}),
        {"Cookie": cookie, "Content-Type": "application/json"})
    if status != 200:
        raise RuntimeError(f"project.create failed on {url}: HTTP {status} {body[:400]!r}")
    if scenario.get("enable"):
        # A provider instance that is off by default, turned on for the thread's turns.
        # A driver name, or the instance's settings (an ACP Registry agent's `config`).
        enable = scenario["enable"]
        instance = {"driver": enable, "enabled": True} if isinstance(enable, str) else {"enabled": True, **enable}
        rpc(url, cookie, "server.updateSettings", {"patch": {"providerInstances": {scenario["instance"]: instance}}})
    if scenario.get("textProvider"):
        # Titles come from another provider's instance, which the turn's provider never runs.
        provider = scenario["textProvider"]
        rpc(url, cookie, "server.updateSettings", {"patch": {
            "providerInstances": {provider["instance"]: {"driver": provider["driver"], "enabled": True,
                                                         **({"config": provider["config"]} if provider.get("config") else {})}},
            "textGenerationModelSelection": {"instanceId": provider["instance"], "model": provider["model"],
                                             **({"options": provider["options"]} if provider.get("options") else {})}}})
    rpc(url, cookie, "orchestration.dispatchCommand", {
        "type": "thread.create", "commandId": "seed-thread", "threadId": THREAD, "projectId": "project:github",
        "title": "New thread" if scenario.get("title") else "Thread",
        "modelSelection": {"instanceId": scenario["instance"], "model": scenario["model"],
                           **({"options": scenario["modelOptions"]} if scenario.get("modelOptions") else {})},
        "runtimeMode": scenario.get("runtimeMode", "full-access"),
        "interactionMode": scenario.get("interactionMode", "default"), "branch": None,
        "worktreePath": None, "createdBy": "user", "creationSource": "web"})
    if scenario["name"] == "codex thread tools":
        from linear_provider_parity import TOKEN
        linear = root / "linear"
        linear.mkdir()
        rpc(url, cookie, "projects.mutate", {"type":"project.create", "commandId":"add-linear",
            "projectId":"project:linear", "title":"Linear", "workspaceRoot":str(linear)})
        rpc(url, cookie, "issueTrackers.connect", {"tracker":"linear", "token":TOKEN})
        rpc(url, cookie, "issueTrackers.bindProject", {"projectId":"project:linear", "binding":{"tracker":"linear","scope":"ENG"}})
        for project, trigger in [("project:github", {"type": "interval", "everyMs": 60000}),
                                 ("project:other", {"type": "webhook"})]:
            rpc(url, cookie, "scheduledTasks.upsert", {
                "id": "task:" + project, "projectId": project, "title": "Read report", "prompt": "Read report",
                "enabled": False, "schedule": trigger, "threadMode": "fresh_session",
                "workspaceStrategy": {"type": "root"}, "modelSelection": {"instanceId": "codex", "model": "fixture"},
                "runtimeMode": "approval-required", "interactionMode": "default"})
    return {"threadId": THREAD, "turnMs": 60000 if scenario.get("change") or scenario.get("steer") else 30000,
            "interrupt": scenario.get("interrupt", False), "settleRuns": scenario.get("settleRuns", 1),
            "awaitCheckpoint": scenario.get("awaitCheckpoint", False),
            "respond": scenario.get("respond"), "change": scenario.get("change"),
            "steer": scenario.get("steer"), "changeAfter": scenario.get("changeAfter"), "dispatch": {
        "type": "message.dispatch", "commandId": "turn-message", "threadId": THREAD,
        "messageId": "message:turn", "text": "Run echo hi and write notes.txt",
        "attachments": upload_attachments(url, cookie, scenario.get("uploads", [])),
        "createdBy": "user", "creationSource": "web", "dispatchMode": {"type": "start_immediately"},
        **scenario.get("dispatch", {})}}


def peer_calls(peer, url):
    """What a server asked its linked environment (sorted: calls made at once arrive in either order),
    with its own environment id and the
    retry keys it scoped to its caller (`fwd:<digest>`) masked."""
    status, _, body = http(url, "GET", "/.well-known/t3/environment")
    here = json.loads(body)["environmentId"] if status == 200 else None

    def mask(value):
        if isinstance(value, str):
            if here:
                value = value.replace(here, "<here>")
            return re.sub(r"fwd:[0-9a-f]{64}", "fwd:<key>", value)
        if isinstance(value, list):
            return [mask(item) for item in value]
        if isinstance(value, dict):
            return {key: mask(item) for key, item in value.items()}
        return value
    # A task's follower and a tool reading its status call at once, in either order on either server.
    return sorted((mask(call) for call in peer.calls()), key=lambda call: json.dumps(call, sort_keys=True))


def upload_attachments(url, cookie, uploads):
    """Each upload as a client sends it: an upload URL for its name, type and size, its exact bytes
    posted there, then the pending attachment the message names."""
    attachments = []
    for upload in uploads:
        content = upload["content"].encode() if isinstance(upload["content"], str) else upload["content"]
        meta = {"type": upload["type"], "name": upload["name"], "mimeType": upload["mimeType"],
                "sizeBytes": len(content)}
        issued = rpc(url, cookie, "attachments.createUploadUrl", meta)
        status, _, body = http(url, "POST", issued["relativeUrl"], content,
                               {"Cookie": cookie, "Content-Type": "application/octet-stream"})
        if status >= 300:
            raise RuntimeError(f"upload of {upload['name']} failed on {url}: HTTP {status} {body[:200]!r}")
        attachments.append({**meta, "id": issued["attachmentId"]})
    return attachments


def without_home(value, extra, paths):
    """`value` with each Claude attachment budget less `extra` bytes for each of `paths` attachment
    paths in the prompt, so a longer home path counts as a shorter one would."""
    if isinstance(value, dict):
        budget = value.get("claudeAttachmentBudget")
        if isinstance(budget, dict) and isinstance(budget.get("bytesUsed"), int):
            budget["bytesUsed"] -= extra * paths
        for item in value.values():
            without_home(item, extra, paths)
    elif isinstance(value, list):
        for item in value:
            without_home(item, extra, paths)


def turn_inputs(log, root, steers=False):
    """What the provider CLI was asked: each Codex turn/start input and each Claude user message,
    with homes and ids masked and image data by its hash. With `steers`, only the Claude user
    messages sent with a priority (steers), with that priority."""
    def mask(value):
        if isinstance(value, str):
            value = re.sub(r"data:([^;]+);base64,([A-Za-z0-9+/=]+)",
                           lambda m: f"data:{m[1]};sha256={hashlib.sha256(m[2].encode()).hexdigest()}", value)
            for server in ("original", "rust"):
                value = value.replace(f"{root}/{server}", "<home>/<server>")
            return UUID.sub("<uuid>", value.replace(str(root), "<home>"))
        if isinstance(value, list):
            return [mask(item) for item in value]
        if isinstance(value, dict):
            if value.get("type") == "base64" and isinstance(value.get("data"), str):
                value = {**value, "data": "sha256=" + hashlib.sha256(value["data"].encode()).hexdigest()}
            return {key: mask(item) for key, item in value.items()}
        return value
    messages = Path(str(log) + ".messages")
    out = []
    for line in (messages.read_text().splitlines() if messages.exists() else []):
        with contextlib.suppress(ValueError):
            message = json.loads(json.loads(line)["line"])
            if steers:
                if message.get("type") == "user" and "priority" in message:
                    out.append(f"claude steer priority={message['priority']} "
                               f"{json.dumps(mask(message.get('message')), sort_keys=True)}")
            elif message.get("method") == "turn/start":
                out.append(f"turn/start input {json.dumps(mask(message['params'].get('input')), sort_keys=True)}")
            # A steer goes with a priority; the turn's own message without one.
            elif message.get("type") == "user" and "priority" not in message:
                out.append(f"claude user {json.dumps(mask(message.get('message')), sort_keys=True)}")
    return out


def rendered_turn(projection):
    """The turn as a client renders it, without times and generated ids."""
    items = sorted(projection.get("turnItems", []), key=lambda item: item.get("ordinal", 0))
    def item(record):
        row = [record.get("type"), record.get("status")]
        for field in ("text", "title", "command", "toolName"):
            if record.get(field) not in (None, ""):
                row.append(f"{field}={str(record[field])[:80]}")
        # A notification card says what it reports and how that ended.
        if record.get("type") == "notification":
            row.append(f"summary={str(record.get('summary'))[:80]} outcome={record.get('outcome')} "
                       f"source={(record.get('source') or {}).get('kind')}")
        if record.get("failure"):
            # A provider session's id ends in a UUID each server draws.
            row.append("failure=" + UUID.sub("<uuid>", str(record["failure"].get("message")))[:120])
        return " ".join(str(part) for part in row)
    return {
        "items": [item(record) for record in items],
        "messages": [f"{m.get('role')} {m.get('createdBy')}/{m.get('creationSource')}: {str(m.get('text'))[:80]}"
                     + "".join(f" +{a.get('type')} {a.get('name')} {a.get('mimeType')} {a.get('sizeBytes')} "
                               f"{UUID.sub('<uuid>', str(a.get('id')))}" for a in m.get("attachments") or [])
                     for m in projection.get("messages", [])],
        "item attachments": [UUID.sub("<uuid>", json.dumps(record.get("attachments"), sort_keys=True))
                             for record in items if record.get("attachments")],
        "runs": [run.get("status") for run in projection.get("runs", [])],
        # A stopped run owns the rollback point at its ordinal, even with other messages queued.
        "stopped checkpoints": [
            (run["ordinal"], cp.get("appRunOrdinal"), cp.get("status"), run.get("checkpointId") == cp["id"])
            for run in projection.get("runs", []) if run.get("status") in ("interrupted", "cancelled")
            for cp in projection.get("checkpoints", []) if cp.get("runId") == run["id"]
        ],
        "runtimeRequests": [f"{r.get('kind')} {r.get('status')} {r.get('decision')} {r.get('answers')}"
                            for r in projection.get("runtimeRequests", [])],
        "attempts": [attempt.get("status") for attempt in projection.get("attempts", [])],
        "providerTurns": [turn.get("status") for turn in projection.get("providerTurns", [])],
        "providerThreads": [thread.get("status") for thread in projection.get("providerThreads", [])],
        "providerSessions": [session.get("status") for session in projection.get("providerSessions", [])],
        "plans": [plan.get("kind") for plan in projection.get("plans", [])],
        # Token usage as the client's context meter and usage views read it, without times.
        "usage": [{"model": turn.get("model"), "turnTokenUsage": turn.get("turnTokenUsage"),
                   "tokenUsage": {k: v for k, v in (turn.get("tokenUsage") or {}).items()
                                  if k not in ("updatedAt", "promptCacheExpiresAt")} or None}
                  for turn in projection.get("providerTurns", [])],
        "nativeMetadata": [thread.get("nativeMetadata") for thread in projection.get("providerThreads", [])],
    }


def live_summary(live, *, startup=False):
    """What streamed in after the dispatch: item kinds and event types in order, repeats collapsed."""
    out = []
    for item in (live or {}).get("items", []):
        if not item.get("dispatched"):
            continue
        label = item["kind"] if item["kind"] != "event" else f"event {item['event'].get('type')}"
        if item["kind"] == "event" and item["event"].get("type") == "turn-item.updated":
            label += f" {item['event'].get('payload', {}).get('type')}"
        if startup and label == "event provider-session.updated":
            label += f" {item['event']['payload'].get('startupPhase')}"
        if not out or out[-1] != label:
            out.append(label)
    return out


def missing_claude_startup(live, reference):
    """Check the full startup trace before live_summary collapses adjacent updates.

    ClaudeAdapter restores launch in openQueryRuntime's finalizer. Its session write
    can reach subscribers just after the reference's failure batch, even though
    updatedAt precedes completedAt. Require that causal order and the exact batch.
    Ferrum publishes synchronously and must restore launch before the failure.
    """
    items = [item for item in live["items"] if item.get("dispatched")]
    events = [item.get("event", {}) for item in items]
    sessions = [i for i, event in enumerate(events) if event.get("type") == "provider-session.updated"]
    phases = [events[i]["payload"].get("startupPhase") for i in sessions]
    if phases != ["launch", "mcp", "launch"]:
        raise ValueError(f"unexpected startup phases {phases}")
    start = sessions[1] + 1
    restore = sessions[2]
    failure = start + 1 if restore == start else start
    batch = events[failure:failure + 5]
    if [event.get("type") for event in batch] != [
        "run-attempt.updated", "turn-item.updated", "run.updated", "node.updated", "provider-thread.updated"
    ] or batch[0]["payload"].get("status") != "failed":
        raise ValueError("expected the failed turn batch after MCP registration")
    updated = events[restore]["payload"].get("updatedAt")
    completed = batch[0]["payload"].get("completedAt")
    if not updated or not completed or updated > completed:
        raise ValueError("launch was not restored before the failure")
    if restore != start:
        if not reference or restore != failure + len(batch):
            raise ValueError("unexpected launch delivery order")
        items.insert(start, items.pop(restore))
    return live_summary({"items": items}, startup=True)


def steer_cancellation_race(reference, rust):
    """Only the adjacent swap observed after an interrupt on 60731df4."""
    prefix = ["event turn-item.updated run_interrupt_request", "event provider-turn.updated"]
    pair = ["event turn-item.updated user_message", "event provider-session.updated"]
    for i in range(2, len(reference) - 1):
        if reference[i - 2:i + 2] == prefix + pair:
            return rust == reference[:i] + pair[::-1] + reference[i + 2:]
    return False


def live_content(live):
    """What streamed in after the dispatch, record by record: a provider session's or thread's
    statuses in order, repeats collapsed, and the status any other record ends in. A record is named by its event type, its kind (a turn item's type) and the
    order it first streamed in among those, as the servers name some records differently (other
    checks compare ids). Unlike `live_summary`, it ignores how the updates of different records
    are interleaved (where a server's commit batches put them), but still sees a transition one
    server reports and the other does not."""
    out, names, counts = {}, {}, {}
    for item in (live or {}).get("items", []):
        if not item.get("dispatched") or item.get("kind") != "event":
            continue
        event = item["event"]
        payload = event.get("payload") or {}
        kind = f"{event.get('type')} {payload.get('type') or ''}".rstrip()
        record = (kind, str(payload.get("id")))
        if record not in names:
            counts[kind] = counts.get(kind, 0) + 1
            names[record] = f"{kind} #{counts[kind]}"
        statuses = out.setdefault(names[record], [])
        if not statuses or statuses[-1] != payload.get("status"):
            statuses.append(payload.get("status"))
    # A batch can combine a record's queued updates (a running item completed in the same batch
    # streams once, completed), so other records keep only the status they end in; a provider's
    # session and thread keep every transition.
    return {name: statuses if name.startswith(("provider-session", "provider-thread")) else statuses[-1:]
            for name, statuses in out.items()}


# Codex request params that carry the thread's runtime mode.
CODEX_POLICY_KEYS = ("approvalPolicy", "approvalsReviewer", "sandbox", "sandboxPolicy", "turnTrigger")
# Claude Code flags that carry it.
CLAUDE_POLICY_FLAGS = ("--permission-mode", "--permission-prompt-tool", "--allow-dangerously-skip-permissions")


def cli_approvals(log):
    """What a server told the fake CLI about approvals: the runtime policy it started the thread
    and turn with, and its answer to each request the CLI made (fixture request ids are strings
    such as "approval-1" or "perm-1")."""
    out = []
    args_path = Path(str(log) + ".args")
    for line in (args_path.read_text().splitlines() if args_path.exists() else []):
        words = line.split()
        for index, word in enumerate(words):
            name = word.split("=", 1)[0]
            if name in CLAUDE_POLICY_FLAGS:
                value = word.split("=", 1)[1] if "=" in word else (
                    words[index + 1] if index + 1 < len(words) and not words[index + 1].startswith("--") else True)
                out.append(f"arg {name}={value}")
    for line in (Path(log).read_text().splitlines() if Path(log).exists() else []):
        try:
            message = json.loads(line)
        except ValueError:
            continue
        method = message.get("method")
        request = message.get("request") if message.get("type") == "control_request" else None
        if isinstance(request, dict) and request.get("subtype") in ("set_model", "apply_flag_settings"):
            # A running Claude CLI switched to another model selection.
            out.append("control " + json.dumps(request, sort_keys=True))
        elif method == "approval/decide":
            # A Muse decision: the choice the server picked for the user's answer.
            params = {k: v for k, v in (message.get("params") or {}).items() if k not in ("sessionId", "commandId")}
            out.append("approval/decide " + json.dumps(params, sort_keys=True))
        elif method == "thread/inject_items":
            # A context handoff's history Codex took as native items.
            # Handoff ids end in a UUID each server draws.
            items = json.dumps((message.get("params") or {}).get("items"), sort_keys=True)
            out.append("thread/inject_items " + UUID.sub("<uuid>", items))
        elif method in ("thread/start", "thread/resume", "turn/start"):
            params = message.get("params") or {}
            out.append(f"{method} " + json.dumps({k: params[k] for k in CODEX_POLICY_KEYS if k in params},
                                                 sort_keys=True))
        elif method is None and isinstance(message.get("id"), str) and ("result" in message or "error" in message):
            out.append(f"reply {message['id']} " + json.dumps(message.get("result", message.get("error")),
                                                              sort_keys=True))
        elif message.get("type") == "extension_ui_response":
            # Pi's answer to an extension's dialog.
            out.append(f"ui_response {message.get('id')} "
                       + json.dumps({k: v for k, v in message.items() if k not in ("type", "id")}, sort_keys=True))
        elif message.get("type") == "control_response":
            response = message.get("response") or {}
            if str(response.get("request_id", "")).startswith("perm-"):
                out.append(f"control_response {response['request_id']} "
                           + json.dumps(response.get("response", response.get("error")), sort_keys=True))
    return out


UUID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")
# A new worktree's folder (`<branch>-<random>`), named apart on each server.
WORKTREE_DIR = re.compile(r"(/worktrees/[^/\"\s]+/)[A-Za-z0-9._-]+?-[0-9a-f]{16}(?=[/\"\s]|$)")
BEARER = re.compile(r"Bearer [A-Za-z0-9_\-.]+")
MCP_URL = re.compile(r"http://127\.0\.0\.1:\d+/mcp")


def comparable_mcp(original, rust):
    """Both servers' agent MCP records, comparable: Rust serves some of the reference's agent
    tools, so each `tools/list` must hold only tools the reference lists in its own answer to that
    call, defined the same, and a `tool_search` finds only the tools Rust serves; a thread's latest
    run id differs in form (the shared store gives Rust the reference's)."""
    def lists(lines):
        return [json.loads(line) for line in lines if line.startswith("{")
                and json.loads(line).get("request", {}).get("method") == "tools/list"]
    listings = [[t["name"] for t in (record.get("answer") or {}).get("result", {}).get("tools", [])]
                for record in lists(rust)]
    served = {name for names in listings for name in names} | {"tool_search"}

    def shape(lines):
        out = []
        listing = iter(listings)
        for line in lines:
            if not line.startswith("{"):
                out.append(line)
                continue
            record = json.loads(line)
            answer = record.get("answer")
            request = record.get("request", {})
            if request.get("method") == "tools/list" and isinstance(answer, dict):
                tools = {t["name"]: t for t in (answer.get("result") or {}).get("tools", [])}
                names = next(listing, None)
                record["answer"] = {name: tools.get(name, "<not listed>") for name in sorted(names or tools)}
            elif request.get("tool") == "tool_search" and isinstance(answer, dict) \
                    and isinstance(answer.get("content"), dict) and not answer.get("isError"):
                answer["content"]["tools"] = [t for t in answer["content"].get("tools", [])
                                              if t.get("name") in served]
            text = re.sub(r'"latestRunId": "[^"]*"', '"latestRunId": "<run>"', json.dumps(record, sort_keys=True))
            # Each server numbers its own orchestration events.
            text = re.sub(r'"sequence": \d+', '"sequence": "<sequence>"', text)
            out.append(text)
        return out
    return shape(original), shape(rust)


def agent_mcp(log, root):
    """The control requests that hand Claude Code its MCP servers, and each call the CLI made to
    the T3 MCP server it was given, with the answer; ids, times, ports and tokens masked."""
    def mask(value):
        if isinstance(value, str):
            value = MCP_URL.sub("http://127.0.0.1:<port>/mcp", BEARER.sub("Bearer <token>", value))
            for server in ("original", "rust"):
                value = value.replace(f"{root}/{server}", "<home>/<server>")
            value = value.replace(str(root), "<home>")
            value = re.sub(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(\.\d+)?Z", "<time>", value)
            value = WORKTREE_DIR.sub(r"\1<worktree>", value)
            return UUID.sub("<uuid>", value)
        if isinstance(value, list):
            return [mask(item) for item in value]
        if isinstance(value, dict):
            return {key: mask(item) for key, item in value.items()}
        return value
    out = []
    for line in (Path(log).read_text().splitlines() if Path(log).exists() else []):
        with contextlib.suppress(ValueError):
            message = json.loads(line)
            if (message.get("request") or {}).get("subtype") == "mcp_set_servers":
                out.append(f"mcp_set_servers {json.dumps(mask(message['request']), sort_keys=True)}")
    calls = Path(str(log) + ".mcp")
    for line in (calls.read_text().splitlines() if calls.exists() else []):
        record = json.loads(line)
        answer = record.get("answer")
        if isinstance(answer, dict):
            result = answer.get("result") or {}
            # A tool's answer is its text content; structuredContent repeats it.
            if isinstance(result, dict) and "content" in result:
                text = "".join(part.get("text", "") for part in result["content"])
                with contextlib.suppress(ValueError):
                    text = json.loads(text)
                if (
                    record.get("request", {}).get("tool") == "t3_environment_read"
                    and isinstance(text, dict)
                    and isinstance(text.get("machine"), dict)
                ):
                    # Live host utilization fluctuates between the two servers' calls.
                    text["machine"] = {
                        **text["machine"],
                        **{
                            k: "<num>"
                            for k in ("cpuUsedPercent", "memoryAvailableGb", "diskFreeGb")
                            if type(text["machine"].get(k)) in (int, float)
                        },
                    }
                    # Linux PSI levels are live too. Only mask legal levels on
                    # known signals. Missing, extra or invalid fields still differ.
                    # host_resources/tests.rs checks grading with fixed readings.
                    pressure = text["machine"].get("pressure")
                    if isinstance(pressure, dict):
                        for signal in ("cpu", "memory", "disk", "io"):
                            if pressure.get(signal) in ("none", "elevated", "severe"):
                                pressure[signal] = "<pressure>"
                answer = {"isError": result.get("isError", False), "content": text}
        out.append(json.dumps(mask({**record, "answer": answer}), sort_keys=True))
    return out


def unserved_agent_tools():
    """The reference's agent tools Rust does not serve yet: tools.json less SERVED in tools.rs."""
    names = [tool["name"] for tool in json.loads((ROOT / "src/mcp_oauth/tools.json").read_text())["tools"]]
    rust = (ROOT / "src/mcp_oauth/tools.rs").read_text()
    block = rust[rust.index("const SERVED: &[&str] = &["):]
    served = set(re.findall(r'^\s*"([a-z0-9_]+)",', block[:block.index("];")], re.M))
    return [name for name in names if name not in served]


def without_unserved(text, unserved):
    """The reference's agent instructions as Rust sends them (src/agent_instructions.rs): less each
    line that names a tool Rust does not serve, and each heading left with nothing under it."""
    word = re.compile(r"[A-Za-z0-9_]")
    def names(line):
        for tool in unserved:
            for match in re.finditer(re.escape(tool), line):
                before = line[match.start() - 1] if match.start() else ""
                after = line[match.end()] if match.end() < len(line) else ""
                if not word.match(before or " ") and not word.match(after or " "):
                    return True
        for match in re.finditer(r"([A-Za-z0-9_]+)\*", line):
            if any(tool.startswith(match.group(1)) for tool in unserved):
                return True
        return False
    lines = text.split("\n")
    keep = [not names(line) for line in lines]
    if all(keep):
        return text
    index = 0
    while index < len(lines):
        if not lines[index].startswith("#"):
            index += 1
            continue
        end = next((i for i in range(index + 1, len(lines)) if lines[i].startswith("#")), len(lines))
        span = range(index + 1, end)
        if all(not keep[i] or not lines[i].strip() for i in span) and any(not keep[i] for i in span):
            for i in range(index, end):
                keep[i] = False
        index = end
    return "\n".join(line for line, kept in zip(lines, keep) if kept)


def agent_context(context, unserved):
    """Codex's turn context of agent instructions, as Rust sends it: each entry's text less what
    names an unserved tool, and an entry with nothing left left out."""
    out = {}
    for key, entry in (context or {}).items():
        value = without_unserved(entry.get("value", ""), unserved) if isinstance(entry, dict) else entry
        if not isinstance(entry, dict) or value.strip():
            out[key] = {**entry, "value": value} if isinstance(entry, dict) else entry
    return out


def cli_launch(log, root):
    """How a server launched the fake CLI for the turn: its arguments, the environment it set,
    and the Codex initialize, thread and turn parameters, then the initialize parameters of its
    other app-servers, with generated ids, the server's temporary home, the agent MCP server's
    port and its bearer token masked. The agent instructions (Codex's turn context, Claude Code's
    system prompt append) are compared as Rust sends them: without what names a tool Rust does not
    serve yet."""
    unserved = unserved_agent_tools()
    def mask(value):
        if isinstance(value, str):
            for server in ("original", "rust"):
                value = value.replace(f"{root}/{server}", "<home>/<server>")
            value = MCP_URL.sub("http://127.0.0.1:<port>/mcp", BEARER.sub("Bearer <token>", value))
            value = WORKTREE_DIR.sub(r"\1<worktree>", value)
            return UUID.sub("<uuid>", value.replace(str(root), "<home>"))
        if isinstance(value, list):
            return [mask(item) for item in value]
        if isinstance(value, dict):
            return {key: mask(item) for key, item in value.items()}
        return value
    # A server runs other Codex app-servers beside the turn's: the provider status probe (which
    # also lists the models), which may still be starting when the turn's session does, and runs
    # again after a restart. Their lines interleave with the session's in the log, so each line is
    # attributed to the process that read it, and the turn's launch and initialize are those of
    # the process that last started or resumed the thread.
    launch = Path(str(log) + ".launch")
    launches, order = {}, []
    for line in (launch.read_text().splitlines() if launch.exists() else []):
        entry = json.loads(line)
        # Claude Code probes at startup, not for a turn.
        if "--no-session-persistence" in entry["argv"]:
            continue
        argv = entry["argv"]
        env = {k: v for k, v in entry["env"].items() if k != "T3CODE_HOME"}
        launches[entry.get("pid")] = f"launch {json.dumps(mask(argv))} env {json.dumps(mask(env), sort_keys=True)}"
        order.append(entry.get("pid"))
    messages = Path(str(log) + ".messages")
    initializes, sessions, calls, claude_initializes, acp_calls, muse_calls = {}, [], [], {}, [], []
    for line in (messages.read_text().splitlines() if messages.exists() else []):
        entry = json.loads(line)
        try:
            message = json.loads(entry["line"])
        except ValueError:
            continue
        method = message.get("method")
        acp = message.get("jsonrpc") == "2.0"
        if method == "initialize" and not acp:
            initializes[entry["pid"]] = message.get("params")
        # Claude Code's initialize: Rust sends only the system prompt append of the reference's.
        request = message.get("request") or {}
        if message.get("type") == "control_request" and request.get("subtype") == "initialize":
            claude_initializes[entry["pid"]] = without_unserved(request.get("appendSystemPrompt", ""), unserved)
        if method in ("thread/start", "thread/resume"):
            sessions.append(entry["pid"])
        if acp and method in MUSE_LAUNCH_METHODS:
            muse_calls.append((entry["pid"], method,
                               f"muse {method} {json.dumps(mask(muse_params(method, message.get('params'), unserved)), sort_keys=True)}"))
        elif acp and method in ACP_LAUNCH_METHODS:
            acp_calls.append((entry["pid"], method,
                              f"acp {method} {json.dumps(mask(acp_params(method, message.get('params'), unserved)), sort_keys=True)}"))
        if method in ("thread/start", "thread/resume", "turn/start"):
            params = dict(message.get("params") or {})
            params.pop("input", None)
            if "additionalContext" in params:
                params["additionalContext"] = agent_context(params["additionalContext"], unserved)
            calls.append(f"{method} {json.dumps(mask(params), sort_keys=True)}")
    # An ACP agent's requests, from the processes that ran a turn (a status check's probes run
    # none, and Rust does not probe ACP Registry agents yet).
    prompted = {pid for pid, method, _ in acp_calls if method == "session/prompt"}
    calls.extend(line for pid, _, line in acp_calls if pid in prompted)
    # A Muse host's requests, from the hosts that started a turn (the status check's runs none).
    started = {pid for pid, method, _ in muse_calls if method == "turn/start"}
    calls.extend(line for pid, _, line in muse_calls if pid in started)
    session = sessions[-1] if sessions else None
    # Claude Code has no thread/start: its turn is the last CLI launched.
    turn_pid = session if session in launches else (order[-1] if order else None)
    out = [launches[turn_pid]] if order else []
    if turn_pid in claude_initializes:
        out.append(f"claude initialize appendSystemPrompt {json.dumps(mask(claude_initializes[turn_pid]))}")
    if session in initializes:
        out.append(f"initialize {json.dumps(mask(initializes[session]), sort_keys=True)}")
    out.extend(calls)
    out.extend(opencode_calls(log, mask, unserved))
    # The other app-servers' initialize, once each and in no particular order, as how many run
    # and when is up to each server. The reference asks for the MCP app extension and the
    # turn/diff/updated opt-out only for a turn's session (CodexAdapterV2), not for the status
    # probe (buildCodexInitializeParams); neither server acts on turn/diff/updated.
    others = sorted({json.dumps(mask(params), sort_keys=True)
                     for pid, params in initializes.items() if pid not in sessions})
    out.extend(f"other initialize {params}" for params in others)
    return out


def opencode_calls(log, mask, unserved):
    """What a server asked of OpenCode for a turn: each session, MCP, permission and question
    request with its query and body. The message ids T3 picks are masked, and the system text (an
    OpenCode 2 session's instructions entry) is compared as Rust sends it, without what names a
    tool Rust does not serve yet."""
    out = []
    path = Path(str(log) + ".http")
    for line in (path.read_text().splitlines() if path.exists() else []):
        if not line.startswith("{"):
            continue
        request = json.loads(line)
        # Text generation's sessions are not the turn's.
        if "ses_title" in request["path"]:
            continue
        body = request.get("body")
        if isinstance(body, dict):
            body = dict(body)
            if "messageID" in body:
                body["messageID"] = "<message>"
            # V2 appends the local send time to the session and run attempt. Compare
            # the entire ID except the independently generated epoch milliseconds.
            if (request["method"] == "POST" and re.fullmatch(r"/api/session/[^/]+/prompt", request["path"])
                    and isinstance(body.get("id"), str)):
                body["id"] = re.sub(r"^(msg_t3_turn_.+:run-attempt:.+:\d+:)\d{13}$",
                                    r"\1<sent-ms>", body["id"])
            if isinstance(body.get("system"), str):
                body["system"] = without_unserved(body["system"], unserved)
            if "/instructions/entries/" in request["path"] and isinstance(body.get("value"), str):
                body["value"] = without_unserved(body["value"], unserved)
        # OpenCode 2's location-scoped calls name the directory as `location[directory]`.
        query = re.sub(r"directory(%5D|\])?=[^&]*", lambda match: f"directory{match.group(1) or ''}=<cwd>",
                       request.get("query", ""))
        out.append(f"opencode {request['method']} {request['path']} {query} "
                   + json.dumps(mask(body), sort_keys=True))
    return out


# The ACP requests a server sends a turn's agent, compared with their parameters.
ACP_LAUNCH_METHODS = ("initialize", "authenticate", "session/new", "session/load", "session/set_model",
                      "session/set_mode", "session/set_config_option", "session/prompt", "session/cancel",
                      "session/close", "session/resume", "_session/steer")


def acp_params(method, params, unserved):
    """An ACP request's parameters as both servers can match them: the T3 MCP server each runs from
    its own executable (`<self>`), and the prompt's text as Rust sends it, without what names a tool
    Rust does not serve yet."""
    params = json.loads(json.dumps(params or {}))
    for server in params.get("mcpServers") or []:
        if server.get("name") == "t3-code":
            server["command"] = "<self>"
            server["args"] = [arg for arg in server.get("args", []) if arg.startswith("acp-mcp")]
    if method == "session/prompt":
        for block in params.get("prompt") or []:
            if block.get("type") == "text":
                block["text"] = without_unserved(block["text"], unserved)
    return params


# The MSP requests a server sends a turn's Muse host, compared with their parameters (the ids T3
# mints are UUIDs, masked).
MUSE_LAUNCH_METHODS = ("initialize", "session/start", "session/resume", "session/setApprovalMode",
                       "session/setModel", "turn/start", "turn/steer", "turn/interrupt", "approval/decide")


def muse_params(method, params, unserved):
    """A Muse request's parameters as both servers can match them: the turn's text parts as Rust
    sends them, without what names a tool Rust does not serve yet."""
    params = json.loads(json.dumps(params or {}))
    if method in ("turn/start", "turn/steer"):
        for part in params.get("input") or []:
            if isinstance(part, dict) and part.get("type") == "text":
                part["text"] = without_unserved(part["text"], unserved)
    return params


def turn_launches(log):
    """Each turn launch of a fake CLI, in order: a new session, or one it resumes. Claude Code
    resumes with --resume; Codex with thread/resume."""
    out = []
    launch = Path(str(log) + ".launch")
    for line in (launch.read_text().splitlines() if launch.exists() else []):
        argv = json.loads(line)["argv"]
        if "--no-session-persistence" in argv or argv[:1] == ["app-server"]:
            continue
        out.append("resume" if any(arg.startswith("--resume") for arg in argv) else "new")
    for line in (Path(log).read_text().splitlines() if Path(log).exists() else []):
        with contextlib.suppress(ValueError):
            method = json.loads(line).get("method")
            if method in ("thread/start", "thread/resume"):
                out.append("resume" if method == "thread/resume" else "new")
    return out


def title_state(projection):
    """The thread's title and its last title request, without times or generated ids."""
    thread = projection.get("thread") or {}
    last = thread.get("lastTitleRegeneration") or {}
    return {"title": thread.get("title"), "titleRenamed": thread.get("titleRenamed"),
            "pending": thread.get("titleRegeneration") is not None,
            "last": {k: v for k, v in last.items() if k != "completedAt"} or None}


def title_runs(log, root):
    """Each text generation run of the fake CLIs: its arguments, prompt, output schema and
    environment, with temporary paths masked."""
    def mask(value):
        if isinstance(value, str):
            for server in ("original", "rust"):
                value = value.replace(f"{root}/{server}", "<home>/<server>")
            value = re.sub(r"/[^\s\"]*/t3code-(codex-schema|codex-output|claude-title)-[^\s\"]*",
                           lambda m: f"<tmp>/{m.group(1)}", value)
            return value.replace(str(root), "<home>")
        if isinstance(value, list):
            return [mask(item) for item in value]
        if isinstance(value, dict):
            return {key: mask(item) for key, item in value.items()}
        return value
    path = Path(str(log) + ".title")
    return [mask(json.loads(line)) for line in (path.read_text().splitlines() if path.exists() else [])]


def title_outcome(url, cookie, scenario, log, root):
    """The thread's title once its first title request settled, and with "regenerate", once a
    regenerate request settled too; then the text generation runs that produced them."""
    settled = lambda p: not (p.get("thread") or {}).get("titleRegeneration")
    out = {"initial": title_state(wait_for(url, cookie, settled, 60))}
    if scenario["title"] == "regenerate":
        rpc(url, cookie, "orchestration.dispatchCommand", {
            "type": "thread.metadata.update", "commandId": "regenerate-title", "threadId": THREAD,
            "regenerateTitle": True})
        out["regenerated"] = title_state(wait_for(url, cookie, lambda p: settled(p) and (
            (p.get("thread") or {}).get("lastTitleRegeneration") or {}).get("requestId") == "regenerate-title", 60))
    out["runs"] = title_runs(log, root)
    if scenario.get("textProvider"):
        out["textRuns"] = text_provider_runs(log, root, scenario["textProvider"])
    return out


def text_provider_runs(log, root, provider):
    """What the text generation provider's fake CLI was launched with and sent for a title: its
    distinct launches whose arguments carry `provider["launch"]`, and the records of
    `provider["records"]` types (or HTTP requests), with temporary paths and request ids masked."""
    def mask(value):
        if isinstance(value, str):
            for server in ("original", "rust"):
                value = value.replace(f"{root}/{server}", "<home>/<server>")
                # OpenCode's directory header carries the path URL-encoded.
                value = value.replace(urllib.parse.quote(f"{root}/{server}", safe=""), "<home>/<server>")
            # Temporary directories with random suffixes (Antigravity's session and runtime).
            value = re.sub(r"(t3-antigravity-text-|/run-)[A-Za-z0-9]{6}", r"\1<random>", value)
            # The reference and Rust servers may resolve Node through different safe PATH
            # entries. The executable location is irrelevant to the provider protocol.
            value = re.sub(r"/(?:[^\"']+/)*node(?=[\"'])", "<node>", value)
            return value.replace(str(root), "<home>").replace(urllib.parse.quote(str(root), safe=""), "<home>")
        if isinstance(value, list):
            return [mask(item) for item in value]
        if isinstance(value, dict):
            # The reference's RPC client adds its trace to each request.
            return {key: ("<id>" if key == "id" else mask(item)) for key, item in value.items()
                    if key not in ("sampled", "spanId", "traceId")}
        return value
    def lines(suffix):
        path = Path(str(log) + ".text" + suffix)
        return path.read_text().splitlines() if path.exists() else []
    # The status probe launches the same way, as often as its timing makes it: each distinct launch.
    launches = sorted({mask(line) for line in lines(".args") if provider["launch"] in line})
    records = []
    for line in lines(""):
        try:
            record = json.loads(line)
        except ValueError:
            continue
        kind = record.get("type") or record.get("method")
        # The status probe's own requests, as many as its timing makes.
        if provider.get("skip") and provider["skip"] in line:
            continue
        if kind in provider.get("records", []):
            records.append(mask(record))
    # The launch environment the spec asked to see ("logEnv"), for each distinct launch.
    environments = sorted({json.dumps(mask(json.loads(line)), sort_keys=True) for line in lines(".launch")
                           if provider["launch"] in " ".join(json.loads(line)["args"])})
    # A session's requests (JSON); the status probe's GETs interleave as their timing makes them.
    return {"launches": launches, "records": records,
            "http": [mask(line) for line in lines(".http") if line.startswith("{")],
            **({"environments": environments} if environments else {})}


def follow_up_turn(args, url, cookie, text, model=None):
    """A second message once the first run settled, with `model` (a model selection) to switch
    the thread's model or provider with it; the thread as read once it settled too. With lists,
    several messages, each sent once the one before it settled, each with its own selection."""
    texts = [text] if isinstance(text, str) else text
    models = model if isinstance(model, list) else [model] * len(texts)
    for index, (one, selection) in enumerate(zip(texts, models)):
        suffix = "" if index == 0 else f"-{index + 1}"
        message_id = f"message:follow-up{suffix}"
        runs = len(thread_projection(url, cookie).get("runs", []))
        rpc(url, cookie, "orchestration.dispatchCommand", {
            "type": "message.dispatch", "commandId": f"follow-up-message{suffix}", "threadId": THREAD,
            "messageId": message_id, "text": one, "attachments": [],
            **({"modelSelection": selection} if selection else {}),
            "createdBy": "user", "creationSource": "web", "dispatchMode": {"type": "start_immediately"}})

        # A switch can queue this message. Before another switch, also wait
        # for the checkpoint so both adapters receive the same settled history.
        def finished(projection):
            rows = projection.get("runs", [])
            return (len(rows) > runs and not any(r.get("status") in ACTIVE_RUN for r in rows)
                    and any(r.get("userMessageId") == message_id
                            and r.get("status") in {"completed", "failed", "interrupted", "cancelled"}
                            and (index + 1 == len(texts) or r.get("checkpointId"))
                            for r in rows))

        if not finished(wait_for(url, cookie, finished, 40)):
            raise RuntimeError(f"follow-up {message_id} did not settle")
    after = run_client(args, url, cookie, {"threadId": THREAD, "inspect": True})
    return {step: value for step, value in after["steps"].items() if "live" not in step}


FORK = "thread:client-fork"


def fork_turn(args, url, cookie, fork):
    """After the thread's turns: fork it at its latest stable run (`fork["sideChat"]` for a side
    chat) and send the fork a message, then, with `fork["mergeBack"]`, merge the fork back and
    send the thread that message. What a client reads of the fork, and of the thread after the
    merge."""
    def settled(thread):
        return lambda p: bool(p.get("runs")) and not any(r.get("status") in ACTIVE_RUN for r in p["runs"])

    def message(thread, command, text):
        runs = len(thread_projection(url, cookie, thread).get("runs", []))
        rpc(url, cookie, "orchestration.dispatchCommand", {
            "type": "message.dispatch", "commandId": command, "threadId": thread,
            "messageId": f"message:{command}", "text": text, "attachments": [],
            "createdBy": "user", "creationSource": "web", "dispatchMode": {"type": "start_immediately"}})
        wait_for(url, cookie, lambda p: len(p.get("runs", [])) > runs and settled(thread)(p), 40, thread)

    rpc(url, cookie, "orchestration.dispatchCommand", {
        "type": "thread.fork", "commandId": "fork-thread", "sourceThreadId": THREAD, "targetThreadId": FORK,
        "sourcePoint": {"type": "latest_stable"}, "createdBy": "user", "creationSource": "web",
        **({"sideChat": True} if fork.get("sideChat") else {})})
    message(FORK, "fork-message", fork["text"])
    out = {"fork": run_client(args, url, cookie, {"threadId": FORK, "inspect": True})}
    if fork.get("mergeBack"):
        rpc(url, cookie, "orchestration.dispatchCommand", {
            "type": "thread.merge_back", "commandId": "merge-back", "sourceThreadId": FORK,
            "targetThreadId": THREAD, "sourcePoint": {"type": "latest_stable"},
            "createdBy": "user", "creationSource": "web"})
        message(THREAD, "merged-message", fork["mergeBack"])
        out["merged"] = run_client(args, url, cookie, {"threadId": THREAD, "inspect": True})
    return out


def child_threads(args, url, cookie):
    """What a client reads of the first child thread a native subagent of the thread runs on
    (`children` scenarios)."""
    subagents = thread_projection(url, cookie).get("subagents", [])
    child = next((s["childThreadId"] for s in subagents if s.get("childThreadId")), None)
    if child is None:
        return {"child": {"steps": {}, "missing": True}}
    return {"child": run_client(args, url, cookie, {"threadId": child, "inspect": True})}


def turn_app_servers(log):
    """How many Codex app-servers a server started for turns (its status probe's aside): the
    reference shares one per instance across turns and threads."""
    launch = Path(str(log) + ".launch")
    return sum(1 for line in (launch.read_text().splitlines() if launch.exists() else [])
               if json.loads(line)["argv"][:3] == ["app-server", "-c", "thread_unload_delay_secs=0"])


def thread_projection(url, cookie, thread=THREAD):
    return rpc(url, cookie, "orchestration.getThreadProjection", {"threadId": thread})


ACTIVE_RUN = {"preparing", "starting", "running", "waiting"}


def wait_for(url, cookie, done, seconds, thread=THREAD):
    deadline = time.monotonic() + seconds
    while True:
        projection = thread_projection(url, cookie, thread)
        if done(projection) or time.monotonic() > deadline:
            return projection
        time.sleep(0.5)


def reconcile_events(live):
    """The events a watching client got from the stop's reconciliation: from the cut-off run's
    update on, with each turn item's type and status."""
    out, started = [], False
    for item in (live or {}).get("items", []):
        event = item.get("event") or {}
        payload = event.get("payload") or {}
        if event.get("type") == "run.updated" and payload.get("status") == "cancelled":
            started = True
        if not started:
            continue
        if item["kind"] != "event":
            out.append(item["kind"])
            continue
        label = event.get("type")
        if label == "turn-item.updated":
            label += f" {payload.get('type')} {payload.get('status')}"
        elif label in ("run.updated", "run-attempt.updated", "node.updated", "provider-turn.updated",
                       "provider-thread.updated", "provider-session.updated"):
            label += f" {payload.get('status')}"
        out.append(label)
    return out


def continuation_delay(projection, listening):
    """Seconds from the restarted server listening to its first restart continuation run."""
    import datetime
    for run in projection.get("runs", []):
        if run.get("restartContinuationOfRunId") is not None:
            requested = datetime.datetime.fromisoformat(run["requestedAt"].replace("Z", "+00:00"))
            return round(requested.timestamp() - listening, 2)
    return None


def startup_recorded(root, url):
    """Whether the server listening at `url` has written its `server.startup` span: the
    reference ends it, logging "V2 orchestration recovery completed", once its recovery has
    queued every continuation, and Rust once it has sent them."""
    port = int(url.rsplit(":", 1)[1])
    trace = root / "userdata/logs/server.trace.ndjson"
    with contextlib.suppress(FileNotFoundError), trace.open() as lines:
        for line in lines:
            if '"server.startup"' not in line:
                continue
            with contextlib.suppress(ValueError):
                record = json.loads(line)
                if (record.get("name") == "server.startup"
                        and record.get("attributes", {}).get("server.port") == port
                        and any("V2 orchestration recovery completed" in event.get("name", "")
                                for event in record.get("events", []))):
                    return True
    return False


def effects_due(root, clock_offset=0):
    """The thread's effects in the reference's outbox that are running or due within a few
    seconds (a retry due later is not), by type. Rust has no outbox, so none."""
    database = root / "userdata/statev2.sqlite"
    if not database.exists():
        return []
    import datetime
    soon = (datetime.datetime.now(datetime.timezone.utc)
            + datetime.timedelta(seconds=clock_offset + 3)).strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    try:
        with contextlib.closing(sqlite3.connect(f"file:{database}?mode=ro", uri=True, timeout=5)) as db:
            return [row[0] for row in db.execute(
                "SELECT effect_type FROM orchestration_v2_effect_outbox WHERE thread_id = ? AND"
                " (status = 'running' OR (status = 'pending' AND available_at <= ?))",
                (THREAD, soon))]
    except sqlite3.OperationalError:
        # Not created yet, or busy: not settled.
        return ["unknown"]


def quiet(root, url, cookie, seconds=30, clock_offset=0, effects=True):
    """Wait until the thread stops changing: the same projection twice in a row, 0.5 s apart,
    and (unless `effects` is false, for a server stopped with work in flight) nothing due in the
    reference's outbox."""
    previous = None
    def done(projection):
        nonlocal previous
        settled = projection == previous and not (effects and effects_due(root, clock_offset))
        previous = projection
        return settled
    return wait_for(url, cookie, done, seconds)


class Clock:
    """A shifted clock for a server under libfaketime, which reads the offset from a file."""

    def __init__(self, library, directory):
        self.file = directory / "faketime-offset"
        self.offset = 0
        self.file.write_text("+0\n")
        self.env = {"LD_PRELOAD": str(library.resolve(strict=True)), "FAKETIME_TIMESTAMP_FILE": str(self.file),
                    "FAKETIME_CACHE_DURATION": "1"}

    def advance(self, seconds):
        self.offset += seconds
        self.file.write_text(f"+{self.offset}\n")
        # Each process rereads the file at most a second later.
        time.sleep(1.2)


def restart_turn(args, command, root, credentials, env, checkouts, fake_bin, scenario, second=None,
                 follow_up=None):
    """A turn on a server that is stopped and started again: what the client sees afterwards.

    With `second`, that server is started on the home instead, and with `follow_up` the
    restarted server is then sent that message as a new turn (shared_store_parity.py)."""
    restart = scenario["restart"]
    watched = {}
    with contextlib.ExitStack() as first:
        url, cookie = managed_server(first, command, root, *credentials, env=env)
        if scenario.get("awaitStatus"):
            # A delegated task's target must be a checked, installed provider.
            provider_status(url, cookie, scenario["instance"], root)
        seeded = seed_turn(url, cookie, checkouts, scenario)
        if restart["after"] == "created":
            # Only the thread: its first turn runs on the restarted server (follow_up).
            pass
        elif restart.get("live"):
            # A client watches the thread, sends the message, and sees what the stop does.
            watcher = threading.Thread(target=lambda: watched.update(
                run_client(args, url, cookie, {**seeded, "turnMs": 60000, "liveOnly": True})))
            watcher.start()
            wait_for(url, cookie, lambda p: bool(p.get("runs")), 30)
        else:
            rpc(url, cookie, "orchestration.dispatchCommand", seeded["dispatch"])
        for index, text in enumerate(restart.get("queue", [])):
            # Another message, queued behind the first once that one's run is there.
            wait_for(url, cookie, lambda p: len(p.get("runs", [])) > index, 30)
            rpc(url, cookie, "orchestration.dispatchCommand", {
                **seeded["dispatch"], "commandId": f"queued-message-{index}",
                "messageId": f"message:queued-{index}", "text": text,
                "dispatchMode": {"type": "queue_after_active"}})
        queued = len(restart.get("queue", []))
        if restart["after"] != "created":
            wait_for(url, cookie, lambda p: len(p.get("runs", [])) > queued, 30)
        if restart["after"] == "created":
            pass
        elif restart["after"] == "started":
            # The run started, and its provider got the prompt but has not taken it.
            log = Path(env["FAKE_PROVIDER_LOG"])
            wait_for(url, cookie, lambda p: any(r.get("status") == "running" for r in p.get("runs", []))
                     and log.exists() and '"turn/start"' in log.read_text(), 30)
        elif restart["after"] == "running":
            # The turn has run a command and holds on.
            wait_for(url, cookie, lambda p: any(i.get("type") == "command_execution"
                                                for i in p.get("turnItems", [])), 30)
        elif restart["after"] == "waiting":
            # The turn asked for an approval or an answer, which nobody gave.
            wait_for(url, cookie, lambda p: any(r.get("status") == "pending"
                                                for r in p.get("runtimeRequests", [])), 30)
        elif restart["after"] == "titling":
            # The turn settled and its title is being generated (a slow first title run).
            title_log = Path(env["FAKE_PROVIDER_LOG"] + ".title")
            wait_for(url, cookie, lambda p: not any(r.get("status") in ACTIVE_RUN for r in p["runs"])
                     and title_log.exists(), 30)
        elif restart["after"] == "settled":
            wait_for(url, cookie, lambda p: not any(r.get("status") in ACTIVE_RUN for r in p["runs"]), 30)
        # Whatever the server is still recording about it lands before the stop. A turn the
        # restart cuts off still has its effects running.
        quiet(root, url, cookie, effects=False)
        if restart.get("settings") and "providerInstances" not in restart["settings"]:
            rpc(url, cookie, "server.updateSettings", {"patch": restart["settings"]})
        if restart.get("transcript"):
            # What Claude Code saved of the thread's session while the server was stopped: a
            # transcript holding only metadata ("empty"), or a conversation ("conversation").
            native = next(t["nativeThreadRef"]["nativeId"] for t in thread_projection(url, cookie)["providerThreads"]
                          if (t.get("nativeThreadRef") or {}).get("nativeId"))
            project = root / ".claude" / "projects" / "-workspace"
            project.mkdir(parents=True, exist_ok=True)
            line = ({"type": "summary", "summary": "Fixture session", "leafUuid": native}
                    if restart["transcript"] == "empty" else
                    {"type": "user", "sessionId": native, "message": {"role": "user", "content": "Run echo hi"}})
            (project / f"{native}.jsonl").write_text(json.dumps(line) + "\n")
    # Stopped as a service manager stops it.
    if restart.get("live"):
        watcher.join(90)
    # Apply provider-instance setting changes while the server is stopped so disabling an
    # instance does not race live-session retirement against SIGTERM.
    if restart.get("settings") and "providerInstances" in restart["settings"]:
        settings_path = root / "userdata" / "settings.json"
        current = json.loads(settings_path.read_text()) if settings_path.exists() else {}
        for key, value in restart["settings"].items():
            if isinstance(value, dict) and isinstance(current.get(key), dict):
                merged = dict(current[key])
                for sub_key, sub_val in value.items():
                    if isinstance(sub_val, dict) and isinstance(merged.get(sub_key), dict):
                        merged[sub_key] = {**merged[sub_key], **sub_val}
                    else:
                        merged[sub_key] = sub_val
                current[key] = merged
            else:
                current[key] = value
        settings_path.write_text(json.dumps(current, indent=2) + "\n")
    if restart.get("removeCli"):
        for cli in fake_bin.iterdir():
            cli.unlink()
    clock = None
    if restart.get("restoreCli") and args.faketime_lib and not args.real_time:
        clock = Clock(args.faketime_lib, fake_bin.parent)
        env = {**env, **clock.env}
    with contextlib.ExitStack() as restarted:
        url, cookie = managed_server(restarted, second or command, root, *credentials, env=env)
        listening = time.time()
        offset = lambda: clock.offset if clock else 0
        if restart.get("restoreCli"):
            # The continuation fails without its CLI; put the CLI back for its retry, a minute
            # later.
            failed = wait_for(url, cookie, lambda p: any(
                r.get("restartContinuationOfRunId") and r.get("status") == "failed"
                for r in p.get("runs", [])), 30)
            write_fake_clis(fake_bin, scenario_drivers(scenario))
            source = next((r["id"] for r in failed.get("runs", [])
                           if r.get("restartContinuationOfRunId") and r.get("status") == "failed"), None)
            if clock:
                # Past the minute, but short of the second retry's three.
                clock.advance(62)
            wait_for(url, cookie, lambda p: any(
                r.get("restartContinuationOfRunId") == source and r.get("status") not in ACTIVE_RUN
                for r in p.get("runs", [])), 30 if clock else 100)
        # The server says its recovery has finished; let what it continued settle.
        started = time.monotonic()
        floor = 8 if args.real_time else 0
        # With `settleRuns`, also until that many runs have ended: work the restart continues
        # (a delegated child's result, say) can start the thread's next run a moment later.
        settled_runs = scenario.get("settleRuns", 0)
        wait_for(url, cookie, lambda p: time.monotonic() - started >= floor and startup_recorded(root, url)
                 and not any(r.get("status") in ACTIVE_RUN for r in p.get("runs", []))
                 and sum(r.get("status") not in ACTIVE_RUN for r in p.get("runs", [])) >= settled_runs
                 and not effects_due(root, offset()), 40)
        if follow_up is not None:
            if scenario.get("awaitStatus"):
                # The restarted server's provider check settles first: its snapshot (the
                # models it lists, say) is what the turn's agent reads.
                provider_status(url, cookie, scenario["instance"], root)
            # One message, or several sent one after another once each settles.
            for index, text in enumerate([follow_up] if isinstance(follow_up, str) else follow_up):
                suffix = "" if index == 0 else f"-{index + 1}"
                runs = len(thread_projection(url, cookie).get("runs", []))
                rpc(url, cookie, "orchestration.dispatchCommand", {
                    "type": "message.dispatch", "commandId": f"follow-up-message{suffix}", "threadId": THREAD,
                    "messageId": f"message:follow-up{suffix}", "text": text, "attachments": [],
                    "createdBy": "user", "creationSource": "web", "dispatchMode": {"type": "start_immediately"}})
                wait_for(url, cookie, lambda p: len(p.get("runs", [])) > runs
                         and not any(r.get("status") in ACTIVE_RUN for r in p.get("runs", [])), 40)
        quiet(root, url, cookie, clock_offset=offset())
        if scenario.get("title"):
            title = title_outcome(url, cookie, scenario, Path(env["FAKE_PROVIDER_LOG"]), root.parent)
        if restart.get("liveTurn"):
            # The scenario's turn (with its steer and stop) runs on the restarted server, watched
            # live as on one server.
            outcome = run_client(args, url, cookie, {**seeded, "turnMs": 60000})
        else:
            outcome = run_client(args, url, cookie, {"threadId": THREAD, "inspect": True})
        outcome["continuationDelay"] = continuation_delay(thread_projection(url, cookie), listening)
        if scenario.get("title"):
            outcome["title"] = title
        if restart.get("live"):
            outcome["reconcileLive"] = reconcile_events(
                watched.get("steps", {}).get("orchestration.subscribeThread (live turn)", {}).get("value"))
        return outcome


PROVIDER_STATUS_TIMES = {"checkedAt", "updatedAt", "lastCheckedAt"}
# What the reference reads from the network with update checks on (these scenarios keep the
# default settings): the CLI's latest release and what follows from it. This server does not
# look the latest release up (provider_status_parity.py compares the advisory with checks off).
PROVIDER_STATUS_NETWORK = {"versionAdvisory": {"latestVersion", "status", "message", "updateCommand", "canUpdate"},
                           "compatibilityAdvisory": {"latestVersionStatus"}}


def provider_status(url, cookie, instance, root):
    """The instance's provider status from server.getConfig once its check has reported and the
    row has settled (for up to 30 seconds), without check times and network-derived fields, and
    with the temporary home masked."""
    def strip(value):
        if isinstance(value, dict):
            return {key: strip(item) for key, item in value.items() if key not in PROVIDER_STATUS_TIMES}
        if isinstance(value, list):
            return [strip(item) for item in value]
        if isinstance(value, str):
            for server in ("original", "rust"):
                value = value.replace(f"{root}/{server}", "<home>/<server>")
            return value.replace(str(root), "<home>")
        return value
    def offline(entry):
        entry = strip(entry)
        for key, fields in PROVIDER_STATUS_NETWORK.items():
            if isinstance(entry, dict) and isinstance(entry.get(key), dict):
                entry[key] = {k: v for k, v in entry[key].items() if k not in fields}
        return entry
    deadline = time.monotonic() + 30
    last, since = None, None
    while True:
        providers = rpc(url, cookie, "server.getConfig", {}).get("providers", [])
        entry = next((p for p in providers if p.get("instanceId") == instance), None)
        if entry is not None and "has not been checked" not in str(entry.get("message")):
            if offline(entry) != last:
                last, since = offline(entry), time.monotonic()
            elif time.monotonic() - since >= 1.5:
                return last
        if time.monotonic() > deadline:
            return offline(entry)
        time.sleep(0.5)


def before_link_sync(line):
    """Remove the three fields filled in by the first sync of the fixture pull request."""
    if mcp_record_tool(line) != "list_thread_pull_requests":
        return line
    record = json.loads(line)
    answer = record.get("answer")
    if not isinstance(answer, dict) or answer.get("isError") is not False:
        return line
    content = answer.get("content")
    if not isinstance(content, dict) or not isinstance(content.get("pullRequests"), list):
        return line
    fields = ("headBranch", "baseBranch", "isDraft")
    for row in content["pullRequests"]:
        if not isinstance(row, dict) or (row.get("host"), row.get("repository"), row.get("number")) != (
                "github.com", "example/parity", 3):
            continue
        if not all(field in row for field in fields):
            continue
        pending = all(row[field] is None for field in fields)
        synced = row["headBranch"] == "feature" and row["baseBranch"] == "main" and row["isDraft"] is False
        if pending or synced:
            for field in fields:
                del row[field]
    return json.dumps(record, sort_keys=True)


def queued_child_followup(original, rust):
    """Only the delivery of an automatic follow-up sent at the child's first checkpoint."""
    if len(original) != len(rust):
        return False
    differing = [(a, b) for a, b in zip(original, rust) if a != b]
    if len(differing) != 1:
        return False
    a, b = differing[0]
    if mcp_record_tool(a) != "t3_thread_send" or mcp_record_tool(b) != "t3_thread_send":
        return False
    first, second = json.loads(a), json.loads(b)
    if first.get("request", {}).get("arguments") != {"threadId": "$mcp.task.childThreadId", "message": "Say more."}:
        return False
    ref = first.get("answer", {}).get("content")
    native = second.get("answer", {}).get("content")
    if not isinstance(ref, dict) or not isinstance(native, dict):
        return False
    if (ref.get("status"), ref.get("delivery")) != ("queued", "queued"):
        return False
    if (native.get("status"), native.get("delivery")) != ("starting", "started"):
        return False
    native.update(status="queued", delivery="queued")
    return first == second


def compare_turn(original, rust, scenario=None):
    """Problems with Rust's provider turn as the reference client sees it, by check name."""
    problems = {}
    status = [original.get("status"), rust.get("status")]
    if status[0] != status[1]:
        problems["provider status"] = [f"original {json.dumps(status[0], sort_keys=True)}",
                                       f"rust     {json.dumps(status[1], sort_keys=True)}"]
    launch = [original.get("launch", []), rust.get("launch", [])]
    if launch[0] != launch[1]:
        problems["cli launch"] = [f"original {line}" for line in launch[0]] + [f"rust     {line}" for line in launch[1]]
    # What a steer asks of the CLI: Claude Code cancels the tool calls in flight for a "now"
    # steer, and answers a "next" one once they end.
    steers = [original.get("steers", []), rust.get("steers", [])]
    if steers[0] != steers[1]:
        problems["cli steers"] = [f"original {line}" for line in steers[0]] + [f"rust     {line}" for line in steers[1]]
    inputs = [original.get("inputs", []), rust.get("inputs", [])]
    if inputs[0] != inputs[1]:
        problems["turn input"] = [f"original {line}" for line in inputs[0]] + [f"rust     {line}" for line in inputs[1]]
    mcp = comparable_mcp(original.get("mcp", []), rust.get("mcp", []))
    reference_records, native_records = mcp
    # A timed-out delivery can omit its final status read independently of how the
    # preceding send was delivered. Keep checking every record both sides returned.
    if (len(native_records) == len(reference_records) + 1
            and mcp_record_tool(native_records[-1]) == "task_status"
            and json.loads(native_records[-1])["request"].get("arguments") == {
                "taskId": "$match:Delegated task (\\S+)"
            }):
        problems["missing delivery task status"] = mcp_diff_lines([], native_records[-1:])
        mcp = reference_records, native_records[:-1]
    if mcp[0] != mcp[1]:
        key = "agent mcp"
        if queued_child_followup(*mcp):
            key = "child follow-up during checkpoint"
        elif [before_link_sync(r) for r in mcp[0]] == [before_link_sync(r) for r in mcp[1]]:
            key = "linked pull request sync"
        problems[key] = mcp_diff_lines(mcp[0], mcp[1])
    cli = [original.get("cli", []), rust.get("cli", [])]
    if cli[0] != cli[1]:
        problems["cli approvals"] = [f"original {line}" for line in cli[0]] + [f"rust     {line}" for line in cli[1]]
    # The reference sends a continuation as it starts listening; so must Rust (whose times are
    # whole seconds).
    delays = [original.get("continuationDelay"), rust.get("continuationDelay")]
    if (delays[0] is None) != (delays[1] is None) or any(
            delay is not None and not -1.5 <= delay <= 3 for delay in delays):
        problems["continuation timing"] = [f"seconds after listening: original {delays[0]} rust {delays[1]}"]
    watched = [original.get("reconcileLive"), rust.get("reconcileLive")]
    if watched[0] != watched[1]:
        problems["live reconcile"] = [f"original {watched[0]}", f"rust     {watched[1]}"]
    titles = [original.get("title"), rust.get("title")]
    if titles[0] != titles[1]:
        for key in sorted(set((titles[0] or {}).keys()) | set((titles[1] or {}).keys())):
            a, b = (titles[0] or {}).get(key), (titles[1] or {}).get(key)
            if a != b:
                problems[f"title {key}"] = [f"original {json.dumps(a, sort_keys=True)[:4000]}",
                                            f"rust     {json.dumps(b, sort_keys=True)[:4000]}"]
    servers = [original.get("appServers"), rust.get("appServers")]
    if servers[0] != servers[1]:
        problems["turn app-servers"] = [f"original {servers[0]}", f"rust     {servers[1]}"]
    peer = [original.get("peer"), rust.get("peer")]
    if peer[0] != peer[1]:
        problems["peer calls"] = [f"original {json.dumps(peer[0], sort_keys=True)[:4000]}",
                                  f"rust     {json.dumps(peer[1], sort_keys=True)[:4000]}"]
    launches = [original.get("launches", []), rust.get("launches", [])]
    if launches[0] != launches[1]:
        problems["cli launches"] = [f"original {launches[0]}", f"rust     {launches[1]}"]
    failed_steps = False
    live_step = "orchestration.subscribeThread (live turn)"
    inspected = live_step not in original["steps"] and live_step not in rust["steps"]
    for step in ((() if inspected else (live_step,))
                 + ("orchestration.subscribeThread", "orchestration.getThreadProjection")):
        a, b = original["steps"].get(step), rust["steps"].get(step)
        if a is None or b is None or a["outcome"] != b["outcome"]:
            failed_steps = True
            problems[step] = [f"outcome {a and a['outcome']} != {b and b['outcome']}: {(b or {}).get('message', '')[:600]}"]
    if failed_steps:
        return problems
    # A restart scenario reads the thread afterwards; nothing streamed live.
    # A turn neither server ended in time (a change that lets it run on) has no live value.
    live = None if inspected else [original["steps"][live_step].get("value"), rust["steps"][live_step].get("value")]
    if live is None or live == [None, None]:
        pass
    elif live[0] is None or live[1] is None:
        problems["live"] = [f"run settled: original {live[0] is not None} rust {live[1] is not None}"]
    else:
        for reply in ("respondReply", "interruptReply", "changeReply", "steerReply"):
            outcomes = [None if side.get(reply) is None else sorted(side[reply]) for side in live]
            if outcomes[0] != outcomes[1]:
                problems[reply] = [f"original {live[0].get(reply)}", f"rust     {live[1].get(reply)}"]
        if scenario == "claude missing":
            try:
                summaries = [missing_claude_startup(live[0], reference=True),
                             missing_claude_startup(live[1], reference=False)]
            except ValueError as error:
                problems["startup"] = [str(error)]
                summaries = [live_summary(side, startup=True) for side in live]
        else:
            summaries = [live_summary(side) for side in live]
        if summaries[0] != summaries[1]:
            check = "live"
            if scenario == "claude steer then stop" and steer_cancellation_race(*summaries):
                check = "live steer cancellation order"
            problems[check] = [f"original {summaries[0]}", f"rust     {summaries[1]}"]
        # Each record's own transitions, whatever order the servers' batches put them in.
        contents = [live_content(side) for side in live]
        if contents[0] != contents[1]:
            problems["live content"] = [f"{key}: original {contents[0].get(key)} rust {contents[1].get(key)}"
                                        for key in sorted(set(contents[0]) | set(contents[1]))
                                        if contents[0].get(key) != contents[1].get(key)]
        # The kinds of item a client applies, whatever their order and grouping.
        kinds = [sorted(set(summary)) for summary in summaries]
        if kinds[0] != kinds[1]:
            problems["live kinds"] = [f"original only {sorted(set(kinds[0]) - set(kinds[1]))}",
                                      f"rust only     {sorted(set(kinds[1]) - set(kinds[0]))}"]
    shapes = compare_thread(original["steps"]["orchestration.subscribeThread"]["value"],
                            rust["steps"]["orchestration.subscribeThread"]["value"])
    if shapes:
        problems["shape"] = shapes
    fetched = [side["steps"].get("orchestration.getTurnItem (omitted output)", {}).get("value")
               for side in (original, rust)]
    if fetched[0] != fetched[1]:
        problems["omitted output"] = [f"original {fetched[0]}", f"rust     {fetched[1]}"]
    rendered = [rendered_turn(side["steps"]["orchestration.getThreadProjection"]["value"])
                for side in (original, rust)]
    for key in rendered[0]:
        if rendered[0][key] != rendered[1][key]:
            problems[key] = [f"original {rendered[0][key]}", f"rust     {rendered[1][key]}"]
    # A fork of the thread, and the thread after the fork merged back (`fork` scenarios).
    for part in ("fork", "merged", "child"):
        if part in original or part in rust:
            if part not in original or part not in rust:
                problems[part] = [f"read by original {part in original} rust {part in rust}"]
                continue
            for key, lines in compare_turn(original[part], rust[part]).items():
                problems[f"{part} {key}"] = lines
    return problems


def mcp_record_tool(line):
    """Return the tool or protocol method named by one normalized MCP record."""
    try:
        request = json.loads(line).get("request", {})
    except (TypeError, ValueError):
        return "<non-json>"
    return request.get("tool") or request.get("method") or "<unknown>"


def mcp_line(value, limit=1900):
    """Compact one MCP record for the CI log while keeping the prefix readable."""
    if value is None:
        text = "<missing>"
    else:
        try:
            text = json.dumps(json.loads(value), sort_keys=True, separators=(",", ":"))
        except (TypeError, ValueError):
            text = str(value)
    return text if len(text) <= limit else text[:limit - 3] + "..."


def mcp_diff_lines(original, rust, truncate=True):
    """Pair only differing normalized MCP records, including length mismatches."""
    lines = []
    if len(original) != len(rust):
        lines.append(f"answer-list counts: original {len(original)} rust {len(rust)}")
    for index in range(max(len(original), len(rust))):
        a = original[index] if index < len(original) else None
        b = rust[index] if index < len(rust) else None
        if a == b:
            continue
        tool = mcp_record_tool(a if a is not None else b)
        compact = mcp_line if truncate else lambda value: mcp_line(value, limit=10**9)
        lines.append(f"[{index}] {tool} original {compact(a)}")
        lines.append(f"[{index}] {tool} rust     {compact(b)}")
    return lines


def print_mcp_diagnostics(outcomes, fake_hosts, stderr_paths):
    """Print compact MCP differences and save complete diagnostics for CI artifacts."""
    normalized = comparable_mcp(outcomes["original"].get("mcp", []), outcomes["rust"].get("mcp", []))
    differences = mcp_diff_lines(*normalized)
    print("agent mcp differing records:")
    for line in differences:
        print(f"  {line}")
    artifact = Path(os.environ.get("PARITY_DIAGNOSTICS_PATH", "agent-mcp-diff.txt"))
    artifact.parent.mkdir(parents=True, exist_ok=True)
    full = ["agent mcp normalized diff", *mcp_diff_lines(*normalized, truncate=False)]
    for name in ("original", "rust"):
        hosts = fake_hosts.get(name, {})
        for provider in ("github", "linear"):
            requests = hosts.get(provider) or []
            full.append(f"{name} fake {provider} request log ({len(requests)} requests):")
            full.extend(f"  {request}" for request in requests)
        path = stderr_paths.get(name)
        tail = "<missing>"
        if path is not None and Path(path).exists():
            tail = Path(path).read_text(errors="replace")[-4000:] or "<empty>"
        full.extend([f"{name} server stderr tail:", tail])
    artifact.write_text("\n".join(full) + "\n")
    print(f"agent mcp diagnostics: {artifact}")


# Seconds the seeded thread checks take on shard 1, for balancing shards (measured in CI).
THREAD_CHECKS_COST = 30

# Seconds each scenario took in CI on main, which waits out the restart timers in real time
# (scripts/thread_shard_durations.py regenerates the file from parity runs).
MEASURED_COSTS = json.loads((ROOT / "scripts/client_thread_parity_durations.json").read_text())["seconds"]


def estimated_cost(scenario, real_time=False):
    """Rough seconds a scenario takes on both servers, for one no CI run has measured yet."""
    restart = scenario.get("restart")
    if not restart:
        return 9
    if restart.get("restoreCli"):
        # The reference retries the continuation after a hard-coded 60 s, unless the clock is
        # moved on.
        return 150 if real_time else 15
    # A live subscription waits for the watcher to see the stop; real time adds the 8 s floor on
    # each server.
    return (25 if restart.get("live") else 11) + (16 if real_time else 0)


def real_time_extra(scenario):
    """The seconds of fixed waits a real-time run adds over a faketime one."""
    return estimated_cost(scenario, True) - estimated_cost(scenario, False)


def _calibration():
    """How much longer than estimated measured scenarios run, for scenarios not measured yet."""
    ratios = sorted(MEASURED_COSTS[s["name"]] / estimated_cost(s, True)
                    for s in PROVIDER_SCENARIOS if s["name"] in MEASURED_COSTS)
    return ratios[len(ratios) // 2] if ratios else 1


def scenario_cost(scenario, real_time=False):
    """Seconds a scenario takes on both servers in CI, for balancing shards: as measured on
    main (real time), less the fixed waits faketime skips on a pull request."""
    measured = MEASURED_COSTS.get(scenario["name"])
    if measured is None:
        return estimated_cost(scenario, real_time) * CALIBRATION
    if real_time:
        return measured
    return max(measured - real_time_extra(scenario), estimated_cost(scenario))


CALIBRATION = _calibration()


def shard_scenarios(index, count, real_time=False):
    """The provider scenarios of shard `index` (from 1) of `count`, balanced by scenario_cost.

    Shard 1 also runs the seeded thread checks, so it starts with their cost."""
    loads = [[THREAD_CHECKS_COST if n == 0 else 0, n, []] for n in range(count)]
    cost = lambda scenario: scenario_cost(scenario, real_time)
    for scenario in sorted(PROVIDER_SCENARIOS, key=cost, reverse=True):
        lightest = min(loads, key=lambda load: (load[0], load[1]))
        lightest[0] += cost(scenario)
        lightest[2].append(scenario["name"])
    return set(loads[index - 1][2])


def scenario_env(temporary, name, root, scenario, drivers, *, reference_root=None):
    """The environment a scenario's server runs in, with its fake CLIs: (env, fake bin, log)."""
    if scenario.get("registryAgent"):
        seed_registry_agent(root)
    hidden = path_without(PROVIDER_CLIS | RELAY_TOOLS, temporary / "bin")
    login_shell = {}
    if scenario.get("install") == "login-shell":
        # The CLI is in the server's ~/.local/bin, which only its login shell's
        # profile puts on PATH, as for a server a service manager starts.
        fake_bin = root / ".local/bin"
        write_fake_clis(fake_bin, drivers)
        fake_bin.mkdir(parents=True, exist_ok=True)
        (root / ".profile").write_text('PATH="$HOME/.local/bin:$PATH"\nexport PATH\n')
        path = hidden
        login_shell = {"FAKE_PROVIDER_LAUNCH_PATH": "1"}
    else:
        # Each server has its own fake CLIs, which a restart scenario may remove.
        fake_bin = temporary / f"{name}-fake-bin"
        write_fake_clis(fake_bin, drivers)
        if scenario.get("textProvider"):
            write_text_provider(fake_bin, scenario["textProvider"])
        path = os.pathsep.join([str(fake_bin), hidden])
    log = temporary / f"{name}-provider.log"
    env = {**GIT_ISOLATION, **HOST_FAKES, "PATH": path, "FAKE_PROVIDER_CLI": str(FIXTURES / "fake_cli.py"),
           "FAKE_PROVIDER_LOG": str(log), **login_shell,
           "FAKE_STATUS_CLI": str(FIXTURES / "status_cli.py"), "FAKE_GROK_STATUS": str(fake_bin / "grok.status.json"),
           "FAKE_PI_STATUS": str(fake_bin / "pi.status.json"),
           "FAKE_AGY_STATUS": str(fake_bin / "agy.status.json"),
           "FAKE_KIRO_STATUS": str(fake_bin / "kiro-cli.status.json"),
           "FAKE_FX_STATUS": str(fake_bin / "fx.status.json"),
           "FAKE_MUSE_STATUS": str(fake_bin / "muse.status.json"),
           # "titleAfterTurn": the title CLI answers once the driver saw the turn settle.
           **({"FAKE_TITLE_GATE": str(log) + ".turn-settled"} if scenario.get("titleAfterTurn") else {}),
           "FAKE_PROVIDER_SCENARIO": str(FIXTURES / (scenario["scenario"] or "codex_turn.json"))}
    # The reference SDK writes its version into process.env on import. Other
    # drivers can race Claude discovery, so give both hosts the same initial
    # state. Claude launches still exercise each adapter's own SDK pin.
    if reference_root is not None and "claude" not in drivers:
        sdk_manifest = Path(reference_root) / "apps/server/package.json"
        env["CLAUDE_AGENT_SDK_VERSION"] = json.loads(sdk_manifest.read_text())[
            "dependencies"]["@anthropic-ai/claude-agent-sdk"]
    if scenario.get("remoteWorktree"):
        fixture = json.loads(Path(env["FAKE_PROVIDER_SCENARIO"]).read_text())
        for step in fixture["variants"][0]["steps"]:
            if step.get("mcp", {}).get("tool") == "delegate_task":
                step["mcp"]["arguments"]["isolation"] = "worktree"
        path = temporary / f"{name}-remote-worktree.json"
        path.write_text(json.dumps(fixture))
        env["FAKE_PROVIDER_SCENARIO"] = str(path)
    return env, fake_bin, log


def scenario_drivers(scenario):
    if scenario["scenario"] is None:
        return set()
    # A follow-up on another provider needs that provider's CLI too.
    switched = scenario.get("followUpModel") or {}
    switched = [m.get("instanceId") for m in (switched if isinstance(switched, list) else [switched])]
    return {TURN_CLIS[instance] for instance in {scenario["instance"], *switched} if instance}


# Every unexpected result's label, so a run that fails says why at its end.
UNEXPECTED = []


def provider_turns(args, credentials):
    """Run each provider scenario on both servers; the number of unexpected results."""
    xfail = json.loads((ROOT / "scripts/client_thread_parity_xfail.json").read_text())
    failures = 0
    shard = shard_scenarios(*args.shard, args.real_time) if args.shard else None
    for scenario in PROVIDER_SCENARIOS:
        if args.scenario and scenario["name"] not in args.scenario:
            continue
        if shard is not None and scenario["name"] not in shard:
            continue
        started = time.monotonic()
        outcomes = {}
        # T3_PARITY_KEEP=1 keeps each scenario's server homes (logs, fake CLI logs) to debug it.
        keep = bool(os.environ.get("T3_PARITY_KEEP"))
        with tempfile.TemporaryDirectory(delete=not keep) as temporary, contextlib.ExitStack() as stack:
            temporary = Path(temporary)
            if keep:
                print(f"keeping {scenario['name']} in {temporary}", flush=True)
            drivers = scenario_drivers(scenario)
            fake_hosts, stderr_paths = {}, {}
            for name, command in (("original", shlex.split(args.original_command)),
                                  ("rust", shlex.split(args.rust_command))):
                root = temporary / name
                env, fake_bin, log = scenario_env(temporary, name, root, scenario, drivers,
                                                  reference_root=args.reference_root)
                if scenario["name"] == "codex thread tools":
                    from github_provider_parity import github_fixture
                    from linear_provider_parity import linear_fixture
                    github, github_env = github_fixture(stack, temporary / f"{name}-gh")
                    linear = linear_fixture(stack)
                    fake_hosts[name] = {"github": github.requests, "linear": linear.requests}
                    env.update(github_env, T3CODE_LINEAR_API_URL=f"http://127.0.0.1:{linear.server_port}/graphql",
                               GIT_ALLOW_PROTOCOL="file")
                stderr_path = temporary / f"{name}-server.stderr"
                stderr_paths[name] = stderr_path
                if "restart" in scenario:
                    outcomes[name] = restart_turn(args, command, root, credentials, env,
                                                  temporary / f"{name}-checkouts", fake_bin, scenario,
                                                  follow_up=scenario["restart"].get("followUp"))
                    outcomes[name]["launches"] = turn_launches(log)
                else:
                    url, cookie = managed_server(stack, command, root, *credentials, env=env,
                                                 stderr_path=stderr_path)
                    if scenario.get("awaitStatus"):
                        # A delegated task's target must be a checked, installed provider.
                        provider_status(url, cookie, scenario["instance"], temporary)
                    peer = None
                    if "peer" in scenario:
                        # A linked environment the turn delegates to, linked with full access.
                        peer = RemoteTaskPeer(**scenario["peer"])
                        stack.callback(peer.close)
                        rpc(url, cookie, "server.updateSettings", {"patch": {"linkedEnvironmentsEnabled": True}})
                        rpc(url, cookie, "peerLinks.link", {"url": peer.url, "pairingCode": "fixture-code",
                                                            "access": "full-access"})
                    seeded = seed_turn(url, cookie, temporary / f"{name}-checkouts", scenario)
                    if scenario.get("statusBeforeTurn"):
                        # The turn reads the instance's checked status (its model catalog), so
                        # both servers send it once the check the seed's settings started ended.
                        provider_status(url, cookie, scenario["instance"], temporary)
                    if scenario.get("titleAfterTurn"):
                        seeded["settledFile"] = str(log) + ".turn-settled"
                    outcomes[name] = run_client(args, url, cookie, seeded)
                    if scenario.get("uploads"):
                        # Claude's attachment budget counts the prompt's bytes, whose attachment
                        # paths hold each server's home: count them as if both homes were "<home>".
                        without_home(outcomes[name], len(str(root)) - len("<home>/<server>"),
                                     len(scenario["uploads"]))
                    if scenario.get("fork"):
                        outcomes[name].update(fork_turn(args, url, cookie, scenario["fork"]))
                    if scenario.get("children"):
                        outcomes[name].update(child_threads(args, url, cookie))
                    if scenario.get("followUp"):
                        outcomes[name]["steps"].update(follow_up_turn(args, url, cookie, scenario["followUp"],
                                                                      scenario.get("followUpModel")))
                    if scenario.get("title"):
                        outcomes[name]["title"] = title_outcome(url, cookie, scenario, log, temporary)
                    if scenario.get("status"):
                        outcomes[name]["status"] = provider_status(url, cookie, scenario["instance"], temporary)
                    if peer is not None:
                        outcomes[name]["peer"] = peer_calls(peer, url)
                outcomes[name]["appServers"] = turn_app_servers(log)
                if args.dump:
                    launch_log = Path(str(log) + ".launch")
                    outcomes[name]["allLaunches"] = launch_log.read_text().splitlines() if launch_log.exists() else []
                outcomes[name]["cli"] = cli_approvals(log)
                outcomes[name]["launch"] = cli_launch(log, temporary)
                if scenario.get("uploads") or scenario.get("comparePrompt"):
                    outcomes[name]["inputs"] = turn_inputs(log, temporary)
                outcomes[name]["steers"] = turn_inputs(log, temporary, steers=True)
                outcomes[name]["mcp"] = agent_mcp(log, temporary)
        if args.dump:
            for name, outcome in outcomes.items():
                slug = scenario["name"].replace(" ", "-")
                (args.dump / f"turn-{slug}-{name}.json").write_text(json.dumps(outcome, indent=2, sort_keys=True))
        problems = compare_turn(outcomes["original"], outcomes["rust"], scenario["name"])
        if "agent mcp" in problems:
            print_mcp_diagnostics(outcomes, fake_hosts, stderr_paths)
        expected = set(xfail.get(scenario["name"], {}))
        for check in sorted(set(problems) | expected):
            label = f"{scenario['name']}: {check}"
            if check in problems and check in expected:
                print(f"XFAIL {label}: {xfail[scenario['name']][check]}")
            elif check in problems:
                failures += 1
                UNEXPECTED.append(f"FAIL {label}")
                print(f"FAIL {label}")
                for problem in problems[check][:40]:
                    print(f"  {problem}")
            elif xfail[scenario["name"]][check].startswith(RACY):
                # A race either server can win: matching is no news.
                print(f"RACY {label}: matched this time")
            else:
                failures += 1
                UNEXPECTED.append(f"XPASS {label}")
                print(f"XPASS {label}: remove it from client_thread_parity_xfail.json")
        if not problems:
            print(f"PASS {scenario['name']}")
        print(f"  ({scenario['name']}: {time.monotonic() - started:.0f} s)", flush=True)
    return failures


def thread_checks(args, credentials, temporary):
    """The seeded thread's checks; the number that failed."""
    outcomes, roots = {}, {}
    with contextlib.ExitStack() as stack:
        os.environ["PATH"] = path_without(PROVIDER_CLIS | RELAY_TOOLS, Path(temporary) / "bin")
        # Rust runs its provider command for a turn; one that fails ends the turn as the
        # reference's does without a provider CLI.
        commands = {"original": shlex.split(args.original_command),
                    "rust": shlex.split(args.rust_command) + ["--provider-command", "false"]}
        for name, command in commands.items():
            root = Path(temporary) / name
            url, cookie = managed_server(stack, command, root, *credentials, env={**GIT_ISOLATION, **HOST_FAKES})
            seeded = seed(url, cookie, Path(temporary) / f"{name}-checkouts")
            roots[name] = Path(temporary) / f"{name}-checkouts"
            # The seeded turn ends as it starts; read the thread once it has.
            wait_for(url, cookie, lambda p: bool(p.get("runs")) and not any(
                r.get("status") in ACTIVE_RUN for r in p["runs"]), 30)
            quiet(root, url, cookie)
            outcomes[name] = run_client(args, url, cookie, seeded)
    if args.dump:
        args.dump.mkdir(parents=True, exist_ok=True)
        for name, outcome in outcomes.items():
            (args.dump / f"{name}.json").write_text(json.dumps(outcome, indent=2, sort_keys=True))
    failures = total = 0
    names = sorted(set(outcomes["original"]["steps"]) | set(outcomes["rust"]["steps"]))
    for name in names:
        total += 1
        original = outcomes["original"]["steps"].get(name)
        rust = outcomes["rust"]["steps"].get(name)
        problems = []
        if original is None or rust is None:
            problems.append("missing on one server")
        elif original["outcome"] != rust["outcome"] or original.get("tag") != rust.get("tag"):
            problems.append(f"outcome {original['outcome']} {original.get('tag', '')} != "
                            f"{rust['outcome']} {rust.get('tag', '')}: {rust.get('message', '')[:600]}")
        elif name.startswith("orchestration.subscribeThread") and original["outcome"] == "reply":
            problems = compare_thread(original["value"], rust["value"])
        else:
            left, right = shape(original.get("value")), shape(rust.get("value"))
            for key in sorted(set(left) | set(right)):
                if left.get(key) != right.get(key):
                    problems.append(f"{key}: original {sorted(left.get(key, []))} rust {sorted(right.get(key, []))}")
            if not problems:
                comparable = [stable(original.get("value", original.get("error")), roots["original"]),
                              stable(rust.get("value", rust.get("error")), roots["rust"])]
                if comparable[0] != comparable[1]:
                    problems.append("values differ:\n    original " + json.dumps(comparable[0], sort_keys=True)[:3000]
                                    + "\n    rust     " + json.dumps(comparable[1], sort_keys=True)[:3000])
        if problems:
            failures += 1
            UNEXPECTED.append(f"FAIL {name}")
            print(f"FAIL {name}")
            for problem in problems[:40]:
                print(f"  {problem}")
        else:
            print(f"PASS {name}: {rust['outcome']} {rust.get('tag', '')}")
    print(f"{total - failures}/{total} client thread checks matched")
    return failures


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--original-command", required=True)
    parser.add_argument("--rust-command", required=True)
    parser.add_argument("--reference-root", required=True,
                        help="checkout of the pinned upstream with dependencies installed")
    parser.add_argument("--node", default="node")
    parser.add_argument("--reply-ms", type=int, default=8000)
    parser.add_argument("--dump", type=Path, help="write each server's decoded results here")
    parser.add_argument("--scenario", action="append", help="run only this provider scenario (repeatable)")
    parser.add_argument("--skip-thread-checks", action="store_true", help="run only the provider scenarios")
    parser.add_argument("--shard", type=lambda text: tuple(int(n) for n in text.split("/")), metavar="I/N",
                        help="run provider scenario shard I of N (from 1); the thread checks run on shard 1 only")
    parser.add_argument("--list-shard", action="store_true", help="print the --shard's scenarios and exit")
    parser.add_argument("--faketime-lib", type=Path,
                        help="libfaketime shared object: move restarted servers' clocks on to a retry due later")
    parser.add_argument("--real-time", action="store_true",
                        help="wait out the reference's continuation retry, and give each restarted server at "
                             "least 8 s to continue anything late")
    args = parser.parse_args()
    if args.shard and not 1 <= args.shard[0] <= args.shard[1]:
        parser.error("--shard must be I/N with 1 <= I <= N")
    if args.list_shard:
        if not args.shard:
            parser.error("--list-shard needs --shard")
        print("\n".join(sorted(shard_scenarios(*args.shard, args.real_time))))
        return 0
    credentials = secrets.token_urlsafe(32), secrets.token_bytes(32)
    if args.dump:
        args.dump.mkdir(parents=True, exist_ok=True)
    failures = 0
    with tempfile.TemporaryDirectory() as temporary:
        GIT_ISOLATION.update(isolated_git_env(Path(temporary) / "git"))
        HOST_FAKES["T3CODE_BITBUCKET_API_BASE_URL"] = fake_bitbucket()
        if not args.skip_thread_checks and (not args.shard or args.shard[0] == 1):
            failures += thread_checks(args, credentials, Path(temporary) / "thread")
        failures += provider_turns(args, credentials)
    if failures:
        print(f"{failures} unexpected result(s):", *(f"  {label}" for label in UNEXPECTED), sep="\n")
    return int(failures != 0)


if __name__ == "__main__":
    raise SystemExit(main())
