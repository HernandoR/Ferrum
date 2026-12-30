#!/usr/bin/env python3
"""Compare in-app sign-in (`provider.auth.*`) for Claude Code and Codex on both servers.

Each server gets fake `claude` and `codex` executables in its home and instances that run them
(`binaryPath`). The fake `claude` answers `auth login|status|logout` as the CLI does: it prints the
claude.ai code page link, opens the localhost link through `$BROWSER`, and reads the pasted code.
The fake `codex` answers `app-server`'s `account/*` methods; a ChatGPT login completes when the
suite writes `complete` in the fake's folder. Neither reaches the network.

Every scenario opens `provider.auth.subscribe`, then drives the flow the way the client runtime
does (`packages/client-runtime/src/state/server.ts`), and compares the replies and the streamed
states. Flow ids, expiry times and the fakes' folder are masked; repeated identical states are
folded into one.

With --reference-root, every streamed state and reply is also decoded with the reference's
`ProviderAuthState` and `ProviderSetupError` schemas (`packages/contracts/src/providerSetup.ts`),
which the client decodes them with. Without --original-command only the Rust server runs, and only
that schema check applies.
"""
import argparse
import contextlib
import json
import os
from pathlib import Path
import re
import secrets
import shlex
import subprocess
import tempfile
import time

from websockets.sync.client import connect

from parity_harness import encode, managed_server, recv_frame

FAKE_CLAUDE = r"""#!/bin/sh
state="$(cd "$(dirname "$0")" && pwd)"
case "$1 $2" in
"auth login")
  if [ -f "$state/print-first" ]; then
    echo 'https://claude.ai/oauth/authorize?code=true'
    sleep 0.25
  fi
  if [ "$BROWSER" != true ]; then
    "$BROWSER" 'https://claude.ai/oauth/authorize?redirect_uri=http%3A%2F%2Flocalhost%3A54545%2Fcallback'
  fi
  echo "Opening browser to sign in..."
  echo 'https://claude.ai/oauth/authorize?code=true&redirect_uri=https%3A%2F%2Fplatform.claude.com%2Foauth%2Fcode%2Fcallback'
  if [ -f "$state/local" ]; then
    while [ ! -f "$state/callback" ]; do sleep 0.05; done
  else
    printf 'Paste code here if prompted > '
    read -r code || exit 1
    [ "$code" = good-code ] || exit 1
  fi
  touch "$state/signed-in"
  ;;
"auth status")
  if [ -f "$state/signed-in" ]; then echo '{"loggedIn":true}'; else echo '{"loggedIn":false}'; exit 1; fi
  ;;
"auth logout") rm -f "$state/signed-in" ;;
*) exit 2 ;;
esac
"""

FAKE_CODEX = r"""#!/usr/bin/env python3
import json, os, sys, threading, time
if sys.argv[1:2] != ["app-server"]:
    sys.exit(2)
state = os.path.dirname(os.path.abspath(__file__))
out = threading.Lock()
def send(message):
    with out:
        sys.stdout.write(json.dumps(message) + "\n")
        sys.stdout.flush()
def path(name):
    return os.path.join(state, name)
def complete_later(login_id):
    while not os.path.exists(path("complete")):
        time.sleep(0.05)
    text = open(path("complete")).read()
    if text == "ok":
        open(path("signed-in"), "w").close()
        send({"method": "account/login/completed", "params": {"loginId": login_id, "success": True, "error": None}})
    else:
        send({"method": "account/login/completed", "params": {"loginId": login_id, "success": False, "error": text}})
for line in sys.stdin:
    message = json.loads(line)
    rid, method = message.get("id"), message.get("method")
    if rid is None:
        continue
    if method == "initialize":
        send({"id": rid, "result": {"userAgent": "codex_cli_rs/0.170.0", "codexHome": state, "platformFamily": "unix", "platformOs": "linux"}})
    elif method == "account/login/start":
        kind = message["params"]["type"]
        if kind == "chatgptDeviceCode":
            if os.path.exists(path("refuse-device-code")):
                send({"id": rid, "error": {"code": -32603, "message": "device code request failed with status 404"}})
                continue
            send({"id": rid, "result": {"type": "chatgptDeviceCode", "loginId": "device-1", "verificationUrl": "https://auth.openai.com/codex/device", "userCode": "ABCD-1234"}})
            threading.Thread(target=complete_later, args=("device-1",), daemon=True).start()
        elif kind == "chatgpt":
            send({"id": rid, "result": {"type": "chatgpt", "loginId": "browser-1", "authUrl": "https://auth.openai.com/oauth/authorize?client_id=x"}})
            threading.Thread(target=complete_later, args=("browser-1",), daemon=True).start()
        elif kind == "apiKey":
            if message["params"]["apiKey"] == "sk-good":
                open(path("signed-in"), "w").close()
                send({"id": rid, "result": {"type": "apiKey"}})
            else:
                send({"id": rid, "error": {"code": -32600, "message": "invalid key"}})
    elif method == "account/read":
        account = {"type": "chatgpt", "email": "a@example.com", "planType": "plus"} if os.path.exists(path("signed-in")) else None
        send({"id": rid, "result": {"account": account, "requiresOpenaiAuth": True}})
    elif method == "account/logout":
        if os.path.exists(path("signed-in")):
            os.remove(path("signed-in"))
        send({"id": rid, "result": {}})
    elif method == "account/login/cancel":
        send({"id": rid, "result": {"status": "canceled"}})
    else:
        send({"id": rid, "error": {"code": -32601, "message": "unsupported in this fake"}})
"""

UUID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")
ISO = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?Z")


class Client:
    """One socket: requests answered in turn, and the auth subscription's states kept aside."""

    def __init__(self, url, cookie):
        self.ws = connect(url.replace("http", "ws", 1) + "/ws?orchestrationProtocol=2",
                          additional_headers={"Cookie": cookie}, proxy=None, compression=None)
        self.states = []
        self.ended = None
        self.next_id = 0

    def close(self):
        self.ws.close()

    def _read(self, timeout):
        frame = json.loads(recv_frame(self.ws, timeout=timeout))
        if frame.get("_tag") == "Chunk" and frame.get("requestId") == "sub":
            self.states.extend(frame["values"])
            self.ws.send(encode({"_tag": "Ack", "requestId": "sub"}).decode())
            return None
        if frame.get("_tag") == "Exit" and frame.get("requestId") == "sub":
            self.ended = frame["exit"]
            return None
        return frame

    def subscribe(self, instance_id):
        self.send("sub", "provider.auth.subscribe", {"instanceId": instance_id})
        self.wait(lambda state: True)

    def send(self, rid, tag, payload):
        self.ws.send(encode({"_tag": "Request", "id": rid, "tag": tag, "payload": payload, "headers": []}).decode())

    def call(self, tag, payload, timeout=30):
        self.next_id += 1
        rid = f"call-{self.next_id}"
        self.send(rid, tag, payload)
        deadline = time.monotonic() + timeout
        while True:
            frame = self._read(max(0.01, deadline - time.monotonic()))
            if frame is not None and frame.get("requestId") == rid:
                return frame["exit"]

    def wait(self, predicate, timeout=30):
        """Read until a streamed state matches; returns it."""
        deadline = time.monotonic() + timeout
        seen = 0
        while True:
            for state in self.states[seen:]:
                if predicate(state):
                    return state
            seen = len(self.states)
            if time.monotonic() > deadline:
                raise TimeoutError(f"no matching state in {self.states[-3:]}")
            self._read(max(0.01, deadline - time.monotonic()))

    def phase(self, phase, timeout=30):
        return self.wait(lambda state: state.get("phase") == phase, timeout)


def claude_paste(client, fake):
    client.subscribe("claudeAgent")
    started = client.call("provider.auth.start", {"instanceId": "claudeAgent"})
    flow = started["value"]["flowId"]
    client.phase("waiting")
    complete = lambda code: {"instanceId": "claudeAgent", "flowId": flow, "callbackUrl": code}
    replies = [started,
               client.call("provider.auth.complete", complete("two words")),
               client.call("provider.auth.complete", complete(" good-code "))]
    client.phase("succeeded")
    replies.append(client.call("provider.auth.complete", complete("good-code")))
    replies.append(client.call("provider.auth.logout", {"instanceId": "claudeAgent"}))
    return replies


def claude_local(client, fake):
    (fake / "local").write_text("")
    client.subscribe("claudeAgent")
    started = client.call("provider.auth.start",
                          {"instanceId": "claudeAgent", "methodId": "console", "callbackMode": "server"})
    client.phase("waiting")
    refused = client.call("provider.auth.complete",
                          {"instanceId": "claudeAgent", "flowId": started["value"]["flowId"], "callbackUrl": "c"})
    (fake / "callback").write_text("")
    client.phase("succeeded")
    return [started, refused]


def claude_delayed_browser(client, fake):
    # The CLI can print its code page before the browser helper records the
    # local callback. The server must wait for the helper and refuse a paste.
    (fake / "print-first").write_text("")
    return claude_local(client, fake)


def claude_cancel(client, fake):
    client.subscribe("claudeAgent")
    started = client.call("provider.auth.start", {"instanceId": "claudeAgent"})
    client.phase("waiting")
    flow = started["value"]["flowId"]
    return [started,
            client.call("provider.auth.cancel", {"instanceId": "claudeAgent", "flowId": flow}),
            client.call("provider.auth.cancel", {"instanceId": "claudeAgent", "flowId": flow})]


def codex_device_code(client, fake):
    client.subscribe("codex")
    started = client.call("provider.auth.start", {"instanceId": "codex"})
    client.phase("waiting")
    (fake / "complete").write_text("ok")
    client.phase("succeeded")
    return [started, client.call("provider.auth.logout", {"instanceId": "codex"})]


def codex_browser_refused(client, fake):
    client.subscribe("codex")
    started = client.call("provider.auth.start", {"instanceId": "codex", "callbackMode": "server"})
    client.phase("waiting")
    (fake / "complete").write_text("access_denied")
    client.phase("failed")
    return [started]


def codex_device_code_refused(client, fake):
    (fake / "refuse-device-code").write_text("")
    client.subscribe("codex")
    started = client.call("provider.auth.start", {"instanceId": "codex"})
    client.phase("failed")
    return [started]


def codex_api_key(client, fake):
    client.subscribe("codex")
    started = client.call("provider.auth.start", {"instanceId": "codex", "methodId": "apiKey"})
    client.phase("waiting")
    respond = lambda key: {"instanceId": "codex", "flowId": started["value"]["flowId"], "interactionId": "apiKey",
                           "response": {"type": "credentials", "values": {"apiKey": key}}}
    replies = [started, client.call("provider.auth.respond", respond("  ")),
               client.call("provider.auth.respond", respond("sk-bad"))]
    client.phase("failed")
    return replies


def codex_unsupported(client, fake):
    client.subscribe("codex")
    return [client.call("provider.auth.removeMethod", {"instanceId": "codex", "methodId": "apiKey"}),
            client.call("provider.auth.respond", {"instanceId": "codex", "flowId": "none", "interactionId": "x",
                                                  "response": {"type": "browser", "action": "accept"}})]


SCENARIOS = [claude_paste, claude_local, claude_delayed_browser, claude_cancel, codex_device_code,
             codex_browser_refused, codex_device_code_refused, codex_api_key, codex_unsupported]


def install_fakes(fake):
    fake.mkdir(parents=True)
    for name, body in (("claude", FAKE_CLAUDE), ("codex", FAKE_CODEX)):
        (fake / name).write_text(body)
        (fake / name).chmod(0o755)


def settings(fake):
    instance = lambda driver, binary: {"driver": driver, "enabled": True,
                                       "config": {"binaryPath": str(fake / binary)}}
    return {"enableProviderUpdateChecks": False,
            "providerInstances": {"claudeAgent": instance("claudeAgent", "claude"),
                                  "codex": instance("codex", "codex")}}


def run(command, root, credentials, scenario):
    """The scenario's replies and streamed states on one server."""
    fake = root / "fake"
    install_fakes(fake)
    # Seeded before the start: a settings change rebuilds the instances, and the reference
    # refuses sign-in calls until its rebuild is done.
    (root / "home/userdata").mkdir(parents=True)
    (root / "home/userdata/settings.json").write_text(json.dumps(settings(fake)))
    with contextlib.ExitStack() as stack:
        url, cookie = managed_server(stack, shlex.split(command), root / "home", *credentials)
        client = Client(url, cookie)
        stack.callback(client.close)
        try:
            replies = scenario(client, fake)
        except TimeoutError as error:
            raise RuntimeError(f"{scenario.__name__} timed out on {command}; states so far: {client.states}") from error
        states = list(client.states)
    return {"replies": replies, "states": states}


def masked(value, fake):
    text = json.dumps(value, sort_keys=True).replace(str(fake), "<fake>")
    text = UUID.sub("<uuid>", text)
    return json.loads(ISO.sub("<time>", text))


def folded(states):
    """Consecutive identical states as one: when a server republishes an unchanged state is timing."""
    out = []
    for state in states:
        if not out or out[-1] != state:
            out.append(state)
    return out


def decode_with_reference(reference_root, node, transcripts):
    program = """
import {createRequire} from "node:module";
import {pathToFileURL} from "node:url";
import path from "node:path";
import fs from "node:fs";
const root=process.argv[1];
const require=createRequire(path.join(root,"apps/server/package.json"));
const Schema=await import(pathToFileURL(require.resolve("effect/Schema")));
const contracts=await import(pathToFileURL(path.join(root,"packages/contracts/src/providerSetup.ts")));
const SetupError=Schema.Struct({_tag:Schema.Literal("ProviderSetupError"),instanceId:Schema.String,
  operation:Schema.String,detail:Schema.String});
let failures=0;
for (const [label,kind,value] of JSON.parse(fs.readFileSync(0,"utf8"))) {
  try {
    Schema.decodeUnknownSync(kind==="state"?contracts.ProviderAuthState:SetupError)(value,{onExcessProperty:"error"});
  } catch (error) { failures++; console.log(`SCHEMA ${label}: ${error.message}\\n  ${JSON.stringify(value)}`); }
}
process.exit(failures?1:0);
"""
    samples = []
    for label, transcript in transcripts:
        for state in transcript["states"]:
            samples.append([label, "state", state])
        for reply in transcript["replies"]:
            if reply["_tag"] == "Success":
                samples.append([label, "state", reply["value"]])
            else:
                for cause in reply["cause"]:
                    samples.append([label, "error", cause["error"]])
    # parity-env: Node reading the reference's contracts, not a T3 server
    return subprocess.run([node, "--input-type=module", "-e", program, str(Path(reference_root).resolve())],
                          input=encode(samples)).returncode == 0


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--original-command")
    parser.add_argument("--rust-command", required=True)
    parser.add_argument("--reference-root", type=Path)
    parser.add_argument("--node", default="node")
    parser.add_argument("--scenario", action="append", help="run only these scenarios")
    args = parser.parse_args()
    scenarios = [s for s in SCENARIOS if not args.scenario or s.__name__ in args.scenario]
    credentials = secrets.token_urlsafe(32), secrets.token_bytes(32)
    servers = [("rust", args.rust_command)]
    if args.original_command:
        servers.insert(0, ("original", args.original_command))
    failures, transcripts = 0, []
    with tempfile.TemporaryDirectory() as temporary:
        for scenario in scenarios:
            results = []
            for name, command in servers:
                root = Path(temporary) / f"{scenario.__name__}-{name}"
                result = run(command, root, credentials, scenario)
                transcripts.append((f"{scenario.__name__} ({name})", result))
                results.append({"replies": masked(result["replies"], root / "fake"),
                                "states": folded(masked(result["states"], root / "fake"))})
            if len(results) == 2 and results[0] != results[1]:
                failures += 1
                print(f"FAIL {scenario.__name__}")
                for key in ("replies", "states"):
                    if results[0][key] != results[1][key]:
                        print(f"  original {key}: {json.dumps(results[0][key])}")
                        print(f"  rust     {key}: {json.dumps(results[1][key])}")
            else:
                print(f"PASS {scenario.__name__}")
    if args.reference_root and not decode_with_reference(args.reference_root, args.node, transcripts):
        failures += 1
    print(f"{len(scenarios) - min(failures, len(scenarios))}/{len(scenarios)} sign-in scenarios matched")
    return int(failures != 0)


if __name__ == "__main__":
    raise SystemExit(main())
