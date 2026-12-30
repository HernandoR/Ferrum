#!/usr/bin/env python3
"""Compare new T3 Code v0.1.16 server features across the reference and Rust servers.

Covers:
- New v0.1.16 server capabilities (`sessionKeyPairing`, `textGeneratorUpdates`,
  `scheduledTaskGateScripts`, `voicePcm16`, `threadGroups`, `runScopedThreadWait`)
  and direct 2 GiB `fileAttachments.maxUploadBytes`.
- Thread groups (`threadGroupsEnabled`, `thread.group.set` + `expectedGroup`
  conflict refusal, `t3_thread_group` listing gate + group/ungroup/conflict,
  `group` presence on `t3_thread_list` and `t3_thread_read`).
- `t3_thread_force_stop` for external MCP clients (listing + refusals on missing
  and idle threads).
- Session-key-bound pairing tokens (`bindToSessionKey` on `/api/auth/pairing-token`
  with DPoP key mismatch/match) and `credentialFailureReason: "session_revoked"`.
- Settings `textGenerators.update` (updates existing generator, skips missing).
- Scheduled task `gateScript` persistence/update/clear and trimmed
  `list_scheduled_tasks` (`prompt` omitted in list view, included by id).
- Direct large file attachment upload URL (> 50 MiB allowed up to 2 GiB, > 2 GiB rejected).
- Voice status v0.1.16 flags (`supportsStreamPcm16`, `supportsConcurrentPreparation`).
- MCP v0.1.16 payload trims and bounds (`t3_thread_wait` 1..=45_000 validation,
  `t3_thread_read` compact output and default `runLimit: 1`, `t3_workflow` list
  pagination `limit`/`before`/`more`).
- Managed policy `limits.linkedEnvironments: false` disabling linked environments.
"""
import argparse
import base64
from contextlib import ExitStack
import hashlib
import json
from pathlib import Path
import re
import secrets
import shlex
from tempfile import TemporaryDirectory
import time
import uuid
from urllib.parse import parse_qs, urlencode, urlsplit

from cryptography.hazmat.primitives.asymmetric import ec

from client_initial_sync_parity import rpc, socket as ws_socket
from parity_harness import TRACE, encode, http, managed_server, recv_frame, server_env
from relay_parity import b64 as base64url, token as signed_jwt


def rpc_exit(url, cookie, tag, payload):
    """Send one WS RPC request and return the raw Exit envelope (Success or Failure)."""
    with ws_socket(url, cookie) as ws:
        ws.send(
            encode({"_tag": "Request", "id": "req", "tag": tag, "payload": payload, "headers": []}).decode()
        )
        while True:
            frame = json.loads(recv_frame(ws, timeout=20))
            if frame.get("_tag") == "Exit":
                return frame["exit"]


def make_dpop_signer():
    """Return `(jwk, proof(url, method, path, access_token=None))` for ES256 DPoP."""
    private = ec.generate_private_key(ec.SECP256R1())
    numbers = private.public_key().public_numbers()
    jwk = {
        "crv": "P-256",
        "kty": "EC",
        "x": base64url(numbers.x.to_bytes(32, "big")),
        "y": base64url(numbers.y.to_bytes(32, "big")),
    }

    def proof(url, method, path, access_token=None):
        claims = {
            "htm": method,
            "htu": f"{url}{path}",
            "iat": int(time.time()),
            "jti": str(uuid.uuid4()),
        }
        if access_token is not None:
            claims["ath"] = base64url(hashlib.sha256(access_token.encode()).digest())
        return signed_jwt(private, {"alg": "ES256", "typ": "dpop+jwt", "jwk": jwk}, claims)

    return jwk, proof


def stable(value, root):
    """Mask volatile timestamps, environment IDs, ports, and temporary roots."""
    text = json.dumps(value, sort_keys=True)
    text = text.replace(str(root), "<home>")
    text = re.sub(r"\d{4}-\d\d-\d\dT[0-9:.]+Z", "<time>", text)
    text = re.sub(r"http://127\.0\.0\.1:\d+", "http://127.0.0.1:<port>", text)
    text = re.sub(r"t3-thread://v2/[^/\"]+/", "t3-thread://v2/<env>/", text)
    text = re.sub(r"/threads/[0-9a-f-]{36}/", "/threads/<env>/", text)
    text = re.sub(r"attachment:[0-9a-f-]{36}", "attachment:<uuid>", text)
    text = re.sub(r"token=[A-Za-z0-9_-]+", "token=<token>", text)
    text = re.sub(r'"sequence": \d+', '"sequence": "<n>"', text)
    return json.loads(text)


def mcp_session(url, cookie, access="full-access"):
    """Register an external OAuth MCP client and return `(call_tool, list_tools)`."""
    def post(path, data):
        status, _, body = http(
            url, "POST", path, encode(data), {"Cookie": cookie, "Content-Type": "application/json"}
        )
        assert status in (200, 201), (path, status, body)
        return json.loads(body)

    redirect = "http://localhost/callback"
    client = post("/oauth/mcp/register", {"client_name": "Parity0116", "redirect_uris": [redirect]})[
        "client_id"
    ]
    verifier = secrets.token_urlsafe(48)
    challenge = (
        base64.urlsafe_b64encode(hashlib.sha256(verifier.encode()).digest()).rstrip(b"=").decode()
    )
    params = {
        "client_id": client,
        "response_type": "code",
        "redirect_uri": redirect,
        "code_challenge_method": "S256",
        "code_challenge": challenge,
    }
    code = post("/api/auth/pairing-token", {})["credential"]
    decision = post(
        "/oauth/mcp/decision",
        {
            "authorization": params,
            "decision": {"_tag": "pairing-code", "access": access, "code": code},
        },
    )
    grant = parse_qs(urlsplit(decision["redirectTo"]).query)["code"][0]
    form = urlencode(
        {
            "grant_type": "authorization_code",
            "client_id": client,
            "code": grant,
            "code_verifier": verifier,
            "redirect_uri": redirect,
        }
    )
    status, _, response = http(
        url, "POST", "/oauth/mcp/token", form, {"content-type": "application/x-www-form-urlencoded"}
    )
    assert status == 200, (status, response)
    headers = {
        "authorization": "Bearer " + json.loads(response)["access_token"],
        "content-type": "application/json",
        "accept": "application/json, text/event-stream",
    }
    status, init_headers, _ = http(
        url,
        "POST",
        "/mcp",
        encode(
            {
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": {
                    "protocolVersion": "2025-06-18",
                    "capabilities": {},
                    "clientInfo": {"name": "Parity0116", "version": "1"},
                },
            }
        ),
        headers,
    )
    assert status == 200, status
    headers["mcp-session-id"] = init_headers["mcp-session-id"]

    def call_tool(name, arguments):
        status, _, body = http(
            url,
            "POST",
            "/mcp",
            encode(
                {
                    "jsonrpc": "2.0",
                    "id": 1,
                    "method": "tools/call",
                    "params": {"name": name, "arguments": arguments},
                }
            ),
            headers,
        )
        assert status == 200, (name, status, body)
        parsed = json.loads(body)
        if "result" in parsed:
            for part in parsed["result"].get("content", []):
                if part.get("type") == "text":
                    try:
                        part["text"] = json.loads(part["text"])
                    except ValueError:
                        pass
        return parsed

    def list_tools():
        status, _, body = http(
            url,
            "POST",
            "/mcp",
            encode({"jsonrpc": "2.0", "id": 1, "method": "tools/list", "params": {}}),
            headers,
        )
        assert status == 200, (status, body)
        return sorted(t["name"] for t in json.loads(body)["result"]["tools"])

    return call_tool, list_tools


def run_server(command, root):
    obs = {}
    workspace = root / "workspace"
    workspace.mkdir(parents=True, exist_ok=True)
    with ExitStack() as stack:
        url, cookie = managed_server(
            stack, shlex.split(command), root, secrets.token_urlsafe(32), secrets.token_bytes(32)
        )

        # 1. Server capabilities & direct 2 GiB attachment limit
        config = rpc(url, cookie, "server.getConfig", {})
        caps = config["environment"]["capabilities"]
        obs["capabilities_v0116"] = {
            k: caps.get(k)
            for k in (
                "sessionKeyPairing",
                "textGeneratorUpdates",
                "scheduledTaskGateScripts",
                "voicePcm16",
                "threadGroups",
                "runScopedThreadWait",
            )
        }
        obs["file_attachments_direct"] = caps.get("fileAttachments")

        # 2. Voice status v0.1.16 flags
        v_status, _, v_body = http(url, "GET", "/api/voice/status", headers={"Cookie": cookie})
        voice = json.loads(v_body)
        obs["voice_v0116_flags"] = (
            v_status,
            {
                "supportsStreamPcm16": voice.get("supportsStreamPcm16"),
                "supportsConcurrentPreparation": voice.get("supportsConcurrentPreparation"),
            },
        )

        # 3. Direct large file upload URL (> 50 MiB up to 2 GiB allowed; > 2 GiB rejected)
        def req_upload(size_bytes):
            res = rpc_exit(
                url,
                cookie,
                "attachments.createUploadUrl",
                {
                    "type": "file",
                    "name": "large.bin",
                    "mimeType": "application/octet-stream",
                    "sizeBytes": size_bytes,
                },
            )
            if res.get("_tag") == "Success":
                val = res["value"]
                return (
                    val.get("relativeUrl"),
                    {
                        "_tag": "Success",
                        "hasAttachmentId": bool(val.get("attachmentId")),
                        "hasRelativeUrl": str(val.get("relativeUrl", "")).startswith(
                            "/api/attachments/upload/"
                        ),
                        "hasExpiresAt": bool(val.get("expiresAt")),
                    },
                )
            return None, res

        rel_100mib, obs["upload_url_100mib"] = req_upload(100 * 1024 * 1024)
        _, obs["upload_url_over_2gib"] = req_upload(2 * 1024 * 1024 * 1024 + 1)
        assert rel_100mib, obs["upload_url_100mib"]
        # Large upload over indirect route (CF-Ray or public XFF) is refused with 413
        s_cf, _, b_cf = http(
            url,
            "POST",
            rel_100mib,
            b"",
            {"CF-Ray": "8a1b2c3d4e5f-SJC"},
        )
        s_xff, _, b_xff = http(
            url,
            "POST",
            rel_100mib,
            b"",
            {"X-Forwarded-For": "127.0.0.1, 203.0.113.9"},
        )
        obs["large_upload_indirect_413"] = (
            (s_cf, b_cf.decode("utf-8", "replace")),
            (s_xff, b_xff.decode("utf-8", "replace")),
        )

        # 4. Settings textGenerators.update (updates existing, skips missing)
        rpc(
            url,
            cookie,
            "server.updateSettings",
            {
                "patch": {
                    "textGenerators": {
                        "gen-existing": {
                            "kind": "openaiCompatible",
                            "label": "Initial",
                            "baseUrl": "https://api.example.test/v1",
                            "apiKey": "",
                            "enabled": True,
                        }
                    }
                }
            },
        )
        updated = rpc(
            url,
            cookie,
            "server.updateSettings",
            {
                "patch": {
                    "textGenerators": {
                        "gen-existing": {
                            "update": {
                                "kind": "openaiCompatible",
                                "label": "Renamed",
                                "baseUrl": "https://api.example.test/v1",
                                "apiKey": "",
                                "enabled": False,
                            }
                        },
                        "gen-missing": {
                            "update": {
                                "kind": "openaiCompatible",
                                "label": "Ghost",
                                "baseUrl": "https://api.example.test/v1",
                                "apiKey": "",
                                "enabled": True,
                            }
                        },
                    }
                }
            },
        )
        obs["text_generator_updates"] = updated.get("textGenerators")

        # 5. Auth v0.1.16: sessionKeyPairing (bindToSessionKey) & session_revoked reason
        s_no_key, _, b_no_key = http(
            url,
            "POST",
            "/api/auth/pairing-token",
            encode({"bindToSessionKey": True}),
            {"Cookie": cookie, "Content-Type": "application/json", "traceparent": TRACE},
        )
        obs["pairing_bind_without_dpop"] = (s_no_key, json.loads(b_no_key))

        # Exchange an ordinary pairing token into a DPoP-bound bearer session, then mint a
        # session-key-bound pairing token with that DPoP session.
        _, proof_a = make_dpop_signer()
        _, proof_b = make_dpop_signer()
        s_mint, _, b_mint = http(
            url,
            "POST",
            "/api/auth/pairing-token",
            encode({}),
            {"Cookie": cookie, "Content-Type": "application/json"},
        )
        assert s_mint == 200, (s_mint, b_mint)
        base_code = json.loads(b_mint)["credential"]
        s_ex, _, b_ex = http(
            url,
            "POST",
            "/oauth/token",
            urlencode(
                {
                    "grant_type": "urn:ietf:params:oauth:grant-type:token-exchange",
                    "subject_token": base_code,
                    "subject_token_type": "urn:t3:params:oauth:token-type:environment-bootstrap",
                    "requested_token_type": "urn:ietf:params:oauth:token-type:access_token",
                }
            ).encode(),
            {
                "content-type": "application/x-www-form-urlencoded",
                "dpop": proof_a(url, "POST", "/oauth/token"),
                "traceparent": TRACE,
            },
        )
        assert s_ex == 200, (s_ex, b_ex)
        tok_a = json.loads(b_ex)["access_token"]

        s_bound, _, b_bound = http(
            url,
            "POST",
            "/api/auth/pairing-token",
            encode({"bindToSessionKey": True}),
            {
                "authorization": f"DPoP {tok_a}",
                "dpop": proof_a(url, "POST", "/api/auth/pairing-token", tok_a),
                "content-type": "application/json",
                "traceparent": TRACE,
            },
        )
        assert s_bound == 200, (s_bound, b_bound)
        bound_code = json.loads(b_bound)["credential"]

        # Presenting bound code with a different DPoP key must be rejected.
        s_wrong, _, b_wrong = http(
            url,
            "POST",
            "/oauth/token",
            urlencode(
                {
                    "grant_type": "urn:ietf:params:oauth:grant-type:token-exchange",
                    "subject_token": bound_code,
                    "subject_token_type": "urn:t3:params:oauth:token-type:environment-bootstrap",
                    "requested_token_type": "urn:ietf:params:oauth:token-type:access_token",
                }
            ).encode(),
            {
                "content-type": "application/x-www-form-urlencoded",
                "dpop": proof_b(url, "POST", "/oauth/token"),
                "traceparent": TRACE,
            },
        )
        obs["pairing_bound_wrong_key"] = (s_wrong, json.loads(b_wrong))

        # Presenting bound code with the matching DPoP key succeeds.
        s_ok, _, b_ok = http(
            url,
            "POST",
            "/oauth/token",
            urlencode(
                {
                    "grant_type": "urn:ietf:params:oauth:grant-type:token-exchange",
                    "subject_token": bound_code,
                    "subject_token_type": "urn:t3:params:oauth:token-type:environment-bootstrap",
                    "requested_token_type": "urn:ietf:params:oauth:token-type:access_token",
                }
            ).encode(),
            {
                "content-type": "application/x-www-form-urlencoded",
                "dpop": proof_a(url, "POST", "/oauth/token"),
                "traceparent": TRACE,
            },
        )
        obs["pairing_bound_same_key_ok"] = (s_ok, json.loads(b_ok).get("token_type"))

        # Revoke tok_a's session and check credentialFailureReason: "session_revoked"
        s_info, _, b_info = http(
            url,
            "GET",
            "/api/auth/session",
            headers={
                "authorization": f"DPoP {tok_a}",
                "dpop": proof_a(url, "GET", "/api/auth/session", tok_a),
            },
        )
        assert s_info == 200, (s_info, b_info)
        sid_a = json.loads(b_info)["sessionId"]
        s_rev, _, b_rev = http(
            url,
            "POST",
            "/api/auth/clients/revoke",
            encode({"sessionId": sid_a}),
            {"Cookie": cookie, "Content-Type": "application/json"},
        )
        assert s_rev == 200, (s_rev, b_rev)
        s_after, _, b_after = http(
            url,
            "POST",
            "/api/auth/websocket-ticket/rpc",
            headers={
                "authorization": f"DPoP {tok_a}",
                "dpop": proof_a(url, "POST", "/api/auth/websocket-ticket/rpc", tok_a),
                "traceparent": TRACE,
            },
        )
        after_json = json.loads(b_after)
        obs["revoked_session_reason"] = (
            s_after,
            after_json.get("reason"),
            after_json.get("credentialFailureReason"),
        )
        # Renewal of a revoked renewable DPoP session also reports session_revoked
        s_ren, _, b_ren = http(
            url,
            "POST",
            "/oauth/token",
            urlencode(
                {
                    "grant_type": "urn:ietf:params:oauth:grant-type:token-exchange",
                    "subject_token": tok_a,
                    "subject_token_type": "urn:ietf:params:oauth:token-type:access_token",
                    "requested_token_type": "urn:ietf:params:oauth:token-type:access_token",
                }
            ).encode(),
            {
                "content-type": "application/x-www-form-urlencoded",
                "dpop": proof_a(url, "POST", "/oauth/token"),
                "traceparent": TRACE,
            },
        )
        ren_json = json.loads(b_ren)
        obs["revoked_renew_reason"] = (
            s_ren,
            ren_json.get("reason"),
            ren_json.get("credentialFailureReason"),
        )

        # 6. Project + threads for thread groups, force stop, scheduled gateScript, and MCP trims
        rpc(
            url,
            cookie,
            "projects.mutate",
            {
                "type": "project.create",
                "commandId": "cmd:p1",
                "projectId": "project:p1",
                "title": "Parity Project",
                "workspaceRoot": str(workspace),
            },
        )
        for tid, title in [("thread:t1", "Alpha"), ("thread:t2", "Beta"), ("thread:t3", "Gamma")]:
            rpc(
                url,
                cookie,
                "orchestration.dispatchCommand",
                {
                    "type": "thread.create",
                    "commandId": f"cmd:create:{tid}",
                    "threadId": tid,
                    "projectId": "project:p1",
                    "title": title,
                    "modelSelection": {"instanceId": "codex", "model": "fixture"},
                    "runtimeMode": "full-access",
                    "interactionMode": "default",
                    "branch": None,
                    "worktreePath": None,
                    "createdBy": "user",
                    "creationSource": "web",
                },
            )

        call_tool, list_tools = mcp_session(url, cookie)

        # 6a. Thread groups OFF by default: t3_thread_group hidden; list/read omit group
        tools_off = list_tools()
        obs["thread_group_listed_when_off"] = "t3_thread_group" in tools_off
        obs["force_stop_listed_external"] = "t3_thread_force_stop" in tools_off
        obs["thread_group_call_when_off"] = call_tool(
            "t3_thread_group",
            {"action": "group", "threadId": "thread:t1", "group": {"id": "group:off", "name": "Off"}},
        )
        obs["thread_list_when_groups_off"] = call_tool("t3_thread_list", {"projectId": "project:p1"})
        obs["thread_read_compact_off"] = call_tool("t3_thread_read", {"threadId": "thread:t1"})

        # 6b. Turn threadGroupsEnabled ON
        rpc(url, cookie, "server.updateSettings", {"patch": {"threadGroupsEnabled": True}})
        obs["thread_group_listed_when_on"] = "t3_thread_group" in list_tools()

        # RPC thread.group.set + invalid id + expectedGroup conflict + clear
        obs["group_set_invalid_id"] = rpc_exit(
            url,
            cookie,
            "orchestration.dispatchCommand",
            {
                "type": "thread.group.set",
                "commandId": "cmd:grp:bad",
                "threadId": "thread:t1",
                "group": {"id": "group:bad", "name": "Bad"},
            },
        )
        obs["group_set_t1"] = rpc_exit(
            url,
            cookie,
            "orchestration.dispatchCommand",
            {
                "type": "thread.group.set",
                "commandId": "cmd:grp:1",
                "threadId": "thread:t1",
                "group": {"id": "group-alpha", "name": "Release"},
            },
        )
        obs["group_set_expected_mismatch"] = rpc_exit(
            url,
            cookie,
            "orchestration.dispatchCommand",
            {
                "type": "thread.group.set",
                "commandId": "cmd:grp:2",
                "threadId": "thread:t1",
                "group": {"id": "group-other", "name": "Other"},
                "expectedGroup": {"id": "group-wrong", "name": "Wrong"},
            },
        )
        obs["group_clear_t1"] = rpc_exit(
            url,
            cookie,
            "orchestration.dispatchCommand",
            {
                "type": "thread.group.set",
                "commandId": "cmd:grp:3",
                "threadId": "thread:t1",
                "group": None,
                "expectedGroup": {"id": "group-alpha", "name": "Release"},
            },
        )

        # MCP t3_thread_group: invalid id, group t1 & t2, conflict when moving t2 to another group, ungroup t2
        obs["mcp_group_invalid_id"] = call_tool(
            "t3_thread_group",
            {
                "action": "group",
                "threadId": "thread:t1",
                "group": {"id": "group:bad", "name": "Bad"},
            },
        )
        obs["mcp_group_t1"] = call_tool(
            "t3_thread_group",
            {
                "action": "group",
                "threadId": "thread:t1",
                "group": {"id": "group-launch", "name": "Launch"},
            },
        )
        obs["mcp_group_t2"] = call_tool(
            "t3_thread_group",
            {
                "action": "group",
                "threadId": "thread:t2",
                "group": {"id": "group-launch", "name": "Launch"},
            },
        )
        obs["mcp_group_list_on"] = call_tool("t3_thread_list", {"projectId": "project:p1"})
        obs["mcp_group_read_on"] = call_tool("t3_thread_read", {"threadId": "thread:t1"})
        obs["mcp_group_conflict"] = call_tool(
            "t3_thread_group",
            {
                "action": "group",
                "threadId": "thread:t2",
                "group": {"id": "group-other", "name": "Other"},
            },
        )
        obs["mcp_group_missing_group"] = call_tool(
            "t3_thread_group",
            {"action": "group", "threadId": "thread:t3"},
        )
        obs["mcp_group_ungroup"] = call_tool(
            "t3_thread_group",
            {"action": "ungroup", "threadId": "thread:t2"},
        )
        obs["mcp_group_after_ungroup"] = call_tool("t3_thread_read", {"threadId": "thread:t2"})

        # 6b-ii. Sleeping group snooze inheritance: unsnoozed thread:t2 joins all-snoozed group-launch
        snooze_until = "2099-01-01T00:00:00.000Z"
        rpc(
            url,
            cookie,
            "orchestration.dispatchCommand",
            {
                "type": "thread.snooze",
                "commandId": "cmd:snooze:t1",
                "threadId": "thread:t1",
                "snoozedUntil": snooze_until,
                "createdBy": "user",
                "creationSource": "web",
            },
        )
        rpc(
            url,
            cookie,
            "orchestration.dispatchCommand",
            {
                "type": "thread.group.set",
                "commandId": "cmd:join-sleeping:t2",
                "threadId": "thread:t2",
                "group": {"id": "group-launch", "name": "Launch"},
                "createdBy": "user",
                "creationSource": "web",
            },
        )
        snap_t2 = rpc(url, cookie, "orchestration.getThreadProjection", {"threadId": "thread:t2"})
        obs["sleeping_group_inherited_snooze"] = snap_t2["thread"].get("snoozedUntil")

        # 6c. t3_thread_force_stop & RPC forceStopThread refusals (missing thread, superseded runId)
        obs["force_stop_missing"] = call_tool(
            "t3_thread_force_stop", {"threadId": "thread:none", "runId": "run:none"}
        )
        obs["force_stop_idle"] = call_tool(
            "t3_thread_force_stop", {"threadId": "thread:t1", "runId": "run:none"}
        )
        obs["rpc_force_stop_superseded"] = rpc_exit(
            url,
            cookie,
            "orchestration.forceStopThread",
            {"threadId": "thread:t1", "runId": "run:none"},
        )

        # 6d. t3_thread_wait bounds validation (1..=45_000)
        obs["thread_wait_zero"] = call_tool(
            "t3_thread_wait", {"threadId": "thread:t1", "timeoutMs": 0}
        )
        obs["thread_wait_over_45s"] = call_tool(
            "t3_thread_wait", {"threadId": "thread:t1", "timeoutMs": 45001}
        )

        # 6e. t3_workflow list pagination & unknown cursor validation
        obs["workflow_list_paginated"] = call_tool(
            "t3_workflow", {"action": "list", "limit": 2}
        )
        obs["workflow_list_bad_before"] = call_tool(
            "t3_workflow", {"action": "list", "before": "run:does-not-exist"}
        )

        # 6f. Scheduled task gateScript upsert/update/clear/blank + list_scheduled_tasks prompt trimming
        base_task = {
            "id": "task:gated",
            "projectId": "project:p1",
            "title": "Gated check",
            "prompt": "Secret task prompt body",
            "enabled": False,
            "schedule": {"type": "interval", "everyMs": 60000},
            "threadMode": "fresh_session",
            "workspaceStrategy": {"type": "root"},
            "modelSelection": {"instanceId": "codex", "model": "fixture"},
            "runtimeMode": "approval-required",
            "interactionMode": "default",
            "gateScript": "test -f ready.flag",
        }
        obs["scheduled_upsert_gate"] = rpc(url, cookie, "scheduledTasks.upsert", base_task)
        obs["scheduled_blank_gate"] = rpc_exit(
            url, cookie, "scheduledTasks.upsert", {**base_task, "gateScript": "   "}
        )["_tag"]
        obs["scheduled_list_all_mcp"] = call_tool("list_scheduled_tasks", {})
        obs["scheduled_list_by_id_mcp"] = call_tool(
            "list_scheduled_tasks", {"scheduledTaskId": "task:gated"}
        )
        obs["scheduled_clear_gate"] = rpc(
            url, cookie, "scheduledTasks.upsert", {**base_task, "gateScript": None}
        )
        obs["scheduled_list_after_clear"] = call_tool(
            "list_scheduled_tasks", {"scheduledTaskId": "task:gated"}
        )

    return stable(obs, root)


def run_policy_linked_off(command, root):
    """Verify managed policy limits.linkedEnvironments: false turns linked environments off."""
    policy_path = root / "policy.json"
    policy_path.write_text(
        json.dumps(
            {
                "schemaVersion": 1,
                "organization": "Parity Policy Org",
                "limits": {"linkedEnvironments": False},
            }
        )
    )
    env = {"T3CODE_DEV_MANAGED_POLICY_PATH": str(policy_path)}
    with ExitStack() as stack:
        url, cookie = managed_server(
            stack,
            shlex.split(command),
            root,
            secrets.token_urlsafe(32),
            secrets.token_bytes(32),
            env=env,
        )
        call_tool, _ = mcp_session(url, cookie)
        return stable(
            {
                "t3_environment_links": call_tool("t3_environment_links", {}),
                "forwarded_project_list": call_tool(
                    "t3_project_list", {"environmentId": "env:peer"}
                ),
            },
            root,
        )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--original-command", required=True)
    parser.add_argument("--rust-command", required=True)
    args = parser.parse_args()

    results = {}
    with TemporaryDirectory() as directory:
        for name, command in (("original", args.original_command), ("rust", args.rust_command)):
            main_root = Path(directory, f"{name}-main")
            main_root.mkdir()
            policy_root = Path(directory, f"{name}-policy")
            policy_root.mkdir()
            obs = run_server(command, main_root)
            obs["policy_linked_off"] = run_policy_linked_off(command, policy_root)
            results[name] = obs

    failures = 0
    keys = sorted(set(results["original"]) | set(results["rust"]))
    for key in keys:
        orig = results["original"].get(key)
        rust = results["rust"].get(key)
        if orig == rust:
            print(f"PASS {key}")
        else:
            failures += 1
            print(f"FAIL {key}")
            print(f"  original {json.dumps(orig, sort_keys=True)[:1200]}")
            print(f"  rust     {json.dumps(rust, sort_keys=True)[:1200]}")
    print(f"{len(keys) - failures}/{len(keys)} v0.1.16 feature checks matched")
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
