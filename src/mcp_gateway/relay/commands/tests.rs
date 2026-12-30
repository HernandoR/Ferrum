//! The provider's actual HTTP endpoint, with a deterministic stdio child.
//! No installed MCP server, real agent or network access is needed.
use super::tests::{collect_turn_events, notice_turn_spec, received, setup_fixture};
use super::SESSION_HEADER;
use crate::workspace::{ProviderTurn, TurnSpec};
use crate::AppState;
use reqwest::{Client, StatusCode};
use serde_json::{json, Value};
use std::{path::Path, sync::Arc, time::Duration};

const SERVER: &str = r#"
import json, os, sys
assert not os.environ.get('DO_NOT_FORWARD')
assert os.environ['T3CODE_THREAD_ID'] == 't-relay'
assert os.environ['T3CODE_MCP_SERVER'] == '1'
assert os.environ['EXPLICIT'] == 'configured'
with open('starts', 'a') as out:
    print(os.getpid(), file=out)
calls = 0
ready = False
for line in sys.stdin:
    body = json.loads(line)
    m = body.get('method')
    if m == 'notifications/initialized':
        assert not ready
        ready = True
    if 'id' not in body: continue
    if m == 'initialize':
        result = {'protocolVersion': '2025-06-18', 'capabilities': {'tools': {'listChanged': True}}}
    elif m == 'tools/list':
        result = {'tools': [{'name': 'count'}]}
    else:
        assert ready
        if m == 'hang':
            print(json.dumps({'jsonrpc':'2.0','method':'notifications/progress'}))
            continue
        if m == 'crash':
            sys.exit(1)
        if m == 'change':
            print(json.dumps({'jsonrpc':'2.0','method':'notifications/tools/list_changed'}))
        calls += 1
        result = {'calls': calls, 'pid': os.getpid()}
    print(json.dumps({'jsonrpc':'2.0','id': body['id'], 'result': result}))
"#;

fn tools() -> Value {
    let command = json!({"enabled":true, "transport":{
        "type":"stdio", "command":"python3", "args":["-u", "-c", SERVER],
        "env":[{"name":"EXPLICIT","value":"configured","sensitive":false}]
    }});
    json!({"mcpGatewayEnabled":true, "eagerMcpServers":["watcher"],
        "mcpServers":{"counter":command,"watcher":command}})
}

async fn provider(state: &Arc<AppState>, endpoint: &str) -> ProviderTurn {
    let tools = state.settings.mcp_tools_settings().unwrap();
    let settings = state.settings.internal().unwrap();
    let store = state.store.read().await;
    crate::provider_state::thread_provider_turn_with_mcp(
        &settings,
        &crate::model_manifest::BUNDLED,
        &store,
        "t-relay",
        &state.oauth,
        Some(endpoint),
        Some(crate::provider_state::ProviderMcpRoute {
            tools: &tools,
            holds_token: &|_, _| false,
        }),
    )
    .unwrap()
    .unwrap()
    .0
}

struct TestServer {
    dir: tempfile::TempDir,
    state: Arc<AppState>,
    url: String,
    token: String,
    client: Client,
}

impl TestServer {
    async fn new() -> Self {
        let (dir, state, _, endpoint, _) = setup_fixture().await;
        std::fs::write(&state.paths.settings, tools().to_string()).unwrap();
        let mut turn = provider(&state, &endpoint).await;
        let spec = TurnSpec {
            cwd: dir.path().display().to_string(),
            env: vec![("DO_NOT_FORWARD".into(), "private".into())],
            ..Default::default()
        };
        state.relay.relay_commands(&spec, &mut turn, |_| true);
        assert_eq!(turn.mcp_servers[0].name, "counter");
        assert_eq!(turn.mcp_servers[1].name, "watcher");
        assert_eq!(turn.mcp_servers[1].kind(), "stdio");
        let transport = &turn.mcp_servers[0].transport;
        let url = transport["url"].as_str().expect("HTTP route").to_owned();
        assert!(url.starts_with(&format!("{endpoint}/up/~")));
        assert!(!transport.to_string().contains("configured"));
        let token = turn.mcp.unwrap().authorization;
        assert_eq!(transport["headers"][0]["value"], token);
        let mut again = provider(&state, &endpoint).await;
        state.relay.relay_commands(&spec, &mut again, |_| true);
        assert_eq!(again.mcp_servers[0].transport, *transport);
        let client = Client::builder()
            .timeout(Duration::from_secs(10))
            .build()
            .unwrap();
        Self {
            dir,
            state,
            url,
            token,
            client,
        }
    }

    fn starts(&self) -> Vec<u32> {
        std::fs::read_to_string(self.dir.path().join("starts"))
            .unwrap_or_default()
            .lines()
            .map(|pid| pid.parse().unwrap())
            .collect()
    }

    fn post(&self, sid: &str, id: u32, method: &str) -> reqwest::RequestBuilder {
        let req = self
            .client
            .post(&self.url)
            .header("authorization", &self.token)
            .json(&json!({"jsonrpc":"2.0","id":id,"method":method,"params":{}}));
        if sid.is_empty() {
            req
        } else {
            req.header(SESSION_HEADER, sid)
        }
    }

    async fn request(&self, sid: &str, id: u32, method: &str) -> Value {
        let response = self.post(sid, id, method).send().await.unwrap();
        assert_eq!(response.status(), 200);
        let result = response.json::<Value>().await.unwrap();
        assert_eq!(result["id"], id);
        result
    }

    async fn connect(&self) -> String {
        self.connect_as(json!({})).await
    }

    async fn connect_as(&self, params: Value) -> String {
        let response = self
            .client
            .post(&self.url)
            .header("authorization", &self.token)
            .json(&json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":params}))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), 200);
        let session = response.headers()[SESSION_HEADER]
            .to_str()
            .unwrap()
            .to_owned();
        assert!(
            response.json::<Value>().await.unwrap()["result"]["capabilities"]["tools"].is_object()
        );
        assert_eq!(
            self.request(&session, 2, "tools/list").await["result"]["tools"][0]["name"],
            "count"
        );
        session
    }
}

async fn assert_stopped(pid: u32) {
    tokio::time::timeout(Duration::from_secs(5), async {
        // SAFETY: signal zero only tests whether this child still exists.
        while unsafe { libc::kill(pid as i32, 0) } == 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("MCP process should have exited");
}

#[tokio::test]
async fn discovery_is_shared_but_processes_are_per_client_and_reaped() {
    let server = TestServer::new().await;
    assert!(server.starts().is_empty());
    assert_eq!(
        server
            .post("", 1, "tools/call")
            .send()
            .await
            .unwrap()
            .status(),
        404
    );
    assert_eq!(
        server
            .post("", 1, "initialize")
            .header("origin", "https://example.test")
            .send()
            .await
            .unwrap()
            .status(),
        403
    );
    assert_eq!(
        server.request("", 1, "server/discover").await["error"]["code"],
        -32601
    );
    assert_eq!(
        server
            .client
            .post(&server.url)
            .json(&json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}))
            .send()
            .await
            .unwrap()
            .status(),
        401
    );
    assert!(server.starts().is_empty());
    let first = server.connect().await;
    let first_pid = server.starts()[0];
    assert_eq!(
        server.state.relay.command_pids()[&first_pid],
        ("codex".into(), Some("t-relay".into()))
    );
    let mut clients = Vec::new();
    for _ in 0..7 {
        clients.push(server.connect().await);
    }
    let second = &clients[0];
    let third = &clients[1];
    assert_ne!(first, *second);
    assert_eq!(server.request(second, 3, "ping").await["result"], json!({}));
    assert_eq!(
        server.starts(),
        vec![first_pid],
        "eight idle sessions, only the cold discovery launched"
    );
    let (a, b) = tokio::join!(
        server.request(second, 4, "tools/call"),
        server.request(second, 5, "tools/call")
    );
    assert_eq!(a["result"]["pid"], b["result"]["pid"]);
    let mut counts = [
        a["result"]["calls"].as_u64().unwrap(),
        b["result"]["calls"].as_u64().unwrap(),
    ];
    counts.sort();
    assert_eq!(counts, [1, 2]);
    assert_eq!(
        server.request(third, 4, "tools/call").await["result"]["calls"],
        1
    );
    let pids = server.starts();
    assert_eq!(pids.len(), 3);
    assert_eq!(
        server
            .client
            .delete(&server.url)
            .header("authorization", &server.token)
            .header(SESSION_HEADER, third)
            .send()
            .await
            .unwrap()
            .status(),
        StatusCode::NO_CONTENT
    );
    assert_stopped(pids[2]).await;
    assert_eq!(
        server
            .post(third, 5, "tools/call")
            .send()
            .await
            .unwrap()
            .status(),
        404
    );
    assert_eq!(
        server.request(second, 6, "tools/call").await["result"]["calls"],
        3
    );
    server.state.oauth.revoke_thread_credential("t-relay");
    assert_stopped(first_pid).await;
    assert_stopped(pids[1]).await;
    assert!(server.state.relay.command_pids().is_empty());
    assert_eq!(
        server
            .post(second, 7, "tools/call")
            .send()
            .await
            .unwrap()
            .status(),
        401
    );
}

#[tokio::test]
async fn list_changes_cancellation_crashes_and_route_drift() {
    let server = TestServer::new().await;
    let first = server.connect().await;
    let mut stream = server
        .client
        .get(&server.url)
        .header("authorization", &server.token)
        .header(SESSION_HEADER, &first)
        .send()
        .await
        .unwrap();
    assert_eq!(stream.status(), 200);
    let callback = async {
        let bytes = stream.chunk().await.unwrap().unwrap();
        assert!(String::from_utf8_lossy(&bytes).contains("notifications/progress"));
        server.client.post(&server.url).header("authorization",&server.token).header(SESSION_HEADER,&first)
            .json(&json!({"jsonrpc":"2.0","method":"notifications/cancelled","params":{"requestId":4}}))
            .send().await.unwrap()
    };
    let (result, cancelled) = tokio::join!(server.request(&first, 4, "hang"), callback);
    assert_eq!(cancelled.status(), 202);
    assert_eq!(result["error"]["code"], -32800);
    server.request(&first, 5, "change").await;
    let second = server.connect().await;
    assert_eq!(
        server.starts().len(),
        2,
        "notification invalidated the catalog"
    );
    assert!(server.request(&second, 6, "crash").await["error"].is_object());
    assert_eq!(
        server.request(&second, 7, "tools/call").await["result"]["calls"],
        1
    );
    assert_eq!(server.starts().len(), 3);
    let mut changed = tools();
    changed["mcpServers"]["counter"]["enabled"] = json!(false);
    std::fs::write(&server.state.paths.settings, changed.to_string()).unwrap();
    assert_eq!(
        server
            .post(&second, 8, "tools/call")
            .send()
            .await
            .unwrap()
            .status(),
        404
    );
    server.state.relay.policy_changed();
    for pid in server.starts() {
        assert_stopped(pid).await;
    }
}

#[tokio::test]
async fn codex_relay_checks_policy_and_existing_server_names() {
    for (policy, config, routed) in [
        (json!({"requirements":null}), json!({"config":{}}), true),
        (json!({"requirements":{}}), json!({"config":{}}), false),
        (
            json!({"requirements":null}),
            json!({"config":{"mcp_servers":{"counter":{"command":"own"}}}}),
            false,
        ),
        (json!({"requirements":null}), json!({}), false),
    ] {
        let (dir, state, _, endpoint, _) = setup_fixture().await;
        std::fs::write(&state.paths.settings, tools().to_string()).unwrap();
        let scenario = dir.path().join("scenario.json");
        let log = dir.path().join("codex.jsonl");
        std::fs::write(&scenario, json!({"steps":[
            {"expect":"initialize"},{"send":{"id":"$id","result":{}}},
            {"expect":"configRequirements/read"},{"send":{"id":"$id","result":policy}},
            {"expect":"thread/start"},{"send":{"id":"$id","result":{"thread":{"id":"thread-test"}}}},
            {"expect":"turn/start"},{"send":{"id":"$id","result":{"turn":{"id":"turn-test"}}}},
            {"send":{"method":"turn/completed","params":{"threadId":"thread-test","turn":{"id":"turn-test","status":"completed"}}}}
        ], "replies":{"config/read":config}}).to_string()).unwrap();
        let mut spec = notice_turn_spec("codex", &scenario, &log, "t-relay");
        let mut turn = provider(&state, &endpoint).await;
        turn.binary_path = spec.provider.as_ref().unwrap().binary_path.clone();
        spec.provider = Some(turn);
        let processes =
            Arc::new(crate::local_services::provider_turns::ProviderProcesses::default());
        processes.share_gateway(state.relay.clone(), false);
        let (_cancel, cancelled) = tokio::sync::oneshot::channel();
        let events =
            crate::local_services::provider_turns::start(spec, cancelled, processes).unwrap();
        collect_turn_events(events).await;
        let frames = received(Path::new(&log));
        let start = frames
            .iter()
            .find(|msg| msg["method"] == "thread/start")
            .unwrap();
        let entry = &start["params"]["config"]["mcp_servers.counter"];
        assert_eq!(entry["url"].is_string(), routed);
        assert_eq!(entry["command"].is_string(), !routed);
    }
}

#[tokio::test]
async fn handshake_capabilities_and_deactivation_isolate_running_clients() {
    let server = TestServer::new().await;
    let _first = server.connect().await;
    let _second = server
        .connect_as(json!({"capabilities":{"sampling":{}}}))
        .await;
    assert_eq!(server.starts().len(), 2);
    let prior = server.starts();
    let endpoint = server.url.split("/up/").next().unwrap();
    let turn = provider(&server.state, endpoint).await;
    server.state.relay.clear_commands(&turn);
    for pid in prior {
        assert_stopped(pid).await;
    }
    assert_eq!(
        server
            .post("", 1, "initialize")
            .send()
            .await
            .unwrap()
            .status(),
        404
    );
}

// Compare the same child after the same handshake and tools/list. Distinct
// client identities force cold discovery. RSS includes shared pages and
// excludes Ferrum. There is deliberately no platform-specific RSS threshold.
#[tokio::test]
#[ignore = "local child RSS benchmark, requires ps and python3"]
async fn idle_command_rss() {
    for warm in [false, true] {
        let server = TestServer::new().await;
        for client in 0..8 {
            let name = if warm { 0 } else { client };
            server
                .connect_as(json!({"clientInfo":{"name":format!("client-{name}"),"version":"1"}}))
                .await;
        }
        let pids = server.starts();
        assert_eq!(pids.len(), if warm { 1 } else { 8 });
        let list = pids
            .iter()
            .map(u32::to_string)
            .collect::<Vec<_>>()
            .join(",");
        let output = std::process::Command::new("ps")
            .args(["-o", "rss=", "-p", &list])
            .output()
            .unwrap();
        assert!(output.status.success());
        let samples: Vec<usize> = std::str::from_utf8(&output.stdout)
            .unwrap()
            .split_whitespace()
            .map(|v| v.parse().unwrap())
            .collect();
        assert_eq!(samples.len(), pids.len());
        eprintln!(
            "warm={warm}, sessions=8, children={}, sum_child_rss_kib={}",
            pids.len(),
            samples.iter().sum::<usize>()
        );
        server.state.relay.stop_commands();
        for pid in pids {
            assert_stopped(pid).await;
        }
    }
}

#[tokio::test]
async fn acp_bridge_passes_command_events_and_closes_its_session_on_eof() {
    use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
    let server = TestServer::new().await;
    let (stream, bridge) = tokio::io::duplex(8192);
    let task = tokio::spawn(crate::acp_mcp_bridge::test_bridge(
        server.url.clone(),
        server.token.clone(),
        bridge,
    ));
    let (read, mut write) = tokio::io::split(stream);
    let mut lines = BufReader::new(read).lines();
    let send = |id: u32, method: &str| {
        format!(
            "{}\n",
            json!({"jsonrpc":"2.0","id":id,"method":method,"params":{}})
        )
    };
    tokio::time::timeout(Duration::from_secs(10), async {
        write
            .write_all(send(1, "initialize").as_bytes())
            .await
            .unwrap();
        assert!(lines
            .next_line()
            .await
            .unwrap()
            .unwrap()
            .contains("capabilities"));
        write.write_all(send(2, "hang").as_bytes()).await.unwrap();
        assert!(lines
            .next_line()
            .await
            .unwrap()
            .unwrap()
            .contains("notifications/progress"));
        write.shutdown().await.unwrap();
        task.await.unwrap();
    })
    .await
    .unwrap();
    assert_stopped(server.starts()[0]).await;
}

#[tokio::test]
async fn local_acp_receives_a_bridge_for_lazy_commands_and_stdio_for_watchers() {
    use crate::workspace::provider::ACP_REGISTRY;
    let (dir, state, _, endpoint, _) = setup_fixture().await;
    std::fs::write(&state.paths.settings, tools().to_string()).unwrap();
    let log = dir.path().join("acp.jsonl");
    let scenario =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/providers/acp_turn.json");
    let mut spec = notice_turn_spec(ACP_REGISTRY, &scenario, &log, "t-relay");
    let mut turn = provider(&state, &endpoint).await;
    turn.driver = ACP_REGISTRY.to_owned();
    turn.binary_path = spec.provider.as_ref().unwrap().binary_path.clone();
    turn.model = "fixture-small".into();
    spec.provider = Some(turn);
    let processes = Arc::new(crate::local_services::provider_turns::ProviderProcesses::default());
    processes.share_gateway(state.relay.clone(), false);
    let (_cancel, cancelled) = tokio::sync::oneshot::channel();
    let events =
        crate::local_services::provider_turns::start(spec, cancelled, processes.clone()).unwrap();
    collect_turn_events(events).await;
    processes.shutdown(Duration::from_secs(1)).await;
    let frames = received(&log);
    let start = frames
        .iter()
        .find(|msg| msg["method"] == "session/new")
        .unwrap();
    let servers = &start["params"]["mcpServers"];
    assert_eq!(servers[1]["name"], "counter");
    assert_eq!(servers[1]["args"], json!(["acp-mcp-bridge"]));
    assert!(servers[1]["env"][1]["value"]
        .as_str()
        .unwrap()
        .starts_with(&format!("{endpoint}/up/~")));
    assert_eq!(servers[2]["name"], "watcher");
    assert_eq!(servers[2]["command"], "python3");
}
