//! Local command servers exposed to the provider over a thread-scoped MCP
//! route. Only discovery metadata can be reused. Each client owns its stdin,
//! stdout, requests and process, including two clients on the same thread.
use super::{routed_transport, Binding, Registry, RouteInput, SESSION_HEADER};
use crate::mcp_gateway::{expand_server_environment_references, mcp_server_variable_record};
use crate::workspace::{provider::CODEX, ProviderTurn, TurnSpec};
use axum::{
    body::{Body, Bytes},
    http::{header, Method, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use indexmap::IndexMap;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc, Mutex,
};
use std::time::{Duration, Instant};

#[path = "commands/session.rs"]
mod session;
use session::Client;

const MAX_CLIENTS: usize = 64;
const MAX_CATALOGS: usize = 64;
const MAX_CATALOG_BYTES: usize = 256 * 1024;
const CATALOG_TTL: Duration = Duration::from_secs(15 * 60);

#[derive(PartialEq)]
pub(super) struct Offer {
    authorization: [u8; 32],
    project: Option<String>,
    commands: BTreeMap<String, Value>,
}

impl Offer {
    pub(super) fn new(input: &RouteInput<'_>, commands: BTreeMap<String, Value>) -> Self {
        Self {
            authorization: Sha256::digest(input.authorization_header.as_bytes()).into(),
            project: input.project_id.map(str::to_owned),
            commands,
        }
    }
}

pub(super) struct Route {
    pub(super) name: String,
    pub(super) transport: Value,
    launch: Arc<Launch>,
    catalogs: Catalogs,
    closed: AtomicBool,
    clients: Mutex<HashMap<String, Client>>,
}

struct Launch {
    agents: Arc<crate::host_resources::AgentRegistry>,
    driver: String,
    thread: String,
    command: String,
    args: Vec<String>,
    cwd: String,
    environment: BTreeMap<String, String>,
    key: String,
}

fn digest(value: &Value) -> String {
    hex::encode(Sha256::digest(value.to_string().as_bytes()))
}

// Codex passes a small allowlist, never its own tokens or runtime hooks.
fn codex_variable(key: &str) -> bool {
    matches!(
        key.to_ascii_uppercase().as_str(),
        "HOME"
            | "LOGNAME"
            | "PATH"
            | "SHELL"
            | "USER"
            | "__CF_USER_TEXT_ENCODING"
            | "LANG"
            | "LC_ALL"
            | "TERM"
            | "TMPDIR"
            | "TZ"
            | "PATHEXT"
            | "COMSPEC"
            | "SYSTEMROOT"
            | "SYSTEMDRIVE"
            | "USERNAME"
            | "USERDOMAIN"
            | "USERPROFILE"
            | "HOMEDRIVE"
            | "HOMEPATH"
            | "PROGRAMFILES"
            | "PROGRAMFILES(X86)"
            | "PROGRAMW6432"
            | "PROGRAMDATA"
            | "LOCALAPPDATA"
            | "APPDATA"
            | "TEMP"
            | "TMP"
            | "POWERSHELL"
            | "PWSH"
    )
}

impl Registry {
    fn command_binding(&self, provider: &ProviderTurn) -> Option<Arc<Binding>> {
        let binding = self.binding(&provider.app_thread_id)?;
        let auth = &provider.mcp.as_ref()?.authorization;
        (binding.provider_instance_id == provider.instance_id
            && binding.offer.authorization == <[u8; 32]>::from(Sha256::digest(auth.as_bytes()))
            && !binding.offer.commands.is_empty()
            && !*binding.revoked.borrow())
        .then_some(binding)
    }

    pub(crate) fn has_commands(&self, provider: &ProviderTurn) -> bool {
        self.command_binding(provider).is_some()
    }

    pub(crate) fn clear_commands(&self, provider: &ProviderTurn) {
        if let Some(binding) = self.command_binding(provider) {
            binding.close_commands();
        }
    }

    /// Called by a local adapter only after its own policy checks. A remote
    /// workspace, an unbound launch and a stale credential stay on stdio.
    pub(crate) fn relay_commands(
        &self,
        spec: &TurnSpec,
        provider: &mut ProviderTurn,
        allow: impl Fn(&str) -> bool,
    ) {
        let Some(binding) = self.command_binding(provider) else {
            return;
        };
        let Some(mcp) = &provider.mcp else { return };
        // OpenCode takes the workspace environment directly. The local CLI
        // launchers also inherit the login shell's path and variables.
        let mut env = if provider.driver == crate::workspace::provider::OPENCODE {
            std::env::vars().collect()
        } else {
            crate::provider_status::base_env(&[])
        };
        env.retain(|name, _| {
            !spec
                .env_remove
                .iter()
                .any(|key| key.eq_ignore_ascii_case(name))
        });
        env.extend(spec.env.iter().cloned());
        if provider.driver == CODEX {
            env.retain(|name, _| codex_variable(name));
        }
        let mut active = HashMap::new();
        let mut routes = binding.commands.lock().unwrap_or_else(|e| e.into_inner());
        if *binding.revoked.borrow() {
            return;
        }
        for server in &mut provider.mcp_servers {
            let name = &server.name;
            if !allow(name) || binding.offer.commands.get(name) != Some(&server.transport) {
                continue;
            }
            let Some(transport) =
                expand_server_environment_references(&server.transport, &super::process_env)
            else {
                continue;
            };
            let Some(command) = transport["command"]
                .as_str()
                .filter(|v| !v.trim().is_empty())
            else {
                continue;
            };
            let Ok(args) = serde_json::from_value::<Vec<String>>(transport["args"].clone()) else {
                continue;
            };
            let mut environment = env.clone();
            environment.extend(mcp_server_variable_record(&transport["env"]));
            environment.insert("T3CODE_MCP_SERVER".into(), "1".into());
            let key = digest(&json!([
                provider.driver,
                provider.instance_id,
                binding.offer.project,
                spec.cwd,
                environment,
                name,
                transport
            ]));
            environment.insert("T3CODE_THREAD_ID".into(), provider.app_thread_id.clone());
            // Provider-visible addresses are random. Keep the same address
            // on later turns only if everything affecting the process matches.
            let (id, route) = routes
                .iter()
                .find(|(_, route)| route.launch.key == key)
                .map(|(id, route)| (id.clone(), route.clone()))
                .unwrap_or_else(|| {
                    (
                        format!("~{}", crate::platform::uuid_v4()),
                        Arc::new(Route {
                            name: name.clone(),
                            transport: server.transport.clone(),
                            launch: Arc::new(Launch {
                                agents: self.inner.agents.clone(),
                                driver: provider.driver.clone(),
                                thread: provider.app_thread_id.clone(),
                                command: command.to_owned(),
                                args,
                                cwd: spec.cwd.clone(),
                                environment,
                                key,
                            }),
                            catalogs: self.inner.catalogs.clone(),
                            closed: AtomicBool::new(false),
                            clients: Mutex::default(),
                        }),
                    )
                });
            server.transport = routed_transport(&mcp.url, &id, &mcp.authorization);
            active.insert(id, route);
        }
        for (id, route) in routes.iter() {
            if !active.contains_key(id) {
                route.close();
            }
        }
        *routes = active;
    }
}

/// Bounded and memory-only. The initialization parameters distinguish
/// clients with different protocol versions, capabilities or identities.
#[derive(Clone, Default)]
pub(super) struct Catalogs(Arc<Mutex<IndexMap<String, Arc<Mutex<Catalog>>>>>);

impl Catalogs {
    fn get(&self, launch: &Launch, hello: &Value) -> Arc<Mutex<Catalog>> {
        let key = digest(&json!([launch.key, hello["params"]]));
        let mut entries = self.0.lock().unwrap_or_else(|e| e.into_inner());
        let catalog = entries.shift_remove(&key).unwrap_or_default();
        if entries.len() >= MAX_CATALOGS {
            if let Some((_, evicted)) = entries.shift_remove_index(0) {
                evicted.lock().unwrap_or_else(|e| e.into_inner()).clear();
            }
        }
        entries.insert(key, catalog.clone());
        catalog
    }
}

#[derive(Default)]
struct Catalog {
    generation: u64,
    saved_at: Option<Instant>,
    hello: Option<Value>,
    pages: HashMap<String, Value>,
}

impl Catalog {
    fn clear(&mut self) {
        self.generation = self.generation.wrapping_add(1);
        self.saved_at = None;
        self.hello = None;
        self.pages.clear();
    }

    fn read(&mut self, method: &str) -> Option<Value> {
        if self.saved_at.is_some_and(|at| at.elapsed() >= CATALOG_TTL) {
            self.clear();
        }
        if method == "initialize" {
            self.hello.clone()
        } else {
            self.pages.get(method).cloned()
        }
    }

    fn record(&mut self, generation: u64, hello: &Value, method: &str, result: &Value) {
        if generation != self.generation {
            return;
        }
        let field = match method {
            "tools/list" => "tools",
            "prompts/list" => "prompts",
            "resources/list" => "resources",
            "resources/templates/list" => "resourceTemplates",
            _ => return,
        };
        if !hello["capabilities"].is_object()
            || !result["nextCursor"].is_null()
            || !result[field].is_array()
            || (field == "tools" && result[field].as_array().is_some_and(Vec::is_empty))
        {
            self.clear();
            return;
        }
        if self
            .hello
            .as_ref()
            .is_some_and(|previous| previous != hello)
        {
            self.clear();
        }
        self.hello = Some(hello.clone());
        self.pages.insert(method.into(), result.clone());
        if hello.to_string().len()
            + serde_json::to_vec(&self.pages).map_or(usize::MAX / 2, |v| v.len())
            > MAX_CATALOG_BYTES
        {
            self.clear();
        } else {
            self.saved_at.get_or_insert_with(Instant::now);
        }
    }
}

fn rpc_error(id: &Value, code: i32, message: &str) -> Value {
    json!({"jsonrpc":"2.0","id":id,"error":{"code":code,"message":message}})
}

// If an HTTP client disconnects during startup, nobody will receive the
// session id. Drop its actor and subprocess even if the handshake is stuck.
struct Opening<'a> {
    route: &'a Route,
    session: Option<&'a str>,
}

impl Drop for Opening<'_> {
    fn drop(&mut self) {
        if let Some(sid) = self.session {
            self.route
                .clients
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .remove(sid);
        }
    }
}

impl Route {
    pub(super) fn close(&self) {
        self.closed.store(true, Ordering::Release);
        self.clients
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clear();
    }

    pub(super) async fn handle(
        &self,
        method: Method,
        session: Option<String>,
        body: Option<Bytes>,
    ) -> Response {
        let expired = || StatusCode::NOT_FOUND.into_response();
        if let Some(id) = &session {
            let mut clients = self.clients.lock().unwrap_or_else(|e| e.into_inner());
            let Some(client) = clients.get(id) else {
                return expired();
            };
            if method == Method::DELETE {
                clients.remove(id);
                return StatusCode::NO_CONTENT.into_response();
            }
            if method == Method::GET {
                let stream =
                    futures_util::stream::unfold(client.listen(), |mut events| async move {
                        loop {
                            match events.recv().await {
                                Ok(data) => {
                                    return Some((Ok::<_, std::convert::Infallible>(data), events))
                                }
                                Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                                    continue
                                }
                                Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                                    return None
                                }
                            }
                        }
                    });
                return (
                    [
                        (header::CONTENT_TYPE, "text/event-stream"),
                        (header::CACHE_CONTROL, "no-store, no-transform"),
                    ],
                    Body::from_stream(stream),
                )
                    .into_response();
            }
        }
        if method != Method::POST {
            return expired();
        }
        let Some(msg) = body
            .and_then(|bytes| serde_json::from_slice::<Value>(&bytes).ok())
            .filter(|msg| {
                msg.is_object()
                    && msg["jsonrpc"] == "2.0"
                    && msg
                        .get("id")
                        .is_none_or(|id| id.is_string() || id.is_number())
            })
        else {
            return StatusCode::BAD_REQUEST.into_response();
        };
        let id = &msg["id"];
        let operation = msg["method"].as_str();
        let (sid, post) = if let Some(sid) = session {
            if matches!(operation, Some("initialize" | "server/discover")) {
                return StatusCode::BAD_REQUEST.into_response();
            }
            let clients = self.clients.lock().unwrap_or_else(|e| e.into_inner());
            let Some(client) = clients.get(&sid) else {
                return expired();
            };
            (sid, client.sender())
        } else {
            // Clients need a session ID so parallel agents cannot share state.
            if operation == Some("server/discover") {
                return Json(rpc_error(id, -32601, "Unsupported handshake")).into_response();
            }
            if operation != Some("initialize") || id.is_null() || !msg["params"].is_object() {
                return expired();
            }
            let sid = crate::platform::uuid_v4().to_string();
            let mut clients = self.clients.lock().unwrap_or_else(|e| e.into_inner());
            if self.closed.load(Ordering::Acquire) {
                return expired();
            }
            clients.retain(|_, client| !client.closed());
            if clients.len() >= MAX_CLIENTS {
                return StatusCode::TOO_MANY_REQUESTS.into_response();
            }
            for client in clients.values() {
                client.supersede();
            }
            let client = Client::new(
                self.launch.clone(),
                self.catalogs.get(&self.launch, &msg),
                msg.clone(),
            );
            let post = client.sender();
            clients.insert(sid.clone(), client);
            (sid, post)
        };
        let mut opening = Opening {
            route: self,
            session: (operation == Some("initialize")).then_some(sid.as_str()),
        };
        let response = post.send(msg).await;
        if opening.session.is_some() && !response.as_ref().is_some_and(|r| r["result"].is_object())
        {
            return response.map_or_else(
                || StatusCode::BAD_GATEWAY.into_response(),
                |v| Json(v).into_response(),
            );
        }
        // No more suspension points before handing the session to its owner.
        opening.session = None;
        let mut response = match response {
            Some(value) => Json(value).into_response(),
            None => StatusCode::ACCEPTED.into_response(),
        };
        response
            .headers_mut()
            .insert(SESSION_HEADER, sid.parse().expect("UUID header"));
        response.headers_mut().insert(
            header::CACHE_CONTROL,
            "no-store, no-transform".parse().unwrap(),
        );
        response
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_incomplete_expired_or_invalidated_catalog_cannot_answer_discovery() {
        let hello = json!({"capabilities":{"tools":{}}});
        let tools = json!({"tools":[{"name":"count"}]});
        let mut catalog = Catalog::default();
        for invalid in [
            json!({"tools":[]}),
            json!({"tools":[{"name":"count"}],"nextCursor":"continuation"}),
            json!({"tools":[{"name":"x".repeat(MAX_CATALOG_BYTES)}]}),
            json!({"error":"no list"}),
        ] {
            catalog.record(catalog.generation, &hello, "tools/list", &invalid);
            assert!(catalog.read("initialize").is_none());
        }
        let revision = catalog.generation;
        catalog.record(revision, &hello, "tools/list", &tools);
        assert_eq!(catalog.read("initialize"), Some(hello.clone()));
        catalog.saved_at = Some(Instant::now() - CATALOG_TTL);
        assert!(catalog.read("tools/list").is_none());
        // A stale request that was already in flight cannot revive a list.
        catalog.record(revision, &hello, "tools/list", &tools);
        assert!(catalog.read("initialize").is_none());
        catalog.record(catalog.generation, &hello, "tools/list", &tools);
        assert_eq!(catalog.read("tools/list"), Some(tools));
    }
}
