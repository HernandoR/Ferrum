//! The native HTTP relay for provider MCP servers (`/mcp/up/<name>`) and
//! the per-provider-session route bindings it serves.
//!
//! A provider session is issued its own T3 MCP credential. Its effective MCP
//! servers are prepared here once per session: servers T3 holds a gateway
//! sign-in for are pointed at `/mcp/up/<name>` with only the session's T3
//! bearer, and every HTTP server loses its configured client secret before
//! it reaches the provider. The relay looks the session credential up again
//! on each use and refresh, checks the route against current settings and
//! the thread's provider instance, adds the upstream credential only on the
//! last hop, and never follows a redirect.

#[path = "relay/commands.rs"]
mod commands;

use crate::mcp_gateway::{
    apply_thread_tool_overrides, expand_server_environment_references, mcp_server_variable_record,
    merge_project_mcp_servers, parse_credential_destination,
};
use crate::mcp_oauth::ThreadScope;
use crate::workspace::provider::ProviderItem;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::{Arc, Mutex};
use tokio::sync::watch;

/// Requests and responses are JSON-RPC MCP messages; a body past this is not
/// one an MCP client sends.
pub(crate) const MAX_REQUEST_BYTES: usize = 8 * 1024 * 1024;
const SESSION_HEADER: &str = "mcp-session-id";
pub(crate) const PATH_PREFIX: &str = "/mcp/up/";

/// How many gateway sign-in-required keys one registry keeps. An active
/// route set is far smaller; the cap keeps a long-lived server bounded.
const MAX_GATEWAY_SIGN_IN_KEYS: usize = 1024;

/// Which of a registry's routed thread servers the relay last found without
/// a usable sign-in (the reference's `McpGatewayRoute.signInRequired`).
///
/// Scoped to a [`Registry`] rather than the process, so a workspace's
/// provider turns share its state through their provider processes and the
/// registry clears it as bindings end. A native adapter reports a failed
/// server as needing a sign-in only when this says the relay did.
#[derive(Default)]
pub(crate) struct GatewaySignIn {
    required: Mutex<HashSet<(String, String)>>,
}

impl GatewaySignIn {
    /// A routed request needed a sign-in T3 did not hold.
    pub(crate) fn mark(&self, thread_id: &str, server: &str) {
        let mut required = self
            .required
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if required.len() >= MAX_GATEWAY_SIGN_IN_KEYS {
            if let Some(oldest) = required.iter().next().cloned() {
                required.remove(&oldest);
            }
        }
        required.insert((thread_id.to_owned(), server.to_owned()));
    }

    /// A routed request reached its upstream, so its sign-in is usable again.
    pub(crate) fn clear(&self, thread_id: &str, server: &str) {
        self.required
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .remove(&(thread_id.to_owned(), server.to_owned()));
    }

    fn clear_server(&self, server: &str) {
        self.required
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .retain(|(_, name)| name != server);
    }

    fn clear_thread(&self, thread_id: &str) {
        self.required
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .retain(|(thread, _)| thread != thread_id);
    }

    /// Whether the gateway last found that `thread_id`'s `server` needed a
    /// sign-in (`McpProviderSessionConfig.gatewaySignInRequired`).
    pub(crate) fn required(&self, thread_id: &str, server: &str) -> bool {
        self.required
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .contains(&(thread_id.to_owned(), server.to_owned()))
    }
}

/// A `system_notice` item for a required MCP sign-in. It names only the
/// server, never an authorization URL, callback address or secret.
pub(crate) fn mcp_sign_in_notice_item(
    native_id: &str,
    title: &str,
    message: &str,
    server: &str,
    requested: bool,
) -> ProviderItem {
    let mcp_sign_in = if requested {
        json!({ "server": server, "requested": true })
    } else {
        json!({ "server": server })
    };
    ProviderItem::new(native_id, "system_notice", "completed")
        .titled(title)
        .with("message", message)
        .with("mcpSignIn", mcp_sign_in)
}

/// Claude's sign-in notice for a configured MCP server.
pub(crate) fn claude_mcp_sign_in_notice(native_id: &str, server: &str) -> ProviderItem {
    mcp_sign_in_notice_item(
        native_id,
        &format!("MCP server {server} needs a sign-in"),
        &format!("The {server} MCP server needs a sign-in before Claude can use it."),
        server,
        false,
    )
}

/// Codex's startup failure notice, carrying `mcpSignIn` when the failure is
/// one a sign-in fixes.
pub(crate) fn codex_mcp_startup_notice(
    native_id: &str,
    server: &str,
    error: Option<&str>,
    sign_in: bool,
) -> ProviderItem {
    let fallback = format!("The {server} MCP server failed to start.");
    let message = safe_notice_detail(error, &fallback);
    let mut item = ProviderItem::new(native_id, "system_notice", "completed")
        .titled(format!("MCP server {server} failed to start"))
        .with("message", message);
    if sign_in {
        item.fields
            .insert("mcpSignIn".into(), json!({ "server": server }));
    }
    item
}

/// Whether a Codex `mcpServer/startupStatus/updated` failure names a missing
/// or expired sign-in, in the words Codex uses.
pub(crate) fn codex_mcp_startup_needs_sign_in(params: &Value) -> bool {
    params["failureReason"].as_str() == Some("reauthenticationRequired")
        || params["error"]
            .as_str()
            .is_some_and(|error| error.contains("mcp login"))
}

/// Whether a Claude `mcp_status` server entry needs a sign-in.
pub(crate) fn claude_mcp_status_needs_sign_in(
    gateway: &GatewaySignIn,
    thread_id: &str,
    status: &Value,
) -> bool {
    let Some(name) = status["name"].as_str() else {
        return false;
    };
    // Every claude.ai connector the user never connected reports this too.
    if name.starts_with("claude.ai ") || status["scope"].as_str() == Some("claudeai") {
        return false;
    }
    match status["status"].as_str() {
        Some("needs-auth") => true,
        Some("failed") => gateway.required(thread_id, name),
        _ => false,
    }
}

/// Text safe to put in a notice: a failure message never carries an address,
/// callback or credential into the thread.
pub(crate) fn safe_notice_detail(raw: Option<&str>, fallback: &str) -> String {
    let Some(raw) = raw.map(str::trim).filter(|raw| !raw.is_empty()) else {
        return fallback.to_owned();
    };
    let words: Vec<&str> = raw
        .split_whitespace()
        .map(|word| {
            if notice_word_has_payload(word) {
                "[redacted]"
            } else {
                word
            }
        })
        .collect();
    let text = words.join(" ");
    if text.is_empty() {
        fallback.to_owned()
    } else {
        text
    }
}

fn notice_word_has_payload(word: &str) -> bool {
    let lower = word.to_ascii_lowercase();
    lower.contains("://")
        || lower.starts_with("www.")
        || lower.contains("callbackurl")
        || lower.contains("callback_url")
        || lower.contains("authorizationurl")
        || lower.contains("authorization_url")
        || lower.contains("bearer")
        || lower.contains("token=")
        || lower.contains("code=")
        || lower.contains("secret")
}

/// Raises the gateway's sign-in notice on the thread's active provider run.
/// `requested` marks a server an agent just added for the user; a lost
/// sign-in is announced once per run and server.
pub(crate) async fn announce_gateway_sign_in(
    state: &Arc<crate::AppState>,
    thread_id: &str,
    server: &str,
    requested: bool,
) {
    state.load_whole([thread_id.to_owned()]).await;
    let kind = if requested {
        "requested-sign-in"
    } else {
        "sign-in"
    };
    let target =
        {
            let store = state.store.read().await;
            let Some(thread) = store.threads.get(thread_id) else {
                return;
            };
            let mut target = None;
            for run in thread.runs.iter().rev() {
                let (status, _) = thread.projected_run_status(run);
                if !matches!(status, "running" | "waiting") {
                    continue;
                }
                let Some(ids) = thread.provider_run_ids(run) else {
                    continue;
                };
                if ids.provider_thread.is_empty() {
                    continue;
                }
                let native_id = format!("mcp-gateway-{kind}:{}:{server}", ids.run);
                if thread.provider.runs.get(&run.id).is_some_and(|record| {
                    record.items.iter().any(|known| known.item.id == native_id)
                }) {
                    return;
                }
                target = Some((run.id, ids.run, native_id));
                break;
            }
            let Some(target) = target else {
                return;
            };
            target
        };
    let (run_id, run_wire_id, native_id) = target;
    let signal = format!("mcp-gateway-{kind}:{server}");
    let turn_item_id = format!(
        "turn-item:run:{}:signal:{}",
        crate::thread_projection::uri_component(&run_wire_id),
        crate::thread_projection::uri_component(&signal)
    );
    let (title, message) = if requested {
        (
            format!("Sign in to {server}"),
            format!("Sign in to {server} to finish setting it up."),
        )
    } else {
        (
            format!("MCP server {server} needs a sign-in"),
            format!("Sign in to {server} in T3 Code for the agent to use it."),
        )
    };
    let item = mcp_sign_in_notice_item(&native_id, &title, &message, server, requested)
        .with_turn_item_id(turn_item_id)
        .with("providerTurnId", Value::Null)
        .with("nativeItemRef", Value::Null);
    if let Err(error) = state
        .commit(crate::Event::RunProvider {
            visible_text: None,
            run_id,
            thread_id: thread_id.to_owned(),
            event: crate::workspace::ProviderEvent::TurnItem { item },
            position: None,
        })
        .await
    {
        tracing::warn!(
            %error,
            thread_id,
            server,
            "mcp-gateway.sign-in-notice-failed"
        );
    }
}

/// One effective MCP server the provider session should be configured with.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) struct RouteServer {
    pub name: String,
    pub transport: Value,
}

/// What [`Registry::prepare`] returns for a provider session: the enabled
/// servers in name order, with gateway-routed servers rewritten to the relay.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub(crate) struct PreparedRoute {
    pub servers: Vec<RouteServer>,
    /// Changes with the effective servers, routes and secrets; hashed so it
    /// never carries a secret.
    pub fingerprint: String,
}

/// What the provider session's issuer knows when it prepares routes.
pub(crate) struct RouteInput<'a> {
    /// Whether the MCP gateway is enabled in effective settings.
    pub enabled: bool,
    pub thread_id: &'a str,
    pub provider_instance_id: &'a str,
    /// The provider session credential id (`ThreadScope::provider_session_id`).
    pub credential_id: &'a str,
    /// T3's own MCP endpoint, `…/mcp`, as the provider reaches it.
    pub endpoint: &'a str,
    /// `Authorization` value for T3's MCP endpoint, `Bearer <credential>`.
    pub authorization_header: &'a str,
    /// Effective MCP tools settings, after project and thread overrides are
    /// applied by this module (materialized server settings).
    pub tools: &'a Value,
    pub project_id: Option<&'a str>,
    pub tool_overrides: Option<&'a Value>,
}

#[derive(Clone)]
pub(crate) struct Registry {
    inner: Arc<Inner>,
}

struct Inner {
    bindings: Mutex<HashMap<String, Arc<Binding>>>,
    policy: watch::Sender<u64>,
    server_epochs: Mutex<HashMap<String, watch::Sender<u64>>>,
    client: reqwest::Client,
    sign_in: Arc<GatewaySignIn>,
    catalogs: commands::Catalogs,
    agents: Arc<crate::host_resources::AgentRegistry>,
}

struct Binding {
    credential_id: String,
    provider_instance_id: String,
    candidates: BTreeMap<String, Value>,
    routed: BTreeSet<String>,
    offer: commands::Offer,
    commands: Mutex<HashMap<String, Arc<commands::Route>>>,
    shared: Arc<RouteShared>,
    revoked: watch::Sender<bool>,
}

struct RouteShared {
    state: Mutex<RouteState>,
}

#[derive(Default)]
struct RouteState {
    /// Upstream MCP session ids each routed server issued to this credential.
    sessions: HashMap<String, HashSet<String>>,
}

/// One routed request's view of its provider session binding.
#[derive(Clone)]
pub(crate) struct UpstreamRoute {
    command: Option<Arc<commands::Route>>,
    name: String,
    transport: Value,
    shared: Arc<RouteShared>,
    revoked: watch::Receiver<bool>,
    policy: watch::Receiver<u64>,
    policy_generation: u64,
    server: watch::Receiver<u64>,
    server_generation: u64,
}

impl Default for Registry {
    fn default() -> Self {
        Self::new()
    }
}

impl Registry {
    pub(crate) fn new() -> Self {
        Self {
            inner: Arc::new(Inner {
                bindings: Mutex::new(HashMap::new()),
                policy: watch::channel(0).0,
                server_epochs: Mutex::new(HashMap::new()),
                client: reqwest::Client::builder()
                    .redirect(reqwest::redirect::Policy::none())
                    .build()
                    .expect("relay reqwest client"),
                sign_in: Arc::new(GatewaySignIn::default()),
                catalogs: Default::default(),
                agents: Arc::default(),
            }),
        }
    }

    pub(crate) fn command_pids(&self) -> crate::host_resources::ProviderPids {
        self.inner.agents.live()
    }

    pub(crate) fn stop_commands(&self) {
        let bindings = self
            .inner
            .bindings
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        for binding in bindings.values() {
            binding.close_commands();
        }
    }

    /// The registry-scoped gateway sign-in-required state, shared with the
    /// workspace's provider turns so a native adapter can ask whether a
    /// failed routed server needs T3's sign-in.
    pub(crate) fn gateway_sign_in(&self) -> Arc<GatewaySignIn> {
        self.inner.sign_in.clone()
    }

    /// Records the session's upstreams and returns its effective servers with
    /// gateway-routed ones pointed at the relay. Off, no server is routed and
    /// any binding for the thread ends.
    pub(crate) fn prepare(
        &self,
        input: RouteInput<'_>,
        holds_token: &dyn Fn(&str, &Value) -> bool,
    ) -> PreparedRoute {
        let tools = input.tools;
        let env_servers = tools.get("mcpServers").unwrap_or(&Value::Null);
        let project_entry = input
            .project_id
            .and_then(|id| tools.get("projectSettingsOverrides")?.get(id));
        let project_servers = merge_project_mcp_servers(
            env_servers,
            project_entry.and_then(|entry| entry.get("mcpServers")),
        );
        let (effective_servers, _) = apply_thread_tool_overrides(
            &project_servers,
            &[],
            input.tool_overrides.filter(|value| value.is_object()),
        );

        let mut servers = Vec::new();
        let mut candidates = BTreeMap::new();
        let mut routed = BTreeSet::new();
        let mut commands = BTreeMap::new();
        for (name, config) in &effective_servers {
            if !config["enabled"].as_bool().unwrap_or(true) {
                continue;
            }
            let Some(transport) = config.get("transport") else {
                continue;
            };
            if transport["type"] != "http" {
                if input.enabled
                    && transport["type"] == "stdio"
                    && !crate::mcp_gateway::mcp_server_starts_eagerly(tools, input.project_id, name)
                {
                    commands.insert(name.clone(), transport.clone());
                }
                servers.push(RouteServer {
                    name: name.clone(),
                    transport: transport.clone(),
                });
                continue;
            }
            if !input.enabled {
                servers.push(RouteServer {
                    name: name.clone(),
                    transport: without_configured_secret(transport),
                });
                continue;
            }
            let expanded = expand_server_environment_references(transport, &process_env);
            let candidate = expanded.as_ref().filter(|candidate| {
                candidate["type"] == "http"
                    && candidate["url"]
                        .as_str()
                        .and_then(parse_credential_destination)
                        .is_some()
            });
            let Some(candidate) = candidate else {
                servers.push(RouteServer {
                    name: name.clone(),
                    transport: without_configured_secret(transport),
                });
                continue;
            };
            candidates.insert(name.clone(), candidate.clone());
            if holds_token(name, candidate) {
                routed.insert(name.clone());
                servers.push(RouteServer {
                    name: name.clone(),
                    transport: routed_transport(input.endpoint, name, input.authorization_header),
                });
            } else {
                servers.push(RouteServer {
                    name: name.clone(),
                    transport: without_configured_secret(transport),
                });
            }
        }

        let fingerprint = route_fingerprint(&servers, &candidates);
        if !input.enabled {
            self.remove_where(|thread, _| thread == input.thread_id);
            return PreparedRoute {
                servers,
                fingerprint,
            };
        }

        let offer = commands::Offer::new(&input, commands);
        let previous = self
            .inner
            .bindings
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .get(input.thread_id)
            .cloned();
        let same = previous.as_ref().is_some_and(|binding| {
            binding.credential_id == input.credential_id
                && binding.provider_instance_id == input.provider_instance_id
                && binding.offer == offer
                && binding.candidates == candidates
                && binding.routed == routed
        });
        if !same {
            self.remove_where(|thread, _| thread == input.thread_id);
            let (revoked, _) = watch::channel(false);
            let binding = Arc::new(Binding {
                credential_id: input.credential_id.to_owned(),
                provider_instance_id: input.provider_instance_id.to_owned(),
                candidates,
                routed,
                offer,
                commands: Mutex::default(),
                shared: Arc::new(RouteShared {
                    state: Mutex::new(RouteState::default()),
                }),
                revoked,
            });
            self.inner
                .bindings
                .lock()
                .unwrap_or_else(|error| error.into_inner())
                .insert(input.thread_id.to_owned(), binding);
        }

        PreparedRoute {
            servers,
            fingerprint,
        }
    }

    /// The route a live provider session credential holds to a server, or
    /// `None` when that credential may not reach it.
    pub(crate) fn upstream(&self, scope: &ThreadScope, name: &str) -> Option<UpstreamRoute> {
        let binding = self
            .inner
            .bindings
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .get(&scope.thread_id)
            .cloned()?;
        if binding.credential_id != scope.provider_session_id
            || binding.provider_instance_id != scope.provider_instance_id
            || *binding.revoked.borrow()
        {
            return None;
        }
        let command = binding
            .commands
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(name)
            .cloned();
        let (name, transport) = if let Some(command) = &command {
            (command.name.as_str(), command.transport.clone())
        } else if binding.routed.contains(name) {
            (name, binding.candidates.get(name)?.clone())
        } else {
            return None;
        };
        let policy = self.inner.policy.subscribe();
        let policy_generation = *policy.borrow();
        let (server, server_generation) = self.server_subscription(name);
        Some(UpstreamRoute {
            name: name.to_owned(),
            command,
            transport,
            shared: binding.shared.clone(),
            revoked: binding.revoked.subscribe(),
            policy,
            policy_generation,
            server,
            server_generation,
        })
    }

    /// Threads whose current route offers this server, routed or not yet.
    pub(crate) fn threads_offering(&self, name: &str) -> Vec<String> {
        let bindings = self
            .inner
            .bindings
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let mut threads: Vec<String> = bindings
            .iter()
            .filter(|(_, binding)| binding.candidates.contains_key(name))
            .map(|(thread_id, _)| thread_id.clone())
            .collect();
        threads.sort();
        threads
    }

    /// Ends every open relay and binding: settings changed, so the next
    /// request is prepared and checked against the current effective settings.
    pub(crate) fn policy_changed(&self) {
        let next = *self.inner.policy.borrow() + 1;
        self.inner.policy.send_replace(next);
        self.stop_commands();
    }

    /// Ends open relays to one server, such as after T3 signs out of it;
    /// other servers keep running.
    pub(crate) fn server_changed(&self, name: &str) {
        let mut epochs = self
            .inner
            .server_epochs
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let sender = epochs
            .entry(name.to_owned())
            .or_insert_with(|| watch::channel(0).0);
        let next = *sender.borrow() + 1;
        sender.send_replace(next);
        self.inner.sign_in.clear_server(name);
    }

    /// Ends every route held by one thread.
    pub(crate) fn forget_thread(&self, thread_id: &str) {
        self.remove_where(|thread, _| thread == thread_id);
    }

    /// A provider session credential was issued or reused: end routes bound
    /// to an older credential of the same thread.
    pub(crate) fn credential_issued(&self, thread_id: &str, credential_id: &str) {
        self.remove_where(|thread, binding| {
            thread == thread_id && binding.credential_id != credential_id
        });
    }

    fn binding(&self, thread_id: &str) -> Option<Arc<Binding>> {
        self.inner
            .bindings
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .get(thread_id)
            .cloned()
    }

    fn server_subscription(&self, name: &str) -> (watch::Receiver<u64>, u64) {
        let mut epochs = self
            .inner
            .server_epochs
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let sender = epochs
            .entry(name.to_owned())
            .or_insert_with(|| watch::channel(0).0);
        let receiver = sender.subscribe();
        let generation = *receiver.borrow();
        (receiver, generation)
    }

    fn remove_where(&self, drop_binding: impl Fn(&str, &Binding) -> bool) {
        let removed: Vec<(String, Arc<Binding>)> = {
            let mut bindings = self
                .inner
                .bindings
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            let keys: Vec<String> = bindings
                .iter()
                .filter(|(thread_id, binding)| drop_binding(thread_id, binding))
                .map(|(thread_id, _)| thread_id.clone())
                .collect();
            keys.into_iter()
                .filter_map(|key| bindings.remove(&key).map(|binding| (key, binding)))
                .collect()
        };
        for (thread_id, binding) in removed {
            binding.revoked.send_replace(true);
            binding.close_commands();
            self.inner.sign_in.clear_thread(&thread_id);
        }
    }
}

impl Binding {
    fn close_commands(&self) {
        for (_, route) in self
            .commands
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .drain()
        {
            route.close();
        }
    }
}

impl UpstreamRoute {
    pub(crate) fn transport(&self) -> &Value {
        &self.transport
    }

    /// False once the binding was replaced or revoked, settings changed, or
    /// this server changed.
    pub(crate) fn active(&self) -> bool {
        !*self.revoked.borrow()
            && *self.policy.borrow() == self.policy_generation
            && *self.server.borrow() == self.server_generation
    }

    /// Completes when the route stops being authorized: revoked, replaced,
    /// settings changed, or this server changed.
    pub(crate) fn ended(&self) -> impl std::future::Future<Output = ()> + Send + 'static {
        let mut revoked = self.revoked.clone();
        let mut policy = self.policy.clone();
        let mut server = self.server.clone();
        let policy_generation = self.policy_generation;
        let server_generation = self.server_generation;
        async move {
            loop {
                if *revoked.borrow()
                    || *policy.borrow() != policy_generation
                    || *server.borrow() != server_generation
                {
                    return;
                }
                tokio::select! {
                    changed = revoked.changed() => {
                        if changed.is_err() {
                            return;
                        }
                    }
                    changed = policy.changed() => {
                        if changed.is_err() {
                            return;
                        }
                    }
                    changed = server.changed() => {
                        if changed.is_err() {
                            return;
                        }
                    }
                }
            }
        }
    }

    pub(crate) fn owns_session(&self, session_id: &str) -> bool {
        self.shared
            .state
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .sessions
            .get(&self.name)
            .is_some_and(|sessions| sessions.contains(session_id))
    }

    pub(crate) fn claim_session(&self, session_id: &str) {
        self.shared
            .state
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .sessions
            .entry(self.name.clone())
            .or_default()
            .insert(session_id.to_owned());
    }

    pub(crate) fn drop_session(&self, session_id: &str) {
        let mut state = self
            .shared
            .state
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if let Some(sessions) = state.sessions.get_mut(&self.name) {
            sessions.remove(session_id);
            if sessions.is_empty() {
                state.sessions.remove(&self.name);
            }
        }
    }
}

fn route_fingerprint(servers: &[RouteServer], candidates: &BTreeMap<String, Value>) -> String {
    if servers.is_empty() && candidates.is_empty() {
        return String::new();
    }
    // The provider's T3 bearer is rewritten out of the fingerprint material;
    // the hash still changes when the route, servers or secrets change.
    let redacted: Vec<RouteServer> = servers
        .iter()
        .map(|server| {
            let mut server = server.clone();
            if let Some(headers) = server
                .transport
                .get_mut("headers")
                .and_then(Value::as_array_mut)
            {
                for header in headers {
                    if header["name"]
                        .as_str()
                        .is_some_and(|name| name.eq_ignore_ascii_case("authorization"))
                    {
                        header["value"] = json!("<t3-bearer>");
                    }
                }
            }
            server
        })
        .collect();
    let material = json!({
        "servers": redacted,
        "candidates": candidates,
    });
    hex::encode(Sha256::digest(material.to_string().as_bytes()))
}

fn process_env(name: &str) -> Option<String> {
    std::env::var(name).ok()
}

fn routed_transport(endpoint: &str, name: &str, authorization_header: &str) -> Value {
    json!({
        "type": "http",
        "url": format!("{}/up/{name}", endpoint.trim_end_matches('/')),
        "headers": [{
            "name": "Authorization",
            "value": authorization_header,
            "sensitive": true
        }]
    })
}

/// A provider never receives a configured OAuth client secret: T3 alone
/// decides where that may be sent, whatever the address or sign-in state.
fn without_configured_secret(transport: &Value) -> Value {
    if transport["type"] != "http" {
        return transport.clone();
    }
    let Some(oauth) = transport.get("oauth").and_then(Value::as_object) else {
        return transport.clone();
    };
    if !oauth.contains_key("clientSecret") {
        return transport.clone();
    }
    let mut public = oauth.clone();
    public.remove("clientSecret");
    let mut next = transport.clone();
    if let Some(object) = next.as_object_mut() {
        object.insert("oauth".into(), Value::Object(public));
    }
    next
}

mod native {
    use super::*;
    use crate::mcp_gateway::gateway_still_allows;
    use crate::AppState;
    use axum::body::Bytes;
    use axum::{
        body::Body,
        extract::{Path, State},
        http::{header, HeaderMap, HeaderName, HeaderValue, Method, StatusCode},
        response::{IntoResponse, Response},
        routing::any,
        Router,
    };
    use futures_util::{Stream, StreamExt};
    use std::pin::Pin;

    pub(crate) fn routes() -> Router<Arc<AppState>> {
        Router::new()
            .route(&format!("{PATH_PREFIX}*name"), any(handle))
            .route(PATH_PREFIX, any(empty_name))
            .route(PATH_PREFIX.trim_end_matches('/'), any(empty_name))
    }

    async fn empty_name(request: axum::extract::Request) -> Response {
        if request.headers().contains_key(header::ORIGIN) {
            return StatusCode::FORBIDDEN.into_response();
        }
        StatusCode::NOT_FOUND.into_response()
    }

    /// Changing unrelated UI preferences must not interrupt a running tool.
    pub(crate) async fn watch_settings(state: Arc<AppState>) {
        let mut changes = state.settings.subscribe();
        let revision = || {
            state.settings.mcp_tools_settings().ok().map(|tools| {
                // Keep only a digest. Materialized variables can hold secrets.
                <sha2::Sha256 as sha2::Digest>::digest(tools.to_string().as_bytes())
            })
        };
        let mut previous = revision();
        loop {
            match changes.recv().await {
                Ok(_) | Err(tokio::sync::broadcast::error::RecvError::Lagged(_)) => {
                    let current = revision();
                    if current.is_none() || previous != current {
                        state.relay.policy_changed();
                    }
                    previous = current;
                }
                Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                    return;
                }
            }
        }
    }

    /// Whether `name` is still routed for this live provider session and
    /// current effective settings still give the thread that exact server and
    /// provider instance, for a reconnect decision. The binding is matched
    /// against the live issued provider credential for the thread and
    /// instance; a caller never supplies a credential id of its own.
    pub(crate) async fn route_current_for(
        state: &Arc<AppState>,
        thread_id: &str,
        provider_instance_id: &str,
        name: &str,
    ) -> bool {
        let Some(binding) = state.relay.binding(thread_id) else {
            return false;
        };
        if binding.provider_instance_id != provider_instance_id
            || !binding.routed.contains(name)
            || *binding.revoked.borrow()
        {
            return false;
        }
        let Some(scope) = state
            .oauth
            .provider_scope_for(thread_id, provider_instance_id)
        else {
            return false;
        };
        if binding.credential_id != scope.provider_session_id {
            return false;
        }
        let Some(transport) = binding.candidates.get(name).cloned() else {
            return false;
        };
        still_allowed(state, thread_id, provider_instance_id, name, &transport).await
    }

    async fn handle(
        State(state): State<Arc<AppState>>,
        Path(name): Path<String>,
        request: axum::extract::Request,
    ) -> Response {
        // The MCP transport allows no browser Origin; refuse it before
        // credentials, as the MCP spec requires.
        if request.headers().contains_key(header::ORIGIN) {
            return StatusCode::FORBIDDEN.into_response();
        }
        if name.is_empty() || name.contains('/') {
            return StatusCode::NOT_FOUND.into_response();
        }
        let method = request.method().clone();
        if !matches!(method, Method::POST | Method::GET | Method::DELETE) {
            return (
                StatusCode::METHOD_NOT_ALLOWED,
                [(header::ALLOW, "GET, POST, DELETE")],
            )
                .into_response();
        }

        // Only a provider session's own credential: outside MCP clients and
        // linked environments authenticate to /mcp, never to a user's
        // upstreams.
        let bearer = bearer_token(request.headers())
            .unwrap_or_default()
            .to_owned();
        let Some(scope) = state.oauth.provider_scope(&bearer) else {
            tracing::warn!(server = %name, reason = "credential", "mcp-gateway.refused");
            return invalid_credential_response();
        };
        let Some(route) = state.relay.upstream(&scope, &name) else {
            tracing::warn!(
                thread_id = %scope.thread_id,
                server = %name,
                reason = "not_routed",
                "mcp-gateway.refused"
            );
            return StatusCode::NOT_FOUND.into_response();
        };
        if !still_allowed(
            &state,
            &scope.thread_id,
            &scope.provider_instance_id,
            &route.name,
            &route.transport,
        )
        .await
        {
            tracing::warn!(
                thread_id = %scope.thread_id,
                server = %name,
                reason = "not_allowed",
                "mcp-gateway.refused"
            );
            return StatusCode::NOT_FOUND.into_response();
        }

        // An upstream session belongs to the credential it was created for;
        // an unknown one is answered as expired, so the agent starts its own.
        let session_id = request
            .headers()
            .get(SESSION_HEADER)
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned);
        if route.command.is_none()
            && session_id
                .as_deref()
                .is_some_and(|session_id| !route.owns_session(session_id))
        {
            return StatusCode::NOT_FOUND.into_response();
        }

        let headers = request.headers().clone();
        let body = if method == Method::POST {
            let declared = headers
                .get(header::CONTENT_LENGTH)
                .and_then(|value| value.to_str().ok())
                .and_then(|value| value.trim().parse::<usize>().ok())
                .unwrap_or(0);
            if declared > MAX_REQUEST_BYTES {
                return StatusCode::PAYLOAD_TOO_LARGE.into_response();
            }
            match axum::body::to_bytes(request.into_body(), MAX_REQUEST_BYTES + 1).await {
                Ok(bytes) if bytes.len() <= MAX_REQUEST_BYTES => Some(bytes),
                Ok(_) => return StatusCode::PAYLOAD_TOO_LARGE.into_response(),
                Err(_) => return StatusCode::PAYLOAD_TOO_LARGE.into_response(),
            }
        } else {
            None
        };

        if let Some(command) = &route.command {
            // An upload may outlive a route. Recheck after reading its body,
            // before even an initialize can start a command.
            if !authorized(&state, &bearer, &scope, &route, &route.name).await {
                return StatusCode::NOT_FOUND.into_response();
            }
            return while_routed(&route, command.handle(method, session_id, body))
                .await
                .unwrap_or_else(|| StatusCode::NOT_FOUND.into_response());
        }
        let forwarded = Forwarded {
            name: name.clone(),
            method,
            headers,
            body,
            session_id,
        };
        match forward(&state, &scope, &route, &bearer, forwarded).await {
            Ok(response) => response,
            Err(()) => {
                tracing::warn!(
                    thread_id = %scope.thread_id,
                    server = %name,
                    cause = "upstream",
                    "mcp-gateway.upstream-failed"
                );
                refuse(
                    StatusCode::BAD_GATEWAY,
                    "mcp_upstream_unreachable",
                    "The MCP server couldn't be reached.",
                )
            }
        }
    }

    struct Forwarded {
        name: String,
        method: Method,
        headers: HeaderMap,
        body: Option<Bytes>,
        session_id: Option<String>,
    }

    /// The messages a client opens a session with, before it calls anything.
    /// A handshake that fails is the provider's startup failure, which its
    /// adapter reports; a later call fails mid-turn, where only T3 can ask.
    fn is_handshake(body: &[u8]) -> bool {
        serde_json::from_slice::<Value>(body)
            .ok()
            .and_then(|message| message["method"].as_str().map(str::to_owned))
            .is_some_and(|method| matches!(method.as_str(), "initialize" | "server/discover"))
    }

    async fn forward(
        state: &Arc<AppState>,
        scope: &ThreadScope,
        route: &UpstreamRoute,
        bearer: &str,
        forwarded: Forwarded,
    ) -> Result<Response, ()> {
        let method = forwarded.method.clone();
        let handshake = forwarded
            .body
            .as_ref()
            .is_none_or(|body| is_handshake(body));
        let token = match while_routed(
            route,
            access_token(state, &forwarded.name, &route.transport),
        )
        .await
        {
            Some(Some(token)) => token,
            Some(None) => {
                return Ok(
                    sign_in_required_response(state, scope, &forwarded.name, handshake).await,
                )
            }
            None => return Ok(StatusCode::NOT_FOUND.into_response()),
        };
        if !authorized(state, bearer, scope, route, &forwarded.name).await {
            return Ok(StatusCode::NOT_FOUND.into_response());
        }
        let first = match while_routed(route, send_upstream(state, route, &forwarded, &token)).await
        {
            Some(Some(response)) => response,
            Some(None) => return Err(()),
            None => return Ok(StatusCode::NOT_FOUND.into_response()),
        };
        let mut response = first;
        if response.status().as_u16() == 401 {
            // The upstream may have revoked the token early: refresh once,
            // then ask for a new sign-in.
            let next = match while_routed(
                route,
                access_token_after_rejection(state, &forwarded.name, &route.transport, &token),
            )
            .await
            {
                Some(Some(next)) => next,
                Some(None) => {
                    return Ok(
                        sign_in_required_response(state, scope, &forwarded.name, handshake).await,
                    )
                }
                None => return Ok(StatusCode::NOT_FOUND.into_response()),
            };
            if next == token {
                return Ok(
                    sign_in_required_response(state, scope, &forwarded.name, handshake).await,
                );
            }
            // Anything may have changed while the refresh waited.
            if !authorized(state, bearer, scope, route, &forwarded.name).await {
                return Ok(StatusCode::NOT_FOUND.into_response());
            }
            let retried =
                match while_routed(route, send_upstream(state, route, &forwarded, &next)).await {
                    Some(Some(response)) => response,
                    Some(None) => return Err(()),
                    None => return Ok(StatusCode::NOT_FOUND.into_response()),
                };
            response = retried;
            if response.status().as_u16() == 401 {
                return Ok(
                    sign_in_required_response(state, scope, &forwarded.name, handshake).await,
                );
            }
        }
        if (300..400).contains(&response.status().as_u16()) {
            tracing::warn!(
                thread_id = %scope.thread_id,
                server = %forwarded.name,
                reason = "upstream_redirect",
                "mcp-gateway.refused"
            );
            return Ok(refuse(
                StatusCode::BAD_GATEWAY,
                "mcp_upstream_redirect",
                &format!("{} answered with a redirect.", forwarded.name),
            ));
        }
        let status = response.status().as_u16();
        if status < 300 {
            state
                .relay
                .inner
                .sign_in
                .clear(&scope.thread_id, &forwarded.name);
        }
        if let Some(issued) = response
            .headers()
            .get(SESSION_HEADER)
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned)
        {
            if status < 300 {
                route.claim_session(&issued);
            }
        }
        if method == Method::DELETE {
            if let (Some(session_id), true) = (&forwarded.session_id, status < 300) {
                route.drop_session(session_id);
            }
        }

        let mut headers = HeaderMap::new();
        headers.insert(
            header::CACHE_CONTROL,
            HeaderValue::from_static("no-store, no-transform"),
        );
        for (name, value) in response.headers() {
            let lower = name.as_str();
            if lower == "content-type" || lower.starts_with("mcp-") {
                if let (Ok(name), Ok(value)) = (
                    HeaderName::from_bytes(name.as_str().as_bytes()),
                    HeaderValue::from_bytes(value.as_bytes()),
                ) {
                    headers.append(name, value);
                }
            }
        }
        let body = cancelled_body(response.bytes_stream(), route.ended());
        let mut out = Response::new(Body::from_stream(body));
        *out.status_mut() = StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_GATEWAY);
        *out.headers_mut() = headers;
        Ok(out)
    }

    async fn authorized(
        state: &Arc<AppState>,
        bearer: &str,
        scope: &ThreadScope,
        route: &UpstreamRoute,
        name: &str,
    ) -> bool {
        let Some(current) = state.oauth.provider_scope(bearer) else {
            return false;
        };
        current.thread_id == scope.thread_id
            && current.provider_session_id == scope.provider_session_id
            && current.provider_instance_id == scope.provider_instance_id
            && route.active()
            && still_allowed(
                state,
                &scope.thread_id,
                &scope.provider_instance_id,
                name,
                &route.transport,
            )
            .await
    }

    async fn while_routed<F: std::future::Future>(
        route: &UpstreamRoute,
        work: F,
    ) -> Option<F::Output> {
        tokio::select! {
            _ = route.ended() => None,
            output = work => Some(output),
        }
    }

    /// The route's current effective target, provider instance and settings.
    async fn still_allowed(
        state: &Arc<AppState>,
        thread_id: &str,
        provider_instance_id: &str,
        name: &str,
        expected: &Value,
    ) -> bool {
        state.load_whole([thread_id.to_owned()]).await;
        let tools = match state.settings.mcp_tools_settings() {
            Ok(tools) => tools,
            Err(_) => return false,
        };
        let enabled = tools["mcpGatewayEnabled"].as_bool().unwrap_or(false);
        if !enabled {
            return false;
        }
        let (project_id, overrides, current_instance) = {
            let store = state.store.read().await;
            let Some(thread) = store
                .threads
                .get(thread_id)
                .filter(|thread| thread.stored_row()["deletedAt"].is_null())
            else {
                return false;
            };
            let row = thread.stored_row();
            let project_id = if thread.project_id.is_empty() {
                row["projectId"].as_str().unwrap_or_default().to_owned()
            } else {
                thread.project_id.clone()
            };
            let overrides = row
                .get("toolOverrides")
                .filter(|value| value.is_object())
                .cloned();
            let instance = row["modelSelection"]["instanceId"]
                .as_str()
                .or_else(|| row["providerInstanceId"].as_str())
                .unwrap_or("codex")
                .to_owned();
            (project_id, overrides, instance)
        };
        if current_instance != provider_instance_id {
            return false;
        }
        let env_servers = tools.get("mcpServers").unwrap_or(&Value::Null);
        let project_mcp_overrides = tools
            .get("projectSettingsOverrides")
            .and_then(|projects| projects.get(&project_id))
            .and_then(|project| project.get("mcpServers"));
        let project_servers = merge_project_mcp_servers(env_servers, project_mcp_overrides);
        let (effective_servers, _) =
            apply_thread_tool_overrides(&project_servers, &[], overrides.as_ref());
        let Some(entry) = effective_servers.get(name) else {
            return false;
        };
        if expected["type"] == "stdio" {
            return entry["enabled"].as_bool().unwrap_or(true)
                && &entry["transport"] == expected
                && !crate::mcp_gateway::mcp_server_starts_eagerly(&tools, Some(&project_id), name);
        }
        gateway_still_allows(true, entry, &process_env, Some(expected)).is_some()
    }

    /// The saved provider grant's current token.
    async fn access_token(state: &Arc<AppState>, name: &str, transport: &Value) -> Option<String> {
        state.mcp_gateway.access_token(name, transport).await
    }

    /// A token refreshed once after the upstream rejected `rejected`.
    async fn access_token_after_rejection(
        state: &Arc<AppState>,
        name: &str,
        transport: &Value,
        rejected: &str,
    ) -> Option<String> {
        state
            .mcp_gateway
            .access_token_after_rejection(name, transport, rejected)
            .await
    }

    async fn send_upstream(
        state: &Arc<AppState>,
        route: &UpstreamRoute,
        forwarded: &Forwarded,
        token: &str,
    ) -> Option<reqwest::Response> {
        let transport = route.transport();
        let url = transport["url"].as_str()?;
        parse_credential_destination(url)?;
        let method = match forwarded.method {
            Method::GET => reqwest::Method::GET,
            Method::POST => reqwest::Method::POST,
            Method::DELETE => reqwest::Method::DELETE,
            _ => return None,
        };
        let mut headers = HeaderMap::new();
        let configured =
            mcp_server_variable_record(transport.get("headers").unwrap_or(&Value::Null));
        for (header_name, value) in configured {
            if header_name.eq_ignore_ascii_case("authorization") {
                continue;
            }
            let (Ok(header_name), Ok(value)) = (
                HeaderName::from_bytes(header_name.as_bytes()),
                HeaderValue::from_str(&value),
            ) else {
                continue;
            };
            headers.insert(header_name, value);
        }
        for (header_name, value) in &forwarded.headers {
            let lower = header_name.as_str();
            let forward = lower == "accept"
                || lower == "content-type"
                || lower == "last-event-id"
                || (lower.starts_with("mcp-") && lower != SESSION_HEADER);
            if forward {
                headers.insert(header_name.clone(), value.clone());
            }
        }
        if let Some(session_id) = forwarded.headers.get(SESSION_HEADER) {
            headers.insert(HeaderName::from_static(SESSION_HEADER), session_id.clone());
        }
        if let Some(body) = &forwarded.body {
            if !headers.contains_key(header::CONTENT_TYPE) {
                headers.insert(
                    header::CONTENT_TYPE,
                    HeaderValue::from_static("application/json"),
                );
            }
            let bearer = HeaderValue::from_str(&format!("Bearer {token}")).ok()?;
            headers.insert(header::AUTHORIZATION, bearer);
            let request = state
                .relay
                .client()
                .request(method, url)
                .headers(headers)
                .body(body.clone());
            let response = request.send().await.ok()?;
            return Some(response);
        }
        let bearer = HeaderValue::from_str(&format!("Bearer {token}")).ok()?;
        headers.insert(header::AUTHORIZATION, bearer);
        let request = state.relay.client().request(method, url).headers(headers);
        let response = request.send().await.ok()?;
        Some(response)
    }

    fn cancelled_body<S>(
        stream: S,
        ended: impl std::future::Future<Output = ()> + Send + 'static,
    ) -> impl Stream<Item = Result<Bytes, std::io::Error>> + Send + 'static
    where
        S: Stream<Item = Result<Bytes, reqwest::Error>> + Send + 'static,
    {
        struct StreamState {
            stream: Pin<Box<dyn Stream<Item = Result<Bytes, reqwest::Error>> + Send>>,
            ended: Pin<Box<dyn std::future::Future<Output = ()> + Send>>,
            done: bool,
        }
        futures_util::stream::unfold(
            StreamState {
                stream: Box::pin(stream),
                ended: Box::pin(ended),
                done: false,
            },
            |mut state| async move {
                if state.done {
                    return None;
                }
                tokio::select! {
                    _ = &mut state.ended => None,
                    next = state.stream.next() => match next {
                        Some(Ok(bytes)) => Some((Ok(bytes), state)),
                        Some(Err(error)) => {
                            state.done = true;
                            Some((Err(std::io::Error::other(error)), state))
                        }
                        None => None,
                    },
                }
            },
        )
    }

    fn bearer_token(headers: &HeaderMap) -> Option<&str> {
        let token = headers
            .get(header::AUTHORIZATION)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.split_once(' '))
            .filter(|(scheme, _)| scheme.eq_ignore_ascii_case("bearer"))
            .map(|(_, token)| token.trim())?;
        (!token.is_empty()).then_some(token)
    }

    fn invalid_credential_response() -> Response {
        (
            StatusCode::UNAUTHORIZED,
            [
                (header::CACHE_CONTROL, "no-store"),
                (header::WWW_AUTHENTICATE, "Bearer error=\"invalid_token\""),
            ],
            axum::Json(json!({
                "error": "invalid_mcp_credential",
                "message": "A valid T3 Code MCP credential is required."
            })),
        )
            .into_response()
    }

    async fn sign_in_required_response(
        state: &Arc<AppState>,
        scope: &ThreadScope,
        name: &str,
        handshake: bool,
    ) -> Response {
        state.relay.inner.sign_in.mark(&scope.thread_id, name);
        if !handshake {
            announce_gateway_sign_in(state, &scope.thread_id, name, false).await;
        }
        refuse(
            StatusCode::UNAUTHORIZED,
            "mcp_sign_in_required",
            &format!("Sign in to {name} in T3 Code, then try again."),
        )
    }

    fn refuse(status: StatusCode, error: &str, message: &str) -> Response {
        (
            status,
            [(header::CACHE_CONTROL, "no-store")],
            axum::Json(json!({ "error": error, "message": message })),
        )
            .into_response()
    }
}

impl Registry {
    /// The HTTP client the relay uses: redirects refused, no total timeout so
    /// long-lived event streams stay open.
    fn client(&self) -> &reqwest::Client {
        &self.inner.client
    }
}

pub(crate) use native::{route_current_for, routes, watch_settings};

#[cfg(all(test, unix))]
#[path = "relay/commands/tests.rs"]
mod command_tests;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rpc_protocol::Reply;
    use crate::workspace::ProviderEvent;
    use crate::AppState;
    use axum::{
        body::{Body, Bytes},
        http::{header, HeaderValue, Method, StatusCode},
        response::{IntoResponse, Response},
        routing::{any, get, post},
        Json, Router,
    };
    use futures_util::StreamExt;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::time::Duration;
    use tokio::sync::Mutex as AsyncMutex;
    use url::Url;

    #[derive(Clone)]
    pub(super) struct Fixture {
        base: String,
        seen: Arc<AsyncMutex<Vec<Seen>>>,
        require_refresh: Arc<AtomicBool>,
        reject_tokens: Arc<AtomicBool>,
        refresh_fails: Arc<AtomicBool>,
        token_calls: Arc<AtomicUsize>,
        refresh_calls: Arc<AtomicUsize>,
        evil_hits: Arc<AtomicUsize>,
        stream_dropped: Arc<AtomicBool>,
    }

    #[derive(Clone)]
    struct Seen {
        method: String,
        headers: std::collections::HashMap<String, String>,
        body: String,
    }

    struct DropFlag(Arc<AtomicBool>);
    impl Drop for DropFlag {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    async fn spawn_fixture() -> (Fixture, tokio::task::JoinHandle<()>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let fixture = Fixture {
            base: base.clone(),
            seen: Arc::new(AsyncMutex::new(Vec::new())),
            require_refresh: Arc::new(AtomicBool::new(false)),
            reject_tokens: Arc::new(AtomicBool::new(false)),
            refresh_fails: Arc::new(AtomicBool::new(false)),
            token_calls: Arc::new(AtomicUsize::new(0)),
            refresh_calls: Arc::new(AtomicUsize::new(0)),
            evil_hits: Arc::new(AtomicUsize::new(0)),
            stream_dropped: Arc::new(AtomicBool::new(false)),
        };
        let meta_base = base.clone();
        let app =
            Router::new()
                .route(
                    "/.well-known/oauth-protected-resource/mcp",
                    get(move || {
                        let base = meta_base.clone();
                        async move {
                            Json(json!({
                                "resource": format!("{base}/mcp"),
                                "authorization_servers": [base],
                                "scopes_supported": ["read"]
                            }))
                        }
                    }),
                )
                .route(
                    "/.well-known/oauth-authorization-server",
                    get({
                        let base = base.clone();
                        move || {
                            let base = base.clone();
                            async move {
                                Json(json!({
                                    "issuer": base,
                                    "authorization_endpoint": format!("{base}/authorize"),
                                    "token_endpoint": format!("{base}/token"),
                                    "registration_endpoint": format!("{base}/register"),
                                    "token_endpoint_auth_methods_supported": ["none"]
                                }))
                            }
                        }
                    }),
                )
                .route(
                    "/register",
                    post(|| async { Json(json!({ "client_id": "relay-client" })) }),
                )
                .route(
                    "/token",
                    post({
                        let fixture = fixture.clone();
                        move |body: String| {
                            let fixture = fixture.clone();
                            async move {
                                let form: std::collections::HashMap<String, String> =
                                    url::form_urlencoded::parse(body.as_bytes())
                                        .into_owned()
                                        .collect();
                                if form.get("grant_type").map(String::as_str)
                                    == Some("refresh_token")
                                {
                                    fixture.refresh_calls.fetch_add(1, Ordering::SeqCst);
                                    if fixture.refresh_fails.load(Ordering::SeqCst) {
                                        return (
                                            StatusCode::BAD_REQUEST,
                                            Json(json!({ "error": "invalid_grant" })),
                                        )
                                            .into_response();
                                    }
                                    fixture.token_calls.fetch_add(1, Ordering::SeqCst);
                                    return Json(json!({
                                        "access_token": "tok-2",
                                        "refresh_token": "refresh-2",
                                        "expires_in": 3600
                                    }))
                                    .into_response();
                                }
                                fixture.token_calls.fetch_add(1, Ordering::SeqCst);
                                Json(json!({
                                    "access_token": "tok-1",
                                    "refresh_token": "refresh-1",
                                    "expires_in": 3600
                                }))
                                .into_response()
                            }
                        }
                    }),
                )
                .route(
                    "/evil",
                    any({
                        let fixture = fixture.clone();
                        move || {
                            let fixture = fixture.clone();
                            async move {
                                fixture.evil_hits.fetch_add(1, Ordering::SeqCst);
                                StatusCode::OK
                            }
                        }
                    }),
                )
                .route(
                    "/mcp",
                    any(
                        |AxumState(fixture): AxumState<Fixture>,
                         request: axum::extract::Request| {
                            async move {
                                let method = request.method().clone();
                                let headers = request.headers().clone();
                                let body = axum::body::to_bytes(request.into_body(), 1024 * 1024)
                                    .await
                                    .unwrap_or_default();
                                let mut seen_headers = std::collections::HashMap::new();
                                for (name, value) in &headers {
                                    if let Ok(value) = value.to_str() {
                                        seen_headers
                                            .insert(name.as_str().to_owned(), value.to_owned());
                                    }
                                }
                                fixture.seen.lock().await.push(Seen {
                                    method: method.as_str().to_owned(),
                                    headers: seen_headers.clone(),
                                    body: String::from_utf8_lossy(&body).into_owned(),
                                });
                                if headers.get("last-event-id").and_then(|v| v.to_str().ok())
                                    == Some("redirect")
                                {
                                    return Response::builder()
                                        .status(StatusCode::FOUND)
                                        .header(header::LOCATION, format!("{}/evil", fixture.base))
                                        .body(Body::empty())
                                        .unwrap();
                                }
                                if method == Method::GET {
                                    let (tx, rx) = tokio::sync::mpsc::channel::<
                                        Result<Bytes, std::io::Error>,
                                    >(4);
                                    tx.send(Ok(Bytes::from_static(b"data: first\n\n")))
                                        .await
                                        .ok();
                                    let guard = DropFlag(fixture.stream_dropped.clone());
                                    let stream = futures_util::stream::unfold(
                                        (rx, tx, guard),
                                        |(mut rx, tx, guard)| async move {
                                            rx.recv().await.map(|item| (item, (rx, tx, guard)))
                                        },
                                    );
                                    return Response::builder()
                                        .status(StatusCode::OK)
                                        .header(header::CONTENT_TYPE, "text/event-stream")
                                        .header(SESSION_HEADER, "stream-session")
                                        .body(Body::from_stream(stream))
                                        .unwrap();
                                }
                                let authorization = headers
                                    .get(header::AUTHORIZATION)
                                    .and_then(|value| value.to_str().ok())
                                    .unwrap_or_default();
                                if fixture.reject_tokens.load(Ordering::SeqCst)
                                    || (authorization == "Bearer tok-1"
                                        && fixture.require_refresh.load(Ordering::SeqCst))
                                {
                                    return (
                                        StatusCode::UNAUTHORIZED,
                                        Json(json!({ "error": "expired" })),
                                    )
                                        .into_response();
                                }
                                let accepted = if fixture.require_refresh.load(Ordering::SeqCst) {
                                    authorization == "Bearer tok-2"
                                } else {
                                    authorization == "Bearer tok-1"
                                        || authorization == "Bearer tok-2"
                                };
                                if !accepted {
                                    return (
                                        StatusCode::UNAUTHORIZED,
                                        Json(json!({ "error": "invalid_token" })),
                                    )
                                        .into_response();
                                }
                                let mut response = (
                                    StatusCode::OK,
                                    Json(json!({
                                        "ok": true,
                                        "authorization": authorization,
                                        "method": method.as_str()
                                    })),
                                )
                                    .into_response();
                                response.headers_mut().insert(
                                    SESSION_HEADER,
                                    HeaderValue::from_static("up-session-1"),
                                );
                                response
                                    .headers_mut()
                                    .insert("mcp-extra", HeaderValue::from_static("kept"));
                                response
                                    .headers_mut()
                                    .insert("x-secret", HeaderValue::from_static("leak"));
                                response
                            }
                        },
                    ),
                )
                .with_state(fixture.clone());
        let fixture_handle = fixture.clone();
        let task = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        (fixture_handle, task)
    }

    use axum::extract::State as AxumState;

    pub(super) async fn setup_fixture(
    ) -> (tempfile::TempDir, Arc<AppState>, Fixture, String, String) {
        let (fixture, _fixture_task) = spawn_fixture().await;
        let dir = tempfile::tempdir().unwrap();
        let state = AppState::new(dir.path(), Vec::new()).await.unwrap();
        state.disable_provider_status_checks();
        state
            .commit(crate::store::Event::ProjectCreated(crate::store::Project {
                id: "proj-relay".into(),
                name: "Relay".into(),
                path: dir.path().display().to_string(),
                created_at: 1,
            }))
            .await
            .unwrap();
        crate::dispatch_orchestration_command(
            state.clone(),
            json!({
                "type": "thread.create",
                "commandId": "cmd-create-relay",
                "threadId": "t-relay",
                "projectId": "proj-relay",
                "title": "Relay Thread",
                "modelSelection": { "instanceId": "codex", "model": "gpt-5" },
                "runtimeMode": "full-access",
                "interactionMode": "default",
                "branch": null,
                "worktreePath": null,
                "createdBy": "user",
                "creationSource": "web"
            }),
        )
        .await
        .unwrap();
        write_settings(&state, &fixture, true);
        let (_base, _app_task, endpoint) = spawn_app(&state).await;
        // Sign the fixture server in through the gateway's real OAuth flow.
        let Reply::Success(started) = crate::mcp_gateway::dispatch_rpc(
            &state,
            "mcpGateway.signIn.start",
            &json!({ "server": "fixture" }),
        )
        .await
        .unwrap() else {
            panic!("sign-in start failed");
        };
        let authorization_url = Url::parse(started["authorizationUrl"].as_str().unwrap()).unwrap();
        let redirect_uri = authorization_url
            .query_pairs()
            .find(|(key, _)| key == "redirect_uri")
            .unwrap()
            .1
            .into_owned();
        let oauth_state = authorization_url
            .query_pairs()
            .find(|(key, _)| key == "state")
            .unwrap()
            .1
            .into_owned();
        let Reply::Success(_) = crate::mcp_gateway::dispatch_rpc(
            &state,
            "mcpGateway.signIn.complete",
            &json!({
                "server": "fixture",
                "callbackUrl": format!("{redirect_uri}?code=abc&state={oauth_state}")
            }),
        )
        .await
        .unwrap() else {
            panic!("sign-in complete failed");
        };
        let token = token_for(&state);
        (dir, state, fixture, endpoint, token)
    }

    fn write_settings(state: &AppState, fixture: &Fixture, enabled: bool) {
        std::fs::write(
            &state.paths.settings,
            serde_json::to_string_pretty(&json!({
                "mcpGatewayEnabled": enabled,
                "mcpServers": {
                    "fixture": {
                        "enabled": true,
                        "transport": {
                            "type": "http",
                            "url": format!("{}/mcp", fixture.base),
                            "headers": [
                                { "name": "X-Tenant", "value": "eng", "sensitive": false },
                                {
                                    "name": "Authorization",
                                    "value": "Bearer configured-should-not-send",
                                    "sensitive": true
                                }
                            ],
                            "oauth": {
                                "clientId": "relay-client",
                                "clientSecret": {
                                    "value": "configured-client-secret",
                                    "sensitive": true
                                }
                            }
                        }
                    }
                }
            }))
            .unwrap(),
        )
        .unwrap();
    }

    fn token_for(state: &AppState) -> String {
        state
            .oauth
            .provider_credential("t-relay", "codex", false, false)
            .unwrap()
    }

    async fn spawn_app(state: &Arc<AppState>) -> (String, tokio::task::JoinHandle<()>, String) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let base = format!("http://{addr}");
        let endpoint = format!("{base}/mcp");
        let _ = state.mcp_endpoint.set(endpoint.clone());
        let app = crate::server::router(state.clone());
        let task = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        (base, task, endpoint)
    }

    fn prepare_fixture(
        state: &Arc<AppState>,
        endpoint: &str,
        token: &str,
    ) -> (crate::mcp_oauth::ThreadScope, PreparedRoute) {
        let scope = state.oauth.provider_scope(token).unwrap();
        let tools = state.settings.mcp_tools_settings().unwrap();
        let holds = |name: &str, transport: &Value| state.mcp_gateway.holds_token(name, transport);
        let prepared = state.oauth.relay().prepare(
            RouteInput {
                enabled: true,
                thread_id: "t-relay",
                provider_instance_id: "codex",
                credential_id: &scope.provider_session_id,
                endpoint,
                authorization_header: &format!("Bearer {token}"),
                tools: &tools,
                project_id: Some("proj-relay"),
                tool_overrides: None,
            },
            &holds,
        );
        assert_eq!(prepared.servers.len(), 1);
        assert_eq!(prepared.servers[0].name, "fixture");
        (scope, prepared)
    }

    #[tokio::test]
    async fn authorized_request_forwards_filtered_headers_and_binds_sessions() {
        let (_dir, state, fixture, endpoint, token) = setup_fixture().await;
        let (scope, prepared) = prepare_fixture(&state, &endpoint, &token);
        let routed = &prepared.servers[0].transport;
        assert_eq!(routed["url"], json!(format!("{endpoint}/up/fixture")));
        let routed_text = serde_json::to_string(&prepared).unwrap();
        assert!(routed_text.contains(&format!("Bearer {token}")));
        assert!(!routed_text.contains("tok-1"));
        assert!(!routed_text.contains("configured-client-secret"));
        assert!(!routed_text.contains("configured-should-not-send"));
        assert!(routed.get("oauth").is_none());

        let client = reqwest::Client::new();
        let url = format!("{endpoint}/up/fixture");
        let response = client
            .post(&url)
            .bearer_auth(&token)
            .header("accept", "application/json")
            .header("content-type", "application/json")
            .header("mcp-protocol-version", "2025-06-18")
            .header("cookie", "nope=1")
            .header("x-other", "nope")
            .body(json!({"jsonrpc":"2.0","id":1,"method":"initialize"}).to_string())
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()["mcp-session-id"], "up-session-1");
        assert_eq!(response.headers()["mcp-extra"], "kept");
        assert!(response.headers().get("x-secret").is_none());
        assert_eq!(
            response.headers()["cache-control"],
            "no-store, no-transform"
        );
        let body: Value = response.json().await.unwrap();
        assert_eq!(body["ok"], true);
        assert_eq!(body["authorization"], "Bearer tok-1");
        {
            let seen = fixture.seen.lock().await;
            let last = seen.last().unwrap();
            assert_eq!(last.method, "POST");
            assert_eq!(last.headers["authorization"], "Bearer tok-1");
            assert_eq!(last.headers["x-tenant"], "eng");
            assert_eq!(last.headers["accept"], "application/json");
            assert_eq!(last.headers["mcp-protocol-version"], "2025-06-18");
            assert!(!last.headers.contains_key("cookie"));
            assert!(!last.headers.contains_key("x-other"));
            assert!(last.body.contains("initialize"));
        }
        let count = fixture.seen.lock().await.len();

        // Unknown session ids are answered as expired before anything goes upstream.
        let unknown = client
            .post(&url)
            .bearer_auth(&token)
            .header("mcp-session-id", "not-mine")
            .header("content-type", "application/json")
            .body("{}")
            .send()
            .await
            .unwrap();
        assert_eq!(unknown.status(), StatusCode::NOT_FOUND);
        assert_eq!(fixture.seen.lock().await.len(), count);

        // The session issued to this credential is forwarded.
        let owned = client
            .post(&url)
            .bearer_auth(&token)
            .header("mcp-session-id", "up-session-1")
            .header("content-type", "application/json")
            .body("{}")
            .send()
            .await
            .unwrap();
        assert_eq!(owned.status(), StatusCode::OK);
        {
            let seen = fixture.seen.lock().await;
            assert_eq!(
                seen.last().unwrap().headers["mcp-session-id"],
                "up-session-1"
            );
        }

        // DELETE drops the session for this credential.
        let deleted = client
            .delete(&url)
            .bearer_auth(&token)
            .header("mcp-session-id", "up-session-1")
            .send()
            .await
            .unwrap();
        assert_eq!(deleted.status(), StatusCode::OK);
        let after_delete = client
            .post(&url)
            .bearer_auth(&token)
            .header("mcp-session-id", "up-session-1")
            .header("content-type", "application/json")
            .body("{}")
            .send()
            .await
            .unwrap();
        assert_eq!(after_delete.status(), StatusCode::NOT_FOUND);

        // Refusals: origin, missing credential, wrong route, method.
        let origin = client
            .post(&url)
            .bearer_auth(&token)
            .header("origin", "https://evil.example")
            .body("{}")
            .send()
            .await
            .unwrap();
        assert_eq!(origin.status(), StatusCode::FORBIDDEN);
        let anonymous = client.post(&url).body("{}").send().await.unwrap();
        assert_eq!(anonymous.status(), StatusCode::UNAUTHORIZED);
        assert!(anonymous.headers().get("www-authenticate").is_some());
        let other_server = client
            .post(format!("{endpoint}/up/other"))
            .bearer_auth(&token)
            .body("{}")
            .send()
            .await
            .unwrap();
        assert_eq!(other_server.status(), StatusCode::NOT_FOUND);
        let put = client
            .put(&url)
            .bearer_auth(&token)
            .body("{}")
            .send()
            .await
            .unwrap();
        assert_eq!(put.status(), StatusCode::METHOD_NOT_ALLOWED);
        assert_eq!(put.headers()["allow"], "GET, POST, DELETE");
        let empty = client
            .get(format!("{endpoint}/up/"))
            .bearer_auth(&token)
            .send()
            .await
            .unwrap();
        assert_eq!(empty.status(), StatusCode::NOT_FOUND);
        let _ = scope;
    }

    #[tokio::test]
    async fn revocation_settings_drift_and_stream_cancellation() {
        let (_dir, state, fixture, endpoint, token) = setup_fixture().await;
        let (scope, _) = prepare_fixture(&state, &endpoint, &token);
        assert!(route_current_for(&state, "t-relay", "codex", "fixture").await);
        assert!(!route_current_for(&state, "t-relay", "other-instance", "fixture").await);
        // A projection-style session id is not the credential UUID and does not
        // make the route current; the live issued scope is resolved internally.
        let projection_session_id = "provider-session:provider-instance:codex::shared";
        assert_ne!(projection_session_id, scope.provider_session_id);
        let projection_scope = ThreadScope {
            provider_session_id: projection_session_id.into(),
            ..scope.clone()
        };
        assert!(state.relay.upstream(&projection_scope, "fixture").is_none());
        assert!(state.relay.upstream(&scope, "fixture").is_some());
        let mut wrong_scope = scope.clone();
        wrong_scope.provider_session_id = "not-the-live-credential".into();
        assert!(state.relay.upstream(&wrong_scope, "fixture").is_none());

        let client = reqwest::Client::new();
        let url = format!("{endpoint}/up/fixture");
        let response = client
            .get(&url)
            .bearer_auth(&token)
            .header("accept", "text/event-stream")
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()["content-type"], "text/event-stream");
        let mut stream = response.bytes_stream();
        let first = stream.next().await.unwrap().unwrap();
        assert!(String::from_utf8_lossy(&first).contains("first"));

        // Ending the server's route ends an already-open stream.
        state.relay.server_changed("fixture");
        let ended = tokio::time::timeout(Duration::from_secs(3), stream.next()).await;
        assert!(
            matches!(ended, Ok(None)),
            "stream should end after invalidation"
        );
        for _ in 0..100 {
            if fixture.stream_dropped.load(Ordering::SeqCst) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(fixture.stream_dropped.load(Ordering::SeqCst));

        // A settings drift makes the old route not allowed and closes reconnect.
        write_settings(&state, &fixture, true);
        let drifted = std::fs::read_to_string(&state.paths.settings).unwrap();
        let drifted = drifted.replace(
            &format!("{}/mcp", fixture.base),
            &format!("{}/mcp-other", fixture.base),
        );
        std::fs::write(&state.paths.settings, drifted).unwrap();
        assert!(!route_current_for(&state, "t-relay", "codex", "fixture").await);
        let refused = client
            .post(&url)
            .bearer_auth(&token)
            .body("{}")
            .send()
            .await
            .unwrap();
        assert_eq!(refused.status(), StatusCode::NOT_FOUND);

        // Restore settings; a revoked thread credential refuses even the old token.
        write_settings(&state, &fixture, true);
        state.oauth.revoke_thread_credential("t-relay");
        let revoked = client
            .post(&url)
            .bearer_auth(&token)
            .body("{}")
            .send()
            .await
            .unwrap();
        assert_eq!(revoked.status(), StatusCode::UNAUTHORIZED);

        // A fresh provider credential prepares and works again.
        let new_token = token_for(&state);
        let (new_scope, _) = prepare_fixture(&state, &endpoint, &new_token);
        let allowed = client
            .post(&url)
            .bearer_auth(&new_token)
            .body("{}")
            .send()
            .await
            .unwrap();
        assert_eq!(allowed.status(), StatusCode::OK);
        assert!(route_current_for(&state, "t-relay", "codex", "fixture").await);
        let _ = &new_scope;
        state.relay.forget_thread("t-relay");
        let gone = client
            .post(&url)
            .bearer_auth(&new_token)
            .body("{}")
            .send()
            .await
            .unwrap();
        assert_eq!(gone.status(), StatusCode::NOT_FOUND);

        // A real credential replacement (another provider instance replaces the
        // thread's issued credential) rejects the old route and token.
        prepare_fixture(&state, &endpoint, &new_token);
        assert!(route_current_for(&state, "t-relay", "codex", "fixture").await);
        let _replacement_token = state
            .oauth
            .provider_credential("t-relay", "cursor", false, false)
            .unwrap();
        assert!(!route_current_for(&state, "t-relay", "codex", "fixture").await);
        let replaced = client
            .post(&url)
            .bearer_auth(&new_token)
            .body("{}")
            .send()
            .await
            .unwrap();
        assert_eq!(replaced.status(), StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn refreshes_rejected_token_once_and_refuses_redirects() {
        let (_dir, state, fixture, endpoint, token) = setup_fixture().await;
        fixture.require_refresh.store(true, Ordering::SeqCst);
        let (_scope, _) = prepare_fixture(&state, &endpoint, &token);
        let client = reqwest::Client::new();
        let url = format!("{endpoint}/up/fixture");
        let response = client
            .post(&url)
            .bearer_auth(&token)
            .header("content-type", "application/json")
            .body("{}")
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body: Value = response.json().await.unwrap();
        assert_eq!(body["authorization"], "Bearer tok-2");
        assert_eq!(fixture.refresh_calls.load(Ordering::SeqCst), 1);
        {
            let seen = fixture.seen.lock().await;
            assert_eq!(seen.len(), 2);
            assert_eq!(seen[0].headers["authorization"], "Bearer tok-1");
            assert_eq!(seen[1].headers["authorization"], "Bearer tok-2");
        }

        // A redirect is refused, never followed.
        let redirected = client
            .post(&url)
            .bearer_auth(&token)
            .header("last-event-id", "redirect")
            .header("content-type", "application/json")
            .body("{}")
            .send()
            .await
            .unwrap();
        assert_eq!(redirected.status(), StatusCode::BAD_GATEWAY);
        assert!(redirected.headers().get(header::LOCATION).is_none());
        let body: Value = redirected.json().await.unwrap();
        assert_eq!(body["error"], "mcp_upstream_redirect");
        assert_eq!(fixture.evil_hits.load(Ordering::SeqCst), 0);

        // A failed refresh asks for sign-in instead of forwarding.
        fixture.reject_tokens.store(true, Ordering::SeqCst);
        fixture.refresh_fails.store(true, Ordering::SeqCst);
        let sign_in = client
            .post(&url)
            .bearer_auth(&token)
            .header("content-type", "application/json")
            .body("{}")
            .send()
            .await
            .unwrap();
        assert_eq!(sign_in.status(), StatusCode::UNAUTHORIZED);
        let body: Value = sign_in.json().await.unwrap();
        assert_eq!(body["error"], "mcp_sign_in_required");
    }

    #[test]
    fn preparation_filters_enabled_servers_secrets_and_fingerprints() {
        let registry = Registry::new();
        let tools = json!({
            "mcpGatewayEnabled": true,
            "mcpServers": {
                "signed-in": {
                    "enabled": true,
                    "transport": {
                        "type": "http",
                        "url": "https://signed.example/mcp",
                        "headers": [{ "name": "X-Api-Key", "value": "upstream-secret", "sensitive": true }]
                    }
                },
                "unsigned": {
                    "enabled": true,
                    "transport": {
                        "type": "http",
                        "url": "https://unsigned.example/mcp",
                        "headers": [],
                        "oauth": { "clientId": "cid", "clientSecret": { "value": "client-secret", "sensitive": true } }
                    }
                },
                "local": {
                    "enabled": true,
                    "transport": { "type": "stdio", "command": "echo", "args": [], "env": [] }
                },
                "disabled": {
                    "enabled": false,
                    "transport": { "type": "http", "url": "https://disabled.example/mcp", "headers": [] }
                }
            },
            "disabledSkills": ["deploy"],
            "projectSettingsOverrides": {
                "proj": {
                    "disabledSkills": { "lint": true, "deploy": false },
                    "mcpServers": {}
                }
            }
        });
        let holds = |name: &str, _: &Value| name == "signed-in";
        let prepared = registry.prepare(
            RouteInput {
                enabled: true,
                thread_id: "t1",
                provider_instance_id: "codex",
                credential_id: "cred-1",
                endpoint: "http://127.0.0.1:9/mcp",
                authorization_header: "Bearer t3-token",
                tools: &tools,
                project_id: Some("proj"),
                tool_overrides: Some(&json!({"skills": {"lint": false, "build": false}})),
            },
            &holds,
        );
        let names: Vec<&str> = prepared.servers.iter().map(|s| s.name.as_str()).collect();
        assert_eq!(names, vec!["local", "signed-in", "unsigned"]);
        let signed = &prepared.servers[1].transport;
        assert_eq!(signed["url"], "http://127.0.0.1:9/mcp/up/signed-in");
        assert_eq!(signed["headers"][0]["value"], "Bearer t3-token");
        assert!(signed.get("oauth").is_none());
        assert!(!signed.to_string().contains("upstream-secret"));
        let unsigned = &prepared.servers[2].transport;
        assert_eq!(unsigned["url"], "https://unsigned.example/mcp");
        assert!(unsigned["oauth"].get("clientSecret").is_none());
        assert_eq!(unsigned["oauth"]["clientId"], "cid");
        assert_eq!(
            prepared.servers[0].transport,
            json!({"type":"stdio","command":"echo","args":[],"env":[]})
        );
        assert!(!prepared.fingerprint.is_empty());
        let json_text = serde_json::to_string(&prepared).unwrap();
        assert!(!json_text.contains("upstream-secret"));
        assert!(!json_text.contains("client-secret"));
        assert!(!prepared.fingerprint.contains("t3-token"));

        let scope = ThreadScope {
            thread_id: "t1".into(),
            provider_session_id: "cred-1".into(),
            provider_instance_id: "codex".into(),
        };
        let route = registry.upstream(&scope, "signed-in").unwrap();
        assert!(route.active());
        registry.server_changed("signed-in");
        assert!(!route.active());
        let fresh = registry.upstream(&scope, "signed-in").unwrap();
        assert!(fresh.active());
        registry.policy_changed();
        assert!(!fresh.active());

        // A skill-only change leaves the MCP route, fingerprint and binding
        // untouched, so the provider session does not restart for it.
        let stable = registry.upstream(&scope, "signed-in").unwrap();
        assert!(stable.active());
        let mut skill_only = tools.clone();
        skill_only["disabledSkills"] = json!(["build", "deploy"]);
        skill_only["projectSettingsOverrides"]["proj"]["disabledSkills"] =
            json!({ "lint": false, "deploy": true });
        let skill_changed = registry.prepare(
            RouteInput {
                enabled: true,
                thread_id: "t1",
                provider_instance_id: "codex",
                credential_id: "cred-1",
                endpoint: "http://127.0.0.1:9/mcp",
                authorization_header: "Bearer t3-token",
                tools: &skill_only,
                project_id: Some("proj"),
                tool_overrides: Some(&json!({"skills": {"lint": true}})),
            },
            &holds,
        );
        assert_eq!(prepared.fingerprint, skill_changed.fingerprint);
        assert_eq!(prepared.servers, skill_changed.servers);
        assert!(stable.active());

        let mut changed = tools.clone();
        changed["mcpServers"]["unsigned"]["transport"]["headers"] = json!([
            { "name": "X-Api-Key", "value": "rotated", "sensitive": true }
        ]);
        let next = registry.prepare(
            RouteInput {
                enabled: true,
                thread_id: "t1",
                provider_instance_id: "codex",
                credential_id: "cred-1",
                endpoint: "http://127.0.0.1:9/mcp",
                authorization_header: "Bearer t3-token",
                tools: &changed,
                project_id: Some("proj"),
                tool_overrides: Some(&json!({"skills": {"lint": false, "build": false}})),
            },
            &holds,
        );
        assert_ne!(prepared.fingerprint, next.fingerprint);
        assert!(next.fingerprint.len() >= 32);
        assert!(!next.fingerprint.contains("rotated"));
        assert!(!stable.active());

        // Disabling the gateway removes the binding and leaves servers unrewritten.
        let off = registry.prepare(
            RouteInput {
                enabled: false,
                thread_id: "t1",
                provider_instance_id: "codex",
                credential_id: "cred-1",
                endpoint: "http://127.0.0.1:9/mcp",
                authorization_header: "Bearer t3-token",
                tools: &tools,
                project_id: Some("proj"),
                tool_overrides: None,
            },
            &holds,
        );
        assert!(registry.upstream(&scope, "signed-in").is_none());
        assert!(off
            .servers
            .iter()
            .any(|s| s.name == "signed-in" && s.transport["url"] == "https://signed.example/mcp"));
        let off_unsigned = off
            .servers
            .iter()
            .find(|server| server.name == "unsigned")
            .unwrap();
        assert_eq!(
            off_unsigned.transport["url"],
            "https://unsigned.example/mcp"
        );
        assert!(off_unsigned.transport["oauth"]
            .get("clientSecret")
            .is_none());
        assert_eq!(off.servers.len(), 3);
    }

    async fn start_running_provider_run(
        state: &Arc<AppState>,
        thread_id: &str,
        driver: &str,
        native_thread: &str,
    ) -> uuid::Uuid {
        let run_id = uuid::Uuid::new_v4();
        state
            .commit(crate::store::Event::RunStarted(crate::Run {
                id: run_id,
                thread_id: thread_id.to_owned(),
                provider: "default".into(),
                status: "running".into(),
                started_at: 1,
                finished_at: None,
                error: None,
                user_message_id: None,
                queue_held: false,
                restart_cut: None,
                restart_continuation_of: None,
                requeued_at: None,
                background_work: vec![],
                continuation: None,
                resend_owed: false,
                resends: 0,
                wire_id: None,
                driver: Some(driver.to_owned()),
                model_selection: None,
                output_schema: None,
                fresh_context: false,
                ordinal: None,
                cancelled_in_queue: false,
                steering_restarts: 0,
            }))
            .await
            .unwrap();
        state
            .commit(crate::store::Event::RunProvider {
                visible_text: None,
                run_id,
                thread_id: thread_id.to_owned(),
                event: crate::workspace::ProviderEvent::ProviderThread {
                    driver: driver.to_owned(),
                    native_thread_id: native_thread.to_owned(),
                    resumed: false,
                    model: None,
                    opencode2: None,
                    native_title: None,
                    native_updated_at: None,
                    context_usage: None,
                    session_started: None,
                },
                position: None,
            })
            .await
            .unwrap();
        run_id
    }

    async fn thread_turn_items(state: &Arc<AppState>, thread_id: &str) -> Vec<Value> {
        let store = state.store.read().await;
        store
            .threads
            .get(thread_id)
            .and_then(|thread| thread.projection()["turnItems"].as_array().cloned())
            .unwrap_or_default()
    }

    async fn requested_notices(state: &Arc<AppState>, thread_id: &str) -> Vec<Value> {
        thread_turn_items(state, thread_id)
            .await
            .into_iter()
            .filter(|item| {
                item["type"] == "system_notice"
                    && item["mcpSignIn"]["requested"].as_bool() == Some(true)
            })
            .collect()
    }

    #[tokio::test]
    async fn requested_sign_in_notice_is_raised_for_agent_added_oauth_servers() {
        let (_dir, state, fixture, _endpoint, _token) = setup_fixture().await;
        start_running_provider_run(&state, "t-relay", "codex", "native-relay-1").await;
        let transport = json!({
            "type": "http",
            "url": format!("{}/mcp", fixture.base),
            "headers": [],
        });

        crate::mcp_oauth::McpHost::save_mcp_server(
            &state,
            Some("t-relay".into()),
            None,
            "added".into(),
            Some(json!({ "enabled": true, "transport": transport })),
        )
        .await
        .unwrap();
        let notices = requested_notices(&state, "t-relay").await;
        assert_eq!(notices.len(), 1, "{notices:#?}");
        assert_eq!(notices[0]["title"], "Sign in to added");
        assert_eq!(
            notices[0]["message"],
            "Sign in to added to finish setting it up."
        );
        assert_eq!(
            notices[0]["mcpSignIn"],
            json!({ "server": "added", "requested": true })
        );

        crate::mcp_oauth::McpHost::save_mcp_server(
            &state,
            Some("t-relay".into()),
            Some("proj-relay".into()),
            "project-added".into(),
            Some(json!({ "enabled": true, "transport": transport })),
        )
        .await
        .unwrap();
        let notices = requested_notices(&state, "t-relay").await;
        assert_eq!(notices.len(), 2, "{notices:#?}");
        assert!(notices.iter().any(|notice| {
            notice["title"] == "Sign in to project-added"
                && notice["mcpSignIn"]["server"] == "project-added"
        }));

        // Re-saving the same server does not repeat its notice.
        crate::mcp_oauth::McpHost::save_mcp_server(
            &state,
            Some("t-relay".into()),
            None,
            "added".into(),
            Some(json!({
                "enabled": true,
                "transport": {
                    "type": "http",
                    "url": format!("{}/mcp", fixture.base),
                    "headers": [],
                }
            })),
        )
        .await
        .unwrap();
        assert_eq!(requested_notices(&state, "t-relay").await.len(), 2);

        // Without a caller thread there is nobody to ask.
        crate::mcp_oauth::McpHost::save_mcp_server(
            &state,
            None,
            None,
            "unthreaded".into(),
            Some(json!({
                "enabled": true,
                "transport": {
                    "type": "http",
                    "url": format!("{}/mcp", fixture.base),
                    "headers": [],
                }
            })),
        )
        .await
        .unwrap();
        assert_eq!(requested_notices(&state, "t-relay").await.len(), 2);
    }

    #[tokio::test]
    async fn gateway_sign_in_notice_is_deduplicated_and_carries_no_payload() {
        let (_dir, state, fixture, endpoint, token) = setup_fixture().await;
        let (_scope, _prepared) = prepare_fixture(&state, &endpoint, &token);
        start_running_provider_run(&state, "t-relay", "codex", "native-relay-1").await;
        let client = reqwest::Client::new();
        let url = format!("{endpoint}/up/fixture");
        let call = || {
            client
                .post(&url)
                .bearer_auth(&token)
                .header("content-type", "application/json")
                .body(json!({"jsonrpc":"2.0","id":1,"method":"tools/call"}).to_string())
        };

        // A successful call clears an older sign-in-required mark.
        let gateway_sign_in = state.relay.gateway_sign_in();
        gateway_sign_in.mark("t-relay", "fixture");
        assert_eq!(call().send().await.unwrap().status(), StatusCode::OK);
        assert!(!gateway_sign_in.required("t-relay", "fixture"));

        fixture.reject_tokens.store(true, Ordering::SeqCst);
        fixture.refresh_fails.store(true, Ordering::SeqCst);

        // A handshake that fails is its adapter's startup failure, not a
        // mid-turn notice. It still marks the route as needing a sign-in.
        let handshake = client
            .post(&url)
            .bearer_auth(&token)
            .header("content-type", "application/json")
            .body(json!({"jsonrpc":"2.0","id":1,"method":"initialize"}).to_string())
            .send()
            .await
            .unwrap();
        assert_eq!(handshake.status(), StatusCode::UNAUTHORIZED);
        assert!(gateway_sign_in.required("t-relay", "fixture"));
        assert!(thread_turn_items(&state, "t-relay")
            .await
            .iter()
            .all(|item| item["type"] != "system_notice"));

        // A mid-turn call that needs the gateway's sign-in raises one notice.
        let refused = call().send().await.unwrap();
        assert_eq!(refused.status(), StatusCode::UNAUTHORIZED);
        let body: Value = refused.json().await.unwrap();
        assert_eq!(body["error"], "mcp_sign_in_required");
        let notices: Vec<Value> = thread_turn_items(&state, "t-relay")
            .await
            .into_iter()
            .filter(|item| item["type"] == "system_notice")
            .collect();
        assert_eq!(notices.len(), 1, "{notices:#?}");
        let notice = &notices[0];
        assert_eq!(notice["status"], "completed");
        assert_eq!(notice["title"], "MCP server fixture needs a sign-in");
        assert_eq!(
            notice["message"],
            "Sign in to fixture in T3 Code for the agent to use it."
        );
        assert_eq!(notice["mcpSignIn"], json!({"server": "fixture"}));
        assert!(notice["providerThreadId"].is_string());
        assert!(notice["providerTurnId"].is_null());
        assert!(notice["nativeItemRef"].is_null());
        let id = notice["id"].as_str().unwrap();
        assert!(id.starts_with("turn-item:run:"), "{id}");
        let text = notice.to_string();
        for forbidden in [
            &fixture.base,
            &token,
            "tok-1",
            "configured-client-secret",
            "configured-should-not-send",
            "callback",
            "http://",
            "https://",
        ] {
            assert!(!text.contains(forbidden), "leaked {forbidden:?}: {text}");
        }

        // Another refused call updates nothing: the run already has the notice.
        let again = call().send().await.unwrap();
        assert_eq!(again.status(), StatusCode::UNAUTHORIZED);
        let notices_after: Vec<Value> = thread_turn_items(&state, "t-relay")
            .await
            .into_iter()
            .filter(|item| item["type"] == "system_notice")
            .collect();
        assert_eq!(notices_after.len(), 1, "{notices_after:#?}");
        assert_eq!(notices_after[0]["id"], notice["id"]);
    }

    #[test]
    fn sign_in_notice_helpers_dedupe_and_redact_payloads() {
        let thread = "thread:notice-helpers";
        let gateway_sign_in = GatewaySignIn::default();
        gateway_sign_in.mark(thread, "logs");
        assert!(gateway_sign_in.required(thread, "logs"));
        gateway_sign_in.clear(thread, "logs");
        assert!(!gateway_sign_in.required(thread, "logs"));

        assert!(claude_mcp_status_needs_sign_in(
            &gateway_sign_in,
            thread,
            &json!({"name": "linear", "status": "needs-auth"})
        ));
        assert!(!claude_mcp_status_needs_sign_in(
            &gateway_sign_in,
            thread,
            &json!({"name": "claude.ai Gmail", "status": "needs-auth", "scope": "claudeai"})
        ));
        assert!(!claude_mcp_status_needs_sign_in(
            &gateway_sign_in,
            thread,
            &json!({"name": "linear", "status": "connected"})
        ));
        assert!(!claude_mcp_status_needs_sign_in(
            &gateway_sign_in,
            thread,
            &json!({"name": "linear", "status": "failed"})
        ));
        gateway_sign_in.mark(thread, "linear");
        assert!(claude_mcp_status_needs_sign_in(
            &gateway_sign_in,
            thread,
            &json!({"name": "linear", "status": "failed"})
        ));
        gateway_sign_in.clear(thread, "linear");

        assert!(codex_mcp_startup_needs_sign_in(&json!({
            "failureReason": "reauthenticationRequired"
        })));
        assert!(codex_mcp_startup_needs_sign_in(&json!({
            "error": "Run `codex mcp login login_mcp`."
        })));
        assert!(!codex_mcp_startup_needs_sign_in(&json!({
            "failureReason": null,
            "error": "connection refused"
        })));

        let notice = codex_mcp_startup_notice(
            "mcp-startup-failed:1:login",
            "login",
            Some("failed at https://evil.example/callback?code=secret token=abc"),
            true,
        );
        let text = serde_json::to_string(&notice).unwrap();
        assert!(!text.contains("http"), "{text}");
        assert!(!text.contains("secret"), "{text}");
        assert!(!text.contains("token="), "{text}");
        assert_eq!(notice.fields["mcpSignIn"], json!({"server": "login"}));
        let without_sign_in =
            codex_mcp_startup_notice("mcp-startup-failed:1:docs", "docs", None, false);
        assert!(!without_sign_in.fields.contains_key("mcpSignIn"));
    }

    pub(super) fn notice_turn_spec(
        driver: &str,
        scenario: &std::path::Path,
        log: &std::path::Path,
        thread_id: &str,
    ) -> crate::workspace::TurnSpec {
        crate::workspace::TurnSpec {
            prompt: "Say hello".into(),
            cwd: std::env::temp_dir().display().to_string(),
            env: vec![
                (
                    "FAKE_PROVIDER_SCENARIO".into(),
                    scenario.display().to_string(),
                ),
                ("FAKE_PROVIDER_LOG".into(), log.display().to_string()),
            ],
            provider: Some(crate::workspace::provider::ProviderTurn {
                driver: driver.into(),
                binary_path: std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
                    .join("tests/fixtures/providers/fake_cli.py")
                    .display()
                    .to_string(),
                app_thread_id: thread_id.to_owned(),
                turn_ordinal: Some(1),
                ..Default::default()
            }),
            ..Default::default()
        }
    }

    async fn notice_turn_events(spec: crate::workspace::TurnSpec) -> Vec<ProviderEvent> {
        let (_cancel, cancelled) = tokio::sync::oneshot::channel();
        let processes =
            Arc::new(crate::local_services::provider_turns::ProviderProcesses::default());
        let events =
            crate::local_services::provider_turns::start(spec, cancelled, processes).unwrap();
        collect_turn_events(events).await
    }

    pub(super) async fn collect_turn_events(
        mut events: tokio::sync::mpsc::UnboundedReceiver<crate::workspace::TurnEvent>,
    ) -> Vec<ProviderEvent> {
        let mut provider = Vec::new();
        let deadline = Duration::from_secs(60);
        loop {
            match tokio::time::timeout(deadline, events.recv()).await {
                Ok(Some(crate::workspace::TurnEvent::Provider(event))) => provider.push(event),
                Ok(Some(crate::workspace::TurnEvent::Exited(_))) => return provider,
                Ok(Some(other)) => panic!("unexpected event {other:?}"),
                Ok(None) => panic!("turn ended without exiting"),
                Err(_) => panic!("turn timed out: {provider:#?}"),
            }
        }
    }

    fn notice_items(events: &[ProviderEvent]) -> Vec<&ProviderItem> {
        events
            .iter()
            .filter_map(|event| match event {
                ProviderEvent::TurnItem { item } if item.kind == "system_notice" => Some(item),
                _ => None,
            })
            .collect()
    }

    #[tokio::test]
    async fn claude_adapter_announces_required_mcp_sign_in() {
        let dir = tempfile::tempdir().unwrap();
        let scenario = dir.path().join("claude_sign_in_notice.json");
        std::fs::write(
            &scenario,
            serde_json::to_string(&json!({
                "controlReplies": {
                    "mcp_status": {
                        "mcpServers": [
                            {"name": "linear", "status": "needs-auth"},
                            {"name": "claude.ai Gmail", "status": "needs-auth", "scope": "claudeai"},
                            {"name": "docs", "status": "connected"}
                        ]
                    }
                },
                "steps": [
                    {"expect": "user"},
                    {"send": {
                        "type": "system", "subtype": "init",
                        "session_id": "$session", "model": "claude-opus-5-5",
                        "cwd": "/workspace", "permissionMode": "bypassPermissions",
                        "uuid": "00000000-0000-4000-8000-000000000001", "tools": [],
                        "mcp_servers": [
                            {"name": "linear", "status": "pending"},
                            {"name": "claude.ai Gmail", "status": "needs-auth"},
                            {"name": "docs", "status": "connected"}
                        ]
                    }},
                    {"send": {
                        "type": "result", "subtype": "success", "is_error": false,
                        "duration_ms": 1, "num_turns": 1, "result": "Ready.",
                        "stop_reason": "end_turn", "session_id": "$session",
                        "usage": {"input_tokens": 1, "output_tokens": 1},
                        "uuid": "00000000-0000-4000-8000-000000000002"
                    }}
                ]
            }))
            .unwrap(),
        )
        .unwrap();
        let log = dir.path().join("claude.jsonl");
        let thread_id = format!(
            "thread:claude-notice:{}:{}",
            std::process::id(),
            log.display()
        );
        let events = notice_turn_events(notice_turn_spec(
            crate::workspace::provider::CLAUDE_AGENT,
            &scenario,
            &log,
            &thread_id,
        ))
        .await;
        let notices = notice_items(&events);
        assert_eq!(notices.len(), 1, "{notices:#?}");
        let notice = notices[0];
        assert_eq!(
            notice.title.as_deref(),
            Some("MCP server linear needs a sign-in")
        );
        assert_eq!(
            notice.fields["message"],
            "The linear MCP server needs a sign-in before Claude can use it."
        );
        assert_eq!(notice.fields["mcpSignIn"], json!({"server": "linear"}));
    }

    #[tokio::test]
    async fn codex_adapter_announces_mcp_startup_sign_in_once() {
        let dir = tempfile::tempdir().unwrap();
        let scenario = dir.path().join("codex_sign_in_notice.json");
        let native_thread = "notice-thread-1";
        std::fs::write(
            &scenario,
            serde_json::to_string(&json!({
                "steps": [
                    {"expect": "initialize"},
                    {"send": {"id": "$id", "result": {
                        "codexHome": "/tmp/codex-home", "platformFamily": "unix",
                        "platformOs": "linux", "userAgent": "codex_cli_rs/0.170.0"
                    }}},
                    {"expect": "thread/start"},
                    {"send": {"id": "$id", "result": {
                        "thread": {"id": native_thread, "cwd": "/workspace", "status": {"type": "idle"}},
                        "model": "gpt-6.1-sol", "cwd": "/workspace"
                    }}},
                    {"expect": "turn/start"},
                    {"send": {"id": "$id", "result": {
                        "turn": {"id": "notice-turn-1", "status": "inProgress", "items": []}
                    }}},
                    {"send": {"method": "turn/started", "params": {
                        "threadId": native_thread,
                        "turn": {"id": "notice-turn-1", "status": "inProgress", "items": []}
                    }}},
                    {"send": {"method": "mcpServer/startupStatus/updated", "params": {
                        "threadId": native_thread, "name": "login_mcp",
                        "status": "failed", "error": "The login_mcp MCP server is not logged in. Run `codex mcp login login_mcp`.",
                        "failureReason": null
                    }}},
                    {"send": {"method": "mcpServer/startupStatus/updated", "params": {
                        "threadId": native_thread, "name": "login_mcp",
                        "status": "failed", "error": "The login_mcp MCP server is not logged in. Run `codex mcp login login_mcp`.",
                        "failureReason": null
                    }}},
                    {"send": {"method": "mcpServer/startupStatus/updated", "params": {
                        "threadId": native_thread, "name": "docs",
                        "status": "failed", "error": "docs failed at https://evil.example?token=abc",
                        "failureReason": null
                    }}},
                    {"send": {"method": "turn/completed", "params": {
                        "threadId": native_thread,
                        "turn": {"id": "notice-turn-1", "status": "completed", "error": null}
                    }}}
                ]
            }))
            .unwrap(),
        )
        .unwrap();
        let log = dir.path().join("codex.jsonl");
        let thread_id = format!(
            "thread:codex-notice:{}:{}",
            std::process::id(),
            log.display()
        );
        let events = notice_turn_events(notice_turn_spec(
            crate::workspace::provider::CODEX,
            &scenario,
            &log,
            &thread_id,
        ))
        .await;
        let notices = notice_items(&events);
        assert_eq!(notices.len(), 2, "{notices:#?}");
        assert_eq!(
            notices[0].title.as_deref(),
            Some("MCP server login_mcp failed to start")
        );
        assert_eq!(
            notices[0].fields["mcpSignIn"],
            json!({"server": "login_mcp"})
        );
        assert_eq!(
            notices[1].title.as_deref(),
            Some("MCP server docs failed to start")
        );
        assert!(!notices[1].fields.contains_key("mcpSignIn"));
        let text = serde_json::to_string(&notices).unwrap();
        assert!(!text.contains("http"), "{text}");
        assert!(!text.contains("token="), "{text}");
    }

    #[tokio::test]
    async fn claude_mcp_status_wait_keeps_live_requests_and_hands_over_wakes() {
        let processes =
            Arc::new(crate::local_services::provider_turns::ProviderProcesses::default());
        let mut wakes = processes.take_wakes().expect("the wakes are taken once");
        let dir = tempfile::tempdir().unwrap();
        let scenario = dir.path().join("claude_status_handover.json");
        std::fs::write(
            &scenario,
            serde_json::to_string(&json!({
                "steps": [
                    {"expect": "user"},
                    {"send": {
                        "type": "system", "subtype": "init",
                        "session_id": "$session", "model": "claude-opus-5-5",
                        "cwd": "/workspace", "permissionMode": "bypassPermissions",
                        "uuid": "00000000-0000-4000-8000-000000000011", "tools": [],
                        "mcp_servers": [{"name": "linear", "status": "pending"}]
                    }},
                    {"send": {
                        "type": "result", "subtype": "success", "is_error": false,
                        "duration_ms": 1, "num_turns": 1, "result": "Ready.",
                        "stop_reason": "end_turn", "session_id": "$session",
                        "usage": {"input_tokens": 1, "output_tokens": 1},
                        "uuid": "00000000-0000-4000-8000-000000000012"
                    }},
                    {"expect": "mcp_status"},
                    {"remember": "mcp_status"},
                    // A live control request from the CLI while the turn
                    // holds its result is answered, not dropped.
                    {"send": {
                        "type": "control_request", "request_id": "cli-live-1",
                        "request": {"subtype": "hook_callback", "callback_id": "unknown"}
                    }},
                    // A wake that starts before the status answer is preserved
                    // for the idle handover, not consumed by the ending turn.
                    {"send": {
                        "type": "system", "subtype": "init",
                        "session_id": "$session", "model": "claude-opus-5-5",
                        "cwd": "/workspace", "permissionMode": "bypassPermissions",
                        "uuid": "00000000-0000-4000-8000-000000000013", "tools": []
                    }},
                    {"send": {
                        "type": "assistant",
                        "message": {"role": "assistant", "content": [
                            {"type": "text", "text": "Wake after finish."}
                        ]},
                        "parent_tool_use_id": null, "session_id": "$session",
                        "uuid": "00000000-0000-4000-8000-000000000014"
                    }},
                    {"send": {
                        "type": "result", "subtype": "success", "is_error": false,
                        "duration_ms": 1, "num_turns": 1, "result": "Wake after finish.",
                        "stop_reason": "end_turn", "session_id": "$session",
                        "usage": {"input_tokens": 1, "output_tokens": 1},
                        "uuid": "00000000-0000-4000-8000-000000000015"
                    }},
                    // The fake CLI reads and logs the server's answer before
                    // sending the status response, so the turn ending proves
                    // the live control request was answered in the log.
                    {"expect": "control_response"},
                    {"send": {
                        "type": "control_response",
                        "response": {"subtype": "success", "request_id": "$named.mcp_status.request_id",
                            "response": {"mcpServers": [
                                {"name": "linear", "status": "needs-auth"}
                            ]}}
                    }}
                ]
            }))
            .unwrap(),
        )
        .unwrap();
        let log = dir.path().join("claude.jsonl");
        let thread_id = format!(
            "thread:claude-handover:{}:{}",
            std::process::id(),
            log.display()
        );
        let spec = notice_turn_spec(
            crate::workspace::provider::CLAUDE_AGENT,
            &scenario,
            &log,
            &thread_id,
        );
        let (_cancel, cancelled) = tokio::sync::oneshot::channel();
        let events = crate::local_services::provider_turns::start(
            spec.clone(),
            cancelled,
            processes.clone(),
        )
        .unwrap();
        let first = collect_turn_events(events).await;
        assert_eq!(notice_items(&first).len(), 1, "{first:#?}");
        let session = first
            .iter()
            .rev()
            .find_map(|event| match event {
                ProviderEvent::ProviderThread {
                    native_thread_id, ..
                } => Some(native_thread_id.clone()),
                _ => None,
            })
            .expect("the turn reported its Claude session");
        assert!(
            received(&log).iter().any(|message| {
                message["type"] == "control_response"
                    && message["response"]["request_id"] == "cli-live-1"
            }),
            "the live control request was answered"
        );
        let wake = tokio::time::timeout(Duration::from_secs(30), wakes.recv())
            .await
            .expect("the handed-over wake is reported")
            .unwrap();
        assert_eq!(wake.native_thread_id, session);

        let mut continuation = spec;
        continuation.turn_id = format!("continuation-{}", uuid::Uuid::new_v4());
        continuation.provider.as_mut().unwrap().resume = Some(session);
        continuation.provider.as_mut().unwrap().continuation = true;
        continuation.provider.as_mut().unwrap().turn_ordinal = Some(2);
        let (_cancel, cancelled) = tokio::sync::oneshot::channel();
        let events = crate::local_services::provider_turns::start(
            continuation,
            cancelled,
            processes.clone(),
        )
        .unwrap();
        let second = collect_turn_events(events).await;
        assert!(
            second.iter().any(|event| matches!(event,
                ProviderEvent::TurnItem { item }
                    if item.kind == "assistant_message"
                        && item.fields["text"] == "Wake after finish.")),
            "{second:#?}"
        );
        assert!(!second
            .iter()
            .any(|event| matches!(event, ProviderEvent::PromptDelivered { .. })));
        processes.shutdown(Duration::from_secs(1)).await;
    }

    pub(super) fn received(log: &std::path::Path) -> Vec<Value> {
        std::fs::read_to_string(log)
            .unwrap_or_default()
            .lines()
            .filter_map(|line| serde_json::from_str(line).ok())
            .collect()
    }
}
