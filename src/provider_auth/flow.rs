//! One provider instance's sign-in, as the reference's `ProviderAuthFlow.make`
//! (`packages/provider-core/src/server/providerAuthFlow.ts`): at most one flow
//! at a time, owned by the session that started it, its state published to
//! every subscriber. Another session sees the state without the flow's link,
//! code or interaction.
use futures_util::future::BoxFuture;
use serde_json::{json, Value};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{broadcast, oneshot};

/// How long a flow may take (`timeoutMs`).
pub(crate) const FLOW_TIMEOUT: Duration = Duration::from_millis(300_000);

/// A `ProviderSetupError` without its instance: the operation and text that
/// is safe to show (never a code, token or callback URL).
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct SetupError {
    pub operation: &'static str,
    pub detail: String,
}

impl SetupError {
    pub(crate) fn new(operation: &'static str, detail: impl Into<String>) -> Self {
        Self {
            operation,
            detail: detail.into(),
        }
    }

    /// The RPC failure the reference sends for this error.
    pub(crate) fn reply(&self, instance_id: &str) -> Value {
        json!({"_tag":"Fail","error":{
            "_tag":"ProviderSetupError","instanceId":instance_id,
            "operation":self.operation,"detail":self.detail
        }})
    }
}

/// What an interaction does with a response (`respond`) or a pasted
/// callback (`complete`).
pub(crate) type Callback =
    Arc<dyn Fn(Value) -> BoxFuture<'static, Result<(), SetupError>> + Send + Sync>;

/// The provider-specific part of a sign-in.
pub(crate) trait Authenticator: Send + Sync + 'static {
    /// Sign in with `method_id`, showing interactions through `context`.
    /// Dropping the future stops the sign-in; cleanup that must finish first
    /// goes to [`Context::defer`].
    fn authenticate(
        &self,
        method_id: String,
        context: Context,
    ) -> BoxFuture<'static, Result<(), SetupError>>;

    /// Sign out; the text is the idle state's message.
    fn logout(&self) -> BoxFuture<'static, Result<String, SetupError>>;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Operation {
    Idle,
    Auth,
    Stopping,
    Closed,
}

struct Flow {
    id: String,
    owner: String,
    expires_at: i64,
    respond: Mutex<Option<Callback>>,
    complete: Mutex<Option<Callback>>,
    responding: AtomicBool,
    cancel: Mutex<Option<oneshot::Sender<()>>>,
    task: Mutex<Option<tokio::task::JoinHandle<()>>>,
    /// Cleanup the stopped sign-in left running ([`Context::defer`]).
    finalizers: Mutex<Vec<tokio::task::JoinHandle<()>>>,
}

impl Flow {
    /// Interrupt the flow's task and wait until it stopped.
    async fn stop(&self) {
        if let Some(cancel) = lock(&self.cancel).take() {
            let _ = cancel.send(());
        }
        let task = lock(&self.task).take();
        if let Some(task) = task {
            let _ = task.await;
        }
    }
}

/// The published state and the session it belongs to (`None`: every session).
#[derive(Clone, Debug)]
pub(crate) struct Snapshot {
    owner: Option<String>,
    pub(crate) state: Value,
}

struct Inner {
    active: Option<Arc<Flow>>,
    operation: Operation,
}

struct Shared {
    inner: Mutex<Inner>,
    snapshot: Mutex<Snapshot>,
    /// Every published state, in order (`SubscriptionRef.changes`).
    changes: broadcast::Sender<Snapshot>,
}

/// A subscriber's view: the state when it subscribed, then every change.
pub(crate) struct Watch {
    pub(crate) current: Snapshot,
    pub(crate) changes: broadcast::Receiver<Snapshot>,
}

impl Shared {
    fn is_active(inner: &Inner, flow: &Arc<Flow>) -> bool {
        inner.active.as_ref().is_some_and(|a| Arc::ptr_eq(a, flow))
    }

    /// Merge `patch` into the state, if `flow` is still the active one.
    fn publish(&self, flow: &Arc<Flow>, patch: Value) {
        let inner = lock(&self.inner);
        self.publish_locked(&inner, flow, patch);
    }

    fn publish_locked(&self, inner: &Inner, flow: &Arc<Flow>, patch: Value) {
        if !Self::is_active(inner, flow) {
            return;
        }
        self.update(|snapshot| {
            snapshot.owner = Some(flow.owner.clone());
            merge(&mut snapshot.state, patch);
        });
    }

    fn update(&self, change: impl FnOnce(&mut Snapshot)) {
        let mut snapshot = lock(&self.snapshot);
        change(&mut snapshot);
        let _ = self.changes.send(snapshot.clone());
    }

    fn set(&self, owner: Option<String>, state: Value) {
        self.update(|snapshot| *snapshot = Snapshot { owner, state });
    }

    fn state(&self) -> Value {
        lock(&self.snapshot).state.clone()
    }
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|e| e.into_inner())
}

/// `{ ...state, ...patch }`: replaced keys keep their place.
fn merge(state: &mut Value, patch: Value) {
    if let (Some(state), Value::Object(patch)) = (state.as_object_mut(), patch) {
        for (key, value) in patch {
            state.insert(key, value);
        }
    }
}

/// What the running flow hands its interactions to.
#[derive(Clone)]
pub(crate) struct Context {
    pub flow_id: String,
    pub callback_mode: Option<String>,
    flow: Arc<Flow>,
    shared: Arc<Shared>,
}

impl Context {
    pub(super) fn methods(&self, methods: Value) {
        self.shared.publish(&self.flow, json!({"methods":methods}));
    }

    /// Show `interaction` and wait for the person.
    pub(crate) fn set_interaction(
        &self,
        interaction: Value,
        respond: Option<Callback>,
        complete: Option<Callback>,
    ) {
        let authorization_url = match interaction["type"].as_str() {
            Some("browser" | "deviceCode") => interaction["url"].clone(),
            _ => Value::Null,
        };
        self.set_interaction_with_url(
            interaction,
            authorization_url,
            "Complete sign-in to continue.",
            respond,
            complete,
        );
    }

    /// Show `interaction` with an explicit sign-in link, for a code page whose
    /// link stays visible next to the credentials form.
    pub(crate) fn set_interaction_with_url(
        &self,
        interaction: Value,
        authorization_url: Value,
        message: &str,
        respond: Option<Callback>,
        complete: Option<Callback>,
    ) {
        if !Shared::is_active(&lock(&self.shared.inner), &self.flow) {
            return;
        }
        *lock(&self.flow.respond) = respond;
        *lock(&self.flow.complete) = complete;
        self.shared.publish(
            &self.flow,
            json!({
                "phase":"waiting","interaction":interaction,
                "authorizationUrl":authorization_url,"message":message,
            }),
        );
    }

    /// Run `cleanup` (from a guard dropped with the sign-in) to the end before
    /// the flow reports how it ended, as closing the reference's scope runs
    /// its finalizers: cancel, expiry, logout and shutdown wait for it.
    pub(crate) fn defer(&self, cleanup: impl std::future::Future<Output = ()> + Send + 'static) {
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            lock(&self.flow.finalizers).push(runtime.spawn(cleanup));
        }
    }

    /// The person is done; the provider checks the sign-in.
    pub(crate) fn verifying(&self) {
        self.verifying_with_message("Checking provider sign-in.");
    }

    /// The provider checks the sign-in, with its own progress text.
    pub(crate) fn verifying_with_message(&self, message: &str) {
        *lock(&self.flow.respond) = None;
        *lock(&self.flow.complete) = None;
        self.shared.publish(
            &self.flow,
            json!({
                "phase":"verifying","interaction":null,"authorizationUrl":null,
                "message":message,
            }),
        );
    }
}

/// The state texts a controller publishes as its flow moves.
#[derive(Clone)]
pub(crate) struct Messages {
    pub starting: &'static str,
    pub success: &'static str,
    pub cancelled: &'static str,
    /// The failure when the flow's deadline passes.
    pub timeout: &'static str,
    pub logout_failed: &'static str,
    pub busy_start: &'static str,
    pub busy_logout: &'static str,
    /// A driver's own sign-in controller texts (`AntigravityAuth`); `None`
    /// is the generic `ProviderAuthFlow`.
    pub own: Option<OwnTexts>,
}

/// What a driver's own controller (`AntigravityAuth`) answers where the
/// generic flow has one text. Such a controller publishes no `methods` and
/// ignores the requested method; its lookups fail with the operation's own
/// name.
#[derive(Clone)]
pub(crate) struct OwnTexts {
    /// `requireFlow` on an expired flow.
    pub expired: &'static str,
    /// The deadline passed while the flow was still starting.
    pub timeout_starting: &'static str,
    /// `respond` before the flow has a response to send.
    pub respond_too_early: &'static str,
    /// `complete` before the flow has a response to send.
    pub complete_too_early: &'static str,
    /// `respond` or `complete` after the response was sent.
    pub already_sent: &'static str,
    /// `respond` with another interaction or response type.
    pub respond_mismatch: &'static str,
    /// `complete` with a callback URL: the text it fails with.
    pub complete_invalid: fn(&str) -> &'static str,
    /// The active flow's state when a sign-out replaces it.
    pub logout_cancelled: &'static str,
}

impl Default for Messages {
    fn default() -> Self {
        Self {
            starting: "Starting sign-in.",
            success: "Sign-in complete.",
            cancelled: "Sign-in cancelled.",
            timeout: "Sign-in expired. Start again.",
            logout_failed: "Could not sign out. Try again.",
            busy_start: "Provider setup is already in progress.",
            busy_logout: "Provider setup is already stopping.",
            own: None,
        }
    }
}

/// The sign-in controller of one instance (`ProviderAuthController`).
pub(crate) struct Controller {
    instance_id: String,
    credential_owner: &'static str,
    methods: Value,
    default_method: Option<&'static str>,
    timeout: Duration,
    authenticator: Arc<dyn Authenticator>,
    messages: Messages,
    /// The reference's `lock`: one state change at a time.
    lock: Arc<tokio::sync::Mutex<()>>,
    shared: Arc<Shared>,
}

impl Controller {
    pub(crate) fn new(
        instance_id: &str,
        methods: Value,
        default_method: Option<&'static str>,
        authenticator: Arc<dyn Authenticator>,
    ) -> Self {
        Self::with_timeout(
            instance_id,
            methods,
            default_method,
            authenticator,
            FLOW_TIMEOUT,
        )
    }

    pub(crate) fn with_timeout(
        instance_id: &str,
        methods: Value,
        default_method: Option<&'static str>,
        authenticator: Arc<dyn Authenticator>,
        timeout: Duration,
    ) -> Self {
        let credential_owner = "provider";
        let mut state = empty(instance_id, credential_owner);
        state["methods"] = methods.clone();
        Self {
            instance_id: instance_id.to_owned(),
            credential_owner,
            methods,
            default_method,
            timeout,
            authenticator,
            messages: Messages::default(),
            lock: Arc::default(),
            shared: Arc::new(Shared {
                inner: Mutex::new(Inner {
                    active: None,
                    operation: Operation::Idle,
                }),
                snapshot: Mutex::new(Snapshot { owner: None, state }),
                changes: broadcast::channel(64).0,
            }),
        }
    }

    /// Uses the driver's own state texts around a flow.
    pub(crate) fn with_messages(mut self, messages: Messages) -> Self {
        if messages.own.is_some() {
            let mut inner = lock(&self.shared.snapshot);
            if let Some(state) = inner.state.as_object_mut() {
                state.remove("methods");
            }
        }
        self.messages = messages;
        self
    }

    fn empty(&self) -> Value {
        let mut state = empty(&self.instance_id, self.credential_owner);
        if self.messages.own.is_none() {
            state["methods"] = self.shared.state()["methods"].clone();
        }
        state
    }

    /// `requireFlow`: the owner's active flow `id`, before it expired. The
    /// generic flow names every lookup `respond`; a driver's own controller
    /// names its `operation` and says when the flow expired.
    fn require_flow(
        &self,
        owner: &str,
        id: &str,
        operation: &'static str,
    ) -> Result<Arc<Flow>, SetupError> {
        let own = self.messages.own.as_ref();
        let operation = if own.is_some() { operation } else { "respond" };
        let inner = lock(&self.shared.inner);
        match &inner.active {
            Some(flow)
                if inner.operation == Operation::Auth && flow.owner == owner && flow.id == id =>
            {
                if crate::auth_service::now() < flow.expires_at {
                    return Ok(flow.clone());
                }
                if let Some(own) = own {
                    return Err(SetupError::new(operation, own.expired));
                }
            }
            _ => {}
        }
        Err(SetupError::new(
            operation,
            "This sign-in is no longer active in this client.",
        ))
    }

    pub(super) fn replace_methods(&self, methods: Value) -> Value {
        self.shared
            .update(|snapshot| snapshot.state["methods"] = methods);
        self.shared.state()
    }

    /// Whether a sign-in or sign-out is under way (`isChangingCredentials`).
    pub(crate) fn is_changing_credentials(&self) -> bool {
        lock(&self.shared.inner).operation != Operation::Idle
    }

    /// `stop_sessions` runs in the flow once its method is known to be
    /// advertised, before the provider signs in.
    pub(crate) async fn start(
        &self,
        owner: &str,
        stop_sessions: BoxFuture<'static, ()>,
        method_id: Option<String>,
        callback_mode: Option<String>,
    ) -> Result<Value, SetupError> {
        let _permit = self.lock.lock().await;
        let flow = {
            let mut inner = lock(&self.shared.inner);
            if inner.operation == Operation::Auth
                && inner.active.as_ref().is_some_and(|a| a.owner == owner)
            {
                return Ok(self.shared.state());
            }
            if inner.operation != Operation::Idle {
                return Err(SetupError::new("start", self.messages.busy_start));
            }
            let flow = Arc::new(Flow {
                id: uuid::Uuid::new_v4().to_string(),
                owner: owner.to_owned(),
                expires_at: crate::auth_service::now() + self.timeout.as_millis() as i64,
                respond: Mutex::new(None),
                complete: Mutex::new(None),
                responding: AtomicBool::new(false),
                cancel: Mutex::new(None),
                task: Mutex::new(None),
                finalizers: Mutex::new(Vec::new()),
            });
            inner.active = Some(flow.clone());
            inner.operation = Operation::Auth;
            flow
        };
        let mut state = self.empty();
        state["phase"] = json!("starting");
        state["flowId"] = json!(flow.id);
        state["expiresAt"] = json!(crate::auth_service::iso(flow.expires_at));
        state["message"] = json!(self.messages.starting);
        self.shared.set(Some(owner.to_owned()), state.clone());
        let (cancel, cancelled) = oneshot::channel();
        *lock(&flow.cancel) = Some(cancel);
        let context = Context {
            flow_id: flow.id.clone(),
            callback_mode,
            flow: flow.clone(),
            shared: self.shared.clone(),
        };
        // A driver's own controller signs in with its one method.
        let method_id = method_id
            .filter(|_| self.messages.own.is_none())
            .or(self.default_method.map(str::to_owned))
            .or_else(|| self.methods[0]["id"].as_str().map(str::to_owned));
        let advertised = method_id.as_ref().is_some_and(|id| {
            if id == "chatgpt-change-account" && self.default_method == Some("chatgpt") {
                return true;
            }
            self.messages.own.is_some()
                || self.shared.state()["methods"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .any(|method| method["id"] == id.as_str())
        });
        let messages = self.messages.clone();
        let task = tokio::spawn(run(
            self.shared.clone(),
            self.lock.clone(),
            flow.clone(),
            advertised.then(|| {
                let authenticate = self
                    .authenticator
                    .authenticate(method_id.unwrap_or_default(), context);
                Box::pin(async move {
                    stop_sessions.await;
                    authenticate.await
                }) as BoxFuture<'static, _>
            }),
            self.timeout,
            messages,
            cancelled,
        ));
        *lock(&flow.task) = Some(task);
        Ok(state)
    }

    pub(crate) async fn respond(
        &self,
        owner: &str,
        flow_id: &str,
        interaction_id: &str,
        response: Value,
    ) -> Result<Value, SetupError> {
        let (flow, callback) = {
            let _permit = self.lock.lock().await;
            let flow = self.require_flow(owner, flow_id, "respond")?;
            let state = self.shared.state();
            let interaction = &state["interaction"];
            let callback = lock(&flow.respond).clone();
            if let (Some(own), None) = (&self.messages.own, &callback) {
                let detail = if state["phase"] == "verifying" {
                    own.already_sent
                } else {
                    own.respond_too_early
                };
                return Err(SetupError::new("respond", detail));
            }
            let callback = match callback {
                Some(callback)
                    if !interaction.is_null()
                        && interaction["id"] == interaction_id
                        && interaction["type"] == response["type"] =>
                {
                    callback
                }
                _ => {
                    let detail = match &self.messages.own {
                        Some(own) => own.respond_mismatch,
                        None => "This sign-in interaction is no longer available.",
                    };
                    return Err(SetupError::new("respond", detail));
                }
            };
            if flow.responding.swap(true, Ordering::SeqCst) {
                return Err(SetupError::new(
                    "respond",
                    "A sign-in response is already in progress.",
                ));
            }
            (flow, callback)
        };
        let result = callback(response).await;
        flow.responding.store(false, Ordering::SeqCst);
        result.map(|()| self.shared.state())
    }

    pub(crate) async fn complete(
        &self,
        owner: &str,
        flow_id: &str,
        callback_url: &str,
    ) -> Result<Value, SetupError> {
        let _permit = self.lock.lock().await;
        let flow = self.require_flow(owner, flow_id, "complete")?;
        let state = self.shared.state();
        if let Some(own) = &self.messages.own {
            let detail = if state["phase"] == "verifying" {
                own.already_sent
            } else if lock(&flow.respond).is_none() {
                own.complete_too_early
            } else {
                (own.complete_invalid)(callback_url)
            };
            return Err(SetupError::new("complete", detail));
        }
        let callback = lock(&flow.complete).clone();
        let Some(callback) = callback.filter(|_| {
            state["phase"] == "waiting"
                && state["interaction"]["type"] == "browser"
                && state["interaction"]["acceptsCallback"] == true
        }) else {
            return Err(SetupError::new(
                "complete",
                "This sign-in does not accept a redirect URL.",
            ));
        };
        callback(json!(callback_url)).await?;
        Ok(self.shared.state())
    }

    pub(crate) async fn cancel(&self, owner: &str, flow_id: &str) -> Result<Value, SetupError> {
        let flow = {
            let _permit = self.lock.lock().await;
            let flow = self.require_flow(owner, flow_id, "cancel")?;
            let mut inner = lock(&self.shared.inner);
            self.shared.publish_locked(
                &inner,
                &flow,
                json!({
                    "phase":"cancelled","interaction":null,"authorizationUrl":null,
                    "expiresAt":null,"message":self.messages.cancelled,
                }),
            );
            inner.active = None;
            inner.operation = Operation::Stopping;
            flow
        };
        flow.stop().await;
        lock(&self.shared.inner).operation = Operation::Idle;
        Ok(self.shared.state())
    }

    pub(crate) async fn logout(&self) -> Result<Value, SetupError> {
        let flow = {
            let _permit = self.lock.lock().await;
            let mut inner = lock(&self.shared.inner);
            if !matches!(inner.operation, Operation::Idle | Operation::Auth) {
                return Err(SetupError::new("logout", self.messages.busy_logout));
            }
            inner.operation = Operation::Stopping;
            let flow = inner.active.take();
            if let (Some(flow), Some(own)) = (&flow, &self.messages.own) {
                // `AntigravityAuth.logout` ends the replaced flow visibly.
                self.shared.update(|snapshot| {
                    snapshot.owner = Some(flow.owner.clone());
                    merge(
                        &mut snapshot.state,
                        json!({
                            "phase":"cancelled","interaction":null,"authorizationUrl":null,
                            "expiresAt":null,"message":own.logout_cancelled,
                        }),
                    );
                });
            }
            flow
        };
        if let Some(flow) = flow {
            flow.stop().await;
        }
        let result = self.authenticator.logout().await;
        let mut state = self.empty();
        match &result {
            Ok(message) => state["message"] = json!(message),
            Err(_) => {
                state["phase"] = json!("failed");
                state["message"] = json!(self.messages.logout_failed);
            }
        }
        {
            let _permit = self.lock.lock().await;
            self.shared.set(None, state.clone());
            lock(&self.shared.inner).operation = Operation::Idle;
        }
        result.map(|_| state)
    }

    /// Another instance changed the sign-in this one shares (`invalidate`).
    pub(crate) async fn invalidate(&self) {
        let _permit = self.lock.lock().await;
        if lock(&self.shared.inner).operation != Operation::Idle {
            return;
        }
        let mut state = self.empty();
        state["message"] = json!("This provider's shared sign-in changed.");
        self.shared.set(None, state);
    }

    /// Stop for good: the instance was removed or rebuilt.
    pub(crate) async fn close(&self) {
        let flow = {
            let mut inner = lock(&self.shared.inner);
            inner.operation = Operation::Closed;
            inner.active.take()
        };
        if let Some(flow) = flow {
            flow.stop().await;
        }
    }

    /// The published states, as [`Self::view`] shows them to a session.
    pub(crate) fn watch(&self) -> Watch {
        let current = lock(&self.shared.snapshot);
        Watch {
            changes: self.shared.changes.subscribe(),
            current: current.clone(),
        }
    }

    /// `subscribe(owner)`: another session's flow without its link, code or
    /// interaction.
    pub(crate) fn view(&self, owner: &str, snapshot: &Snapshot) -> Value {
        if snapshot.owner.as_deref().is_none_or(|o| o == owner) {
            return snapshot.state.clone();
        }
        let mut state = snapshot.state.clone();
        let message = if lock(&self.shared.inner).active.is_some() {
            json!("Sign-in is in progress in another client.")
        } else {
            state["message"].clone()
        };
        merge(
            &mut state,
            json!({
                "flowId":null,"authorizationUrl":null,"interaction":null,
                "expiresAt":null,"message":message,
            }),
        );
        state
    }
}

fn empty(instance_id: &str, credential_owner: &str) -> Value {
    json!({
        "instanceId":instance_id,"phase":"idle","flowId":null,"authorizationUrl":null,
        "expiresAt":null,"message":null,"interaction":null,"credentialOwner":credential_owner,
    })
}

/// The flow's task: authenticate under the deadline, then publish how it
/// ended, unless it was cancelled or replaced.
async fn run(
    shared: Arc<Shared>,
    lock_: Arc<tokio::sync::Mutex<()>>,
    flow: Arc<Flow>,
    authenticate: Option<BoxFuture<'static, Result<(), SetupError>>>,
    timeout: Duration,
    messages: Messages,
    cancelled: oneshot::Receiver<()>,
) {
    let authenticate = async move {
        match authenticate {
            Some(authenticate) => authenticate.await,
            None => Err(SetupError::new(
                "start",
                "The provider did not advertise this sign-in method.",
            )),
        }
    };
    let result = tokio::select! {
        result = authenticate => Some(result),
        () = tokio::time::sleep(timeout) => Some(Err(SetupError::new(
            "start",
            match &messages.own {
                Some(own) if shared.state()["phase"] == "starting" => own.timeout_starting,
                _ => messages.timeout,
            },
        ))),
        _ = cancelled => None,
    };
    // The sign-in's future is gone; wait for the cleanup it left behind.
    let finalizers = std::mem::take(&mut *lock(&flow.finalizers));
    for finalizer in finalizers {
        let _ = finalizer.await;
    }
    let Some(result) = result else {
        return;
    };
    {
        let _permit = lock_.lock().await;
        let mut inner = lock(&shared.inner);
        if !Shared::is_active(&inner, &flow) {
            return;
        }
        inner.operation = Operation::Stopping;
    }
    let _permit = lock_.lock().await;
    let mut inner = lock(&shared.inner);
    if !Shared::is_active(&inner, &flow) {
        return;
    }
    let (phase, message) = match result {
        Ok(()) => ("succeeded", messages.success.to_owned()),
        Err(error) => ("failed", error.detail),
    };
    shared.publish_locked(
        &inner,
        &flow,
        json!({
            "phase":phase,"interaction":null,"authorizationUrl":null,
            "expiresAt":null,"message":message,
        }),
    );
    inner.active = None;
    inner.operation = Operation::Idle;
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::sync::mpsc;

    /// Shows a credentials form and finishes with what the person entered.
    struct Form {
        logout: Result<String, SetupError>,
        started: mpsc::UnboundedSender<String>,
    }

    impl Authenticator for Form {
        fn authenticate(
            &self,
            method_id: String,
            context: Context,
        ) -> BoxFuture<'static, Result<(), SetupError>> {
            let started = self.started.clone();
            Box::pin(async move {
                let _ = started.send(method_id);
                let (tx, mut rx) = mpsc::channel::<String>(1);
                let respond: Callback = Arc::new(move |response: Value| {
                    let tx = tx.clone();
                    Box::pin(async move {
                        let value = response["values"]["key"].as_str().unwrap_or("").trim();
                        if value.is_empty() {
                            return Err(SetupError::new("respond", "Enter a key."));
                        }
                        let _ = tx.try_send(value.to_owned());
                        Ok(())
                    })
                });
                context.set_interaction(
                    json!({"type":"credentials","id":"form","fields":[{"name":"key","label":"Key","secret":true}]}),
                    Some(respond),
                    None,
                );
                let key = rx.recv().await.unwrap_or_default();
                context.verifying();
                if key == "good" {
                    Ok(())
                } else {
                    Err(SetupError::new("start", "The key was refused."))
                }
            })
        }

        fn logout(&self) -> BoxFuture<'static, Result<String, SetupError>> {
            let result = self.logout.clone();
            Box::pin(async move { result })
        }
    }

    fn noop() -> BoxFuture<'static, ()> {
        Box::pin(async {})
    }

    fn controller(timeout: Duration) -> (Controller, mpsc::UnboundedReceiver<String>) {
        let (started, rx) = mpsc::unbounded_channel();
        let form = Form {
            logout: Ok("Signed out.".into()),
            started,
        };
        let methods = json!([
            {"id":"form","name":"Form","description":null,"type":"credentials"},
            {"id":"other","name":"Other","description":null,"type":"agent"},
        ]);
        (
            Controller::with_timeout("inst", methods, Some("form"), Arc::new(form), timeout),
            rx,
        )
    }

    async fn until(controller: &Controller, phase: &str) -> Value {
        let mut watch = controller.watch();
        if watch.current.state["phase"] == phase {
            return watch.current.state;
        }
        let wait = async {
            loop {
                let next = watch.changes.recv().await.unwrap();
                if next.state["phase"] == phase {
                    return next.state;
                }
            }
        };
        tokio::time::timeout(Duration::from_secs(5), wait)
            .await
            .expect("the phase was reached")
    }

    #[tokio::test]
    async fn a_flow_runs_from_start_to_success_for_its_owner() {
        let (controller, mut started) = controller(FLOW_TIMEOUT);
        let idle = controller.shared.state();
        assert_eq!(
            idle,
            json!({"instanceId":"inst","phase":"idle","flowId":null,"authorizationUrl":null,
                   "expiresAt":null,"message":null,"interaction":null,"credentialOwner":"provider",
                   "methods":controller.methods.clone()})
        );
        let state = controller.start("a", noop(), None, None).await.unwrap();
        assert_eq!(state["phase"], "starting");
        assert_eq!(state["message"], "Starting sign-in.");
        assert!(state["expiresAt"].as_str().unwrap().ends_with('Z'));
        assert_eq!(started.recv().await.unwrap(), "form");
        let flow_id = state["flowId"].as_str().unwrap().to_owned();
        // The same owner gets the running flow back; another is refused.
        assert_eq!(
            controller.start("a", noop(), None, None).await.unwrap()["flowId"],
            flow_id
        );
        let waiting = until(&controller, "waiting").await;
        assert_eq!(waiting["interaction"]["type"], "credentials");
        assert_eq!(waiting["authorizationUrl"], Value::Null);
        assert_eq!(
            controller.start("b", noop(), None, None).await.unwrap_err(),
            SetupError::new("start", "Provider setup is already in progress.")
        );
        // Another session sees the phase, not the interaction.
        let other = controller.view("b", &controller.watch().current);
        assert_eq!(other["interaction"], Value::Null);
        assert_eq!(other["flowId"], Value::Null);
        assert_eq!(
            other["message"],
            "Sign-in is in progress in another client."
        );
        assert_eq!(
            controller
                .respond(
                    "b",
                    &flow_id,
                    "form",
                    json!({"type":"credentials","values":{}})
                )
                .await
                .unwrap_err(),
            SetupError::new(
                "respond",
                "This sign-in is no longer active in this client."
            )
        );
        assert_eq!(
            controller
                .respond(
                    "a",
                    &flow_id,
                    "other",
                    json!({"type":"credentials","values":{}})
                )
                .await
                .unwrap_err()
                .detail,
            "This sign-in interaction is no longer available."
        );
        assert_eq!(
            controller
                .respond(
                    "a",
                    &flow_id,
                    "form",
                    json!({"type":"credentials","values":{"key":" "}})
                )
                .await
                .unwrap_err(),
            SetupError::new("respond", "Enter a key.")
        );
        assert_eq!(
            controller
                .complete("a", &flow_id, "https://example.com/cb")
                .await
                .unwrap_err(),
            SetupError::new("complete", "This sign-in does not accept a redirect URL.")
        );
        controller
            .respond(
                "a",
                &flow_id,
                "form",
                json!({"type":"credentials","values":{"key":"good"}}),
            )
            .await
            .unwrap();
        let done = until(&controller, "succeeded").await;
        assert_eq!(done["message"], "Sign-in complete.");
        assert_eq!(done["flowId"], json!(flow_id));
        assert_eq!(done["expiresAt"], Value::Null);
        assert!(!controller.is_changing_credentials());
    }

    #[tokio::test]
    async fn a_refused_sign_in_fails_with_its_detail() {
        let (controller, _started) = controller(FLOW_TIMEOUT);
        let flow_id = controller.start("a", noop(), None, None).await.unwrap()["flowId"]
            .as_str()
            .unwrap()
            .to_owned();
        until(&controller, "waiting").await;
        controller
            .respond(
                "a",
                &flow_id,
                "form",
                json!({"type":"credentials","values":{"key":"bad"}}),
            )
            .await
            .unwrap();
        assert_eq!(
            until(&controller, "failed").await["message"],
            "The key was refused."
        );
    }

    #[tokio::test]
    async fn an_unadvertised_method_fails_the_flow() {
        let (controller, _started) = controller(FLOW_TIMEOUT);
        controller
            .start("a", noop(), Some("missing".into()), None)
            .await
            .unwrap();
        assert_eq!(
            until(&controller, "failed").await["message"],
            "The provider did not advertise this sign-in method."
        );
    }

    #[tokio::test]
    async fn cancel_stops_the_flow_and_frees_the_controller() {
        let (controller, mut started) = controller(FLOW_TIMEOUT);
        let flow_id = controller.start("a", noop(), None, None).await.unwrap()["flowId"]
            .as_str()
            .unwrap()
            .to_owned();
        started.recv().await.unwrap();
        assert_eq!(
            controller.cancel("b", &flow_id).await.unwrap_err().detail,
            "This sign-in is no longer active in this client."
        );
        let cancelled = controller.cancel("a", &flow_id).await.unwrap();
        assert_eq!(cancelled["phase"], "cancelled");
        assert_eq!(cancelled["message"], "Sign-in cancelled.");
        assert_eq!(cancelled["interaction"], Value::Null);
        assert!(!controller.is_changing_credentials());
        assert_eq!(
            controller
                .start("b", noop(), Some("other".into()), None)
                .await
                .unwrap()["phase"],
            "starting"
        );
    }

    /// Never finishes; dropped, it leaves cleanup that sets `cleaned`.
    struct Lingering {
        cleaned: Arc<AtomicBool>,
    }

    struct Guard {
        context: Context,
        cleaned: Arc<AtomicBool>,
    }

    impl Drop for Guard {
        fn drop(&mut self) {
            let cleaned = self.cleaned.clone();
            self.context.defer(async move {
                tokio::time::sleep(Duration::from_millis(100)).await;
                cleaned.store(true, Ordering::SeqCst);
            });
        }
    }

    impl Authenticator for Lingering {
        fn authenticate(
            &self,
            _method_id: String,
            context: Context,
        ) -> BoxFuture<'static, Result<(), SetupError>> {
            let cleaned = self.cleaned.clone();
            Box::pin(async move {
                let _guard = Guard { context, cleaned };
                std::future::pending().await
            })
        }

        fn logout(&self) -> BoxFuture<'static, Result<String, SetupError>> {
            Box::pin(async { Ok("Signed out.".to_owned()) })
        }
    }

    #[tokio::test]
    async fn cancel_and_expiry_wait_for_the_sign_ins_cleanup() {
        let methods = json!([{"id":"x","name":"X","description":null,"type":"agent"}]);
        let cleaned = Arc::new(AtomicBool::new(false));
        let lingering = Arc::new(Lingering {
            cleaned: cleaned.clone(),
        });
        let controller = Controller::new("inst", methods.clone(), None, lingering.clone());
        let flow_id = controller.start("a", noop(), None, None).await.unwrap()["flowId"]
            .as_str()
            .unwrap()
            .to_owned();
        tokio::time::sleep(Duration::from_millis(20)).await;
        controller.cancel("a", &flow_id).await.unwrap();
        assert!(cleaned.load(Ordering::SeqCst), "cancel waited for cleanup");

        cleaned.store(false, Ordering::SeqCst);
        let controller =
            Controller::with_timeout("inst", methods, None, lingering, Duration::from_millis(50));
        let mut watch = controller.watch();
        controller.start("a", noop(), None, None).await.unwrap();
        loop {
            let next = watch.changes.recv().await.unwrap();
            if next.state["phase"] == "failed" {
                assert_eq!(next.state["message"], "Sign-in expired. Start again.");
                break;
            }
        }
        assert!(cleaned.load(Ordering::SeqCst), "expiry waited for cleanup");
    }

    #[tokio::test]
    async fn an_expired_flow_fails() {
        let (controller, _started) = controller(Duration::from_millis(200));
        controller.start("a", noop(), None, None).await.unwrap();
        assert_eq!(
            until(&controller, "failed").await["message"],
            "Sign-in expired. Start again."
        );
    }

    #[tokio::test]
    async fn logout_stops_a_flow_and_publishes_the_idle_state() {
        let (controller, mut started) = controller(FLOW_TIMEOUT);
        controller.start("a", noop(), None, None).await.unwrap();
        started.recv().await.unwrap();
        let state = controller.logout().await.unwrap();
        assert_eq!(
            state,
            json!({"instanceId":"inst","phase":"idle","flowId":null,"authorizationUrl":null,
                   "expiresAt":null,"message":"Signed out.","interaction":null,
                   "credentialOwner":"provider","methods":controller.methods.clone()})
        );
        assert_eq!(controller.view("b", &controller.watch().current), state);

        let (started, _rx) = mpsc::unbounded_channel();
        let failing = Controller::new(
            "inst",
            json!([]),
            None,
            Arc::new(Form {
                logout: Err(SetupError::new("logout", "Could not sign out of X.")),
                started,
            }),
        );
        assert_eq!(
            failing.logout().await.unwrap_err().detail,
            "Could not sign out of X."
        );
        let failed = failing.shared.state();
        assert_eq!(failed["phase"], "failed");
        assert_eq!(failed["message"], "Could not sign out. Try again.");
    }

    #[tokio::test]
    async fn invalidate_leaves_a_running_flow_alone() {
        let (controller, mut started) = controller(FLOW_TIMEOUT);
        controller.invalidate().await;
        assert_eq!(
            controller.shared.state()["message"],
            "This provider's shared sign-in changed."
        );
        controller.start("a", noop(), None, None).await.unwrap();
        started.recv().await.unwrap();
        controller.invalidate().await;
        assert_ne!(
            controller.shared.state()["message"],
            "This provider's shared sign-in changed."
        );
    }
}
