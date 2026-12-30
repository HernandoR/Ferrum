//! One native Copilot session per thread. Check the CLI's effective
//! permission mode on every attach, including a resumed session.
use super::super::{requests, Sink, TurnEnd};
use super::{Client, Failure};
use crate::workspace::provider::{
    mcp_variable_record, ProviderFailure, ProviderItem, ProviderTurn, RuntimeResponse,
    ThreadDisposition, TokenUsage, TurnStatus, COPILOT,
};
use crate::workspace::{attachment_prompt, ProviderEvent, TurnSpec};
use serde_json::{json, Map, Value};
use std::{collections::HashMap, time::Duration};
use tokio::sync::{mpsc, oneshot};

fn mode(provider: &ProviderTurn) -> &'static str {
    match provider.runtime_mode() {
        "full-access" => "allow-all",
        "auto" => "assisted",
        _ => "manual",
    }
}

fn servers(provider: &ProviderTurn) -> Value {
    let mut servers = Map::new();
    for server in &provider.mcp_servers {
        let t = &server.transport;
        let entry = match server.kind() {
            "stdio" => {
                json!({"type":"stdio","command":t["command"],"args":t["args"].as_array().cloned().unwrap_or_default(),
                     "env":mcp_variable_record(&t["env"]),"tools":["*"]})
            }
            "http" => {
                json!({"type":"http","url":t["url"],"headers":mcp_variable_record(&t["headers"]),"tools":["*"]})
            }
            _ => continue,
        };
        servers.insert(server.name.clone(), entry);
    }
    if let Some(mcp) = &provider.mcp {
        servers.insert(
            "t3-code".into(),
            json!({"type":"http","url":mcp.url,
            "headers":{"Authorization":mcp.authorization},"tools":["*"]}),
        );
    }
    Value::Object(servers)
}

fn options(spec: &TurnSpec, provider: &ProviderTurn, id: &str) -> Value {
    let model = (!provider.model.is_empty()).then_some(provider.model.as_str());
    let mut params = json!({
        "sessionId":id,"clientName":"t3-code","workingDirectory":spec.cwd,
        "events":{"streaming":true,"includeSubAgentStreamingEvents":false},
        "systemMessage":{"mode":"append","content":crate::agent_instructions::runtime("GitHub Copilot",model,provider.reasoning_effort.as_deref(),&provider.agent_feedback)},
        "permissions":{"request":true,"mode":mode(provider)},
        "interaction":{"requestUserInput":true},
        "mcp":{"servers":servers(provider),"envValueMode":"direct"},
        "extensions":{"requireRepositoryTrust":true},
        "filesystem":{"additionalDirectories":provider.extra_dirs},
        // Never start a command from an untrusted checkout on attach.
        "enableConfigDiscovery":false,
        "hooks":{"enableRepositoryHooks":false},
        "tools":{"excludedTools":["lsp"]},
        "state":{"memory":{"enabled":false}}
    });
    if let Some(name) = model {
        params["model"] = json!(name);
    }
    if let Some(effort) = provider.reasoning_effort.as_deref() {
        params["inference"] = json!({"reasoningEffort":effort});
    }
    params
}

#[derive(PartialEq, Eq)]
pub(super) enum Attach {
    New,
    Resume,
    History,
}

pub(super) async fn attach(
    client: &mut Client,
    spec: &TurnSpec,
    provider: &ProviderTurn,
    id: &str,
    purpose: Attach,
) -> Result<(), Failure> {
    let resumed = purpose != Attach::New;
    if resumed {
        let busy = client
            .call("sessions.checkInUse", json!({"sessionIds":[id]}))
            .await?;
        if !busy["inUse"].as_array().is_some_and(Vec::is_empty) {
            return Err(Failure::SessionBusy);
        }
    }
    let method = if resumed {
        "session.resume"
    } else {
        "session.create"
    };
    let mut params = options(spec, provider, id);
    let selected = provider.copilot_agent.as_str();
    let selection = if purpose != Attach::History && !selected.is_empty() {
        let agent = super::agents::definition(client, &spec.cwd, selected).await?;
        let tools = agent.get("tools").cloned();
        params["agents"] = json!({"definitions":[agent],"localDiscoveryOnly":true});
        Some((selected, tools))
    } else {
        if purpose == Attach::Resume {
            params["agents"] = json!({"definitions":[],"localDiscoveryOnly":true});
        }
        None
    };
    let opened = client.call(method, params).await?;
    if opened["sessionId"] != id {
        return Err(Failure::Closed);
    }
    // Keep the source session untouched when forking or rewinding. Reapply
    // permissions below after changing the active agent.
    if let Some((selected, tools)) = selection {
        let result = client
            .call(
                "session.agent.select",
                json!({"sessionId":id,"name":selected}),
            )
            .await
            .map_err(|_| Failure::Agent)?;
        if result["agent"]["id"] != selected {
            return Err(Failure::Agent);
        }
        if tools.is_some_and(|expected| result["agent"]["tools"] != expected) {
            return Err(Failure::Permissions);
        }
    } else if purpose == Attach::Resume {
        client
            .call("session.agent.deselect", json!({"sessionId":id}))
            .await?;
    }
    let actual = client
        .call(
            "session.permissions.setMode",
            json!({"sessionId":id,"mode":mode(provider)}),
        )
        .await?;
    if actual["success"] != true || (actual["mode"] != mode(provider) && actual["mode"] != "manual")
    {
        return Err(Failure::Permissions);
    }
    let edits = provider.runtime_mode() == "auto-accept-edits";
    let mut rules = json!({"sessionId":id,"rules":{"approved":[],"denied":[]}});
    if actual["mode"] != "allow-all" {
        rules["paths"] = json!({"unrestricted":false,"includeTempDirectory":false,
            "additionalDirectories":if edits { &[][..] } else { provider.extra_dirs.as_slice() }});
        rules["approveAllReadPermissionRequests"] = json!(true);
        rules["approveReadOnlyShellPermissionRequests"] = json!(true);
        if edits {
            rules["rules"]["approved"] = json!([{"kind":"write","argument":null}]);
        }
    }
    if client.call("session.permissions.configure", rules).await?["success"] != true {
        return Err(Failure::Permissions);
    }
    let interaction = if provider.interaction_mode() == "plan" {
        "plan"
    } else {
        "interactive"
    };
    let result = client
        .call(
            "session.mode.set",
            json!({"sessionId":id,"mode":interaction}),
        )
        .await?;
    if result["modeApplied"] != true {
        return Err(Failure::Permissions);
    }
    Ok(())
}

fn prompt(
    spec: &TurnSpec,
    provider: &ProviderTurn,
    session: &str,
    attempt: &str,
) -> Result<Value, Failure> {
    let mut message = json!({"sessionId":session, "clientTurnId":attempt,"mode":"immediate",
        "prompt":attachment_prompt::text_with_paths(&spec.prompt,&provider.attachments)});
    let mut images = Vec::new();
    for file in provider
        .attachments
        .iter()
        .filter(|a| attachment_prompt::is_native_image(a))
    {
        let data = attachment_prompt::image_base64(file).map_err(|_| Failure::Attachment)?;
        images.push(json!({"type":"blob","data":data,"mimeType":file["mimeType"],"displayName":file["name"]}));
    }
    if !images.is_empty() {
        message["attachments"] = json!(images);
    }
    Ok(message)
}

fn permission(data: &Value, runtime_mode: &str) -> crate::workspace::provider::RuntimeRequestOpen {
    let raw = &data["permissionRequest"];
    let prompt = if data["promptRequest"].is_object() {
        &data["promptRequest"]
    } else {
        raw
    };
    let kind = match prompt["kind"].as_str() {
        Some("commands" | "shell") => "command",
        Some("read") => "file-read",
        Some("write") => "file-change",
        Some("path") if prompt["accessKind"] == "read" => "file-read",
        Some("path") => "file-change",
        _ => "permission",
    };
    let id = data["requestId"].as_str().unwrap_or_default();
    let mut request = requests::open(
        id,
        raw["toolCallId"].as_str().unwrap_or(id),
        kind,
        runtime_mode,
    );
    request.supports_feedback = true;
    let summary = [
        "fullCommandText",
        "command",
        "fileName",
        "path",
        "url",
        "toolName",
        "serverName",
        "intention",
    ]
    .iter()
    .find_map(|key| prompt[*key].as_str())
    .map(str::to_owned)
    .or_else(|| {
        prompt["paths"].as_array().map(|paths| {
            paths
                .iter()
                .filter_map(Value::as_str)
                .collect::<Vec<_>>()
                .join("\n")
        })
    })
    .filter(|s| !s.trim().is_empty())
    .unwrap_or_else(|| "GitHub Copilot requests permission".into());
    request.fields.insert("prompt".into(), json!(summary));
    if let Some(reason) = prompt["warning"].as_str().or(prompt["intention"].as_str()) {
        request.fields.insert("reason".into(), json!(reason));
    }
    request.fields.insert("options".into(),json!([{"decision":"accept","label":"Allow once"},{"decision":"decline","label":"Decline"}]));
    request
}

fn question(data: &Value, runtime_mode: &str) -> crate::workspace::provider::RuntimeRequestOpen {
    let id = data["requestId"].as_str().unwrap_or("question");
    let mut request = requests::open(id, id, "user_input", runtime_mode);
    let options = data["choices"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_str)
        .filter(|s| !s.trim().is_empty())
        .map(|s| json!({"label":s,"description":s}))
        .collect::<Vec<_>>();
    request.fields.insert(
        "questions".into(),
        json!([{"id":"answer","header":"Question",
        "question":data["question"].as_str().unwrap_or("GitHub Copilot needs your input"),
        "allowCustomAnswer":options.is_empty()||data["allowFreeform"]!=false,"options":options}]),
    );
    request
}

fn answer(data: &Value, response: RuntimeResponse) -> Value {
    let answers = response.answers.unwrap_or_default();
    let value = &answers["answer"];
    let answer = if let Some(values) = value.as_array() {
        values
            .iter()
            .filter_map(Value::as_str)
            .collect::<Vec<_>>()
            .join(", ")
    } else {
        value.as_str().unwrap_or_default().to_owned()
    };
    let answer = answer.trim();
    if answer.is_empty() {
        return json!({"answer":"The user skipped this question.","wasFreeform":true});
    }
    json!({"answer":answer,"wasFreeform":!data["choices"].as_array().is_some_and(|list|list.iter().any(|v|v==answer))})
}

async fn respond(
    client: &mut Client,
    session: &str,
    event: &Value,
    provider: &ProviderTurn,
    sink: &Sink,
    responses: &mut mpsc::UnboundedReceiver<RuntimeResponse>,
) -> Result<(), Failure> {
    let data = &event["data"];
    let input = event["type"] == "userInput.request";
    let request = if input {
        question(data, provider.runtime_mode())
    } else {
        permission(data, provider.runtime_mode())
    };
    let id = request.id.clone();
    sink.send(ProviderEvent::RuntimeRequestOpened { request });
    let response = loop {
        let response = responses.recv().await.ok_or(Failure::Closed)?;
        if response.id == id {
            break response;
        }
    };
    if input {
        client
            .write(json!({"jsonrpc":"2.0","id":event["rpcId"],"result":answer(data,response)}))
            .await?;
    } else {
        let result = match requests::decision(&response) {
            "accept" | "acceptAlways" | "acceptForSession" => json!({"kind":"approve-once"}),
            "decline" => {
                json!({"kind":"reject","feedback":response.feedback.as_deref().unwrap_or("Declined by the user.")})
            }
            _ => json!({"kind":"reject"}),
        };
        client
            .call(
                "session.permissions.handlePendingPermissionRequest",
                json!({"sessionId":session,"requestId":data["requestId"],"result":result}),
            )
            .await?;
    }
    sink.send(requests::confirmed(id));
    Ok(())
}

#[derive(Default)]
struct Stream {
    text: HashMap<String, ProviderItem>,
    tools: HashMap<String, ProviderItem>,
    usage: TokenUsage,
    totals: Map<String, Value>,
    head: Option<String>,
}

impl Stream {
    fn text(&mut self, sink: &Sink, kind: &str, data: &Value, delta: bool) {
        let key = if kind == "reasoning" {
            "reasoningId"
        } else {
            "messageId"
        };
        let Some(id) = data[key].as_str() else { return };
        let id = format!("{kind}:{id}");
        if delta {
            let Some(chunk) = data["deltaContent"].as_str().filter(|s| !s.is_empty()) else {
                return;
            };
            let item = self.text.entry(id.clone()).or_insert_with(|| {
                let item = ProviderItem::new(&id, kind, "running")
                    .with("text", "")
                    .with("streaming", true);
                sink.send(ProviderEvent::TurnItem { item: item.clone() });
                item
            });
            if let Some(Value::String(text)) = item.fields.get_mut("text") {
                text.push_str(chunk);
            }
            sink.send(ProviderEvent::TurnItemDelta {
                item_id: id,
                delta: chunk.into(),
                held: false,
            });
        } else {
            let mut item = self
                .text
                .remove(&id)
                .unwrap_or_else(|| ProviderItem::new(id, kind, "completed"));
            if let Some(text) = data["content"].as_str().filter(|s| !s.is_empty()) {
                item.fields.insert("text".into(), json!(text));
            }
            if item.fields.get("text").is_some() {
                item.status = "completed".into();
                sink.send(ProviderEvent::TurnItem {
                    item: item.with("streaming", false),
                });
            }
        }
    }

    fn tool(&mut self, sink: &Sink, data: &Value, started: bool) {
        let Some(id) = data["toolCallId"].as_str() else {
            return;
        };
        let item = if started {
            let name = data["toolName"].as_str().unwrap_or("Copilot");
            let item = ProviderItem::new(id, "dynamic_tool", "running")
                .with("toolName", name)
                .with("input", data["arguments"].clone());
            self.tools.insert(id.to_owned(), item.clone());
            item
        } else {
            let Some(mut item) = self.tools.remove(id) else {
                return;
            };
            item.status = if data["success"] == true {
                "completed"
            } else {
                "failed"
            }
            .into();
            if let Some(text) = data["result"]["content"]
                .as_str()
                .or(data["error"]["message"].as_str())
            {
                item.fields.insert("output".into(), json!(text));
            }
            item
        };
        sink.send(ProviderEvent::TurnItem { item });
    }

    fn usage(&mut self, sink: &Sink, data: &Value, context: bool) {
        if context {
            self.usage.used_tokens = data["currentTokens"]
                .as_u64()
                .unwrap_or(self.usage.used_tokens);
            self.usage.max_tokens = data["tokenLimit"]
                .as_u64()
                .filter(|n| *n > 0)
                .or(self.usage.max_tokens);
        } else {
            for key in [
                "inputTokens",
                "outputTokens",
                "cacheReadTokens",
                "cacheWriteTokens",
                "reasoningTokens",
            ] {
                let total = self
                    .totals
                    .get(key)
                    .and_then(Value::as_u64)
                    .unwrap_or_default()
                    .saturating_add(data[key].as_u64().unwrap_or_default());
                self.totals.insert(key.into(), json!(total));
            }
            self.usage.input_tokens = data["inputTokens"].as_u64().unwrap_or_default();
            self.usage.output_tokens = data["outputTokens"].as_u64().unwrap_or_default();
            self.usage.cached_input_tokens = data["cacheReadTokens"].as_u64().unwrap_or_default();
            self.usage.reasoning_output_tokens =
                data["reasoningTokens"].as_u64().unwrap_or_default();
            sink.send(ProviderEvent::TurnUsage {
                usage: Value::Object(self.totals.clone()),
            });
        }
        sink.send(ProviderEvent::Usage {
            usage: self.usage.clone(),
        });
    }

    async fn read(
        &mut self,
        client: &mut Client,
        session: &str,
        provider: &ProviderTurn,
        sink: &Sink,
        responses: &mut mpsc::UnboundedReceiver<RuntimeResponse>,
    ) -> Result<(), Failure> {
        loop {
            let event = client.next_event(session).await?;
            let data = &event["data"];
            if event["ephemeral"] != true {
                if let Some(id) = event["id"].as_str() {
                    self.head = Some(id.to_owned());
                }
            }
            match event["type"].as_str().unwrap_or_default() {
                "assistant.message_delta" => self.text(sink, "assistant_message", data, true),
                "assistant.message" => self.text(sink, "assistant_message", data, false),
                "assistant.reasoning_delta" => self.text(sink, "reasoning", data, true),
                "assistant.reasoning" => self.text(sink, "reasoning", data, false),
                "tool.execution_start" => self.tool(sink, data, true),
                "tool.execution_complete" => self.tool(sink, data, false),
                "assistant.usage" => self.usage(sink, data, false),
                "session.usage_info" => self.usage(sink, data, true),
                "permission.requested" if data["resolvedByHook"] != true => {
                    respond(client, session, &event, provider, sink, responses).await?
                }
                "userInput.request" => {
                    respond(client, session, &event, provider, sink, responses).await?
                }
                "session.error" => return Err(Failure::Turn),
                "session.idle" => {
                    for (_, mut item) in self.text.drain() {
                        item.status = "completed".into();
                        sink.send(ProviderEvent::TurnItem {
                            item: item.with("streaming", false),
                        });
                    }
                    return Ok(());
                }
                _ => {}
            }
        }
    }
}

fn failed(error: Failure) -> TurnEnd {
    let class = match error {
        Failure::SignIn | Failure::Permissions => "permission_error",
        _ => "provider_error",
    };
    TurnEnd::failed(
        ProviderFailure::new(class, error.message()),
        ThreadDisposition::Reusable,
    )
}

pub(in crate::local_services::provider_turns) async fn run(
    mut spec: TurnSpec,
    provider: ProviderTurn,
    mut cancel: oneshot::Receiver<()>,
    mut responses: mpsc::UnboundedReceiver<RuntimeResponse>,
    sink: Sink,
) {
    let attempt = if spec.turn_id.is_empty() {
        uuid::Uuid::new_v4().to_string()
    } else {
        spec.turn_id.clone()
    };
    let start = async {
        let mut client = Client::start(&spec, &provider.binary_path).await?;
        if client.call("auth.getStatus", json!({})).await?["isAuthenticated"] != true {
            return Err(Failure::SignIn);
        }
        let mut previous = provider.resume.clone().filter(|s| !s.is_empty());
        if previous.is_none() {
            if let (Some(source), Some(later)) = (
                provider.fork_session.as_deref(),
                provider.fork_later_turns.as_deref(),
            ) {
                previous = super::history::fork(&spec, &provider, source, later)
                    .await
                    .ok();
            }
            if previous.is_none() {
                if let Some(recovery) = &provider.recovery_prompt {
                    spec.prompt.clone_from(recovery);
                } else if provider.fork_session.is_some() {
                    return Err(Failure::Boundary);
                }
            }
        }
        let resumed = previous.is_some();
        let id = previous.unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
        let message = prompt(&spec, &provider, &id, &attempt)?;
        let purpose = if resumed { Attach::Resume } else { Attach::New };
        attach(&mut client, &spec, &provider, &id, purpose).await?;
        // Session setup can emit idle notifications. Only a subsequent idle
        // event belongs to this prompt, including events before send returns.
        client.events.clear();
        client.queued_bytes = 0;
        client.call("session.send", message).await?;
        Ok((client, id, resumed))
    };
    let (mut client, id, resumed) = tokio::select! {
        _=&mut cancel=>return sink.finish(TurnEnd::interrupted(true)),
        result=start=>match result{Ok(client)=>client,Err(error)=>return sink.finish(failed(error))},
    };
    let model = (!provider.model.is_empty()).then(|| provider.model.clone());
    sink.send(ProviderEvent::ProviderThread {
        driver: COPILOT.into(),
        native_thread_id: id.clone(),
        resumed,
        model: model.clone(),
        opencode2: None,
        native_title: None,
        native_updated_at: None,
        context_usage: None,
        session_started: None,
    });
    sink.send(ProviderEvent::ProviderTurn {
        native_turn_id: Some(format!("{id}:{attempt}")),
        native_turn_ref: Some(json!({"driver":COPILOT,"nativeId":attempt,"strength":"strong"})),
        conversation_head: None,
        status: TurnStatus::Running,
        model,
        session: None,
        history_injected: false,
    });
    let mut stream = Stream::default();
    stream.usage.max_tokens = provider.context_window;
    let end = tokio::select! {
        _=&mut cancel=>{
            // The frame reader may have been interrupted midway through a
            // frame. Abort best-effort and close this dedicated CLI.
            let abort=json!({"jsonrpc":"2.0","id":client.id+1,"method":"session.abort","params":{"sessionId":id}});
            let _=tokio::time::timeout(Duration::from_secs(1),client.write(abort)).await;
            TurnEnd::interrupted(true)
        },
        result=stream.read(&mut client,&id,&provider,&sink,&mut responses)=>{
            let _=tokio::time::timeout(Duration::from_secs(2),client.call("session.detach",json!({"sessionId":id}))).await;
            match result{Ok(())=>TurnEnd::completed(),Err(error)=>failed(error)}
        },
    };
    sink.send(ProviderEvent::ProviderTurn {
        native_turn_id: None,
        native_turn_ref: None,
        conversation_head: stream.head,
        status: end.status,
        model: None,
        session: None,
        history_injected: false,
    });
    sink.finish(end);
}
