//! Copilot forks and truncates *before* an event. Only root user prompts
//! carry our client turn ids. Never guess a boundary from message counts.
use super::{turn, Client, Failure};
use crate::workspace::{ProviderRewind, ProviderRewound, ProviderTurn, TurnSpec};
use serde_json::{json, Value};

fn boundary(events: &[Value], later: &[Option<String>]) -> Result<Option<String>, Failure> {
    for next in later {
        let id = next
            .as_deref()
            .filter(|id| !id.is_empty())
            .ok_or(Failure::Boundary)?;
        if let Some(event) = events.iter().find(|item| {
            item["agentId"].is_null()
                && ((item["type"] == "user.message" && item["data"]["clientTurnId"] == id)
                    || id
                        .strip_prefix("wake:")
                        .is_some_and(|wake| item["id"] == wake))
        }) {
            return event["id"]
                .as_str()
                .filter(|id| !id.is_empty())
                .map(|s| Some(s.to_owned()))
                .ok_or(Failure::Boundary);
        }
    }
    if later.is_empty() {
        Ok(None)
    } else {
        Err(Failure::Boundary)
    }
}

async fn locate(
    client: &mut Client,
    id: &str,
    later: &[Option<String>],
) -> Result<Option<String>, Failure> {
    let history = client
        .call("session.getMessages", json!({"sessionId":id}))
        .await?;
    let events = history["events"].as_array().ok_or(Failure::Boundary)?;
    boundary(events, later)
}

pub(super) async fn fork(
    spec: &TurnSpec,
    provider: &ProviderTurn,
    source: &str,
    later: &[Option<String>],
) -> Result<String, Failure> {
    // Separate connection: a failed or busy source cannot leave stale events
    // or partial frames in the client's fallback conversation.
    let mut client = Client::start(spec, &provider.binary_path).await?;
    turn::attach(&mut client, spec, provider, source, turn::Attach::History).await?;
    let mut params = json!({"sessionId":source});
    if let Some(event) = locate(&mut client, source, later).await? {
        params["toEventId"] = json!(event);
    }
    let fork = client.call("sessions.fork", params).await?;
    let _ = client
        .call("session.detach", json!({"sessionId":source}))
        .await;
    fork["sessionId"]
        .as_str()
        .filter(|id| !id.is_empty() && *id != source)
        .map(str::to_owned)
        .ok_or(Failure::Boundary)
}

pub(in crate::local_services::provider_turns) async fn rollback(
    spec: &TurnSpec,
    provider: &ProviderTurn,
    rewind: &ProviderRewind,
) -> Result<ProviderRewound, String> {
    let rewind = async {
        let id = provider
            .resume
            .as_deref()
            .filter(|id| !id.is_empty())
            .ok_or(Failure::Boundary)?;
        let mut client = Client::start(spec, &provider.binary_path).await?;
        turn::attach(&mut client, spec, provider, id, turn::Attach::History).await?;
        let event = locate(&mut client, id, &rewind.later)
            .await?
            .ok_or(Failure::Boundary)?;
        client
            .call(
                "session.history.truncate",
                json!({"sessionId":id,"eventId":event}),
            )
            .await?;
        let _ = client.call("session.detach", json!({"sessionId":id})).await;
        Ok::<_, Failure>(ProviderRewound {
            head: Some(None),
            ..Default::default()
        })
    };
    rewind.await.map_err(|error| error.message().to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn copilot_history_keeps_the_parent_prefix_and_ignores_subagent_prompts() {
        let events = vec![
            json!({"type":"user.message","id":"parent","data":{"clientTurnId":"keep"}}),
            json!({"type":"user.message","id":"child","agentId":"spawn","data":{"clientTurnId":"next"}}),
            json!({"type":"user.message","id":"first","data":{"clientTurnId":"next"}}),
            json!({"type":"user.message","id":"last","data":{"clientTurnId":"last"}}),
        ];
        let later = [Some("next".into()), Some("last".into())];
        assert_eq!(boundary(&events, &later), Ok(Some("first".into())));
        assert_eq!(boundary(&events, &[]), Ok(None));
        assert_eq!(
            boundary(&events, &[None, Some("last".into())]),
            Err(Failure::Boundary)
        );
        assert_eq!(
            boundary(&events, &[Some("unknown".into())]),
            Err(Failure::Boundary)
        );
    }
}
