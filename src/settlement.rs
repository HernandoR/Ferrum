//! Automatic sidebar settlement using the same snapshot guard as a client command.
use crate::{
    orchestration::CommandHost, projection_shell::millis, title_generation::project_setting,
};
use serde_json::{json, Value};
use std::{sync::Arc, time::Duration};

const DAY: i128 = 86_400_000;

fn decision(row: &Value, settings: &Value, now: i128) -> Option<i128> {
    if [
        "archivedAt",
        "deletedAt",
        "settledOverride",
        "pinnedAt",
        "autoSettleDisabledAt",
        "pendingRuntimeRequest",
        "activityRunStatus",
        "activeRunId",
        "delegatedFrom",
    ]
    .iter()
    .any(|key| !row[*key].is_null())
        || row["pendingGuestMessageCount"].as_u64().unwrap_or_default() > 0
        || row["runningSubagentCount"].as_u64().unwrap_or_default() > 0
        || row["pendingBackgroundTasks"]
            .as_array()
            .is_some_and(|tasks| !tasks.is_empty())
        || matches!(
            row["status"].as_str(),
            Some("queued" | "preparing" | "starting" | "running" | "waiting")
        )
    {
        return None;
    }
    let project = row["projectId"].as_str()?;
    let setting = |key| project_setting(settings, project, key);
    let days = setting("sidebarAutoSettleAfterDays")
        .as_u64()
        .filter(|d| *d > 0);
    let merge = setting("sidebarAutoSettleOnMerge") == true;
    // A closed PR can settle even when merge and idle settlement are off.
    let created = millis(&row["createdAt"])?;
    let user = millis(&row["latestUserMessageAt"]);
    let run = [
        "latestRunRequestedAt",
        "latestRunStartedAt",
        "latestRunCompletedAt",
    ]
    .iter()
    .filter_map(|key| millis(&row[*key]))
    .max();
    if user.is_some_and(|at| (now - at).abs() <= 120_000 && run.is_none_or(|r| r < at))
        && row["status"] != "failed"
    {
        return None;
    }
    let activity = user.max(run).unwrap_or(created);
    let mut open = false;
    let mut terminal = None;
    let mut has_pr = !row["linkedPullRequest"].is_null() || !row["branchPullRequest"].is_null();
    for link in row["pullRequests"].as_array().into_iter().flatten() {
        if link["source"] == "stack-dismissed" {
            continue;
        }
        if !link["watch"].is_null() {
            return None;
        }
        let snapshot = &link["snapshot"];
        let (at, eligible) = match snapshot["state"].as_str()? {
            "open" => {
                open = true;
                has_pr = true;
                continue;
            }
            "merged" => (millis(&snapshot["mergedAt"])?, merge),
            "closed" => (millis(&snapshot["closedAt"])?, true),
            _ => return None,
        };
        if millis(&link["linkedAt"]).is_some_and(|linked| linked > at) {
            continue;
        }
        has_pr = true;
        terminal = terminal.max(Some((at, eligible)));
    }
    if !open
        && terminal
            .is_some_and(|(at, eligible)| eligible && at >= created.max(user.unwrap_or(created)))
    {
        return Some(activity);
    }
    if has_pr && setting("sidebarAutoSettleKeepPullRequests") == true {
        return None;
    }
    let idle = activity.max(millis(&row["snoozedUntil"]).unwrap_or(activity));
    (idle < now - i128::from(days?) * DAY).then_some(idle)
}

pub(crate) async fn run<H: CommandHost + 'static>(host: Arc<H>) {
    let mut timer = tokio::time::interval(Duration::from_secs(60));
    timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        timer.tick().await;
        let Ok(settings) = host.effective_settings() else {
            continue;
        };
        let terminals = host.workspace().terminal_metadata();
        let ids: Vec<_> = host
            .store
            .read()
            .await
            .threads
            .values()
            .filter(|t| !t.archived && !t.settled && !t.pinned)
            .map(|t| t.id.clone())
            .collect();
        for id in ids {
            tokio::task::yield_now().await;
            // Terminal metadata cannot reliably distinguish an idle shell from a live job.
            if terminals["terminals"]
                .as_array()
                .into_iter()
                .flatten()
                .any(|t| t["threadId"] == id && t["status"] != "exited" && t["status"] != "error")
            {
                continue;
            }
            let row = {
                let store = host.store.read().await;
                let Some(thread) = store.threads.get(&id) else {
                    continue;
                };
                if thread.archived
                    || thread.settled
                    || thread.pinned
                    || thread
                        .provider
                        .thread
                        .as_ref()
                        .is_some_and(|p| !p.background_tasks.is_empty())
                    || thread
                        .runs
                        .iter()
                        .any(|r| r.status == "queued" || crate::orchestration::is_live(&r.status))
                {
                    continue;
                }
                thread.shell()
            };
            let Some(at) = decision(&row, &settings, crate::now().into()) else {
                continue;
            };
            let Some(snapshot) = row["updatedAt"].as_str().filter(|s| !s.is_empty()) else {
                continue;
            };
            let Ok(at) = u64::try_from(at) else { continue };
            let command = json!({"type":"thread.auto-settle","threadId":id,
                "commandId":format!("server:auto-settle:{id}:{}",uuid::Uuid::new_v4()),
                "snapshotAt":snapshot,"settledAt":crate::thread_projection::iso(at)});
            if let Err(error) =
                crate::orchestration::dispatch_orchestration_command(host.clone(), command).await
            {
                tracing::debug!(%id, %error, "automatic settlement skipped");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn fixture() -> (Value, Value) {
        (
            json!({"createdAt":"1970-01-01T00:00:00Z","projectId":"p","latestRunCompletedAt":"1970-01-02T00:00:00Z"}),
            json!({"sidebarAutoSettleAfterDays":7,"sidebarAutoSettleOnMerge":true}),
        )
    }
    #[test]
    fn inactivity_respects_snooze_overrides_and_protected_work() {
        let (mut row, mut settings) = fixture();
        assert_eq!(decision(&row, &settings, 8 * DAY), None);
        assert_eq!(decision(&row, &settings, 9 * DAY), Some(DAY));
        for field in [
            "pinnedAt",
            "activityRunStatus",
            "pendingRuntimeRequest",
            "autoSettleDisabledAt",
            "archivedAt",
            "settledOverride",
            "activeRunId",
        ] {
            row[field] = json!("set");
            assert_eq!(decision(&row, &settings, 9 * DAY), None, "{field}");
            row[field] = Value::Null;
        }
        row["snoozedUntil"] = json!("1970-01-10T00:00:00Z");
        assert_eq!(decision(&row, &settings, 10 * DAY), None);
        settings["projectSettingsOverrides"] = json!({"p":{"sidebarAutoSettleAfterDays":null}});
        assert_eq!(decision(&row, &settings, 20 * DAY), None);
    }
    #[test]
    fn closed_pr_settles_even_with_both_optional_triggers_off() {
        let (mut row, mut settings) = fixture();
        settings["projectSettingsOverrides"] = json!({"p":{
            "sidebarAutoSettleAfterDays":null,"sidebarAutoSettleOnMerge":false,
            "sidebarAutoSettleKeepPullRequests":true
        }});
        assert_eq!(decision(&row, &settings, 12 * DAY), None);
        row["pullRequests"] =
            json!([{"snapshot":{"state":"merged","mergedAt":"1970-01-03T00:00:00Z"}}]);
        assert_eq!(decision(&row, &settings, 12 * DAY), None);
        row["pullRequests"][0]["snapshot"] =
            json!({"state":"closed","closedAt":"1970-01-03T00:00:00Z"});
        assert_eq!(decision(&row, &settings, 12 * DAY), Some(DAY));
        row["pullRequests"][0]["watch"] = json!({});
        assert_eq!(decision(&row, &settings, 12 * DAY), None);
        row["pullRequests"][0]["watch"] = Value::Null;
        row["latestUserMessageAt"] = json!("1970-01-04T00:00:00Z");
        assert_eq!(decision(&row, &settings, 12 * DAY), None);
    }

    #[test]
    fn merge_requires_all_visible_links_finished_and_no_later_prompt() {
        let (mut row, mut settings) = fixture();
        row["pullRequests"] =
            json!([{"snapshot":{"state":"merged","mergedAt":"1970-01-03T00:00:00Z"}}]);
        assert_eq!(decision(&row, &settings, 3 * DAY), Some(DAY));
        settings["sidebarAutoSettleOnMerge"] = false.into();
        assert_eq!(decision(&row, &settings, 3 * DAY), None);
        settings["sidebarAutoSettleOnMerge"] = true.into();
        row["latestUserMessageAt"] = json!("1970-01-04T00:00:00Z");
        assert_eq!(decision(&row, &settings, 4 * DAY), None);
        row["latestUserMessageAt"] = Value::Null;
        row["pullRequests"]
            .as_array_mut()
            .unwrap()
            .push(json!({"snapshot":{"state":"open"}}));
        assert_eq!(decision(&row, &settings, 3 * DAY), None);
        assert_eq!(decision(&row, &settings, 10 * DAY), Some(DAY));
        settings["sidebarAutoSettleKeepPullRequests"] = true.into();
        assert_eq!(decision(&row, &settings, 10 * DAY), None);
        row["pullRequests"][1]["source"] = json!("stack-dismissed");
        assert_eq!(decision(&row, &settings, 3 * DAY), Some(DAY));
    }
}
