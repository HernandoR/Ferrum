//! Fork addition (docs/shared-store.md 2.1.1): brings a database at an older migration ledger up
//! to the pinned reference's head, when the server is started with `--migrate-database`.
//!
//! Each migration is a port of the reference's own (`persistence/Migrations/<id>_<name>.ts`): the
//! same statements in the same order, recorded in `effect_sql_migrations` under the same id and
//! name, one transaction each, as the reference's `Migrator` runs them. A database it migrates is
//! the one the reference would have left (`tests/fixtures/statev2_migration`).
use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior};
use std::path::{Path, PathBuf};

/// The oldest ledger head this server migrates from. Not3 Code releases pinned 119 and 121;
/// homes below this are refused as before.
pub const OLDEST_MIGRATABLE: i64 = 119;

struct Migration {
    id: i64,
    name: &'static str,
    apply: fn(&Transaction<'_>) -> rusqlite::Result<()>,
}

/// From [`OLDEST_MIGRATABLE`] + 1 to the pinned reference's head, in order.
const MIGRATIONS: [Migration; 66] = [
    Migration {
        id: 120,
        name: "PeerLinkReachabilityErrors",
        apply: |tx| {
            tx.execute_batch(
                "
    UPDATE peer_environment_links SET last_error = NULL
    WHERE last_error LIKE '% did not answer%'
      OR last_error LIKE 'Transport error (%'
      OR last_error LIKE 'Transport: %'
      OR last_error LIKE 'Operation timed out after %'
  ",
            )
        },
    },
    Migration {
        id: 121,
        name: "AgentFeedbackErrorCode",
        apply: |tx| {
            tx.execute_batch("ALTER TABLE agent_feedback ADD COLUMN error_code TEXT")?;
            tx.execute_batch(
                "CREATE INDEX agent_feedback_problem_idx ON agent_feedback(subject, created_at)",
            )
        },
    },
    Migration {
        id: 122,
        name: "WorkflowOpenedRunReceipts",
        apply: |tx| {
            tx.execute_batch(
                "
    CREATE TABLE workflow_opened_run_receipts (
      workflow TEXT NOT NULL,
      idempotency_key TEXT NOT NULL,
      PRIMARY KEY (workflow, idempotency_key)
    ) WITHOUT ROWID
  ",
            )
        },
    },
    Migration {
        id: 123,
        name: "WorkflowRunTagIndex",
        apply: |tx| {
            tx.execute_batch(
                "
    CREATE INDEX IF NOT EXISTS workflow_runs_status_tags
    ON workflow_runs (status, started_at, tags_json)
  ",
            )
        },
    },
    Migration {
        id: 124,
        name: "PullRequestThreadIndex",
        apply: |tx| {
            tx.execute_batch(
                "
    CREATE INDEX IF NOT EXISTS orchestration_v2_projection_threads_pull_requests_idx
    ON orchestration_v2_projection_threads(updated_at, thread_id, archived_at)
    WHERE deleted_at IS NULL
      AND (CASE WHEN json_valid(payload_json) THEN json_type(payload_json, '$.pullRequests[0]') END) IS NOT NULL
  ",
            )
        },
    },
    Migration {
        id: 125,
        name: "WorkflowRunReferenceLookup",
        apply: |tx| {
            tx.execute_batch(
                "
    CREATE INDEX IF NOT EXISTS workflow_run_references_key ON workflow_run_references (key)
  ",
            )?;
            tx.execute_batch(
                "
    CREATE INDEX IF NOT EXISTS workflow_run_references_url ON workflow_run_references (url)
    WHERE url IS NOT NULL
  ",
            )
        },
    },
    Migration {
        id: 126,
        name: "ScheduledTaskPendingOutcome",
        apply: |tx| {
            tx.execute_batch(
                "ALTER TABLE scheduled_tasks ADD COLUMN pending_outcome_thread_id TEXT",
            )?;
            tx.execute_batch(
                "ALTER TABLE scheduled_tasks ADD COLUMN pending_outcome_message_id TEXT",
            )
        },
    },
    Migration {
        id: 127,
        name: "ScheduledRunPromptIndex",
        apply: |tx| {
            tx.execute_batch(
                "
    CREATE INDEX orchestration_v2_projection_runs_scheduled_prompt_idx
    ON orchestration_v2_projection_runs(thread_id, json_extract(payload_json, '$.userMessageId'), ordinal)
    WHERE json_valid(payload_json)
      AND json_extract(payload_json, '$.userMessageId') GLOB 'scheduled-task-message:*'
  ",
            )
        },
    },
    Migration {
        id: 128,
        name: "RunRestartContinuationIndex",
        apply: |tx| {
            tx.execute_batch(
                "
    CREATE INDEX orchestration_v2_projection_runs_restart_continuation_idx
    ON orchestration_v2_projection_runs(
      thread_id, json_extract(payload_json, '$.restartContinuationOfRunId'), ordinal
    )
    WHERE json_valid(payload_json)
      AND json_extract(payload_json, '$.restartContinuationOfRunId') IS NOT NULL
  ",
            )
        },
    },
    Migration {
        id: 129,
        name: "PendingSettleScripts",
        apply: |tx| {
            tx.execute_batch(
                "
    CREATE TABLE pending_settle_scripts (
      thread_id TEXT PRIMARY KEY,
      settled_at TEXT NOT NULL
    )
  ",
            )
        },
    },
    Migration {
        id: 130,
        name: "CleanMessageSearchIndex",
        apply: clean_message_search_index,
    },
    Migration {
        id: 131,
        name: "WorkflowRunResultPreviews",
        apply: |tx| {
            tx.execute_batch(
                "
    CREATE TABLE workflow_run_result_previews (
      run_id TEXT PRIMARY KEY NOT NULL REFERENCES workflow_runs(run_id) ON DELETE CASCADE,
      preview_json TEXT NOT NULL
    ) WITHOUT ROWID
  ",
            )
        },
    },
    Migration {
        id: 132,
        name: "DropCommandReceiptSequenceIndex",
        apply: |tx| tx.execute_batch("DROP INDEX IF EXISTS idx_orch_command_receipts_sequence"),
    },
    Migration {
        id: 133,
        name: "StripStoredToolOutputImageBytes",
        apply: strip_stored_tool_output_image_bytes,
    },
    Migration {
        id: 134,
        name: "RefreshLinkLabelSearchText",
        apply: |tx| refresh_message_text(tx, MessageRefresh::LinkLabels),
    },
    Migration {
        id: 135,
        name: "ScheduledTaskGateScript",
        apply: |tx| tx.execute_batch("ALTER TABLE scheduled_tasks ADD COLUMN gate_script TEXT;"),
    },
    Migration {
        id: 136,
        name: "DropUnusedNodeAndTurnItemIndexes",
        apply: |tx| {
            tx.execute_batch(
                "DROP INDEX IF EXISTS orchestration_v2_projection_nodes_parent_idx;
DROP INDEX IF EXISTS orchestration_v2_projection_nodes_provider_turn_idx;
DROP INDEX IF EXISTS orchestration_v2_projection_turn_items_provider_turn_idx;",
            )
        },
    },
    Migration {
        id: 137,
        name: "EffectClaimIndex",
        apply: |tx| {
            tx.execute_batch(
                "DROP INDEX IF EXISTS orchestration_v2_effect_outbox_claim_idx;
CREATE INDEX orchestration_v2_effect_outbox_claim_idx
    ON orchestration_v2_effect_outbox(status, available_at, created_at, effect_id)
  ;",
            )
        },
    },
    Migration {
        id: 138,
        name: "ActiveShellIndexDelegatedFrom",
        apply: |tx| {
            tx.execute_batch(include_str!(
                "migrations/138_ActiveShellIndexDelegatedFrom.sql"
            ))
        },
    },
    Migration {
        id: 139,
        name: "TurnItemFoldPlanningIndexes",
        apply: |tx| {
            tx.execute_batch("CREATE INDEX IF NOT EXISTS orchestration_v2_projection_turn_items_window_ordinal_idx
    ON orchestration_v2_projection_turn_items(
      thread_id, ordinal, turn_item_id, run_id, type, status, node_id, inline_work_output
    )
    WHERE inline_work_output >= 0
  ;
CREATE INDEX IF NOT EXISTS orchestration_v2_projection_turn_items_fold_run_idx
    ON orchestration_v2_projection_turn_items(
      run_id, ordinal, turn_item_id, thread_id, type, status, node_id, parent_item_id,
      inline_work_output
    )
    WHERE inline_work_output >= 0
  ;
CREATE INDEX IF NOT EXISTS orchestration_v2_projection_nodes_root_idx
    ON orchestration_v2_projection_nodes(node_id, root_node_id)
    WHERE root_node_id IS NOT NULL
  ;")
        },
    },
    Migration {
        id: 140,
        name: "LimitRecoveryWakeIndex",
        apply: |tx| {
            tx.execute_batch("CREATE INDEX IF NOT EXISTS orchestration_v2_projection_threads_limit_recovery_wake_idx
    ON orchestration_v2_projection_threads(
      CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.limitRecovery.resetAt') END,
      CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.snoozedUntil') END
    )
    WHERE deleted_at IS NULL
      AND CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.limitRecovery.autoResume') END = 1
  ;")
        },
    },
    Migration {
        id: 141,
        name: "PendingHandoffIndex",
        apply: |tx| {
            tx.execute_batch("CREATE INDEX IF NOT EXISTS orchestration_v2_projection_threads_pending_handoff_idx
    ON orchestration_v2_projection_threads(updated_at, thread_id)
    WHERE deleted_at IS NULL AND archived_at IS NULL
      AND (CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.handoff.state') END)
        IN ('pending', 'departing')
  ;")
        },
    },
    Migration {
        id: 142,
        name: "ThreadWorktreeLookupIndex",
        apply: |tx| {
            tx.execute_batch("CREATE INDEX IF NOT EXISTS orchestration_v2_projection_threads_worktree_lookup_idx
    ON orchestration_v2_projection_threads(
      CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.worktreePath') END,
      project_id,
      thread_id,
      archived_at
    )
    WHERE deleted_at IS NULL
      AND CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.worktreePath') END IS NOT NULL
  ;")
        },
    },
    Migration {
        id: 143,
        name: "IssueThreadIndex",
        apply: |tx| {
            tx.execute_batch("CREATE INDEX IF NOT EXISTS orchestration_v2_projection_threads_issues_idx
    ON orchestration_v2_projection_threads(updated_at DESC, thread_id ASC)
    WHERE deleted_at IS NULL
      AND (CASE WHEN json_valid(payload_json) THEN json_type(payload_json, '$.issues[0]') END) IS NOT NULL
  ;")
        },
    },
    Migration {
        id: 144,
        name: "ScheduledTaskSendMode",
        apply: |tx| {
            tx.execute_batch(
                "ALTER TABLE scheduled_tasks ADD COLUMN send_mode TEXT NOT NULL DEFAULT 'queue';
ALTER TABLE scheduled_tasks ADD COLUMN last_run_queued INTEGER NOT NULL DEFAULT 0;",
            )
        },
    },
    Migration {
        id: 145,
        name: "SubagentResultTransferIndex",
        apply: |tx| {
            tx.execute_batch("CREATE INDEX IF NOT EXISTS orchestration_v2_projection_context_transfers_subagent_result_idx
    ON orchestration_v2_projection_context_transfers(source_thread_id, target_thread_id)
    WHERE type = 'subagent_result'
  ;")
        },
    },
    Migration {
        id: 146,
        name: "EffectOutboxPruneIndex",
        apply: |tx| {
            tx.execute_batch(
                "CREATE INDEX IF NOT EXISTS orchestration_v2_effect_outbox_prune_settled_idx
    ON orchestration_v2_effect_outbox(status, completed_at)
    WHERE status IN ('succeeded', 'cancelled')
  ;",
            )
        },
    },
    Migration {
        id: 147,
        name: "WorkflowStepThreadIndex",
        apply: |tx| {
            tx.execute_batch(
                "CREATE INDEX IF NOT EXISTS workflow_steps_thread
    ON workflow_steps (run_id, started_at)
    WHERE thread_id IS NOT NULL
  ;",
            )
        },
    },
    Migration {
        id: 148,
        name: "HomeWidgets",
        apply: |tx| {
            tx.execute_batch(
                "CREATE TABLE IF NOT EXISTS home_widgets (
      widget_id TEXT PRIMARY KEY,
      title TEXT NOT NULL,
      elements_json TEXT NOT NULL,
      thread_id TEXT,
      created_at TEXT NOT NULL,
      updated_at TEXT NOT NULL
    )
  ;",
            )
        },
    },
    Migration {
        id: 149,
        name: "HomeWidgetInlineWorkOutput",
        apply: |tx| {
            tx.execute_batch(
                "UPDATE orchestration_v2_projection_turn_items
    SET inline_work_output = 1
    WHERE thread_id IN (
        SELECT thread_id FROM orchestration_v2_projection_threads WHERE updated_at >= '2026-12-15'
      )
      AND updated_at >= '2026-12-15' AND type = 'dynamic_tool' AND inline_work_output = 0
      AND payload_json LIKE '%\"toolName\":\"%t3_widget_set\"%'
  ;",
            )
        },
    },
    Migration {
        id: 150,
        name: "ActiveThreadGroupIndex",
        apply: |tx| {
            tx.execute_batch("CREATE INDEX orchestration_v2_projection_threads_active_group_idx
    ON orchestration_v2_projection_threads(
      CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.group.id') END,
      updated_at, thread_id
    )
    WHERE deleted_at IS NULL AND archived_at IS NULL
      AND CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.group.id') END IS NOT NULL
  ;")
        },
    },
    Migration {
        id: 151,
        name: "WebhookTaskDueIndex",
        apply: |tx| {
            tx.execute_batch(
                "CREATE INDEX idx_webhook_pending_task_due
    ON scheduled_task_webhook_pending(task_id, due_at)
  ;",
            )
        },
    },
    Migration {
        id: 152,
        name: "GuestShareLookupIndex",
        apply: |tx| {
            tx.execute_batch("CREATE INDEX IF NOT EXISTS orchestration_v2_projection_threads_guest_share_idx
    ON orchestration_v2_projection_threads(
      CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.guestShare.id') END
    )
    WHERE CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.guestShare.id') END IS NOT NULL
  ;")
        },
    },
    Migration {
        id: 153,
        name: "RunUpdatedEventIndex",
        apply: |tx| {
            tx.execute_batch(
                "CREATE INDEX IF NOT EXISTS orchestration_events_v2_run_updated_idx
    ON orchestration_events(stream_id, sequence)
    WHERE application_event_version = 2
      AND aggregate_kind = 'thread'
      AND event_type = 'run.updated'
  ;",
            )
        },
    },
    Migration {
        id: 154,
        name: "WorkflowRunsByWorkflowIndex",
        apply: |tx| {
            tx.execute_batch(
                "CREATE INDEX IF NOT EXISTS workflow_runs_workflow_started
    ON workflow_runs (workflow, started_at)
  ;",
            )
        },
    },
    Migration {
        id: 155,
        name: "WorkflowExpiryIndexes",
        apply: |tx| {
            tx.execute_batch(
                "CREATE INDEX IF NOT EXISTS workflow_mail_expires_at
    ON workflow_mail (expires_at)
  ;
CREATE INDEX IF NOT EXISTS workflow_signals_kept_until
    ON workflow_signals (kept_until)
  ;",
            )
        },
    },
    Migration {
        id: 156,
        name: "WorkflowRunningStepIndex",
        apply: |tx| {
            tx.execute_batch(
                "CREATE INDEX IF NOT EXISTS workflow_steps_running
    ON workflow_steps (run_id, started_at)
    WHERE status = 'running'
  ;",
            )
        },
    },
    Migration {
        id: 157,
        name: "FreshContextRunIndex",
        apply: |tx| {
            tx.execute_batch(
                "CREATE INDEX IF NOT EXISTS orchestration_v2_projection_runs_fresh_context_idx
    ON orchestration_v2_projection_runs(thread_id, ordinal)
    WHERE json_valid(payload_json)
      AND json_extract(payload_json, '$.freshContext') = 1
  ;",
            )
        },
    },
    Migration {
        id: 158,
        name: "WorkflowRunsParentWaitIndex",
        apply: |tx| {
            tx.execute_batch(
                "DROP INDEX IF EXISTS workflow_runs_parent;
CREATE INDEX IF NOT EXISTS workflow_runs_parent_wait
    ON workflow_runs (parent_run_id, parent_wait)
  ;",
            )
        },
    },
    Migration {
        id: 159,
        name: "LiveRunForkIndex",
        apply: |tx| {
            tx.execute_batch("CREATE INDEX IF NOT EXISTS orchestration_v2_projection_threads_live_run_fork_idx
    ON orchestration_v2_projection_threads(
      CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.forkedFrom.threadId') END
    )
    WHERE deleted_at IS NULL
      AND (CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.forkedFrom.type') END) = 'run'
  ;")
        },
    },
    Migration {
        id: 160,
        name: "ProjectSettledThreadsIndex",
        apply: |tx| {
            tx.execute_batch(include_str!(
                "migrations/160_ProjectSettledThreadsIndex.sql"
            ))
        },
    },
    Migration {
        id: 161,
        name: "TimelineHistoryReadIndexes",
        apply: |tx| {
            tx.execute_batch(include_str!(
                "migrations/161_TimelineHistoryReadIndexes.sql"
            ))
        },
    },
    Migration {
        id: 162,
        name: "LegacyCommandReceiptsIndex",
        apply: |tx| {
            tx.execute_batch(
                "CREATE INDEX IF NOT EXISTS orchestration_command_receipts_legacy_thread_idx
    ON orchestration_command_receipts(command_type)
    WHERE command_type = 'legacy'
      AND aggregate_kind = 'thread'
  ;",
            )
        },
    },
    Migration {
        id: 163,
        name: "ThreadMessageCjkSearch",
        apply: |tx| {
            tx.execute_batch(include_str!("migrations/163_ThreadMessageCjkSearch.sql"))?;
            install_search_triggers(tx, CJK_SEARCH)?;
            refresh_message_text(tx, MessageRefresh::Cjk)
        },
    },
    Migration {
        id: 164,
        name: "ProviderThreadNativeIdIndex",
        apply: |tx| {
            tx.execute_batch("CREATE INDEX IF NOT EXISTS orchestration_v2_projection_provider_threads_native_id_idx
    ON orchestration_v2_projection_provider_threads(
      driver,
      provider_instance_id,
      CASE
        WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.nativeThreadRef.nativeId')
      END,
      thread_id
    )
    WHERE (
      CASE
        WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.nativeThreadRef.nativeId')
      END
    ) IS NOT NULL
  ;")
        },
    },
    Migration {
        id: 165,
        name: "ProviderTurnUsageIndex",
        apply: |tx| {
            tx.execute_batch(
                "CREATE INDEX IF NOT EXISTS orchestration_v2_projection_provider_turns_usage_idx
    ON orchestration_v2_projection_provider_turns(
      provider_thread_id,
      (CASE
        WHEN lower(json_extract(payload_json, '$.tokenUsage.updatedAt')) = 'now' THEN NULL
        ELSE julianday(json_extract(payload_json, '$.tokenUsage.updatedAt'))
      END) DESC,
      ordinal
    )
    WHERE json_extract(payload_json, '$.tokenUsage') IS NOT NULL
  ;",
            )
        },
    },
    Migration {
        id: 166,
        name: "PendingMergeBackTransferIndex",
        apply: |tx| {
            tx.execute_batch("CREATE INDEX IF NOT EXISTS orchestration_v2_projection_context_transfers_pending_merge_back_idx
    ON orchestration_v2_projection_context_transfers(source_thread_id, target_thread_id)
    WHERE type = 'merge_back' AND status = 'pending'
  ;")
        },
    },
    Migration {
        id: 167,
        name: "RemoteDelegatedTaskIndex",
        apply: |tx| {
            tx.execute_batch(
                "CREATE INDEX IF NOT EXISTS orchestration_v2_projection_subagents_remote_idx
    ON orchestration_v2_projection_subagents((
  json_type(payload_json, '$.result') = 'null'
  OR (
    json_extract(payload_json, '$.status') IN ('cancelled', 'interrupted')
    AND json_type(payload_json, '$.remoteChild.stoppedThere') IS NOT 'true'
  )
  OR json_type(payload_json, '$.remoteChild.stoppedThere') = 'false'
), thread_id)
    WHERE origin = 'app_owned' AND child_thread_id IS NULL
  AND json_valid(payload_json) AND json_type(payload_json, '$.remoteChild') = 'object'
  ;",
            )
        },
    },
    Migration {
        id: 168,
        name: "TurnPlanningIndexes",
        apply: |tx| tx.execute_batch(include_str!("migrations/168_TurnPlanningIndexes.sql")),
    },
    Migration {
        id: 169,
        name: "LiveWindowReadIndexes",
        apply: |tx| tx.execute_batch(include_str!("migrations/169_LiveWindowReadIndexes.sql")),
    },
    Migration {
        id: 170,
        name: "TaskFolderBaseBranch",
        apply: |tx| tx.execute_batch("ALTER TABLE task_folders ADD COLUMN base_branch TEXT;"),
    },
    Migration {
        id: 171,
        name: "DeletedThreadWorktreeIndex",
        apply: |tx| {
            tx.execute_batch("CREATE INDEX IF NOT EXISTS orchestration_v2_projection_threads_deleted_worktree_idx
    ON orchestration_v2_projection_threads(project_id)
    WHERE deleted_at IS NOT NULL
      AND CASE WHEN json_valid(payload_json) THEN json_extract(payload_json, '$.worktreePath') END IS NOT NULL
  ;")
        },
    },
    Migration {
        id: 172,
        name: "PullRequestWatchCandidateIndex",
        apply: |tx| {
            tx.execute_batch("CREATE INDEX IF NOT EXISTS orchestration_v2_projection_threads_pull_request_watch_idx
    ON orchestration_v2_projection_threads(thread_id)
    WHERE deleted_at IS NULL AND archived_at IS NULL
  AND (instr(payload_json, '\"watch\"') > 0 OR instr(payload_json, char(92) || 'u00') > 0)
  ;")
        },
    },
    Migration {
        id: 173,
        name: "RemoteResultIndex",
        apply: |tx| {
            tx.execute_batch(
                "CREATE INDEX IF NOT EXISTS orchestration_v2_projection_subagents_remote_result_idx
    ON orchestration_v2_projection_subagents(
      thread_id,
      json_extract(payload_json, '$.remoteResultRunId'),
      json_extract(payload_json, '$.completionDelivery.sharedRemoteResult')
    )
    WHERE json_valid(payload_json) AND json_extract(payload_json, '$.remoteResultRunId') IS NOT NULL
  ;",
            )
        },
    },
    Migration {
        id: 174,
        name: "DeletedThreadIndex",
        apply: |tx| {
            tx.execute_batch(
                "CREATE INDEX IF NOT EXISTS orchestration_v2_projection_threads_deleted_idx
    ON orchestration_v2_projection_threads(thread_id)
    WHERE deleted_at IS NOT NULL
  ;",
            )
        },
    },
    Migration {
        id: 175,
        name: "RunProviderInstanceIndex",
        apply: |tx| {
            tx.execute_batch(
                "CREATE INDEX IF NOT EXISTS orchestration_v2_projection_runs_thread_instance_idx
    ON orchestration_v2_projection_runs(thread_id, provider_instance_id)
  ;",
            )
        },
    },
    Migration {
        id: 176,
        name: "WorkflowStepThreadIndexes",
        apply: |tx| tx.execute_batch(include_str!("migrations/176_WorkflowStepThreadIndexes.sql")),
    },
    Migration {
        id: 177,
        name: "ProviderAutoUpdateReleases",
        apply: |tx| {
            tx.execute_batch(
                "CREATE TABLE provider_auto_update_releases (
      installation TEXT PRIMARY KEY,
      version TEXT NOT NULL,
      install_at INTEGER NOT NULL,
      attempts INTEGER NOT NULL
    )
  ;",
            )
        },
    },
    Migration {
        id: 178,
        name: "ScheduledTaskCreatedFrom",
        apply: |tx| {
            tx.execute_batch("ALTER TABLE scheduled_tasks ADD COLUMN created_from_json TEXT;")
        },
    },
    Migration {
        id: 179,
        name: "ContextHandoffWindowIndex",
        apply: |tx| {
            tx.execute_batch(
                "CREATE INDEX IF NOT EXISTS orchestration_v2_projection_context_handoffs_window_idx
    ON orchestration_v2_projection_context_handoffs(
      thread_id,
      status,
      context_handoff_id,
      CASE WHEN json_valid(payload_json) THEN json_replace(
        json_remove(payload_json, '$.history', '$.delivery.omittedItemIds', '$.delivery.runId'),
        '$.summaryText', '', '$.delivery.itemIds', json('[]')
      ) END
    )
  ;",
            )
        },
    },
    Migration {
        id: 180,
        name: "ScopedMessageSearchThreadTriggers",
        apply: refresh_search_triggers,
    },
    Migration {
        id: 181,
        name: "RefreshEscapeSearchText",
        apply: |tx| refresh_message_text(tx, MessageRefresh::Escapes),
    },
    Migration {
        id: 182,
        name: "WorkflowStepMessage",
        apply: |tx| tx.execute_batch("ALTER TABLE workflow_steps ADD COLUMN message_id TEXT;"),
    },
    Migration {
        id: 183,
        name: "DeletedThreadCleanupClaims",
        apply: |tx| {
            tx.execute_batch(
                "ALTER TABLE orchestration_v2_effect_outbox
    ADD COLUMN deleted_thread_cleanup INTEGER NOT NULL DEFAULT 0
  ;
UPDATE orchestration_v2_effect_outbox
    SET deleted_thread_cleanup = 1
    WHERE status IN ('pending', 'running')
      AND effect_type IN (
        'scheduled-tasks.cleanup', 'terminal.cleanup', 'preview.cleanup',
        'attachment.cleanup', 'thread-content.purge'
      )
      AND EXISTS (
        SELECT 1 FROM orchestration_v2_effect_outbox AS purge
        WHERE purge.thread_id = orchestration_v2_effect_outbox.thread_id
          AND purge.status IN ('pending', 'running')
          AND purge.effect_type = 'thread-content.purge'
      )
  ;
CREATE INDEX orchestration_v2_effect_outbox_claim_live_idx
    ON orchestration_v2_effect_outbox(status, available_at, created_at, effect_id)
    WHERE status = 'pending' AND deleted_thread_cleanup = 0
  ;",
            )
        },
    },
    Migration {
        id: 184,
        name: "LatestAuthoredMessageIndex",
        apply: |tx| {
            tx.execute_batch("CREATE INDEX IF NOT EXISTS orchestration_v2_projection_messages_latest_authored_idx
    ON orchestration_v2_projection_messages(thread_id, updated_at DESC, message_id DESC)
    WHERE role = 'user'
      AND json_valid(payload_json)
      AND json_extract(payload_json, '$.createdBy') = 'user'
      AND json_extract(payload_json, '$.scheduledTaskId') IS NULL
  ;")
        },
    },
    Migration {
        id: 185,
        name: "FewerEventIndexWrites",
        apply: |tx| {
            tx.execute_batch(
                "DROP INDEX IF EXISTS idx_orch_events_stream_sequence;
DROP INDEX IF EXISTS idx_orch_events_command_id;
CREATE INDEX idx_orch_events_command_id
    ON orchestration_events(command_id)
    WHERE command_id IS NOT NULL
  ;",
            )
        },
    },
];

const MESSAGE_SEARCH: &str = "orchestration_v2_message_search";

/// `createMessageSearchTriggers`' triggers, in the order it creates them.
const MESSAGE_SEARCH_TRIGGERS: [&str; 5] = [
    "orchestration_v2_message_search_insert",
    "orchestration_v2_message_search_update",
    "orchestration_v2_message_search_delete",
    "orchestration_v2_message_search_thread_exclude",
    "orchestration_v2_message_search_thread_include",
];

/// The thread filter of the include trigger's refill, which a whole-index rebuild leaves out.
const THREAD_FILTER: &str = "WHERE messages.thread_id = new.thread_id\n          AND ";

/// The reference's message search triggers, as the pinned reference's schema stores them, and
/// `rebuildMessageSearch`'s refill: the include trigger's refill over every thread.
fn message_search_statements() -> rusqlite::Result<(Vec<String>, String)> {
    let reference = Connection::open_in_memory()?;
    reference.execute_batch(super::REFERENCE_SCHEMA)?;
    let mut triggers = Vec::new();
    for name in MESSAGE_SEARCH_TRIGGERS {
        triggers.push(reference.query_row(
            "SELECT sql FROM sqlite_schema WHERE type = 'trigger' AND name = ?1",
            [name],
            |row| row.get::<_, String>(0),
        )?);
    }
    let include = &triggers[4];
    let refill = include
        .find("INSERT INTO orchestration_v2_message_search (rowid, text)")
        .zip(include.rfind(';'))
        .map(|(start, end)| include[start..end].replacen(THREAD_FILTER, "WHERE ", 1))
        .filter(|refill| !refill.contains("new."))
        .ok_or_else(|| {
            failure("the reference's message search include trigger has an unexpected shape".into())
        })?;
    Ok((triggers, refill))
}

const CJK_SEARCH: &str = "orchestration_v2_message_cjk_search";

/// The two search indexes have parallel triggers. Copy their definitions from the
/// generated schema so upgraded and newly created homes use exactly the same SQL.
fn install_search_triggers(tx: &Transaction<'_>, table: &str) -> rusqlite::Result<()> {
    let reference = Connection::open_in_memory()?;
    reference.execute_batch(super::REFERENCE_SCHEMA)?;
    for base in MESSAGE_SEARCH_TRIGGERS {
        let name = base.replacen(MESSAGE_SEARCH, table, 1);
        let sql: String = reference.query_row(
            "SELECT sql FROM sqlite_schema WHERE type = 'trigger' AND name = ?1",
            [&name],
            |row| row.get(0),
        )?;
        tx.execute_batch(&format!("DROP TRIGGER IF EXISTS {name}"))?;
        tx.execute_batch(&sql)?;
    }
    Ok(())
}

fn refresh_search_triggers(tx: &Transaction<'_>) -> rusqlite::Result<()> {
    for table in [MESSAGE_SEARCH, CJK_SEARCH] {
        if has_object(tx, table)? {
            install_search_triggers(tx, table)?;
        }
    }
    Ok(())
}

#[derive(Clone, Copy)]
enum MessageRefresh {
    LinkLabels,
    Cjk,
    Escapes,
}

/// Backfill in bounded rowid pages, as in migrations 134, 163 and 181.
/// Finish reading each page before writing it so trigger activity never
/// changes the result of a SELECT that is still in progress.
fn refresh_message_text(tx: &Transaction<'_>, refresh: MessageRefresh) -> rusqlite::Result<()> {
    let filter = match refresh {
        MessageRefresh::LinkLabels => "message_id > '' AND payload_json LIKE '%](%'",
        MessageRefresh::Cjk => "message_id > '' AND length(CAST(COALESCE(search_text, payload_json) AS BLOB)) > length(COALESCE(search_text, payload_json))",
        MessageRefresh::Escapes => r"search_text IS NOT NULL OR payload_json LIKE '%\\%' OR payload_json LIKE '%&#9%'",
    };
    let mut read = tx.prepare(&format!(
        "SELECT rowid, json_extract(payload_json, '$.text'), search_text
         FROM orchestration_v2_projection_messages
         WHERE rowid >= ?1 AND streaming = 0 AND ({filter})
           AND json_valid(payload_json) AND json_type(payload_json, '$.text') = 'text'
         ORDER BY rowid LIMIT 500"
    ))?;
    let update = match refresh {
        MessageRefresh::LinkLabels => "search_text = ?2",
        MessageRefresh::Cjk => "cjk_bigrams = ?2",
        MessageRefresh::Escapes => "search_text = ?2, cjk_bigrams = ?3",
    };
    let mut write = tx.prepare(&format!(
        "UPDATE orchestration_v2_projection_messages SET {update} WHERE rowid = ?1"
    ))?;
    let mut start = i64::MIN;
    loop {
        let page = read
            .query_map([start], |row| {
                Ok((
                    row.get::<_, i64>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, Option<String>>(2)?,
                ))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        for (id, text, stored) in &page {
            if matches!(refresh, MessageRefresh::Cjk) {
                if let Some(pairs) =
                    crate::thread_search::cjk_pairs(stored.as_deref().unwrap_or(text))
                {
                    write.execute((id, pairs))?;
                }
                continue;
            }
            let readable = super::write::search_text(text);
            if &readable == stored {
                continue;
            }
            if matches!(refresh, MessageRefresh::Escapes) {
                let pairs = crate::thread_search::cjk_pairs(readable.as_deref().unwrap_or(text));
                write.execute((id, readable, pairs))?;
            } else {
                write.execute((id, readable))?;
            }
        }
        let Some(next) = page.last().and_then(|(id, _, _)| id.checked_add(1)) else {
            break;
        };
        if page.len() < 500 {
            break;
        }
        start = next;
    }
    Ok(())
}

fn failure(message: String) -> rusqlite::Error {
    rusqlite::Error::SqliteFailure(
        rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_ERROR),
        Some(message),
    )
}

fn has_object(tx: &Transaction<'_>, name: &str) -> rusqlite::Result<bool> {
    tx.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE name = ?1)",
        [name],
        |row| row.get(0),
    )
}

/// Migration 130: `recreateMessageSearchTriggers`, then `rebuildMessageSearch`. A database without
/// the search index (an SQLite without FTS5 trigrams) has neither.
fn clean_message_search_index(tx: &Transaction<'_>) -> rusqlite::Result<()> {
    if !has_object(tx, MESSAGE_SEARCH)? {
        return Ok(());
    }
    let (triggers, refill) = message_search_statements()?;
    for name in MESSAGE_SEARCH_TRIGGERS {
        tx.execute_batch(&format!("DROP TRIGGER IF EXISTS {name}"))?;
    }
    for trigger in &triggers {
        tx.execute_batch(trigger)?;
    }
    tx.execute_batch(&format!(
        "INSERT INTO {MESSAGE_SEARCH} ({MESSAGE_SEARCH}) VALUES ('delete-all')"
    ))?;
    tx.execute_batch(&refill)
}

/// Migration 133: strips the image bytes the reference no longer stores from earlier
/// `dynamic_tool` turn items and their `turn-item.updated` events. Rows are read one at a time:
/// old payloads can hold many MB of image data each.
fn strip_stored_tool_output_image_bytes(tx: &Transaction<'_>) -> rusqlite::Result<()> {
    strip_rows(
        tx,
        "SELECT rowid FROM orchestration_v2_projection_turn_items
         WHERE type = 'dynamic_tool' AND instr(payload_json, 'image') > 0 AND json_valid(payload_json)
         ORDER BY rowid",
        "SELECT payload_json FROM orchestration_v2_projection_turn_items WHERE rowid = ?1",
        "UPDATE orchestration_v2_projection_turn_items SET payload_json = ?2 WHERE rowid = ?1",
    )?;
    strip_rows(
        tx,
        "SELECT sequence FROM orchestration_events
         WHERE application_event_version = 2 AND aggregate_kind = 'thread'
           AND event_type = 'turn-item.updated'
           AND instr(payload_json, 'image') > 0
           AND json_valid(payload_json)
           AND json_extract(payload_json, '$.type') = 'dynamic_tool'
         ORDER BY sequence",
        "SELECT payload_json FROM orchestration_events WHERE sequence = ?1",
        "UPDATE orchestration_events SET payload_json = ?2 WHERE sequence = ?1",
    )
}

fn strip_rows(tx: &Transaction<'_>, keys: &str, read: &str, write: &str) -> rusqlite::Result<()> {
    let keys: Vec<i64> = tx
        .prepare(keys)?
        .query_map([], |row| row.get(0))?
        .collect::<rusqlite::Result<_>>()?;
    let mut read = tx.prepare(read)?;
    let mut write = tx.prepare(write)?;
    let mut unreadable = 0_usize;
    for key in keys {
        // As bytes: a TEXT value that is not UTF-8 would make `get::<String>` fail, and with it
        // this migration, at every start.
        let Some(payload) = read
            .query_row([key], |row| {
                row.get_ref(0)?
                    .as_bytes()
                    .map(<[u8]>::to_vec)
                    .map_err(|error| {
                        rusqlite::Error::FromSqlConversionFailure(
                            0,
                            rusqlite::types::Type::Text,
                            Box::new(error),
                        )
                    })
            })
            .optional()?
        else {
            continue;
        };
        let Ok(payload) = String::from_utf8(payload) else {
            unreadable += 1;
            continue;
        };
        if let Some(stripped) = stripped_payload(&payload) {
            write.execute(rusqlite::params![key, stripped])?;
        }
    }
    if unreadable > 0 {
        tracing::warn!(
            rows = unreadable,
            "left stored tool outputs as they were: their text is not valid UTF-8"
        );
    }
    Ok(())
}

/// `strippedPayloadJson`: the payload again as `JSON.stringify` writes it, or `None` when nothing
/// was stripped. A payload `serde_json` cannot read as `JSON.parse` does (a lone surrogate escape,
/// nesting deeper than 128) is left as it is.
fn stripped_payload(payload: &str) -> Option<String> {
    let mut item: serde_json::Value = match serde_json::from_str(payload) {
        Ok(item) => item,
        Err(error) => {
            tracing::warn!(%error, "left a stored tool output's image bytes: its JSON could not be read");
            return None;
        }
    };
    crate::tool_output_images::strip_unserved_turn_item(&mut item)
        .then(|| crate::wire_json::compact(&item))
}

/// Whether `recorded` is a ledger this module brings to the reference's head: exactly the
/// reference's, ids and names, up to a head from [`OLDEST_MIGRATABLE`] that is below the
/// reference's.
pub(super) fn can_migrate(recorded: &[(i64, String)], reference: &[(i64, String)]) -> bool {
    let head = recorded.last().map_or(0, |(id, _)| *id);
    head >= OLDEST_MIGRATABLE
        && recorded.len() < reference.len()
        && reference.starts_with(recorded)
        && reference[recorded.len()..]
            .iter()
            .map(|(id, name)| (*id, name.as_str()))
            .eq(MIGRATIONS
                .iter()
                .skip_while(|migration| migration.id <= head)
                .map(|migration| (migration.id, migration.name)))
}

/// Where the database was copied before the first migration.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Backup {
    /// This server took the copy.
    Taken(PathBuf),
    /// The caller had taken one (`--database-backup`).
    Caller(PathBuf),
}

impl Backup {
    pub fn path(&self) -> &Path {
        match self {
            Backup::Taken(path) | Backup::Caller(path) => path,
        }
    }
}

/// A CLI backup can be a SQLite backup, a compacted copy or a remote
/// database plus its WAL. Compare their committed contents, not file layouts.
/// Stream both snapshots so even a large message history stays bounded.
pub(crate) fn verify_copy(source: &Connection, original: &Path, copy: &Path) -> anyhow::Result<()> {
    anyhow::ensure!(copy.is_file(), "{} is not a database file", copy.display());
    crate::database_location::require_distinct(original, copy)?;
    let backup = Connection::open_with_flags(
        copy,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    let source = source.unchecked_transaction()?;
    let backup = backup.unchecked_transaction()?;
    let check: String = backup.query_row("PRAGMA quick_check(1)", [], |row| row.get(0))?;
    anyhow::ensure!(check == "ok", "SQLite quick_check failed: {check}");
    // Page numbers and optional query statistics can change when a caller
    // compacts a copy. Compare table definitions and every stored table,
    // including the ledger and the backing tables of the search index.
    anyhow::ensure!(
        same_rows(
            &source,
            &backup,
            "SELECT type, name, tbl_name, sql FROM main.sqlite_schema
             WHERE name NOT GLOB 'sqlite_stat*' ORDER BY type, name"
        )?,
        "the copy has a different database schema"
    );
    let mut tables = source.prepare(
        "SELECT name FROM pragma_table_list
         WHERE schema='main' AND type IN ('table','shadow')
           AND name <> 'sqlite_schema' AND name NOT GLOB 'sqlite_stat*'",
    )?;
    for name in tables.query_map([], |row| row.get::<_, String>(0))? {
        let name = name?;
        // The search index stores message rowids. Other implicit rowids can
        // be renumbered by a VACUUM INTO copy taken by an older desktop.
        let columns = if name == "orchestration_v2_projection_messages" {
            "rowid, *"
        } else {
            "*"
        };
        let quoted = name.replace('"', "\"\"");
        // Both sides scan the table B-tree in key order, never a covering
        // index chosen from one side's query statistics.
        let query = format!("SELECT {columns} FROM main.\"{quoted}\" NOT INDEXED");
        anyhow::ensure!(
            same_rows(&source, &backup, &query)?,
            "the copy differs in {name}"
        );
    }
    Ok(())
}

fn same_rows(left: &Connection, right: &Connection, sql: &str) -> rusqlite::Result<bool> {
    let mut left = left.prepare(sql)?;
    let mut right = right.prepare(sql)?;
    let columns = left.column_count();
    if columns != right.column_count() {
        return Ok(false);
    }
    let mut left = left.query([])?;
    let mut right = right.query([])?;
    loop {
        match (left.next()?, right.next()?) {
            (Some(a), Some(b)) => {
                for i in 0..columns {
                    if a.get_ref(i)? != b.get_ref(i)? {
                        return Ok(false);
                    }
                }
            }
            (None, None) => return Ok(true),
            _ => return Ok(false),
        }
    }
}

pub(crate) fn check_backup(
    source: &Connection,
    path: &Path,
    backup: &Path,
) -> Result<(), super::OpenError> {
    verify_copy(source, path, backup).map_err(|error| super::OpenError::BackupFailed {
        path: path.to_path_buf(),
        source: format!("cannot use {}: {error:#}", backup.display()),
    })
}

/// Copies the database into `directory` (beside it, unless `--database-dir` moved it
/// away from the state directory) with SQLite's backup API, page for page, so the message
/// search index still matches the rowids it is keyed by. Written under a temporary name first.
///
/// A copy of the same `from` and `to` already beside the database is reused when it is newer
/// than the last write to the database and its `-wal`: a migration that fails is tried again at
/// every connect, and each try would otherwise copy the home once more.
pub(super) fn back_up(
    conn: &Connection,
    path: &Path,
    directory: &Path,
    from: i64,
    to: i64,
) -> std::io::Result<PathBuf> {
    std::fs::create_dir_all(directory)?;
    if let Some(existing) = reusable_backup(directory, path, from, to)
        .filter(|copy| verify_copy(conn, path, copy).is_ok())
    {
        tracing::info!(
            backup = %existing.display(),
            "reusing the copy of the database made before an earlier attempt to migrate it"
        );
        return Ok(existing);
    }
    let stamp = time::OffsetDateTime::now_utc()
        .format(time::macros::format_description!(
            "[year][month][day]T[hour][minute][second]Z"
        ))
        .map_err(std::io::Error::other)?;
    let base = format!("statev2-before-migration-{from}-to-{to}-{stamp}");
    let target = (0..)
        .map(|n| match n {
            0 => directory.join(format!("{base}.sqlite")),
            n => directory.join(format!("{base}-{n}.sqlite")),
        })
        .find(|candidate| !candidate.exists())
        .expect("an unused name");
    crate::database_location::copy_snapshot(conn, &target).map_err(std::io::Error::other)?;
    Ok(target)
}

/// A WAL file with no frame is this long.
const WAL_HEADER_BYTES: u64 = 32;

fn modified(path: &Path) -> Option<std::time::SystemTime> {
    std::fs::metadata(path).ok()?.modified().ok()
}

/// The newest finished copy for `from` to `to` that no write to the database is newer than. The
/// modification time is the check because nothing cheaper persists: `PRAGMA data_version` is
/// per connection. The `-wal` counts only when it holds frames (it is longer than its 32-byte
/// header): opening the database creates it empty, and a migration that rolls back leaves it so.
fn reusable_backup(directory: &Path, path: &Path, from: i64, to: i64) -> Option<PathBuf> {
    let mut wal = path.as_os_str().to_owned();
    wal.push("-wal");
    let wal = Path::new(&wal);
    let has_frames = std::fs::metadata(wal).is_ok_and(|meta| meta.len() > WAL_HEADER_BYTES);
    let last_write = std::iter::once(modified(path))
        .chain(has_frames.then(|| modified(wal)))
        .flatten()
        .max()?;
    let prefix = format!("statev2-before-migration-{from}-to-{to}-");
    std::fs::read_dir(directory)
        .ok()?
        .filter_map(|entry| Some(entry.ok()?.path()))
        .filter(|candidate| {
            let name = candidate
                .file_name()
                .map(|name| name.to_string_lossy().into_owned())
                .unwrap_or_default();
            name.starts_with(&prefix) && name.ends_with(".sqlite")
        })
        .filter_map(|candidate| Some((modified(&candidate)?, candidate)))
        .filter(|(copied_at, _)| *copied_at > last_write)
        .max()
        .map(|(_, candidate)| candidate)
}

/// What a run did, for the log.
#[derive(Debug, PartialEq, Eq)]
pub struct Migrated {
    pub from: i64,
    pub to: i64,
    pub ran: Vec<String>,
}

/// Why a run stopped. Every migration before `at` is committed; `at` and later are not.
#[derive(Debug)]
pub struct Failed {
    pub at: String,
    pub head: i64,
    pub error: rusqlite::Error,
}

/// Runs each migration after `from` through `to` in its own `BEGIN IMMEDIATE` transaction that
/// also records it, as the reference's `runMigrations` does. A transaction that finds another
/// head than the one before it (another process migrated meanwhile) fails without changing
/// anything.
pub(super) fn run(conn: &mut Connection, from: i64, to: i64) -> Result<Migrated, Failed> {
    let mut head = from;
    let mut ran = Vec::new();
    for migration in MIGRATIONS
        .iter()
        .filter(|migration| migration.id > from && migration.id <= to)
    {
        let label = format!("{}_{}", migration.id, migration.name);
        let step = |conn: &mut Connection| -> rusqlite::Result<()> {
            let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
            let recorded: i64 = tx.query_row(
                "SELECT COALESCE(MAX(migration_id), 0) FROM effect_sql_migrations",
                [],
                |row| row.get(0),
            )?;
            if recorded != head {
                return Err(failure(format!(
                    "the database moved from migration {head} to {recorded} while migrating"
                )));
            }
            tx.execute(
                "INSERT INTO effect_sql_migrations (migration_id, name) VALUES (?1, ?2)",
                rusqlite::params![migration.id, migration.name],
            )?;
            (migration.apply)(&tx)?;
            tx.commit()
        };
        if let Err(error) = step(conn) {
            return Err(Failed {
                at: label,
                head,
                error,
            });
        }
        tracing::info!(migration = %label, "migrated the T3 Code database");
        head = migration.id;
        ran.push(label);
    }
    Ok(Migrated {
        from,
        to: head,
        ran,
    })
}

#[cfg(test)]
#[path = "migrate_tests.rs"]
mod tests;
