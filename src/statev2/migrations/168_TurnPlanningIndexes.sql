ALTER TABLE orchestration_v2_projection_runs ADD COLUMN model_anchor INTEGER NOT NULL DEFAULT 0;
UPDATE orchestration_v2_projection_runs SET model_anchor = 1 WHERE status = 'completed' AND (CASE WHEN json_valid(payload_json) THEN
    json_extract(payload_json, '$.contextHandoffId') IS NOT NULL OR EXISTS (
      SELECT 1 FROM orchestration_v2_projection_turn_items AS item
        INDEXED BY orchestration_v2_projection_turn_items_message_ordinal_idx
      WHERE item.thread_id = orchestration_v2_projection_runs.thread_id
        AND item.type IN ('user_message', 'assistant_message') AND json_valid(item.payload_json)
        AND json_extract(item.payload_json, '$.messageId') = json_extract(orchestration_v2_projection_runs.payload_json, '$.userMessageId')
        AND item.type = 'user_message'
        AND NOT (json_extract(item.payload_json, '$.inputIntent') IS 'queued_turn' AND item.status = 'pending')
        AND json_extract(item.payload_json, '$.messageId') NOT GLOB 'async-answer:*'
        AND (lower(trim(json_extract(item.payload_json, '$.text'), ' 	
                 　﻿')) <> '/compact'
          OR json_array_length(item.payload_json, '$.attachments') > 0)
    ) ELSE 0 END);
CREATE TRIGGER orchestration_v2_run_anchor_insert
      AFTER INSERT ON orchestration_v2_projection_runs WHEN NEW.status = 'completed'
      BEGIN
        UPDATE orchestration_v2_projection_runs SET model_anchor = CASE WHEN json_valid(payload_json) THEN
    json_extract(payload_json, '$.contextHandoffId') IS NOT NULL OR EXISTS (
      SELECT 1 FROM orchestration_v2_projection_turn_items AS item
        INDEXED BY orchestration_v2_projection_turn_items_message_ordinal_idx
      WHERE item.thread_id = orchestration_v2_projection_runs.thread_id
        AND item.type IN ('user_message', 'assistant_message') AND json_valid(item.payload_json)
        AND json_extract(item.payload_json, '$.messageId') = json_extract(orchestration_v2_projection_runs.payload_json, '$.userMessageId')
        AND item.type = 'user_message'
        AND NOT (json_extract(item.payload_json, '$.inputIntent') IS 'queued_turn' AND item.status = 'pending')
        AND json_extract(item.payload_json, '$.messageId') NOT GLOB 'async-answer:*'
        AND (lower(trim(json_extract(item.payload_json, '$.text'), ' 	
                 　﻿')) <> '/compact'
          OR json_array_length(item.payload_json, '$.attachments') > 0)
    ) ELSE 0 END WHERE run_id = NEW.run_id;
      END
    ;
CREATE TRIGGER orchestration_v2_run_anchor_update
      AFTER UPDATE OF status, payload_json ON orchestration_v2_projection_runs WHEN NEW.status = 'completed'
      BEGIN
        UPDATE orchestration_v2_projection_runs SET model_anchor = CASE WHEN json_valid(payload_json) THEN
    json_extract(payload_json, '$.contextHandoffId') IS NOT NULL OR EXISTS (
      SELECT 1 FROM orchestration_v2_projection_turn_items AS item
        INDEXED BY orchestration_v2_projection_turn_items_message_ordinal_idx
      WHERE item.thread_id = orchestration_v2_projection_runs.thread_id
        AND item.type IN ('user_message', 'assistant_message') AND json_valid(item.payload_json)
        AND json_extract(item.payload_json, '$.messageId') = json_extract(orchestration_v2_projection_runs.payload_json, '$.userMessageId')
        AND item.type = 'user_message'
        AND NOT (json_extract(item.payload_json, '$.inputIntent') IS 'queued_turn' AND item.status = 'pending')
        AND json_extract(item.payload_json, '$.messageId') NOT GLOB 'async-answer:*'
        AND (lower(trim(json_extract(item.payload_json, '$.text'), ' 	
                 　﻿')) <> '/compact'
          OR json_array_length(item.payload_json, '$.attachments') > 0)
    ) ELSE 0 END WHERE run_id = NEW.run_id;
      END
    ;
CREATE TRIGGER orchestration_v2_prompt_anchor_insert
      AFTER INSERT ON orchestration_v2_projection_turn_items
      WHEN NEW.type = 'user_message'
      BEGIN
        UPDATE orchestration_v2_projection_runs SET model_anchor = CASE WHEN json_valid(payload_json) THEN
    json_extract(payload_json, '$.contextHandoffId') IS NOT NULL OR EXISTS (
      SELECT 1 FROM orchestration_v2_projection_turn_items AS item
        INDEXED BY orchestration_v2_projection_turn_items_message_ordinal_idx
      WHERE item.thread_id = orchestration_v2_projection_runs.thread_id
        AND item.type IN ('user_message', 'assistant_message') AND json_valid(item.payload_json)
        AND json_extract(item.payload_json, '$.messageId') = json_extract(orchestration_v2_projection_runs.payload_json, '$.userMessageId')
        AND item.type = 'user_message'
        AND NOT (json_extract(item.payload_json, '$.inputIntent') IS 'queued_turn' AND item.status = 'pending')
        AND json_extract(item.payload_json, '$.messageId') NOT GLOB 'async-answer:*'
        AND (lower(trim(json_extract(item.payload_json, '$.text'), ' 	
                 　﻿')) <> '/compact'
          OR json_array_length(item.payload_json, '$.attachments') > 0)
    ) ELSE 0 END
        WHERE run_id IN (NEW.run_id) AND status = 'completed';
      END
    ;
CREATE TRIGGER orchestration_v2_prompt_anchor_update
      AFTER UPDATE ON orchestration_v2_projection_turn_items
      WHEN OLD.type = 'user_message' OR NEW.type = 'user_message'
      BEGIN
        UPDATE orchestration_v2_projection_runs SET model_anchor = CASE WHEN json_valid(payload_json) THEN
    json_extract(payload_json, '$.contextHandoffId') IS NOT NULL OR EXISTS (
      SELECT 1 FROM orchestration_v2_projection_turn_items AS item
        INDEXED BY orchestration_v2_projection_turn_items_message_ordinal_idx
      WHERE item.thread_id = orchestration_v2_projection_runs.thread_id
        AND item.type IN ('user_message', 'assistant_message') AND json_valid(item.payload_json)
        AND json_extract(item.payload_json, '$.messageId') = json_extract(orchestration_v2_projection_runs.payload_json, '$.userMessageId')
        AND item.type = 'user_message'
        AND NOT (json_extract(item.payload_json, '$.inputIntent') IS 'queued_turn' AND item.status = 'pending')
        AND json_extract(item.payload_json, '$.messageId') NOT GLOB 'async-answer:*'
        AND (lower(trim(json_extract(item.payload_json, '$.text'), ' 	
                 　﻿')) <> '/compact'
          OR json_array_length(item.payload_json, '$.attachments') > 0)
    ) ELSE 0 END
        WHERE run_id IN (OLD.run_id, NEW.run_id) AND status = 'completed';
      END
    ;
CREATE TRIGGER orchestration_v2_prompt_anchor_delete
      AFTER DELETE ON orchestration_v2_projection_turn_items
      WHEN OLD.type = 'user_message'
      BEGIN
        UPDATE orchestration_v2_projection_runs SET model_anchor = CASE WHEN json_valid(payload_json) THEN
    json_extract(payload_json, '$.contextHandoffId') IS NOT NULL OR EXISTS (
      SELECT 1 FROM orchestration_v2_projection_turn_items AS item
        INDEXED BY orchestration_v2_projection_turn_items_message_ordinal_idx
      WHERE item.thread_id = orchestration_v2_projection_runs.thread_id
        AND item.type IN ('user_message', 'assistant_message') AND json_valid(item.payload_json)
        AND json_extract(item.payload_json, '$.messageId') = json_extract(orchestration_v2_projection_runs.payload_json, '$.userMessageId')
        AND item.type = 'user_message'
        AND NOT (json_extract(item.payload_json, '$.inputIntent') IS 'queued_turn' AND item.status = 'pending')
        AND json_extract(item.payload_json, '$.messageId') NOT GLOB 'async-answer:*'
        AND (lower(trim(json_extract(item.payload_json, '$.text'), ' 	
                 　﻿')) <> '/compact'
          OR json_array_length(item.payload_json, '$.attachments') > 0)
    ) ELSE 0 END
        WHERE run_id IN (OLD.run_id) AND status = 'completed';
      END
    ;
CREATE INDEX orchestration_v2_projection_runs_model_anchor_idx
    ON orchestration_v2_projection_runs(thread_id, (completed_at IS NULL), completed_at, ordinal)
    WHERE status = 'completed' AND model_anchor = 1
  ;
CREATE INDEX orchestration_v2_projection_runs_started_idx
    ON orchestration_v2_projection_runs(thread_id, json_extract(payload_json, '$.startedAt'), ordinal)
    WHERE status = 'completed' AND json_valid(payload_json)
  ;
CREATE INDEX orchestration_v2_projection_runs_turn_start_idx
    ON orchestration_v2_projection_runs(thread_id, ordinal)
    WHERE status <> 'completed' OR (json_valid(payload_json) AND (
      json_extract(payload_json, '$.freshContext') = 1
      OR json_extract(payload_json, '$.restartCancelledBackgroundWork') IS NOT NULL
      OR json_extract(payload_json, '$.delegatedCompletion.disposition') = 'stopped'
      OR json_extract(payload_json, '$.delegatedCompletion.reopenedAfterStop') = 1
    ))
  ;
