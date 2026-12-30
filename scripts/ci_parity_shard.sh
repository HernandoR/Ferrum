#!/usr/bin/env bash
# Run one shard of the server parity suite (see .github/workflows/parity.yml).
# Usage: scripts/ci_parity_shard.sh <shard> <reference checkout> <rust server binary>
#
# Every scripts/*_parity.py that CI runs must appear in exactly one shard below;
# scripts/check_parity_shards.py enforces that.
set -euo pipefail
shard=$1
checkout=$2
server=$3
reference="node $checkout/apps/server/src/bin.ts"
faketime=${FAKETIME_LIB:-/usr/lib/x86_64-linux-gnu/faketime/libfaketime.so.1}
both=(--original-command "$reference" --rust-command "$server")

# Run one suite and print how long it took, for balancing the shards.
run() {
  local started=$SECONDS status=0
  "$@" || status=$?
  echo "::notice title=parity ${shard}::$(basename "$2") took $((SECONDS - started)) s"
  if [ "$status" -ne 0 ]; then
    # The suite's own output says which checks failed; this names the suite and its exit code.
    echo "::error title=parity ${shard}::$(basename "$2") exited with code $status"
    return "$status"
  fi
}

case "$shard" in
  thread-*)
    # thread-I-N: provider scenario shard I of N (shard 1 also runs the seeded thread checks),
    # balanced by scripts/client_thread_parity_durations.json.
    IFS=- read -r _ index count <<<"$shard"
    # PARITY_REAL_TIME=1 waits out the restart timers that faketime otherwise skips.
    real_time=()
    if [ "${PARITY_REAL_TIME:-0}" = 1 ]; then
      real_time=(--real-time)
    fi
    # Fill spare time on the lighter thread shards with independent suites.
    # Shard 6 looks light on PRs but waits on long restart timers in real-time runs.
    if [ "$index" = 1 ]; then
      run python3 scripts/thread_history_parity.py "${both[@]}"
    elif [ "$index" = 3 ]; then
      run python3 scripts/peer_forwarding_parity.py "${both[@]}" --reference-root "$checkout"
    elif [ "$index" = 5 ]; then
      run python3 scripts/worktree_launch_parity.py "${both[@]}"
    elif [ "$index" = 7 ]; then
      run python3 scripts/checkpoint_rewind_parity.py "${both[@]}"
    elif [ "$index" = 8 ]; then
      run python3 scripts/attachment_tools_parity.py "${both[@]}"
    fi
    # The first agent MCP scenarios sample host pressure. Run the independent
    # suites first to separate those samples from the initial setup I/O.
    run python3 scripts/client_thread_parity.py "${both[@]}" --reference-root "$checkout" --shard "$index/$count" \
      --faketime-lib "$faketime" "${real_time[@]}"
    ;;
  core)
    run python3 scripts/client_initial_sync_parity.py "${both[@]}" --reference-root "$checkout"
    run node scripts/codex_fixture_schemas.mjs "$checkout"
    run python3 scripts/parity_harness.py --managed --check-required-fields "${both[@]}"
    run python3 scripts/rpc_edge_parity.py "${both[@]}"
    run python3 scripts/orchestration_parity.py "${both[@]}" --faketime-lib "$faketime"
    run python3 scripts/config_snapshot_parity.py "${both[@]}" --reference-root "$checkout"
    run python3 scripts/auth_parity.py "${both[@]}"
    run python3 scripts/cors_parity.py "${both[@]}"
    run python3 scripts/mcp_parity.py "${both[@]}"
    run python3 scripts/peer_link_parity.py "${both[@]}"
    run python3 scripts/peer_link_routes_parity.py "${both[@]}"
    run python3 scripts/peer_link_relay_parity.py "${both[@]}"
    run python3 scripts/peer_link_history_parity.py "${both[@]}"
    run python3 scripts/client_sessions_parity.py "${both[@]}"
    run python3 scripts/peer_link_outgoing_parity.py "${both[@]}"
    run python3 scripts/shared_store_parity.py "${both[@]}" --reference-root "$checkout"
    run python3 scripts/thread_launch_shutdown_parity.py "${both[@]}"
    run python3 scripts/swap_back_kill_parity.py "${both[@]}"
    run python3 scripts/login_shell_refresh_parity.py "${both[@]}"
    run python3 scripts/v0116_features_parity.py "${both[@]}"
    run python3 scripts/v0117_features_parity.py "${both[@]}"
    ;;
  integrations)
    # The shard with a browser (Playwright, whose install can take minutes when its apt mirror is
    # slow), so its own suites stay short: the browser suites and the agent tool suites.
    run python3 scripts/preview_provider_parity.py "${both[@]}" --browser-cache "$HOME/.cache/ms-playwright" --reference-root "$checkout"
    run python3 scripts/html_render_parity.py "${both[@]}" --browser-cache "$HOME/.cache/ms-playwright" --reference-root "$checkout"
    run python3 scripts/preview_session_parity.py "${both[@]}" --browser-cache "$HOME/.cache/ms-playwright" --reference-root "$checkout"
    run python3 scripts/browser_setup_parity.py "${both[@]}" --reference-root "$checkout"
    run python3 scripts/relay_parity.py --checkout "$checkout" --rust "$server"
    run python3 scripts/link_request_parity.py "${both[@]}"
    run python3 scripts/run_output_parity.py "${both[@]}"
    run python3 scripts/thread_queue_parity.py "${both[@]}"
    run python3 scripts/thread_send_modes_parity.py "${both[@]}"
    run python3 scripts/thread_launch_parity.py "${both[@]}"
    run python3 scripts/thread_blocked_wait_parity.py "${both[@]}"
    run python3 scripts/thread_queue_ops_parity.py "${both[@]}"
    run python3 scripts/scheduled_run_now_parity.py "${both[@]}"
    run python3 scripts/thread_activity_parity.py "${both[@]}"
    run python3 scripts/workflow_parity.py "${both[@]}"
    run python3 scripts/workflow_rpc_parity.py "${both[@]}"
    run python3 scripts/secret_request_parity.py "${both[@]}"
    run python3 scripts/attachment_flows_parity.py "${both[@]}"
    run python3 scripts/feedback_parity.py "${both[@]}"
    run python3 scripts/preview_tunnel_parity.py "${both[@]}"
    run python3 scripts/device_tools_parity.py "${both[@]}" --reference-root "$checkout"
    run python3 scripts/device_ssh_parity.py "${both[@]}" --reference-root "$checkout"
    ;;
  integrations-2)
    # Settings, storage, source control hosts and projects, then the relay and client call suites.
    # The two long checkpoint suites (rollback, rewind: about 7 minutes) run on status-2-2.
    run python3 scripts/storage_cleanup_parity.py "${both[@]}"
    run python3 scripts/config_parity.py "${both[@]}"
    run python3 scripts/device_eas_parity.py "${both[@]}"
    run python3 scripts/forge_write_parity.py "${both[@]}"
    run python3 scripts/ci_rerun_parity.py "${both[@]}"
    run python3 scripts/github_provider_parity.py "${both[@]}" --faketime-lib "$faketime"
    run python3 scripts/linear_provider_parity.py "${both[@]}"
    run python3 scripts/source_control_hosts_parity.py "${both[@]}"
    run python3 scripts/git_workflow_parity.py "${both[@]}"
    run python3 scripts/source_control_clone_parity.py "${both[@]}"
    run python3 scripts/source_control_lookup_parity.py "${both[@]}"
    run python3 scripts/project_clone_parity.py "${both[@]}"
    run python3 scripts/project_favicon_parity.py "${both[@]}"
    run python3 scripts/layout_commands_parity.py "${both[@]}"
    run python3 scripts/workspace_folders_parity.py "${both[@]}"
    run python3 scripts/checkpoint_scopes_parity.py "${both[@]}"
    run python3 scripts/bitbucket_pull_requests_parity.py "${both[@]}"
    run python3 scripts/bitbucket_settings_parity.py "${both[@]}"
    run python3 scripts/bitbucket_pull_request_parity.py "${both[@]}"
    run python3 scripts/acp_install_parity.py "${both[@]}"
    run python3 scripts/provider_auth_parity.py "${both[@]}" --reference-root "$checkout"
    run python3 scripts/relay_provisioning_parity.py "${both[@]}"
    run python3 scripts/client_rpc_parity.py "${both[@]}" --reference-root "$checkout"
    run python3 scripts/relay_client_parity.py "${both[@]}"
    ;;
  status-*)
    # status-I-N: part I of N of provider_status, one scenario per driver and case; several wait
    # out the providers' status timeouts, so the suite mostly waits on the servers' timers.
    IFS=- read -r _ index count <<<"$shard"
    run python3 scripts/provider_status_parity.py "${both[@]}" --shard "$index/$count"
    # The status shards wait on timers more than they work, so each also takes long suites: the
    # first the long thread windows, which spend minutes on fake turns; the second the checkpoint
    # rollback and rewind suites (about 4 and 3 minutes), which kept integrations-2 the slowest shard.
    if [ "$index" = 1 ]; then
      run python3 scripts/long_thread_parity.py "${both[@]}"
    elif [ "$index" = 2 ]; then
      run python3 scripts/checkpoint_rollback_parity.py "${both[@]}"
      run python3 scripts/checkpoint_rewind_parity.py "${both[@]}"
    fi
    ;;
  *)
    echo "unknown shard: $shard" >&2
    exit 2
    ;;
esac
