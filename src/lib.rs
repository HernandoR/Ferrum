#![recursion_limit = "512"]
// The workers build compiles a slice of modules written for the full server.
#![cfg_attr(
    not(feature = "native"),
    allow(dead_code, unused_imports, unused_variables)
)]
//! T3 Code environment server. The `native` feature (default) builds the full
//! server; `workers` builds the platform-neutral control plane for wasm32.

pub mod access_http;
#[cfg(feature = "native")]
pub mod acp_mcp_bridge;
#[cfg(feature = "native")]
/// The stack each tokio worker of the server gets: 8 MiB, four times tokio's
/// default, since a request's future chain is polled on one worker's stack
/// and a debug build's async frames are large.
pub const WORKER_STACK_BYTES: usize = 8 * 1024 * 1024;

mod agent_instructions;
pub mod asset_grant;
#[cfg(feature = "native")]
pub mod asset_http;
#[cfg(feature = "native")]
mod attachment_claims;
pub mod auth_service;
#[cfg(feature = "native")]
pub mod cloud_link;
mod codex_models;
mod composer_context;
#[cfg(feature = "native")]
pub mod config;
#[cfg(feature = "native")]
mod config_rpc;
mod context_handoff;
mod contracts;
pub mod control;
pub mod control_state;
mod control_streams;
pub mod cors;
#[cfg(feature = "native")]
pub mod database_location;
mod dispatch;
mod dpop_proof;
pub mod environment;
#[cfg(feature = "native")]
mod environment_http;
#[cfg(feature = "native")]
mod environment_theme;
#[cfg(feature = "native")]
mod feedback;
#[cfg(feature = "native")]
pub mod guest_service;
#[cfg(feature = "native")]
mod host_resources;
#[cfg(feature = "native")]
pub mod host_rpc;
#[cfg(feature = "native")]
mod html_render;
#[cfg(feature = "native")]
pub mod issues;
#[cfg(feature = "native")]
mod layout_commands;
#[cfg(feature = "native")]
pub mod local_services;
#[cfg(feature = "native")]
pub mod login_shell;
#[cfg(feature = "native")]
pub mod machine_kind;
#[cfg(feature = "native")]
pub mod managed_endpoint;
pub(crate) mod mcp_gateway;
pub mod mcp_oauth;
mod model_manifest;
#[cfg(feature = "native")]
mod native_child_work;
pub(crate) mod native_subagents;
#[cfg(feature = "native")]
mod npm_release;
mod orchestration;
#[cfg(feature = "native")]
mod projects;
mod rpc_protocol;
mod run_output;
pub mod runtime;
mod scratch;
mod server_config;
mod settings;
pub mod subscription;
mod thread_fork;
mod wire_json;
#[cfg(feature = "native")]
pub use settings::policy::ManagedPolicyFileError;
mod repository_key;
mod thread_events;
pub(crate) mod thread_handoff;
mod thread_history;
mod thread_launch;
mod thread_projection;
mod thread_wire;
mod title_generation;
mod tool_output_images;
mod turn;
mod wire_items;
use orchestration::dispatch_orchestration_command;
#[cfg(feature = "native")]
mod background_policy;
#[cfg(feature = "native")]
pub mod browser_setup;
#[cfg(feature = "native")]
mod github_rate;
#[cfg(feature = "native")]
mod idle_compaction;
#[cfg(feature = "native")]
mod keep_awake;
#[cfg(feature = "native")]
mod preview_browser;
#[cfg(feature = "native")]
mod preview_browser_host;
#[cfg(feature = "native")]
mod preview_tunnel;
#[cfg(feature = "native")]
mod process_tree;
#[cfg(feature = "native")]
mod provider_auth;
#[cfg(feature = "native")]
pub mod provider_http;
#[cfg(feature = "native")]
mod provider_install;
#[cfg(feature = "native")]
pub mod provider_rpc;
#[cfg(feature = "native")]
mod provider_status;
#[cfg(feature = "native")]
mod pull_request_links;
#[cfg(feature = "native")]
pub mod pull_requests;
#[cfg(feature = "native")]
pub mod relay_client;
#[cfg(feature = "native")]
pub mod relay_http;
#[cfg(feature = "native")]
pub mod relay_service;
#[cfg(feature = "native")]
pub mod repository_identity;
#[cfg(feature = "native")]
mod rpc;
#[cfg(feature = "native")]
mod scheduled_tasks;
mod secret_requests;
#[cfg(feature = "native")]
pub mod server_runtime;
#[cfg(feature = "native")]
mod settlement;
#[cfg(feature = "native")]
mod static_http;
#[cfg(feature = "native")]
mod storage_cleanup;
#[cfg(feature = "native")]
pub mod terminal_browser;
#[cfg(feature = "native")]
mod thread_search;
#[cfg(feature = "native")]
mod usage;
#[cfg(feature = "native")]
mod vcs_broadcast;
#[cfg(feature = "native")]
pub mod voice;
pub mod workspace;
pub mod workspace_protocol;
#[cfg(feature = "native")]
pub mod worktree_setup;

pub use contracts::{http_known, rpc_known, HTTP_CONTRACTS, RPC_CONTRACTS};

pub const PROTOCOL_VERSION: u32 = 2;
#[cfg(feature = "native")]
mod background_work;
mod commit_timing;
mod compact_ids;
mod deferred_work;
pub mod event_log;
mod event_log_run;
pub mod persistence;
pub mod platform;
mod projection_eviction;
mod projection_shell;
mod provider_continuation;
mod provider_projection;
mod provider_state;
mod runtime_recovery;
pub mod shared_store;
mod shell_stream;
mod store;
mod stored_projection;
pub use store::*;
pub(crate) use store::{now, CommandReceipt};
#[cfg(feature = "native")]
mod acp_install;
#[cfg(feature = "native")]
mod acp_registry;
#[cfg(feature = "native")]
mod bitbucket_credential;
mod bitbucket_data_center;
#[cfg(feature = "native")]
mod checkpoint_rollback;
#[cfg(feature = "native")]
mod delegated_worktree;
mod feature_flags;
#[cfg(feature = "native")]
mod peer_link_http;
#[cfg(feature = "native")]
mod peer_link_requests;
#[cfg(feature = "native")]
mod peer_links;
#[cfg(feature = "native")]
mod peer_mcp;
#[cfg(feature = "native")]
mod peer_thread_relay;
#[cfg(feature = "native")]
pub mod private_store;
#[cfg(feature = "native")]
mod process_telemetry;
#[cfg(feature = "native")]
mod project_clone;
#[cfg(feature = "native")]
mod project_favicon;
#[cfg(feature = "native")]
mod provider_mcp_sign_in;
#[cfg(feature = "native")]
mod server;
#[cfg(feature = "native")]
mod source_control_clone;
#[cfg(feature = "native")]
mod source_control_lookup;
#[cfg(feature = "native")]
mod startup_trace;
#[cfg(feature = "native")]
pub mod statev2;
#[cfg(feature = "native")]
mod task_folders;
#[cfg(feature = "native")]
mod trace_diagnostics;
#[cfg(feature = "native")]
mod workflows;
pub use access_http::{auth_error, trace_id};
#[cfg(feature = "native")]
pub use server::*;
