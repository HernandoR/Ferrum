# Native diagnostics and capability audit for 0.1.15

## Process telemetry

Each running server samples its own process tree every five seconds.
[Host resources](host-resources.md) use a separate on-demand cache. Process
history lives in memory for at most one hour or 720 samples. Older samples are
also evicted above 50,000 rows, keeping at least the latest sample. A restart
clears history. Both history methods return complete requested windows even
when the client supplies a cursor. Retry triggers a fresh sample.

Only process names are sent. Arguments and environment variables can contain
secrets. The Tauri parent and unrelated desktop processes are outside the tree.
Process identity uses PID and start time at whole-second precision. The
maintenance RPC checks the current tree, rejects the server itself and
requires both identity fields. Linux uses a pidfd for delivery. Other systems
use the native signals supported by sysinfo. A PID reused within the same
second cannot be distinguished by the wire identity alone.

Trace diagnostics summarize existing trace logs, including rotated logs.
Missing instrumentation limits the operations that can appear. The reader
does not introduce new spans.

## Startup

Not3 reads the existing migration ledger during startup. Each committed step
becomes visible to the next poll. Server readiness ends startup and launcher
errors take precedence over progress. The schema remains at migration 133.

## Remaining fixed replies

These are follow-up observations from the native RPC audit against T3 Code
d6af543d. RPC registration alone cannot establish behavioral parity.

- Onboarding uses `useProjectScans` to request `agentSessions.scan`. The
  native handler in `src/rpc.rs` always returns an empty candidate array.
  The reference delegates to `project/AgentSessionScanner.ts`. A machine
  with discoverable sessions is needed to compare real onboarding results.
- `server.acceptAcpRegistryUrlAuth` always returns `accepted: false`.
  The reference asks the runtime coordinator about the pending request.
  ProviderSettingsPanel would show an expired request for this reply.
  Whether the native provider can emit a pending URL action still needs
  verification. No provider behavior was changed here.
