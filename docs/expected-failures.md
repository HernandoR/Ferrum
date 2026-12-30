# Expected failures: what they are

The parity suites list the checks known to differ from the pinned reference (`54edf6af`) in expected-failure files. A matching check fails CI unless the entry records a race. This page groups them, so it's clear which ones are Ferrum gaps worth fixing and who owns each one.

The v0.1.18 upgrade retains the live turn baseline. Count individual checks within each scenario, since one scenario can have several differences. The peer descriptor suite compares four optional flags on macOS and five elsewhere. All other descriptor fields and the database migration must match.

| File | Entries |
| --- | --- |
| [`scripts/client_thread_parity_xfail.json`](../scripts/client_thread_parity_xfail.json) | 98 |
| [`scripts/provider_status_parity_xfail.json`](../scripts/provider_status_parity_xfail.json), [`scripts/client_rpc_parity_xfail.json`](../scripts/client_rpc_parity_xfail.json), [`scripts/shared_store_parity_xfail.json`](../scripts/shared_store_parity_xfail.json) | 0 |
| [`scripts/parity_gaps.json`](../scripts/parity_gaps.json) | 5 |

## Optional peer capabilities

- Relay links accept Ed25519 and ML-DSA-65 pins. The native server honors a matching key manifest already in the home and rejects a retired pin. It does not fetch new manifests or send key readiness reports.
- Tool call history stays available without an automatic pruning policy.
- Worktrees use Git or a colocated jj workspace. The optional checkout cache is unavailable. The reference can also prepare a worktree ahead of time outside macOS.
- Telemetry stays off. A client cannot opt in to higher telemetry tiers.

The test requires each reference capability to be true and its counterpart to be absent. A changed value, another unexpected flag, or a newly matching check fails CI.

## Live provider turns (98 entries)

Most entries are on the strict `live` check, which compares the whole interleaved order of a live turn's events. That order also shows where each server's commit batches place one record's update among the others'. The `live content` check (#399) ignores that placement and compares each record's own transitions.

| Group | Entries | What it means | Owner |
| --- | --- | --- | --- |
| Reference race | 49 | Marked `Racy:`. The reference itself varies (its provider commit batch #39502, reactors, timeouts); each entry gives its counts. Nothing to fix in Ferrum. | None |
| Placement only | 33 | `live content` matches. Only where the provider session's and thread's updates land differs. The reference writes them as its adapter emits them, outside its provider commit batch, so their place among the batched snapshots is a race between the adapter and the batch (#412). | None |
| Reference timing | 9 | Never seen matching, but what differs depends on the reference's timing: which lines one read of an ACP agent's output holds, when its text flush runs, whether its batch worker takes an item before its next state arrives, and where a thread update written outside the batch lands. Each entry says which. | None |
| Real Ferrum gap | 1 | Ferrum does something the reference doesn't; see the table below. | Context handoff |
| Intentional difference | 6 | A deliberate difference; see below. | None |

**Reference race:** `claude steer then stop` (live steer cancellation order), `claude delegate`, `claude delegate worktree` (agent mcp, live), `claude delegate remote cancel` (peer calls, live), `claude delegate followup` (live, orchestration.subscribeThread (live turn), missing delivery task status), `claude delegate live` (live, items), `codex delegate` (agent mcp, live), `codex delegate followup`, `codex thread tools` (live, linked pull request sync), `claude plan mode`, `claude steer` (live, items, shape), `claude approval interrupted`, `claude auto-accept-edits`, `claude approval-required`, `opencode turn`, `opencode second turn`, `opencode steer`, `opencode2 interrupt`, `kiro turn`, `muse interrupt`, `codex native subagent wake`, `codex native subagent stop`, `claude native subagent background`, `claude delegate cancel`, `muse crash`, `claude delegate stop` (live, and ten more checks in one rare divergent round: agent mcp, cli approvals, cli launch, items, live content, live kinds, nativeMetadata, providerThreads, shape, stopped checkpoints), `claude approval`, `claude approval declined`, `claude missing from the login shell` (live), `claude delegate remote stop` (live).

**Placement only:** `claude crash`, `pi failed turn with a running tool`, `opencode failed turn with a running tool`, `opencode2 failed turn with a running tool`, `muse failed turn with a running tool`, `pi failed turn`, `pi interrupt`, `pi second turn`, `pi steer`, `pi stop then resume`, `opencode approval`, `opencode approval declined`, `opencode approval for session`, `opencode failed turn`, `opencode2 approval`, `opencode2 approval declined`, `opencode2 approval for session`, `opencode2 question`, `opencode2 steer`, `opencode2 failed turn`, `muse turn`, `muse second turn`, `muse model and effort`, `muse effort unlisted`, `muse agent mcp`, `muse approval`, `muse approval always`, `muse auto`, `muse approval declined`, `muse steer`, `muse failed turn`, `muse usage limit`, `muse approval for session`.

**Reference timing:** `codex native subagent late stop` (live), `acp auto`, `opencode2 turn`, `opencode2 second turn`, `kiro second turn`, `kiro approval`, `kiro approval declined`, `kiro approval for session`, `kiro auto`.

### Real Ferrum gaps

| Entry | Cause | Suggested owner |
| --- | --- | --- |
| `claude failed turn with a running tool` (live) | Rust reports the usage of the assistant message that starts a tool call as a second running `provider-turn.updated`; the reference doesn't report it there. | Context handoff |

### Intentional differences

- `antigravity auto-accept-edits read-only command` (items, live, live kinds, respondReply, runtimeRequests, live content): a user decision. In auto-accept-edits, Antigravity runs a plainly read-only command line without asking (see the README).

## Provider status (0 entries)

The eleven OpenCode 2 `catalog event subscription` entries were removed when Ferrum gained the reference's catalog watch (`makeOpenCode2CatalogWatch`).

## Keeping this page current

When a PR removes or reclassifies an entry, update the counts and lists here, along with the README total.
