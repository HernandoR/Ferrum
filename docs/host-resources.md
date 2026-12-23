# Native host resources

The 0.1.15 server exposes one five-second sample per running Ferrum instance.
The first consumer reads CPU usage over at least 200 ms. Simultaneous readers
share the result. The cache is refreshed on demand, so an idle server without
a pressure subscriber does no polling for this feature.

- `server.getHostResources` supplies CPU utilization as a fraction, memory and
  storage in bytes and the observation time in epoch milliseconds. The automatic
  host picker excludes an unknown CPU reading (`null`) and an unavailable
  memory total (`0`). An idle CPU can legitimately read `0.0`.
- MCP `t3_environment_read` reports CPU as a rounded percent and decimal GB
  rounded to tenths. Its four pressure levels come from the same sample.
- `subscribeServerConfig` with `hostPressure: true` sends a version 1
  `hostPressureUpdated` event after the snapshot, then changed warnings and
  all-clears. Other clients receive no such events. A severe episode keeps
  its original `severeSince` until it clears or sampling pauses for over
  30 seconds.

## Platform coverage

| Reading | Linux | macOS | Windows |
| --- | --- | --- | --- |
| Host CPU and memory | System counters, with local cgroup v2 CPU and memory caps when readable | System counters | System counters |
| CPU contention | PSI `some avg60`, or one-minute load per CPU, gated by CPU use | One-minute load per CPU, gated by CPU use | No queue-pressure signal |
| Memory contention | Host PSI `some` and `full` over 10 seconds | Kernel VM pressure level | Unavailable |
| I/O contention | PSI `full avg60` | Unavailable | Unavailable |
| Storage | Base and worktree filesystems | Base and worktree filesystems | Matching storage drives |

Disk pressure follows the more constrained storage location. A probe has a
one-second deadline. An unavailable disk reports `null` free and total bytes.
The optional inventory of unrelated mounted volumes is omitted.

The three pressure levels in this contract have no unknown value. A missing
signal retains its previous warning through five missed samples. On the sixth
miss it resets to `none`, as does an unsupported signal at startup. In these
cases `none` means no active warning. It cannot certify a healthy machine.

During CPU or memory contention, the sidebar lists up to three registered
provider processes by the more pressured resource. Only live local provider
handles with a matching server parent qualify. A shared Codex process has
`threadId: null`. Processes without a registered protocol log have no
attribution. These measurements cover the provider process itself and omit
its subprocesses. Ferrum does not provision a separate Linux agent slice.

Run `cargo test --locked --lib host_resources` to check thresholds, stale
readings, recovery, attribution and the three consumers with controlled input.
