# Performance results

The Rust server against the pinned reference, measured by scripts/perf_compare.py on each push to main (.github/workflows/perf.yml); docs/performance.md on main explains the method. One file per run is under results/. This file is generated: do not edit it.

## Latest

Commit `fc6b3d302700`, reference `d6af543d`, 2026-12-24T16:25:10Z, Intel(R) Xeon(R) 6973P-C (4 CPUs), Linux 7.0.0-1020-azure.

Ratio: how many times smaller, faster or lighter the Rust server is (the reference's median over Rust's, or Rust's over the reference's for turns per second). Medians, with the range in brackets.

| Measure | Rust | Reference | Ratio |
| --- | ---: | ---: | ---: |
| Installed size | 96.5 MiB | 207 MiB | **2.1×** |
| Start to first RPC | 102 ms <sub>(101–106)</sub> | 2085 ms <sub>(2028–2129)</sub> | **20.4×** |
| Memory at idle (RSS) | 51.5 MiB <sub>(50.3–51.7)</sub> | 498 MiB <sub>(497–500)</sub> | **9.7×** |
| CPU while idle (per 10 s) | 10.0 ms <sub>(10.0–20.0)</sub> | 20.0 ms <sub>(10.0–30.0)</sub> | **2.0×** |
| CPU while idle, large database with clients (per 10 s) | 15.0 ms <sub>(10.0–20.0)</sub> | 15.0 ms <sub>(10.00–20.0)</sub> | **1.0×** |
| Memory at idle, large database | 189 MiB <sub>(175–204)</sub> | 472 MiB <sub>(464–480)</sub> | **2.5×** |
| Peak memory, 3 clients opening long threads | 110 MiB | 558 MiB | **5.1×** |
| GET / p99 while 3 clients open long threads | 1.34 ms | 23.2 ms | **17.3×** |
| Peak memory, Codex turns | 70.3 MiB <sub>(69.7–70.6)</sub> | 601 MiB <sub>(600–613)</sub> | **8.6×** |
| Peak memory, Claude turns | 69.1 MiB <sub>(68.5–70.1)</sub> | 619 MiB <sub>(615–621)</sub> | **9.0×** |
| Codex turns per second | 5.13 /s <sub>(5.03–5.17)</sub> | 6.59 /s <sub>(6.55–6.74)</sub> | **0.8×** |
| Claude turns per second | 3.86 /s <sub>(3.68–3.89)</sub> | 5.70 /s <sub>(5.64–5.74)</sub> | **0.7×** |
| CPU per Codex turn | 212 ms <sub>(209–215)</sub> | 236 ms <sub>(232–238)</sub> | **1.1×** |
| CPU per Claude turn | 308 ms <sub>(306–328)</sub> | 278 ms <sub>(277–281)</sub> | **0.9×** |
| server.getConfig p50 | 2.77 ms <sub>(2.75–2.83)</sub> | 3.97 ms <sub>(3.90–4.44)</sub> | **1.4×** |
| server.getConfig p95 | 2.88 ms <sub>(2.87–2.92)</sub> | 4.76 ms <sub>(4.68–5.15)</sub> | **1.7×** |
| server.getSettings p50 | 0.45 ms <sub>(0.35–0.47)</sub> | 0.72 ms <sub>(0.68–0.74)</sub> | **1.6×** |
| server.getSettings p95 | 0.51 ms <sub>(0.47–0.53)</sub> | 0.90 ms <sub>(0.78–0.90)</sub> | **1.8×** |
| orchestration.subscribeShell p50 | 1.52 ms <sub>(1.43–1.55)</sub> | 3.02 ms <sub>(3.00–3.24)</sub> | **2.0×** |
| orchestration.subscribeShell p95 | 1.69 ms <sub>(1.62–1.73)</sub> | 4.91 ms <sub>(4.37–4.95)</sub> | **2.9×** |
| orchestration.subscribeThread p50 | 4.58 ms <sub>(4.49–4.61)</sub> | 10.1 ms <sub>(10.0–10.3)</sub> | **2.2×** |
| orchestration.subscribeThread p95 | 4.82 ms <sub>(4.80–4.93)</sub> | 12.4 ms <sub>(12.3–12.5)</sub> | **2.6×** |
| orchestration.getThreadProjection p50 | 3.94 ms <sub>(3.87–3.98)</sub> | 8.43 ms <sub>(8.34–9.00)</sub> | **2.1×** |
| orchestration.getThreadProjection p95 | 4.03 ms <sub>(4.02–4.05)</sub> | 9.77 ms <sub>(9.12–10.1)</sub> | **2.4×** |
| orchestration.getTurnDiff p50 | 1.09 ms <sub>(1.09–1.11)</sub> | 17.6 ms <sub>(16.8–17.7)</sub> | **16.1×** |
| orchestration.getTurnDiff p95 | 1.22 ms <sub>(1.21–1.27)</sub> | 19.7 ms <sub>(19.1–19.8)</sub> | **16.1×** |

Installed size: Rust is one binary (96.5 MiB). The reference is Node (145.8 MiB), its bundle (14.0 MiB) and 23 external packages (148.9 MiB), 308.7 MiB in all; the table leaves out the 101.3 MiB of packages for features Rust lacks (local speech-to-text, Cursor turns).

Startup: 5 runs per server after one warm-up; idle measured over 10 s after 3 s. Latency: 3 servers each, 200 calls per RPC after 20 warm-up calls. Turns: 8 threads at once, 5 turns each, 3 runs.

## History

Ratios (Rust against the reference, higher is better for Rust) by commit, newest first.

| Date | Commit | Installed size | Start to first RPC | Memory at idle (RSS) | CPU while idle (per 10 s) | CPU while idle, large database with clients (per 10 s) | Memory at idle, large database | Peak memory, 3 clients opening long threads | GET / p99 while 3 clients open long threads | Peak memory, Codex turns | Peak memory, Claude turns | Codex turns per second | Claude turns per second | CPU per Codex turn | CPU per Claude turn |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 2026-12-24 | `fc6b3d30` | 2.1× | 20.4× | 9.7× | 2.0× | 1.0× | 2.5× | 5.1× | 17.3× | 8.6× | 9.0× | 0.8× | 0.7× | 1.1× | 0.9× |
| 2026-12-10 | `ffb4e913` | 2.4× | 28.6× | 11.2× | 3.0× | 2.3× | 2.8× | 3.7× | 17.0× | 10.2× | 10.6× | 0.7× | 0.7× | 1.0× | 1.0× |
