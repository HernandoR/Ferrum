# Performance results

The Rust server against the pinned reference, measured by scripts/perf_compare.py on each push to main (.github/workflows/perf.yml); docs/performance.md on main explains the method. One file per run is under results/. This file is generated: do not edit it.

## Latest

Commit `bc91d2ceb0a3`, reference `54edf6af`, 2026-12-30T22:43:40Z, Intel(R) Xeon(R) 6975P-C (4 CPUs), Linux 7.0.0-1018-aws.

Ratio: how many times smaller, faster or lighter the Rust server is (the reference's median over Rust's, or Rust's over the reference's for turns per second). Medians, with the range in brackets.

| Measure | Rust | Reference | Ratio |
| --- | ---: | ---: | ---: |
| Installed size | 103 MiB | 503 MiB | **4.9×** |
| Start to first RPC | 129 ms <sub>(123–130)</sub> | 2690 ms <sub>(2666–2745)</sub> | **20.8×** |
| Memory at idle (RSS) | 54.1 MiB <sub>(53.8–54.3)</sub> | 445 MiB <sub>(443–447)</sub> | **8.2×** |
| CPU while idle (per 10 s) | 20.0 ms <sub>(10.0–30.0)</sub> | 40.0 ms <sub>(30.0–50.0)</sub> | **2.0×** |
| CPU while idle, large database with clients (per 10 s) | 35.0 ms <sub>(30.0–40.0)</sub> | 40.0 ms <sub>(40.0–40.0)</sub> | **1.1×** |
| Memory at idle, large database | 154 MiB <sub>(152–155)</sub> | 464 MiB <sub>(463–465)</sub> | **3.0×** |
| Peak memory, 3 clients opening long threads | 113 MiB | 496 MiB | **4.4×** |
| GET / p99 while 3 clients open long threads | 4.19 ms | 23.3 ms | **5.6×** |
| Peak memory, Codex turns | 76.2 MiB <sub>(75.7–76.9)</sub> | 589 MiB <sub>(584–593)</sub> | **7.7×** |
| Peak memory, Claude turns | 74.1 MiB <sub>(73.7–75.1)</sub> | 617 MiB <sub>(612–618)</sub> | **8.3×** |
| Codex turns per second | 3.89 /s <sub>(3.88–4.20)</sub> | 5.12 /s <sub>(5.08–5.17)</sub> | **0.8×** |
| Claude turns per second | 2.93 /s <sub>(2.85–2.97)</sub> | 4.10 /s <sub>(4.09–4.13)</sub> | **0.7×** |
| CPU per Codex turn | 338 ms <sub>(313–341)</sub> | 322 ms <sub>(315–324)</sub> | **1.0×** |
| CPU per Claude turn | 416 ms <sub>(409–429)</sub> | 397 ms <sub>(393–398)</sub> | **1.0×** |
| server.getConfig p50 | 4.06 ms <sub>(3.76–4.08)</sub> | 6.50 ms <sub>(6.37–6.65)</sub> | **1.6×** |
| server.getConfig p95 | 4.61 ms <sub>(4.07–4.81)</sub> | 7.42 ms <sub>(7.22–7.57)</sub> | **1.6×** |
| server.getSettings p50 | 0.47 ms <sub>(0.46–0.50)</sub> | 0.67 ms <sub>(0.63–0.69)</sub> | **1.4×** |
| server.getSettings p95 | 0.67 ms <sub>(0.52–0.68)</sub> | 0.92 ms <sub>(0.87–0.93)</sub> | **1.4×** |
| orchestration.subscribeShell p50 | 1.73 ms <sub>(1.72–1.88)</sub> | 4.28 ms <sub>(4.26–4.44)</sub> | **2.5×** |
| orchestration.subscribeShell p95 | 2.16 ms <sub>(2.09–2.18)</sub> | 6.55 ms <sub>(6.24–7.12)</sub> | **3.0×** |
| orchestration.subscribeThread p50 | 6.18 ms <sub>(5.97–6.28)</sub> | 11.8 ms <sub>(11.6–11.8)</sub> | **1.9×** |
| orchestration.subscribeThread p95 | 6.82 ms <sub>(6.75–6.97)</sub> | 14.7 ms <sub>(14.3–15.0)</sub> | **2.1×** |
| orchestration.getThreadProjection p50 | 5.10 ms <sub>(4.89–5.23)</sub> | 10.3 ms <sub>(10.3–10.3)</sub> | **2.0×** |
| orchestration.getThreadProjection p95 | 5.62 ms <sub>(5.45–5.67)</sub> | 12.4 ms <sub>(12.4–12.7)</sub> | **2.2×** |
| orchestration.getTurnDiff p50 | 1.26 ms <sub>(1.23–1.30)</sub> | 23.6 ms <sub>(22.9–23.7)</sub> | **18.8×** |
| orchestration.getTurnDiff p95 | 1.68 ms <sub>(1.62–1.74)</sub> | 26.9 ms <sub>(26.4–26.9)</sub> | **16.0×** |

Installed size: Rust is one binary (102.6 MiB). The reference is Node (145.8 MiB), its bundle (15.9 MiB) and 39 external packages (447.1 MiB), 608.8 MiB in all; the table leaves out the 105.7 MiB of packages for features Rust lacks (local speech-to-text, Cursor turns).

Startup: 5 runs per server after one warm-up; idle measured over 10 s after 3 s. Latency: 3 servers each, 200 calls per RPC after 20 warm-up calls. Turns: 8 threads at once, 5 turns each, 3 runs.

## History

Ratios (Rust against the reference, higher is better for Rust) by commit, newest first.

| Date | Commit | Installed size | Start to first RPC | Memory at idle (RSS) | CPU while idle (per 10 s) | CPU while idle, large database with clients (per 10 s) | Memory at idle, large database | Peak memory, 3 clients opening long threads | GET / p99 while 3 clients open long threads | Peak memory, Codex turns | Peak memory, Claude turns | Codex turns per second | Claude turns per second | CPU per Codex turn | CPU per Claude turn |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 2026-12-30 | `bc91d2ce` | 4.9× | 20.8× | 8.2× | 2.0× | 1.1× | 3.0× | 4.4× | 5.6× | 7.7× | 8.3× | 0.8× | 0.7× | 1.0× | 1.0× |
| 2026-12-30 | `cb69bb66` | 2.1× | 25.6× | 9.7× | 1.0× | 1.0× | 2.8× | 5.4× | 22.5× | 8.4× | 8.7× | 0.9× | 0.8× | 1.0× | 0.9× |
| 2026-12-30 | `8c497212` | 2.2× | 22.0× | 9.7× | 2.0× | 1.0× | 2.7× | 5.4× | 24.8× | 8.4× | 8.7× | 0.8× | 0.7× | 1.1× | 0.9× |
| 2026-12-29 | `b62196ed` | 2.1× | 25.6× | 9.7× | 1.0× | 0.7× | 2.7× | 5.5× | 3.3× | 8.4× | 8.7× | 0.9× | 0.8× | 1.1× | 0.9× |
| 2026-12-24 | `fc6b3d30` | 2.1× | 20.4× | 9.7× | 2.0× | 1.0× | 2.5× | 5.1× | 17.3× | 8.6× | 9.0× | 0.8× | 0.7× | 1.1× | 0.9× |
| 2026-12-10 | `ffb4e913` | 2.4× | 28.6× | 11.2× | 3.0× | 2.3× | 2.8× | 3.7× | 17.0× | 10.2× | 10.6× | 0.7× | 0.7× | 1.0× | 1.0× |
