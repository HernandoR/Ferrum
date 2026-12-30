# Performance

How Ferrum (the Rust server) compares with the TypeScript reference (`t3 serve` at the [pinned commit](../README.md#parity-status)) on the same machine and the same workload. [`scripts/perf_compare.py`](../scripts/perf_compare.py) takes the measurements. CI runs it on every push to `main` and records the results on the [`perf-data` branch](https://github.com/ttulttul/Ferrum/tree/perf-data), whose README shows the latest numbers and the trend.

## Headline

CI writes this section from its measurements. It refreshes the section at most once a day (see [Tracking on main](#tracking-on-main)); the full record is on the [`perf-data` branch](https://github.com/ttulttul/Ferrum/tree/perf-data).

<!-- perf:begin (written by scripts/perf_compare.py --update-doc; edits here are replaced) -->

From the latest CI run, on a GitHub-hosted runner. A ratio above 1× favors Ferrum.

- Installed size: **5.9×** in Ferrum's favor (85.6 MiB against 503 MiB).
- Start to first RPC: **25.9×** in Ferrum's favor (109 ms <sub>(104–118)</sub> against 2835 ms <sub>(2828–2843)</sub>).
- Memory at idle (RSS): **9.5×** in Ferrum's favor (46.7 MiB <sub>(45.9–47.0)</sub> against 445 MiB <sub>(444–447)</sub>).
- CPU while idle (per 10 s): **2.0×** in Ferrum's favor (10.0 ms <sub>(0.00–20.0)</sub> against 20.0 ms <sub>(20.0–20.0)</sub>).
- CPU while idle, large database with clients (per 10 s): **1.7×** in Ferrum's favor (15.0 ms <sub>(10.0–20.0)</sub> against 25.0 ms <sub>(20.0–30.0)</sub>).
- Memory at idle, large database: **2.6×** in Ferrum's favor (173 MiB <sub>(158–188)</sub> against 446 MiB <sub>(445–447)</sub>).
- Peak memory, 3 clients opening long threads: **1.5×** in Ferrum's favor (324 MiB against 493 MiB).
- GET / p99 while 3 clients open long threads: **19.6×** in Ferrum's favor (1.87 ms against 36.7 ms).
- Peak memory, Codex turns: **8.8×** in Ferrum's favor (65.8 MiB <sub>(65.5–66.9)</sub> against 581 MiB <sub>(578–583)</sub>).
- Peak memory, Claude turns: **9.3×** in Ferrum's favor (63.4 MiB <sub>(63.4–64.2)</sub> against 587 MiB <sub>(585–591)</sub>).
- Codex turns per second: **1.2×** in the reference's favor (4.18 /s <sub>(4.03–4.20)</sub> against 4.86 /s <sub>(4.82–4.88)</sub>).
- Claude turns per second: **1.4×** in the reference's favor (3.26 /s <sub>(3.24–3.30)</sub> against 4.41 /s <sub>(4.38–4.43)</sub>).
- CPU per Codex turn: **1.1×** in Ferrum's favor (290 ms <sub>(287–304)</sub> against 330 ms <sub>(326–331)</sub>).
- CPU per Claude turn: **1.0×** in Ferrum's favor (347 ms <sub>(343–350)</sub> against 363 ms <sub>(362–364)</sub>).
- RPC latency (p50 and p95 of 6 RPCs): from **1.1×** to **14.9×** (above 1× favors Ferrum).

Commit `008621ef796f`, reference `60731df4`, 2026-12-25T14:15:50Z, AMD EPYC 7763 64-Core Processor (4 CPUs), Linux 7.0.0-1020-azure.

Ratio: how many times smaller, faster or lighter the Rust server is (the reference's median over Rust's, or Rust's over the reference's for turns per second). Medians, with the range in brackets.

| Measure | Rust | Reference | Ratio |
| --- | ---: | ---: | ---: |
| Installed size | 85.6 MiB | 503 MiB | **5.9×** |
| Start to first RPC | 109 ms <sub>(104–118)</sub> | 2835 ms <sub>(2828–2843)</sub> | **25.9×** |
| Memory at idle (RSS) | 46.7 MiB <sub>(45.9–47.0)</sub> | 445 MiB <sub>(444–447)</sub> | **9.5×** |
| CPU while idle (per 10 s) | 10.0 ms <sub>(0.00–20.0)</sub> | 20.0 ms <sub>(20.0–20.0)</sub> | **2.0×** |
| CPU while idle, large database with clients (per 10 s) | 15.0 ms <sub>(10.0–20.0)</sub> | 25.0 ms <sub>(20.0–30.0)</sub> | **1.7×** |
| Memory at idle, large database | 173 MiB <sub>(158–188)</sub> | 446 MiB <sub>(445–447)</sub> | **2.6×** |
| Peak memory, 3 clients opening long threads | 324 MiB | 493 MiB | **1.5×** |
| GET / p99 while 3 clients open long threads | 1.87 ms | 36.7 ms | **19.6×** |
| Peak memory, Codex turns | 65.8 MiB <sub>(65.5–66.9)</sub> | 581 MiB <sub>(578–583)</sub> | **8.8×** |
| Peak memory, Claude turns | 63.4 MiB <sub>(63.4–64.2)</sub> | 587 MiB <sub>(585–591)</sub> | **9.3×** |
| Codex turns per second | 4.18 /s <sub>(4.03–4.20)</sub> | 4.86 /s <sub>(4.82–4.88)</sub> | **0.9×** |
| Claude turns per second | 3.26 /s <sub>(3.24–3.30)</sub> | 4.41 /s <sub>(4.38–4.43)</sub> | **0.7×** |
| CPU per Codex turn | 290 ms <sub>(287–304)</sub> | 330 ms <sub>(326–331)</sub> | **1.1×** |
| CPU per Claude turn | 347 ms <sub>(343–350)</sub> | 363 ms <sub>(362–364)</sub> | **1.0×** |
| server.getConfig p50 | 3.83 ms <sub>(3.75–3.84)</sub> | 5.27 ms <sub>(5.27–5.37)</sub> | **1.4×** |
| server.getConfig p95 | 3.95 ms <sub>(3.83–3.96)</sub> | 6.57 ms <sub>(6.27–6.61)</sub> | **1.7×** |
| server.getSettings p50 | 0.59 ms <sub>(0.58–0.60)</sub> | 0.67 ms <sub>(0.67–0.68)</sub> | **1.1×** |
| server.getSettings p95 | 0.62 ms <sub>(0.62–0.63)</sub> | 0.84 ms <sub>(0.78–0.92)</sub> | **1.4×** |
| orchestration.subscribeShell p50 | 1.87 ms <sub>(1.83–1.90)</sub> | 3.80 ms <sub>(3.77–3.89)</sub> | **2.0×** |
| orchestration.subscribeShell p95 | 1.95 ms <sub>(1.93–2.05)</sub> | 5.63 ms <sub>(5.40–6.11)</sub> | **2.9×** |
| orchestration.subscribeThread p50 | 5.88 ms <sub>(5.79–5.88)</sub> | 11.3 ms <sub>(11.1–11.7)</sub> | **1.9×** |
| orchestration.subscribeThread p95 | 6.02 ms <sub>(6.01–6.10)</sub> | 13.6 ms <sub>(13.5–13.9)</sub> | **2.3×** |
| orchestration.getThreadProjection p50 | 5.43 ms <sub>(5.35–5.45)</sub> | 10.1 ms <sub>(9.57–10.1)</sub> | **1.9×** |
| orchestration.getThreadProjection p95 | 5.57 ms <sub>(5.43–5.82)</sub> | 11.4 ms <sub>(11.1–11.5)</sub> | **2.0×** |
| orchestration.getTurnDiff p50 | 1.74 ms <sub>(1.73–1.76)</sub> | 23.8 ms <sub>(23.7–24.2)</sub> | **13.7×** |
| orchestration.getTurnDiff p95 | 1.79 ms <sub>(1.79–1.84)</sub> | 26.7 ms <sub>(26.6–28.1)</sub> | **14.9×** |

Installed size: Rust is one binary (85.6 MiB). The reference is Node (145.8 MiB), its bundle (15.2 MiB) and 40 external packages (444.1 MiB), 605.1 MiB in all; the table leaves out the 102.0 MiB of packages for features Rust lacks (local speech-to-text, Cursor turns).

Startup: 5 runs per server after one warm-up; idle measured over 10 s after 3 s. Latency: 3 servers each, 200 calls per RPC after 20 warm-up calls. Turns: 8 threads at once, 5 turns each, 3 runs.

### Trend

Ratios by commit for the last 10 runs, newest first. The [`perf-data` branch](https://github.com/ttulttul/Ferrum/tree/perf-data) has every run.

| Date | Commit | Installed size | Start to first RPC | Memory at idle (RSS) | CPU while idle (per 10 s) | CPU while idle, large database with clients (per 10 s) | Memory at idle, large database | Peak memory, 3 clients opening long threads | GET / p99 while 3 clients open long threads | Peak memory, Codex turns | Peak memory, Claude turns | Codex turns per second | Claude turns per second | CPU per Codex turn | CPU per Claude turn |
| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 2026-12-25 | `008621ef` | 5.9× | 25.9× | 9.5× | 2.0× | 1.7× | 2.6× | 1.5× | 19.6× | 8.8× | 9.3× | 0.9× | 0.7× | 1.1× | 1.0× |
| 2026-12-09 | `dc01c9f3` | 2.7× | 34.1× | 12.2× | 2.0× | 2.0× | 2.9× | 2.2× | 19.8× | 10.5× | 11.2× | 0.8× | 0.8× | 1.0× | 1.0× |
| 2026-12-02 | `c2578209` | 2.7× | 34.4× | 12.2× | 3.0× | 11.7× | 3.5× | 2.6× | 19.8× | 10.6× | 10.9× | 1.0× | 0.9× | 1.3× | 1.1× |
| 2026-12-01 | `bc1c686c` | 2.7× | 28.4× | 12.1× | – | 1.5× | 2.8× | 3.1× | 15.7× | 10.8× | 10.8× | 1.0× | 1.0× | 1.4× | 1.3× |
| 2026-11-30 | `9f77551c` | 2.7× | 33.8× | 12.2× | 2.0× | 1.0× | 3.5× | 3.2× | 55.9× | 11.0× | 11.3× | 0.8× | 0.8× | 1.0× | 1.0× |
| 2026-11-29 | `3f40760c` | 2.7× | 27.8× | 12.3× | 2.0× | 9.0× | 3.3× | 3.4× | 30.1× | 11.1× | 11.2× | 0.9× | 0.9× | 1.3× | 1.2× |
| 2026-11-28 | `26a4602c` | 2.7× | 33.5× | 12.6× | 3.0× | 0.7× | 3.2× | 2.7× | 9.8× | 10.8× | 11.5× | 0.9× | 0.9× | 1.2× | 1.1× |
| 2026-11-27 | `ee1ce42a` | 2.7× | 35.0× | 12.4× | 3.0× | 1.5× | 3.3× | 2.7× | 23.2× | 10.5× | 11.4× | 0.8× | 0.8× | 1.1× | 1.0× |
| 2026-11-26 | `efb86860` | 2.8× | 33.4× | 11.1× | 2.0× | 1.3× | 3.2× | 2.7× | 22.5× | 11.0× | 11.7× | 2.4× | 2.3× | 2.9× | 2.5× |
| 2026-11-25 | `f2145255` | 2.9× | 36.0× | 11.1× | 3.0× | – | – | – | – | 11.6× | 11.2× | 2.7× | 2.4× | 3.2× | 2.6× |

<!-- perf:end -->

## Live trials on a real database

CI measures fake workloads on a small database. Seven times, Ferrum also took over from the reference for 40 minutes on a 33 GB production database with about 7,000 threads, with real desktop clients connected and real agent threads at work, while an acceptance suite drove it. Each trial sampled the server process every 2 seconds (CPU as % of one core, resident memory, and `GET /` timed against a 2 s timeout). The reference was sampled on the same machine just before each one.

| Trial | Fixes it had | CPU mean / p95 | RSS mean / max | `GET /` mean / max, failures | What it found |
| --- | --- | ---: | ---: | ---: | --- |
| 1 | – | 38.8% / 50.0% | 2.08 / 2.23 GB | 18.7 ms / 2.0 s, 1 of 1,200 | 40% of a core while idle: every git, `ps` and `lsof` was started with `fork`, which copied the server's page tables (#311). Every git status stream polled git every 2 s on its own (#313). Threads read whole were never released (#316). |
| 2 | #311, #313, #316 | 1.97% / 8.5% | 1.19 / 2.18 GB | 1.4 ms / 1.2 s, 0 | Idle CPU fixed. |
| 3 | as 2 | 12.3% / 63.5% | 2.47 / 5.15 GB | 11.3 ms / 2.0 s, 5 of 1,199 | A 10 s stall and a 5 GB peak while clients opened long threads: each caller read the thread again, on the runtime workers, under the store lock (#337). A delta to a long thread cost tens of milliseconds, copying the whole thread several times (#340). |
| 4 | #337, #340 | 6.5% / 25.5% | 8.5 / 21.8 GB | 26.9 ms / 2.0 s, 13 of 1,053 | `t3_thread_list` across all projects read every thread whole before paging: 21.6 GB and a 5-minute stall of writes (#347). Every request now releases what it reads whole past 64 threads (#349). |
| 5 | #347, #349 | 1.64% / 6.5% | 0.77 / 1.22 GB | 0.65 ms / 0.41 s, 0 of 1,200 | Eight unbounded thread lists over about 7,150 threads, alongside attachment sends, held. |
| 130 | `main` at 60337dd: also #361–#364 (memory), #398, #403 (batching) | **1.51% / 5.5%** | **446 / 834 MiB** | **1.13 ms / 0.95 s, 0 of 1,200** | Against the reference at 0.1.13. Up to 39 client connections; the desktop app adopted Ferrum, and all 17 checks passed. RSS fell from 450 MiB in the first minute to 425 MiB in the last. The one outlier (0.95 s, and 834 MiB for one sample) was the idle sweep releasing a long thread a commit had made whole: it read and compared the thread under the store's write lock (#430). |
| 131 | `main` at cf9f17a: also #430 (the idle sweep off the store's locks), and the trial scripts' rollback hardening | 0.67% / 1.0% | 484 / 484 MiB | 0.35 ms / 0.71 ms, 0 of 1,200 | A light-load check of the hardened trial scripts: the agents were idle, with at most 3 client connections against trial 130's 39. All 17 checks passed and the desktop app adopted Ferrum; RSS stayed flat (+0.1% over 40 minutes). The dead man's switch armed and disarmed, and the memory cap was in place. Not a test of #430 under load: trials from 132 on run a fixed load (`load.py`) so they can be compared. |

Trials 130 and 131 are runs of the trial loop by number. Most loop runs were short checks of a single change and aren't listed. The numbered trials before it are the 40-minute ones.

The reference, on the same database just before each trial, averaged 1.3–6.7% of a core and 0.62–0.79 GB. In the fifth trial Ferrum used about a quarter of its CPU (1.6% against 6.7%), and its resident memory settled at 675 MB after the trial's peaks. Before trial 130 the reference (0.1.13) averaged 1.21% of a core and 520 MiB, so Ferrum's 446 MiB mean was below it. Before trial 131 it averaged 0.25% and 633 MiB.

What each fix changed, as measured in its pull request:
- #311: idle CPU on a copy of that database, with two clients, went from 87–91% to 1.3–1.4% of a core.
- #313: two clients' git status streams on five folders: the server's own CPU went from 5.8–7.6% to 0.1–0.8%, and its git processes' from 17.7–21.3% to 0.1–3.1%.
- #316: RSS after opening and closing 300 long threads went from 2.96 GB (kept) to 0.77 GB once they had been idle.
- #337: three clients opening the eight longest threads: the peak went from 3.1 to 1.9 GB, and the slowest `GET /` from 5 s (timed out) to 12 ms.
- #340: a streamed delta to a 4.5 MB thread went from 87 ms to 1.9 ms.
- #347 and #349: listing 2,000 lazily read threads went from 1.9 s and 472 MB to 111 ms and 1 MB.

### Ferrum on the 0.1.13 ledger

After that database moved to T3 0.1.13 (migration 119), Ferrum (`main` at de7ae3c) ran on a single-step online backup of it, a 33 GB copy, read-only on the source, in its own home with only `settings.json` beside it. It accepted the ledger and left it unchanged (119 migrations), and logged no warnings.

| Measure | Ferrum |
| --- | ---: |
| start to listening / to the first RPC | 6.52 s / 6.62 s |
| RSS after start-up | 933 MiB |
| opening the 20 largest threads (396 MB of turn items), one after another | 4.5 s in all; median 0.05 s, slowest 1.01 s |
| peak RSS while opening them | 1142 MiB |
| RSS 60 s after the last one closed | 507 MiB |

The drop to 507 MiB is the release of watched threads 30 s after the last watch (#361). The copy was deleted afterwards.

Most of the startup figure was a moment, not a cost: start-up parsed every thread's slim records at once, reaching 681 MiB before keeping the small part each thread needs. #437 reads them 2048 threads at a time. On a copy of the same database, that took the high-water mark from 690–698 MiB to 432–520 MiB, with warm startup unchanged (2.04 s against 2.05–2.13 s to the first RPC) and cold startup about 0.3 s slower.

### The trial load, on both servers

The same load the trials can now run (`load.py`, 35 minutes) drove each server on its own fresh copy of that 0.1.13 database. The load held a shell subscription and subscriptions to 3 of the 20 largest threads, and sent about 2 requests a second: whole-thread reads of the 20 largest threads (35%), thread searches (30%), config reads (20%) and title lookups (15%). Two turns ran on a fake Codex CLI. Ferrum was `main` at 0331944, the reference 2e830d77; CPU and RSS were sampled every 2 s.

| Same load, 35 minutes | Ferrum | Reference |
| --- | ---: | ---: |
| CPU, % of a core, mean / p95 | 15.4% / 39.5% | 10.8% / 22.5% |
| RSS, first-minute mean → last-minute mean | 804 → 811 MiB | 685 → 690 MiB |
| `getThreadProjection`, p50 / p99 / max | 32 ms / 1.16 s / 1.39 s | 29 ms / 74 ms / 252 ms |
| `subscribeThread` (first snapshot), p50 / max | 1.16 s / 1.40 s | 79 ms / 174 ms |
| `searchThreads`, p50 / p99 | 96 / 166 ms | 67 / 119 ms |
| `server.getConfig`, p50 / p99 | 5.7 / 12.6 ms | 5.8 / 9.9 ms |
| `getThreadTitles`, p50 / p99 | 0.3 / 6.4 ms | 1.2 / 2.2 ms |
| failed requests | 0 of 4,028 | 0 of 4,330 |

Neither server grew in memory over the window. Ferrum completed both fake turns (2.0 s each); the reference completed its first and failed its second, a mismatch between the fixture and its second turn, not a load result.

The gap was in reading long threads. For `getThreadProjection` the reference reads only a bounded window of the thread's rows (`getThreadSnapshotWindow`). For a thread no client held open, Ferrum read the whole thread from the database and built the whole projection before cutting it to the same window. On the largest threads that was about a second a read, and it accounted for most of the extra CPU in this mix. Clients call it once per action (starting a turn, interrupting, reverting, stopping), and a thread the desktop has open is already in memory. So the slow case was mostly agents, and threads no window holds.

#### Reading only the window

Three changes followed:

- **#451:** `getThreadProjection` answers with the newest window, as the reference does, not the whole thread.
- **#455 and #461:** for a thread no client holds open, both `getThreadProjection` and a bounded `subscribeThread` snapshot read only the window's records from the database. The window was still chosen in memory, from an outline of every turn item and node.
- **#462:** the window is chosen in SQL, as the reference's `getThreadSnapshotWindow` does, and no row outside it is read:
  - the timeline rule is a query;
  - only the turn-starting rows are read to find the user-turn boundary;
  - the newest rows are read from the end of the ordinal index up to the row limit;
  - nodes are read only if the window's records name them, or as their ancestors.

The same 35-minute load then ran again, each build on its own fresh copy of the database:

| Same load, 35 minutes | `main` before | #451 | #451, #455, #461 | #451–#462 | Reference |
| --- | ---: | ---: | ---: | ---: | ---: |
| CPU, % of a core, mean / p95 | 15.4% / 39.5% | 14.9% / 34.5% | 10.7% / 22.5% | 8.4% / 16.0% | 10.8% / 22.5% |
| RSS, first-minute mean → last-minute mean | 804 → 811 MiB | 769 → 641 MiB | 602 → 548 MiB | 468 → 461 MiB | 685 → 690 MiB |
| `getThreadProjection`, p50 / p99 / max | 32 ms / 1.16 s / 1.39 s | 34 ms / 548 ms / 645 ms | 23 ms / 286 ms / 337 ms | 25 ms / 105 ms / 171 ms | 29 ms / 74 ms / 252 ms |
| `subscribeThread` (first snapshot), p50 / max | 1.16 s / 1.40 s | 1.02 s / 1.80 s | 509 ms / 640 ms | 232 ms / 254 ms | 79 ms / 174 ms |
| `searchThreads`, p50 / p99 | 96 / 166 ms | 100 / 168 ms | 94 / 147 ms | 97 / 155 ms | 67 / 119 ms |
| failed requests | 0 of 4,028 | 0 of 4,209 | 0 of 4,213 | 0 of 4,213 | 0 of 4,330 |

Ferrum now uses less CPU and memory than the reference under this load. It is still slower on two reads:

- **`getThreadProjection`:** p99 is 105 ms against 74 ms, though Ferrum's maximum is lower (171 ms against 252 ms). Reading a window and building its answer takes at most 83 ms on any thread of the database, on an idle machine. That was measured by an opt-in test that compares every thread's window answer with its whole-thread answer (7,236 threads).
- **`subscribeThread`:** p50 is 232 ms against 79 ms. Where that time goes is not yet measured. One likely part: a snapshot's window can hold up to 502 rows, against 77 for `getThreadProjection`, and Ferrum reads each row's whole record, tool output included. The reference's window query folds a finished turn's work rows (`deferWork`), so it reads fewer of them. Each run has only 3 first snapshots (one per watched thread), so these figures are rough.
- **`searchThreads`** is also slower (97 against 67 ms at p50), unchanged by this work.

### Side by side on a copy of a real database

The reference (T3 0.1.12, the version that runs that database live) and Ferrum (`main` at 624501f, which includes #316, #337, #340, #347 and #349) were run one after the other on the same read-only online backup of a 33 GB production database with about 7,000 threads (7,173). Each server opened and closed the same 300 threads, then sat idle.

| RSS of the server process | Reference | Ferrum |
| --- | ---: | ---: |
| after start-up | 721 MiB | 694 MiB |
| peak while opening the 300 threads | **1,131 MiB** | **5,004 MiB** |
| idle, 1 minute after the last close | 609 MiB | 5,004 MiB |
| idle, 12 minutes after the last close | 559 MiB | 663 MiB |
| time to open and close the 300 threads | 31 s | 18 s |

**Method.**
- **Data:** the 300 threads with the most turn-item bytes, chosen once by SQL and given to both servers in the same order (largest first). They hold 3.65 GB of turn items, 89 MB of nodes and 10 MB of messages.
- **Setup:** each server ran in a fresh home holding only the copy and `settings.json`: no cloud link, environment credentials, secrets or relay state. It was started through `perf_compare.py`'s `Server` (desktop bootstrap, loopback only, provider CLIs hidden, every off-loopback request refused). Only one server ran at a time.
- **Steps:**
  1. 10 seconds after start-up, one client opened each thread in turn (`orchestration.subscribeThread` with the desktop's options, read to `synchronized`) and closed it, as #316 measured.
  2. Each server then idled for 12 minutes: Ferrum's 10-minute release window plus 2.
  3. RSS was sampled every 2 seconds throughout. The process tree's RSS matched the server's own within 3 MiB.
- **The copy:** the reference applied no migration (110 before and after), but it did write to the copy during its run. Ferrum ran on the copy as the reference left it, with the identical thread list (checked).

**What it shows.**
- **Opening:** Ferrum reads each thread it opens whole and keeps it until nothing has used it for 10 minutes (#316). Opening 300 of the largest threads therefore held about 4.3 GB more than the reference, which serves a thread's snapshot window from the database and keeps none of it.
- **Idle:** once the window passes, Ferrum returns to about the reference's footprint (663 against 559 MiB).
- **The live trial:** this is the 1.22 GB peak the fifth trial saw at a smaller scale.
- **Follow-up options (done below):** serve the bounded snapshot from the database without reading the thread whole, or release a thread soon after its last subscriber leaves. Either would bring Ferrum's peak down to the reference's.

**After the fixes.** The same test ran again on a fresh copy (in a fresh home), with the same isolation, the same 300 threads chosen the same way, and the same 12-minute idle. The reference ran once more on this copy, for a like-for-like comparison. One server ran at a time.

| RSS of the server process | Reference | Ferrum before | + snapshots not kept, start-up trim (#362) | + shell rows kept, not slim records (#363) |
| --- | ---: | ---: | ---: | ---: |
| after start-up | 660 MiB | 694 MiB | 707 MiB | **638 MiB** |
| peak while opening the 300 threads | 1,123 MiB | 5,004 MiB | 1,010 MiB | **938 MiB** |
| idle, 12 minutes after the last close | 536 MiB | 663 MiB | 645 MiB | **609 MiB** |
| time to open and close the 300 threads | 18 s | 18 s | 36 s | 36 s |

(The "before" column is the first comparison's, on the earlier copy.)

- **Opening:**
  - A thread's snapshot is now built from a read of the thread that is not kept, so the thread stays slim.
  - With the release of a thread soon after its last subscriber leaves (#361), a thread read whole for another reason no longer stays for 10 minutes either.
  - Ferrum's peak is now 16% below the reference's.
- **Idle:**
  - A slim thread keeps its shell row, worked out once, and its runs, instead of every slim record.
  - The allocator hands back what the start-up load freed.
  - Ferrum idles at 609 MiB, still 73 MiB (14%) above the reference.
  - What remains is mostly each thread's typed state, kept for every one of the 7,175 threads: its user messages, checkpoints, context transfers and provider state. Loading that lazily, as the projections already are, is the next step.
- **Opening is slower:** 36 against 18 seconds, because each snapshot now reads its thread from the database instead of memory. That's about 0.12 s a thread, for the largest threads of the database.

**Idle state as text, and the open time (#364).** A slim thread's shell row and runs, the only parts read from its slim records, are now kept as compact JSON text and parsed when read: as parsed values they took several times their text's size. On the copy, loading every thread's state went from 582 MB to 362 MB. The same test then ran on another fresh copy, with the copy dropped from the page cache before each server started, so both read it cold:

| RSS of the server process | Reference | Ferrum |
| --- | ---: | ---: |
| after start-up | 690 MiB | **497 MiB** |
| peak while opening the 300 threads | 1,018 MiB | **716 MiB** |
| idle, 12 minutes after the last close | 582 MiB | **425 MiB** |
| time to open and close the 300 threads | 51 s | 54 s |

- **Ferrum now uses less memory than the reference at every point:** 27% less at idle and 30% less at the peak.
- **Open time:** the 36 s against 18 s in the table above was a cache effect. Each detached snapshot's read took 130 ms from a cold page cache and 6.6 ms from a warm one, and the reference had run first on that copy, warming it. From the same cold start the two are within 6% (54 against 51 s). A short-lived cache of detached snapshots would only help the second open of the same thread, so it is not added.
- **Where the time goes:** the read is the cost (6.6 ms warm), then the window (6.3 ms) and the wire projection (2.3 ms). `open_cost_on_a_real_database` and `resident_cost_by_field`, ignored tests in this change, measure the two on any copy.

## What is measured

Each server runs alone, on a free loopback port, in its own temporary home. Both get the environment the parity suites use (`parity_harness.server_env`): no real provider CLI on `PATH` (and never `~/.local/bin` or an nvm directory), a login shell that reads only the temporary home's profile, no telemetry, and all HTTP(S) sent to the harness's refusing proxy. The script fails if any server ran without that proxy. Provider turns use the fake `codex` and `claude` CLIs from `tests/fixtures/providers`, so no model is called and nothing leaves the machine.

- **Installed size.** Rust: the release binary (`cargo build --release`, as built). Reference: what `t3 serve` needs to run: the Node binary, the production bundle (`apps/server/dist`, built with the reference's own `build:bundle`, without source maps), and the packages the bundle leaves external (the reference's own list in `scripts/lib/cli-external-packages.ts`) with every package they depend on. Native prebuilds for other platforms are not counted. The web client is left out on both sides, since the Rust server does not ship one. The table also leaves out the external packages for features Rust does not have (local speech-to-text and Cursor turns); the full figure is in the notes below the table.
- **Startup.** The time from launching the process to its first protocol answer (`GET /ws` returning 426), and to the first successful RPC: browser sign-in, a WebSocket, and `server.getConfig`. The first launch of each server warms the page cache and is not recorded.
- **Memory and CPU at idle.** Resident memory of the server and the helper processes it keeps (the fake CLIs are not counted), and the CPU the server process itself uses while idling (10 seconds by default, after a 3-second settle), given per 10 seconds. Processes it starts and reaps while idle are left out: they are the provider status probes, here the fake CLIs.
- **Idle CPU on a large database.** Each server seeds 2,000 threads through its own commands, stops, and starts again on that database. Two clients then hold open what a desktop window does: the shell, three threads each, VCS status and branch streams on the project's checkout, and local server discovery. Reported: the server process's own CPU while they idle (per 10 seconds) and its resident memory. CI fails the run if Rust's median is over 3% of one core (`--max-large-idle-cpu 3`). The results are still recorded first. This guards against work that grows with the database while clients are connected. Starting each git, `ps` or `lsof` with `fork` once cost a 33 GB database's server about 40% of a core at idle, because each fork copied its page tables.
- **Opening long threads.** Each server grows 8 threads with 8 completed turns each, with a 1 MiB final reply and 1 MiB of command output per turn. The fake provider carries the long message because the reference limits user input to 120,000 characters. Each server seeds through the normal dispatch and subscription APIs and restarts on that database. Three clients then subscribe to all 8 at once, as desktop windows opening them do, while a sampler reads the server's resident memory and times `GET /` every 100 ms. Reported: the peak RSS and the `GET /` p99. CI fails the run if Rust's `GET /` p99 is over 300 ms (`--max-open-get-p99-ms 300`) or its peak RSS above the reference's (`--max-open-rss-ratio 1.0`). A long thread was once read from the database, and its snapshot built, on a runtime worker, once for every client that asked at the same time; on a 33 GB database that held up every request, a health check included, for ten seconds, and took the server past 5 GB. At CI's size each thread loads within a second from a warm page cache, so this section tracks memory and responsiveness; the stall itself is guarded by `stored_projection`'s unit tests.
- **Commit cost on a long thread.** `cargo test --release --lib commit_cost -- --ignored --nocapture` commits 200 streamed deltas to a thread of about 4.5 MB of turn items, with a live subscriber and a shell listener, and prints each phase's time (`commit_timing`). CI fails if the median delta takes more than 6 ms. A commit that changes a few records of a thread read from the database is planned, written and sent to live subscribers from those records alone (`shared_store::Partial`), and the thread's stored records are patched in place; whole projections were copied and diffed four times a commit before, 87 ms a delta against 1.9 ms now. A debug build plans every such commit both ways and checks they agree.
- **Listing the threads of a large database.** `cargo test --release --lib thread_list_on_a_large_database -- --ignored --nocapture` loads 2,000 threads lazily from a `statev2.sqlite` (32 command items of 4 KB each per thread) and calls `t3_thread_list` across all projects, with no limit, through the MCP tool call. CI fails if it takes a second or more, or grows the process's memory by 200 MB or more: a list once read every thread whole (1.9 s and 472 MB here, 21 GB on a real database). Every MCP call, RPC and HTTP request also releases, as it returns, the threads it read whole past 64 (`projection_eviction::bounded_reads`).
- **RPC latency.** p50 and p95 of client RPCs on one WebSocket, against a project with a thread that has run three Codex turns: `server.getConfig` (which carries the provider status), `server.getSettings`, `orchestration.subscribeShell` to its first snapshot (the project and thread lists), `orchestration.subscribeThread` to `synchronized` (opening a thread), `orchestration.getThreadProjection`, and `orchestration.getTurnDiff` for the first turn. Each RPC gets 20 unrecorded calls and then 200 timed ones.
- **Turn throughput.** 8 threads at once, each sending 5 messages one after another (each once the previous run has completed). A Claude thread runs its own CLI. Each Codex thread runs on its own Codex instance, so each has its own app-server, as each Claude thread has its own CLI. The fakes replay `codex_turn.json` and `claude_turn.json` (reasoning, streamed text, a command, a file change and token usage), with fresh ids for every turn, and without the half-second pause the parity fixtures leave before a tool call ends, so the server's work is what is timed. Reported: turns per second, the median time from sending a message to its run completing, CPU time (the server process and every helper it started, such as git, but not the fake CLIs), and the server's peak resident memory (`VmHWM`).

Every measurement runs several times: 5 startups, 3 latency servers, and 3 throughput runs per provider, alternating which server goes first. The tables give medians with the range. CI runners are noisy and differ from one another, so the headline is the ratio of the two medians from the same run: Rust's against the reference's, so a result above 1× is in Rust's favor. The absolute numbers come second.

### What it does not show

- The fake CLIs answer at once. Real turns are dominated by the model, so in practice the turn throughput ratio matters most when many threads run at once on a small machine.
- The reference also ships a native resource monitor helper in its release archive. It is not counted here.
- The measurements cover the server, not the web client.

### Where Rust is slower

Two rows of the headline favor the reference:

- **Turns per second** (about 0.9×). Ferrum's own throughput has not changed: 4.3–5.7 Codex turns per second in each CI run since 2026-11-26. The reference's rose when the pin moved: 1.9 turns per second at `fd0331c`, 7.1 at `44a53337` and 4.5–4.8 at `2e830d77`, so the ratio went from 2.4× to about 0.9×. Ferrum still uses less CPU per turn (1.1–1.2×). Its median turn takes longer (about 1.9 s against 1.6 s on the runner). The cause is not yet measured.
- **Idle CPU on a large database with clients** (0.7×: 15 against 10 ms per 10 s). Both are one or two of the 10 ms clock ticks the kernel counts CPU time in, so the measurement cannot tell them apart.

Fixed:

`server.getConfig` used to take longer in Rust: on every call it ran `git rev-parse` to decide whether to offer a scratch folder, and looked for editors and remote targets again. It now keeps those answers as the reference does: editors and remote targets for a minute, served stale while a refresh runs (`makeStaleWhileRevalidate`), and the git check for good once git has answered (`ManagedProjectFolders.ts`). On one machine, Rust's p50 went from 15.8 ms to 1.78 ms, against the reference's 2.6 ms.

Idle CPU used to be counted with the processes the server reaps while idle, which are the fake CLIs that stand in for provider status probes. Counted as the server's own time, Rust used about as much as the reference (80 ms against 83 ms per 10 s). Nearly all of it was the provider status scheduler: four times a second it re-read and parsed `settings.json`, filled in its secrets, and rebuilt every provider's row, to notice a change. It now skips a tick when the settings file, the secret files and the model catalog are unchanged and no check is due, which leaves about 7 ms per 10 s.

## Tracking on main

[`.github/workflows/perf.yml`](../.github/workflows/perf.yml) runs on pushes to `main` that change more than `README.md` or `docs/`, and on demand. It never runs on pull requests, and it is a separate workflow, so it cannot slow or block the parity shards.

It measures at most once a day. Its first step (`scripts/perf_gate.sh`) reads when this workflow's bot last refreshed the numbers in `docs/performance.md` on `main`: the last commit by `github-actions[bot]` whose message starts with "Refresh the performance numbers". If that was less than 24 hours ago, the job ends there, successfully, and says why. If there has never been one, or it was 24 hours ago or more, it measures. A hand edit of this file does not restart the clock, so a pull request that documents a performance change in it is still measured once it merges. A manual run can pass `force` to measure anyway. `scripts/perf_gate_test.sh` checks the decision both ways on a throwaway repository, and the parity workflow runs it on every pull request. Otherwise it:

1. fetches the reference at the commit `parity.yml` pins, installs it as the parity jobs do, and builds its production bundle;
2. builds the Rust server in release mode;
3. runs `scripts/perf_compare.py`, and shows the summary on the run's page;
4. uploads `perf.json` and `perf.md` as the run's artifact;
5. adds `perf.json` to the `perf-data` branch as `results/<date>-<commit>.json`, and regenerates that branch's `README.md` (`perf_compare.py --history`): the latest results and a table of the headline ratios for the last 30 runs;
6. rewrites the [Headline](#headline) section of this file from those results (`perf_compare.py --history … --update-doc`), and brings the change onto `main` through a pull request from the `perf-docs-update` branch, which the workflow merges itself.

Why a pull request: `main`'s ruleset requires every change to arrive through one, so the workflow cannot commit to it directly. The repository does not allow auto-merge, so the workflow merges the pull request itself as soon as it is open. The pull request changes only `docs/performance.md`, and nothing needs to check it. The parity and workers workflows create no run for a pull request that changes only that file. Without that filter, GitHub creates one for the bot's pull request, holds it for approval before any job starts, and it ends red, even though those workflows skip docs-only changes (#283). The merge is pushed with the workflow's `GITHUB_TOKEN`, and GitHub starts no workflow run for such a push. `perf.yml` also ignores `docs/**`. So the update cannot start another measurement, and there is no loop. This uses only the `GITHUB_TOKEN`; it needs the repository setting "Allow GitHub Actions to create and approve pull requests" (Settings → Actions → General). Without it, the measurement and the `perf-data` record still happen, and the step only warns.

The results live on their own branch. A push to `perf-data` triggers no workflow. Runs are queued, not cancelled, and a run whose push loses a race fetches the branch again and retries. The JSON keeps every sample, so a later change to the report can be applied to old runs.

## Running it locally

Build both servers, then run the script with a `PATH` that has neither `~/.local/bin` nor an nvm directory on it:

```bash
cargo build --locked --release
(cd REFERENCE/apps/server && node --run build:bundle)
python3 scripts/perf_compare.py \
  --original-command "node REFERENCE/apps/server/dist/bin.mjs" \
  --rust-command target/release/t3code-server \
  --reference-root REFERENCE \
  --json perf.json --markdown perf.md
```

`REFERENCE` is a checkout of the pinned commit, installed as in `parity.yml`. A full run takes about 7 minutes. `--only startup latency` (or `size`, `codex`, `claude`) runs part of it, the `--*-runs`, `--samples`, `--lanes` and `--turns` options change the workload, and `--keep` keeps each server's home and logs. `--history DIR` writes the trend table for a directory of result files.
