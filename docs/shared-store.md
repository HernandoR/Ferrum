# One orchestration database for both servers

Design note, November 2026.

**Goal:** the Rust server and the reference (`t3 serve`, the pinned upstream commit in
`.github/workflows/parity.yml`) can be swapped on one T3 home with no loss:
- threads created on either server are visible on the other, and can be continued there;
- restart recovery works across a switch;
- the effect outbox, queued runs and pending requests survive the switch.

**Before this design:**
- Rust kept its own event log (`userdata/events.jsonl`) and rebuilt its store from it at
  start-up.
- The reference keeps everything in `userdata/statev2.sqlite`.
- So each server saw only its own threads.
- In live trials:
  - the desktop's thread subscriptions failed on Rust with
    `OrchestrationV2GetThreadProjectionError`, because Rust had no projection for the
    reference's threads;
  - Rust could not continue a turn that the reference had interrupted.

File references below are to the pinned reference's `apps/server/src`, unless they start
with `src/` or `scripts/` (this repository).

## 1. What the reference does

### 1.1 Opening the database

The code is in `persistence/Sqlite.ts` and `persistence/initializeV2Database.ts`.

- **File:** `<home>/userdata/statev2.sqlite`.
- **Importing V1:** this happens only when `statev2.sqlite` is missing and the V1
  `state.sqlite` exists. The reference then:
  1. makes a `VACUUM INTO` copy of V1 inside `.v2-import-<pid>-XXXXXX/`;
  2. hard-links that copy into place;
  3. replays the V1 threads into V2 lazily (`legacy/LegacyV1ThreadImporter.ts`).
- **Pragmas,** in this order:
  - `busy_timeout = 5000`
  - `foreign_keys = ON`
  - `auto_vacuum = INCREMENTAL`, only when the database has no tables yet
  - `journal_mode = WAL`
  - `synchronous = NORMAL`
  - `checkpoint_fullfsync = ON`
  - `temp_store = MEMORY`
  - `journal_size_limit = 134217728`
- **After migrating:** if `sqlite_stat1` exists, the reference empties it and runs
  `ANALYZE sqlite_schema`.
- **Write transactions** are `BEGIN IMMEDIATE`, with one writer lane per process.
- **Migrations** use the effect `Migrator`, with its ledger in `effect_sql_migrations`
  (`migration_id`, `name`, `created_at`):
  - It runs only the ids above the highest recorded one, each in its own transaction.
  - It refuses a ledger whose V2 ids (55 and up) carry other names.
  - It warns about ids it does not know.
  - The pinned build's head is **98** (`ActiveShellIndexIndexes`).
  - A fresh database also gets one seeded row:
    `orchestration_v2_projection_metadata('thread-projections', 1, 0, now)`.
- **Exclusive owner:** `server-owner.sqlite`, a `BEGIN EXCLUSIVE` held for the life of
  the process, keeps two servers off one home.
  - Rust already takes the same lock (`src/server_runtime.rs`).
  - The CLI migrates only while it holds that lock.

### 1.2 Events, receipts and projections

**Events.** Live V2 events go into the V1 table `orchestration_events`.
- Their columns: `application_event_version = 2`, `aggregate_kind = 'thread'`,
  `stream_id = threadId`, and `stream_version` = the next number in that thread's stream.
- `payload_json` holds only the event's payload. `metadata_json` holds
  `{runId?, nodeId?, driver?, providerInstanceId?, rawEventId?}`.
- `actor_kind` is `provider` when a raw provider event caused the event, and `server`
  otherwise (`persistence/OrchestrationEventStore.ts`).
- Project events go into the same table with `aggregate_kind = 'project'`
  (`project.created`, `project.meta-updated`, `project.deleted`).
- The tables `orchestration_v2_events` and `orchestration_v2_command_receipts` are
  left over from a preview. Their rows were copied into the V1 tables, and nothing reads
  or writes them anymore.

**Receipts** go in `orchestration_command_receipts`, which provides idempotency.

**Payloads are full records.** Nearly every event payload is the whole record, which is
upserted:
- `thread.*` events carry `OrchestrationV2AppThread`.
- `run.created` and `run.updated` carry `Run`.
- The same holds for `turn-item.updated`, `message.updated`, `runtime-request.updated`,
  `provider-thread.updated`, and the rest.

There are three exceptions: `thread.visit-recorded`, `thread.pull-request-link-updated`
and `run.background-work-cancelled`.

**Projections are the source of truth.** The `orchestration_v2_projection_*` tables hold
each record's contract JSON in `payload_json`, plus scalar columns copied from it for
indexing. Projects are kept in V1's `projection_projects`, as scalar columns.
- The reference never rebuilds projections from events.
- Events older than a day are pruned. The newest event of each stream, every
  `thread.created`, and a few others are kept (`ProjectionMaintenance.ts`).

**One write is one transaction** (`EventSink.ts`). In order, it:
1. inserts a placeholder receipt;
2. normalizes turn-item ordinals through `orchestration_v2_turn_item_positions`, in the
   range `runOrdinal * 1e6 + n`;
3. appends the events;
4. applies each event to the projections (`ProjectionStore.apply`) and bumps the
   metadata row's `last_sequence`;
5. enqueues outbox effects;
6. finalizes the receipt with `result_sequence`.

Subscribers are published to only after the commit, through an in-process PubSub.

**Reads.**
- `getThreadProjection` and `subscribeThread` read the thread's projection rows in one
  read transaction, and decode each row strictly with its contract schema.
- A missing thread row, or a row that fails to decode, fails the whole read with
  `OrchestrationV2GetThreadProjectionError`.
- A thread's `snapshotSequence` is the `MAX(sequence)` of its stream. The shell's is the
  maximum over all V2 thread events.
- Shell rows are derived from the projection (`threadShellFromProjection`).

### 1.3 Outbox, queued runs, requests and recovery

**`orchestration_v2_effect_outbox`.**
- Rows are enqueued inside the event transaction.
- A worker (`orchestration-v2:<pid>`) claims a row with an `UPDATE … RETURNING`. That
  sets `status = 'running'`, increments `attempt_count` and sets `lease_owner`.
- It claims at most one running row per thread, in `available_at` order.
- Retries back off up to 30 s, with at most 5 attempts.
- `lease_expires_at` is never used.

**At start-up** (`EffectOutbox.reconcileAfterProcessLoss`):
- Process-bound effects are cancelled: `provider-turn.start`, `interrupt`, `steer`,
  `restart`, `runtime-request.respond`, and applying a model or title to a session.
- Replay-safe effects that were running go back to `pending`: continue, detach,
  rollback, checkpoint capture, cleanups, title generation, and stopping delegated
  tasks.

**Queued runs** are `runs` rows with status `queued`, plus `queuePosition` and
`queueHeld`. Restart recovery holds every queued run (`queueHeld: true`), so nothing
starts by itself after a restart.

**Pending requests** are `runtime_requests` rows with status `pending`. At start-up:
- A live user-input question with questions becomes answerable by message
  (`responseCapability: {type: 'message'}`).
- Every other pending request expires.

**Restart recovery** (`ProviderRuntimeRecoveryService.ts`) reads only projections and
the outbox. It selects threads with live runs, unheld queued runs, pending requests, live
sessions, or open background items. Then it:
- terminalizes the cut-off runs;
- adds a "Server restarted" notice;
- stops sessions;
- under the `continueThreadsAfterServerUpdate` setting, writes a
  `provider-runtime.continue` effect whose `processLossCount` counts lost processes in a
  row.

A run can be continued only if it has all of these:
- a running run with an `activeAttemptId`;
- an active provider thread whose `nativeThreadRef: {driver, nativeId, strength:
  'strong'}` belongs to the app thread;
- a provider session that is not stopped, bound through
  `provider_session_bindings`;
- a running `provider_turns` row for the attempt.

**Native resume:** the next turn reopens the provider with
`nativeThreadRef.nativeId`, which is a Codex thread id or a Claude session id.
`provider_session_runtime` is V1-only.

## 2. Decisions

### 2.1 Rust does not migrate on its own, and refuses what it does not support

`src/statev2.rs` opens the database at start-up, before anything else reads state.

**An existing database:**
- Rust reads its ledger on a read-only connection first.
- Rust opens the database only when the ledger is the pinned reference's, with the
  pinned names, optionally continued by the later migrations Rust accepts
  (`LATER_MIGRATIONS` in `src/statev2.rs`). Newer T3 Code servers record those; each only
  adds to the schema, and nothing Rust reads or writes depends on what it adds. Rust
  never records them itself, so a newer T3 Code server still migrates a database Rust
  created. `databaseMigration` in the environment descriptor is the newest head Rust
  opens.
- Otherwise Rust stops at start-up, changes nothing, and says what to do:

| Ledger | What Rust tells the user |
|---|---|
| Older than the pinned reference's head | Start a reference that migrates it to that head or later once. When the ledger is one Rust can migrate (2.1.1), it also names `--migrate-database`. |
| Newer than the last later migration, or unknown ids | Use the newer server. |
| Same ids, different names, or a missing id | Start the build that wrote the database. |

**A missing database:** Rust creates one with the reference's schema at the pinned head.
- The schema is `src/statev2/reference_schema.sql`. `scripts/update_statev2_schema.py`
  generates it from the pinned reference: it runs the reference's own migrations on an
  empty file (`scripts/reference_statev2_schema.mjs`), then writes every schema object's
  stored text, in creation order, plus the ledger.
- CI checks that the file is current (`--check`, in the "Check upstream inventory" step).
- The later migrations Rust accepts are not in the file, so it stays the pinned
  reference's output. When the pin moves to a reference that records one, its
  `LATER_MIGRATIONS` entry is removed (a unit test fails until then).
- Rust executes the file in one transaction, under the same pragmas, and seeds the
  metadata row. The resulting `sqlite_schema` is identical to the reference's, row for
  row. `scripts/shared_store_parity.py` compares the two, and checks that the reference
  then starts on the file without migrating.
- The database is built in `.statev2-create-<pid>-XXXXXX/` beside the target, then
  hard-linked into place. So a crash never leaves a partial database, and an existing
  database is never replaced.

#### 2.1.1 Migrating an older home (Not3 fork addition)

Ferrum now opens statev2 at migration 185, the ledger in T3 Code v0.1.18.
The Not3 desktop shell upgrades compatible homes in place on startup. A home at
133 from v0.1.15 can upgrade directly, without installing intervening releases.

- **Only when asked.** `--migrate-database` (or `T3CODE_MIGRATE_DATABASE=1`) turns it on. Without
  it Rust behaves as above, so the reference, the parity checks and any other embedder see no
  change. The Not3 shell passes it, after its own pre-flight: no other server owns the home, the
  ledger is one Ferrum migrates, and the shell has copied the database.
- **Which ledgers.** Exactly the pinned reference's first migrations, ids and names, ending at
  119 (`OLDEST_MIGRATABLE` in `src/statev2/migrate.rs`) or later and below its head. A gap, an
  unknown id, another name, or a head below 119 is refused as above, unchanged.
- **Backup first.** Before the first write Rust copies the database beside it, as
  `statev2-before-migration-<from>-to-<to>-<UTC time>.sqlite`, with SQLite's backup API: page
  for page, so the message search index still matches the rowids it is keyed by. A caller that
  has copied the database already names its copy with `--database-backup <path>`
  (`T3CODE_DATABASE_BACKUP`). Ferrum checks that the file is distinct, passes a SQLite
  quick check and contains the same schema and committed data, including the message
  rowids and search index. It reads the two snapshots in bounded memory. A bad supplied
  copy stops the upgrade. An invalid automatic copy is skipped on retry.
- **The reference's migrations, ported.** `src/statev2/migrate.rs` holds each migration after
  119: the same statements, in the same order, recorded under the same id and name. Examples include the following operations.
  - 130 (`CleanMessageSearchIndex`) replaces the five message search triggers with the ones the
    pinned schema holds, then empties the search index and refills it with the include
    trigger's statement over every thread (`rebuildMessageSearch`).
  - 133 (`StripStoredToolOutputImageBytes`) runs `stripUnservedToolOutputImageBytes`
    (`src/tool_output_images.rs`) on each `dynamic_tool` turn item and `turn-item.updated` event
    that mentions an image, and rewrites the ones it changed as `JSON.stringify` writes them
    (`src/wire_json.rs`). A payload `serde_json` cannot read as `JSON.parse` does (a lone
    surrogate escape, or nesting deeper than 128) keeps its bytes, with a warning.
  - Later migrations rebuild search triggers and refresh readable message text and
    CJK bigrams in bounded pages. SQL in `src/statev2/migrations/` retains whitespace
    inside SQL literals, including carriage returns that affect text matching.
- **One transaction per migration**, `BEGIN IMMEDIATE`, as the reference's `runMigrations`. A
  failure rolls back that migration only, and the error names it, the level the database is at,
  and the backup. The next start continues from there. A transaction that finds another head than
  the one before it stops the run.
- **Proof.** `tests/fixtures/statev2_migration` holds a home at 119 as T3 Code v0.1.13 creates it
  (`schema_119.sql`) with rows each migration reads or changes (`seed.sql`), and `expected.json`:
  what the pinned reference's own migrator leaves when it migrates that home from 119, 120, 121,
  133, 135, 164, 180 and 184 (`scripts/update_statev2_migration_fixture.py`, checked in CI with `--check`). The tests migrate
  the same home from each start and compare every schema object, in order, and every row,
  including the search index's tables. A unit test fails when the pinned reference records a
  migration the port lacks: port it, or such homes are refused again.

After v0.1.13 upstream T3 Code changed `DEFERRED_COMMAND_MESSAGE_CONDITION`, which migrations 100
and 107 build `orchestration_v2_projection_messages_deferred_command_idx` from. A v0.1.13 home
keeps its older index after migrating, on the reference as here, so a migrated home's schema is
not quite a fresh one's. That is why the tests compare with `expected.json`, not the fresh schema.

**Only `state.sqlite`, and no `statev2.sqlite`:** Rust refuses to start. Creating
`statev2.sqlite` would stop the reference from ever importing that home's V1 threads.

**Every connection** uses the reference's pragmas and the same `sqlite_stat1` reset.
Ownership stays with `server-owner.sqlite`, as it is today.

### 2.2 The database is the shared truth; Rust keeps a private store beside it

Rust's in-memory model (`Store`, `Thread`, `Run`, `ProviderState`) holds state that the
contract records do not carry:
- restart cut-offs, and owed resends and continuations;
- workspace stream positions;
- provider item bookkeeping.

Rebuilding all of that from projection rows alone would lose behaviour that the existing
parity suites check. The schema must also stay exactly the reference's, so Rust cannot
add tables to it. So:

- **`statev2.sqlite` holds everything both servers see:** threads, projects, runs,
  messages, items, requests, provider records, events, receipts and the outbox.
  - Every Rust commit writes its projection changes and domain events there, in one
    transaction, as `EventSink` does.
  - That write happens before anything is applied in memory.
- **`ferrum-private.sqlite` holds Rust's private state** (`src/private_store.rs`): one row
  per thread with the V2 sequence of the last commit it reflects, nothing else that
  `statev2.sqlite` holds. See 2.5 for its schema and what is private. At start-up:
  1. Rust reads every thread from the database (`statev2::load_into`), lazily, as below.
  2. It lays each thread's private state over the thread (`PrivateStore::restore`):
     - **The private state is current.** The database's latest event sequence for the
       thread is not after the one the private store recorded, so Rust keeps its private
       state.
     - **The row is behind, and agrees with the records.** A crash lost the writer's
       last rows (2.5). A provider turn's stream moves only the row's sequence, so
       losing it loses nothing private. Rust keeps the private state when it agrees
       with the thread's records on what both hold
       (`ThreadState::agrees_with`): the thread's project, title, archived, settled and
       pinned fields, its users' messages, and its runs with their status (a running
       run may read as starting or waiting).
     - **The row is behind, and disagrees.** A crash lost a commit that changed the
       thread (a run started, ended or was cut off; a message was sent), or another
       server changed it. Rust uses the database's records only.
     - **The thread exists only in the database.** The reference created it. Rust uses
       the database's records.
     - **The database marks the thread deleted.** Rust deletes it too.

  Start-up replays no history: it reads one row per thread. The database commits before
  the private store writes. A crash between the two therefore leaves the database ahead.
  The thread then keeps its private state only when the records show no change to what
  both hold, so an older state is never laid over a run or message it does not know.
  A lost commit that changed only private detail (an owed resend, a link card) is lost
  with it, as a crash before the journal's append lost it before.
- **Snapshots of a thread read from the database serve its stored records.**
  - Fields that only the reference writes are kept, as is the millisecond precision of
    its timestamps.
  - The thread's shell row is derived from those records the way the reference derives
    it. `src/projection_shell.rs` ports `threadShellFromProjection` and the turn-item
    visibility rule.
  - Its turn items are served in ordinal order, as the database reads them, although a
    commit adds the records it creates after the stored ones (a resume fallback's
    recovered context sits ahead of its run's prompt). Its messages are ordered by the
    turn items a snapshot shows, so a message held in the queue sorts last, as for a
    thread served from its typed state. Since Rust's own threads take this path after a
    restart (2.2), both rules are what keep a restart from reordering a thread.
- **Start-up reads such threads lazily** (`src/stored_projection.rs`). A home's turn
  items and nodes can run to many gigabytes, so start-up reads only each thread's slim
  records, with one query per table, the tables read at once on connections of their own
  (`statev2::read::slim_projections`):
  - the thread row and the small collections the typed state and the shell row read
    (of the messages, only users' messages and runs' prompts, by the role column's
    index and by id);
  - the turn items its shell row looks at, through the reference's partial indexes;
  - how many other turn items each run holds.

  The typed state and the shell row come from those. Anything else reads the thread's
  whole projection, through a reader connection of its own, the first time it needs it,
  and keeps it: snapshots, tools, and every commit. A commit reads each thread it
  touches whole before it plans its writes, so it never diffs slim records.
- **A small change is planned from the records it changes** (`shared_store::Partial`). A
  commit's own projections before and after (from the typed state, small) say which
  records it changes. When that is at most 8 records, the thread's stored records are cut
  down to those in its long collections (turn items, messages, nodes), every other
  collection kept whole, and the commit's database events, its row writes and its live
  events come from the cut-down records. The thread's stored records are then patched in
  place after the write, not copied. A streamed delta changes two records (its message and
  turn item), so its commit costs the change and not the thread. A debug build plans every
  such commit from the whole projections too, and fails if the events, the rows written or
  the live events differ. Live subscribers tell what they have seen by the thread's
  revision in this process (`thread_events::token`), which each commit that changes the
  projection moves on, instead of a hash of the whole projection.
- A thread whose database holds no provider session, or only a stopped one, has no live
  session for a restart to stop, as the reference's recovery reads it.
- **When Rust changes such a thread** (pull request 2):
  - It computes its own projection before and after the event, as it already does for
    domain events.
  - It applies only the fields that changed to the stored records.
  - For a thread Rust created, the stored records equal Rust's own projection at every
    step, so its existing behaviour is unchanged.
- **Sequences:**
  - Each domain event is one `orchestration_events` row, and its AUTOINCREMENT
    `sequence` is the number subscribers see.
  - Rust computes the domain-event diff for every commit, not only when someone is
    subscribed, since the events are now stored.

Run ids differ between the servers. The reference allocates
`run:thread:<thread>:ordinal:<n>`; Rust uses UUIDs. Records keep whichever id their
server gave them:
- A run Rust reads from the database keeps its id as `Run.wire_id`. Its internal UUID is
  derived from that id (`Run::uuid_for`), so it is the same after every restart.
- Every new run Rust starts takes the reference's scheme, with the next ordinal (pull
  request 4; before that, only runs on threads read from the database did). This way
  both servers list a thread's runs and attempts in ordinal order.
- Everything that leaves Rust or arrives from a client names a run by its wire id:
  records, events, commands, and the restart continuation's ids.

**Typed state for a thread read from the database** (`Thread::from_stored`, pull
request 3). This is what lets Rust queue, start, steer, stop, answer and continue turns
on it (steering is the reference's active steering, for Codex and Claude turns:
`src/orchestration/steer.rs`). Rust rebuilds:
- its runs, with their statuses, messages and continuation links;
- what was sent to the thread: users' messages, plus the notifications that continue a
  run. Provider messages stay provider records, as on Rust's own threads;
- its checkpoints;
- its provider state:
  - the provider thread record, still named after the run that first used it;
  - the native thread the next turn resumes;
  - the turns that provider thread already ran, so new provider turns continue its
    numbering;
  - its session id;
  - the token usage of its last turn;
  - Claude's attachment budget.

Rust's computed records then name the same entities as the stored ones, and the overlay
applies only what Rust's turns change.

The native server also reads and writes the reference's `scheduled_tasks` rows. On first
open with a legacy `scheduled-tasks.json`, it imports missing ids in one transaction.
An existing SQLite row wins. After commit, the file moves to `scheduled-tasks.imported.json`
so deleting a task survives the next restart.

### 2.3 Existing Rust homes: a one-time import, keeping the old file

A home that has `events.jsonl` and no `ferrum-private.sqlite` was written by a Rust build
from before the private store (2.5). Its start-up replays the journal this once, as those
builds did, and appends to it until the private store is published:

1. **Replay.** Rust rebuilds its store from the journal and reconciles it with the
   database (2.2, with the journal's sequences in place of the private store's).
2. **Import.** Rust lists the threads and projects its journal holds that the database
   has no row for (`statev2::missing_from_database`):
   - deleted threads are skipped;
   - a deleted project is imported marked deleted, as the reference keeps it.

   Rust then commits one `Event::Imported`. Its shared write puts each listed thread into
   the database whole: every record, with `thread.created` and its record events. Each
   listed project goes in with `project.created`. If the one transaction fails, Rust
   imports one thread or project at a time and logs the ones the database refuses. If it
   refuses any, the migration stops here: the journal stays the home's journal, no
   private store is published, and the next start-up runs the migration again, importing
   only what the database still lacks. The import's line is appended to the journal, so a
   migration that stops after it finds the journal current next time and imports nothing
   again.
3. **Publish** (`PrivateStore::publish`). Rust writes the private state of every thread
   and project it committed to into a new `ferrum-private.sqlite`, built in
   `.ferrum-private-create-<pid>-XXXXXX/` beside its place and hard-linked into place, as
   `statev2.sqlite` is created (2.1). From here on, commits go to the private store.
4. **Retire the journal.** `events.jsonl` is renamed to `events.jsonl.migrated`, never
   rewritten. If that name is taken, it gets the first free
   `events.jsonl.migrated.<n>`. Nothing reads a renamed journal once the private store
   exists, so storage cleanup removes it a week after its last write
   (`private_store::remove_retired_journals`): the week is the time to go back to a build
   from before the private store.

A crash at any step is safe. Before step 3, the home still has only its journal, and the
next start-up runs the migration again: the replay finds the import's line, so nothing
is imported twice. After step 3, the private store exists, and the next start-up reads
it and only renames the journal. A journal that appears beside an existing private store
(an older build ran on the home since) is renamed the same way and not read, with a
warning naming it; threads it changed are read from the database (2.2).

A parity fixture makes such a home with the current build: a fresh home started with
`T3CODE_TEST_LEGACY_EVENT_LOG=1` keeps `events.jsonl` as those builds did and publishes no
private store (`scripts/shared_store_parity.py`, scenario 4).

A thread the database refuses in step 2 keeps the home on its journal: the private store
reads threads from the database, so publishing it would drop the thread. Each start-up
replays the journal and retries the import, and its error names what was refused, until
the database takes it.

Every kind of home keeps working:

| Home has | What happens |
|---|---|
| No database, no journal, no private store | A fresh database (2.1) and an empty private store. |
| Only a journal | The journal is imported, then migrated. |
| Only `statev2.sqlite` | Its threads are read; an empty private store is created. |
| `statev2.sqlite` and a journal | The threads only the journal has are imported, then the journal is migrated. |
| `statev2.sqlite` and a private store | The normal start-up (2.2). |

### 2.4 Effects, queued runs and pending requests

- **Queued runs and pending requests** are projection rows, so they carry over in the
  thread's records. Rust applies the same start-up treatment as the reference: queued
  runs are held, and pending requests become message-answerable or expire.
- **The outbox at start-up** (`src/statev2/outbox.rs`). Before anything else, Rust does
  what the reference's `EffectOutbox.reconcileAfterProcessLoss` does to the previous
  process's rows:
  - process-bound effects (turn start, interrupt, steer, restart, request response,
    model or title change on a session) are cancelled;
  - replay-safe effects the previous process was running go back to `pending`.
- **Restart continuations go through the outbox**, as on the reference:
  - **When Rust's reconcile cuts a run off** that is owed a continuation, the same
    transaction enqueues `effect:restart-continuation:<run>`
    (`provider-runtime.continue`) with the reference's payload:
    - at shutdown, command `command:restart-prepare:<run>` with
      `processLossCount: 0`;
    - at start-up, `command:runtime-reconcile:startup:<thread>:<time>` with the
      processes lost in a row.

    Rows are inserted with `ON CONFLICT DO NOTHING`, so a shutdown's row wins over the
    next start-up's.
  - **Taking over a pending continuation** (`ControlState::adopt_continuations`). After
    its own start-up reconcile, Rust takes over every pending continuation for a thread
    it holds: it marks the source run owed a continuation, which its continuation pass
    then sends, and settles the row as `succeeded`, so the other server never sends it
    too.
  - **The reference's side:** its worker continues the runs Rust cut off from the rows
    Rust wrote.
- **Effect types Rust does not carry out** (title generation, cleanups, checkpoint
  capture, rollback, detach, stopping delegated tasks) stay `pending` for the reference.
  Rust never fails or deletes them.

### 2.5 The private store and what is private

`ferrum-private.sqlite` sits beside `statev2.sqlite` in `userdata/`. It is a SQLite
database in WAL mode with `synchronous = FULL`, so every commit is durable; `userdata/`
may be on a network file system such as Lustre, which must support `flock`. Its schema
(`PRAGMA user_version = 1`, `CREATE TABLE IF NOT EXISTS`) is Rust's own:

```sql
CREATE TABLE private_threads (
    thread_id TEXT PRIMARY KEY,
    sequence INTEGER NOT NULL,     -- the commit (V2 sequence) the row reflects
    deleted INTEGER NOT NULL DEFAULT 0,
    state_json TEXT                -- the private state; NULL once deleted
);
CREATE TABLE private_projects (
    project_id TEXT PRIMARY KEY,
    sequence INTEGER NOT NULL      -- the last commit to the project here
);
```

A later version adds its changes as a step from the one before. A store with a newer
version than the build supports stops start-up, unchanged.

**The boundary.** `statev2.sqlite` holds every thread's projection: its records. The
private store holds Rust's typed model of the thread (what its commands read and change)
minus every field that holds projection records. `state_json` is
`private_store::ThreadState`:

| Kept in `state_json` | Why it is private |
|---|---|
| Runs, whole | A restart's cut-off (`restartCut`), the continuation a run is owed, a prompt owed again (`resendOwed`, `resends`), the driver and model selection a run was sent with, its error and steering restarts. `Thread::from_stored` reads only the run rows' columns. |
| Messages, whole | A message's steer, its notification card and its own wire fields, and notifications that the projection shows only as turn items. |
| Scalar fields (title, status, unread, tags, cwd and others) and checkpoints | The typed values Rust's commands compare against, kept exactly. They are small. |
| Link and secret cards, context transfers | What answering a card and a resume fallback read. |
| Row keys outside `OrchestrationV2AppThread` | `runExtras`, app-owned `subagents` and `appTurnItems`, which delegation and the restart reconcile read and change. |
| Provider: `fresh_session`, the Claude session title, the provider threads the thread left, and whether a native thread is resumed at all | What `thread_projection::stored_provider` cannot read from the provider records. A turn's end that breaks its native thread clears it, but the provider thread record keeps its strong `nativeThreadRef`, so the private store's "none" wins over it. |

Left out, because `statev2.sqlite` holds them as records and `Thread::from_stored` reads
them from there: the row's `OrchestrationV2AppThread` fields; a native subagent's child
turn items, messages and nodes (`nativeTurnItems`, `nativeMessages`, `nodes`); stored
provider records; forks' inherited items; handoff items; context handoffs; and every
provider turn's items, plans, usage and requests (`ProviderState.runs`). Command receipts
are read from `orchestration_command_receipts` at start-up. Stream positions are not kept:
the native server's turns are its own children, so none survives a restart.

**Writes.** After each commit is applied, `PrivateLog::applied` works out the rows it
changes, with the store still held, and merges them into the writer thread's queue, which
keeps one pending row per thread and project: the latest sequence, with the latest state.
The thread writes all that is pending in one transaction, so no disk I/O is done while the
store is locked, and a writer that falls behind holds a row per thread, not a state per
commit. A thread's `state_json` is written again only when the commit can change it. A
provider turn's stream (items, deltas, usage, requests) moves only the row's `sequence`;
its session report, steer updates and turn's end write the state. The first write of a
thread in each process also carries its state. A crash can lose the rows the writer had
not written yet, which leaves a row behind the database; start-up then compares it with
the records (2.2). A batch that fails to write keeps its threads' `sequence` where it was
until their state is written again, which their next commit does, so the row stays behind
and is compared the same way. Rows are replaced,
not appended, so the store grows with the number of threads and the size of their typed
state, not with their history. Stopping the server waits for the writer
(`ControlState::flush_log`, on a blocking thread). A flush reports a write that failed
since the last flush, and a writer thread that stopped (it logs that once). Serializing a
thread's state cannot panic the commit: a failure is logged, the row stays behind, and the
thread's next commit writes its state again. A store that `create` staged and a crash left
behind (`.ferrum-private-create-<pid>-*`) is removed at the next start-up unless its
process is still running.

**Why not keep the journal in SQLite.** A table of events with periodic snapshots would
replay events again at start-up. It would also keep each event's provider items, which
duplicates the projection. The `Store` needs, at start-up, only each thread's current
typed state. Rust already rebuilds a thread from the database's records (`from_stored`,
for the reference's threads and for threads the database moved on), so the private store
holds only what that rebuild cannot recover.

### 2.6 Keeping the database small

Rust prunes and shrinks `statev2.sqlite` as the reference does, with the same metadata
rows, so either server can maintain a database the other wrote
(`src/statev2/maintenance.rs`).

- **Events.** The hourly storage-cleanup pass runs `ProjectionMaintenance.ts`'s event
  prune. A pass leaves `event-log-prune-mark` at the event head. The first pass a day
  later publishes `event-log-pruned-through` (the mark, capped by `thread-projections`),
  then deletes the events at or below it, except: application version 1 events,
  `thread.created`, `run.updated` with status `running`, the newest event of each stream,
  and every event a kept or later `turn-item.updated` or `subagent.updated` borrows its
  prompt from (`promptSequence`). Command receipts stay. Nothing Rust reads needs the
  deleted events: stream heads give `stream_version` and each stream's high water, the
  shell replay answers a resume from before `event-log-pruned-through` with a snapshot,
  and the archived shell snapshot is read from the store. An interrupted prune keeps the
  previous mark so the next pass can resume without waiting another day.
- **Pace.** The pass runs on a connection of its own, on a blocking thread. It reads and
  deletes 50 events per transaction and rests nine times as long as it works, so the
  server's writer waits for one short step at most. Shutdown stops it at its next step.
- **Space.** After a prune, free pages go back to the file system with
  `PRAGMA incremental_vacuum`, 64 pages a step, when `auto_vacuum` is incremental, as it is
  for every database Rust or a reference from 0.1.0 on created. Settings' Reclaim
  (`server.reclaimDatabaseSpace`) reclaims all available pages without throttling. The
  automatic pass stops after 1,024 pages. Shutdown interrupts either at a step boundary
  and an interrupted Settings request returns an error. Full auto-vacuum needs no
  manual reclaim. When auto-vacuum is off, the request writes `reclaim-requested`
  beside the database and asks for a restart. At its next start, before serving, Rust prunes,
  sets `auto_vacuum = INCREMENTAL` and runs one `VACUUM`. One attempt per request; a
  failure goes to `reclaim-failed`, which `server.getDatabaseStorage` reports.
- **Empty commits.** A commit with no event, project, effect or receipt, whose thread
  writes leave every projection row exactly as it was, is not written: it would take the
  write lock to change nothing. A write that moves only the thread's `updatedAt` (a
  command's output delta) is still written, so another server reading the database shows
  the thread as this one serves it.

Not ported: the reference's purge of deleted threads' content, and its prune of imported
legacy (version 1) history.

### 2.7 The databases in a directory of their own (Not3 fork addition)

`statev2.sqlite` and `ferrum-private.sqlite` can live apart from the state directory, for
example on local disk while the home stays on a network file system
(`src/database_location.rs`). Slow writes still delay later commits. The native
server queues writers in order and runs each commit or provider batch on a
blocking thread. Readers can use the last published snapshot while SQLite or
the event log is busy. Each successful record is applied with its sequence
and broadcast before the next write starts. A failed transaction stops the
batch at its successful prefix. If a custom log fails after SQLite succeeds,
further writes require a restart to avoid reusing the sequence. The native
private store queues its updates after application as before. A no-op command writes
its receipt through the same gate and observes the last published sequence.

File editing and asset downloads exclude internal SQLite files and their sidecars
in both the state and database directories. The same checks cover the default
backups and the configured live backup directory. A grant is checked again on
read, including grants issued before a database move.

| Flag | Environment | Default |
| --- | --- | --- |
| `--database-dir <DIR>` (absolute) | `T3CODE_DATABASE_DIR` | the state directory |
| `--database-live-backup-dir <DIR>` | `T3CODE_DATABASE_LIVE_BACKUP_DIR` | `<state dir>/backups/live` when the database dir differs from the state directory, otherwise none |
| `--database-live-backup-interval <SECONDS>` | `T3CODE_DATABASE_LIVE_BACKUP_INTERVAL` | `900`; `0` turns the live backup off |

- **What moves.** Only the two databases, each with its `-wal` and `-shm`. The database
  dir is created with mode 700. `server-owner.sqlite`, settings, secrets, logs and the
  journal stay in the state directory, and so do the pre-migration backups (2.1.1), in
  `<state dir>/backups/` once the database dir differs. Every path to a database comes from
  `ServerPaths::statev2_database` and `ServerPaths::private_database`.
- **Start-up** runs under the ownership lock. Ferrum rejects aliases for separate
  database paths and checks the ledger before it moves or restores a database. An
  interrupted move with both files still present can resume only when the copies
  agree. With no `statev2.sqlite` in the database directory, it proceeds in this order.
  1. **Move.** When the database dir differs and the state directory holds
     `statev2.sqlite`, it is copied there, then `ferrum-private.sqlite`. Once both copies are
     in place, the state directory's files are renamed `*.moved-<UTC stamp>`, after their WAL
     is folded in and their connections are closed. A move that stopped between the copies
     finishes at the next start.
  2. **Restore.** Ferrum verifies the shared database and any private database in the
     live backup with `PRAGMA integrity_check` before copying either one. It publishes
     the private copy first and the shared copy last. After an interruption, the
     existing half must match the backup before the missing half can be restored.
     Older shared-only backups still work. An unreadable or damaged backup, a private
     copy without its shared database, or a manifest alone stops startup. The server
     leaves the original files in place and cannot overwrite them on shutdown.
  3. **New.** A new database requires an empty destination with no usable source,
     incomplete backup, orphaned private database or unimported V1 database. A retired
     database, default live backup or orphaned SQLite sidecar also prevents a blank
     start. Restore the original `--database-dir` option, or explicitly choose a
     verified backup with `--database-live-backup-dir`. A server using a separate
     database directory holds that directory's `server-owner.sqlite` lock as well as
     its own home lock for its lifetime. It publishes its runtime only in the home.

  Without `--database-dir`, a missing `statev2.sqlite` is restored the same way when a live
  backup dir is named. A `-wal` or `-shm` with no database beside it is renamed
  `*.stale-<UTC stamp>` first, so SQLite cannot apply it to the copy.
- **Live backup.** Every interval, on a blocking thread, each database with a commit since
  its last copy (its `PRAGMA data_version` moved, or the copy is missing) is copied with
  SQLite's backup API, 1024 pages a step with 25 ms rests, from one read snapshot: the copy
  is consistent while the server goes on writing, and the server's writer never waits for
  it. Each copy goes to `<name>.partial`, is synced and renamed; then `live.json` is written
  (`writtenAt`, `lastEventSequence`, `migrationHead`, `files`). An interval with no new
  commit writes nothing. A clean shutdown runs one more, unpaced, from the moment the signal arrives (beside the
  wait for open connections), for at most 5 seconds: a slower copy is abandoned (the previous
  one stays) and logged.
- **Every copy** (move, restore, live backup) is written under a temporary name, synced, then
  renamed, and is in rollback-journal mode, so it reads without a `-shm`.
- **The reference does not know the flag.** After a move, a reference server started on the
  same home finds no `statev2.sqlite` in the state directory and creates an empty one. To swap
  servers on such a home, stop Rust and copy both databases back to the state directory first.
- **`server.getDatabaseStorage`** adds `databaseDir` and `liveBackup` (`null` without one,
  otherwise `directory`, `intervalSeconds`, `writtenAt`, `lastEventSequence`,
  `migrationHead`, `lastError`). Until this process writes a copy, it reports the
  `live.json` it found. The optional `reclaimMode` tells clients what a confirmed
  request will do. With `online`, incremental vacuum runs in the existing process.
  With `next-start`, a conversion is requested and the user must restart the server.
  A fully auto-vacuumed or unreadable file offers no manual operation.

## 3. Pull requests

1. **Schema and read path** (merged):
   - `src/statev2.rs`: open, guard, create.
   - The generated schema and its CI check.
   - At start-up, projects and threads that only the database has are read into the
     store and served from their stored records: shell, `getThreadProjection`,
     `subscribeThread`.
   - Until pull requests 2 and 3, such a thread can be viewed but not changed. A command
     on it fails clearly, rather than writing state that only Rust would see.
   - `scripts/shared_store_parity.py`, in the `core` shard. It checks:
     - the fresh schema;
     - that the reference opens Rust's database without migrating;
     - that a reference project and thread are identical on both servers;
     - that unsupported heads are refused, and the database is left unchanged.
2. **Write path** (merged):
   - Every Rust commit is written to the database first, in one `BEGIN IMMEDIATE`
     transaction (`src/shared_store.rs` plans it, `src/statev2/write.rs` writes it):
     - one `orchestration_events` row per domain event, plus `thread.created` for a new
       thread, `thread.deleted` for a deleted one, and the project events;
     - each new or changed record into its projection table, with the reference's scalar
       columns; vanished records are deleted;
     - turn-item positions, provider session bindings, `projection_projects`, the command
       receipt, and the metadata row's `last_sequence`.
   - The first commit to a thread the database has no row for writes the whole thread.
   - Event sequences are the ones Rust's subscribers see, continuing after the
     database's highest sequence.
   - A deleted thread keeps its records, with `deletedAt` set, as on the reference.
   - At start-up, a thread or project the database changed after the journal's last
     commit to it is read from the database, and a thread the database deleted is
     deleted (2.2).
   - Threads read from the database can now be renamed, archived, settled, pinned, tagged
     or deleted. Rust changes their stored records field by field (`overlay`), so fields
     only the reference writes are kept. Commands that run, steer, stop or answer turns
     are still refused on them until pull request 3.
   - Every shell row is now derived from the thread's projection, as the reference
     derives it (`src/projection_shell.rs`). Before this, Rust left the run-derived
     fields empty for its own threads.
   - `scripts/shared_store_parity.py` checks that a project and thread made on Rust,
     with a failed turn, read identically on the reference. It also checks that a rename
     Rust made to a reference thread does, and that the reference opens the database
     Rust wrote without migrating. `scripts/decode_v2_projection.mjs` decodes a
     projection with the reference's schema, to find contract mismatches. It found that
     `RunAttempt.nativeThreadId` must be absent rather than null.
3. **Recovery and outbox:**
   - **Turns on threads read from the database:** the typed rebuild and wire run ids
     (2.2). The refusal of turn commands on those threads is gone.
   - **The outbox:** start-up treatment, continuation effects written by Rust's
     reconcile, and pending continuations taken over at start-up (2.4).
   - **Fixes the cross-server runs turned up:**
     - A new provider turn continues the stored provider thread's turn numbering. Before,
       it collided with the reference's turn 1 on a unique index, and the provider events
       were lost.
     - Served messages are ordered by their turn items (`sortMessagesByTurnItemOrder`).
     - Served turn items leave out a rolled-back run's items and undelivered queued
       input, as the reference's snapshot window does.
     - A Claude session keeps its stored id. Context usage and the attachment budget
       carry over.
   - **A failed database write is logged as an error.** The commit fails as a whole,
     with nothing logged to the journal or applied.
   - **Message search text** (`search_text` in `src/statev2/write.rs`) now also turns
     an assistant quote's `t3-citation://v1/…` link into its quoted words and comment,
     as the reference's `assistantCitationsToPlainText` does, with the same validation.
     It was checked against the reference's `readableSearchText` on the same inputs.
   - **Provider turns across a switch,** in `scripts/shared_store_parity.py`:
     - `client_thread_parity.py`'s restart scenarios, run with the two halves on
       different servers, and compared with the reference's own restart;
     - a run cut off mid-turn and continued by the other server, both ways, for Codex
       and Claude;
     - queued messages and a turn whose prompt was never taken;
     - a new turn sent on the other server's thread;
     - a thread made on one server whose first turn runs on the other and calls T3's
       MCP tools (`codex_mcp`, `claude_mcp`). The tool answers must match the reference's
       own run, which shows the thread credential works for a thread the other server
       made;
     - a turn waiting on an approval;
     - a thread made on one server whose turn the other runs, steers and stops
       (`codex steer then stop on the other server`);
     - a first title still being generated when its server stops, which the other server
       takes over from the outbox (`codex title request on the other server`).
   - **Thread MCP credentials** (#102) are in memory on both servers, so a switch carries
     nothing over. The server that runs a turn gives the CLI a fresh credential, and that
     includes a continuation it takes over from the outbox, as the reference does.
     `cli launch` compares the MCP config of every launch, with the port and token
     masked.

     Known differences are listed in `scripts/shared_store_parity_xfail.json`. Every one
     is a difference Rust already has on one server.
4. **Importing `events.jsonl`:**
   - The one-time import described in 2.3 (since replaced by the migration to the private store,
     pull request 5).
   - `tests/shared_store_import.rs` checks that an imported thread reaches the database
     once and that the log keeps its earlier lines.
   - `scripts/shared_store_parity.py` checks that the reference reads an imported Rust
     home's project and thread exactly as Rust does.
   - **Cross-server differences closed:**
     - A queued run has its pending attempt and root node on the thread's provider
       thread, as the reference gives a queued run when it queues it.
     - A queued message is kept as a pending `queued_turn` turn item, which snapshots
       hide until the run starts.
     - A Claude provider turn shows its model from its next usage update or its end on,
       as the reference's provider turn updates carry it.

     - Attempts are listed in their runs' order.
     - Every new run takes the reference's `run:thread:…:ordinal:…` id. The reference
       lists attempts by run id, so Rust's random UUIDs had put them in a random order
       there.

     So a message queued just before a switch from Rust to the reference, a prompt the
     provider never took, and a Claude turn cut off while it waited for an approval all
     read as on the reference. `scripts/shared_store_parity_xfail.json` is now empty, and
     `client_thread_parity_xfail.json` loses the queued-attempt entries.

5. **The private store** (fork only):
   - `ferrum-private.sqlite` replaces `events.jsonl` (2.2, 2.5). At start-up Rust reads one row
     per thread instead of replaying its journal. On the author's home the journal had
     grown to 104 MB, 91% of it native subagents' patches, each carrying the child's whole
     turn items.
   - A home's journal is migrated once and kept as `events.jsonl.migrated` for a week (2.3).
   - Each commit's private write happens on a writer thread, after the store applies the
     commit, so no disk I/O is done while the store is locked.
   - `tests/private_store.rs` checks a fresh home, a restart that keeps cut-offs and owed
     continuations, a database that moved on, and the migration, including a migration
     that stopped part way. `src/private_store/tests.rs` checks that a subagent's progress
     does not grow the private store.
