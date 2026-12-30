//! A thread's records as `statev2.sqlite` holds them (docs/shared-store.md),
//! either read whole or read lazily.
//!
//! At start-up a thread read from the database gets only its slim records:
//! the thread row and every small collection, but no nodes and only the turn
//! items its shell row looks at, plus what the shell needs to count the rest
//! (`statev2::read::slim_projections`). That is enough for the thread's typed
//! state and its shell row. Everything else (snapshots, tools, and every
//! commit's plan) asks for the whole projection through [`Stored::get`],
//! which reads it from the database the first time and keeps it. The slim
//! records are never handed out, so nothing can diff or serve them.
//!
//! A whole projection nothing has used for a while can be released again
//! (`projection_eviction`): the thread goes back to its slim records and is
//! read whole the next time anything needs it.
use serde_json::Value;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

/// Runs `read`, a blocking database read, without holding up a runtime
/// worker's other tasks (`tokio::task::block_in_place`). Off a multi-thread
/// runtime it just runs.
pub(crate) fn blocking<T>(read: impl FnOnce() -> T) -> T {
    // The workers build has one thread and no blocking pool.
    #[cfg(not(feature = "native"))]
    return read();
    #[cfg(feature = "native")]
    match tokio::runtime::Handle::try_current() {
        Ok(handle) if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
            tokio::task::block_in_place(read)
        }
        _ => read(),
    }
}

/// A window of a thread read from the database (`statev2::read::thread_window`).
#[derive(Debug, Default)]
pub(crate) struct WindowRecords {
    /// The thread's records: every collection whole but its turn items, only the window's
    /// timeline rows, and its nodes, only those the window can name, their ancestors and the
    /// live ones.
    pub projection: Value,
    /// The pending request cards outside the window, which a window keeps too.
    pub cards: Vec<Value>,
    /// A long turn’s prompt outside the window, and whether earlier rows exist.
    pub prompt: Option<(Value, bool)>,
    /// The ordinal of each message's first timeline row, for the messages' order.
    pub message_ordinals: HashMap<String, i64>,
    /// What the window keeps besides its rows' cohort.
    pub kept: crate::thread_history::Kept,
}

/// Reads one thread's records from the database.
pub(crate) trait Hydrate: Send + Sync {
    /// The whole projection (`statev2::read::thread_projection`).
    fn read(&self, thread_id: &str) -> anyhow::Result<Option<Value>>;
    /// The whole projection and the slim records, read as of one commit, so
    /// a thread can go back to its slim records (`statev2::read::slim_projections`).
    fn read_both(&self, thread_id: &str) -> anyhow::Result<Option<(Value, Slim)>>;
    /// A window of the thread (`statev2::read::thread_window`), `None` when the database has no
    /// row for it.
    fn read_window(
        &self,
        thread_id: &str,
        window: crate::thread_history::Window,
    ) -> anyhow::Result<Option<WindowRecords>> {
        let _ = (thread_id, window);
        Err(anyhow::anyhow!("this source reads no windows"))
    }
}

/// Milliseconds since this process started, for last use.
fn now_ms() -> u64 {
    crate::platform::monotonic_ms()
}

/// What start-up reads of a thread instead of its whole projection.
#[derive(Debug, Default)]
pub(crate) struct Slim {
    /// The projection with every collection but `nodes` (left empty),
    /// `turnItems` (only the items the shell looks at) and `messages` (only
    /// users' messages and runs' prompts) in full.
    pub projection: Value,
    /// The lowest ordinal of a `user_message` or `assistant_message` turn
    /// item naming each message of `projection`, by message id
    /// (`sortMessagesByTurnItemOrder`).
    pub message_ordinals: HashMap<String, i64>,
    /// How many of the thread's turn items `projection` leaves out, by run
    /// id (the `run_id` column).
    pub unloaded_items: Vec<(Option<String>, u64)>,
}

impl Slim {
    /// Drops what the shell row does not read, once the typed state is
    /// built: the collections only the typed state reads.
    pub(crate) fn keep_only_shell_records(&mut self) {
        let Some(projection) = self.projection.as_object_mut() else {
            return;
        };
        for key in [
            "subagents",
            "providerTurns",
            "checkpointScopes",
            "checkpoints",
            "contextHandoffs",
            "contextTransfers",
        ] {
            if let Some(Value::Array(list)) = projection.get_mut(key) {
                *list = Vec::new();
            }
        }
    }
}

struct Lazy {
    thread_id: String,
    /// Of the slim records, only the runs (`Stored::runs`), as compact JSON;
    /// the rest went into `shell`.
    runs: Box<str>,
    /// The shell row the slim records give (`Thread::shell`), worked out once,
    /// as compact JSON: it changes only with a commit, and a commit reads the
    /// thread whole first, after which the shell row comes from the whole
    /// projection. Kept as text, parsed when read: as parsed JSON values these
    /// took several times their text's size, most of what a server on a large
    /// database held while idle.
    shell: Box<str>,
    whole: OnceLock<Box<Value>>,
    /// Held while the whole projection is read, so callers that need it at
    /// the same time wait for the one read instead of each reading it.
    reading: std::sync::Mutex<()>,
    source: Arc<dyn Hydrate>,
}

/// A dry run's view of a stored projection after the commits it planned:
/// `base`, as the store holds it, with `layer` over it, so the projection is
/// not copied ([`Stored::layered`]). `layer` holds every collection whole
/// but the long ones (`shared_store::LONG_COLLECTIONS`), which hold only the
/// records the planned commits changed or added (a commit removes none).
struct Layered {
    base: Stored,
    layer: Value,
    whole: OnceLock<Value>,
}

impl Layered {
    /// The whole projection, made once if something asks for it.
    fn whole(&self) -> anyhow::Result<&Value> {
        if let Some(whole) = self.whole.get() {
            return Ok(whole);
        }
        let mut whole = self.base.try_get()?.clone();
        merge_layer(&mut whole, &self.layer);
        Ok(self.whole.get_or_init(|| whole))
    }
}

/// Puts `layer`'s records over `out`: its long collections' records by id,
/// everything else whole.
fn merge_layer(out: &mut Value, layer: &Value) {
    let Some(layer) = layer.as_object() else {
        return;
    };
    for (key, value) in layer {
        let long = crate::shared_store::LONG_COLLECTIONS.contains(&key.as_str());
        match (long, value.as_array(), out[key.as_str()].as_array_mut()) {
            (true, Some(records), Some(target)) => {
                for record in records {
                    match target.iter_mut().find(|r| r["id"] == record["id"]) {
                        Some(existing) => *existing = record.clone(),
                        None => target.push(record.clone()),
                    }
                }
            }
            _ => out[key.as_str()] = value.clone(),
        }
    }
}

#[derive(Clone)]
enum Repr {
    /// Shared, so copying a thread (a commit plans on a copy) does not copy it.
    Whole(Arc<Value>),
    Lazy(Arc<Lazy>),
    Layered(Arc<Layered>),
}

/// A thread's stored projection.
#[derive(Clone)]
pub(crate) struct Stored(Repr, Arc<AtomicU64>);

impl std::fmt::Debug for Stored {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match &self.0 {
            Repr::Whole(_) => f.write_str("Stored::Whole"),
            Repr::Layered(_) => f.write_str("Stored::Layered"),
            Repr::Lazy(lazy) => write!(
                f,
                "Stored::Lazy {{ hydrated: {} }}",
                lazy.whole.get().is_some()
            ),
        }
    }
}

#[cfg(test)]
thread_local! {
    /// Whole projections read on this test thread.
    pub(crate) static HYDRATIONS: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

impl Stored {
    /// A projection read (or planned) whole.
    pub(crate) fn whole(projection: Value) -> Self {
        Stored(
            Repr::Whole(Arc::new(projection)),
            Arc::new(AtomicU64::new(now_ms())),
        )
    }

    /// A thread's slim records, read whole from `source` when first needed.
    pub(crate) fn lazy(thread_id: String, slim: Slim, source: Arc<dyn Hydrate>) -> Self {
        // Only the shell row and the runs are read from the slim records: keep
        // those, not the records (on a large database, most of the memory a
        // server holds while idle).
        let shell = crate::thread_projection::slim_shell(
            &thread_id,
            &SlimView {
                projection: &slim.projection,
                message_ordinals: &slim.message_ordinals,
                unloaded_items: &slim.unloaded_items,
            },
        );
        // serde_json's own text, which reads back as the same value.
        let runs = serde_json::to_string(&slim.projection["runs"])
            .expect("JSON value")
            .into_boxed_str();
        let shell = serde_json::to_string(&shell)
            .expect("JSON value")
            .into_boxed_str();
        drop(slim);
        Stored(
            Repr::Lazy(Arc::new(Lazy {
                thread_id,
                runs,
                shell,
                whole: OnceLock::new(),
                reading: std::sync::Mutex::new(()),
                source,
            })),
            Arc::new(AtomicU64::new(now_ms())),
        )
    }

    /// The whole projection, read from the database the first time when
    /// only the slim records are loaded.
    pub(crate) fn try_get(&self) -> anyhow::Result<&Value> {
        self.1.store(now_ms(), Ordering::Relaxed);
        let lazy = match &self.0 {
            Repr::Whole(projection) => return Ok(projection),
            Repr::Layered(layered) => return layered.whole(),
            Repr::Lazy(lazy) => lazy,
        };
        if let Some(projection) = lazy.whole.get() {
            return Ok(projection);
        }
        // Reading a long thread takes seconds of database reads and parsing.
        // On a runtime worker, hand its other tasks to another worker first,
        // or they (an HTTP accept, a health check) wait for the read.
        blocking(|| Self::read_once(lazy))?;
        Ok(lazy.whole.get().expect("just read"))
    }

    /// Reads `lazy` whole unless another caller just did.
    fn read_once(lazy: &Lazy) -> anyhow::Result<()> {
        let _reading = lazy.reading.lock().unwrap_or_else(|e| e.into_inner());
        if lazy.whole.get().is_some() {
            return Ok(());
        }
        crate::projection_eviction::note_read(&lazy.thread_id);
        let started = std::time::Instant::now();
        let projection = lazy.source.read(&lazy.thread_id)?.ok_or_else(|| {
            anyhow::anyhow!(
                "the shared orchestration database has no row for thread {}",
                lazy.thread_id
            )
        })?;
        #[cfg(test)]
        HYDRATIONS.with(|count| count.set(count.get() + 1));
        tracing::debug!(
            thread_id = %lazy.thread_id,
            elapsed_ms = started.elapsed().as_millis() as u64,
            "read a thread's projection from the shared orchestration database"
        );
        let _ = lazy.whole.set(Box::new(projection));
        Ok(())
    }

    /// The whole projection, read from the database for one use and not
    /// kept, when only the slim records are loaded; `None` when it is held in
    /// memory already (then read it with [`Stored::get`]).
    pub(crate) fn read_detached(&self) -> anyhow::Result<Option<Value>> {
        let Repr::Lazy(lazy) = &self.0 else {
            return Ok(None);
        };
        if lazy.whole.get().is_some() {
            return Ok(None);
        }
        lazy.source.read(&lazy.thread_id)?.map(Some).ok_or_else(|| {
            anyhow::anyhow!(
                "the shared orchestration database has no row for thread {}",
                lazy.thread_id
            )
        })
    }

    /// [`Stored::read_detached`] for a window of the thread (`Hydrate::read_window`).
    pub(crate) fn read_detached_window(
        &self,
        window: crate::thread_history::Window,
    ) -> anyhow::Result<Option<WindowRecords>> {
        let Repr::Lazy(lazy) = &self.0 else {
            return Ok(None);
        };
        if lazy.whole.get().is_some() {
            return Ok(None);
        }
        lazy.source
            .read_window(&lazy.thread_id, window)?
            .map(Some)
            .ok_or_else(|| {
                anyhow::anyhow!(
                    "the shared orchestration database has no row for thread {}",
                    lazy.thread_id
                )
            })
    }

    /// For a dry run: this projection after a commit planned from partial
    /// projections, `after` (`Partial::after`) being its records cut down to
    /// the change. The projection is not copied, as changing it in place
    /// would copy it while the store still holds it: what the next plan reads
    /// comes from [`Stored::parts`].
    pub(crate) fn layered(&self, after: &Value) -> Stored {
        let (base, mut layer) = match &self.0 {
            Repr::Layered(layered) => (layered.base.clone(), layered.layer.clone()),
            _ => (self.clone(), Value::Object(serde_json::Map::new())),
        };
        merge_layer(&mut layer, after);
        Stored(
            Repr::Layered(Arc::new(Layered {
                base,
                layer,
                whole: OnceLock::new(),
            })),
            Arc::new(AtomicU64::new(now_ms())),
        )
    }

    /// The projection as a base and, for a dry run's ([`Stored::layered`]),
    /// the layer over it, without making it whole.
    pub(crate) fn parts(&self) -> anyhow::Result<(&Value, Option<&Value>)> {
        match &self.0 {
            Repr::Layered(layered) => Ok((layered.base.try_get()?, Some(&layered.layer))),
            _ => Ok((self.try_get()?, None)),
        }
    }

    /// Whether the whole projection is still to be read from the database.
    pub(crate) fn needs_read(&self) -> bool {
        matches!(&self.0, Repr::Lazy(lazy) if lazy.whole.get().is_none())
    }

    /// The whole projection; see [`Stored::try_get`]. A database that fails
    /// to read here fails the caller: callers that change the thread read it
    /// first with `try_get` (`shared_store::hydrate_touched`).
    pub(crate) fn get(&self) -> &Value {
        match self.try_get() {
            Ok(projection) => projection,
            Err(error) => panic!("could not read a stored thread's projection: {error:#}"),
        }
    }

    /// Whether only the slim records are loaded.
    #[cfg(test)]
    pub(crate) fn is_partial(&self) -> bool {
        matches!(&self.0, Repr::Lazy(lazy) if lazy.whole.get().is_none())
    }

    /// The whole projection, to change in place: read first if only the slim
    /// records are loaded, and copied only if something else still holds it.
    pub(crate) fn make_mut(&mut self) -> &mut Value {
        if let Repr::Lazy(_) | Repr::Layered(_) = &self.0 {
            let whole = self.get().clone();
            self.0 = Repr::Whole(Arc::new(whole));
        }
        self.1.store(now_ms(), Ordering::Relaxed);
        match &mut self.0 {
            Repr::Whole(projection) => Arc::make_mut(projection),
            Repr::Lazy(_) | Repr::Layered(_) => unreachable!("made whole above"),
        }
    }

    /// The thread's runs, without reading the whole projection: the slim
    /// records hold every run, as the whole projection does.
    pub(crate) fn runs(&self) -> Value {
        match &self.0 {
            Repr::Lazy(lazy) => match lazy.whole.get() {
                Some(whole) => whole["runs"].clone(),
                None => serde_json::from_str(&lazy.runs).expect("runs kept as JSON"),
            },
            Repr::Whole(whole) => whole["runs"].clone(),
            Repr::Layered(layered) => match layered.layer.get("runs") {
                Some(runs) => runs.clone(),
                None => layered.base.runs(),
            },
        }
    }

    /// Whether the whole projection is held in memory.
    pub(crate) fn is_resident(&self) -> bool {
        match &self.0 {
            Repr::Whole(_) | Repr::Layered(_) => true,
            Repr::Lazy(lazy) => lazy.whole.get().is_some(),
        }
    }

    /// Milliseconds since the whole projection was last asked for.
    pub(crate) fn idle_ms(&self) -> u64 {
        now_ms().saturating_sub(self.1.load(Ordering::Relaxed))
    }

    /// Releases a whole projection read from the database, keeping the slim
    /// records it was read beside. Nothing else may hold this projection: a
    /// clone of it (a commit's scratch copy) keeps it.
    pub(crate) fn release_read(&mut self) -> bool {
        match &mut self.0 {
            Repr::Lazy(lazy) => Arc::get_mut(lazy).is_some_and(|lazy| lazy.whole.take().is_some()),
            Repr::Whole(_) | Repr::Layered(_) => false,
        }
    }

    /// The whole projection when it is in memory, without reading it and
    /// without counting as a use (the idle sweep's look must not keep the
    /// thread from going idle).
    pub(crate) fn peek(&self) -> Option<&Value> {
        match &self.0 {
            Repr::Whole(projection) => Some(projection),
            Repr::Layered(layered) => layered.whole().ok(),
            Repr::Lazy(lazy) => lazy.whole.get().map(|whole| &**whole),
        }
    }

    /// Whether `other` holds this very projection (one `Arc`): no commit has
    /// changed or replaced it since `other` was cloned from it, as changing a
    /// shared one copies it first.
    pub(crate) fn same(&self, other: &Stored) -> bool {
        match (&self.0, &other.0) {
            (Repr::Whole(a), Repr::Whole(b)) => Arc::ptr_eq(a, b),
            (Repr::Lazy(a), Repr::Lazy(b)) => Arc::ptr_eq(a, b),
            (Repr::Layered(a), Repr::Layered(b)) => Arc::ptr_eq(a, b),
            _ => false,
        }
    }

    /// Whether this is a projection a commit planned (not one read lazily).
    pub(crate) fn is_planned(&self) -> bool {
        matches!(self.0, Repr::Whole(_) | Repr::Layered(_))
    }

    /// While only the slim records are loaded: the shell row they give
    /// (`Thread::shell`).
    pub(crate) fn slim_shell(&self) -> Option<Value> {
        match &self.0 {
            Repr::Lazy(lazy) if lazy.whole.get().is_none() => {
                Some(serde_json::from_str(&lazy.shell).expect("shell row kept as JSON"))
            }
            _ => None,
        }
    }
}

/// The slim records a shell row is worked out from (`Stored::lazy`).
pub(crate) struct SlimView<'a> {
    pub projection: &'a Value,
    pub message_ordinals: &'a HashMap<String, i64>,
    pub unloaded_items: &'a [(Option<String>, u64)],
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The idle sweep releases a planned projection only while it is the one
    /// it compared: a commit since then changes it in place, which copies a
    /// projection the sweep still holds.
    #[test]
    fn a_commit_makes_a_held_projection_another_one() {
        let mut stored = Stored::whole(serde_json::json!({"thread": {"id": "t"}, "nodes": []}));
        let held = stored.clone();
        assert!(stored.same(&held));
        stored.make_mut()["nodes"] = serde_json::json!([{"id": "n"}]);
        assert!(!stored.same(&held));
        assert_eq!(held.get()["nodes"], serde_json::json!([]));
    }

    /// The sweep's look at a projection is no use of it.
    #[test]
    fn peeking_is_no_use() {
        let stored = Stored::whole(serde_json::json!({"thread": {"id": "t"}}));
        stored.1.store(0, Ordering::Relaxed);
        assert!(stored.clone().peek().is_some());
        assert_eq!(stored.1.load(Ordering::Relaxed), 0);
    }
    use std::sync::atomic::AtomicUsize;

    /// A slow database: counts its reads, each taking a while.
    struct Slow(AtomicUsize);
    impl Hydrate for Slow {
        fn read(&self, thread_id: &str) -> anyhow::Result<Option<Value>> {
            self.0.fetch_add(1, Ordering::SeqCst);
            std::thread::sleep(std::time::Duration::from_millis(200));
            Ok(Some(serde_json::json!({"thread": {"id": thread_id}})))
        }
        fn read_both(&self, _: &str) -> anyhow::Result<Option<(Value, Slim)>> {
            Ok(None)
        }
    }

    #[test]
    fn callers_that_need_a_thread_at_once_share_one_read() {
        let source = Arc::new(Slow(AtomicUsize::new(0)));
        let stored = Stored::lazy("t".into(), Slim::default(), source.clone());
        std::thread::scope(|scope| {
            for _ in 0..8 {
                let stored = stored.clone();
                scope.spawn(move || assert_eq!(stored.get()["thread"]["id"], "t"));
            }
        });
        assert_eq!(source.0.load(Ordering::SeqCst), 1);
        assert!(!stored.needs_read());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_read_on_a_worker_leaves_the_runtime_answering() {
        let source = Arc::new(Slow(AtomicUsize::new(0)));
        let stored = Stored::lazy("t".into(), Slim::default(), source);
        // Many reads of a slow thread at once, on the runtime's two workers...
        let reads: Vec<_> = (0..6)
            .map(|_| {
                let stored = stored.clone();
                tokio::spawn(async move {
                    let _ = stored.get();
                })
            })
            .collect();
        // ...and a task that only needs a worker still runs at once.
        let started = std::time::Instant::now();
        tokio::spawn(async {}).await.unwrap();
        assert!(started.elapsed() < std::time::Duration::from_millis(150));
        for read in reads {
            read.await.unwrap();
        }
    }
}
