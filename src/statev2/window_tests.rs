//! A window read (`read::thread_window`) chooses a thread's window in the database and reads only
//! that window's turn items, and only the nodes they can name. These tests check that the answers
//! built from it equal those built from the whole thread: `orchestration.getThreadProjection`'s
//! and a bounded snapshot's.
use super::lazy_tests::seeded_wide;
use super::*;
use crate::thread_history::Window;
use serde_json::{json, Value};

/// What `window` answers from the whole thread's records (`statev2::read` shape).
fn whole_answer(thread_id: &str, records: Value, window: Window) -> Value {
    let items = records["turnItems"].as_array().cloned().unwrap_or_default();
    let projection = crate::thread_projection::wire_projection_of(thread_id, records);
    match window {
        Window::Read => crate::thread_history::bounded_read(&projection, 7, &items),
        Window::Snapshot | Window::Deferred => {
            let (bounded, cursor, more) = crate::thread_history::bounded_snapshot(
                &projection,
                7,
                &items,
                window == Window::Deferred,
            );
            json!([bounded, cursor, more])
        }
    }
}

/// What `window` answers from a window read, and how many turn items it read.
fn window_answer(conn: &Connection, thread_id: &str, window: Window) -> (Value, usize) {
    let records = read::thread_window(conn, thread_id, window)
        .unwrap()
        .unwrap();
    let read = records.projection["turnItems"].as_array().unwrap().len() + records.cards.len();
    let projection = crate::thread_projection::wire_window_of(thread_id, records);
    let answer = match window {
        Window::Read => crate::thread_history::bounded_read_of_window(&projection, 7),
        Window::Snapshot | Window::Deferred => {
            let (bounded, cursor, more) =
                crate::thread_history::bounded_snapshot_of_window(&projection, 7);
            json!([bounded, cursor, more])
        }
    };
    (answer, read)
}

#[test]
fn a_window_read_answers_as_a_whole_read() {
    // Every case of the synthetic threads, each grown past a window.
    let (_home, conn) = seeded_wide(24, 700, 16);
    let mut checked = 0;
    for id in read::thread_ids(&conn).unwrap() {
        let whole = read::thread_projection(&conn, &id).unwrap().unwrap();
        let items = whole["turnItems"].as_array().unwrap().len();
        assert!(items > 700, "{id}");
        for window in [Window::Read, Window::Snapshot, Window::Deferred] {
            let (answer, read) = window_answer(&conn, &id, window);
            assert_eq!(
                answer,
                whole_answer(&id, whole.clone(), window),
                "{id} {window:?}"
            );
            // Only the window's rows were read.
            assert!(read <= 502 + 2, "{id} {window:?}: {read} of {items}");
        }
        checked += 1;
    }
    assert_eq!(checked, 24);
}

#[test]
fn a_deferred_window_folds_a_long_finished_run_into_its_first_row() {
    let (_home, conn) = seeded_wide(12, 700, 16);
    let mut folded = 0;
    for id in read::thread_ids(&conn).unwrap() {
        let (answer, _) = window_answer(&conn, &id, Window::Deferred);
        let rows = answer[0]["visibleTurnItems"].as_array().unwrap();
        for row in rows {
            let work = &row["item"]["deferredWork"];
            if work.is_object() {
                folded += 1;
                assert!(work["itemCount"].as_u64().unwrap() > 150, "{work}");
                assert!(
                    crate::thread_history::decode_cursor(work["cursor"].as_str().unwrap())
                        .unwrap()
                        .inclusive
                );
            }
        }
    }
    assert!(folded > 0, "some synthetic thread folds its work");
}

#[test]
fn a_window_read_of_a_missing_thread_is_none() {
    let (_home, conn) = seeded_wide(1, 1, 1);
    for window in [Window::Read, Window::Snapshot, Window::Deferred] {
        assert!(read::thread_window(&conn, "thread:missing", window)
            .unwrap()
            .is_none());
    }
}

/// The same on a real database, whose state directory `T3CODE_LAZY_PARITY_DIR` names: every
/// thread's answers from a window read equal those from a whole read. Prints only counts and
/// times.
#[test]
#[ignore]
fn a_window_read_answers_as_a_whole_read_on_a_real_database() {
    let Ok(dir) = std::env::var("T3CODE_LAZY_PARITY_DIR") else {
        return;
    };
    let conn = open(std::path::Path::new(&dir)).unwrap();
    let (mut whole_time, mut window_time) = (std::time::Duration::ZERO, std::time::Duration::ZERO);
    let (mut checked, mut differing) = (0, Vec::new());
    let mut slowest = (std::time::Duration::ZERO, std::time::Duration::ZERO, 0usize);
    for id in read::thread_ids(&conn).unwrap() {
        let started = std::time::Instant::now();
        let Some(whole) = read::thread_projection(&conn, &id).unwrap() else {
            continue;
        };
        let whole_read = started.elapsed();
        for window in [Window::Read, Window::Snapshot, Window::Deferred] {
            let started = std::time::Instant::now();
            let (answer, _) = window_answer(&conn, &id, window);
            let window_read = started.elapsed();
            window_time += window_read;
            whole_time += whole_read;
            if window_read > slowest.1 {
                slowest = (
                    whole_read,
                    window_read,
                    whole["turnItems"].as_array().map_or(0, Vec::len),
                );
            }
            if answer != whole_answer(&id, whole.clone(), window) {
                differing.push(format!("{checked} {window:?}"));
            }
        }
        checked += 1;
    }
    eprintln!(
        "checked {checked} threads; whole reads {whole_time:?}, window reads and answers \
         {window_time:?}; slowest window {:?} ({} turn items, {:?} whole); differing: {differing:?}",
        slowest.1, slowest.2, slowest.0
    );
    assert!(differing.is_empty(), "{differing:?}");
}

#[test]
fn a_gap_prompt_must_belong_to_the_run_in_the_window() {
    let (_home, conn) = seeded_wide(1, 510, 16);
    let id = "thread:0";
    let snapshot = || {
        let records = read::thread_window(&conn, id, Window::Snapshot)
            .unwrap()
            .unwrap();
        let window = crate::thread_projection::wire_window_of(id, records);
        crate::thread_history::snapshot_with_gap(&window, true, 7, &[], false)
    };
    // seeded_wide reuses a command from the first run after the last prompt.
    assert!(snapshot().3.is_none());
    let run = "run:thread:0:ordinal:3";
    conn.execute(
        "UPDATE orchestration_v2_projection_turn_items
        SET run_id=?1, payload_json=json_set(payload_json,'$.runId',?1)
        WHERE turn_item_id LIKE 'item:wide:0:%'",
        [run],
    )
    .unwrap();
    let answer = snapshot();
    assert!(answer.3.is_some());
    assert!(answer.2 && answer.1.is_some());
    let whole = read::thread_projection(&conn, id).unwrap().unwrap();
    let items = whole["turnItems"].as_array().unwrap().clone();
    let full = crate::thread_projection::wire_projection_of(id, whole);
    assert_eq!(
        answer,
        crate::thread_history::snapshot_with_gap(&full, false, 7, &items, false)
    );
}
