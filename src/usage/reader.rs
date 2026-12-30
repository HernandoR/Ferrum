//! Find transcripts and read their usage records, resuming a grown file after
//! the last line it parsed (`usage/usageTranscriptReader.ts`).
use super::codex::CodexState;
use super::record::{Interner, Provider, UsageRecord};
use super::{claude, codex, copilot, project::project};
use std::{
    borrow::Cow,
    fs::File,
    io::{BufRead, BufReader, Read, Seek, SeekFrom},
    path::{Path, PathBuf},
    sync::atomic::{AtomicUsize, Ordering},
    time::SystemTime,
};

const GUARD_LENGTH: u64 = 64;
const READ_CHUNK_BYTES: usize = 256 * 1024;

/// The parser state a line leaves behind; Claude lines stand alone.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum ScanState {
    Claude,
    Codex(Box<CodexState>),
    Copilot,
}

impl ScanState {
    pub(crate) fn initial(provider: Provider) -> Self {
        match provider {
            Provider::Claude => Self::Claude,
            Provider::Codex => Self::Codex(Box::default()),
            Provider::Copilot => Self::Copilot,
        }
    }

    /// Timestamps of malformed or inconsistent usage records, including skipped ones.
    pub(crate) fn malformed_records(&self) -> &[i64] {
        match self {
            Self::Claude | Self::Copilot => &[],
            Self::Codex(state) => state.malformed_records(),
        }
    }

    fn parse_line(&mut self, line: &[u8], strings: &mut Interner, out: &mut Vec<UsageRecord>) {
        let markers = match self {
            Self::Claude => claude::MARKERS,
            Self::Codex(_) => codex::MARKERS,
            Self::Copilot => copilot::MARKERS,
        };
        // ASCII markers cannot false-match inside a UTF-8 sequence.
        if !markers
            .iter()
            .any(|marker| memchr::memmem::find(line, marker).is_some())
        {
            return;
        }
        let line = line.strip_suffix(b"\r").unwrap_or(line);
        let text = match std::str::from_utf8(line) {
            Ok(text) => Cow::Borrowed(text),
            Err(_) => String::from_utf8_lossy(line),
        };
        match self {
            Self::Claude => {
                if let Some(parsed) = project(&text, &claude::SELECT) {
                    claude::parse(&parsed, strings, out);
                }
            }
            Self::Copilot => {
                if let Some(parsed) = project(&text, &copilot::SELECT) {
                    copilot::parse(&parsed, strings, out);
                }
            }
            Self::Codex(state) => {
                if let Some(parsed) = project(&text, &codex::SELECT) {
                    codex::parse(&parsed, state, strings, out);
                }
            }
        }
    }
}

/// Resume only if the same file's bytes before `resume_offset` still hash to
/// the guard; a rewritten file would corrupt totals.
#[derive(Clone, Debug)]
pub(crate) struct ParsePosition {
    /// Device and inode, so a file renamed over the path never resumes on a matching guard.
    file_id: String,
    resume_offset: u64,
    guard_length: u64,
    guard_hash: u32,
    state: ScanState,
}

#[derive(Debug)]
pub(crate) struct ParseResult {
    pub records: Vec<UsageRecord>,
    /// An unterminated last line stays outside `records` and the position, so the next read rereads it.
    pub tail_records: Vec<UsageRecord>,
    pub malformed_records: Vec<i64>,
    pub position: ParsePosition,
    pub resumed: bool,
}

#[derive(Clone, Debug)]
pub(crate) struct TranscriptFile {
    pub path: PathBuf,
    pub size: u64,
    pub mtime: SystemTime,
    pub mtime_ms: i64,
}

pub(crate) struct Listing {
    pub files: Vec<TranscriptFile>,
    pub failed_paths: usize,
}

fn fnv1a(bytes: &[u8]) -> u32 {
    bytes.iter().fold(0x811c_9dc5u32, |hash, &byte| {
        (hash ^ u32::from(byte)).wrapping_mul(0x0100_0193)
    })
}

pub(crate) fn mtime_ms(mtime: SystemTime) -> i64 {
    match mtime.duration_since(SystemTime::UNIX_EPOCH) {
        Ok(after) => after.as_millis() as i64,
        Err(before) => -(before.duration().as_millis() as i64),
    }
}

#[cfg(unix)]
pub(crate) fn file_id(metadata: &std::fs::Metadata) -> String {
    use std::os::unix::fs::MetadataExt;
    format!("{}:{}", metadata.dev(), metadata.ino())
}

#[cfg(not(unix))]
pub(crate) fn file_id(_metadata: &std::fs::Metadata) -> String {
    String::new()
}

/// Runs `f` over `items` on up to `threads` threads, keeping the input order.
pub(crate) fn parallel_map<T: Sync, R: Send>(
    items: &[T],
    threads: usize,
    f: impl Fn(&T) -> R + Sync,
) -> Vec<R> {
    let threads = threads.min(items.len()).max(1);
    if threads == 1 {
        return items.iter().map(f).collect();
    }
    let next = AtomicUsize::new(0);
    let mut results: Vec<(usize, R)> = std::thread::scope(|scope| {
        let workers: Vec<_> = (0..threads)
            .map(|_| {
                scope.spawn(|| {
                    let mut done = Vec::new();
                    loop {
                        let index = next.fetch_add(1, Ordering::Relaxed);
                        let Some(item) = items.get(index) else {
                            break done;
                        };
                        done.push((index, f(item)));
                    }
                })
            })
            .collect();
        workers
            .into_iter()
            .flat_map(|worker| worker.join().unwrap_or_default())
            .collect()
    });
    results.sort_by_key(|(index, _)| *index);
    results.into_iter().map(|(_, result)| result).collect()
}

fn is_transcript(name: &str) -> bool {
    name.ends_with(".jsonl") || name.ends_with(".jsonl.zst")
}

/// Transcripts below `root` written at or after `since_ms`, in walk order (names
/// sorted), so the first copy of shared usage is the same on every scan.
pub(crate) fn list_transcript_files(root: &Path, since_ms: i64) -> Listing {
    let mut failed_paths = 0;
    let mut candidates = Vec::new();
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(&dir) else {
            failed_paths += 1;
            continue;
        };
        let mut children = Vec::new();
        for entry in entries {
            let Ok(entry) = entry else {
                failed_paths += 1;
                continue;
            };
            let Ok(kind) = entry.file_type() else {
                failed_paths += 1;
                continue;
            };
            let name = entry.file_name();
            if kind.is_dir() {
                children.push((name, true));
            } else if is_transcript(&name.to_string_lossy()) {
                children.push((name, false));
            }
        }
        children.sort();
        let mut subdirs = Vec::new();
        for (name, is_dir) in children {
            if is_dir {
                subdirs.push(dir.join(name));
            } else {
                candidates.push(dir.join(name));
            }
        }
        stack.extend(subdirs.into_iter().rev());
    }
    // stat follows symlinks, and only regular files are opened: a FIFO could block forever.
    let stats = parallel_map(&candidates, 16, |path| match std::fs::metadata(path) {
        Ok(metadata) => Ok(metadata),
        Err(error) => Err(error.kind() == std::io::ErrorKind::NotFound),
    });
    let mut files = Vec::new();
    for (path, stat) in candidates.into_iter().zip(stats) {
        match stat {
            Ok(metadata) if metadata.is_file() => {
                let Ok(mtime) = metadata.modified() else {
                    failed_paths += 1;
                    continue;
                };
                let mtime_ms = mtime_ms(mtime);
                if mtime_ms >= since_ms {
                    files.push(TranscriptFile {
                        path,
                        size: metadata.len(),
                        mtime,
                        mtime_ms,
                    });
                }
            }
            Ok(_) | Err(true) => {}
            Err(false) => failed_paths += 1,
        }
    }
    Listing {
        files,
        failed_paths,
    }
}

type ZstdDecoder<R> = ruzstd::decoding::StreamingDecoder<R, ruzstd::decoding::FrameDecoder>;

/// Reads every zstd frame of a compressed rollout in turn.
struct ZstdFrames<R: BufRead>(Option<ZstdDecoder<R>>);

impl<R: BufRead> Read for ZstdFrames<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        loop {
            let Some(decoder) = self.0.as_mut() else {
                return Ok(0);
            };
            let read = decoder.read(buf)?;
            if read > 0 || buf.is_empty() {
                return Ok(read);
            }
            let Some((mut source, frame)) = self.0.take().map(ZstdDecoder::into_parts) else {
                return Ok(0);
            };
            if source.fill_buf()?.is_empty() {
                return Ok(0);
            }
            self.0 = Some(
                ZstdDecoder::new_with_decoder(source, frame)
                    .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?,
            );
        }
    }
}

fn guard_hash(file: &mut File, end: u64, length: u64) -> std::io::Result<u32> {
    let mut window = vec![0; length as usize];
    file.seek(SeekFrom::Start(end - length))?;
    file.read_exact(&mut window)?;
    Ok(fnv1a(&window))
}

/// `None` on a read failure; caching it as empty would hide usage until the file changes.
pub(crate) fn read_transcript_records(
    path: &Path,
    provider: Provider,
    resume_from: Option<&ParsePosition>,
) -> Option<ParseResult> {
    let compressed = path.to_string_lossy().ends_with(".jsonl.zst");
    let mut file = File::open(path).ok()?;
    let file_id = file_id(&file.metadata().ok()?);
    let mut state = ScanState::initial(provider);
    let mut start = 0;
    let mut resumed = false;
    if let Some(position) = resume_from {
        if !compressed
            && position.file_id == file_id
            && position.resume_offset > 0
            && (1..=GUARD_LENGTH).contains(&position.guard_length)
            && position.resume_offset >= position.guard_length
            && guard_hash(&mut file, position.resume_offset, position.guard_length).ok()
                == Some(position.guard_hash)
        {
            state = position.state.clone();
            start = position.resume_offset;
            resumed = true;
        }
    }
    file.seek(SeekFrom::Start(start)).ok()?;

    let mut strings = Interner::default();
    let mut records = Vec::new();
    let mut resume_offset = start;
    let mut line = Vec::new();
    let mut reader: Box<dyn BufRead> = if compressed {
        let source = BufReader::with_capacity(READ_CHUNK_BYTES, file.try_clone().ok()?);
        let decoder = ZstdDecoder::new(source).ok()?;
        Box::new(BufReader::with_capacity(
            READ_CHUNK_BYTES,
            ZstdFrames(Some(decoder)),
        ))
    } else {
        Box::new(BufReader::with_capacity(
            READ_CHUNK_BYTES,
            file.try_clone().ok()?,
        ))
    };
    loop {
        line.clear();
        let read = reader.read_until(b'\n', &mut line).ok()?;
        if read == 0 || line.last() != Some(&b'\n') {
            break;
        }
        resume_offset += read as u64;
        state.parse_line(&line[..line.len() - 1], &mut strings, &mut records);
    }
    drop(reader);

    // Parse an unfinished tail against a copy, so the next read replays it from resume_offset.
    let mut tail_state = state.clone();
    let mut tail_records = Vec::new();
    if !line.is_empty() {
        tail_state.parse_line(&line, &mut strings, &mut tail_records);
    }
    let (resume_offset, guard_length, guard) = if compressed {
        (0, 0, 0)
    } else {
        let length = GUARD_LENGTH.min(resume_offset);
        let guard = if length > 0 {
            guard_hash(&mut file, resume_offset, length).ok()?
        } else {
            0
        };
        (resume_offset, length, guard)
    };
    Some(ParseResult {
        records,
        tail_records,
        malformed_records: tail_state.malformed_records().to_vec(),
        position: ParsePosition {
            file_id,
            resume_offset,
            guard_length,
            guard_hash: guard,
            state,
        },
        resumed,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::io::Write;

    fn claude_line(id: u32, output_tokens: u32) -> String {
        format!(
            "{}\n",
            json!({"type":"assistant","timestamp":"2026-08-01T10:00:00Z","requestId":format!("req_{id}"),
                "sessionId":"session-1","message":{"id":format!("msg_{id}"),"model":"claude-fable-5",
                "usage":{"input_tokens":10,"output_tokens":output_tokens}}})
        )
    }

    fn codex_meta() -> String {
        format!(
            "{}\n",
            json!({"type":"session_meta","timestamp":"2026-08-01T10:00:00Z",
                "payload":{"type":"session_meta","id":"codex-session-1"}})
        )
    }

    fn codex_model(model: &str) -> String {
        format!(
            "{}\n",
            json!({"type":"turn_context","timestamp":"2026-08-01T10:00:01Z",
                "payload":{"type":"turn_context","model":model}})
        )
    }

    fn codex_usage(output_tokens: u32, second: u32) -> String {
        format!(
            "{}\n",
            json!({"type":"event_msg","timestamp":format!("2026-08-01T10:00:{second:02}Z"),
                "payload":{"type":"token_count","info":{"last_token_usage":
                    {"input_tokens":100,"output_tokens":output_tokens}}}})
        )
    }

    fn append(path: &Path, text: &str) {
        std::fs::OpenOptions::new()
            .append(true)
            .create(true)
            .open(path)
            .unwrap()
            .write_all(text.as_bytes())
            .unwrap();
    }

    fn outputs(records: &[UsageRecord]) -> Vec<u64> {
        records.iter().map(|r| r.totals.output).collect()
    }

    #[test]
    fn parses_only_appended_lines_when_resuming_a_grown_file() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("claude.jsonl");
        append(&path, &(claude_line(1, 5) + &claude_line(2, 7)));
        let first = read_transcript_records(&path, Provider::Claude, None).unwrap();
        assert_eq!(outputs(&first.records), [5, 7]);
        assert!(!first.resumed);

        append(&path, &claude_line(3, 11));
        let second =
            read_transcript_records(&path, Provider::Claude, Some(&first.position)).unwrap();
        assert!(second.resumed);
        assert_eq!(outputs(&second.records), [11]);

        let full = read_transcript_records(&path, Provider::Claude, None).unwrap();
        let mut joined = first.records.clone();
        joined.extend(second.records);
        assert_eq!(joined, full.records);
    }

    #[test]
    fn carries_the_codex_state_across_the_resume_point() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("rollout.jsonl");
        append(&path, &(codex_meta() + &codex_model("gpt-5.2-codex")));
        let first = read_transcript_records(&path, Provider::Codex, None).unwrap();
        assert!(first.records.is_empty());

        // Codex duplicates token_count at stream boundaries, including after resume points.
        append(&path, &codex_usage(9, 5));
        let second =
            read_transcript_records(&path, Provider::Codex, Some(&first.position)).unwrap();
        assert!(second.resumed);
        assert_eq!(&*second.records[0].session_id, "codex-session-1");
        append(&path, &(codex_usage(9, 5) + &codex_usage(21, 8)));
        let third =
            read_transcript_records(&path, Provider::Codex, Some(&second.position)).unwrap();
        assert!(third.resumed);
        assert_eq!(outputs(&third.records), [21]);
    }

    #[test]
    fn defers_an_unterminated_last_line_until_it_ends() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("claude.jsonl");
        append(&path, &(claude_line(1, 5) + claude_line(2, 7).trim_end()));
        let first = read_transcript_records(&path, Provider::Claude, None).unwrap();
        assert_eq!(outputs(&first.records), [5]);
        assert_eq!(outputs(&first.tail_records), [7]);

        append(&path, &format!("\n{}", claude_line(3, 11)));
        let second =
            read_transcript_records(&path, Provider::Claude, Some(&first.position)).unwrap();
        assert!(second.resumed);
        assert_eq!(outputs(&second.records), [7, 11]);
        assert!(second.tail_records.is_empty());
    }

    #[test]
    fn rereads_from_the_start_when_the_guard_bytes_change() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("claude.jsonl");
        append(&path, &claude_line(1, 5));
        let first = read_transcript_records(&path, Provider::Claude, None).unwrap();
        std::fs::write(&path, claude_line(4, 13) + &claude_line(5, 17)).unwrap();
        let second =
            read_transcript_records(&path, Provider::Claude, Some(&first.position)).unwrap();
        assert!(!second.resumed);
        assert_eq!(outputs(&second.records), [13, 17]);
    }

    #[test]
    fn reads_a_line_longer_than_one_read_chunk() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("claude.jsonl");
        let big = json!({"type":"assistant","timestamp":"2026-08-01T10:00:00Z",
            "message":{"model":"claude-fable-5","content":"x".repeat(READ_CHUNK_BYTES * 3),
            "usage":{"output_tokens":3}}});
        append(&path, &format!("{big}\n"));
        let read = read_transcript_records(&path, Provider::Claude, None).unwrap();
        assert_eq!(outputs(&read.records), [3]);
    }

    #[test]
    fn lists_nested_plain_and_compressed_transcripts_in_the_window() {
        let dir = tempfile::tempdir().unwrap();
        let nested = dir.path().join("b").join("nested");
        std::fs::create_dir_all(&nested).unwrap();
        std::fs::write(dir.path().join("a.jsonl"), "").unwrap();
        std::fs::write(nested.join("c.jsonl.zst"), "").unwrap();
        std::fs::write(nested.join("notes.txt"), "").unwrap();
        let listing = list_transcript_files(dir.path(), 0);
        let names: Vec<_> = listing
            .files
            .iter()
            .map(|f| f.path.strip_prefix(dir.path()).unwrap().to_owned())
            .collect();
        assert_eq!(
            names,
            [
                PathBuf::from("a.jsonl"),
                PathBuf::from("b/nested/c.jsonl.zst")
            ]
        );
        assert_eq!(listing.failed_paths, 0);
        assert!(list_transcript_files(dir.path(), i64::MAX).files.is_empty());
    }
}
