//! Codex accepts local audio by path. Validate the container before letting
//! the CLI infer its MIME type from the extension. An unrecognized file is
//! still listed in the prompt as an ordinary attachment.
use serde_json::Value;
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::path::Path;

pub(super) const BUDGET: u64 = 50 * 1024 * 1024;

pub(super) fn audio_size(attachment: &Value) -> Option<u64> {
    if attachment["type"] != "file" {
        return None;
    }
    let extension = Path::new(attachment["name"].as_str()?)
        .extension()?
        .to_str()?
        .to_ascii_lowercase();
    let limit = match extension.as_str() {
        "wav" | "mp3" | "ogg" => 2048,
        "webm" => 65536,
        "m4a" => 0,
        _ => return None,
    };
    let mut file = File::open(attachment["path"].as_str()?).ok()?;
    let size = file.metadata().ok()?.len();
    if extension == "m4a" {
        return audio_mp4(&mut file, size).then_some(size);
    }
    let mut bytes = Vec::new();
    file.by_ref().take(limit).read_to_end(&mut bytes).ok()?;
    if bytes.len() < 12 {
        return None;
    }
    let valid = match extension.as_str() {
        "wav" => {
            let length = u32::from_le_bytes(bytes[4..8].try_into().ok()?);
            size > 44
                && bytes.starts_with(b"RIFF")
                && &bytes[8..12] == b"WAVE"
                && (length == u32::MAX || u64::from(length) + 8 <= size)
        }
        "mp3" => {
            if bytes.starts_with(b"ID3") {
                let tag = bytes[6..10]
                    .iter()
                    .fold(0u64, |n, b| (n << 7) | u64::from(*b));
                let footer = if bytes[3] == 4 && bytes[5] & 16 != 0 {
                    10
                } else {
                    0
                };
                file.seek(SeekFrom::Start(10 + tag + footer)).ok()?;
                bytes.clear();
                file.take(2048).read_to_end(&mut bytes).ok()?;
            }
            crate::voice::synthesis::mp3_frame_at(&bytes, 0.0).is_some_and(|f| f.offset == 0)
        }
        "ogg" => audio_ogg(&bytes).unwrap_or(false),
        "webm" => audio_webm(&bytes).unwrap_or(false),
        _ => false,
    };
    valid.then_some(size)
}

fn audio_ogg(bytes: &[u8]) -> Option<bool> {
    if !bytes.starts_with(b"OggS\0\x02") || *bytes.get(26)? == 0 || *bytes.get(27)? < 8 {
        return None;
    }
    let start = 27 + usize::from(bytes[26]);
    let length: usize = bytes.get(27..start)?.iter().map(|b| usize::from(*b)).sum();
    let end = start + length;
    let next = bytes.get(end..end + 27)?;
    let packet = bytes.get(start..start + 8)?;
    Some(
        next.starts_with(b"OggS")
            && next[5] & 2 == 0
            && [
                b"OpusHead".as_slice(),
                b"\x01vorbis",
                b"\x7fFLAC",
                b"Speex   ",
            ]
            .iter()
            .any(|sig| packet.starts_with(sig)),
    )
}

// Skip media payloads by box length. A movie may follow a very large mdat.
fn audio_mp4(file: &mut File, size: u64) -> bool {
    let mut pos = 0;
    let mut movie_end = None;
    let mut audio = false;
    for _ in 0..48 {
        let end = movie_end.unwrap_or(size);
        if pos == end {
            break;
        }
        let mut header = [0; 8];
        if file.seek(SeekFrom::Start(pos)).is_err() || file.read_exact(&mut header).is_err() {
            return false;
        }
        let len = u64::from(u32::from_be_bytes(header[..4].try_into().unwrap()));
        let kind = &header[4..];
        if len < 8 || len > end.saturating_sub(pos) || (pos == 0 && kind != b"ftyp") {
            return false;
        }
        match kind {
            b"moov" => {
                if movie_end.replace(pos + len).is_some() {
                    return false;
                }
                pos += 8;
            }
            b"trak" | b"mdia" => pos += 8,
            b"hdlr" if movie_end.is_some() => {
                let mut fields = [0; 12];
                if len < 20 || file.read_exact(&mut fields).is_err() || &fields[8..] == b"vide" {
                    return false;
                }
                audio |= &fields[8..] == b"soun";
                pos += len;
            }
            _ => pos += len,
        }
    }
    audio && movie_end == Some(pos)
}

fn number(bytes: &[u8]) -> u64 {
    bytes.iter().fold(0, |n, b| (n << 8) | u64::from(*b))
}

// EBML element ID, payload offset, exclusive end. Streaming segments can
// have unknown size. No nested element may exceed the bounded read.
fn element(bytes: &[u8], pos: usize) -> Option<(u64, usize, usize)> {
    let id_width = bytes.get(pos)?.leading_zeros() as usize + 1;
    if id_width > 4 {
        return None;
    }
    let size_at = pos + id_width;
    let width = bytes.get(size_at)?.leading_zeros() as usize + 1;
    if width > 8 {
        return None;
    }
    let start = size_at + width;
    let mask = (1u64 << (7 * width)) - 1;
    let size = number(bytes.get(size_at..start)?) & mask;
    let end = if size == mask {
        usize::MAX
    } else {
        start.checked_add(usize::try_from(size).ok()?)?
    };
    Some((number(&bytes[pos..size_at]), start, end))
}

fn audio_webm(bytes: &[u8]) -> Option<bool> {
    let (0x1a45dfa3, start, end) = element(bytes, 0)? else {
        return None;
    };
    if !bytes.get(start..end)?.windows(4).any(|w| w == b"webm") {
        return None;
    }
    let (0x18538067, mut pos, limit) = element(bytes, end)? else {
        return None;
    };
    while pos < limit {
        let (id, mut field, end) = element(bytes, pos)?;
        if end > limit || end > bytes.len() {
            return None;
        }
        pos = end;
        if id != 0x1654ae6b {
            continue;
        }
        let mut audio = false;
        while field < end {
            let (kind, start, stop) = element(bytes, field)?;
            if stop > end {
                return None;
            }
            field = if kind == 0xae { start } else { stop };
            if kind == 0x83 {
                if !(1..=4).contains(&(stop - start)) || number(&bytes[start..stop]) != 2 {
                    return None;
                }
                audio = true;
            }
        }
        return Some(audio);
    }
    None
}
