//! The uncompressed No project handoff format shared with HandoffScratch.ts.
//! Only regular files and directories are carried. Extraction always starts in
//! a fresh, private directory owned by this import.
use super::{native::MAX_HANDOFF_BUNDLE_BYTES, ThreadHandoffError};
use ignore::gitignore::{Gitignore, GitignoreBuilder};
use std::collections::HashSet;
use std::fs::{self, File};
use std::io::{self, Read};
use std::path::{Path, PathBuf};
use tar::{Builder, EntryType, Header};

const MAX_ENTRIES: usize = 10_000;
const TOO_LARGE: &str = "The No project folder exceeds the move limit of 50 MiB or 10,000 entries.";
const UNSUPPORTED: &str = "A No project move cannot include links or special files.";
pub(super) const INVALID: &str = "The No project folder could not be unpacked safely.";
const COLLISION: &str = "The destination cannot preserve all file names in this folder. Check for names that differ only by case.";

fn refused(message: impl Into<String>) -> ThreadHandoffError {
    ThreadHandoffError::new("refused", message)
}
fn unreadable(_: impl std::fmt::Display) -> ThreadHandoffError {
    ThreadHandoffError::new("failed", "Could not read the No project folder.")
}

fn valid_name(name: &str) -> bool {
    if matches!(name, "" | "." | "..")
        || name.eq_ignore_ascii_case(".git")
        || name.contains(['\\', ':', '\0'])
    {
        return false;
    }
    #[cfg(windows)]
    {
        let device = name
            .split('.')
            .next()
            .unwrap_or_default()
            .trim_end()
            .to_ascii_uppercase();
        if name.ends_with([' ', '.'])
            || matches!(device.as_str(), "CON" | "PRN" | "AUX" | "NUL")
            || device.len() == 4
                && (device.starts_with("COM") || device.starts_with("LPT"))
                && device.as_bytes()[3].is_ascii_digit()
        {
            return false;
        }
    }
    true
}

fn is_link(metadata: &fs::Metadata) -> bool {
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        // Includes junctions and other reparse points.
        metadata.file_attributes() & 0x400 != 0
    }
    #[cfg(not(windows))]
    metadata.file_type().is_symlink()
}

// Open the file relative to the trusted root and reject directory or leaf
// replacements between walking the tree and reading its contents.
#[cfg(unix)]
fn open_source(root: &Path, relative: &Path) -> io::Result<File> {
    use rustix::fs::{open, openat, Mode, OFlags};
    use std::os::unix::fs::MetadataExt;
    let flags = OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NOFOLLOW | OFlags::NONBLOCK;
    let mut fd = open(root, flags | OFlags::DIRECTORY, Mode::empty())?;
    let mut parts = relative.iter().peekable();
    while let Some(name) = parts.next() {
        let options = if parts.peek().is_some() {
            flags | OFlags::DIRECTORY
        } else {
            flags
        };
        fd = openat(&fd, name, options, Mode::empty())?;
    }
    let file = File::from(fd);
    let meta = file.metadata()?;
    if !meta.is_file() || meta.nlink() != 1 {
        return Err(io::Error::other(UNSUPPORTED));
    }
    Ok(file)
}

#[cfg(not(unix))]
fn open_source(root: &Path, relative: &Path) -> io::Result<File> {
    let path = root.join(relative);
    if path.canonicalize()? != path {
        return Err(io::Error::other(UNSUPPORTED));
    }
    let file = File::open(path)?;
    let meta = file.metadata()?;
    if !meta.is_file() || is_link(&meta) {
        return Err(io::Error::other(UNSUPPORTED));
    }
    #[cfg(windows)]
    {
        use std::os::windows::io::AsRawHandle;
        use windows_sys::Win32::Storage::FileSystem::{
            GetFileInformationByHandle, BY_HANDLE_FILE_INFORMATION,
        };
        let mut info = std::mem::MaybeUninit::<BY_HANDLE_FILE_INFORMATION>::uninit();
        // SAFETY: the handle is borrowed from a live File. A nonzero return
        // initializes the complete BY_HANDLE_FILE_INFORMATION record.
        unsafe {
            if GetFileInformationByHandle(file.as_raw_handle(), info.as_mut_ptr()) == 0 {
                return Err(io::Error::last_os_error());
            }
            if info.assume_init().nNumberOfLinks != 1 {
                return Err(io::Error::other(UNSUPPORTED));
            }
        }
    }
    Ok(file)
}

fn header(directory: bool, size: u64, executable: bool) -> Header {
    let mut header = Header::new_gnu();
    header.set_entry_type(if directory {
        EntryType::Directory
    } else {
        EntryType::Regular
    });
    header.set_mode(if directory || executable {
        0o755
    } else {
        0o644
    });
    header.set_size(size);
    header.set_mtime(0);
    header
}

fn ignored(rules: &[Gitignore], path: &Path, directory: bool) -> bool {
    rules
        .iter()
        .rev()
        .map(|rules| rules.matched(path, directory))
        .find(|matched| !matched.is_none())
        .is_some_and(|matched| matched.is_ignore())
}

pub(crate) fn pack(
    root: &Path,
    folder: &Path,
    out: &Path,
) -> Result<(PathBuf, u64), ThreadHandoffError> {
    let root = root.canonicalize().map_err(unreadable)?;
    let meta = fs::symlink_metadata(folder).map_err(unreadable)?;
    if folder.parent() != Some(root.as_path())
        || !meta.is_dir()
        || is_link(&meta)
        || folder.canonicalize().map_err(unreadable)? != folder
    {
        return Err(refused(
            "This thread needs its own No project folder to move.",
        ));
    }
    let path = out.join("scratch.tar");
    let mut archive = Builder::new(File::create_new(&path).map_err(unreadable)?);
    // The peer uses the first two bytes to distinguish a plain tar from a
    // compressed stream. A root entry also represents an empty folder.
    let mut first = header(true, 0, false);
    first.as_mut_bytes()[..2].copy_from_slice(b"./");
    first.set_cksum();
    archive.append(&first, io::empty()).map_err(unreadable)?;
    let mut count = 0;
    let mut bytes = 0_u64;
    let mut pending = vec![(PathBuf::new(), Vec::<Gitignore>::new())];
    while let Some((relative, mut rules)) = pending.pop() {
        let dir = folder.join(&relative);
        let meta = fs::symlink_metadata(&dir).map_err(unreadable)?;
        if !meta.is_dir() || is_link(&meta) || dir.canonicalize().map_err(unreadable)? != dir {
            return Err(refused(UNSUPPORTED));
        }
        let gitignore = dir.join(".gitignore");
        match fs::symlink_metadata(&gitignore) {
            Ok(meta) if meta.is_file() && !is_link(&meta) => {
                let file = open_source(folder, &relative.join(".gitignore"))
                    .map_err(|_| refused(UNSUPPORTED))?;
                if file.metadata().map_err(unreadable)?.len() > MAX_HANDOFF_BUNDLE_BYTES {
                    return Err(refused(TOO_LARGE));
                }
                let mut contents = String::new();
                file.take(MAX_HANDOFF_BUNDLE_BYTES + 1)
                    .read_to_string(&mut contents)
                    .map_err(unreadable)?;
                if contents.len() as u64 > MAX_HANDOFF_BUNDLE_BYTES {
                    return Err(refused(TOO_LARGE));
                }
                let mut builder = GitignoreBuilder::new(&dir);
                for line in contents.lines() {
                    builder.add_line(None, line).map_err(unreadable)?;
                }
                rules.push(builder.build().map_err(unreadable)?);
            }
            Err(err) if err.kind() != io::ErrorKind::NotFound => return Err(unreadable(err)),
            _ => {}
        }
        for item in fs::read_dir(&dir).map_err(unreadable)? {
            let item = item.map_err(unreadable)?;
            let name = item
                .file_name()
                .into_string()
                .map_err(|_| refused(UNSUPPORTED))?;
            let meta = fs::symlink_metadata(item.path()).map_err(unreadable)?;
            if name == "node_modules"
                || name == ".env"
                || name.starts_with(".env.")
                || ignored(&rules, &item.path(), meta.is_dir())
            {
                continue;
            }
            let child = relative.join(&name);
            if !valid_name(&name) {
                return Err(refused(format!("Cannot move \"{}\". No project moves exclude Git repositories and names with colons or backslashes.",child.display())));
            }
            count += 1;
            if count > MAX_ENTRIES {
                return Err(refused(TOO_LARGE));
            }
            if is_link(&meta) || !(meta.is_dir() || meta.is_file()) {
                return Err(refused(UNSUPPORTED));
            }
            if meta.is_dir() {
                archive
                    .append_data(&mut header(true, 0, false), &child, io::empty())
                    .map_err(unreadable)?;
                pending.push((child, rules.clone()));
            } else {
                let file = open_source(folder, &child).map_err(|_| refused(UNSUPPORTED))?;
                let meta = file.metadata().map_err(unreadable)?;
                bytes = bytes.saturating_add(meta.len());
                if bytes > MAX_HANDOFF_BUNDLE_BYTES {
                    return Err(refused(TOO_LARGE));
                }
                #[cfg(unix)]
                let executable = {
                    use std::os::unix::fs::PermissionsExt;
                    meta.permissions().mode() & 0o111 != 0
                };
                #[cfg(not(unix))]
                let executable = false;
                let mut input = file.take(meta.len());
                archive
                    .append_data(
                        &mut header(false, meta.len(), executable),
                        &child,
                        &mut input,
                    )
                    .map_err(unreadable)?;
                if input.limit() != 0 {
                    return Err(refused("The folder changed during the move. Try again."));
                }
            }
        }
    }
    let size = archive
        .into_inner()
        .map_err(unreadable)?
        .metadata()
        .map_err(unreadable)?
        .len();
    if size > MAX_HANDOFF_BUNDLE_BYTES {
        return Err(refused(TOO_LARGE));
    }
    Ok((path, size))
}

/// Extract a bounded plain tar into a newly allocated, empty directory. Never
/// delegate path handling, link creation, owner or permission changes to tar.
pub(super) fn unpack(file: &Path, cwd: &Path) -> Result<(), &'static str> {
    let file = File::open(file).map_err(|_| INVALID)?;
    if file.metadata().map_err(|_| INVALID)?.len() > MAX_HANDOFF_BUNDLE_BYTES {
        return Err(INVALID);
    }
    let mut bytes = Vec::new();
    file.take(MAX_HANDOFF_BUNDLE_BYTES + 1)
        .read_to_end(&mut bytes)
        .map_err(|_| INVALID)?;
    if bytes.len() as u64 > MAX_HANDOFF_BUNDLE_BYTES || !bytes.starts_with(b"./") {
        return Err(INVALID);
    }
    let mut archive = tar::Archive::new(bytes.as_slice());
    let mut seen = HashSet::new();
    let mut total = 0_u64;
    let mut root_seen = false;
    for item in archive.entries().map_err(|_| INVALID)? {
        let mut entry = item.map_err(|_| INVALID)?;
        let path = std::str::from_utf8(&entry.path_bytes())
            .map_err(|_| INVALID)?
            .to_owned();
        let kind = entry.header().entry_type();
        let mode = entry.header().mode().map_err(|_| INVALID)?;
        if !matches!(kind, EntryType::Regular | EntryType::Directory)
            || mode & 0o7000 != 0
            || kind.is_dir() && entry.size() != 0
        {
            return Err(INVALID);
        }
        if path == "./" && kind.is_dir() && !root_seen {
            root_seen = true;
            continue;
        }
        let name = path.strip_prefix("./").unwrap_or(&path);
        let name = name.strip_suffix('/').unwrap_or(name);
        total = total.saturating_add(entry.size());
        if !root_seen
            || total > MAX_HANDOFF_BUNDLE_BYTES
            || seen.len() >= MAX_ENTRIES
            || !name.split('/').all(valid_name)
            || !seen.insert(name.to_owned())
        {
            return Err(INVALID);
        }
        let dest = cwd.join(name);
        // Both packers emit each directory before its children. Require that
        // parent to exist already, with exactly the name in the archive.
        if let Some((parent, _)) = name.rsplit_once('/') {
            if !seen.contains(parent) {
                return Err(INVALID);
            }
        }
        if kind.is_dir() {
            fs::create_dir(&dest).map_err(write_error)?;
        } else {
            let mut out = File::create_new(&dest).map_err(write_error)?;
            if io::copy(&mut entry, &mut out).map_err(|_| INVALID)? != entry.size() {
                return Err(INVALID);
            }
            #[cfg(unix)]
            if mode & 0o111 != 0 {
                use std::os::unix::fs::PermissionsExt;
                out.set_permissions(fs::Permissions::from_mode(0o755))
                    .map_err(|_| INVALID)?;
            }
        }
    }
    if !root_seen {
        return Err(INVALID);
    }
    Ok(())
}

fn write_error(error: io::Error) -> &'static str {
    if error.kind() == io::ErrorKind::AlreadyExists {
        COLLISION
    } else {
        INVALID
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_source() -> (tempfile::TempDir, PathBuf, PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().canonicalize().unwrap().join("scratch");
        let folder = root.join("this-thread");
        fs::create_dir_all(&folder).unwrap();
        (dir, root, folder)
    }

    #[test]
    fn carries_only_the_selected_thread_with_nested_ignore_rules_and_empty_directories() {
        let (dir, root, folder) = test_source();
        fs::write(root.join("elsewhere"), "unrelated").unwrap();
        for name in [
            "sub/empty",
            "node_modules/large",
            "sub/node_modules",
            "ignored",
        ] {
            fs::create_dir_all(folder.join(name)).unwrap();
        }
        for (path, contents) in [
            ("readme", "keep"),
            ("@special", "literal"),
            (".env", "private"),
            ("sub/.env.local", "private"),
            ("node_modules/large/module", "skip"),
            ("sub/node_modules/autoload", "skip"),
            (".gitignore", "ignored/\n*.tmp\n"),
            ("sub/.gitignore", "!allowed.tmp\nsecret.txt\n"),
            ("sub/allowed.tmp", "nested override"),
            ("sub/hidden.tmp", "ignored from parent"),
            ("sub/secret.txt", "ignored here"),
            ("ignored/internal", "skip"),
            ("secret.txt", "keep at root"),
            ("sub/文書.txt", "hello"),
        ] {
            fs::write(folder.join(path), contents).unwrap();
        }
        let (archive, bytes) = pack(&root, &folder, dir.path()).unwrap();
        assert_eq!(bytes, archive.metadata().unwrap().len());
        let destination = tempfile::tempdir().unwrap();
        unpack(&archive, destination.path()).unwrap();
        let dst = destination.path();
        for name in [
            "elsewhere",
            ".env",
            "sub/.env.local",
            "node_modules",
            "sub/node_modules",
            "ignored",
            "sub/hidden.tmp",
            "sub/secret.txt",
        ] {
            assert!(!dst.join(name).exists(), "{name}");
        }
        for name in [
            "readme",
            "@special",
            "sub/allowed.tmp",
            "sub/文書.txt",
            "secret.txt",
            ".gitignore",
        ] {
            assert_eq!(
                fs::read(dst.join(name)).unwrap(),
                fs::read(folder.join(name)).unwrap(),
                "{name}"
            );
        }
        assert!(dst.join("sub/empty").is_dir());
    }

    #[test]
    fn empty_folder_round_trips_and_root_or_unrelated_workspaces_are_rejected() {
        let (dir, root, folder) = test_source();
        let (path, _) = pack(&root, &folder, dir.path()).unwrap();
        let destination = tempfile::tempdir().unwrap();
        unpack(&path, destination.path()).unwrap();
        assert_eq!(fs::read_dir(destination.path()).unwrap().count(), 0);
        for bad in [&root, &dir.path().canonicalize().unwrap()] {
            let err = pack(&root, bad, dir.path()).unwrap_err();
            assert!(err.message.contains("its own No project folder"));
        }
    }

    #[test]
    fn refuses_embedded_git_and_oversized_files_before_copying_them() {
        let (dir, root, folder) = test_source();
        fs::create_dir_all(folder.join("child/.GiT")).unwrap();
        assert!(pack(&root, &folder, dir.path())
            .unwrap_err()
            .message
            .contains("exclude Git repositories"));
        let (dir, root, folder) = test_source();
        File::create(folder.join("big"))
            .unwrap()
            .set_len(MAX_HANDOFF_BUNDLE_BYTES + 1)
            .unwrap();
        assert_eq!(
            pack(&root, &folder, dir.path()).unwrap_err().message,
            TOO_LARGE
        );
    }

    #[cfg(unix)]
    #[test]
    fn refuses_replacement_directory_symlinks_and_hardlinks() {
        use std::os::unix::fs::symlink;
        for name in ["file", "hardlink", "folder", ".gitignore"] {
            let (dir, root, folder) = test_source();
            let target = root.join("private");
            fs::write(&target, "do not include").unwrap();
            if name == "hardlink" {
                fs::hard_link(&target, folder.join(name)).unwrap();
            } else if name == "folder" {
                fs::remove_dir(&folder).unwrap();
                symlink(&root, &folder).unwrap();
            } else {
                symlink(&target, folder.join(name)).unwrap();
            }
            assert!(pack(&root, &folder, dir.path()).is_err(), "{name}");
        }
    }

    // Encode names verbatim to exercise the decoder independently of Builder's
    // path normalization, as if the archive had come from another machine.
    fn entry(archive: &mut Builder<Vec<u8>>, path: &str, kind: EntryType, mode: u32) {
        let mut item = header(kind.is_dir(), 0, false);
        item.as_mut_bytes()[..path.len()].copy_from_slice(path.as_bytes());
        item.set_entry_type(kind);
        item.set_mode(mode);
        item.set_cksum();
        archive.append(&item, io::empty()).unwrap();
    }

    #[test]
    fn rejects_unsafe_names_links_modes_collisions_and_compression() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("archive");
        for (name, kind, mode) in [
            ("../outside", EntryType::Regular, 0o644),
            ("/absolute", EntryType::Regular, 0o644),
            (".git", EntryType::Directory, 0o755),
            ("C:stream", EntryType::Regular, 0o644),
            ("dir\\file", EntryType::Regular, 0o644),
            ("link", EntryType::Symlink, 0o777),
            ("hardlink", EntryType::Link, 0o644),
            ("setuid", EntryType::Regular, 0o4755),
            ("duplicate", EntryType::Regular, 0o644),
        ] {
            let mut archive = Builder::new(Vec::new());
            entry(&mut archive, "./", EntryType::Directory, 0o755);
            entry(&mut archive, "./duplicate", EntryType::Regular, 0o644);
            entry(&mut archive, name, kind, mode);
            fs::write(&path, archive.into_inner().unwrap()).unwrap();
            let destination = tempfile::tempdir_in(dir.path()).unwrap();
            assert!(unpack(&path, destination.path()).is_err(), "{name}");
            assert!(!dir.path().join("outside").exists());
        }
        fs::write(&path, b"\x1f\x8bcompressed").unwrap();
        assert_eq!(unpack(&path, dir.path()).unwrap_err(), INVALID);
    }
}
