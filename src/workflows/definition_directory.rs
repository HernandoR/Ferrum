//! Definition names are validated basenames. The configured directory's ancestors are
//! trusted server configuration, but entries in the directory need not be regular files.
use std::fs;
use std::io::{self, Read, Write};
use std::path::Path;

#[cfg(unix)]
pub(super) struct DefinitionDirectory(std::os::fd::OwnedFd);

#[cfg(unix)]
impl DefinitionDirectory {
    pub(super) fn open(path: &Path) -> io::Result<Self> {
        use rustix::fs::{open, Mode, OFlags};
        Ok(Self(open(
            path,
            OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::empty(),
        )?))
    }

    pub(super) fn names(&self) -> io::Result<Vec<String>> {
        let mut names = Vec::new();
        for entry in rustix::fs::Dir::read_from(&self.0)? {
            let entry = entry?;
            if entry.file_type() != rustix::fs::FileType::Directory {
                names.push(entry.file_name().to_string_lossy().into_owned());
            }
        }
        Ok(names)
    }

    fn regular(&self, name: &str) -> io::Result<()> {
        use rustix::fs::{statat, AtFlags, FileType};
        let stat = statat(&self.0, name, AtFlags::SYMLINK_NOFOLLOW)?;
        if FileType::from_raw_mode(stat.st_mode) != FileType::RegularFile || stat.st_nlink != 1 {
            return Err(not_regular());
        }
        Ok(())
    }

    pub(super) fn read(&self, name: &str) -> io::Result<String> {
        use rustix::fs::{openat, Mode, OFlags};
        use std::os::unix::fs::MetadataExt;
        self.regular(name)?;
        // Check again through the open descriptor: an editor may have replaced the entry.
        let file = fs::File::from(openat(
            &self.0,
            name,
            OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::NONBLOCK | OFlags::CLOEXEC,
            Mode::empty(),
        )?);
        let metadata = file.metadata()?;
        if !metadata.is_file() || metadata.nlink() != 1 {
            return Err(not_regular());
        }
        read_source(file)
    }

    pub(super) fn save(&self, name: &str, source: &str) -> io::Result<()> {
        use rustix::fs::{openat, renameat, unlinkat, AtFlags, Mode, OFlags};
        match self.regular(name) {
            Ok(()) => {}
            Err(err) if err.kind() == io::ErrorKind::NotFound => {}
            Err(err) => return Err(err),
        }
        let draft = format!(".workflow-{}", uuid::Uuid::new_v4());
        let mut file = fs::File::from(openat(
            &self.0,
            draft.as_str(),
            OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::CLOEXEC,
            Mode::RUSR | Mode::WUSR,
        )?);
        let result = file
            .write_all(source.as_bytes())
            .and_then(|()| file.sync_all())
            .and_then(|()| Ok(renameat(&self.0, draft.as_str(), &self.0, name)?));
        if result.is_err() {
            let _ = unlinkat(&self.0, draft.as_str(), AtFlags::empty());
        }
        result
    }

    pub(super) fn delete(&self, name: &str) -> io::Result<()> {
        self.regular(name)?;
        Ok(rustix::fs::unlinkat(
            &self.0,
            name,
            rustix::fs::AtFlags::empty(),
        )?)
    }
}

#[cfg(not(unix))]
pub(super) struct DefinitionDirectory(std::path::PathBuf);

#[cfg(not(unix))]
impl DefinitionDirectory {
    pub(super) fn open(path: &Path) -> io::Result<Self> {
        let metadata = fs::symlink_metadata(path)?;
        if !metadata.is_dir() || is_link(&metadata) {
            return Err(io::Error::other("not a regular workflow directory"));
        }
        Ok(Self(path.to_owned()))
    }

    pub(super) fn names(&self) -> io::Result<Vec<String>> {
        let mut names = Vec::new();
        for entry in fs::read_dir(&self.0)? {
            let entry = entry?;
            if !entry.file_type()?.is_dir() {
                names.push(entry.file_name().to_string_lossy().into_owned());
            }
        }
        Ok(names)
    }

    fn regular(&self, name: &str) -> io::Result<()> {
        #[cfg(windows)]
        {
            let device = name.split('.').next().unwrap_or(name).to_ascii_uppercase();
            if matches!(device.as_str(), "CON" | "PRN" | "AUX" | "NUL")
                || (device.len() == 4
                    && (device.starts_with("COM") || device.starts_with("LPT"))
                    && matches!(device.as_bytes()[3], b'1'..=b'9'))
            {
                return Err(not_regular());
            }
        }
        let metadata = fs::symlink_metadata(self.0.join(name))?;
        if !metadata.is_file() || is_link(&metadata) {
            return Err(not_regular());
        }
        Ok(())
    }

    pub(super) fn read(&self, name: &str) -> io::Result<String> {
        self.regular(name)?;
        let mut options = fs::OpenOptions::new();
        options.read(true);
        #[cfg(windows)]
        {
            use std::os::windows::fs::OpenOptionsExt;
            // FILE_FLAG_OPEN_REPARSE_POINT: don't follow links swapped in after the check.
            options.custom_flags(0x0020_0000);
        }
        let file = options.open(self.0.join(name))?;
        let metadata = file.metadata()?;
        if !metadata.is_file() || is_link(&metadata) {
            return Err(not_regular());
        }
        read_source(file)
    }

    pub(super) fn save(&self, name: &str, source: &str) -> io::Result<()> {
        match self.regular(name) {
            Ok(()) => {}
            Err(err) if err.kind() == io::ErrorKind::NotFound => {}
            Err(err) => return Err(err),
        }
        let mut draft = tempfile::NamedTempFile::new_in(&self.0)?;
        draft.write_all(source.as_bytes())?;
        draft.as_file().sync_all()?;
        draft.persist(self.0.join(name)).map_err(|err| err.error)?;
        Ok(())
    }

    pub(super) fn delete(&self, name: &str) -> io::Result<()> {
        self.regular(name)?;
        fs::remove_file(self.0.join(name))
    }
}

#[cfg(windows)]
fn is_link(metadata: &fs::Metadata) -> bool {
    use std::os::windows::fs::MetadataExt;
    // Includes junctions as well as symlinks (FILE_ATTRIBUTE_REPARSE_POINT).
    metadata.file_attributes() & 0x400 != 0
}

#[cfg(not(any(unix, windows)))]
fn is_link(metadata: &fs::Metadata) -> bool {
    metadata.is_symlink()
}

fn not_regular() -> io::Error {
    io::Error::other("not a regular workflow definition file")
}

fn read_source(mut file: fs::File) -> io::Result<String> {
    let mut source = String::new();
    file.read_to_string(&mut source)?;
    Ok(source)
}
