//! Only import one explicitly selected local agent. Ambient discovery on a
//! session could also start a project's MCP servers and repository hooks.
//! The CLI is authoritative for visibility, names, roots and tool restrictions.
use super::{Client, Failure};
use serde_json::{json, Value};
use std::collections::HashSet;
use std::fs::File;
use std::io::{self, Read};
use std::path::{Path, PathBuf};

const MAX_BYTES: u64 = 256 * 1024;

pub(crate) struct Agent {
    pub(crate) id: String,
    pub(crate) label: String,
    pub(crate) description: String,
    base: PathBuf,
    relative: PathBuf,
    tools: Option<Vec<String>>,
}

fn text<'a>(row: &'a Value, key: &str) -> Option<&'a str> {
    row[key].as_str().map(str::trim).filter(|s| !s.is_empty())
}

impl Agent {
    fn parse(row: &Value, paths: &[Value], cwd: Option<&str>) -> Option<Self> {
        let id = text(row, "id")?;
        if id == "default"
            || id.chars().any(char::is_control)
            || row.get("userInvocable").is_some_and(|v| v != true)
        {
            return None;
        }
        let path = Path::new(row["path"].as_str()?);
        let folder = path.parent()?;
        if !path.is_absolute()
            || path.extension()? != "md"
            || !paths.iter().any(|entry| {
                entry["scope"] == row["source"]
                    && entry["path"]
                        .as_str()
                        .is_some_and(|s| Path::new(s) == folder)
            })
        {
            return None;
        }
        let base = match row["source"].as_str()? {
            "user" if folder.file_name()? == "agents" => folder.parent()?,
            "project" => {
                let root = Path::new(cwd?);
                let subdir = folder.strip_prefix(root).ok()?;
                if subdir != Path::new(".github/agents") && subdir != Path::new(".claude/agents") {
                    return None;
                }
                root
            }
            _ => return None,
        };
        let tools = match row.get("tools") {
            None => None,
            Some(value) => Some(serde_json::from_value::<Vec<String>>(value.clone()).ok()?),
        };
        Some(Self {
            id: id.to_owned(),
            label: text(row, "displayName").unwrap_or(id).to_owned(),
            description: text(row, "description").unwrap_or_default().to_owned(),
            base: base.to_owned(),
            relative: path.strip_prefix(base).ok()?.to_owned(),
            tools,
        })
    }

    // Never forward hooks, MCP servers, model overrides, paths, or the file's
    // frontmatter. In particular an explicit empty tool allowlist stays empty.
    fn definition(self) -> Option<Value> {
        let file = open_local(&self.base, &self.relative).ok()?;
        let metadata = file.metadata().ok()?;
        if !metadata.is_file() || metadata.len() > MAX_BYTES {
            return None;
        }
        let mut source = String::new();
        file.take(MAX_BYTES + 1).read_to_string(&mut source).ok()?;
        if source.len() as u64 > MAX_BYTES {
            return None;
        }
        let mut body = source.trim_start_matches('\u{feff}').split_inclusive('\n');
        if body.next()?.trim_end() != "---" {
            return None;
        }
        body.find(|line| matches!(line.trim_end(), "---" | "..."))?;
        let prompt = body.collect::<String>();
        let prompt = prompt.trim();
        if prompt.is_empty() {
            return None;
        }
        let mut definition = json!({
            "name":self.id,"displayName":self.label,"description":self.description,"prompt":prompt,
            "infer":false,
        });
        if let Some(tools) = self.tools {
            definition["tools"] = json!(tools);
        }
        Some(definition)
    }
}

// The direct descendant checks above constrain all components. Pin each
// directory while descending so a checkout cannot swap in a symlink.
#[cfg(unix)]
fn open_local(base: &Path, relative: &Path) -> io::Result<File> {
    use rustix::fs::{open, openat, Mode, OFlags};
    use std::os::unix::fs::MetadataExt;
    let flags = OFlags::RDONLY | OFlags::CLOEXEC | OFlags::NOFOLLOW | OFlags::NONBLOCK;
    let directory = flags | OFlags::DIRECTORY;
    let mut fd = open(base, directory, Mode::empty())?;
    for component in relative.parent().ok_or(io::ErrorKind::InvalidInput)? {
        fd = openat(&fd, component, directory, Mode::empty())?;
    }
    let name = relative.file_name().ok_or(io::ErrorKind::InvalidInput)?;
    let file = File::from(openat(&fd, name, flags | OFlags::NOCTTY, Mode::empty())?);
    if file.metadata()?.nlink() != 1 {
        return Err(io::ErrorKind::PermissionDenied.into());
    }
    Ok(file)
}

#[cfg(not(unix))]
fn open_local(base: &Path, relative: &Path) -> io::Result<File> {
    let mut path = base.to_owned();
    for part in relative {
        path.push(part);
        let meta = path.symlink_metadata()?;
        if meta.is_symlink() {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        #[cfg(windows)]
        {
            use std::os::windows::fs::MetadataExt;
            if meta.file_attributes() & 0x400 != 0 {
                return Err(io::ErrorKind::PermissionDenied.into());
            }
        }
    }
    if path.canonicalize()? != base.canonicalize()?.join(relative) {
        return Err(io::ErrorKind::PermissionDenied.into());
    }
    File::open(path)
}

pub(crate) async fn discover(
    client: &mut Client,
    cwd: Option<&str>,
) -> Result<Vec<Agent>, Failure> {
    let args = json!({"projectPaths":cwd.as_slice()});
    let found = client.call("agents.discover", args.clone()).await?;
    let rows = found["agents"].as_array().ok_or(Failure::Agent)?;
    if rows.is_empty() {
        return Ok(Vec::new());
    }
    let roots = client.call("agents.getDiscoveryPaths", args).await?;
    let paths = roots["paths"].as_array().ok_or(Failure::Agent)?;
    let mut seen = HashSet::new();
    Ok(rows
        .iter()
        .filter_map(|row| Agent::parse(row, paths, cwd))
        .filter(|a| seen.insert(a.id.clone()))
        .collect())
}

pub(super) async fn definition(client: &mut Client, cwd: &str, id: &str) -> Result<Value, Failure> {
    let agent = discover(client, Some(cwd))
        .await
        .map_err(|_| Failure::Agent)?
        .into_iter()
        .find(|a| a.id == id)
        .ok_or(Failure::Agent)?;
    tokio::task::spawn_blocking(move || agent.definition())
        .await
        .ok()
        .flatten()
        .ok_or(Failure::Agent)
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    #[test]
    fn copilot_agent_rejects_aliases_and_oversized_or_unframed_files() {
        use std::fs;
        use std::os::unix::fs::symlink;
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join(".github/agents");
        fs::create_dir_all(&root).unwrap();
        let file = root.join("review.agent.md");
        let paths = [json!({"scope":"project","path":root})];
        let row = json!({"id":"review","source":"project","path":file,"tools":[]});
        let load = || {
            Agent::parse(&row, &paths, dir.path().to_str())
                .unwrap()
                .definition()
        };
        assert!(Agent::parse(&row, &paths, None).is_none());
        assert!(Agent::parse(&row, &[], dir.path().to_str()).is_none());
        let text = "---\nname: review\n---\nInstructions";
        fs::write(&file, text).unwrap();
        let definition = load().unwrap();
        assert_eq!(definition["tools"], json!([]));
        assert_eq!(definition["prompt"], "Instructions");
        fs::write(&file, text.repeat(MAX_BYTES as usize / text.len() + 1)).unwrap();
        assert!(load().is_none());
        fs::write(&file, "not a definition").unwrap();
        assert!(load().is_none());
        fs::write(&file, text).unwrap();
        let other = dir.path().join("outside.md");
        fs::hard_link(&file, &other).unwrap();
        assert!(load().is_none());
        fs::remove_file(&file).unwrap();
        symlink(&other, &file).unwrap();
        assert!(load().is_none());
        fs::remove_file(&file).unwrap();
        fs::rename(&other, &file).unwrap();
        let outside = dir.path().join("other");
        fs::rename(&root, &outside).unwrap();
        symlink(&outside, &root).unwrap();
        assert!(load().is_none());
    }
}
