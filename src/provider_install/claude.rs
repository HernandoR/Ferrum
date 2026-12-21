//! Claude Code's vendor CLI install, matching the reference's
//! `VendorCliInstallation` for `claudeAgent` and `vendorCliInstall.ts`.
//!
//! The installer is the vendor's own fixed script. It runs only when no usable
//! `claude` is on the instance's PATH; its output is discarded and never part of
//! an error. A successful install is verified by resolving the CLI again and
//! running `claude --version`. The child process tree is guarded so cancelling
//! or timing out the install stops every process it started.
use crate::provider_status::ProcessEnv;
use std::{
    path::{Path, PathBuf},
    process::Stdio,
    sync::LazyLock,
    time::Duration,
};
use tokio::{
    io::{AsyncRead, AsyncReadExt},
    process::{Child, Command},
};

const BINARY: &str = "claude";
const INSTALL_POSIX: &str = "curl -fsSL https://claude.ai/install.sh | bash";
const INSTALL_WINDOWS: &str = "irm https://claude.ai/install.ps1 | iex";
const SCRIPT_TIMEOUT: Duration = Duration::from_secs(15 * 60);
const VERSION_TIMEOUT: Duration = Duration::from_secs(30);
/// `collectUint8StreamText`'s cap for the version probe.
const VERSION_OUTPUT_LIMIT: usize = 4_096;

const MISSING_AFTER_INSTALL: &str =
    "The Claude Code installer finished, but T3 Code cannot find the CLI.";
const NOT_STARTING: &str = "The Claude Code CLI was installed but does not start.";
const SCRIPT_TIMEOUT_DETAIL: &str = "The Claude Code installer took too long and was stopped.";
const SCRIPT_START_FAILED: &str = "Could not run the Claude Code installer.";
const HOME_MISSING: &str = "The Claude Code installer could not find the home directory.";

static VERSION_PATTERN: LazyLock<regex::Regex> = LazyLock::new(|| {
    regex::Regex::new(r"[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?").expect("valid pattern")
});

/// The phases [`install`] reports, as the reference publishes them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Step {
    /// No usable CLI was found; the vendor script runs.
    Downloading,
    /// The script succeeded; the new CLI is checked.
    Verifying,
}

/// Installs Claude Code with its official vendor script when no usable
/// `claude` is already on `env`'s PATH, reporting each [`Step`]. The script
/// and probes run from the server's home directory (`HostProcess.HomeDirectory`).
pub(crate) async fn install(
    env: &ProcessEnv,
    progress: impl FnMut(Step),
) -> Result<(String, String), String> {
    let home = host_home().ok_or_else(|| HOME_MISSING.to_owned())?;
    install_from(env, &home, progress).await
}

async fn install_from(
    env: &ProcessEnv,
    home: &Path,
    mut progress: impl FnMut(Step),
) -> Result<(String, String), String> {
    if let Ok(existing) = probe(env, home).await {
        return Ok(existing);
    }
    progress(Step::Downloading);
    run_installer(env, home).await?;
    progress(Step::Verifying);
    probe(env, home).await.map_err(|failure| match failure {
        ProbeFailure::Missing => MISSING_AFTER_INSTALL.to_owned(),
        ProbeFailure::NotStarting => NOT_STARTING.to_owned(),
    })
}

/// `withVendorCliInstallPath`: the vendor install folders appended after
/// PATH's own entries, which stay exactly as they were. Folders already on
/// PATH (ignoring trailing separators, and case on Windows) are not added
/// again, and an environment without PATH is returned unchanged.
pub(crate) fn with_vendor_path(env: &ProcessEnv) -> ProcessEnv {
    let key = if cfg!(windows) {
        env.keys()
            .rev()
            .find(|name| name.eq_ignore_ascii_case("PATH"))
            .cloned()
    } else {
        env.contains_key("PATH").then(|| "PATH".to_owned())
    };
    let Some(key) = key else {
        return env.clone();
    };
    let current = env[&key].clone();
    let delimiter = path_delimiter();
    let normalize = |entry: &str| {
        let trimmed = entry.trim_end_matches(['\\', '/']);
        if cfg!(windows) {
            trimmed.to_lowercase()
        } else {
            trimmed.to_owned()
        }
    };
    let present: Vec<String> = current.split(delimiter).map(normalize).collect();
    let missing: Vec<String> = vendor_directories(env)
        .into_iter()
        .filter(|directory| !present.contains(&normalize(directory)))
        .collect();
    if missing.is_empty() {
        return env.clone();
    }
    let mut next = env.clone();
    let mut entries = vec![current];
    entries.extend(missing);
    next.insert(key, entries.join(&delimiter.to_string()));
    next
}

/// `vendorCliInstallDirectories`: where each vendor script puts its CLI,
/// given the environment it runs with.
fn vendor_directories(env: &ProcessEnv) -> Vec<String> {
    let read = |name: &str| {
        if cfg!(windows) {
            env.iter()
                .rev()
                .find(|(key, _)| key.eq_ignore_ascii_case(name))
                .map(|(_, value)| value.as_str())
        } else {
            env.get(name).map(String::as_str)
        }
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_owned)
    };
    let home = || {
        host_home()
            .map(|home| home.display().to_string())
            .unwrap_or_default()
    };
    if !cfg!(windows) {
        return vec![format!("{}/.local/bin", read("HOME").unwrap_or_else(home))];
    }
    let profile = read("USERPROFILE").unwrap_or_else(home);
    let local = read("LOCALAPPDATA").unwrap_or_else(|| format!("{profile}\\AppData\\Local"));
    let mut directories = Vec::new();
    for directory in [
        format!("{profile}\\.local\\bin"),
        format!("{local}\\Programs\\OpenAI\\Codex\\bin"),
        format!("{local}\\agy\\bin"),
    ] {
        if !directories.contains(&directory) {
            directories.push(directory);
        }
    }
    directories
}

enum ProbeFailure {
    Missing,
    NotStarting,
}

async fn probe(env: &ProcessEnv, home: &Path) -> Result<(String, String), ProbeFailure> {
    let executable = resolve_executable(BINARY, env).ok_or(ProbeFailure::Missing)?;
    let version = version_of(&executable, env, home)
        .await
        .ok_or(ProbeFailure::NotStarting)?;
    Ok((executable, version))
}

fn path_delimiter() -> char {
    if cfg!(windows) {
        ';'
    } else {
        ':'
    }
}

/// `HostProcess.HomeDirectory` (`os.homedir()`): the server's own home.
fn host_home() -> Option<PathBuf> {
    let value = if cfg!(windows) {
        std::env::var_os("USERPROFILE").or_else(|| std::env::var_os("HOME"))
    } else {
        std::env::var_os("HOME")
    };
    value.filter(|value| !value.is_empty()).map(PathBuf::from)
}

fn resolve_executable(command: &str, env: &ProcessEnv) -> Option<String> {
    let path = if cfg!(windows) {
        env.iter()
            .find(|(name, _)| name.eq_ignore_ascii_case("PATH"))
            .map(|(_, value)| value.as_str())
    } else {
        env.get("PATH").map(String::as_str)
    }?;
    let candidates = command_candidates(command, env);
    let delimiter = path_delimiter();
    let current = std::env::current_dir().ok();
    let mut seen_entries = Vec::new();
    for raw in path.split(delimiter) {
        let entry = if cfg!(windows) {
            raw.trim().replace('"', "")
        } else {
            raw.to_owned()
        };
        let entry = if entry.is_empty() && !path.is_empty() && !cfg!(windows) {
            ".".to_owned()
        } else {
            entry
        };
        if entry.is_empty() || seen_entries.contains(&entry) {
            continue;
        }
        seen_entries.push(entry.clone());
        let directory = Path::new(&entry);
        let directory = if directory.is_absolute() {
            directory.to_path_buf()
        } else if let Some(current) = &current {
            current.join(directory)
        } else {
            continue;
        };
        for candidate in &candidates {
            let path = directory.join(candidate);
            if crate::npm_release::is_executable(&path) {
                return Some(path.display().to_string());
            }
        }
    }
    None
}

fn command_candidates(command: &str, env: &ProcessEnv) -> Vec<String> {
    #[cfg(not(windows))]
    {
        let _ = env;
        vec![command.to_owned()]
    }
    #[cfg(windows)]
    {
        let raw = env
            .iter()
            .find(|(name, _)| name.eq_ignore_ascii_case("PATHEXT"))
            .map(|(_, value)| value.as_str());
        let extensions: Vec<String> = raw
            .into_iter()
            .flat_map(|value| value.split(';'))
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(|value| {
                if value.starts_with('.') {
                    value.to_uppercase()
                } else {
                    format!(".{}", value.to_uppercase())
                }
            })
            .collect();
        let extensions = if extensions.is_empty() {
            vec![
                ".COM".to_owned(),
                ".EXE".to_owned(),
                ".BAT".to_owned(),
                ".CMD".to_owned(),
            ]
        } else {
            extensions
        };
        let mut candidates = Vec::new();
        for extension in extensions {
            for candidate in [
                format!("{command}{extension}"),
                format!("{command}{}", extension.to_lowercase()),
            ] {
                if !candidates.contains(&candidate) {
                    candidates.push(candidate);
                }
            }
        }
        if !candidates.contains(&command.to_owned()) {
            candidates.push(command.to_owned());
        }
        candidates
    }
}

fn version_command(executable: &str) -> Command {
    #[cfg(windows)]
    {
        let extension = Path::new(executable)
            .extension()
            .and_then(|value| value.to_str())
            .unwrap_or_default()
            .to_ascii_lowercase();
        if extension == "cmd" || extension == "bat" {
            let mut command = Command::new("cmd.exe");
            command.args(["/d", "/s", "/c", &format!("\"{executable}\" --version")]);
            return command;
        }
    }
    let mut command = Command::new(executable);
    command.arg("--version");
    command
}

fn configure_command(command: &mut Command, env: &ProcessEnv, home: &Path) {
    command.env_clear();
    for (name, value) in env {
        command.env(name, value);
    }
    command.current_dir(home);
    #[cfg(unix)]
    command.process_group(0);
}

fn attach_tree(child: &Child) -> crate::process_tree::ChildTree {
    #[cfg(windows)]
    {
        crate::process_tree::ChildTree::attach_handle(child.raw_handle())
    }
    #[cfg(not(windows))]
    {
        crate::process_tree::ChildTree::attach_pid(child.id())
    }
}

async fn terminate(child: &mut Child, tree: &mut crate::process_tree::ChildTree) {
    tree.terminate();
    let _ = child.start_kill();
    let _ = child.wait().await;
}

async fn read_capped<R: AsyncRead + Unpin>(stream: &mut R) -> Vec<u8> {
    let mut kept = Vec::new();
    let mut buffer = [0u8; 4_096];
    loop {
        match stream.read(&mut buffer).await {
            Ok(0) | Err(_) => return kept,
            Ok(read) => {
                if kept.len() < VERSION_OUTPUT_LIMIT {
                    let room = VERSION_OUTPUT_LIMIT - kept.len();
                    kept.extend_from_slice(&buffer[..read.min(room)]);
                }
            }
        }
    }
}

async fn version_of(executable: &str, env: &ProcessEnv, home: &Path) -> Option<String> {
    let mut command = version_command(executable);
    configure_command(&mut command, env, home);
    command
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    let mut child = command.spawn().ok()?;
    let mut tree = attach_tree(&child);
    let (Some(mut stdout), Some(mut stderr)) = (child.stdout.take(), child.stderr.take()) else {
        terminate(&mut child, &mut tree).await;
        return None;
    };
    let output = tokio::time::timeout(VERSION_TIMEOUT, async {
        let stdout = read_capped(&mut stdout);
        let stderr = read_capped(&mut stderr);
        let status = child.wait();
        tokio::join!(stdout, stderr, status)
    })
    .await;
    match output {
        Ok((stdout, stderr, Ok(status))) => {
            tree.disarm();
            if !status.success() {
                return None;
            }
            let mut text = String::from_utf8_lossy(&stdout).into_owned();
            text.push('\n');
            text.push_str(&String::from_utf8_lossy(&stderr));
            Some(
                VERSION_PATTERN
                    .find(&text)
                    .map(|found| found.as_str().to_owned())
                    .unwrap_or_default(),
            )
        }
        Ok((_, _, Err(_))) => {
            terminate(&mut child, &mut tree).await;
            None
        }
        Err(_) => {
            terminate(&mut child, &mut tree).await;
            None
        }
    }
}

async fn run_installer(env: &ProcessEnv, home: &Path) -> Result<(), String> {
    let mut command = if cfg!(windows) {
        let mut command = Command::new("powershell.exe");
        command.args([
            "-NoProfile",
            "-NonInteractive",
            "-ExecutionPolicy",
            "Bypass",
            "-Command",
            INSTALL_WINDOWS,
        ]);
        command
    } else {
        let mut command = Command::new("/bin/sh");
        command.args(["-c", INSTALL_POSIX]);
        command
    };
    configure_command(&mut command, env, home);
    command
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    let mut child = command
        .spawn()
        .map_err(|_| SCRIPT_START_FAILED.to_owned())?;
    let mut tree = attach_tree(&child);
    match tokio::time::timeout(SCRIPT_TIMEOUT, child.wait()).await {
        Ok(Ok(status)) => {
            tree.disarm();
            if status.success() {
                Ok(())
            } else if let Some(code) = status.code() {
                Err(format!(
                    "The Claude Code installer failed (exit code {code})."
                ))
            } else {
                Err("The Claude Code installer failed.".to_owned())
            }
        }
        Ok(Err(_)) => {
            terminate(&mut child, &mut tree).await;
            Err(SCRIPT_START_FAILED.to_owned())
        }
        Err(_) => {
            terminate(&mut child, &mut tree).await;
            Err(SCRIPT_TIMEOUT_DETAIL.to_owned())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    fn env_with(home: &Path, path: &str) -> ProcessEnv {
        let mut env = BTreeMap::new();
        env.insert("HOME".into(), home.display().to_string());
        env.insert("PATH".into(), path.into());
        env
    }

    #[cfg(unix)]
    fn executable(path: &Path, body: &str) {
        use std::os::unix::fs::PermissionsExt;
        std::fs::write(path, body).unwrap();
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700)).unwrap();
    }

    #[cfg(unix)]
    fn system_path(tools: &Path) -> String {
        format!("{}:/usr/bin:/bin", tools.display())
    }

    #[cfg(unix)]
    #[test]
    fn with_vendor_path_appends_the_user_install_directory_once() {
        let home = Path::new("/tmp/t3-home");
        let directory = home.join(".local").join("bin").display().to_string();
        let mut env = env_with(home, "/usr/bin:bin");
        env.insert("HOME".into(), format!(" {}\t", home.display()));
        let original = env.clone();
        let with = with_vendor_path(&env);
        assert_eq!(with["PATH"], format!("/usr/bin:bin:{directory}"));
        assert_eq!(with["HOME"], env["HOME"]);
        assert_eq!(env, original);
        let again = with_vendor_path(&with);
        assert_eq!(again["PATH"], with["PATH"]);
        // As `withVendorCliInstallPath`: PATH keeps its own entries as they
        // are, an empty PATH gains a leading empty entry, a listed folder is
        // matched without its trailing slash, and no PATH stays no PATH.
        let empty = with_vendor_path(&env_with(home, ""));
        assert_eq!(empty["PATH"], format!(":{directory}"));
        let kept = with_vendor_path(&env_with(home, "/usr/bin::/usr/bin"));
        assert_eq!(kept["PATH"], format!("/usr/bin::/usr/bin:{directory}"));
        let listed = env_with(home, &format!("/usr/bin:{directory}/"));
        assert_eq!(with_vendor_path(&listed), listed);
        let mut no_path = env_with(home, "");
        no_path.remove("PATH");
        assert_eq!(with_vendor_path(&no_path), no_path);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn an_installed_cli_skips_the_installer() {
        let root = tempfile::tempdir().unwrap();
        let home = root.path().join("home");
        let bin = root.path().join("bin");
        std::fs::create_dir_all(&home).unwrap();
        std::fs::create_dir_all(&bin).unwrap();
        let marker = root.path().join("installer-ran");
        executable(
            &bin.join("claude"),
            "#!/bin/sh\nif [ \"$1\" = --version ]; then printf '2.3.4 (Claude Code)\\n'; exit 0; fi\nexit 1\n",
        );
        executable(
            &bin.join("curl"),
            &format!("#!/bin/sh\nprintf ran > \"{}\"\n", marker.display()),
        );
        let mut env = env_with(&home, &bin.display().to_string());
        env.insert("T3_TEST_MARKER".into(), marker.display().to_string());
        let mut verifying = false;
        let (path, version) = install_from(&env, &home, |_| verifying = true)
            .await
            .unwrap();
        assert_eq!(version, "2.3.4");
        assert_eq!(path, bin.join("claude").display().to_string());
        assert!(!verifying);
        assert!(!marker.exists());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn installs_with_the_fixed_vendor_script_then_verifies() {
        let root = tempfile::tempdir().unwrap();
        let home = root.path().join("home");
        let tools = root.path().join("tools");
        std::fs::create_dir_all(&home).unwrap();
        std::fs::create_dir_all(&tools).unwrap();
        let home = std::fs::canonicalize(&home).unwrap();
        let log = root.path().join("curl-log");
        let bash_log = root.path().join("bash-log");
        let callback = root.path().join("callback");
        let curl = tools.join("curl");
        executable(
            &curl,
            r#"#!/bin/sh
set -eu
printf 'curl cwd=%s args=%s stdin=' "$PWD" "$*" >> "$T3_TEST_LOG"
printf '%s\n' "$(cat)" >> "$T3_TEST_LOG"
printf '%s\n' 'echo fake-install-script'
"#,
        );
        let bash = tools.join("bash");
        executable(
            &bash,
            r#"#!/bin/sh
set -eu
printf 'bash cwd=%s args=%s stdin=' "$PWD" "$*" >> "$T3_TEST_BASH_LOG"
printf '%s\n' "$(cat)" >> "$T3_TEST_BASH_LOG"
mkdir -p "$HOME/.local/bin"
cat > "$HOME/.local/bin/claude" <<'EOF'
#!/bin/sh
if [ "$1" = --version ]; then
  if [ -f "$T3_TEST_CALLBACK" ]; then printf '9.8.7 (Claude Code)\n'; exit 0; fi
  exit 1
fi
exit 1
EOF
chmod +x "$HOME/.local/bin/claude"
"#,
        );
        let mut env = env_with(&home, &system_path(&tools));
        env.insert("T3_TEST_LOG".into(), log.display().to_string());
        env.insert("T3_TEST_BASH_LOG".into(), bash_log.display().to_string());
        env.insert("T3_TEST_CALLBACK".into(), callback.display().to_string());
        env.insert("T3_TEST_UNTRUSTED".into(), "'; touch /pwned; echo '".into());
        env = with_vendor_path(&env);
        let mut verifying = false;
        let mut steps = Vec::new();
        let (path, version) = install_from(&env, &home, |step| {
            steps.push(step);
            if step == Step::Verifying {
                verifying = true;
                std::fs::write(&callback, b"verifying").unwrap();
            }
        })
        .await
        .unwrap();
        assert!(verifying);
        assert_eq!(steps, [Step::Downloading, Step::Verifying]);
        assert_eq!(version, "9.8.7");
        assert_eq!(
            path,
            home.join(".local")
                .join("bin")
                .join("claude")
                .display()
                .to_string()
        );
        let log = std::fs::read_to_string(&log).unwrap();
        assert_eq!(
            log,
            format!(
                "curl cwd={} args=-fsSL https://claude.ai/install.sh stdin=\n",
                home.display()
            )
        );
        let bash_log = std::fs::read_to_string(&bash_log).unwrap();
        assert_eq!(
            bash_log,
            format!(
                "bash cwd={} args= stdin=echo fake-install-script\n",
                home.display()
            )
        );
        assert!(!log.contains("pwned"));
        assert!(!bash_log.contains("pwned"));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn installer_failure_and_missing_cli_return_sanitized_errors() {
        let root = tempfile::tempdir().unwrap();
        let home = root.path().join("home");
        let tools = root.path().join("tools");
        std::fs::create_dir_all(&home).unwrap();
        std::fs::create_dir_all(&tools).unwrap();
        executable(&tools.join("curl"), "#!/bin/sh\nprintf '%s\\n' 'body'\n");
        executable(
            &tools.join("bash"),
            "#!/bin/sh\ncat >/dev/null\nprintf 'LEAKED SECRET OUTPUT\\n' >&2\nexit 7\n",
        );
        let mut env = env_with(&home, &system_path(&tools));
        env = with_vendor_path(&env);
        let mut verifying = false;
        let error = install_from(&env, &home, |step| verifying |= step == Step::Verifying)
            .await
            .unwrap_err();
        assert_eq!(error, "The Claude Code installer failed (exit code 7).");
        assert!(!error.contains("LEAKED"));
        assert!(!verifying);

        executable(&tools.join("bash"), "#!/bin/sh\ncat >/dev/null\nexit 0\n");
        let mut verifying = false;
        let error = install_from(&env, &home, |step| verifying |= step == Step::Verifying)
            .await
            .unwrap_err();
        assert_eq!(
            error,
            "The Claude Code installer finished, but T3 Code cannot find the CLI."
        );
        assert!(verifying);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn an_installed_cli_that_does_not_start_is_reported_without_output() {
        let root = tempfile::tempdir().unwrap();
        let home = root.path().join("home");
        let tools = root.path().join("tools");
        std::fs::create_dir_all(&home).unwrap();
        std::fs::create_dir_all(&tools).unwrap();
        executable(&tools.join("curl"), "#!/bin/sh\nprintf '%s\\n' 'body'\n");
        executable(
            &tools.join("bash"),
            r#"#!/bin/sh
set -eu
cat >/dev/null
mkdir -p "$HOME/.local/bin"
printf '#!/bin/sh\nprintf SECRET\\n >&2\nexit 1\n' > "$HOME/.local/bin/claude"
chmod +x "$HOME/.local/bin/claude"
"#,
        );
        let mut env = env_with(&home, &system_path(&tools));
        env = with_vendor_path(&env);
        let mut verifying = false;
        let error = install_from(&env, &home, |step| verifying |= step == Step::Verifying)
            .await
            .unwrap_err();
        assert_eq!(
            error,
            "The Claude Code CLI was installed but does not start."
        );
        assert!(!error.contains("SECRET"));
        assert!(verifying);
    }
}
