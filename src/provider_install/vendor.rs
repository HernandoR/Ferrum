//! Vendor CLI installs, matching the reference's `VendorCliInstallation`
//! (`apps/server/src/provider/VendorCliInstallation.ts`) and
//! `vendorCliInstall.ts`.
//!
//! Each driver has the vendor's own fixed script. It runs only when no usable
//! CLI is on the instance's PATH; its output is discarded and never part of an
//! error. A successful install is verified by resolving the CLI again and
//! running its version probe (and `acp --help` for Antigravity). The child
//! process tree is guarded so cancelling or timing out the install stops every
//! process it started.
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

const SCRIPT_TIMEOUT: Duration = Duration::from_secs(15 * 60);
const VERSION_TIMEOUT: Duration = Duration::from_secs(30);
/// `collectUint8StreamText`'s cap for the version probe.
const VERSION_OUTPUT_LIMIT: usize = 4_096;

static VERSION_PATTERN: LazyLock<regex::Regex> = LazyLock::new(|| {
    regex::Regex::new(r"[0-9]+\.[0-9]+\.[0-9]+(?:-[0-9A-Za-z.-]+)?").expect("valid pattern")
});

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Step {
    Downloading,
    Verifying,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum VendorKind {
    Claude,
    Codex,
    Antigravity,
}

#[derive(Clone, Copy)]
pub(crate) struct Vendor {
    pub(crate) kind: VendorKind,
    pub(crate) binary: &'static str,
    pub(crate) display: &'static str,
    pub(crate) install_posix: &'static str,
    pub(crate) install_windows: &'static str,
    pub(crate) min_version: Option<&'static str>,
    pub(crate) requires_acp_help: bool,
    /// The reference's custom verify detail when an installed CLI is not
    /// compatible (Antigravity's PATH check).
    pub(crate) incompatible_detail: Option<&'static str>,
}

impl Vendor {
    pub(crate) fn claude() -> Self {
        Self {
            kind: VendorKind::Claude,
            binary: "claude",
            display: "Claude Code",
            install_posix: "curl -fsSL https://claude.ai/install.sh | bash",
            install_windows: "irm https://claude.ai/install.ps1 | iex",
            min_version: None,
            requires_acp_help: false,
            incompatible_detail: None,
        }
    }

    pub(crate) fn codex() -> Self {
        Self {
            kind: VendorKind::Codex,
            binary: "codex",
            display: "Codex",
            install_posix:
                "curl -fsSL https://chatgpt.com/codex/install.sh | CODEX_NON_INTERACTIVE=1 sh",
            install_windows:
                "$env:CODEX_NON_INTERACTIVE='1'; irm https://chatgpt.com/codex/install.ps1 | iex",
            min_version: None,
            requires_acp_help: false,
            incompatible_detail: None,
        }
    }

    pub(crate) fn antigravity() -> Self {
        Self {
            kind: VendorKind::Antigravity,
            binary: "agy",
            display: "Antigravity",
            install_posix: "curl -fsSL https://antigravity.google/cli/install.sh | bash",
            install_windows: "irm https://antigravity.google/cli/install.ps1 | iex",
            min_version: Some("1.5.1"),
            requires_acp_help: true,
            incompatible_detail: Some("No compatible Antigravity CLI is on PATH."),
        }
    }

    /// The initial probe runs before we report a download. Both the script
    /// and probes run in the host home. The provider's HOME still determines
    /// where the vendor installs the CLI.
    pub(crate) async fn install(
        &self,
        env: &ProcessEnv,
        mut progress: impl FnMut(Step),
    ) -> Result<(String, String), String> {
        let home = host_home().ok_or_else(|| self.home_missing())?;
        if let Ok(existing) = self.probe(env, &home).await {
            return Ok(existing);
        }
        progress(Step::Downloading);
        self.run_installer(env, &home).await?;
        progress(Step::Verifying);
        self.probe(env, &home)
            .await
            .map_err(|failure| self.probe_failure(failure))
    }

    /// The provider environment with this vendor's user-level install
    /// directory appended, as `vendorCliInstallDirectories` does. Existing PATH
    /// entries retain their order, spelling and duplicates.
    pub(crate) fn with_vendor_path(&self, env: &ProcessEnv) -> ProcessEnv {
        let Some(home) = home_directory(env) else {
            return env.clone();
        };
        let directory = vendor_directory(self.kind, &home, env);
        append_paths(env, &[directory])
    }
}

/// The provider environment with every vendor install directory appended,
/// as the reference's `withVendorCliInstallPath` does.
pub(crate) fn with_vendor_paths(env: &ProcessEnv) -> ProcessEnv {
    let Some(home) = home_directory(env) else {
        return env.clone();
    };
    let directories = [
        vendor_directory(VendorKind::Claude, &home, env),
        vendor_directory(VendorKind::Codex, &home, env),
        vendor_directory(VendorKind::Antigravity, &home, env),
    ];
    append_paths(env, &directories)
}

fn append_paths(env: &ProcessEnv, directories: &[PathBuf]) -> ProcessEnv {
    let key = if cfg!(windows) {
        env.keys()
            .rev()
            .find(|key| key.eq_ignore_ascii_case("PATH"))
    } else {
        env.get_key_value("PATH").map(|(key, _)| key)
    };
    let Some(key) = key else {
        return env.clone();
    };
    let normalize = |entry: &str| {
        let trimmed = entry.trim_end_matches(['/', '\\']);
        if cfg!(windows) {
            trimmed.to_lowercase()
        } else {
            trimmed.to_owned()
        }
    };
    let delimiter = path_delimiter();
    let mut path = env[key].clone();
    let mut seen: std::collections::HashSet<_> = path.split(delimiter).map(normalize).collect();
    for directory in directories {
        let directory = directory.to_string_lossy();
        if seen.insert(normalize(&directory)) {
            path.push(delimiter);
            path.push_str(&directory);
        }
    }
    let mut next = env.clone();
    next.insert(key.clone(), path);
    next
}

fn vendor_directory(kind: VendorKind, home: &Path, env: &ProcessEnv) -> PathBuf {
    if !cfg!(windows) {
        return home.join(".local").join("bin");
    }
    let profile = if cfg!(windows) {
        env.iter()
            .rev()
            .find(|(name, _)| name.eq_ignore_ascii_case("USERPROFILE"))
            .map(|(_, value)| value.trim())
            .filter(|value| !value.is_empty())
            .map(PathBuf::from)
            .unwrap_or_else(|| home.to_path_buf())
    } else {
        home.to_path_buf()
    };
    let local_app_data = if cfg!(windows) {
        env.iter()
            .rev()
            .find(|(name, _)| name.eq_ignore_ascii_case("LOCALAPPDATA"))
            .map(|(_, value)| value.trim())
            .filter(|value| !value.is_empty())
            .map(PathBuf::from)
            .unwrap_or_else(|| profile.join("AppData").join("Local"))
    } else {
        profile.join("AppData").join("Local")
    };
    match kind {
        VendorKind::Claude => profile.join(".local").join("bin"),
        VendorKind::Codex => local_app_data
            .join("Programs")
            .join("OpenAI")
            .join("Codex")
            .join("bin"),
        VendorKind::Antigravity => local_app_data.join("agy").join("bin"),
    }
}

enum ProbeFailure {
    Missing,
    NotStarting,
}

impl Vendor {
    fn home_missing(&self) -> String {
        format!(
            "The {} installer could not find the home directory.",
            self.display
        )
    }

    fn probe_failure(&self, failure: ProbeFailure) -> String {
        if let Some(detail) = self.incompatible_detail {
            return detail.to_owned();
        }
        match failure {
            ProbeFailure::Missing => format!(
                "The {} installer finished, but T3 Code cannot find the CLI.",
                self.display
            ),
            ProbeFailure::NotStarting => {
                format!("The {} CLI was installed but does not start.", self.display)
            }
        }
    }

    async fn probe(&self, env: &ProcessEnv, home: &Path) -> Result<(String, String), ProbeFailure> {
        let executables = resolve_executables(self.binary, env);
        if executables.is_empty() {
            return Err(ProbeFailure::Missing);
        }
        for executable in executables {
            let Some(version) = version_of(&executable, env, home).await else {
                continue;
            };
            if let Some(minimum) = self.min_version {
                if crate::model_manifest::compare_semver(&version, minimum).is_lt() {
                    continue;
                }
            }
            if self.requires_acp_help && !acp_help(&executable, env, home).await {
                continue;
            }
            return Ok((executable, version));
        }
        Err(ProbeFailure::NotStarting)
    }
}

fn path_delimiter() -> char {
    if cfg!(windows) {
        ';'
    } else {
        ':'
    }
}

pub(super) fn host_home() -> Option<PathBuf> {
    let value = if cfg!(windows) {
        std::env::var_os("USERPROFILE").or_else(|| std::env::var_os("HOME"))
    } else {
        std::env::var_os("HOME")
    };
    value.filter(|value| !value.is_empty()).map(PathBuf::from)
}

fn home_directory(env: &ProcessEnv) -> Option<PathBuf> {
    let home = if cfg!(windows) {
        env.iter()
            .rev()
            .find(|(name, _)| name.eq_ignore_ascii_case("USERPROFILE"))
            .map(|(_, value)| value.as_str())
    } else {
        env.get("HOME").map(String::as_str)
    }
    .map(str::trim)
    .filter(|value| !value.is_empty())
    .map(PathBuf::from);
    home.or_else(host_home)
}

fn resolve_executables(command: &str, env: &ProcessEnv) -> Vec<String> {
    let Some(path) = (if cfg!(windows) {
        env.iter()
            .find(|(name, _)| name.eq_ignore_ascii_case("PATH"))
            .map(|(_, value)| value.as_str())
    } else {
        env.get("PATH").map(String::as_str)
    }) else {
        return Vec::new();
    };
    let candidates = command_candidates(command, env);
    let delimiter = path_delimiter();
    let current = std::env::current_dir().ok();
    let mut seen_entries = Vec::new();
    let mut found = Vec::new();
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
                let executable = path.display().to_string();
                if !found.contains(&executable) {
                    found.push(executable);
                }
            }
        }
    }
    found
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

async fn run_probe_command(
    executable: &str,
    args: &[&str],
    env: &ProcessEnv,
    home: &Path,
) -> Option<(bool, String)> {
    let mut command = if args == ["--version"] {
        version_command(executable)
    } else {
        let mut command = Command::new(executable);
        command.args(args);
        command
    };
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
            let mut text = String::from_utf8_lossy(&stdout).into_owned();
            text.push('\n');
            text.push_str(&String::from_utf8_lossy(&stderr));
            Some((status.success(), text))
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

async fn version_of(executable: &str, env: &ProcessEnv, home: &Path) -> Option<String> {
    let (success, text) = run_probe_command(executable, &["--version"], env, home).await?;
    if !success {
        return None;
    }
    Some(
        VERSION_PATTERN
            .find(&text)
            .map(|found| found.as_str().to_owned())
            .unwrap_or_default(),
    )
    .filter(|version| !version.is_empty())
}

async fn acp_help(executable: &str, env: &ProcessEnv, home: &Path) -> bool {
    run_probe_command(executable, &["acp", "--help"], env, home)
        .await
        .is_some_and(|(success, _)| success)
}

impl Vendor {
    async fn run_installer(&self, env: &ProcessEnv, home: &Path) -> Result<(), String> {
        let mut command = if cfg!(windows) {
            let mut command = Command::new("powershell.exe");
            command.args([
                "-NoProfile",
                "-NonInteractive",
                "-ExecutionPolicy",
                "Bypass",
                "-Command",
                self.install_windows,
            ]);
            command
        } else {
            let mut command = Command::new("/bin/sh");
            command.args(["-c", self.install_posix]);
            command
        };
        configure_command(&mut command, env, home);
        command
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true);
        let start_failed = format!("Could not run the {} installer.", self.display);
        let mut child = command.spawn().map_err(|_| start_failed.clone())?;
        let mut tree = attach_tree(&child);
        match tokio::time::timeout(SCRIPT_TIMEOUT, child.wait()).await {
            Ok(Ok(status)) => {
                tree.disarm();
                if status.success() {
                    Ok(())
                } else if let Some(code) = status.code() {
                    Err(format!(
                        "The {} installer failed (exit code {code}).",
                        self.display
                    ))
                } else {
                    Err(format!("The {} installer failed.", self.display))
                }
            }
            Ok(Err(_)) => {
                terminate(&mut child, &mut tree).await;
                Err(start_failed)
            }
            Err(_) => {
                terminate(&mut child, &mut tree).await;
                Err(format!(
                    "The {} installer took too long and was stopped.",
                    self.display
                ))
            }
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
    #[test]
    fn with_vendor_paths_adds_the_install_directory_once() {
        let home = Path::new("/tmp/t3-vendor-home");
        let directory = home.join(".local").join("bin").display().to_string();
        let env = env_with(home, "/usr/bin:/bin");
        let with = with_vendor_paths(&env);
        assert_eq!(with["PATH"], format!("/usr/bin:/bin:{directory}"));
        assert_eq!(with_vendor_paths(&with)["PATH"], with["PATH"]);

        let mut custom = env_with(home, "/bin::/bin:");
        assert_eq!(
            with_vendor_paths(&custom)["PATH"],
            format!("/bin::/bin::{directory}")
        );
        custom.insert("PATH".into(), format!("{directory}/:/bin:"));
        assert_eq!(with_vendor_paths(&custom), custom);
        custom.remove("PATH");
        assert_eq!(with_vendor_paths(&custom), custom);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn codex_install_runs_the_fixed_vendor_script_then_verifies() {
        let root = tempfile::tempdir().unwrap();
        let home = root.path().join("home");
        let tools = root.path().join("tools");
        std::fs::create_dir_all(&home).unwrap();
        std::fs::create_dir_all(&tools).unwrap();
        let home = std::fs::canonicalize(&home).unwrap();
        let log = root.path().join("install-log");
        executable(
            &tools.join("curl"),
            "#!/bin/sh\nset -eu\nprintf 'curl %s\\n' \"$*\" >> \"$T3_TEST_LOG\"\nprintf '%s\\n' 'echo fake-codex-script'\n",
        );
        executable(
            &tools.join("sh"),
            r#"#!/bin/sh
set -eu
printf 'sh env=%s stdin=%s\n' "${CODEX_NON_INTERACTIVE-unset}" "$(cat)" >> "$T3_TEST_LOG"
mkdir -p "$HOME/.local/bin"
cat > "$HOME/.local/bin/codex" <<'SCRIPT'
#!/bin/sh
if [ "$1" = --version ]; then printf 'codex-cli 0.166.0\n'; exit 0; fi
exit 1
SCRIPT
chmod +x "$HOME/.local/bin/codex"
"#,
        );
        let tools_path = format!("{}:/usr/bin:/bin", tools.display());
        let env = Vendor::codex().with_vendor_path(&env_with(&home, &tools_path));
        let mut env = env;
        env.insert("T3_TEST_LOG".into(), log.display().to_string());
        env.insert("T3_TEST_UNTRUSTED".into(), "'; touch /pwned; echo '".into());
        let mut steps = Vec::new();
        let (path, version) = Vendor::codex()
            .install(&env, |step| steps.push(step))
            .await
            .unwrap();
        assert_eq!(steps, [Step::Downloading, Step::Verifying]);
        assert_eq!(version, "0.166.0");
        assert_eq!(
            path,
            home.join(".local")
                .join("bin")
                .join("codex")
                .display()
                .to_string()
        );
        let log = std::fs::read_to_string(&log).unwrap();
        assert!(
            log.contains("curl -fsSL https://chatgpt.com/codex/install.sh"),
            "{log}"
        );
        assert!(
            log.contains("sh env=1 stdin=echo fake-codex-script"),
            "{log}"
        );
        assert!(!log.contains("pwned"));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn antigravity_install_requires_a_compatible_cli() {
        let root = tempfile::tempdir().unwrap();
        let home = root.path().join("home");
        let tools = root.path().join("tools");
        std::fs::create_dir_all(&home).unwrap();
        std::fs::create_dir_all(&tools).unwrap();
        let home = std::fs::canonicalize(&home).unwrap();
        executable(
            &tools.join("curl"),
            "#!/bin/sh\nprintf '%s\\n' 'echo fake-agy-script'\n",
        );
        let tools_path = format!("{}:/usr/bin:/bin", tools.display());
        let env = Vendor::antigravity().with_vendor_path(&env_with(&home, &tools_path));

        executable(
            &tools.join("bash"),
            "#!/bin/sh\nset -eu\ncat >/dev/null\nmkdir -p \"$HOME/.local/bin\"\ncat > \"$HOME/.local/bin/agy\" <<'SCRIPT'\n#!/bin/sh\nif [ \"$1\" = --version ]; then printf 'agy_acp_server_1.5.22\\n'; exit 0; fi\nif [ \"$1\" = acp ] && [ \"$2\" = --help ]; then exit 0; fi\nexit 1\nSCRIPT\nchmod +x \"$HOME/.local/bin/agy\"\n",
        );
        let mut steps = Vec::new();
        let (path, version) = Vendor::antigravity()
            .install(&env, |step| steps.push(step))
            .await
            .unwrap();
        assert_eq!(steps, [Step::Downloading, Step::Verifying]);
        assert_eq!(version, "1.5.22");
        assert_eq!(
            path,
            home.join(".local")
                .join("bin")
                .join("agy")
                .display()
                .to_string()
        );
        std::fs::remove_file(home.join(".local").join("bin").join("agy")).unwrap();

        // A version older than 1.5.1 is not compatible with T3 Code.
        let tools_path = format!("{}:/usr/bin:/bin", tools.display());
        let env = Vendor::antigravity().with_vendor_path(&env_with(&home, &tools_path));
        executable(
            &tools.join("bash"),
            "#!/bin/sh\nset -eu\ncat >/dev/null\ncat > \"$HOME/.local/bin/agy\" <<'SCRIPT'\n#!/bin/sh\nif [ \"$1\" = --version ]; then printf 'agy_acp_server_1.5.0\\n'; exit 0; fi\nexit 0\nSCRIPT\nchmod +x \"$HOME/.local/bin/agy\"\n",
        );
        let error = Vendor::antigravity()
            .install(&env, |_| {})
            .await
            .unwrap_err();
        assert_eq!(error, "No compatible Antigravity CLI is on PATH.");
        std::fs::remove_file(home.join(".local").join("bin").join("agy")).unwrap();

        // A CLI whose ACP command cannot start is also rejected.
        executable(
            &tools.join("bash"),
            "#!/bin/sh\nset -eu\ncat >/dev/null\ncat > \"$HOME/.local/bin/agy\" <<'SCRIPT'\n#!/bin/sh\nif [ \"$1\" = --version ]; then printf 'agy_acp_server_1.5.22\\n'; exit 0; fi\nexit 1\nSCRIPT\nchmod +x \"$HOME/.local/bin/agy\"\n",
        );
        let error = Vendor::antigravity()
            .install(&env, |_| {})
            .await
            .unwrap_err();
        assert_eq!(error, "No compatible Antigravity CLI is on PATH.");
    }
}
