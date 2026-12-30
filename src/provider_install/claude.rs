//! Claude Code's vendor CLI install, using the shared `VendorCliInstallation`
//! path in [`super::vendor`].
use super::vendor::{Step, Vendor};
use crate::provider_status::ProcessEnv;

fn spec() -> Vendor {
    Vendor::claude()
}

pub(crate) async fn install(
    env: &ProcessEnv,
    progress: impl FnMut(Step),
) -> Result<(String, String), String> {
    spec().install(env, progress).await
}

pub(crate) fn with_vendor_path(env: &ProcessEnv) -> ProcessEnv {
    spec().with_vendor_path(env)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    use std::path::Path;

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
        let empty = with_vendor_path(&env_with(home, ""));
        assert_eq!(empty["PATH"], format!(":{directory}"));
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
        let mut steps = Vec::new();
        let (path, version) = install(&env, |step| steps.push(step)).await.unwrap();
        assert_eq!(version, "2.3.4");
        assert_eq!(path, bin.join("claude").display().to_string());
        assert!(steps.is_empty());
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
        let mut steps = Vec::new();
        let (path, version) = install(&env, |step| {
            steps.push(step);
            if step == Step::Verifying {
                std::fs::write(&callback, b"verifying").unwrap();
            }
        })
        .await
        .unwrap();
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
        let cwd = crate::provider_install::vendor::host_home()
            .unwrap()
            .canonicalize()
            .unwrap();
        let log = std::fs::read_to_string(&log).unwrap();
        assert_eq!(
            log,
            format!(
                "curl cwd={} args=-fsSL https://claude.ai/install.sh stdin=\n",
                cwd.display()
            )
        );
        let bash_log = std::fs::read_to_string(&bash_log).unwrap();
        assert_eq!(
            bash_log,
            format!(
                "bash cwd={} args= stdin=echo fake-install-script\n",
                cwd.display()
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
        let mut steps = Vec::new();
        let error = install(&env, |step| steps.push(step)).await.unwrap_err();
        assert_eq!(error, "The Claude Code installer failed (exit code 7).");
        assert!(!error.contains("LEAKED"));
        assert_eq!(steps, [Step::Downloading]);

        executable(&tools.join("bash"), "#!/bin/sh\ncat >/dev/null\nexit 0\n");
        let mut steps = Vec::new();
        let error = install(&env, |step| steps.push(step)).await.unwrap_err();
        assert_eq!(
            error,
            "The Claude Code installer finished, but T3 Code cannot find the CLI."
        );
        assert_eq!(steps, [Step::Downloading, Step::Verifying]);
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
        let mut steps = Vec::new();
        let error = install(&env, |step| steps.push(step)).await.unwrap_err();
        assert_eq!(
            error,
            "The Claude Code CLI was installed but does not start."
        );
        assert!(!error.contains("SECRET"));
        assert_eq!(steps, [Step::Downloading, Step::Verifying]);
    }
}
