use std::{
    env, fs,
    net::IpAddr,
    path::{Path, PathBuf},
};

/// Paths shared by the TypeScript server and the Rust replacement.
/// `base_dir` is the user-facing T3 home. Mutable runtime state lives below
/// `userdata`, matching ServerConfig.deriveServerPaths in the reference.
#[derive(Clone, Debug)]
pub struct ServerPaths {
    pub base_dir: PathBuf,
    pub state_dir: PathBuf,
    pub settings: PathBuf,
    pub keybindings: PathBuf,
    pub themes: PathBuf,
    pub caches: PathBuf,
    pub worktrees: PathBuf,
    pub attachments: PathBuf,
    pub browser_artifacts: PathBuf,
    pub logs: PathBuf,
    pub provider_logs: PathBuf,
    pub terminal_logs: PathBuf,
    pub secrets: PathBuf,
    pub environment_id: PathBuf,
    pub anonymous_id: PathBuf,
    pub runtime_state: PathBuf,
    /// Fork addition: where `statev2.sqlite` and `ferrum-private.sqlite` live
    /// (`--database-dir`, `T3CODE_DATABASE_DIR`). The state directory unless set.
    /// Open the databases through [`Self::statev2_database`] and
    /// [`Self::private_database`], never by joining a name to `state_dir`.
    pub database_dir: PathBuf,
    /// The live backup may be outside the home, even if periodic copies are disabled.
    pub live_backup_dir: Option<PathBuf>,
}

impl ServerPaths {
    /// The shared orchestration database, `statev2.sqlite`.
    pub fn statev2_database(&self) -> PathBuf {
        self.database_dir.join(crate::statev2::FILE_NAME)
    }

    /// This server's private store, `ferrum-private.sqlite`.
    pub fn private_database(&self) -> PathBuf {
        self.database_dir.join(crate::private_store::FILE_NAME)
    }

    /// Where the databases' own copies go (pre-migration backups, by default the live
    /// backup): beside the databases when they sit in the state directory, as before,
    /// otherwise `<state dir>/backups`, so they stay with the rest of the home.
    pub fn database_backups(&self) -> PathBuf {
        if self.database_dir == self.state_dir {
            self.database_dir.clone()
        } else {
            self.state_dir.join("backups")
        }
    }

    /// Whether the databases live outside the state directory.
    pub fn database_dir_is_separate(&self) -> bool {
        self.database_dir != self.state_dir
    }

    /// These paths with the databases in `database_dir` (`None`: the state directory).
    pub fn with_database_dir(mut self, database_dir: Option<PathBuf>) -> Self {
        self.database_dir = database_dir.unwrap_or_else(|| self.state_dir.clone());
        self
    }

    pub fn from_base(base_dir: impl Into<PathBuf>) -> Self {
        let base_dir = base_dir.into();
        let state_dir = base_dir.join("userdata");
        let logs = state_dir.join("logs");
        Self {
            base_dir: base_dir.clone(),
            state_dir: state_dir.clone(),
            settings: state_dir.join("settings.json"),
            keybindings: state_dir.join("keybindings.json"),
            themes: state_dir.join("themes"),
            caches: base_dir.join("caches"),
            worktrees: base_dir.join("worktrees"),
            attachments: state_dir.join("attachments"),
            browser_artifacts: state_dir.join("browser-artifacts"),
            provider_logs: logs.join("provider"),
            terminal_logs: logs.join("terminals"),
            logs,
            secrets: state_dir.join("secrets"),
            environment_id: state_dir.join("environment-id"),
            anonymous_id: state_dir.join("anonymous-id"),
            runtime_state: state_dir.join("server-runtime.json"),
            database_dir: state_dir,
            live_backup_dir: None,
        }
    }

    /// Construct paths when an embedding caller already resolved the state
    /// directory (`--data-dir`). A directory named `userdata` or `dev` is the
    /// reference layout, so its parent is the base. Any other data directory
    /// is self-contained: base-level paths (`caches`, `worktrees`, scratch and
    /// projects roots) live inside it rather than beside it, where the server
    /// may have no permission to write (`--data-dir /data` used to need `/caches`).
    pub fn from_state_dir(state_dir: impl Into<PathBuf>) -> Self {
        let state_dir = state_dir.into();
        let base_dir = state_base_dir(&state_dir).to_path_buf();
        let mut paths = Self::from_base(base_dir);
        paths.state_dir = state_dir.clone();
        paths.settings = state_dir.join("settings.json");
        paths.keybindings = state_dir.join("keybindings.json");
        paths.themes = state_dir.join("themes");
        paths.attachments = state_dir.join("attachments");
        paths.browser_artifacts = state_dir.join("browser-artifacts");
        paths.logs = state_dir.join("logs");
        paths.provider_logs = paths.logs.join("provider");
        paths.terminal_logs = paths.logs.join("terminals");
        paths.secrets = state_dir.join("secrets");
        paths.environment_id = state_dir.join("environment-id");
        paths.anonymous_id = state_dir.join("anonymous-id");
        paths.runtime_state = state_dir.join("server-runtime.json");
        paths.database_dir = state_dir;
        paths
    }

    pub fn ensure(&self) -> anyhow::Result<()> {
        for path in [
            &self.state_dir,
            &self.themes,
            &self.caches,
            &self.worktrees,
            &self.attachments,
            &self.browser_artifacts,
            &self.logs,
            &self.provider_logs,
            &self.terminal_logs,
            &self.secrets,
        ] {
            fs::create_dir_all(path)?;
        }
        create_private_dir(&self.database_dir)?;
        Ok(())
    }
}

/// Creates `dir` (and its parents) and, when it is new, gives it mode 700: it holds
/// the databases, credentials included.
pub fn create_private_dir(dir: &Path) -> std::io::Result<()> {
    if dir.is_dir() {
        return Ok(());
    }
    let mut builder = fs::DirBuilder::new();
    builder.recursive(true);
    #[cfg(unix)]
    std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
    builder.create(dir)
}

/// The T3 home for a state directory: the parent of a reference-layout
/// `userdata` or `dev` directory, otherwise the state directory itself.
pub fn state_base_dir(state_dir: &Path) -> &Path {
    if state_dir
        .file_name()
        .is_some_and(|name| name == "userdata" || name == "dev")
    {
        state_dir.parent().unwrap_or(state_dir)
    } else {
        state_dir
    }
}

#[derive(Clone, Debug, Default)]
pub struct RuntimeConfig {
    pub mode: String,
    pub host: Option<IpAddr>,
    /// The host the operator asked for (`--listen`, `--host`/`T3CODE_HOST`
    /// or the desktop bootstrap), as opposed to [`Self::host`], which always
    /// names the bound address. `None` when the default bind was used, like
    /// the reference's unset `config.host`; it decides the runtime record's
    /// `host` and `origin`.
    pub requested_host: Option<IpAddr>,
    /// Explicit desktop listeners alongside loopback. None preserves standalone binding.
    pub private_hosts: Option<Vec<std::net::Ipv4Addr>>,
    pub port: Option<u16>,
    pub no_browser: Option<bool>,
    pub auto_bootstrap_project_from_cwd: Option<bool>,
    pub log_websocket_events: Option<bool>,
    pub tailscale_serve: Option<bool>,
    pub tailscale_serve_port: Option<u16>,
    pub dev_allowed_origins: Vec<String>,
    /// Built web client to serve at `/` (the reference's `staticDir`).
    pub static_dir: Option<PathBuf>,
    /// Fork addition: whether start-up migrates an older `statev2.sqlite`
    /// (`--migrate-database`, `T3CODE_MIGRATE_DATABASE`), and the copy the caller
    /// already took (`--database-backup`, `T3CODE_DATABASE_BACKUP`).
    pub older_database: crate::statev2::OlderDatabase,
    /// Fork addition: where the databases live (`--database-dir`,
    /// `T3CODE_DATABASE_DIR`). `None`: the state directory.
    pub database_dir: Option<PathBuf>,
    /// Fork addition: the live backup (`--database-live-backup-dir`,
    /// `--database-live-backup-interval`).
    pub live_backup: LiveBackupConfig,
}

/// Fork addition: periodic copies of the databases ([`crate::database_location`]).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LiveBackupConfig {
    /// `--database-live-backup-dir`, `T3CODE_DATABASE_LIVE_BACKUP_DIR`. `None`:
    /// `<state dir>/backups/live` when the database dir is separate, otherwise no backup.
    pub dir: Option<PathBuf>,
    /// `--database-live-backup-interval`, `T3CODE_DATABASE_LIVE_BACKUP_INTERVAL`, in
    /// seconds. 0 turns the live backup off (start-up still restores from its directory).
    pub interval_seconds: u64,
}

/// The live backup's default interval: 15 minutes.
pub const DEFAULT_LIVE_BACKUP_INTERVAL_SECONDS: u64 = 900;

impl Default for LiveBackupConfig {
    fn default() -> Self {
        Self {
            dir: None,
            interval_seconds: DEFAULT_LIVE_BACKUP_INTERVAL_SECONDS,
        }
    }
}

impl LiveBackupConfig {
    /// The live backup directory for `paths`, when there is one.
    pub fn resolve_dir(&self, paths: &ServerPaths) -> Option<PathBuf> {
        self.dir.clone().or_else(|| {
            paths
                .database_dir_is_separate()
                .then(|| paths.state_dir.join("backups").join("live"))
        })
    }
}

fn bool_env(name: &str) -> Option<bool> {
    env::var(name)
        .ok()
        .and_then(|v| match v.trim().to_ascii_lowercase().as_str() {
            "1" | "true" | "yes" | "on" => Some(true),
            "0" | "false" | "no" | "off" => Some(false),
            _ => None,
        })
}

fn path_env(name: &str) -> Option<PathBuf> {
    env::var_os(name)
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
}

impl RuntimeConfig {
    pub fn load() -> anyhow::Result<Self> {
        let dev_allowed_origins = env::var("T3CODE_DEV_ALLOWED_ORIGINS")
            .unwrap_or_default()
            .split(',')
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .map(str::to_owned)
            .collect();
        let host = env::var("T3CODE_HOST").ok().and_then(|v| v.parse().ok());
        Ok(Self {
            mode: env::var("T3CODE_MODE").unwrap_or_else(|_| "web".into()),
            host,
            requested_host: host,
            private_hosts: None,
            port: env::var("T3CODE_PORT").ok().and_then(|v| v.parse().ok()),
            no_browser: bool_env("T3CODE_NO_BROWSER"),
            auto_bootstrap_project_from_cwd: bool_env("T3CODE_AUTO_BOOTSTRAP_PROJECT_FROM_CWD"),
            log_websocket_events: bool_env("T3CODE_LOG_WS_EVENTS"),
            tailscale_serve: bool_env("T3CODE_TAILSCALE_SERVE"),
            tailscale_serve_port: env::var("T3CODE_TAILSCALE_SERVE_PORT")
                .ok()
                .and_then(|v| v.parse().ok()),
            dev_allowed_origins,
            static_dir: env::var_os("T3CODE_STATIC_DIR")
                .filter(|v| !v.is_empty())
                .map(PathBuf::from),
            older_database: older_database(
                bool_env("T3CODE_MIGRATE_DATABASE").unwrap_or(false),
                env::var_os("T3CODE_DATABASE_BACKUP")
                    .filter(|v| !v.is_empty())
                    .map(PathBuf::from),
            ),
            database_dir: path_env("T3CODE_DATABASE_DIR"),
            live_backup: LiveBackupConfig {
                dir: path_env("T3CODE_DATABASE_LIVE_BACKUP_DIR"),
                interval_seconds: env::var("T3CODE_DATABASE_LIVE_BACKUP_INTERVAL")
                    .ok()
                    .and_then(|v| v.trim().parse().ok())
                    .unwrap_or(DEFAULT_LIVE_BACKUP_INTERVAL_SECONDS),
            },
        })
    }
}

/// [`RuntimeConfig::older_database`] from the flag and the caller's backup, which means
/// nothing without the flag.
pub fn older_database(migrate: bool, backup: Option<PathBuf>) -> crate::statev2::OlderDatabase {
    if migrate {
        crate::statev2::OlderDatabase::Migrate { backup }
    } else {
        crate::statev2::OlderDatabase::Refuse
    }
}

pub fn default_base_dir() -> PathBuf {
    env::var_os("T3CODE_HOME")
        .map(PathBuf::from)
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| dirs_home().join(".t3"))
}

pub(crate) fn dirs_home() -> PathBuf {
    env::var_os("HOME")
        .map(PathBuf::from)
        .or_else(|| env::var_os("USERPROFILE").map(PathBuf::from))
        .unwrap_or_else(|| Path::new(".").to_path_buf())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn derives_reference_layout_from_base_and_state_dirs() {
        let base = ServerPaths::from_base("/tmp/t3-home");
        assert_eq!(base.state_dir, PathBuf::from("/tmp/t3-home/userdata"));
        assert_eq!(
            base.settings,
            PathBuf::from("/tmp/t3-home/userdata/settings.json")
        );
        assert_eq!(base.caches, PathBuf::from("/tmp/t3-home/caches"));
        let state = ServerPaths::from_state_dir("/tmp/t3-home/userdata");
        assert_eq!(state.base_dir, PathBuf::from("/tmp/t3-home"));
        assert_eq!(
            state.terminal_logs,
            PathBuf::from("/tmp/t3-home/userdata/logs/terminals")
        );
    }

    #[test]
    fn keeps_base_level_paths_inside_a_self_contained_data_dir() {
        let paths = ServerPaths::from_state_dir("/data");
        assert_eq!(paths.base_dir, PathBuf::from("/data"));
        assert_eq!(paths.caches, PathBuf::from("/data/caches"));
        assert_eq!(paths.worktrees, PathBuf::from("/data/worktrees"));
        assert_eq!(paths.settings, PathBuf::from("/data/settings.json"));
        let dev = ServerPaths::from_state_dir("/tmp/t3-home/dev");
        assert_eq!(dev.caches, PathBuf::from("/tmp/t3-home/caches"));
    }
}
