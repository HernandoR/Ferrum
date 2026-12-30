//! Integrated terminal browser helper. A same-user local socket lets the CLI
//! request a preview without exporting server credentials to the shell.
use std::path::Path;
#[cfg(target_os = "linux")]
use std::{io, time::Duration};

#[cfg(target_os = "linux")]
pub(crate) struct Listener {
    task: tokio::task::JoinHandle<()>,
    socket: std::path::PathBuf,
}

#[cfg(target_os = "linux")]
impl Drop for Listener {
    fn drop(&mut self) {
        self.task.abort();
        let _ = std::fs::remove_file(&self.socket);
    }
}

#[cfg(target_os = "linux")]
pub(crate) fn listen(state: &std::sync::Arc<crate::AppState>) -> io::Result<Listener> {
    use std::{
        fs,
        io::Write,
        os::unix::fs::{FileTypeExt, PermissionsExt},
    };
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let bin = state.paths.state_dir.join("bin");
    let path = bin.join("t3-browser");
    if path
        .to_string_lossy()
        .contains(|c: char| c.is_whitespace() || "'\"\\`$".contains(c))
    {
        return Err(io::Error::other("unsafe BROWSER path"));
    }
    fs::create_dir_all(&bin)?;
    let socket = bin.join("preview.sock");
    if fs::symlink_metadata(&socket).is_ok_and(|m| m.file_type().is_socket()) {
        fs::remove_file(&socket)?;
    }
    let listener = tokio::net::UnixListener::bind(&socket)?;
    fs::set_permissions(&socket, fs::Permissions::from_mode(0o600))?;
    let quote = |p: &Path| format!("'{}'", p.to_string_lossy().replace('\'', "'\\''"));
    let mut file = tempfile::NamedTempFile::new_in(&bin)?;
    writeln!(
        file,
        "#!/bin/sh\nexec {} browser open --data-dir {} \"$@\"",
        quote(&std::env::current_exe()?),
        quote(&state.paths.state_dir)
    )?;
    file.as_file()
        .set_permissions(fs::Permissions::from_mode(0o755))?;
    file.persist(path)?;
    let state = std::sync::Arc::downgrade(state);
    let task = tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            // SAFETY: geteuid has no preconditions.
            if stream.peer_cred().map(|p| p.uid()).ok() != Some(unsafe { libc::geteuid() }) {
                continue;
            }
            let Some(state) = state.upgrade() else { break };
            tokio::spawn(async move {
                let _ = tokio::time::timeout(Duration::from_secs(30), async {
                    let mut bytes = Vec::new();
                    (&mut stream).take(32769).read_to_end(&mut bytes).await?;
                    if bytes.len() > 32768 {
                        return Ok::<_, io::Error>(());
                    }
                    let response = crate::environment_http::preview_open(
                        axum::extract::State(state),
                        bytes.into(),
                    )
                    .await;
                    let body = axum::body::to_bytes(response.into_body(), 1024)
                        .await
                        .map_err(io::Error::other)?;
                    stream.write_all(&body).await
                })
                .await;
            });
        }
    });
    Ok(Listener { task, socket })
}

#[cfg(target_os = "linux")]
fn in_app(dir: &Path, url: &str) -> io::Result<bool> {
    use std::io::{Read, Write};
    let thread = std::env::var("T3CODE_THREAD_ID").unwrap_or_default();
    if thread.trim().is_empty() {
        return Ok(false);
    }
    let mut socket = std::os::unix::net::UnixStream::connect(dir.join("bin/preview.sock"))?;
    socket.set_read_timeout(Some(Duration::from_secs(30)))?;
    socket.set_write_timeout(Some(Duration::from_secs(5)))?;
    socket.write_all(
        serde_json::json!({"threadId":thread,"url":url})
            .to_string()
            .as_bytes(),
    )?;
    socket.shutdown(std::net::Shutdown::Write)?;
    let response: serde_json::Value = serde_json::from_reader(socket.take(1024))?;
    Ok(response["target"] == "app")
}

pub fn open(args: &[String]) -> i32 {
    let mut args = args.iter();
    let mut dir = crate::config::default_base_dir().join("userdata");
    let mut url = None;
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--data-dir" | "--base-dir" => {
                let Some(value) = args.next() else { return 2 };
                dir = Path::new(value).to_owned();
                if arg == "--base-dir" {
                    dir.push("userdata")
                }
            }
            s if !s.starts_with('-') && url.is_none() => url = Some(s),
            _ => return 2,
        }
    }
    let Some(url) = url else { return 2 };
    #[cfg(not(target_os = "linux"))]
    let _ = dir;
    #[cfg(target_os = "linux")]
    if in_app(&dir, url).unwrap_or(false) {
        eprintln!("Opened in T3 Code's browser. If the page does not load, use this URL: {url}");
        return 0;
    }
    let launcher = match std::env::consts::OS {
        "macos" => Some("open"),
        "windows" => Some("explorer"),
        _ if ["DISPLAY", "WAYLAND_DISPLAY"]
            .iter()
            .any(|k| std::env::var(k).is_ok_and(|v| !v.trim().is_empty())) =>
        {
            Some("xdg-open")
        }
        _ => None,
    };
    let launched = launcher.is_some_and(|name| {
        let mut command = std::process::Command::new(name);
        for (key, _) in std::env::vars_os() {
            if key.eq_ignore_ascii_case("BROWSER") {
                command.env_remove(key);
            }
        }
        command
            .arg(url)
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn()
            .is_ok()
    });
    if launched {
        eprintln!("Opened in this host's default browser. If no page opens, use this URL: {url}");
    } else {
        eprintln!("No browser could open the page. Use this URL: {url}");
    }
    0
}
