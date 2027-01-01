//! agy usage reads a CLI home, while ACP keeps a separate login per instance.
use super::ProcessEnv;
use serde_json::{json, Value};
use std::{path::Path, time::Duration};
use time::{format_description::well_known::Rfc3339, OffsetDateTime};

fn failed(at: &str) -> Value {
    super::super::unavailable_usage(at, "probeFailed", Some("Could not read Antigravity quota."))
}

fn parse(stdout: &str, at: &str) -> Value {
    let Ok(data) = serde_json::from_str::<Value>(stdout) else {
        return failed(at);
    };
    if data["status"] != "SUCCESS" || data["command"]["name"] != "usage" {
        return failed(at);
    }
    let Some(groups) = data["command"]["data"]["groups"].as_array() else {
        return failed(at);
    };
    let mut windows = Vec::new();
    for group in groups {
        for bucket in group["buckets"].as_array().into_iter().flatten() {
            let Some(id) = bucket["id"].as_str().filter(|s| !s.trim().is_empty()) else {
                continue;
            };
            let Some(left) = bucket["remaining_fraction"].as_f64() else {
                continue;
            };
            let reset = bucket["reset_time"]
                .as_str()
                .and_then(|s| OffsetDateTime::parse(s, &Rfc3339).ok())
                .filter(|t| t.unix_timestamp() > 0);
            let (kind, duration) = match bucket["window"].as_str() {
                Some("5h") => ("session", Some(300)),
                Some("weekly") => ("weekly", Some(10080)),
                None | Some("") if reset.is_none() && left >= 1.0 => continue,
                _ => ("other", None),
            };
            let family = group["name"]
                .as_str()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| {
                    if id.starts_with("3p-") {
                        "Claude and GPT"
                    } else {
                        "Gemini"
                    }
                });
            let label = if kind == "other" {
                bucket["name"].as_str().unwrap_or("quota")
            } else {
                kind
            };
            let mut window = json!({"id":id,"kind":kind,"label":format!("{family} · {label}"),
                "usedPercent":super::super::js_number(super::super::clamp_percent((1.0-left)*100.0))});
            if let Some(minutes) = duration {
                window["windowDurationMins"] = json!(minutes);
            }
            if reset.is_some() {
                window["resetsAt"] = bucket["reset_time"].clone();
            }
            windows.push(window);
        }
    }
    if windows.is_empty() {
        if groups.iter().any(|g| {
            g["description"].as_str().is_some_and(|d| {
                d.to_ascii_lowercase()
                    .contains("contact your administrator for usage details")
            })
        }) {
            return super::super::unavailable_usage(
                at,
                "unsupported",
                Some("Ask your administrator for Antigravity usage details."),
            );
        }
        return failed(at);
    }
    super::super::usage_limits(at, windows)
}

pub(super) async fn read(executable: &Path, profile: &Path, base: &ProcessEnv, at: &str) -> Value {
    let source = profile.join("antigravity-acp");
    let marker = "antigravity-oauth-token-unified-session";
    let unified = matches!(
        base.get("AGY_UNIFIED_LOGIN")
            .map(|v| v.trim().to_ascii_lowercase())
            .as_deref(),
        None | Some("" | "1" | "true" | "on")
    ) && source.join(marker).is_file();
    let name = if unified {
        "antigravity-oauth-token-unified"
    } else {
        "antigravity-oauth-token"
    };
    let token = source.join(name);
    if !token.symlink_metadata().is_ok_and(|m| m.is_file()) {
        return super::super::unavailable_usage(at, "unsupported", Some(super::SIGN_IN_MESSAGE));
    }
    // Never let a missing token fall back to the terminal account or OS keychain.
    let mut builder = tempfile::Builder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        builder.permissions(std::fs::Permissions::from_mode(0o700));
    }
    let Ok(home) = builder.prefix("agy-usage-").tempdir() else {
        return failed(at);
    };
    let root = home.path();
    let cli = root.join(".gemini/antigravity-cli");
    if std::fs::create_dir_all(&cli).is_err()
        || std::fs::copy(token, cli.join(name)).is_err()
        || (unified && std::fs::write(cli.join(marker), "").is_err())
    {
        return failed(at);
    }
    let mut env: ProcessEnv = base
        .iter()
        .filter(|(k, _)| {
            matches!(
                k.to_ascii_uppercase().as_str(),
                "PATH"
                    | "SYSTEMROOT"
                    | "WINDIR"
                    | "PATHEXT"
                    | "HTTPS_PROXY"
                    | "HTTP_PROXY"
                    | "NO_PROXY"
                    | "SSL_CERT_FILE"
                    | "SSL_CERT_DIR"
                    | "AGY_UNIFIED_LOGIN"
            )
        })
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    for key in [
        "HOME",
        "USERPROFILE",
        "LOCALAPPDATA",
        "APPDATA",
        "TMPDIR",
        "TEMP",
        "TMP",
    ] {
        env.insert(key.into(), root.display().to_string());
    }
    env.insert(
        "GEMINI_HOME".into(),
        root.join(".gemini").display().to_string(),
    );
    env.insert("AGY_CLI_FORCE_FILE_TOKEN_STORAGE".into(), "1".into());
    env.insert("AGY_CLI_DISABLE_AUTO_UPDATE".into(), "true".into());
    env.insert("SSH_CONNECTION".into(), "127.0.0.1 0 127.0.0.1 0".into());
    let args = [
        "--log-file".into(),
        root.join("usage.log").display().to_string(),
        "usage".into(),
        "--json".into(),
    ];
    match super::super::run_collect(
        &executable.display().to_string(),
        &args,
        &env,
        root,
        Duration::from_secs(15),
    )
    .await
    {
        Ok(result) if result.code == 0 => parse(&result.stdout, at),
        Ok(result)
            if result
                .stderr
                .to_ascii_lowercase()
                .contains("please sign in") =>
        {
            super::super::unavailable_usage(at, "unsupported", Some(super::SIGN_IN_MESSAGE))
        }
        _ => failed(at),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn report(groups: Value) -> String {
        json!({"status":"SUCCESS","command":{"name":"usage","data":{"groups":groups}}}).to_string()
    }

    #[test]
    fn parses_quota_by_family_and_skips_placeholders() {
        let data = report(json!([
          {"name":"Gemini Models","buckets":[
            {"id":"gemini-weekly","window":"weekly","remaining_fraction":0.25,"reset_time":"2027-01-02T00:00:00Z"},
            {"id":"gemini-5h","window":"5h","remaining_fraction":0},
            {"id":"empty","remaining_fraction":1},{"id":"missing"}]},
          {"name":"Claude and GPT models","buckets":[
            {"id":"3p-5h","window":"5h","remaining_fraction":1,"reset_time":"1970-01-01T00:00:00Z"}]}
        ]));
        let limits = parse(&data, "now");
        let windows = limits["windows"].as_array().unwrap();
        assert_eq!(windows.len(), 3);
        assert_eq!(windows[0]["id"], "3p-5h");
        assert_eq!(windows[0]["usedPercent"], 0);
        assert!(windows[0].get("resetsAt").is_none());
        assert_eq!(windows[1]["usedPercent"], 100);
        assert_eq!(windows[1]["windowDurationMins"], 300);
        assert_eq!(windows[2]["usedPercent"], 75);
        assert_eq!(windows[2]["resetsAt"], "2027-01-02T00:00:00Z");
        assert_eq!(windows[2]["windowDurationMins"], 10080);
    }

    #[test]
    fn distinguishes_managed_accounts_from_failed_reads() {
        for data in ["invalid", "{}", &report(json!([]))] {
            assert_eq!(parse(data, "now")["unavailable"]["reason"], "probeFailed");
        }
        let data = report(
            json!([{"description":"Contact your administrator for usage details","buckets":[]}]),
        );
        let limits = parse(&data, "now");
        assert_eq!(limits["unavailable"]["reason"], "unsupported");
        assert!(limits["unavailable"]["message"].is_string());
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn probes_only_the_selected_profile_in_a_disposable_home() {
        use std::{fs, os::unix::fs::PermissionsExt};
        let profile = tempfile::tempdir().unwrap();
        let instance = super::super::profile_directory(profile.path(), "test");
        let acp = instance.join("antigravity-acp");
        fs::create_dir_all(&acp).unwrap();
        let exe = profile.path().join("agy");
        let env = ProcessEnv::from([("GEMINI_API_KEY".into(), "private".into())]);
        fs::write(&exe,r#"#!/bin/sh
set -eu
test "$3" = usage && test "$4" = --json || exit 2
test -z "${GEMINI_API_KEY:-}"
test "$AGY_CLI_FORCE_FILE_TOKEN_STORAGE" = 1
echo "$HOME" > "$0-home"
cd "$HOME/.gemini/antigravity-cli"
if test -e antigravity-oauth-token-unified-session; then
    test ! -e antigravity-oauth-token
    test "$(cat antigravity-oauth-token-unified)" = second
else
    test "$(cat antigravity-oauth-token)" = first
fi
echo '{"status":"SUCCESS","command":{"name":"usage","data":{"groups":[{"buckets":[{"id":"3p-5h","remaining_fraction":0.5,"window":"5h"}]}]}}}'
"#).unwrap();
        fs::set_permissions(&exe, fs::Permissions::from_mode(0o700)).unwrap();
        let probe = || read(&exe, &instance, &env, "now");
        assert_eq!(probe().await["unavailable"]["reason"], "unsupported");
        let record = exe.with_file_name("agy-home");
        assert!(!record.exists());
        fs::write(acp.join("antigravity-oauth-token"), "first").unwrap();
        let config = json!({"binaryPath":exe});
        let manifest = json!({});
        let check = |allowed| {
            super::super::check(
                &config,
                &env,
                "test",
                profile.path(),
                profile.path(),
                &manifest,
                None,
                allowed,
            )
        };
        assert_eq!(
            check(false).await.usage_limits.unwrap()["needsUsageAccess"],
            true
        );
        assert!(!record.exists());
        assert_eq!(
            check(true).await.usage_limits.unwrap()["windows"][0]["usedPercent"],
            50
        );
        fs::write(acp.join("antigravity-oauth-token-unified-session"), "").unwrap();
        assert_eq!(probe().await["unavailable"]["reason"], "unsupported");
        fs::write(acp.join("antigravity-oauth-token-unified"), "second").unwrap();
        assert_eq!(probe().await["windows"][0]["usedPercent"], 50);
        assert!(!Path::new(fs::read_to_string(record).unwrap().trim()).exists());
    }
}
