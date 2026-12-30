use super::*;
use crate::{
    persistence::{DocumentStore, MemoryStore, WriteMode},
    settings::Settings,
    source_control_clone::{lookup_repository, prepare_clone, CloneInput},
};
use axum::{
    http::{HeaderMap, Uri},
    response::IntoResponse,
    Router,
};
use serde_json::{json, Value};
use std::{
    future::IntoFuture,
    path::Path,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{net::TcpListener, task::JoinHandle};

const TOKEN: &str = "synthetic-dc-token";

fn patch(settings: &Settings, config: Value) -> Result<Value, Value> {
    settings.update(
        &json!({"patch":{"sourceControlHosts":{(KIND):config}}}),
        true,
    )
}

fn fixture(url: &str) -> (Settings, Arc<MemoryStore>) {
    let docs = Arc::new(MemoryStore::new());
    let settings = Settings::open_plane(Path::new("/plane"), docs.clone(), None).unwrap();
    let response = patch(&settings, json!({"serverUrl": url, "accessToken":TOKEN})).unwrap();
    assert!(!response.to_string().contains(TOKEN));
    (settings, docs)
}

#[test]
fn credentials_are_private_scoped_to_the_deployment_and_removed_on_change() {
    let (settings, docs) = fixture("bb.test:8443/team/");
    let file = Path::new("/plane/settings.json");
    let secrets = Path::new("/plane/secrets");
    let disk = docs.read(file).unwrap();
    assert!(!String::from_utf8_lossy(&disk).contains(TOKEN));
    assert_eq!(docs.list(secrets).unwrap().len(), 1);
    let read = || settings.internal().unwrap()["sourceControlHosts"][KIND]["accessToken"].clone();
    let redacted =
        settings.client(false).unwrap()["sourceControlHosts"][KIND]["accessToken"].clone();
    assert_eq!(redacted, "••••••");
    assert_eq!(read(), TOKEN);
    patch(
        &settings,
        json!({"serverUrl":"https://BB.TEST:8443/team","accessToken":redacted}),
    )
    .unwrap();
    assert_eq!(read(), TOKEN);

    // A direct edit to settings.json must not resolve the sidecar on a new host.
    let mut moved: Value = serde_json::from_slice(&disk).unwrap();
    moved["sourceControlHosts"][KIND]["serverUrl"] = json!("https://other.test/team");
    docs.write(
        file,
        &serde_json::to_vec(&moved).unwrap(),
        WriteMode::Private,
    )
    .unwrap();
    assert_eq!(read(), "");
    docs.write(file, &disk, WriteMode::Private).unwrap();
    assert_eq!(read(), TOKEN);
    patch(&settings, json!({"serverUrl":"https://bb.test:8443/other"})).unwrap();
    assert_eq!(read(), "");
    assert!(docs.list(secrets).unwrap().is_empty());
    let reference = json!({"provider":"op","reference":"op://private/bitbucket/password"});
    patch(&settings, json!({"accessToken":reference})).unwrap();
    assert_eq!(
        settings.client(false).unwrap()["sourceControlHosts"][KIND]["accessToken"],
        redacted
    );
    patch(&settings, json!({"accessToken":redacted})).unwrap();
    assert_eq!(read(), reference);
    patch(
        &settings,
        json!({"serverUrl":"https://other.test","accessToken":reference}),
    )
    .unwrap();
    assert_eq!(read(), "");
    patch(
        &settings,
        json!({"serverUrl":"https://server.test","accessToken":"replacement"}),
    )
    .unwrap();
    assert_eq!(read(), "replacement");
    for invalid in [
        json!({"serverUrl":format!("https://user:{TOKEN}@example.test")}),
        json!({"accessToken":[TOKEN]}),
        json!({"accessToken":{"provider":"op","reference":"op://private/item/token","value":TOKEN}}),
    ] {
        assert!(!patch(&settings, invalid)
            .unwrap_err()
            .to_string()
            .contains(TOKEN));
    }
    assert_eq!(read(), "replacement");
}

#[test]
fn parses_projects_users_web_and_clone_paths_without_crossing_origins() {
    use address::Repository;
    let base = Url::parse("https://bb.test:8443/team").unwrap();
    for (value, expected) in [
        ("web/shop.git", "WEB/shop"),
        ("~Ada/shop", "~Ada/shop"),
        ("/scm/web/shop.git", "WEB/shop"),
        (
            "https://bb.test:8443/team/users/Ada/repos/shop/browse",
            "~Ada/shop",
        ),
        ("https://bb.test:8443/team/scm/%7Eada/shop.git", "~ada/shop"),
        (
            "https://bb.test:8443/team/projects/wEb/repos/shop/pull-requests/3",
            "WEB/shop",
        ),
    ] {
        assert_eq!(Repository::parse(&base, value).unwrap().name(), expected);
    }
    for invalid in [
        "web/..",
        "%2e%2e/escape",
        "web/a%2Fb",
        "a/b/c",
        "https://bb.test/team/scm/web/shop.git",
        "https://bb.test:8443/team2/scm/web/shop.git",
        "https://secret@bb.test:8443/team/scm/web/shop.git",
        "https://other.test:8443/team/scm/web/shop.git",
    ] {
        assert!(Repository::parse(&base, invalid).is_none(), "{invalid}");
    }
    for unsafe_base in [
        "http://bb.test",
        "https://bb.test?token=x",
        "https://bb.test/a/../b",
        "https://bb.test/a%2Fb",
        "https://user:pass@bb.test",
        "ssh://git@host",
        "https://bitbucket.org",
        "https://api.bitbucket.org",
        "https://bitbucket.org.",
    ] {
        assert!(server_url(unsafe_base).is_none());
    }
}

#[test]
fn distinguishes_data_center_from_cloud_and_other_scm_groups() {
    use crate::repository_identity::{recognize_remote, repository_key_from_remote};
    use crate::repository_key::canonical_repository_key;
    for (url, kind) in [
        ("https://bitbucket.acme.test/scm/web/shop.git", KIND),
        ("ssh://git@bitbucket.acme.test:7999/web/shop.git", KIND),
        ("git@bitbucket.org:web/shop.git", "bitbucket"),
        ("https://bitbucket.acme.test/web/shop.git", "bitbucket"),
        ("https://git.acme.test/scm/web/shop.git", "unknown"),
    ] {
        assert_eq!(recognize_remote(url), Some(kind));
    }
    for url in [
        "https://bitbucket.acme.test/team/scm/web/shop.git",
        "https://bitbucket.acme.test/team/projects/WEB/repos/shop/browse",
        "ssh://git@bitbucket.acme.test:7999/web/shop.git",
    ] {
        assert_eq!(
            canonical_repository_key(&repository_key_from_remote(url)),
            "bitbucket.acme.test/web/shop"
        );
    }
    assert_eq!(
        canonical_repository_key(&repository_key_from_remote(
            "https://git.acme.test/scm/web/shop.git"
        )),
        "git.acme.test/scm/web/shop"
    );
}

struct Loopback {
    base: String,
    hits: Arc<Mutex<Vec<(String, bool)>>>,
    task: JoinHandle<()>,
}

impl Drop for Loopback {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Loopback {
    async fn new<R: IntoResponse>(
        response: impl Fn(&str, &str) -> R + Send + Sync + Clone + 'static,
    ) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}/team", listener.local_addr().unwrap());
        let hits = Arc::new(Mutex::new(Vec::new()));
        let requests = hits.clone();
        let url = base.clone();
        let router = Router::new().fallback(move |uri: Uri, headers: HeaderMap| {
            let path = uri.to_string();
            let authorized = headers
                .get("authorization")
                .is_some_and(|v| v.as_bytes() == format!("Bearer {TOKEN}").as_bytes());
            requests.lock().unwrap().push((path.clone(), authorized));
            let result = response(&url, &path).into_response();
            async move { result }
        });
        let task = tokio::spawn(async move {
            let _ = tokio::time::timeout(
                Duration::from_secs(10),
                axum::serve(listener, router).into_future(),
            )
            .await;
        });
        Self { base, hits, task }
    }
}

#[tokio::test]
async fn discovery_distinguishes_anonymous_rejected_and_authenticated_viewers() {
    use axum::http::StatusCode;
    let blank =
        Settings::open_plane(Path::new("/plane"), Arc::new(MemoryStore::new()), None).unwrap();
    let result = probe_auth(&blank).await;
    assert_eq!(result["status"], "unauthenticated");
    assert_eq!(result["host"]["_tag"], "None");
    assert!(result["detail"]["value"]
        .as_str()
        .unwrap()
        .starts_with("Bitbucket Data Center isn't connected."));
    for (code, viewer, status) in [
        (200, "Ada%20Lovelace", "authenticated"),
        (200, "", "unauthenticated"),
        (401, "ignored", "unauthenticated"),
        (403, "", "unknown"),
        (429, "", "unknown"),
        (200, TOKEN, "unauthenticated"),
        (200, "synthetic%2Ddc-token", "unauthenticated"),
    ] {
        let service = Loopback::new(move |_, _| {
            (
                StatusCode::from_u16(code).unwrap(),
                [("x-ausername", viewer)],
                TOKEN,
            )
        })
        .await;
        let (settings, _) = fixture(&service.base);
        let result = probe_auth(&settings).await;
        assert_eq!(result["status"], status);
        assert!(!result.to_string().contains(TOKEN));
        assert_eq!(
            result["host"]["value"],
            service
                .base
                .trim_start_matches("http://")
                .trim_end_matches("/team")
        );
        if status == "authenticated" {
            assert_eq!(result["account"]["value"], "Ada Lovelace");
            assert_eq!(result["detail"]["_tag"], "None");
        }
        assert_eq!(
            *service.hits.lock().unwrap(),
            [(
                "/team/rest/api/latest/application-properties".to_owned(),
                true
            )]
        );
    }
}

#[tokio::test]
async fn rejects_foreign_selectors_and_never_forwards_a_redirect_or_error_body() {
    use axum::http::StatusCode;
    let trap = Loopback::new(|_, _| "unexpected").await;
    let target = trap.base.clone();
    let service =
        Loopback::new(move |_, _| (StatusCode::FOUND, [("location", target.clone())], TOKEN)).await;
    let (settings, _) = fixture(&service.base);
    for written in [
        format!("{}/scm/web/shop.git", trap.base),
        format!("{}/../elsewhere/scm/web/shop.git", service.base),
        "web/%2e%2e".to_owned(),
    ] {
        let error = lookup_repository(&settings, KIND, &written)
            .await
            .unwrap_err();
        assert!(!error.to_string().contains(TOKEN));
    }
    assert!(service.hits.lock().unwrap().is_empty());
    let auth = probe_auth(&settings).await;
    assert_eq!(auth["status"], "unknown");
    assert!(auth["detail"]["value"]
        .as_str()
        .unwrap()
        .contains("redirected"));
    let error = lookup_repository(&settings, KIND, "web/shop")
        .await
        .unwrap_err();
    assert!(!error.to_string().contains(TOKEN));
    assert!(error["detail"].as_str().unwrap().contains("redirected"));
    assert_eq!(service.hits.lock().unwrap().len(), 2);
    patch(
        &settings,
        json!({"serverUrl":trap.base,"accessToken":"••••••"}),
    )
    .unwrap();
    assert_eq!(probe_auth(&settings).await["status"], "unauthenticated");
    assert!(trap.hits.lock().unwrap().is_empty());
}

#[tokio::test]
async fn lookup_and_clone_use_safe_reported_urls_and_verify_the_ssh_endpoint() {
    let ssh = "ssh://git@ssh.acme.test:7999/web/shop.git";
    let service = Loopback::new(move |base, path| {
        let repo = json!({
            "project":{"key":"WEB"}, "slug":"shop",
            "links":{"clone":[
                {"name":"http","href":format!("{base}/scm/web/shop.git?token={TOKEN}")},
                {"name":"http","href":"https://foreign.test/team/scm/web/shop.git"},
                {"name":"http","href":format!("{base}/scm/web/shop.git").replace("http://","http://ada@")},
                {"name":"ssh","href":ssh},
            ]}
        });
        axum::Json(if path.ends_with("repos?limit=1") { json!({"values":[repo]}) } else { repo })
    }).await;
    let (settings, _) = fixture(&service.base);
    let http = format!("{}/scm/web/shop.git", service.base);
    let expected = json!({"provider": KIND,"nameWithOwner":"WEB/shop","url":http,"sshUrl":ssh});
    for written in [
        http.as_str(),
        ssh,
        "git@ssh.acme.test:web/shop.git",
        "web/shop",
    ] {
        assert_eq!(
            lookup_repository(&settings, KIND, written).await.unwrap(),
            expected
        );
    }
    for written in [
        "ssh://git@ssh.acme.test:22/web/shop.git",
        "git@other.test:web/shop.git",
    ] {
        assert!(lookup_repository(&settings, KIND, written).await.is_err());
    }
    let dest = tempfile::tempdir().unwrap();
    for (protocol, url) in [(None, ssh), (Some("https"), http.as_str())] {
        let input = CloneInput {
            provider: Some(KIND.into()),
            repository: Some("web/shop".into()),
            protocol: protocol.map(str::to_owned),
            destination_path: dest.path().join("shop").display().to_string(),
            ..Default::default()
        };
        let plan = prepare_clone(&input, dest.path(), async |cwd: &str| {
            crate::source_control_lookup::lookup(Some(&settings), KIND, "web/shop", cwd).await
        })
        .await
        .unwrap();
        assert_eq!(plan.clone_url, url);
        assert_eq!(plan.repository, expected);
        assert!(!plan.remote_url.contains(TOKEN));
    }
    let hits = service.hits.lock().unwrap();
    assert_eq!(
        hits.iter()
            .filter(|(path, _)| path.ends_with("repos?limit=1"))
            .count(),
        4
    );
    assert_eq!(
        hits.iter()
            .filter(|(path, _)| path.ends_with("projects/WEB/repos/shop"))
            .count(),
        6
    );
    assert!(hits.iter().all(|(path, auth)| *auth
        && path.starts_with("/team/rest/api/latest/")
        && !path.contains(TOKEN)));
}

#[tokio::test]
async fn bad_links_and_token_echoes_cannot_become_a_git_remote() {
    let service = Loopback::new(|base, _| {
        axum::Json(json!({
            "project":{"key":"~ada"}, "slug":"shop",
            "links":{"clone":[
                {"name":"http","href":format!("{base}/scm/~ada/shop.git?token={TOKEN}")},
                {"name":"http","href":format!("{base}/scm/~ada/other.git")},
                {"name":"ssh","href":format!("ssh://git:{TOKEN}@host/~ada/shop.git")},
                {"name":"ssh","href":"ext::command"},
                {"name":"http","href":"file:///tmp/shop"},
            ]}
        }))
    })
    .await;
    let (settings, _) = fixture(&service.base);
    let error = lookup_repository(&settings, KIND, "~ada/shop")
        .await
        .unwrap_err();
    assert!(!error.to_string().contains(TOKEN));
    assert_eq!(
        *service.hits.lock().unwrap(),
        [(
            "/team/rest/api/latest/projects/~ada/repos/shop".to_owned(),
            true
        )]
    );
}

#[test]
fn managed_server_override_cannot_inherit_a_user_credential() {
    let (_, docs) = fixture("https://team.example.test/r1");
    let managed = json!({"schemaVersion":1,"organization":"Team","settings":{
        "sourceControlHosts.bitbucket-data-center.serverUrl":{"value":"https://other.example.test","locked":true}
    }});
    let service = Settings::open_plane(Path::new("/plane"), docs, Some(managed)).unwrap();
    let settings = service.internal().unwrap();
    assert_eq!(
        settings["sourceControlHosts"][KIND]["serverUrl"],
        "https://other.example.test"
    );
    assert_eq!(settings["sourceControlHosts"][KIND]["accessToken"], "");
}

#[tokio::test]
async fn malformed_credentials_and_unresolved_references_make_no_request() {
    let service = Loopback::new(|_, _| "unexpected").await;
    let (settings, _) = fixture(&service.base);
    for value in [
        json!(format!("{TOKEN}\r\nX-Test: header")),
        json!({"provider":"missing","reference":"op://private/item/password"}),
        json!(""),
    ] {
        patch(&settings, json!({"accessToken":value})).unwrap();
        let result = probe_auth(&settings).await;
        assert_eq!(result["status"], "unauthenticated");
        let error = lookup_repository(&settings, KIND, "WEB/shop")
            .await
            .unwrap_err();
        for response in [result, error] {
            assert!(!response.to_string().contains(TOKEN));
            assert!(!response.to_string().contains("op://"));
        }
    }
    assert!(service.hits.lock().unwrap().is_empty());
}

#[tokio::test]
async fn an_installation_can_offer_only_one_transport() {
    let ssh = "ssh://git@ssh.acme.test:7999/web/shop.git";
    let service = Loopback::new(move |_, _| {
        axum::Json(json!({"project":{"key":"WEB"},"slug":"shop",
            "links":{"clone":[{"name":"ssh","href":ssh}]}}))
    })
    .await;
    let (settings, _) = fixture(&service.base);
    let result = lookup_repository(&settings, KIND, "WEB/shop")
        .await
        .unwrap();
    assert_eq!(result["url"], ssh);
    assert_eq!(result["sshUrl"], ssh);
}

#[tokio::test]
async fn distinguishes_rejected_tokens_forbidden_access_and_unavailable_repositories() {
    use axum::http::StatusCode;
    let service = Loopback::new(|_, path| {
        let status = if path.ends_with("application-properties") {
            StatusCode::UNAUTHORIZED
        } else {
            StatusCode::NOT_FOUND
        };
        (
            status,
            axum::Json(json!({"errors":[{
                "exceptionName":"example.AuthorisationException", "message":TOKEN
            }]})),
        )
    })
    .await;
    let (settings, _) = fixture(&service.base);
    let result = probe_auth(&settings).await;
    assert_eq!(result["status"], "unknown");
    assert!(!result.to_string().contains(TOKEN));
    let error = lookup_repository(&settings, KIND, "web/gone")
        .await
        .unwrap_err();
    assert_eq!(
        error["detail"],
        "Repository WEB/gone was not found. Check the owner and name and try again."
    );
    assert!(!error.to_string().contains(TOKEN));
}
