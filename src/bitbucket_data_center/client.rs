use super::{address::Repository, server_url, KIND};
use crate::settings::{secrets::ReadMode, Settings};
use percent_encoding::percent_decode_str;
use reqwest::{redirect, Client, Response};
use serde_json::{json, Value};
use std::time::Duration;
use url::{Position, Url};

const NOT_CONFIGURED: &str = "Bitbucket Data Center isn't connected. Add your server URL and an HTTP access token in Settings → Source control & issues.";
const NO_VIEWER: &str = "Bitbucket did not say which account the HTTP access token belongs to. Check the server URL and token in Settings → Source control & issues.";
const REJECTED: &str = "Bitbucket rejected the HTTP access token. It may have expired or been revoked. Save a new one in Settings → Source control & issues.";
const UNRESOLVED: &str = "Could not read the Bitbucket Data Center credential from the secret provider. Unlock or fix it in Settings, then try again.";
const UNREACHABLE: &str = "Bitbucket Data Center could not be reached.";
const INVALID_RESPONSE: &str = "Bitbucket Data Center did not return a valid repository.";
const NOT_FOUND: &str = "Bitbucket did not find this.";
const INVALID_SELECTOR: &str =
    "Name the repository as PROJECT/repository, or ~user/repository for a personal one.";
const REDIRECT: &str = "The server redirected the request to another address. Check the server URL in Settings → Source control & issues.";

// No Debug: even a header construction error can contain the credential.
struct Server {
    client: Client,
    base: Url,
    token: String,
}

fn configured(snapshot: &Value) -> Option<Url> {
    let base = server_url(snapshot["sourceControlHosts"][KIND]["serverUrl"].as_str()?)?;
    Url::parse(&base).ok()
}

async fn json_body(mut response: Response) -> Result<Value, &'static str> {
    const LIMIT: usize = 1024 * 1024;
    let mut bytes = Vec::new();
    while let Some(part) = response.chunk().await.map_err(|_| UNREACHABLE)? {
        if bytes.len() + part.len() > LIMIT {
            return Err(INVALID_RESPONSE);
        }
        bytes.extend_from_slice(&part);
    }
    serde_json::from_slice(&bytes).map_err(|_| INVALID_RESPONSE)
}

impl Server {
    async fn connect(
        settings: &Settings,
        snapshot: &Value,
        base: Url,
    ) -> Result<Self, &'static str> {
        let value = &snapshot["sourceControlHosts"][KIND]["accessToken"];
        if value.is_null() {
            return Err(NOT_CONFIGURED);
        }
        let resolved = settings
            .resolver
            .resolve(snapshot, value, ReadMode::Cached)
            .await
            .ok_or(UNRESOLVED)?;
        let token = resolved.trim();
        if token.is_empty() || !token.bytes().all(|b| (0x21..=0x7e).contains(&b)) {
            return Err(NOT_CONFIGURED);
        }
        let mut client = Client::builder()
            .redirect(redirect::Policy::none())
            .timeout(Duration::from_secs(10));
        if base.scheme() == "http" {
            // The only permitted non-TLS destination is a loopback IP.
            client = client.no_proxy();
        }
        Ok(Self {
            client: client.build().map_err(|_| UNREACHABLE)?,
            base,
            token: token.to_owned(),
        })
    }

    // Callers provide only static paths or validated repository components.
    // Never forward a Location, response body, or reqwest error to the client.
    async fn get(&self, path: &str) -> Result<Response, &'static str> {
        let base = self.base.as_str().trim_end_matches('/');
        let target = format!("{base}/rest/api/latest/{path}");
        if !self.safe_output(&target) {
            return Err(INVALID_SELECTOR);
        }
        let response = self
            .client
            .get(target)
            .header("accept", "application/json")
            .bearer_auth(&self.token)
            .send()
            .await
            .map_err(|_| UNREACHABLE)?;
        match response.status().as_u16() {
            200..=299 => Ok(response),
            300..=399 => Err(REDIRECT),
            401 => {
                let body = json_body(response).await.unwrap_or_default();
                if body["errors"][0]["exceptionName"]
                    .as_str()
                    .is_some_and(|name| name.ends_with(".AuthorisationException"))
                {
                    Err("Your Bitbucket account can't access this.")
                } else {
                    Err(REJECTED)
                }
            }
            403 => Err("Your Bitbucket account can't access this."),
            404 => Err(NOT_FOUND),
            429 => Err("Bitbucket's rate limit was reached. Try again later."),
            _ => Err("Bitbucket Data Center could not complete the request."),
        }
    }

    fn safe_output(&self, value: &str) -> bool {
        !value.contains(&self.token)
            && !percent_decode_str(value)
                .decode_utf8_lossy()
                .contains(&self.token)
            && !value.contains(char::is_control)
    }

    async fn viewer(&self) -> Result<String, &'static str> {
        // This resource is also readable by anonymous users. A 200 alone does
        // not establish which account owns the credential.
        let response = self.get("application-properties").await?;
        let raw = response
            .headers()
            .get("x-ausername")
            .and_then(|v| v.to_str().ok())
            .ok_or(NO_VIEWER)?;
        let user = percent_decode_str(raw)
            .decode_utf8()
            .map_err(|_| NO_VIEWER)?;
        let user = user.trim();
        if user.is_empty() || user.len() > 512 || !self.safe_output(user) {
            return Err(NO_VIEWER);
        }
        Ok(user.to_owned())
    }

    async fn resolve(&self, written: &str) -> Result<Repository, &'static str> {
        if !self.safe_output(written) {
            return Err(INVALID_SELECTOR);
        }
        let Some((remote, repository)) = Repository::ssh(written) else {
            return Repository::parse(&self.base, written).ok_or(INVALID_SELECTOR);
        };
        let same = remote
            .host_str()
            .zip(self.base.host_str())
            .is_some_and(|(a, b)| a.eq_ignore_ascii_case(b));
        if same && remote.port().is_none() {
            return Ok(repository);
        }
        // A DC installation may publish a separate SSH host or port. Ask
        // only its configured web API, never the candidate SSH endpoint.
        let advertised = async {
            let page = json_body(self.get("repos?limit=1").await?).await?;
            let endpoint = links(&page["values"][0]).find_map(|(name, href)| {
                (name == "ssh")
                    .then(|| Repository::ssh(href))
                    .flatten()
                    .map(|(url, _)| url)
            });
            Ok::<_, &'static str>(endpoint)
        }
        .await;
        let Some(endpoint) = advertised.unwrap_or_default() else {
            return if same {
                Ok(repository)
            } else {
                Err(INVALID_SELECTOR)
            };
        };
        if (same || endpoint.host_str() == remote.host_str())
            && remote
                .port()
                .is_none_or(|port| port == endpoint.port().unwrap_or(22))
        {
            Ok(repository)
        } else {
            Err(INVALID_SELECTOR)
        }
    }

    async fn repository(&self, written: &str) -> Result<Value, String> {
        let repo = self.resolve(written).await?;
        let path = format!("projects/{}/repos/{}", repo.project, repo.slug);
        let response = self.get(&path).await.map_err(|error| match error {
            NOT_FOUND => crate::source_control_lookup::repository_not_found(&repo.name()),
            detail => detail.to_owned(),
        })?;
        let raw = json_body(response).await?;
        let key = raw["project"]["key"].as_str().ok_or(INVALID_RESPONSE)?;
        let slug = raw["slug"].as_str().ok_or(INVALID_RESPONSE)?;
        if Repository::new(key, slug).as_ref() != Some(&repo) {
            return Err(INVALID_RESPONSE.into());
        }
        let mut http = None;
        let mut ssh = None;
        for (name, href) in links(&raw).filter(|(_, href)| self.safe_output(href)) {
            if name == "ssh" && Repository::ssh(href).is_some_and(|(_, r)| r == repo) {
                ssh.get_or_insert(href);
            } else if http.is_none() {
                http = repo.http_clone(&self.base, href);
            }
        }
        // If only one transport is enabled, use it for both choices. Never
        // turn a bare repository name from a malformed reply into a local path.
        let url = http.as_deref().or(ssh).ok_or(INVALID_RESPONSE)?;
        Ok(
            json!({"provider": KIND, "nameWithOwner": repo.name(), "url": url, "sshUrl": ssh.unwrap_or(url)}),
        )
    }
}

fn links(repository: &Value) -> impl Iterator<Item = (&str, &str)> {
    repository["links"]["clone"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|link| {
            Some((
                link["name"].as_str().unwrap_or_default(),
                link["href"].as_str()?,
            ))
        })
}

pub(crate) async fn lookup(settings: Option<&Settings>, written: &str) -> Result<Value, String> {
    let settings = settings.ok_or(NOT_CONFIGURED)?;
    let snapshot = settings.internal().map_err(|_| UNRESOLVED)?;
    let base = configured(&snapshot).ok_or(NOT_CONFIGURED)?;
    let server = Server::connect(settings, &snapshot, base).await?;
    server.repository(written).await
}

pub(crate) async fn probe_auth(settings: &Settings) -> Value {
    let snapshot = settings.internal().unwrap_or_default();
    let base = configured(&snapshot);
    let host = base
        .as_ref()
        .map(|url| &url[Position::BeforeHost..Position::AfterPort]);
    let option = |value: Option<&str>| {
        value.map_or_else(
            || json!({"_tag":"None"}),
            |v| json!({"_tag":"Some","value":v}),
        )
    };
    let auth = |status: &str, account: Option<&str>, detail: Option<&str>| {
        json!({
            "status":status,"account":option(account),"host":option(host),"detail":option(detail)
        })
    };
    let probe = async {
        let server =
            Server::connect(settings, &snapshot, base.clone().ok_or(NOT_CONFIGURED)?).await?;
        server.viewer().await
    };
    match tokio::time::timeout(Duration::from_secs(3), probe)
        .await
        .unwrap_or(Err(UNREACHABLE))
    {
        Ok(viewer) => auth("authenticated", Some(&viewer), None),
        Err(error) => {
            let status = if matches!(error, NOT_CONFIGURED | NO_VIEWER | UNRESOLVED | REJECTED) {
                "unauthenticated"
            } else {
                "unknown"
            };
            auth(status, None, Some(error))
        }
    }
}
