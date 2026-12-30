//! Repository keys a project's identity and a pull request reference name, in
//! the one spelling links and stored review guides compare under.
//!
//! These are the reference's `canonicalRepositoryKey`, `pullRequestSyncKey`
//! and `ownPullRequestRepositories` for the hosts this server reads. The module
//! compiles in the worker build too, so it must not depend on native-only
//! modules.
use regex::Regex;
use serde_json::Value;
use std::sync::LazyLock;

/// A repository and the host it is on, without a pull request number.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RepositoryKey {
    pub(crate) host: String,
    pub(crate) repository: String,
}

/// The key a stored review guide or reported state is kept under: one spelling
/// of host and repository path.
#[cfg(any(feature = "native", test))]
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Key {
    pub(crate) host: String,
    pub(crate) repository: String,
    pub(crate) number: u64,
}

/// decodeURIComponent, which fails on a malformed escape or bytes that are not UTF-8.
fn decode_uri_component(value: &str) -> Option<String> {
    let bytes = value.as_bytes();
    let mut index = 0;
    while index < bytes.len() {
        if bytes[index] == b'%' {
            let valid = bytes
                .get(index + 1..index + 3)
                .is_some_and(|hex| hex.iter().all(u8::is_ascii_hexdigit));
            if !valid {
                return None;
            }
            index += 3;
        } else {
            index += 1;
        }
    }
    percent_encoding::percent_decode_str(value)
        .decode_utf8()
        .ok()
        .map(|decoded| decoded.into_owned())
}

fn canonical_segment(segment: &str) -> String {
    match decode_uri_component(segment) {
        // Lower case before encoding: lowering `%C3%84` never reaches the `Ä` it names.
        Some(decoded) => {
            crate::thread_projection::uri_component(&decoded.to_lowercase()).to_lowercase()
        }
        None => segment.to_lowercase(),
    }
}

/// A repository path in one lower-case spelling, however the remote escaped it.
pub fn canonical_repository_path(path: &str) -> String {
    path.split('/')
        .map(canonical_segment)
        .collect::<Vec<_>>()
        .join("/")
}

/// A host and repository in one spelling: lower case, host aliases resolved and
/// every path segment canonicalized.
pub(crate) fn repository_key(host: &str, repository: &str) -> RepositoryKey {
    let written = format!(
        "{}/{}",
        host.trim().to_lowercase(),
        repository.trim().to_lowercase()
    );
    let canonical = canonical_repository_key(&written);
    let (host, repository) = canonical
        .split_once('/')
        .unwrap_or((canonical.as_str(), ""));
    RepositoryKey {
        host: host.to_owned(),
        repository: repository.to_owned(),
    }
}

fn repository_key_from_canonical(key: &str) -> Option<RepositoryKey> {
    let canonical = key.trim().to_lowercase();
    if canonical.is_empty() {
        return None;
    }
    let canonical = canonical_repository_key(&canonical);
    let (host, repository) = canonical.split_once('/')?;
    (!host.is_empty() && !repository.is_empty()).then(|| RepositoryKey {
        host: host.to_owned(),
        repository: repository.to_owned(),
    })
}

/// `pullRequestSyncKey`'s repository key: the host and repository a reference
/// names, taking the host from the project's identity when the reference has
/// none.
pub(crate) fn reference_key(
    host: Option<&str>,
    repository: &str,
    identity: Option<&Value>,
) -> Option<RepositoryKey> {
    let repository = repository.trim();
    if repository.is_empty() {
        return None;
    }
    let identity = identity.filter(|identity| identity.is_object());
    let identity_host = identity.and_then(identity_host);
    // A host that selects a repository by something other than its path (Azure
    // DevOps takes the bare name) can only key such a reference through the
    // project's own repository.
    if let Some(identity) = identity {
        if identity["provider"].as_str() == Some("azure-devops") && !repository.contains('/') {
            let selector = azure_repository_selector(identity)?;
            if !selector.eq_ignore_ascii_case(repository) {
                return None;
            }
            if let Some(requested) = host {
                if !requested
                    .trim()
                    .eq_ignore_ascii_case(identity_host.as_deref().unwrap_or(""))
                {
                    return None;
                }
            }
            let canonical = identity["canonicalKey"].as_str()?.trim();
            let (project_host, project_repository) = canonical.split_once('/')?;
            if project_host.is_empty() || project_repository.is_empty() {
                return None;
            }
            return Some(repository_key(project_host, project_repository));
        }
    }
    let host = host
        .map(str::trim)
        .filter(|host| !host.is_empty())
        .map(str::to_owned)
        .or(identity_host)?;
    Some(repository_key(&host, repository))
}

/// `pullRequestSyncKey`: the key a guide or reported state for `input` is kept
/// under.
#[cfg(any(feature = "native", test))]
pub(crate) fn sync_key(input: &Value, identity: Option<&Value>) -> Option<Key> {
    let number = input["number"].as_u64().filter(|number| *number > 0)?;
    let repository = input["repository"].as_str()?;
    let key = reference_key(input["host"].as_str(), repository, identity)?;
    Some(Key {
        host: key.host,
        repository: key.repository,
        number,
    })
}

/// The project's own repositories: its primary repository and, on the same
/// host, the repository its `origin` remote names (`ownPullRequestRepositories`).
pub(crate) fn own_repository_keys(identity: Option<&Value>) -> Vec<RepositoryKey> {
    let Some(identity) = identity.filter(|identity| identity.is_object()) else {
        return Vec::new();
    };
    let Some(primary) = identity["canonicalKey"]
        .as_str()
        .and_then(repository_key_from_canonical)
    else {
        return Vec::new();
    };
    let mut keys = vec![primary.clone()];
    let origin = &identity["origin"];
    let Some(origin_key) = origin["canonicalKey"]
        .as_str()
        .and_then(repository_key_from_canonical)
    else {
        return keys;
    };
    if origin["remoteUrl"].is_string() && origin_key.host == primary.host {
        keys.push(origin_key);
    }
    keys
}

/// `changeRequestHost` for the hosts this server reads: the host in the
/// project's canonical repository key.
fn identity_host(identity: &Value) -> Option<String> {
    let host = identity["canonicalKey"].as_str()?.split('/').next()?.trim();
    (!host.is_empty()).then(|| host.to_lowercase())
}

/// Azure DevOps names a repository without its project path when selecting one
/// through its tools (`repositorySelector`).
fn azure_repository_selector(identity: &Value) -> Option<String> {
    if let Some(name) = identity["name"].as_str().filter(|name| !name.is_empty()) {
        return Some(name.to_owned());
    }
    identity["displayName"]
        .as_str()?
        .split('/')
        .rfind(|segment| !segment.is_empty() && *segment != "_git")
        .map(str::to_owned)
}

/// `canonicalRepositoryKey` for the host aliases the reference normalizes:
/// every spelling of an Azure DevOps repository on `dev.azure.com`, GitLab's
/// alternate SSH host, Bitbucket Cloud's SSH hosts, Data Center browser and
/// HTTP clone paths, and TanStack Source's owner mark. Everything else is
/// lower-case repository path segments.
pub(crate) fn canonical_repository_key(key: &str) -> String {
    let key = match key.split_once('/') {
        Some((host, path)) => format!("{host}/{}", canonical_repository_path(path)),
        None => key.to_owned(),
    };
    if let Some(canonical) = azure_repository_key(&key) {
        return canonical;
    }
    if let Some(rest) = key.strip_prefix("altssh.gitlab.com/") {
        if !rest.is_empty() {
            return format!("gitlab.com/{rest}");
        }
    }
    if let Some(rest) = key
        .strip_prefix("ssh.bitbucket.org/")
        .or_else(|| key.strip_prefix("altssh.bitbucket.org/"))
    {
        let segments = rest.split('/').collect::<Vec<_>>();
        if segments.len() == 2 && segments.iter().all(|segment| !segment.is_empty()) {
            return format!("bitbucket.org/{rest}");
        }
    }
    if let Some((host, path)) = key.split_once('/') {
        if let Some(repository) = crate::bitbucket_data_center::canonical_path(host, path) {
            return format!("{host}/{repository}");
        }
    }
    if let Some(rest) = key.strip_prefix("source.tanstack.com/") {
        let rest = rest
            .strip_prefix("%40")
            .or_else(|| rest.strip_prefix('@'))
            .unwrap_or(rest);
        let rest = rest.strip_suffix(".private").unwrap_or(rest);
        return format!("source.tanstack.com/{rest}");
    }
    key
}

fn azure_repository_key(key: &str) -> Option<String> {
    static SSH: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(
            r"^(?:ssh\.dev\.azure\.com|vs-ssh\.visualstudio\.com)/v3/([^/]+)/([^/]+)/([^/]+)$",
        )
        .expect("valid pattern")
    });
    static LEGACY: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"^([^./]+)\.visualstudio\.com/(?:defaultcollection/)?((?:[^/]+/)?_git/[^/]+)$")
            .expect("valid pattern")
    });
    static SHORTHAND: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"^(dev\.azure\.com/[^/]+)/(?:defaultcollection/)?_git/([^/]+)$")
            .expect("valid pattern")
    });
    let canonical = SSH.replace(key, "dev.azure.com/$1/$2/_git/$3");
    let canonical = LEGACY.replace(&canonical, "dev.azure.com/$1/$2");
    let canonical = SHORTHAND.replace(&canonical, "$1/$2/_git/$2");
    canonical
        .starts_with("dev.azure.com/")
        .then(|| canonical.into_owned())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn repository(host: &str, path: &str) -> RepositoryKey {
        RepositoryKey {
            host: host.to_owned(),
            repository: path.to_owned(),
        }
    }

    #[test]
    fn canonical_keys_resolve_host_aliases() {
        assert_eq!(
            repository_key("altssh.bitbucket.org", "Acme/App"),
            repository("bitbucket.org", "acme/app")
        );
        assert_eq!(
            repository_key("ssh.bitbucket.org", "Acme/App"),
            repository("bitbucket.org", "acme/app")
        );
        assert_eq!(
            repository_key("altssh.gitlab.com", "Group/Project"),
            repository("gitlab.com", "group/project")
        );
        assert_eq!(
            repository_key("org.visualstudio.com", "DefaultCollection/Project/_git/Web"),
            repository("dev.azure.com", "org/project/_git/web")
        );
    }

    #[test]
    fn own_repository_keys_include_same_host_origin_in_canonical_spelling() {
        let identity = json!({
            "canonicalKey":"bitbucket.org/acme/app",
            "provider":"bitbucket",
            "origin":{
                "canonicalKey":"altssh.bitbucket.org/me/fork",
                "remoteUrl":"git@altssh.bitbucket.org:me/fork.git"
            }
        });
        assert_eq!(
            own_repository_keys(Some(&identity)),
            vec![
                repository("bitbucket.org", "acme/app"),
                repository("bitbucket.org", "me/fork")
            ]
        );
        let other_host = json!({
            "canonicalKey":"github.com/acme/app",
            "provider":"github",
            "origin":{
                "canonicalKey":"gitlab.com/me/fork",
                "remoteUrl":"git@gitlab.com:me/fork.git"
            }
        });
        assert_eq!(
            own_repository_keys(Some(&other_host)),
            vec![repository("github.com", "acme/app")]
        );
        assert!(own_repository_keys(None).is_empty());
    }

    #[test]
    fn a_hostless_reference_uses_the_project_host_and_repository_spelling() {
        let identity = json!({
            "canonicalKey":"github.com/Org/Project",
            "provider":"github"
        });
        assert_eq!(
            sync_key(
                &json!({"repository":"Acme/App","number":7}),
                Some(&identity)
            ),
            Some(Key {
                host: "github.com".into(),
                repository: "acme/app".into(),
                number: 7,
            })
        );
        assert_eq!(
            sync_key(
                &json!({"host":"altssh.bitbucket.org","repository":"Acme/App","number":7}),
                Some(&json!({"canonicalKey":"bitbucket.org/acme/app","provider":"bitbucket"}))
            ),
            Some(Key {
                host: "bitbucket.org".into(),
                repository: "acme/app".into(),
                number: 7,
            })
        );
    }
}
