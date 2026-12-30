use percent_encoding::percent_decode_str;
use regex::Regex;
use std::sync::LazyLock;
#[cfg(feature = "native")]
use url::Url;

static WEB: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?i)^((?:/[^/]+)*?)/(projects|users)/([^/]+)/repos/([^/]+)(?:/.*)?$").unwrap()
});
static CLONE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)^((?:/[^/]+)*?)/scm/([^/]+)/([^/]+?)(?:\.git)?/?$").unwrap());

#[derive(PartialEq, Eq)]
pub(super) struct Repository {
    pub project: String,
    pub slug: String,
}

fn safe_name(value: &str) -> bool {
    !value.trim_matches('.').is_empty()
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
}

impl Repository {
    pub fn new(key: &str, slug: &str) -> Option<Self> {
        let key = percent_decode_str(key).decode_utf8().ok()?;
        let slug = percent_decode_str(slug).decode_utf8().ok()?;
        let user = key.strip_prefix('~');
        if !safe_name(user.unwrap_or(&key)) || !safe_name(&slug) {
            return None;
        }
        Some(Self {
            project: if user.is_some() {
                key.into_owned()
            } else {
                key.to_ascii_uppercase()
            },
            slug: slug.into_owned(),
        })
    }

    pub fn name(&self) -> String {
        format!("{}/{}", self.project, self.slug)
    }

    fn web(path: &str) -> Option<(&str, Self)> {
        let captures = WEB.captures(path)?;
        let mut key = captures[3].to_owned();
        if captures[2].eq_ignore_ascii_case("users") {
            key.insert(0, '~');
        }
        Some((captures.get(1)?.as_str(), Self::new(&key, &captures[4])?))
    }

    fn clone_path(path: &str) -> Option<(&str, Self)> {
        let captures = CLONE.captures(path)?;
        Some((
            captures.get(1)?.as_str(),
            Self::new(&captures[2], &captures[3])?,
        ))
    }
}

#[cfg(feature = "native")]
impl Repository {
    fn pair(path: &str) -> Option<Self> {
        let path = path.strip_prefix('/').unwrap_or(path);
        let path = path.strip_suffix('/').unwrap_or(path);
        let (project, slug) = path.split_once('/')?;
        Self::new(project, slug.strip_suffix(".git").unwrap_or(slug))
    }

    /// A browser page or an HTTP clone URL must be below the configured root.
    pub fn parse(base: &Url, written: &str) -> Option<Self> {
        if written.contains("://") {
            let url = Url::parse(written).ok()?;
            if url.origin() != base.origin()
                || url.password().is_some()
                || !url.username().is_empty()
            {
                return None;
            }
            let (mount, repo) = Self::web(url.path()).or_else(|| Self::clone_path(url.path()))?;
            return (mount == base.path().trim_end_matches('/')).then_some(repo);
        }
        Self::pair(written).or_else(|| {
            let rooted = format!("/{}", written.trim_start_matches('/'));
            let (mount, repo) = Self::web(&rooted).or_else(|| Self::clone_path(&rooted))?;
            (mount.is_empty() || mount == base.path().trim_end_matches('/')).then_some(repo)
        })
    }

    /// Do not pass a server-supplied password, username, query or fragment on
    /// to Git. Bitbucket often includes a username in its HTTP clone link.
    pub fn http_clone(&self, base: &Url, href: &str) -> Option<String> {
        let mut url = Url::parse(href).ok()?;
        if url.origin() != base.origin()
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
        {
            return None;
        }
        url.set_username("").ok()?;
        let (mount, repo) = Self::clone_path(url.path())?;
        (mount == base.path().trim_end_matches('/') && repo == *self).then(|| url.into())
    }

    pub fn ssh(written: &str) -> Option<(Url, Self)> {
        if written.contains(|c: char| c.is_whitespace() || c.is_control()) || written.contains('\\')
        {
            return None;
        }
        let url = if written.starts_with("ssh://") {
            Url::parse(written).ok()?
        } else {
            let (host, path) = written.strip_prefix("git@")?.split_once(':')?;
            if host.contains(['/', '@']) {
                return None;
            }
            Url::parse(&format!("ssh://git@{host}/{path}")).ok()?
        };
        let host = url.host_str()?;
        if host.starts_with('-')
            || host.contains('%')
            || super::cloud(&host.to_ascii_lowercase())
            || !matches!(url.username(), "" | "git")
            || url.password().is_some()
            || url.query().is_some()
            || url.fragment().is_some()
        {
            return None;
        }
        let repo = Self::pair(url.path())?;
        Some((url, repo))
    }
}

fn bitbucket_label(host: &str) -> bool {
    host.split('.').any(|part| part == "bitbucket") && !super::cloud(host)
}

/// Before settings are read, only claim a named Bitbucket host and preserve
/// Cloud proxies (a bare HTTPS owner/slug has no /scm/ component).
#[cfg(feature = "native")]
pub(crate) fn remote_base(remote: &str, host: &str, hostname: &str) -> Option<String> {
    if !bitbucket_label(hostname) {
        return None;
    }
    if let Ok(url) = Url::parse(remote.trim()) {
        if matches!(url.scheme(), "http" | "https") {
            let path = url.path();
            let mount = if path == "/" {
                ""
            } else {
                Repository::web(path)
                    .or_else(|| Repository::clone_path(path))?
                    .0
            };
            return Some(format!("{}{mount}", url.origin().ascii_serialization()));
        }
    }
    Some(format!("https://{host}"))
}

/// A browser path is distinctive. An /scm/ group on an unrelated host is not.
pub(crate) fn canonical_path(host: &str, path: &str) -> Option<String> {
    if super::cloud(host) {
        return None;
    }
    let rooted = format!("/{path}");
    let (_, repository) = Repository::web(&rooted).or_else(|| {
        if bitbucket_label(host) {
            Repository::clone_path(&rooted)
        } else {
            None
        }
    })?;
    Some(crate::repository_key::canonical_repository_path(
        &repository.name(),
    ))
}
