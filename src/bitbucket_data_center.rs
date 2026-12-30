//! Bitbucket Data Center has a single configured REST endpoint. A repository
//! selector and the clone links in an API response never choose where to send
//! the bearer token.
use url::{Host, Url};

pub(crate) const KIND: &str = "bitbucket-data-center";

mod address;
#[cfg(feature = "native")]
mod client;
pub(crate) use address::canonical_path;
#[cfg(feature = "native")]
pub(crate) use address::remote_base;
#[cfg(feature = "native")]
pub(crate) use client::{lookup, probe_auth};

#[cfg(all(test, feature = "native"))]
mod tests;

fn cloud(host: &str) -> bool {
    let host = host.trim_end_matches('.');
    host == "bitbucket.org" || host.ends_with(".bitbucket.org")
}

/// The canonical URL is also the scope of the secret. Include the deployment
/// path: two teams can use the same web origin through different proxies.
pub(crate) fn server_url(value: &str) -> Option<String> {
    let written = value.trim();
    if written.is_empty()
        || written.contains(['\\', '?', '#', '@'])
        || written.contains(|c: char| c.is_control() || c.is_whitespace())
    {
        return None;
    }
    let qualified = if written.contains("://") {
        written.to_owned()
    } else {
        format!("https://{written}")
    };
    let rest = qualified.split_once("://")?.1;
    let (authority, path) = rest.split_once('/').unwrap_or((rest, ""));
    if authority.is_empty()
        || path.split('/').any(|part| {
            let decoded = percent_encoding::percent_decode_str(part).decode_utf8_lossy();
            matches!(decoded.as_ref(), "." | "..")
                || decoded.contains(['/', '\\', '%'])
                || decoded.contains(char::is_control)
        })
    {
        return None;
    }
    let url = Url::parse(&qualified).ok()?;
    let loopback = match url.host()? {
        Host::Ipv4(ip) => ip.is_loopback(),
        Host::Ipv6(ip) => ip.is_loopback(),
        Host::Domain(name) if cloud(name) => return None,
        Host::Domain(_) => false,
    };
    // Never send a bearer token over a cleartext network connection.
    if url.scheme() != "https" && !(url.scheme() == "http" && loopback) {
        return None;
    }
    Some(url.as_str().trim_end_matches('/').to_owned())
}
