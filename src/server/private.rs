//! Additional listeners selected by the desktop shell. The shell identifies
//! Tailscale interfaces before handing us addresses in the shared range.
use axum::{
    extract::{ConnectInfo, Request},
    http::StatusCode,
    middleware::{self, Next},
    response::IntoResponse,
    Router,
};
use std::net::{IpAddr, Ipv4Addr, SocketAddr};

pub(crate) fn tailnet(ip: Ipv4Addr) -> bool {
    matches!(ip.octets(), [100, 64..=127, _, _])
}

pub(super) fn validate(primary: IpAddr, hosts: &[Ipv4Addr]) -> anyhow::Result<()> {
    anyhow::ensure!(
        primary.is_loopback(),
        "private listeners require a loopback primary"
    );
    for &host in hosts {
        anyhow::ensure!(
            host.is_private() || tailnet(host),
            "invalid private listener {host}"
        );
    }
    Ok(())
}

fn allows(local: IpAddr, peer: IpAddr) -> bool {
    if local.is_loopback() {
        return peer.is_loopback();
    }
    match (local, peer) {
        (IpAddr::V4(host), IpAddr::V4(client)) => {
            (host.is_private() && client.is_private()) || (tailnet(host) && tailnet(client))
        }
        _ => false,
    }
}

// Wrap the entire router, including fallbacks and WebSocket upgrades. Never
// infer the peer from a client-supplied forwarding header.
pub(super) fn restrict(app: Router, local: IpAddr) -> Router {
    app.layer(middleware::from_fn(
        move |ConnectInfo(peer): ConnectInfo<SocketAddr>, request: Request, next: Next| async move {
            if allows(local, peer.ip()) {
                next.run(request).await
            } else {
                StatusCode::FORBIDDEN.into_response()
            }
        },
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{body::Body, routing::get};
    use tower::ServiceExt;

    #[test]
    fn desktop_bind_scope() {
        let local = Ipv4Addr::LOCALHOST.into();
        for bad in [
            "0.0.0.0",
            "127.0.0.1",
            "169.254.1.1",
            "100.63.255.255",
            "100.128.0.0",
            "203.0.113.1",
        ] {
            assert!(validate(local, &[bad.parse().unwrap()]).is_err());
        }
        for bad in ["::", "0.0.0.0", "192.168.1.2", "203.0.113.1"] {
            assert!(validate(bad.parse().unwrap(), &[]).is_err());
        }
        assert!(validate(local, &[]).is_ok());
        for good in [
            "192.168.1.2",
            "10.1.2.3",
            "172.31.0.1",
            "100.64.0.1",
            "100.127.255.254",
        ] {
            assert!(validate(local, &[good.parse().unwrap()]).is_ok());
        }
    }

    #[tokio::test]
    async fn checks_socket_peer_even_with_spoofed_forwarding_headers() {
        for (local, peer, expected) in [
            ("127.0.0.1", "127.0.0.1", 200),
            ("127.0.0.1", "10.1.2.3", 403),
            ("10.1.2.3", "192.168.2.1", 200),
            ("10.1.2.3", "100.64.0.2", 403),
            ("100.64.1.1", "100.100.1.2", 200),
            ("100.64.1.1", "192.168.2.1", 403),
            ("100.64.1.1", "203.0.113.2", 403),
            ("10.1.2.3", "203.0.113.2", 403),
        ] {
            let router = restrict(
                Router::new().route("/", get(|| async { "ok" })),
                local.parse().unwrap(),
            );
            let request = Request::builder()
                .header("x-forwarded-for", local)
                .extension(ConnectInfo(
                    format!("{peer}:1234").parse::<SocketAddr>().unwrap(),
                ))
                .body(Body::empty())
                .unwrap();
            assert_eq!(router.oneshot(request).await.unwrap().status(), expected);
        }
    }
}
