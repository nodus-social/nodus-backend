//! What a service listens on.
//!
//! A deployment decides transport, not the binary: the same process accepts a Unix
//! socket path beside its neighbours in one container and a TCP address across hosts.
//! Every listener therefore takes an address string — `127.0.0.1:3000`,
//! `/var/run/app/api-http.sock`, `sd-listen` — and the parsing lives here so no
//! service grows its own socket-type switch.
//!
//! Unix sockets are unlinked before binding and removed on exit, so a restarted
//! process never fails with "address already in use" and never leaves a dead path
//! behind for an ingress to dial.

#![forbid(unsafe_code)]

use std::future::Future;
use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::path::Path;

use axum::extract::connect_info::Connected;
use axum::extract::{ConnectInfo, State};
use axum::Router;
use futures_util::stream::unfold;
use tokio_listener::{Listener, SomeSocketAddr, SystemOptions, UserOptions};
use tonic::transport::server::Router as GrpcRouter;

pub use tokio_listener::ListenerAddress as Address;

/// Parse a configured listen address.
///
/// # Errors
///
/// Returns a message naming the value when it is neither a socket address nor a
/// socket path, so a mistyped environment variable stops the process at boot with
/// something an operator can act on.
pub fn parse(value: &str) -> Result<Address, String> {
    let value = value.trim();
    // A client names a socket as `unix:///var/run/app/api.sock`; a listener names the same
    // file by path. The prefix is accepted so one spelling works on both sides of a
    // deployment.
    let path = value
        .strip_prefix("unix://")
        .or_else(|| value.strip_prefix("unix:"))
        .unwrap_or(value);
    path.parse::<Address>()
        .map_err(|error| format!("{value:?} is not a listen address: {error}"))
}

/// The address a service reports in its startup line.
#[must_use]
pub fn describe(address: &Address) -> String {
    address.to_string()
}

fn user_options() -> UserOptions {
    let mut options = UserOptions::default();
    // A killed process leaves its socket file behind; the replacement must not trip
    // over it.
    options.unix_listen_unlink = true;
    options
}

async fn bind(address: &Address) -> io::Result<Listener> {
    if let Address::Path(path) = address {
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                tokio::fs::create_dir_all(parent).await?;
            }
        }
    }
    Listener::bind(address, &SystemOptions::default(), &user_options()).await
}

async fn release(address: &Address) {
    if let Address::Path(path) = address {
        remove_socket(path).await;
    }
}

async fn remove_socket(path: &Path) {
    if let Err(error) = tokio::fs::remove_file(path).await {
        if error.kind() != io::ErrorKind::NotFound {
            tracing::warn!(path = %path.display(), %error, "could not remove the socket");
        }
    }
}

/// Environment variable naming the comma-separated CIDRs of reverse proxies whose
/// `X-Forwarded-For` header a TCP listener may read.
const TRUSTED_PROXIES_ENV: &str = "NODUS_TRUSTED_PROXIES";

/// One configured CIDR a TCP peer may match to be treated as a trusted ingress.
#[derive(Clone, Debug, PartialEq, Eq)]
struct Cidr {
    network: IpAddr,
    bits: u8,
}

impl Cidr {
    fn parse(raw: &str) -> Result<Self, String> {
        let raw = raw.trim();
        if raw.is_empty() {
            return Err("a CIDR is required".to_owned());
        }
        let (address, prefix) = match raw.split_once('/') {
            Some((address, bits)) => (address, Some(bits)),
            None => (raw, None),
        };
        let address: IpAddr = address
            .parse()
            .map_err(|_| format!("{raw:?} is not an IPv4 or IPv6 address or CIDR"))?;
        let address = canonical_ip(address);
        let max = match address {
            IpAddr::V4(_) => 32,
            IpAddr::V6(_) => 128,
        };
        let bits = match prefix {
            Some(bits) => bits
                .parse::<u8>()
                .map_err(|_| format!("{raw:?} has an invalid prefix length"))?,
            None => max,
        };
        if bits > max {
            return Err(format!("{raw:?} has a prefix longer than {max} bits"));
        }
        let network = match address {
            IpAddr::V4(ip) => IpAddr::V4(Ipv4Addr::from(u32::from(ip) & mask_v4(bits))),
            IpAddr::V6(ip) => IpAddr::V6(Ipv6Addr::from(u128::from(ip) & mask_v6(bits))),
        };
        Ok(Self { network, bits })
    }

    fn contains(&self, address: IpAddr) -> bool {
        let address = canonical_ip(address);
        match (self.network, address) {
            (IpAddr::V4(network), IpAddr::V4(address)) => {
                u32::from(address) & mask_v4(self.bits) == u32::from(network)
            }
            (IpAddr::V6(network), IpAddr::V6(address)) => {
                u128::from(address) & mask_v6(self.bits) == u128::from(network)
            }
            _ => false,
        }
    }
}

/// The configured reverse-proxy allowlist for TCP listeners.
///
/// Empty by default: a directly exposed listener publishes the accepted socket peer and
/// ignores `x-forwarded-for`, so a client cannot choose the address the service records or
/// checks against `ip_block`. Only a peer inside one of these CIDRs may name the caller
/// through the rightmost forwarded hop.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct TrustedProxies(Vec<Cidr>);

impl TrustedProxies {
    fn parse(raw: &str) -> Result<Self, String> {
        let mut cidrs = Vec::new();
        for entry in raw.split(',') {
            let entry = entry.trim();
            if entry.is_empty() {
                continue;
            }
            cidrs.push(Cidr::parse(entry)?);
        }
        Ok(Self(cidrs))
    }

    fn contains(&self, address: IpAddr) -> bool {
        self.0.iter().any(|cidr| cidr.contains(address))
    }
}

fn trusted_proxies_from_env() -> Result<TrustedProxies, String> {
    match std::env::var(TRUSTED_PROXIES_ENV) {
        Ok(raw) => {
            TrustedProxies::parse(&raw).map_err(|error| format!("{TRUSTED_PROXIES_ENV}: {error}"))
        }
        Err(std::env::VarError::NotPresent) => Ok(TrustedProxies::default()),
        Err(std::env::VarError::NotUnicode(_)) => {
            Err(format!("{TRUSTED_PROXIES_ENV} is not valid UTF-8"))
        }
    }
}

fn canonical_ip(address: IpAddr) -> IpAddr {
    match address {
        // A dual-stack listener reports IPv4 callers as `::ffff:a.b.c.d`; compare them as
        // IPv4 so a v4 CIDR still matches the peer.
        IpAddr::V6(ip) => ip.to_ipv4_mapped().map_or(IpAddr::V6(ip), IpAddr::V4),
        IpAddr::V4(ip) => IpAddr::V4(ip),
    }
}

fn mask_v4(bits: u8) -> u32 {
    if bits == 0 {
        0
    } else {
        u32::MAX << (32 - u32::from(bits))
    }
}

fn mask_v6(bits: u8) -> u128 {
    if bits == 0 {
        0
    } else {
        u128::MAX << (128 - u32::from(bits))
    }
}

/// Serve an axum router on either transport until `shutdown` resolves.
///
/// On a TCP address the accepted socket names the caller and is published as
/// `ConnectInfo<SocketAddr>`. A forwarded header is a claim rather than an observation, so
/// it is ignored unless the socket peer is in `NODUS_TRUSTED_PROXIES` (comma-separated
/// CIDRs, empty by default): a trusted ingress appends the caller it observed to the right
/// of `x-forwarded-for`, and client-supplied entries arrive to its left. Behind a socket
/// path or abstract socket only the local ingress can dial it and it knows the caller the
/// same way, with no configuration needed.
///
/// # Errors
///
/// Returns the bind or accept failure, or an invalid `NODUS_TRUSTED_PROXIES` value; the
/// caller should stop the process, because a service that cannot listen is not healthy.
pub async fn serve_http<F>(address: &Address, router: Router, shutdown: F) -> io::Result<()>
where
    F: Future<Output = ()> + Send + 'static,
{
    let trusted = trusted_proxies_from_env()
        .map_err(|message| io::Error::new(io::ErrorKind::InvalidInput, message))?;
    serve_http_with_trusted(address, router, trusted, shutdown).await
}

async fn serve_http_with_trusted<F>(
    address: &Address,
    router: Router,
    trusted: TrustedProxies,
    shutdown: F,
) -> io::Result<()>
where
    F: Future<Output = ()> + Send + 'static,
{
    let listener = bind(address).await?;
    let router = match address {
        Address::Path(_) | Address::Abstract(_) => {
            router.layer(axum::middleware::from_fn(peer_from_ingress))
        }
        _ => router.layer(axum::middleware::from_fn_with_state(
            trusted,
            transport_peer,
        )),
    };
    tracing::info!(listen = %address, "http listening");
    let served = axum::serve(
        listener,
        router.into_make_service_with_connect_info::<TransportPeer>(),
    )
    .with_graceful_shutdown(shutdown)
    .await;
    release(address).await;
    served
}

/// Serve a tonic router on either transport until `shutdown` resolves.
///
/// # Errors
///
/// Returns the bind failure or the server's own error; both mean the process should
/// stop rather than run without the service its peers expect.
pub async fn serve_grpc<F>(address: &Address, router: GrpcRouter, shutdown: F) -> io::Result<()>
where
    F: Future<Output = ()> + Send + 'static,
{
    let listener = bind(address).await?;
    // Debug, because every caller announces the address it was given along with its own
    // name: one listen should produce one line.
    tracing::debug!(listen = %address, "grpc listening");
    let incoming = unfold(listener, |mut listener| async move {
        match listener.accept().await {
            Ok((connection, _peer)) => Some((Ok::<_, io::Error>(connection), listener)),
            Err(error) => Some((Err(error), listener)),
        }
    });
    let served = router
        .serve_with_incoming_shutdown(incoming, shutdown)
        .await
        .map_err(io::Error::other);
    release(address).await;
    served
}

/// The peer the listener observed before it is published as `ConnectInfo<SocketAddr>`.
///
/// A TCP connection has a socket peer. A Unix socket path or abstract socket has none, and
/// its caller is read from the ingress headers instead. Other listener variants (`Inetd`,
/// `FromFd`, `Vsock`) expose no socket peer either and publish no `ConnectInfo<SocketAddr>`.
#[derive(Clone, Copy, Debug)]
struct TransportPeer(Option<SocketAddr>);

impl Connected<axum::serve::IncomingStream<'_, Listener>> for TransportPeer {
    fn connect_info(stream: axum::serve::IncomingStream<'_, Listener>) -> Self {
        match stream.remote_addr() {
            SomeSocketAddr::Tcp(address) => Self(Some(*address)),
            _ => Self(None),
        }
    }
}

/// Publish the caller as the `ConnectInfo<SocketAddr>` handlers read.
///
/// The accepted socket is the caller unless it is a configured trusted proxy, in which
/// case the rightmost `x-forwarded-for` hop that proxy appended is the caller.
async fn transport_peer(
    State(trusted): State<TrustedProxies>,
    mut request: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    let socket = request
        .extensions()
        .get::<ConnectInfo<TransportPeer>>()
        .and_then(|ConnectInfo(TransportPeer(peer))| *peer);
    if let Some(peer) = caller_peer(socket, &trusted, &request) {
        request.extensions_mut().insert(ConnectInfo(peer));
    }
    next.run(request).await
}

fn caller_peer(
    socket: Option<SocketAddr>,
    trusted: &TrustedProxies,
    request: &axum::extract::Request,
) -> Option<SocketAddr> {
    let socket = socket?;
    if !trusted.contains(socket.ip()) {
        return Some(socket);
    }
    Some(forwarded_peer(request, Some(trusted)).unwrap_or(socket))
}

/// Take the caller's address from the ingress that dialled this socket.
///
/// Trust model: only a local reverse proxy can dial a socket path, and it appends the
/// peer it observed to the right of `x-forwarded-for`. A client-supplied entry arrives to
/// the left of that hop, so the rightmost entry is the observed caller and the leftmost
/// ones are claims that must not be read.
async fn peer_from_ingress(
    mut request: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    if let Some(peer) = forwarded_peer(&request, None) {
        request.extensions_mut().insert(ConnectInfo(peer));
    }
    next.run(request).await
}

fn forwarded_peer(
    request: &axum::extract::Request,
    trusted: Option<&TrustedProxies>,
) -> Option<SocketAddr> {
    let mut rightmost_valid = None;
    for value in request.headers().get_all("x-forwarded-for").iter().rev() {
        let Ok(value) = value.to_str() else {
            continue;
        };
        for part in value.rsplit(',') {
            let Ok(ip) = part.trim().parse::<IpAddr>() else {
                continue;
            };
            if rightmost_valid.is_none() {
                rightmost_valid = Some(ip);
            }
            if trusted.is_none_or(|t| !t.contains(ip)) {
                return Some(SocketAddr::new(ip, 0));
            }
        }
    }
    rightmost_valid.map(|ip| SocketAddr::new(ip, 0))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_tcp_address_parses() {
        assert_eq!(
            parse("127.0.0.1:3000").expect("tcp"),
            Address::Tcp("127.0.0.1:3000".parse().expect("socket"))
        );
    }

    #[test]
    fn a_socket_path_parses() {
        assert_eq!(
            parse("/var/run/app/api-http.sock").expect("path"),
            Address::Path("/var/run/app/api-http.sock".into())
        );
    }

    #[test]
    fn a_socket_path_may_be_written_as_a_client_names_it() {
        assert_eq!(
            parse("unix:/var/run/app/api-http.sock").expect("short prefix"),
            Address::Path("/var/run/app/api-http.sock".into())
        );
        assert_eq!(
            parse("unix:///var/run/app/api-grpc.sock").expect("url prefix"),
            Address::Path("/var/run/app/api-grpc.sock".into())
        );
    }

    #[test]
    fn a_mistyped_address_names_the_value() {
        let refused = parse("localhost:3000").expect_err("hostnames are not addresses");
        assert!(refused.contains("localhost:3000"), "{refused}");
    }

    #[test]
    fn the_rightmost_forwarded_hop_is_the_caller() {
        let request = axum::extract::Request::builder()
            .header("x-forwarded-for", "spoofed, 203.0.113.7")
            .body(axum::body::Body::empty())
            .expect("request");
        assert_eq!(
            forwarded_peer(&request, None),
            Some(SocketAddr::new("203.0.113.7".parse().expect("ip"), 0))
        );
    }

    #[test]
    fn an_earlier_forwarded_hop_cannot_choose_the_caller() {
        let request = axum::extract::Request::builder()
            .header("x-forwarded-for", "198.51.100.1, 203.0.113.7")
            .body(axum::body::Body::empty())
            .expect("request");
        assert_eq!(
            forwarded_peer(&request, None),
            Some(SocketAddr::new("203.0.113.7".parse().expect("ip"), 0))
        );
    }

    #[test]
    fn without_a_forwarded_header_there_is_no_caller() {
        let request = axum::extract::Request::builder()
            .body(axum::body::Body::empty())
            .expect("request");
        assert_eq!(forwarded_peer(&request, None), None);
    }

    #[test]
    fn trusted_proxy_cidrs_parse_and_match() {
        let trusted = TrustedProxies::parse("10.0.1.2/32, 192.0.2.0/24, 2001:db8::/32")
            .expect("trusted proxies");
        assert!(trusted.contains("10.0.1.2".parse().expect("ipv4")));
        assert!(!trusted.contains("10.0.1.3".parse().expect("ipv4")));
        assert!(trusted.contains("192.0.2.55".parse().expect("ipv4")));
        assert!(trusted.contains("2001:db8:abcd::1".parse().expect("ipv6")));
        assert!(!trusted.contains("2001:db9::1".parse().expect("ipv6")));
        assert!(
            trusted.contains("::ffff:10.0.1.2".parse().expect("mapped ipv4")),
            "a dual-stack peer matches the IPv4 proxy address"
        );
    }

    #[test]
    fn an_empty_trusted_proxy_list_trusts_nobody() {
        let trusted = TrustedProxies::parse("  ").expect("empty trusted proxies");
        assert_eq!(trusted, TrustedProxies::default());
        assert!(!trusted.contains("127.0.0.1".parse().expect("ipv4")));
    }

    #[test]
    fn a_mistyped_trusted_proxy_names_the_value() {
        let refused = TrustedProxies::parse("10.0.1.0/33").expect_err("prefix too long");
        assert!(refused.contains("10.0.1.0/33"), "{refused}");
    }

    async fn tcp_peer_seen(trusted: TrustedProxies, forwarded: Option<&str>) -> String {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

        let reservation = std::net::TcpListener::bind("127.0.0.1:0").expect("reserve");
        let address = reservation.local_addr().expect("reserved address");
        drop(reservation);
        let listen = parse(&address.to_string()).expect("address");
        let router = Router::new().route(
            "/",
            axum::routing::get(|ConnectInfo(peer): ConnectInfo<SocketAddr>| async move {
                peer.ip().to_string()
            }),
        );
        let server = tokio::spawn(async move {
            serve_http_with_trusted(&listen, router, trusted, std::future::pending())
                .await
                .expect("serve");
        });

        let mut stream = loop {
            match tokio::net::TcpStream::connect(address).await {
                Ok(stream) => break stream,
                Err(_) => tokio::time::sleep(std::time::Duration::from_millis(10)).await,
            }
        };
        let request = match forwarded {
            Some(header) => format!(
                "GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\nX-Forwarded-For: {header}\r\n\r\n"
            ),
            None => "GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n".to_owned(),
        };
        stream
            .write_all(request.as_bytes())
            .await
            .expect("write request");
        let mut response = String::new();
        stream
            .read_to_string(&mut response)
            .await
            .expect("read response");
        server.abort();
        let _ = server.await;
        response
            .rsplit_once("\r\n\r\n")
            .map_or(response.as_str(), |(_, body)| body)
            .to_owned()
    }

    #[tokio::test]
    async fn a_trusted_proxy_peer_takes_the_rightmost_forwarded_hop() {
        let trusted = TrustedProxies::parse("127.0.0.0/8").expect("trusted proxies");
        let peer = tcp_peer_seen(trusted, Some("198.51.100.1, 203.0.113.7")).await;
        assert_eq!(peer, "203.0.113.7");
    }

    #[tokio::test]
    async fn a_trusted_proxy_chain_skips_internal_hops_from_the_right() {
        let trusted = TrustedProxies::parse("10.0.1.2/32,127.0.0.1/32").expect("trusted proxies");
        let peer = tcp_peer_seen(trusted, Some("198.51.100.1, 203.0.113.7, 10.0.1.2")).await;
        assert_eq!(peer, "203.0.113.7");
    }

    #[tokio::test]
    async fn an_all_trusted_chain_falls_back_to_the_rightmost_valid_hop() {
        let trusted = TrustedProxies::parse("10.0.1.2/32,127.0.0.1/32").expect("trusted proxies");
        let peer = tcp_peer_seen(trusted, Some("127.0.0.1, 10.0.1.2")).await;
        assert_eq!(peer, "10.0.1.2");
    }

    #[tokio::test]
    async fn an_untrusted_proxy_peer_keeps_the_socket_peer() {
        let trusted = TrustedProxies::parse("10.0.1.2/32").expect("trusted proxies");
        let peer = tcp_peer_seen(trusted, Some("198.51.100.1, 203.0.113.7")).await;
        assert_eq!(peer, "127.0.0.1");
    }

    #[tokio::test]
    async fn the_default_trusted_proxy_list_rejects_spoofing() {
        let peer = tcp_peer_seen(TrustedProxies::default(), Some("203.0.113.7")).await;
        assert_eq!(peer, "127.0.0.1");
    }

    #[tokio::test]
    async fn a_tcp_listener_publishes_the_socket_peer() {
        use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

        let reservation = std::net::TcpListener::bind("127.0.0.1:0").expect("reserve");
        let address = reservation.local_addr().expect("reserved address");
        drop(reservation);
        let listen = parse(&address.to_string()).expect("address");
        let router = Router::new().route(
            "/",
            axum::routing::get(|ConnectInfo(peer): ConnectInfo<SocketAddr>| async move {
                peer.ip().to_string()
            }),
        );
        let server = tokio::spawn(async move {
            serve_http(&listen, router, std::future::pending())
                .await
                .expect("serve");
        });

        let mut stream = loop {
            match tokio::net::TcpStream::connect(address).await {
                Ok(stream) => break stream,
                Err(_) => tokio::time::sleep(std::time::Duration::from_millis(10)).await,
            }
        };
        stream
            .write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .await
            .expect("write request");
        let mut response = String::new();
        stream
            .read_to_string(&mut response)
            .await
            .expect("read response");
        assert!(
            response.ends_with("127.0.0.1"),
            "handler must see the socket peer: {response}"
        );

        server.abort();
        let _ = server.await;
    }
}
