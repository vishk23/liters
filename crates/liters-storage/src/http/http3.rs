//! An HTTP/3 (QUIC) client transport for the liters replication protocol,
//! backed by [quiche](https://github.com/cloudflare/quiche) (feature `http3`).
//!
//! This is a third [`HttpTransport`] alongside the built-in
//! [`StdNetTransport`](super::StdNetTransport) and the embedder-supplied
//! foreign transport (mobile). It changes only the *carrier*: the same request
//! heads, the same listing bodies, and the same `liters-stream` frame grammar
//! ride HTTP/3 DATA frames instead of an HTTP/1.1 socket, so the protocol — and
//! its version — are unchanged (docs/http-protocol.md, "Client transport is
//! pluggable"). A liters server does not speak HTTP/3 yet; point this transport
//! at an h3 edge/proxy that terminates QUIC and forwards to a liters mount, or
//! at a future h3-capable server.
//!
//! QUIC always carries TLS 1.3, so this transport owns TLS: `https://` URLs
//! work with no reverse proxy, and the peer certificate is verified against a
//! configurable trust anchor ([`Http3Config::ca_file`]) unless verification is
//! explicitly disabled.
//!
//! ## Structure
//!
//! quiche is sans-I/O: it parses/produces UDP datagrams and exposes an HTTP/3
//! state machine, but owns no socket and no event loop. [`Http3Transport`]
//! supplies both, synchronously, so it satisfies the blocking
//! [`HttpTransport::execute`] contract:
//!
//! * [`Http3Transport::execute`] resolves the peer, opens a `connect`-ed
//!   [`UdpSocket`], drives the QUIC handshake to `established`, opens the HTTP/3
//!   layer, sends the request head (and streams a `PUT` body), then reads the
//!   response head. It hands back a [`TransportResponse`] whose body is an
//!   [`Http3Body`] that owns the whole connection and keeps pumping it.
//! * The [`Driver`] is the pump: `flush` drains quiche's egress to the socket,
//!   `pump` blocks one bounded tick on ingress and feeds it back in. Every
//!   blocking wait is capped by a short tick so the [`Cancel`] token is observed
//!   promptly and a `long_lived` (`/stream`) body can surface idle ticks —
//!   exactly the [`BodyRead::Idle`] contract the built-in transport provides via
//!   a socket read timeout.

use std::io::Read;
use std::net::{SocketAddr, ToSocketAddrs, UdpSocket};
use std::time::{Duration, Instant};

use quiche::h3::NameValue;
use rand::RngCore;

use crate::{Result, StorageError};

use super::transport::{
    BodyRead, Cancel, HttpTransport, TransportBody, TransportRequest, TransportResponse,
};

/// UDP payload ceiling for both directions. 1350 stays under the common
/// path MTU (1500 − IPv6/UDP headers − a safety margin) so datagrams are not
/// fragmented; quiche never emits a `send` larger than this once configured.
const MAX_DATAGRAM_SIZE: usize = 1350;

/// The `/stream` idle tick: a `long_lived` body with no ingress for this long
/// yields one [`BodyRead::Idle`], so the follower stays cancel-responsive and
/// runs its own dead-man timer (parity with [`super::transport`]'s
/// `STREAM_TICK`).
const STREAM_TICK: Duration = Duration::from_secs(1);

/// The ingress tick for short (non-`long_lived`) waits and the handshake:
/// small enough that cancellation is observed within it, while the caller's
/// cumulative `io_timeout` bounds a genuinely stalled transfer.
const SHORT_TICK: Duration = Duration::from_millis(250);

/// Tuning for [`Http3Transport`]. The timeout defaults mirror
/// [`HttpClientOptions`](super::HttpClientOptions) so switching transports does
/// not silently change stall behavior.
#[derive(Clone, Debug)]
pub struct Http3Config {
    /// Wall-clock budget for the QUIC handshake to reach `established`
    /// (resolve + 1-RTT). Default 10s.
    pub connect_timeout: Duration,
    /// Cumulative zero-progress budget for a short request (head read, body
    /// read on a non-stream response, upload). Default 30s.
    pub io_timeout: Duration,
    /// QUIC `max_idle_timeout` advertised to the peer (ms on the wire).
    /// Default 30s.
    pub idle_timeout: Duration,
    /// Verify the peer certificate chain. Default `true`.
    pub verify_peer: bool,
    /// PEM bundle of trust anchors used when `verify_peer` is set. `None` uses
    /// quiche's default (BoringSSL built-in, typically empty) — set this to the
    /// system bundle (e.g. `/etc/ssl/certs/ca-certificates.crt`) or a private
    /// CA. Ignored when `verify_peer` is `false`.
    pub ca_file: Option<String>,
}

impl Default for Http3Config {
    fn default() -> Self {
        Http3Config {
            connect_timeout: Duration::from_secs(10),
            io_timeout: Duration::from_secs(30),
            idle_timeout: Duration::from_secs(30),
            verify_peer: true,
            ca_file: None,
        }
    }
}

/// A quiche-backed HTTP/3 transport. Construct one and share it (behind the
/// `Arc` [`HttpReplicaClient::with_transport`](super::HttpReplicaClient::with_transport)
/// takes) across every follower on a host. Unlike a pooled HTTP/2 transport,
/// each [`execute`](HttpTransport::execute) opens its own QUIC connection: this
/// is the same one-request-per-connection shape as the built-in transport, now
/// over QUIC+TLS. (Coalescing many requests onto one QUIC connection would need
/// a shared, mutex-guarded [`Driver`]; the seam allows it, but it is out of
/// scope here.)
#[derive(Clone, Debug)]
pub struct Http3Transport {
    config: Http3Config,
}

impl Http3Transport {
    pub fn new(config: Http3Config) -> Http3Transport {
        Http3Transport { config }
    }
}

impl HttpTransport for Http3Transport {
    fn execute(&self, req: TransportRequest<'_, '_>) -> Result<TransportResponse> {
        let target = parse_h3_url(req.url)?;
        req.cancel.check()?;

        // Resolve + open the socket. Resolution failure is transient
        // (Unavailable), matching the built-in transport's treatment.
        let peer = resolve(&target.host, target.port, &req.cancel)?;
        let socket = bind_socket(peer)?;
        socket
            .connect(peer)
            .map_err(|e| StorageError::Unavailable(format!("udp connect {peer}: {e}")))?;
        // After connect(), local_addr() is the concrete source the OS chose —
        // the address quiche must see as `to` on every received datagram.
        let local = socket
            .local_addr()
            .map_err(|e| StorageError::Unavailable(format!("udp local addr: {e}")))?;

        let mut config = build_quic_config(&self.config)?;
        let mut scid = [0u8; quiche::MAX_CONN_ID_LEN];
        rand::rng().fill_bytes(&mut scid);
        let scid = quiche::ConnectionId::from_ref(&scid);

        let conn = quiche::connect(Some(&target.host), &scid, local, peer, &mut config)
            .map_err(|e| StorageError::Unavailable(format!("quic connect: {e}")))?;

        let mut driver = Driver { socket, local, conn, h3: None, cancel: req.cancel.clone() };
        driver.handshake(self.config.connect_timeout)?;

        // The HTTP/3 control/QPACK streams open lazily on the first send below.
        let h3_config = quiche::h3::Config::new()
            .map_err(|e| StorageError::Unavailable(format!("h3 config: {e}")))?;
        let h3 = quiche::h3::Connection::with_transport(&mut driver.conn, &h3_config)
            .map_err(|e| StorageError::Unavailable(format!("h3 open: {e}")))?;
        driver.h3 = Some(h3);

        let headers = build_h3_headers(req.method, &target, &req.headers);
        let has_body = req.body.is_some();
        let stream_id = driver.send_request(&headers, !has_body, self.config.io_timeout)?;
        if let Some(body) = req.body {
            driver.send_body(stream_id, body, self.config.io_timeout)?;
        }

        let (status, headers) = driver.read_response_head(stream_id, self.config.io_timeout)?;
        Ok(TransportResponse {
            status,
            headers,
            body: Box::new(Http3Body {
                driver,
                stream_id,
                long_lived: req.long_lived,
                io_timeout: self.config.io_timeout,
                peer_finished: false,
                last_progress: Instant::now(),
            }),
        })
    }
}

// ---------------------------------------------------------------------------
// URL + header shaping.

/// The pieces of a request URL the transport needs: `:authority` is
/// `host:port`, `:path` is `path?query`.
struct H3Target {
    scheme: String,
    host: String,
    port: u16,
    /// `/path?query`, always beginning with `/`.
    path: String,
}

/// Splits `scheme://host[:port]/path?query` into its HTTP/3 pieces. Accepts
/// `https` (the norm — QUIC is always TLS) and `http` (the transport still runs
/// TLS; only the `:scheme` pseudo-header echoes what was configured). Supports
/// `[v6]` bracketed authorities. Default port is scheme-derived (443/80).
fn parse_h3_url(url: &str) -> Result<H3Target> {
    let (scheme, default_port, rest) = if let Some(rest) = url.strip_prefix("https://") {
        ("https", 443u16, rest)
    } else if let Some(rest) = url.strip_prefix("http://") {
        ("http", 80u16, rest)
    } else {
        return Err(StorageError::Other(format!(
            "invalid liters url {url:?}: expected https://host[:port][/path]"
        )));
    };

    let (authority, path) = match rest.find('/') {
        Some(i) => (&rest[..i], rest[i..].to_string()),
        None => (rest, "/".to_string()),
    };
    if authority.contains('@') {
        return Err(StorageError::Other("userinfo in url is not supported".into()));
    }

    let (host, port) = if let Some(v6) = authority.strip_prefix('[') {
        let (host, tail) = v6
            .split_once(']')
            .ok_or_else(|| StorageError::Other(format!("bad ipv6 authority {authority:?}")))?;
        let port = match tail {
            "" => default_port,
            tail => tail
                .strip_prefix(':')
                .and_then(|p| p.parse::<u16>().ok())
                .ok_or_else(|| StorageError::Other(format!("bad port in {authority:?}")))?,
        };
        (host.to_string(), port)
    } else {
        match authority.rsplit_once(':') {
            Some((h, p)) => (
                h.to_string(),
                p.parse::<u16>()
                    .map_err(|_| StorageError::Other(format!("bad port in {authority:?}")))?,
            ),
            None => (authority.to_string(), default_port),
        }
    };
    if host.is_empty() {
        return Err(StorageError::Other(format!("missing host in url {url:?}")));
    }
    Ok(H3Target { scheme: scheme.to_string(), host, port, path })
}

/// Builds the HTTP/3 request header list: the four required pseudo-headers plus
/// the client's semantic headers (already lowercase, validated at client
/// construction). `:authority` always carries the port so a non-default port
/// reaches an origin-routing proxy.
fn build_h3_headers(
    method: &str,
    target: &H3Target,
    extra: &[(String, String)],
) -> Vec<quiche::h3::Header> {
    let authority = format!("{}:{}", target.host, target.port);
    let mut headers = vec![
        quiche::h3::Header::new(b":method", method.as_bytes()),
        quiche::h3::Header::new(b":scheme", target.scheme.as_bytes()),
        quiche::h3::Header::new(b":authority", authority.as_bytes()),
        quiche::h3::Header::new(b":path", target.path.as_bytes()),
    ];
    for (name, value) in extra {
        headers.push(quiche::h3::Header::new(name.as_bytes(), value.as_bytes()));
    }
    headers
}

// ---------------------------------------------------------------------------
// Socket + config helpers.

/// Resolves `host:port` to a single peer address, checking the token so a
/// cancel during a slow resolver returns promptly.
fn resolve(host: &str, port: u16, cancel: &Cancel) -> Result<SocketAddr> {
    cancel.check()?;
    (host, port)
        .to_socket_addrs()
        .map_err(|e| StorageError::Unavailable(format!("resolve {host}:{port}: {e}")))?
        .next()
        .ok_or_else(|| StorageError::Unavailable(format!("no addresses for {host}:{port}")))
}

/// Binds an ephemeral UDP socket in the peer's address family.
fn bind_socket(peer: SocketAddr) -> Result<UdpSocket> {
    let bind: SocketAddr = if peer.is_ipv6() {
        "[::]:0".parse().unwrap()
    } else {
        "0.0.0.0:0".parse().unwrap()
    };
    UdpSocket::bind(bind).map_err(|e| StorageError::Unavailable(format!("udp bind: {e}")))
}

fn build_quic_config(cfg: &Http3Config) -> Result<quiche::Config> {
    let mut config = quiche::Config::new(quiche::PROTOCOL_VERSION)
        .map_err(|e| StorageError::Other(format!("quic config: {e}")))?;
    let protos: [&[u8]; 1] = [b"h3"];
    config
        .set_application_protos(&protos)
        .map_err(|e| StorageError::Other(format!("quic alpn: {e}")))?;
    config.set_max_idle_timeout(cfg.idle_timeout.as_millis() as u64);
    config.set_max_recv_udp_payload_size(MAX_DATAGRAM_SIZE);
    config.set_max_send_udp_payload_size(MAX_DATAGRAM_SIZE);
    // Generous flow-control windows: a large `/ltx` fetch should not stall on
    // window updates, and there is only one request in flight per connection.
    config.set_initial_max_data(16 << 20);
    config.set_initial_max_stream_data_bidi_local(8 << 20);
    config.set_initial_max_stream_data_bidi_remote(8 << 20);
    config.set_initial_max_stream_data_uni(1 << 20);
    config.set_initial_max_streams_bidi(16);
    config.set_initial_max_streams_uni(16);
    // Single-path client: no migration.
    config.set_disable_active_migration(true);

    config.verify_peer(cfg.verify_peer);
    if cfg.verify_peer {
        if let Some(ca) = &cfg.ca_file {
            config
                .load_verify_locations_from_file(ca)
                .map_err(|e| StorageError::Other(format!("load ca {ca:?}: {e}")))?;
        }
    }
    Ok(config)
}

// ---------------------------------------------------------------------------
// The connection pump.

/// Owns the socket and quiche state and drives them synchronously. Created in
/// [`Http3Transport::execute`] and moved into the response [`Http3Body`], so a
/// single object services the handshake, the request, and every body read.
struct Driver {
    socket: UdpSocket,
    local: SocketAddr,
    conn: quiche::Connection,
    /// `Some` after the HTTP/3 layer is opened (right after the handshake).
    h3: Option<quiche::h3::Connection>,
    cancel: Cancel,
}

/// What one [`Driver::pump`] observed on the socket.
enum Pumped {
    /// A datagram arrived and was fed to quiche.
    Progress,
    /// The tick expired with no datagram (quiche's timers were serviced).
    Idle,
}

impl Driver {
    /// Drains every datagram quiche wants to send onto the socket. A full send
    /// buffer (`WouldBlock`) is not an error — quiche will re-offer the bytes.
    fn flush(&mut self) -> Result<()> {
        let mut out = [0u8; MAX_DATAGRAM_SIZE];
        loop {
            match self.conn.send(&mut out) {
                Ok((len, _info)) => match self.socket.send(&out[..len]) {
                    Ok(_) => {}
                    Err(e) if is_would_block(&e) => break,
                    Err(e) => return Err(StorageError::Unavailable(format!("udp send: {e}"))),
                },
                Err(quiche::Error::Done) => break,
                Err(e) => return Err(StorageError::Unavailable(format!("quic send: {e}"))),
            }
        }
        Ok(())
    }

    /// Sends pending egress, then blocks up to `max_wait` (capped by quiche's
    /// own timeout) for one ingress datagram, feeding it back in. A tick
    /// expiry services quiche's loss/idle timers and reports [`Pumped::Idle`].
    fn pump(&mut self, max_wait: Duration) -> Result<Pumped> {
        // A single check here keeps every pump-driven loop (handshake, header
        // wait, and the non-long-lived body read that loops internally up to
        // `io_timeout`) cancel-responsive within one tick.
        self.cancel.check()?;
        self.flush()?;
        if self.conn.is_closed() {
            return Err(StorageError::Unavailable("quic connection closed".into()));
        }
        let wait = match self.conn.timeout() {
            Some(t) => t.min(max_wait),
            None => max_wait,
        }
        .max(Duration::from_millis(1));
        self.socket
            .set_read_timeout(Some(wait))
            .map_err(|e| StorageError::Unavailable(format!("udp set timeout: {e}")))?;

        let mut buf = [0u8; 65535];
        match self.socket.recv_from(&mut buf) {
            Ok((len, from)) => {
                let info = quiche::RecvInfo { from, to: self.local };
                match self.conn.recv(&mut buf[..len], info) {
                    Ok(_) | Err(quiche::Error::Done) => {}
                    Err(e) => return Err(StorageError::Unavailable(format!("quic recv: {e}"))),
                }
                self.flush()?;
                Ok(Pumped::Progress)
            }
            Err(e) if is_would_block(&e) => {
                self.conn.on_timeout();
                self.flush()?;
                Ok(Pumped::Idle)
            }
            Err(e) => Err(StorageError::Unavailable(format!("udp recv: {e}"))),
        }
    }

    /// Pumps until the QUIC handshake completes or `timeout`/cancel fires.
    fn handshake(&mut self, timeout: Duration) -> Result<()> {
        let start = Instant::now();
        while !self.conn.is_established() {
            self.cancel.check()?;
            if start.elapsed() >= timeout {
                return Err(StorageError::Unavailable(format!(
                    "quic handshake timed out after {}s",
                    timeout.as_secs()
                )));
            }
            self.pump(SHORT_TICK)?;
            if self.conn.is_closed() {
                return Err(StorageError::Unavailable(
                    "quic connection closed during handshake".into(),
                ));
            }
        }
        Ok(())
    }

    /// Sends the request head, retrying across pumps while HTTP/3 has no stream
    /// credit yet. Returns the request stream id.
    fn send_request(
        &mut self,
        headers: &[quiche::h3::Header],
        fin: bool,
        timeout: Duration,
    ) -> Result<u64> {
        let start = Instant::now();
        loop {
            self.cancel.check()?;
            let res = self.h3.as_mut().unwrap().send_request(&mut self.conn, headers, fin);
            match res {
                Ok(stream_id) => {
                    self.flush()?;
                    return Ok(stream_id);
                }
                // No stream credit / blocked on flow control: pump and retry.
                Err(quiche::h3::Error::StreamBlocked) | Err(quiche::h3::Error::Done) => {
                    if start.elapsed() >= timeout {
                        return Err(StorageError::Unavailable(
                            "timed out opening h3 request stream".into(),
                        ));
                    }
                    self.pump(SHORT_TICK)?;
                }
                Err(e) => return Err(map_h3_err("send request", e)),
            }
        }
    }

    /// Streams a `PUT` body as HTTP/3 DATA frames, then finishes the stream.
    /// Flow-control backpressure (`Done`) is resolved by pumping. The stall
    /// budget resets on any accepted byte, so a slow-but-flowing upload is
    /// never killed.
    fn send_body(
        &mut self,
        stream_id: u64,
        body: &mut (dyn Read + Send),
        timeout: Duration,
    ) -> Result<()> {
        let mut buf = vec![0u8; 64 << 10];
        let mut filled = 0usize;
        let mut offset = 0usize;
        let mut eof = false;
        let mut stalled = Instant::now();

        loop {
            self.cancel.check()?;
            if offset == filled && !eof {
                // The body source is local (the writer's file / compactor
                // spool): its failures stay Io, not Unavailable.
                match body.read(&mut buf) {
                    Ok(0) => eof = true,
                    Ok(n) => {
                        filled = n;
                        offset = 0;
                    }
                    Err(e) => return Err(e.into()),
                }
            }

            let (data, fin): (&[u8], bool) = if offset < filled {
                (&buf[offset..filled], false)
            } else {
                // All read bytes are sent; close the stream with an empty
                // fin DATA frame.
                (&[], true)
            };

            match self.h3.as_mut().unwrap().send_body(&mut self.conn, stream_id, data, fin) {
                Ok(n) => {
                    offset += n;
                    if n > 0 {
                        stalled = Instant::now();
                    }
                    self.flush()?;
                    if fin {
                        return Ok(());
                    }
                }
                // No send capacity: pump to open the window, then retry the
                // same slice.
                Err(quiche::h3::Error::Done) => {
                    if stalled.elapsed() >= timeout {
                        return Err(StorageError::Unavailable(format!(
                            "upload stalled: no progress for {}s",
                            timeout.as_secs()
                        )));
                    }
                    self.pump(SHORT_TICK)?;
                }
                Err(e) => return Err(map_h3_err("send body", e)),
            }
        }
    }

    /// Pumps until the response `Headers` event for `stream_id` arrives, then
    /// returns `(status, headers)`. Response heads arrive within a round-trip
    /// even for a `/stream` follow, so `io_timeout` bounds this for every
    /// request kind.
    fn read_response_head(
        &mut self,
        stream_id: u64,
        timeout: Duration,
    ) -> Result<(u16, Vec<(String, String)>)> {
        let start = Instant::now();
        loop {
            self.cancel.check()?;
            match self.h3.as_mut().unwrap().poll(&mut self.conn) {
                Ok((sid, quiche::h3::Event::Headers { list, .. })) if sid == stream_id => {
                    return parse_response_headers(&list);
                }
                Ok((sid, quiche::h3::Event::Finished)) if sid == stream_id => {
                    return Err(StorageError::Unavailable(
                        "h3 stream finished before response headers".into(),
                    ));
                }
                Ok((sid, quiche::h3::Event::Reset(code))) if sid == stream_id => {
                    return Err(StorageError::Unavailable(format!(
                        "h3 stream reset (code {code}) before response headers"
                    )));
                }
                // Any other event (other streams, our stream's early Data,
                // GoAway, priority) — keep polling.
                Ok(_) => {}
                Err(quiche::h3::Error::Done) => {
                    if start.elapsed() >= timeout {
                        return Err(StorageError::Unavailable(
                            "timed out awaiting h3 response headers".into(),
                        ));
                    }
                    self.pump(SHORT_TICK)?;
                    if self.conn.is_closed() {
                        return Err(StorageError::Unavailable(
                            "quic connection closed awaiting response headers".into(),
                        ));
                    }
                }
                Err(e) => return Err(map_h3_err("read response head", e)),
            }
        }
    }
}

impl Drop for Driver {
    fn drop(&mut self) {
        // Best-effort graceful close: tell the peer H3_NO_ERROR (0x100) and
        // flush the CONNECTION_CLOSE so the server frees the stream promptly
        // instead of waiting out its idle timeout.
        let _ = self.conn.close(true, 0x100, b"");
        let _ = self.flush();
    }
}

/// Parses the `:status` pseudo-header into a code and the remaining fields into
/// lowercase name/value pairs (the shape the protocol layer expects — see
/// [`super::client`]).
fn parse_response_headers(list: &[quiche::h3::Header]) -> Result<(u16, Vec<(String, String)>)> {
    let mut status = None;
    let mut headers = Vec::new();
    for h in list {
        let name = h.name();
        if name == b":status" {
            let s = std::str::from_utf8(h.value())
                .ok()
                .and_then(|v| v.parse::<u16>().ok())
                .ok_or_else(|| StorageError::Other("bad :status pseudo-header".into()))?;
            status = Some(s);
        } else if name.starts_with(b":") {
            // Other response pseudo-headers are not used by this protocol.
        } else {
            // h3 header names are already lowercase per RFC 9114 §4.2.
            let n = String::from_utf8_lossy(name).into_owned();
            let v = String::from_utf8_lossy(h.value()).into_owned();
            headers.push((n, v));
        }
    }
    let status = status.ok_or_else(|| StorageError::Other("h3 response missing :status".into()))?;
    Ok((status, headers))
}

// ---------------------------------------------------------------------------
// The response body.

/// A [`TransportBody`] over one HTTP/3 response stream. Each `read` first drains
/// any body already buffered in quiche for the stream; when none is buffered it
/// pumps the connection. A `long_lived` body surfaces an ingress idle as
/// [`BodyRead::Idle`] (the `/stream` follower owns the dead-man bound); a short
/// body instead enforces `io_timeout` of cumulative no-progress and then errors,
/// so a stalled fetch fails transiently rather than hanging — byte-for-byte the
/// [`StdNetTransport`](super::StdNetTransport) body semantics.
struct Http3Body {
    driver: Driver,
    stream_id: u64,
    long_lived: bool,
    io_timeout: Duration,
    /// The peer sent `Finished` for our stream; report `Eof` once quiche's
    /// buffered body is drained.
    peer_finished: bool,
    /// Reset on every delivered byte; bounds a stalled short body.
    last_progress: Instant,
}

impl TransportBody for Http3Body {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<BodyRead> {
        loop {
            // 1. Hand back any body quiche already holds for our stream.
            match self.driver.h3.as_mut().unwrap().recv_body(
                &mut self.driver.conn,
                self.stream_id,
                buf,
            ) {
                Ok(n) if n > 0 => {
                    self.last_progress = Instant::now();
                    return Ok(BodyRead::Bytes(n));
                }
                Ok(_) => {}
                Err(quiche::h3::Error::Done) => {}
                Err(e) => return Err(h3_io_err(e)),
            }
            if self.peer_finished {
                return Ok(BodyRead::Eof);
            }

            // 2. Advance the HTTP/3 state machine.
            match self.driver.h3.as_mut().unwrap().poll(&mut self.driver.conn) {
                Ok((sid, quiche::h3::Event::Finished)) if sid == self.stream_id => {
                    self.peer_finished = true;
                }
                Ok((sid, quiche::h3::Event::Reset(code))) if sid == self.stream_id => {
                    return Err(std::io::Error::other(format!("h3 stream reset (code {code})")));
                }
                // Data-ready for our stream (recv_body catches it next loop),
                // trailers, other streams, GoAway, priority — re-loop.
                Ok(_) => {}
                Err(quiche::h3::Error::Done) => {
                    // 3. No buffered events: pump the socket for more.
                    match self.driver.pump(self.tick()).map_err(storage_io_err)? {
                        Pumped::Progress => {}
                        Pumped::Idle => {
                            if self.long_lived {
                                return Ok(BodyRead::Idle);
                            }
                            if self.last_progress.elapsed() >= self.io_timeout {
                                return Err(std::io::Error::new(
                                    std::io::ErrorKind::TimedOut,
                                    format!(
                                        "h3 body stalled: no data for {}s",
                                        self.io_timeout.as_secs()
                                    ),
                                ));
                            }
                        }
                    }
                }
                Err(e) => return Err(h3_io_err(e)),
            }
        }
    }
}

impl Http3Body {
    fn tick(&self) -> Duration {
        if self.long_lived {
            STREAM_TICK
        } else {
            SHORT_TICK
        }
    }
}

// ---------------------------------------------------------------------------
// Error mapping.

fn is_would_block(e: &std::io::Error) -> bool {
    matches!(e.kind(), std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut)
}

/// Maps an HTTP/3 error hit while shaping a request/response into the storage
/// taxonomy. All h3-layer failures here are transport-side (`Unavailable`): the
/// retry-later signal the writer/replica expect.
fn map_h3_err(ctx: &str, e: quiche::h3::Error) -> StorageError {
    StorageError::Unavailable(format!("h3 {ctx}: {e}"))
}

/// Maps an HTTP/3 error hit *inside* a body read to an [`std::io::Error`], so
/// the protocol layer applies its own in-stream taxonomy (see
/// [`super::client`]'s `stream_io_err`): a framing/protocol violation is
/// `InvalidData` (→ a protocol `Other`), everything else is a transport error
/// (→ `Unavailable`).
fn h3_io_err(e: quiche::h3::Error) -> std::io::Error {
    match e {
        quiche::h3::Error::FrameError
        | quiche::h3::Error::FrameUnexpected
        | quiche::h3::Error::MessageError
        | quiche::h3::Error::QpackDecompressionFailed => {
            std::io::Error::new(std::io::ErrorKind::InvalidData, format!("h3 body: {e}"))
        }
        _ => std::io::Error::other(format!("h3 body: {e}")),
    }
}

/// Maps a [`StorageError`] raised by [`Driver::pump`] back to an
/// [`std::io::Error`] for the body-read path. A cancelled token becomes
/// `Interrupted` — the protocol layer re-checks its own token and reports
/// `Cancelled`.
fn storage_io_err(e: StorageError) -> std::io::Error {
    match e {
        StorageError::Cancelled => {
            std::io::Error::new(std::io::ErrorKind::Interrupted, "cancelled")
        }
        other => std::io::Error::other(other.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn url_parsing() {
        let t = parse_h3_url("https://example.com:8443/db/x/ltx/0?seek=1").unwrap();
        assert_eq!(t.scheme, "https");
        assert_eq!(t.host, "example.com");
        assert_eq!(t.port, 8443);
        assert_eq!(t.path, "/db/x/ltx/0?seek=1");

        // Default ports per scheme.
        assert_eq!(parse_h3_url("https://h").unwrap().port, 443);
        assert_eq!(parse_h3_url("http://h").unwrap().port, 80);

        // No path → "/".
        assert_eq!(parse_h3_url("https://h:9").unwrap().path, "/");

        // Bracketed IPv6.
        let t = parse_h3_url("https://[::1]:8443/x").unwrap();
        assert_eq!(t.host, "::1");
        assert_eq!(t.port, 8443);
        assert_eq!(t.path, "/x");

        assert!(parse_h3_url("ftp://h").is_err());
        assert!(parse_h3_url("https://user@h").is_err());
        assert!(parse_h3_url("https://h:notaport").is_err());
        assert!(parse_h3_url("https:///path").is_err());
    }

    #[test]
    fn header_shaping() {
        let target = parse_h3_url("https://example.com:8443/db/x/ltx/0?seek=1").unwrap();
        let extra = vec![
            ("authorization".to_string(), "Bearer t".to_string()),
            ("x-liters-writer-id".to_string(), "w1".to_string()),
        ];
        let headers = build_h3_headers("GET", &target, &extra);

        let find = |name: &[u8]| {
            headers.iter().find(|h| h.name() == name).map(|h| h.value().to_vec())
        };
        assert_eq!(find(b":method").unwrap(), b"GET");
        assert_eq!(find(b":scheme").unwrap(), b"https");
        assert_eq!(find(b":authority").unwrap(), b"example.com:8443");
        assert_eq!(find(b":path").unwrap(), b"/db/x/ltx/0?seek=1");
        assert_eq!(find(b"authorization").unwrap(), b"Bearer t");
        assert_eq!(find(b"x-liters-writer-id").unwrap(), b"w1");
    }

    #[test]
    fn parse_response_headers_extracts_status() {
        let list = vec![
            quiche::h3::Header::new(b":status", b"404"),
            quiche::h3::Header::new(b"x-liters-protocol", b"1"),
            quiche::h3::Header::new(b"content-length", b"0"),
        ];
        let (status, headers) = parse_response_headers(&list).unwrap();
        assert_eq!(status, 404);
        assert_eq!(super::super::wire::header(&headers, "x-liters-protocol"), Some("1"));
        assert_eq!(super::super::wire::header(&headers, "content-length"), Some("0"));

        // Missing :status is a protocol error.
        let no_status = vec![quiche::h3::Header::new(b"content-length", b"0")];
        assert!(parse_response_headers(&no_status).is_err());
    }
}
