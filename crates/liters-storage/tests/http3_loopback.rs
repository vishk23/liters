//! End-to-end HTTP/3 test: the real [`HttpReplicaClient`] driving the real
//! [`Http3Transport`] against a minimal in-process quiche HTTP/3 server over
//! loopback QUIC+TLS. This exercises the whole path a follower takes — QUIC
//! handshake, HTTP/3 request/response, `x-liters-protocol` validation, listing
//! parse, whole-file spool, the `/stream` frame grammar, and a streaming `PUT`
//! push — with no mocks between the client and quiche.
//!
//! The server is deliberately tiny (single-threaded, one connection per client
//! request, canned routes) — liters has no HTTP/3 *server* yet, so this is a
//! test scaffold, not shipping code.
#![cfg(feature = "http3")]

use std::collections::HashMap;
use std::io::Read;
use std::net::{SocketAddr, UdpSocket};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use quiche::h3::NameValue;

use liters_storage::{
    Http3Config, Http3Transport, HttpClientOptions, HttpReplicaClient, ReplicaClient, StreamEvent,
};
use ltx::Txid;

const LISTING: &str = "0000000000000001-0000000000000001.ltx 100 1783804999123\n\
                       0000000000000002-0000000000000002.ltx 200 -\n";
const FILE_BYTES: &[u8] = b"the-ltx-file-contents";

/// Spins up the loopback h3 server on an ephemeral port and returns
/// `(port, stop_flag, join_handle)`.
fn start_server() -> (u16, Arc<AtomicBool>, std::thread::JoinHandle<()>) {
    let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
    socket.set_read_timeout(Some(Duration::from_millis(20))).unwrap();
    let port = socket.local_addr().unwrap().port();
    let stop = Arc::new(AtomicBool::new(false));
    let stop_thread = Arc::clone(&stop);
    let handle = std::thread::spawn(move || run_server(socket, stop_thread));
    (port, stop, handle)
}

fn client(port: u16) -> HttpReplicaClient {
    let cfg = Http3Config { verify_peer: false, ..Default::default() };
    let transport = Arc::new(Http3Transport::new(cfg));
    HttpReplicaClient::with_transport(
        format!("https://127.0.0.1:{port}/db/x"),
        HttpClientOptions::default(),
        transport,
    )
    .unwrap()
}

#[test]
fn h3_list_open_stream_push_roundtrip() {
    let (port, stop, handle) = start_server();
    let client = client(port);

    // List: two files, ascending.
    let infos = client.ltx_files(0, Txid(0), false).unwrap();
    assert_eq!(infos.len(), 2, "listing: {infos:?}");
    assert_eq!(infos[0].min_txid, Txid(1));
    assert_eq!(infos[0].size, 100);
    assert_eq!(infos[1].min_txid, Txid(2));
    assert_eq!(infos[1].size, 200);

    // Open a whole file (spooled path).
    let mut rd = client.open_ltx_file(0, Txid(1), Txid(1), 0, 0).unwrap();
    let mut got = Vec::new();
    rd.read_to_end(&mut got).unwrap();
    assert_eq!(got, FILE_BYTES);

    // A missing file is NotFound.
    match client.open_ltx_file(0, Txid(9), Txid(9), 0, 0) {
        Err(liters_storage::StorageError::NotFound { .. }) => {}
        Ok(_) => panic!("expected NotFound, got a reader"),
        Err(e) => panic!("expected NotFound, got {e:?}"),
    }

    // Follow the stream: preamble, one ltx frame, then a clean close.
    let mut stream = client.open_ltx_stream(Txid(1)).unwrap().unwrap();
    let mut sink = Vec::new();
    match stream.next(&mut sink).unwrap() {
        StreamEvent::Ltx(info) => {
            assert_eq!(info.min_txid, Txid(5));
            assert_eq!(info.size, FILE_BYTES.len() as u64);
        }
        other => panic!("expected Ltx, got {other:?}"),
    }
    assert_eq!(sink, FILE_BYTES);
    assert!(matches!(stream.next(&mut Vec::new()).unwrap(), StreamEvent::Closed));

    // Push a file (streaming PUT); server echoes an authoritative listing line.
    let mut body = std::io::Cursor::new(FILE_BYTES.to_vec());
    let info = client.write_ltx_file(0, Txid(7), Txid(7), &mut body).unwrap();
    assert_eq!(info.min_txid, Txid(7));
    assert_eq!(info.size, FILE_BYTES.len() as u64);

    stop.store(true, Ordering::Relaxed);
    handle.join().unwrap();
}

// ---------------------------------------------------------------------------
// Minimal quiche HTTP/3 server (test-only).

struct Conn {
    conn: quiche::Connection,
    h3: Option<quiche::h3::Connection>,
    /// PUT bodies accumulating per request stream.
    put_bodies: HashMap<u64, Vec<u8>>,
}

fn server_config() -> quiche::Config {
    let dir = env!("CARGO_MANIFEST_DIR");
    let mut config = quiche::Config::new(quiche::PROTOCOL_VERSION).unwrap();
    config.load_cert_chain_from_pem_file(&format!("{dir}/tests/fixtures/h3/cert.pem")).unwrap();
    config.load_priv_key_from_pem_file(&format!("{dir}/tests/fixtures/h3/key.pem")).unwrap();
    config.set_application_protos(&[b"h3"]).unwrap();
    config.set_max_idle_timeout(5_000);
    config.set_max_recv_udp_payload_size(1350);
    config.set_max_send_udp_payload_size(1350);
    config.set_initial_max_data(16 << 20);
    config.set_initial_max_stream_data_bidi_local(8 << 20);
    config.set_initial_max_stream_data_bidi_remote(8 << 20);
    config.set_initial_max_stream_data_uni(1 << 20);
    config.set_initial_max_streams_bidi(16);
    config.set_initial_max_streams_uni(16);
    config
}

fn run_server(socket: UdpSocket, stop: Arc<AtomicBool>) {
    let local = socket.local_addr().unwrap();
    let mut config = server_config();
    let h3_config = quiche::h3::Config::new().unwrap();
    let mut conns: HashMap<SocketAddr, Conn> = HashMap::new();
    let mut buf = [0u8; 65535];

    while !stop.load(Ordering::Relaxed) {
        // Ingress.
        match socket.recv_from(&mut buf) {
            Ok((len, from)) => {
                let c = conns.entry(from).or_insert_with(|| {
                    let mut scid = [0u8; quiche::MAX_CONN_ID_LEN];
                    for (i, b) in scid.iter_mut().enumerate() {
                        *b = (from.port() as u8) ^ (i as u8);
                    }
                    let scid = quiche::ConnectionId::from_ref(&scid);
                    let conn = quiche::accept(&scid, None, local, from, &mut config).unwrap();
                    Conn { conn, h3: None, put_bodies: HashMap::new() }
                });
                let info = quiche::RecvInfo { from, to: local };
                let _ = c.conn.recv(&mut buf[..len], info);
            }
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {}
            Err(e) if e.kind() == std::io::ErrorKind::TimedOut => {}
            Err(e) => panic!("server recv: {e}"),
        }

        // Per-connection processing.
        for c in conns.values_mut() {
            if c.conn.is_established() && c.h3.is_none() {
                c.h3 =
                    Some(quiche::h3::Connection::with_transport(&mut c.conn, &h3_config).unwrap());
            }
            if c.h3.is_some() {
                pump_h3(c);
            }
        }

        // Egress + timers.
        for (addr, c) in conns.iter_mut() {
            c.conn.on_timeout();
            let mut out = [0u8; 1350];
            loop {
                match c.conn.send(&mut out) {
                    Ok((len, _)) => {
                        let _ = socket.send_to(&out[..len], addr);
                    }
                    Err(quiche::Error::Done) => break,
                    Err(_) => break,
                }
            }
        }
        conns.retain(|_, c| !c.conn.is_closed());
    }
}

/// Drains HTTP/3 events for one connection, answering each request.
fn pump_h3(c: &mut Conn) {
    loop {
        let ev = c.h3.as_mut().unwrap().poll(&mut c.conn);
        match ev {
            Ok((stream_id, quiche::h3::Event::Headers { list, .. })) => {
                let method = pseudo(&list, b":method");
                let path = pseudo(&list, b":path");
                if method == "GET" {
                    answer_get(c, stream_id, &path);
                } else if method == "PUT" {
                    c.put_bodies.insert(stream_id, Vec::new());
                }
            }
            Ok((stream_id, quiche::h3::Event::Data)) => {
                let mut tmp = [0u8; 4096];
                while let Ok(n) =
                    c.h3.as_mut().unwrap().recv_body(&mut c.conn, stream_id, &mut tmp)
                {
                    c.put_bodies.entry(stream_id).or_default().extend_from_slice(&tmp[..n]);
                }
            }
            Ok((stream_id, quiche::h3::Event::Finished)) => {
                if c.put_bodies.remove(&stream_id).is_some() {
                    // Echo an authoritative listing line for the pushed file.
                    let line =
                        format!("0000000000000007-0000000000000007.ltx {} -\n", FILE_BYTES.len());
                    respond(c, stream_id, "200", &[], line.as_bytes());
                }
            }
            Ok(_) => {}
            Err(quiche::h3::Error::Done) => break,
            Err(_) => break,
        }
    }
}

fn answer_get(c: &mut Conn, stream_id: u64, path: &str) {
    let (base, _query) = path.split_once('?').unwrap_or((path, ""));
    if base == "/db/x/ltx/0" {
        // Listing requires content-length (client rejects short bodies).
        respond(
            c,
            stream_id,
            "200",
            &[("content-length", LISTING.len().to_string())],
            LISTING.as_bytes(),
        );
    } else if base == "/db/x/ltx/0/0000000000000001-0000000000000001.ltx" {
        respond(c, stream_id, "200", &[], FILE_BYTES);
    } else if base == "/db/x/stream" {
        let mut body = Vec::new();
        body.extend_from_slice(b"liters-stream 1\n");
        body.extend_from_slice(
            format!("ltx 0 0000000000000005 0000000000000005 {}\n", FILE_BYTES.len()).as_bytes(),
        );
        body.extend_from_slice(FILE_BYTES);
        respond(c, stream_id, "200", &[], &body);
    } else {
        // Unknown file → 404 (client maps to NotFound).
        respond(c, stream_id, "404", &[], b"not found\n");
    }
}

/// Sends a complete response (headers + body + fin). Bodies here are small
/// enough to fit the stream's flow-control window in a single `send_body`.
fn respond(c: &mut Conn, stream_id: u64, status: &str, extra: &[(&str, String)], body: &[u8]) {
    let mut list = vec![
        quiche::h3::Header::new(b":status", status.as_bytes()),
        quiche::h3::Header::new(b"x-liters-protocol", b"1"),
    ];
    for (n, v) in extra {
        list.push(quiche::h3::Header::new(n.as_bytes(), v.as_bytes()));
    }
    let h3 = c.h3.as_mut().unwrap();
    if body.is_empty() {
        h3.send_response(&mut c.conn, stream_id, &list, true).unwrap();
        return;
    }
    h3.send_response(&mut c.conn, stream_id, &list, false).unwrap();
    let mut off = 0;
    while off < body.len() {
        match c.h3.as_mut().unwrap().send_body(&mut c.conn, stream_id, &body[off..], true) {
            Ok(n) => off += n,
            Err(quiche::h3::Error::Done) => break,
            Err(e) => panic!("server send_body: {e}"),
        }
    }
}

fn pseudo(list: &[quiche::h3::Header], name: &[u8]) -> String {
    list.iter()
        .find(|h| h.name() == name)
        .map(|h| String::from_utf8_lossy(h.value()).into_owned())
        .unwrap_or_default()
}
