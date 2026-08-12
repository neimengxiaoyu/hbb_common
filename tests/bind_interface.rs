//! socket binding over loopback, so no root needed. proves the source ip is
//! applied to the socket, that non-strict falls back and strict does not, and
//! that the listener refuses rather than binding loopback. real multi-interface
//! / vpn egress cannot be tested over loopback.

use hbb_common::{
    config::{keys, Config},
    socket_client, tcp,
};
use std::net::TcpListener;
use std::sync::Mutex;
use std::time::Duration;

// Config is global process state; serialize and restore so we never leave the
// host's real config modified.
static LOCK: Mutex<()> = Mutex::new(());

struct BindRestore {
    interface: String,
    strict: String,
}

impl BindRestore {
    fn save() -> Self {
        Self {
            interface: Config::get_option(keys::OPTION_BIND_INTERFACE),
            strict: Config::get_option(keys::OPTION_BIND_STRICT),
        }
    }
}

impl Drop for BindRestore {
    fn drop(&mut self) {
        set_bind(&self.interface, &self.strict);
    }
}

fn set_bind(interface: &str, strict: &str) {
    Config::set_option(keys::OPTION_BIND_INTERFACE.to_owned(), interface.to_owned());
    Config::set_option(keys::OPTION_BIND_STRICT.to_owned(), strict.to_owned());
}

#[tokio::test]
async fn bind_source_ip_end_to_end() {
    let _guard = LOCK.lock().unwrap();
    let _restore = BindRestore::save();

    // --- decision logic against REAL interface enumeration (no root needed) ---

    // A present local address (loopback always exists) is selected.
    set_bind("127.0.0.1", "");
    assert_eq!(
        Config::get_bind_source_ip(true).map(|ip| ip.to_string()),
        Some("127.0.0.1".to_owned())
    );

    // An absent address: non-strict falls back (None), strict keeps it (no fallback).
    set_bind("203.0.113.7", "");
    assert_eq!(Config::get_bind_source_ip(true), None);
    set_bind("203.0.113.7", "Y");
    assert_eq!(
        Config::get_bind_source_ip(true).map(|ip| ip.to_string()),
        Some("203.0.113.7".to_owned())
    );

    // A value that is not an address is an interface name; an unknown one falls
    // back when non-strict and fails closed when strict.
    set_bind("definitely-not-an-interface", "");
    assert_eq!(Config::get_bind_source_ip(true), None);
    set_bind("definitely-not-an-interface", "Y");
    assert_eq!(
        Config::get_bind_source_ip(true).map(|ip| ip.to_string()),
        Some("127.0.0.1".to_owned()),
        "strict + unknown interface must fail closed, not leave via another one"
    );

    // --- socket plumbing: the source IP reaches the real outgoing socket ------

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let target = format!("127.0.0.1:{port}");

    // Bind to a present local IP: connects, and the socket is actually bound to it.
    set_bind("127.0.0.1", "");
    // connect_tcp_local, not connect_tcp: the latter diverts to the websocket
    // path when allow-websocket is set in the host config, which would test
    // nothing about socket binding and make the result depend on the machine.
    let stream = socket_client::connect_tcp_local(target.clone(), None, 3000)
        .await
        .expect("bind to present local IP should connect");
    assert_eq!(
        stream.local_addr().ip().to_string(),
        "127.0.0.1",
        "outgoing socket must be bound to the configured source IP"
    );
    drop(stream);

    // Absent IP, non-strict: falls back to all interfaces and still connects.
    set_bind("203.0.113.7", "");
    socket_client::connect_tcp_local(target.clone(), None, 3000)
        .await
        .expect("non-strict binding to an absent IP should fall back and connect");

    // Absent IP, strict: must NOT reach the peer via another interface.
    set_bind("203.0.113.7", "Y");
    assert!(
        socket_client::connect_tcp_local(target.clone(), None, 3000)
            .await
            .is_err(),
        "strict binding to an absent IP must fail instead of leaking out elsewhere"
    );

    // No binding configured: unchanged behavior.
    set_bind("", "");
    socket_client::connect_tcp_local(target.clone(), None, 3000)
        .await
        .expect("default (no binding) should connect");
}

// The websocket transport used to dial via tungstenite's own connect_async,
// which opens an unbound socket -- so with allow-websocket set, the binding
// silently did not apply to outgoing connections at all.
#[tokio::test]
async fn websocket_transport_is_bound_too() {
    let _guard = LOCK.lock().unwrap();
    let _restore = BindRestore::save();

    // tokio's listener, so awaiting accept does not block the dial task
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();

    // 127.0.0.2 is local on Linux but is not an enumerated interface address,
    // so strict is needed to bind it; that also makes the source unambiguous:
    // anything arriving from 127.0.0.2 can only have come from the binding.
    set_bind("127.0.0.2", "Y");
    let url = format!("ws://127.0.0.1:{port}");
    let dial = tokio::spawn(async move {
        // the handshake fails against a plain listener; only the tcp layer matters
        let _ = hbb_common::websocket::WsFramedStream::new(url, None, None, 3000).await;
    });

    let (_sock, peer) = tokio::time::timeout(Duration::from_secs(5), listener.accept())
        .await
        .expect("websocket dial did not connect in time")
        .expect("accept failed");
    assert_eq!(
        peer.ip().to_string(),
        "127.0.0.2",
        "websocket transport must connect from the configured source IP"
    );
    dial.abort();
}

#[tokio::test]
async fn listener_refuses_instead_of_binding_loopback() {
    let _guard = LOCK.lock().unwrap();
    let _restore = BindRestore::save();

    // Not configured: unchanged behavior, listens on all interfaces.
    set_bind("", "");
    tcp::listen_any(0)
        .await
        .expect("default (no binding) should listen");

    // Configured and present: listens on exactly that address.
    set_bind("127.0.0.1", "");
    let l = tcp::listen_any(0)
        .await
        .expect("present address should listen");
    assert_eq!(l.local_addr().unwrap().ip().to_string(), "127.0.0.1");
    drop(l);

    // Unknown interface, non-strict: falls back to all interfaces.
    set_bind("definitely-not-an-interface", "");
    tcp::listen_any(0)
        .await
        .expect("non-strict should fall back to listening on all interfaces");

    // Unknown interface, strict: refuse. Binding the loopback sentinel here
    // would leave us "listening" while unreachable from anywhere.
    set_bind("definitely-not-an-interface", "Y");
    assert!(
        tcp::listen_any(0).await.is_err(),
        "strict + unavailable interface must refuse to listen, not bind loopback"
    );
}
