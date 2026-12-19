//! TLS: the server side with TLS 1.3 only (the cluster certificate), and the client side for the Kubernetes API.

use std::io::Write;
use std::net::TcpListener;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use rustls::{ServerConfig, ServerConnection, StreamOwned};
use rustls_pki_types::pem::PemObject;
use rustls_pki_types::{CertificateDer, PrivateKeyDer};

use crate::core::Relay;
use crate::http::serve_conn;

// ring's provider has no post-quantum key exchange; inside the cluster that does not matter and it avoids a C toolchain build.
#[allow(deprecated)]
fn ring_provider() -> rustls::crypto::CryptoProvider {
    rustls::crypto::ring::default_provider()
}

/// The roots of the service account's CA file only (what `curl --cacert` and Python's `cafile=` trust).
pub fn client_config(ca: &Path) -> Result<ureq::tls::TlsConfig, String> {
    use ureq::tls::{PemItem, RootCerts, TlsConfig, parse_pem};
    let pem = std::fs::read(ca).map_err(|e| format!("{:?}", e.kind()))?;
    let mut certs = Vec::new();
    for item in parse_pem(&pem) {
        if let PemItem::Certificate(c) = item.map_err(|_| "SSLError".to_string())? {
            certs.push(c);
        }
    }
    if certs.is_empty() {
        return Err("SSLError".into());
    }
    Ok(TlsConfig::builder()
        .root_certs(RootCerts::new_with_certs(&certs))
        .unversioned_rustls_crypto_provider(Arc::new(ring_provider()))
        .build())
}

/// TLS 1.3 only, the chain and key from the two files.
pub fn server_config(cert: &Path, key: &Path) -> Result<Arc<ServerConfig>, String> {
    let chain = CertificateDer::pem_file_iter(cert)
        .map_err(|e| format!("{}: {e}", cert.display()))?
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| format!("{}: {e}", cert.display()))?;
    let key = PrivateKeyDer::from_pem_file(key).map_err(|e| format!("{}: {e}", key.display()))?;
    let cfg = ServerConfig::builder_with_provider(Arc::new(ring_provider()))
        .with_protocol_versions(&[&rustls::version::TLS13])
        .map_err(|e| e.to_string())?
        .with_no_client_auth()
        .with_single_cert(chain, key)
        .map_err(|e| e.to_string())?;
    Ok(Arc::new(cfg))
}

/// Accept connections for ever. The handshake runs in the connection's own thread with a 30 s timeout, never in the accept
/// loop, so a client that connects and never speaks holds nothing but its own thread. With `tls` unset (the `plain`
/// feature, for the proofs) the connection is served as it is.
pub fn serve(relay: Arc<Relay>, listener: TcpListener, tls: Option<Arc<ServerConfig>>) -> ! {
    loop {
        let Ok((tcp, addr)) = listener.accept() else {
            continue;
        };
        let relay = Arc::clone(&relay);
        let tls = tls.clone();
        std::thread::spawn(move || {
            let peer = addr.ip().to_string();
            let _ = tcp.set_read_timeout(Some(Duration::from_secs(30)));
            let _ = tcp.set_write_timeout(Some(Duration::from_secs(30)));
            let Some(cfg) = tls else {
                serve_conn(&relay, tcp, &peer);
                return;
            };
            let mut tcp = tcp;
            let mut conn = match ServerConnection::new(cfg) {
                Ok(c) => c,
                Err(_) => return,
            };
            while conn.is_handshaking() {
                if let Err(e) = conn.complete_io(&mut tcp) {
                    println!("{peer} TLS handshake failed: {:?}", e.kind());
                    return;
                }
            }
            let mut stream = StreamOwned::new(conn, tcp);
            serve_conn(&relay, &mut stream, &peer);
            stream.conn.send_close_notify();
            let _ = stream.flush();
            let _ = stream.conn.complete_io(&mut stream.sock);
        });
    }
}
