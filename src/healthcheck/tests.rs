use std::io::{self, BufRead as _, Write as _};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;
use std::time::Duration;

use rustls::pki_types::pem::PemObject as _;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};

use super::*;

/// Test certificates, the server certificate is valid for 127.0.0.1 and signed by the test CA
fn cert_path(file: &str) -> String {
    format!(
        "{}/tests/e2e_tests/test_data/cert/{file}",
        env!("CARGO_MANIFEST_DIR"),
    )
}

#[test]
fn test_args_parsing() {
    let args =
        HealthcheckArgs::parse_from(["healthcheck", "--uri", "http://x/readyz", "--timeout", "3"]);
    assert_eq!(args.uri.as_deref(), Some("http://x/readyz"));
    assert_eq!(args.timeout, 3);
    assert_eq!(args.config_path, None);

    let args = HealthcheckArgs::parse_from(["healthcheck"]);
    assert_eq!(args.uri, None);
    assert_eq!(args.timeout, DEFAULT_TIMEOUT_SECS);

    // A timeout below 1 second is invalid
    assert!(HealthcheckArgs::try_parse_from(["healthcheck", "--timeout", "0"]).is_err());
}

#[test]
fn test_resolve_uri_explicit() {
    let uri = resolve_uri(Some("http://127.0.0.1:6333/readyz"), None).unwrap();
    assert_eq!(uri.as_str(), "http://127.0.0.1:6333/readyz");

    let uri = resolve_uri(Some("https://example.com:8443/readyz"), None).unwrap();
    assert_eq!(uri.scheme(), "https");

    assert!(resolve_uri(Some("ftp://127.0.0.1/readyz"), None).is_err());
    assert!(resolve_uri(Some("not a uri"), None).is_err());
}

#[test]
fn test_resolve_uri_without_uri_or_settings() {
    let err = resolve_uri(None, None).expect_err("must fail without --uri and configuration");
    assert!(format!("{err:#}").contains("no --uri given"));
}

#[test]
fn test_derived_uri() {
    let uri = derived_uri(false, "0.0.0.0", 6333).unwrap();
    assert_eq!(uri.as_str(), "http://127.0.0.1:6333/readyz");

    let uri = derived_uri(true, "192.168.1.5", 6333).unwrap();
    assert_eq!(uri.as_str(), "https://192.168.1.5:6333/readyz");

    // IPv6 literal hosts are bracketed in the authority
    let uri = derived_uri(false, "::1", 6333).unwrap();
    assert_eq!(uri.as_str(), "http://[::1]:6333/readyz");

    assert!(derived_uri(false, "not a host", 6333).is_err());
}

#[test]
fn test_probe_host() {
    assert_eq!(probe_host("0.0.0.0"), "127.0.0.1");
    assert_eq!(probe_host("::"), "127.0.0.1");
    assert_eq!(probe_host("192.168.1.5"), "192.168.1.5");
    assert_eq!(probe_host("localhost"), "localhost");

    // IPv6 literals get the brackets a URI authority requires
    assert_eq!(probe_host("::1"), "[::1]");
    assert_eq!(probe_host("fe80::1"), "[fe80::1]");
    // Already bracketed hosts are not double-bracketed
    assert_eq!(probe_host("[::1]"), "[::1]");
}

/// Plain HTTP server on the loopback interface that answers every request with
/// a fixed response, and counts the requests it received.
struct TestServer {
    url: String,
    requests: Arc<AtomicUsize>,
}

impl TestServer {
    fn start(response: String) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!(
            "http://127.0.0.1:{}/readyz",
            listener.local_addr().unwrap().port()
        );
        let requests = Arc::new(AtomicUsize::new(0));

        let requests_clone = requests.clone();
        thread::spawn(move || {
            for mut stream in listener.incoming().flatten() {
                if read_request_head(&stream).is_ok() {
                    requests_clone.fetch_add(1, Ordering::SeqCst);
                    let _ = stream.write_all(response.as_bytes());
                }
            }
        });

        Self { url, requests }
    }

    fn requests(&self) -> usize {
        self.requests.load(Ordering::SeqCst)
    }
}

fn http_response(status: &str, body: &str) -> String {
    format!(
        "HTTP/1.1 {status}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
        body.len()
    )
}

fn read_request_head(stream: impl io::Read) -> io::Result<()> {
    let mut reader = io::BufReader::new(stream);
    let mut line = String::new();
    while line != "\r\n" {
        line.clear();
        if reader.read_line(&mut line)? == 0 {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
    }
    Ok(())
}

fn probe(server_url: &str, tls: Option<&TlsSettings>) -> Result<ProbeOutcome> {
    let uri = Url::parse(server_url).unwrap();
    let client = build_client(&uri, Duration::from_secs(10), tls).unwrap();
    send_probe(&client, &uri)
}

#[test]
fn test_probe_ready() {
    let server = TestServer::start(http_response("200 OK", "all shards are ready"));

    match probe(&server.url, None).unwrap() {
        ProbeOutcome::Ready(status) => assert_eq!(status, reqwest::StatusCode::OK),
        ProbeOutcome::NotReady(..) => panic!("must be ready"),
    }

    assert_eq!(server.requests(), 1);
}

#[test]
fn test_probe_not_ready() {
    let server = TestServer::start(http_response(
        "503 Service Unavailable",
        "some shards are not ready",
    ));

    match probe(&server.url, None).unwrap() {
        ProbeOutcome::NotReady(status, body) => {
            assert_eq!(status, reqwest::StatusCode::SERVICE_UNAVAILABLE);
            assert_eq!(body, "some shards are not ready");
        }
        ProbeOutcome::Ready(_) => panic!("must not be ready"),
    }

    assert_eq!(server.requests(), 1);
}

#[test]
fn test_probe_unreachable() {
    // Bind and drop the listener, so nothing listens on the port anymore
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    drop(listener);

    let url = format!("http://127.0.0.1:{port}/readyz");
    assert!(probe(&url, None).is_err());
}

/// HTTPS server on the loopback interface with the test certificate, valid for
/// 127.0.0.1 and signed by the test CA. Counts the requests it received.
///
/// With `require_client_cert`, the server only accepts clients whose
/// certificate chains to the test CA, like Qdrant with
/// `service.verify_https_client_certificate` enabled.
struct TlsTestServer {
    url: String,
    requests: Arc<AtomicUsize>,
}

impl TlsTestServer {
    fn start(require_client_cert: bool) -> Self {
        // Same provider as in main
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();

        let certs = CertificateDer::pem_file_iter(cert_path("cert.pem"))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        let key = PrivateKeyDer::from_pem_file(cert_path("key.pem")).unwrap();

        let builder = if require_client_cert {
            let mut roots = rustls::RootCertStore::empty();
            let ca_certs = CertificateDer::pem_file_iter(cert_path("cacert.pem"))
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap();
            roots.add_parsable_certificates(ca_certs);
            // build() already returns Arc<dyn ClientCertVerifier>, as used in
            // actix/certificate_helpers.rs
            let verifier = rustls::server::WebPkiClientVerifier::builder(roots.into())
                .build()
                .unwrap();
            rustls::ServerConfig::builder().with_client_cert_verifier(verifier)
        } else {
            rustls::ServerConfig::builder().with_no_client_auth()
        };

        let config = Arc::new(builder.with_single_cert(certs, key).unwrap());

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!(
            "https://127.0.0.1:{}/readyz",
            listener.local_addr().unwrap().port()
        );
        let requests = Arc::new(AtomicUsize::new(0));

        let requests_clone = requests.clone();
        thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                // Fails if the client rejects our certificate
                let _ = serve_tls(&config, stream, &requests_clone);
            }
        });

        Self { url, requests }
    }

    fn requests(&self) -> usize {
        self.requests.load(Ordering::SeqCst)
    }
}

fn serve_tls(
    config: &Arc<rustls::ServerConfig>,
    stream: TcpStream,
    requests: &AtomicUsize,
) -> io::Result<()> {
    let conn = rustls::ServerConnection::new(config.clone()).map_err(io::Error::other)?;
    let mut tls = rustls::StreamOwned::new(conn, stream);

    read_request_head(&mut tls)?;

    requests.fetch_add(1, Ordering::SeqCst);

    tls.write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\n\r\n")?;
    tls.conn.send_close_notify();
    tls.flush()
}

/// With a configured CA certificate, the probe verifies the server against it
///
/// Only on Linux, the macOS verifier rejects the 10 year validity of the test certificate.
#[cfg(target_os = "linux")]
#[test]
fn test_probe_https_with_ca_cert() {
    let server = TlsTestServer::start(false);
    let tls = TlsSettings {
        ca_cert: Some(PathBuf::from(cert_path("cacert.pem"))),
        client_identity: None,
    };

    match probe(&server.url, Some(&tls)).unwrap() {
        ProbeOutcome::Ready(status) => assert_eq!(status, reqwest::StatusCode::OK),
        ProbeOutcome::NotReady(..) => panic!("must be ready"),
    }

    assert_eq!(server.requests(), 1);
}

/// Without a CA certificate, the probe verifies against the bundled root
/// certificates, which don't have the test CA, so the server must be rejected
#[test]
fn test_probe_https_without_ca_cert_is_rejected() {
    let server = TlsTestServer::start(false);

    let err = probe(&server.url, None).expect_err("must reject the server");

    // The server must not see a request, the certificate is rejected in the handshake
    assert_eq!(server.requests(), 0);
    assert!(
        format!("{err:#}").contains("invalid peer certificate"),
        "{err:#}"
    );
}

/// Against a server that requires client certificates, the probe presents the
/// configured client identity and the handshake succeeds.
///
/// The test certificate carries both the clientAuth and serverAuth EKUs, so it
/// is valid as a client certificate. A server certificate restricted to
/// serverAuth is rejected by the server in this setup — see the `--client-cert`
/// documentation.
///
/// Only on Linux, the macOS verifier rejects the 10 year validity of the test certificate.
#[cfg(target_os = "linux")]
#[test]
fn test_probe_mtls_with_client_identity() {
    let server = TlsTestServer::start(true);
    let tls = TlsSettings {
        ca_cert: Some(PathBuf::from(cert_path("cacert.pem"))),
        client_identity: Some((
            PathBuf::from(cert_path("cert.pem")),
            PathBuf::from(cert_path("key.pem")),
        )),
    };

    match probe(&server.url, Some(&tls)).unwrap() {
        ProbeOutcome::Ready(status) => assert_eq!(status, reqwest::StatusCode::OK),
        ProbeOutcome::NotReady(..) => panic!("must be ready"),
    }

    assert_eq!(server.requests(), 1);
}

/// Against a server that requires client certificates, a probe without a
/// client identity is rejected in the handshake, and the server sees no
/// request.
///
/// Only on Linux, the macOS verifier rejects the 10 year validity of the test certificate.
#[cfg(target_os = "linux")]
#[test]
fn test_probe_mtls_without_client_identity_is_rejected() {
    let server = TlsTestServer::start(true);
    // Keep the trusted CA, so the failure isolates the missing client identity
    // instead of the server certificate verification
    let tls = TlsSettings {
        ca_cert: Some(PathBuf::from(cert_path("cacert.pem"))),
        client_identity: None,
    };

    let err = probe(&server.url, Some(&tls)).expect_err("must reject the probe");

    // The handshake fails before the server reads a request. The companion
    // test pins the other half: the same server accepts the probe with a
    // client identity.
    assert_eq!(server.requests(), 0);
    assert!(!err.to_string().is_empty(), "{err:#}");
}
