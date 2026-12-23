#![allow(clippy::result_large_err)]
#![allow(deprecated)]

//! Regression tests for the independent review findings.

#[test]
fn core_error_types_are_exported_from_crate_root() {
    fn assert_error_type<T: std::error::Error + Send + Sync + 'static>() {}
    assert_error_type::<vidalia::BodyError>();
    assert_error_type::<vidalia::BuilderError>();
    assert_error_type::<vidalia::ConnectError>();
    assert_error_type::<vidalia::DecodeError>();
    assert_error_type::<vidalia::InvalidRequest>();
    assert_error_type::<vidalia::ProxyError>();
    assert_error_type::<vidalia::TimeoutError>();
    assert_error_type::<vidalia::TlsError>();
    fn assert_reason(_: vidalia::RedirectErrorReason) {}
    assert_reason(vidalia::RedirectErrorReason::TooManyHops);
    let _: Option<vidalia::BoxError> = None;
    let _: vidalia::Result<()> = Ok(());
}

#[test]
fn r8_base_uri_rejects_userinfo() {
    let Err(err) = vidalia::AsyncClient::builder().base_uri("http://alice:secret@127.0.0.1:1/")
    else {
        panic!("base_uri with userinfo must be rejected");
    };
    assert!(err.to_string().contains("userinfo"), "err was: {err}");
    #[cfg(feature = "blocking")]
    {
        let Err(err) = vidalia::Client::builder().base_uri("http://alice:secret@127.0.0.1:1/")
        else {
            panic!("blocking base_uri with userinfo must be rejected");
        };
        assert!(err.to_string().contains("userinfo"), "err was: {err}");
    }
}

#[cfg(all(feature = "blocking", not(feature = "hyper"), not(feature = "mock")))]
mod no_handler_tests {
    use vidalia::Client;

    #[test]
    fn client_builder_returns_error_when_no_handler_is_available() {
        let err = match Client::builder().build() {
            Ok(_) => panic!("build must fail without a handler"),
            Err(err) => err,
        };
        assert!(
            err.message().contains("no transport handler"),
            "expected missing-handler BuilderError, got {err}"
        );
    }
}

#[cfg(feature = "hyper")]
mod network_tests {
    use std::sync::{Arc, Mutex};
    use std::time::Duration;
    #[cfg(any(
        feature = "rustls-tls",
        feature = "native-tls",
        feature = "redirect",
        feature = "http2"
    ))]
    use std::time::Instant;

    use http::StatusCode;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};
    use tokio::task::JoinHandle;
    #[cfg(feature = "redirect")]
    use vidalia::core::error::HttpStatusError;
    #[cfg(any(feature = "rustls-tls", feature = "native-tls", feature = "http2"))]
    use vidalia::core::error::TimeoutPhase;
    #[cfg(any(feature = "rustls-tls", feature = "native-tls"))]
    use vidalia::core::error::TlsError;
    use vidalia::AsyncClient;
    #[cfg(feature = "http2")]
    use vidalia::HttpVersionPreference;
    #[cfg(any(feature = "rustls-tls", feature = "native-tls"))]
    use vidalia::TlsBackend;

    async fn read_head(stream: &mut TcpStream) -> String {
        let mut buf = Vec::new();
        let mut tmp = [0u8; 1024];
        loop {
            match stream.read(&mut tmp).await {
                Ok(0) | Err(_) => break,
                Ok(n) => {
                    buf.extend_from_slice(&tmp[..n]);
                    if buf.windows(4).any(|w| w == b"\r\n\r\n") {
                        break;
                    }
                    if buf.len() > 64 * 1024 {
                        break;
                    }
                }
            }
        }
        String::from_utf8_lossy(&buf).into_owned()
    }

    async fn spawn_origin(
        body: &'static str,
    ) -> (
        std::net::SocketAddr,
        Arc<Mutex<Vec<String>>>,
        JoinHandle<()>,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let records = Arc::new(Mutex::new(Vec::new()));
        let rec = records.clone();
        let handle = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let rec = rec.clone();
                tokio::spawn(async move {
                    let head = read_head(&mut stream).await;
                    rec.lock().unwrap().push(head);
                    let response = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nContent-Type: text/plain\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    );
                    let _ = stream.write_all(response.as_bytes()).await;
                    let _ = stream.shutdown().await;
                });
            }
        });
        (addr, records, handle)
    }

    #[tokio::test]
    async fn h1_connect_timeout_does_not_bound_response_head_wait() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let _ = read_head(&mut stream).await;
            tokio::time::sleep(Duration::from_millis(250)).await;
            let _ = stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok")
                .await;
            let _ = stream.shutdown().await;
        });

        let client = AsyncClient::builder()
            .connect_timeout(Duration::from_millis(80))
            .build()
            .unwrap();
        let url = format!("http://127.0.0.1:{}/slow-headers", addr.port());
        let resp = client
            .get(&url)
            .send()
            .await
            .expect("connect_timeout must not include waiting for response headers");
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(resp.text().await.unwrap(), "ok");
        server.await.unwrap();
    }

    #[cfg(any(feature = "rustls-tls", feature = "native-tls"))]
    #[tokio::test]
    async fn h1_slow_tls_handshake_reports_connect_timeout() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            // Read the ClientHello and then stall without answering.
            let mut buf = [0u8; 4096];
            let _ = stream.read(&mut buf).await;
            tokio::time::sleep(Duration::from_millis(600)).await;
        });

        let client = AsyncClient::builder()
            .connect_timeout(Duration::from_millis(80))
            .verify_tls(false)
            .build()
            .unwrap();
        let url = format!("https://127.0.0.1:{}/", addr.port());
        let started = Instant::now();
        let err = client
            .get(&url)
            .send()
            .await
            .expect_err("stalled TLS handshake must time out");
        assert!(started.elapsed() < Duration::from_millis(450));
        let timeout = err
            .downcast_ref::<vidalia::TimeoutError>()
            .expect("timeout error");
        assert_eq!(timeout.phase(), TimeoutPhase::Connect);
        server.abort();
    }

    #[tokio::test]
    async fn m3_upload_progress_preserves_content_length_framing() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let head_slot: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
        let slot = head_slot.clone();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let head = read_head(&mut stream).await;
            *slot.lock().unwrap() = Some(head);
            let _ = stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok")
                .await;
            let _ = stream.shutdown().await;
        });

        let stats_calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let calls = stats_calls.clone();
        let client = AsyncClient::builder()
            .on_stats(move |_| {
                calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            })
            .build()
            .unwrap();
        let url = format!("http://127.0.0.1:{}/upload", addr.port());
        let resp = client
            .post(&url)
            .body("hello")
            .send()
            .await
            .expect("request succeeds");
        assert_eq!(resp.text().await.unwrap(), "ok");
        server.await.unwrap();

        let head = head_slot
            .lock()
            .unwrap()
            .clone()
            .unwrap()
            .to_ascii_lowercase();
        assert!(head.contains("content-length: 5"), "head was: {head}");
        assert!(!head.contains("transfer-encoding"), "head was: {head}");
        assert!(stats_calls.load(std::sync::atomic::Ordering::SeqCst) >= 1);
    }

    #[tokio::test]
    async fn m4_url_userinfo_becomes_basic_auth_and_is_not_in_host() {
        let (addr, records, server) = spawn_origin("ok").await;
        let client = AsyncClient::builder().build().unwrap();
        let url = format!("http://alice:s%40cret@127.0.0.1:{}/private", addr.port());
        let resp = client.get(&url).send().await.expect("request succeeds");
        assert_eq!(resp.text().await.unwrap(), "ok");
        server.abort();

        let head = records.lock().unwrap()[0].clone();
        let lower = head.to_ascii_lowercase();
        assert!(
            lower.contains("authorization: basic ywxpy2u6c0bjcmv0"),
            "head was: {head}"
        );
        let host_line = head
            .lines()
            .find(|l| l.to_ascii_lowercase().starts_with("host:"))
            .unwrap();
        assert!(
            !host_line.contains("alice"),
            "host leaked userinfo: {host_line}"
        );
        assert!(
            !host_line.contains('@'),
            "host leaked userinfo: {host_line}"
        );
    }

    #[cfg(feature = "redirect")]
    #[tokio::test]
    async fn m5_cross_origin_redirect_removes_stale_host() {
        let (target_addr, target_records, target_server) = spawn_origin("final").await;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let redirect_addr = listener.local_addr().unwrap();
        let target_url = format!("http://127.0.0.1:{}/landing", target_addr.port());
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let _ = read_head(&mut stream).await;
            let response = format!(
                "HTTP/1.1 302 Found\r\nLocation: {target_url}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            );
            let _ = stream.write_all(response.as_bytes()).await;
            let _ = stream.shutdown().await;
        });

        let client = AsyncClient::builder().build().unwrap();
        let start_url = format!("http://127.0.0.1:{}/start", redirect_addr.port());
        let resp = client
            .get(&start_url)
            .header("host", "stale.example")
            .unwrap()
            .send()
            .await
            .expect("redirect succeeds");
        assert_eq!(resp.text().await.unwrap(), "final");
        server.abort();
        target_server.abort();

        let head = target_records.lock().unwrap()[0].clone();
        let host_line = head
            .lines()
            .find(|l| l.to_ascii_lowercase().starts_with("host:"))
            .unwrap();
        assert!(
            !host_line.contains("stale.example"),
            "host was: {host_line}"
        );
        assert!(
            host_line.contains(&target_addr.port().to_string()),
            "host was: {host_line}"
        );
    }

    #[cfg(feature = "redirect")]
    #[tokio::test]
    async fn m6_redirect_drain_is_bounded_for_large_body() {
        let (target_addr, _target_records, target_server) = spawn_origin("final").await;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let redirect_addr = listener.local_addr().unwrap();
        let target_url = format!("http://127.0.0.1:{}/landing", target_addr.port());
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let _ = read_head(&mut stream).await;
            let head = format!(
                "HTTP/1.1 302 Found\r\nLocation: {target_url}\r\nContent-Length: 10000000\r\nConnection: close\r\n\r\n"
            );
            let _ = stream.write_all(head.as_bytes()).await;
            let chunk = vec![b'x'; 16 * 1024];
            for _ in 0..8 {
                if stream.write_all(&chunk).await.is_err() {
                    return;
                }
            }
            // Stall without finishing the advertised body.
            tokio::time::sleep(Duration::from_secs(3)).await;
        });

        let client = AsyncClient::builder().build().unwrap();
        let start_url = format!("http://127.0.0.1:{}/start", redirect_addr.port());
        let started = Instant::now();
        let resp = tokio::time::timeout(Duration::from_secs(2), client.get(&start_url).send())
            .await
            .expect("redirect must not hang draining a huge body")
            .expect("redirect succeeds");
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(resp.text().await.unwrap(), "final");
        assert!(started.elapsed() < Duration::from_millis(1500));
        server.abort();
        target_server.abort();
    }

    #[cfg(feature = "redirect")]
    #[tokio::test]
    async fn l8_http_status_error_records_final_redirect_target() {
        let (target_addr, _records, target_server) = spawn_origin("unused").await;
        // Replace the target with a server that answers 404.
        target_server.abort();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let not_found_addr = listener.local_addr().unwrap();
        let not_found = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let _ = read_head(&mut stream).await;
            let _ = stream
                .write_all(
                    b"HTTP/1.1 404 Not Found\r\nContent-Length: 4\r\nConnection: close\r\n\r\nnope",
                )
                .await;
        });
        let target_url = format!("http://127.0.0.1:{}/final", not_found_addr.port());

        let redirect_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let redirect_addr = redirect_listener.local_addr().unwrap();
        let redirect_server = tokio::spawn(async move {
            let (mut stream, _) = redirect_listener.accept().await.unwrap();
            let _ = read_head(&mut stream).await;
            let response = format!(
                "HTTP/1.1 302 Found\r\nLocation: {target_url}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            );
            let _ = stream.write_all(response.as_bytes()).await;
            let _ = stream.shutdown().await;
        });
        let _ = target_addr;

        let client = AsyncClient::builder().build().unwrap();
        let start_url = format!("http://127.0.0.1:{}/start", redirect_addr.port());
        let err = client
            .get(&start_url)
            .send()
            .await
            .expect_err("404 after redirect is an error");
        let http = err
            .downcast_ref::<HttpStatusError>()
            .expect("http status error");
        assert_eq!(http.status(), StatusCode::NOT_FOUND);
        assert_eq!(http.uri().path(), "/final");
        assert_eq!(http.uri().port_u16(), Some(not_found_addr.port()));
        redirect_server.abort();
        not_found.abort();
    }

    #[cfg(any(feature = "rustls-tls", feature = "native-tls"))]
    #[tokio::test]
    async fn m8_tls_failure_is_tls_error_not_connect() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            for _ in 0..4 {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                tokio::spawn(async move {
                    let mut buf = [0u8; 1024];
                    let _ = stream.read(&mut buf).await;
                    let _ = stream
                        .write_all(b"HTTP/1.1 400 Bad Request\r\nConnection: close\r\n\r\n")
                        .await;
                    let _ = stream.shutdown().await;
                });
            }
        });

        let url = format!("https://127.0.0.1:{}/", addr.port());
        // Legacy pooled path.
        let client = AsyncClient::builder().build().unwrap();
        let err = client.get(&url).send().await.expect_err("TLS must fail");
        assert!(
            err.is::<TlsError>(),
            "expected Tls error, got {err:?} ({err})"
        );
        assert!(!err.is_connect(), "TLS failure misclassified: {err:?}");

        // Manual path (connect_timeout forces manual connection handling).
        let client = AsyncClient::builder()
            .connect_timeout(Duration::from_secs(2))
            .build()
            .unwrap();
        let err = client.get(&url).send().await.expect_err("TLS must fail");
        assert!(
            err.is::<TlsError>(),
            "expected manual-path Tls error, got {err:?} ({err})"
        );
        assert!(!err.is_connect());
        server.abort();
    }

    #[tokio::test]
    async fn l3_connect_time_recorded_and_stats_finalize_on_drop() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let _ = read_head(&mut stream).await;
            let _ = stream
                .write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\nConnection: close\r\n\r\npartial",
                )
                .await;
            tokio::time::sleep(Duration::from_secs(2)).await;
        });

        let stats_slot: Arc<Mutex<Option<vidalia::TransferStats>>> = Arc::new(Mutex::new(None));
        let slot = stats_slot.clone();
        let client = AsyncClient::builder()
            .on_stats(move |stats| {
                *slot.lock().unwrap() = Some(stats);
            })
            .build()
            .unwrap();
        let url = format!("http://127.0.0.1:{}/partial", addr.port());
        let resp = client.get(&url).send().await.unwrap();
        assert!(stats_slot.lock().unwrap().is_none());
        drop(resp);
        let stats = stats_slot
            .lock()
            .unwrap()
            .clone()
            .expect("drop must finalize stats");
        assert!(stats.connect_time().is_some(), "connect_time not recorded");
        assert_eq!(stats.status(), Some(StatusCode::OK));
        server.abort();
    }

    #[cfg(feature = "rustls-tls")]
    fn spawn_tls_origin(
        require_client_auth: bool,
        body: &'static str,
    ) -> (std::net::SocketAddr, std::thread::JoinHandle<()>) {
        use std::io::{Read, Write};

        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let cert =
            rustls::pki_types::CertificateDer::from(&include_bytes!("fixtures/cert.der")[..]);
        #[cfg(feature = "rustls-tls")]
        let ca_cert =
            rustls::pki_types::CertificateDer::from(&include_bytes!("fixtures/ca.der")[..]);
        let key = rustls::pki_types::PrivateKeyDer::Pkcs8(
            rustls::pki_types::PrivatePkcs8KeyDer::from(&include_bytes!("fixtures/key.der")[..]),
        );
        let builder = rustls::ServerConfig::builder_with_provider(Arc::new(
            rustls::crypto::ring::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .unwrap();
        let config = if require_client_auth {
            let mut roots = rustls::RootCertStore::empty();
            roots.add(ca_cert.clone()).unwrap();
            let verifier = rustls::server::WebPkiClientVerifier::builder(Arc::new(roots))
                .build()
                .unwrap();
            builder
                .with_client_cert_verifier(verifier)
                .with_single_cert(vec![cert], key)
                .unwrap()
        } else {
            builder
                .with_no_client_auth()
                .with_single_cert(vec![cert], key)
                .unwrap()
        };
        let config = Arc::new(config);
        let handle = std::thread::spawn(move || {
            let Ok((tcp, _)) = listener.accept() else {
                return;
            };
            let conn = rustls::ServerConnection::new(config).unwrap();
            let mut tls = rustls::StreamOwned::new(conn, tcp);
            let mut buf = Vec::new();
            let mut tmp = [0u8; 1024];
            loop {
                match Read::read(&mut tls, &mut tmp) {
                    Ok(0) | Err(_) => break,
                    Ok(n) => {
                        buf.extend_from_slice(&tmp[..n]);
                        if buf.windows(4).any(|w| w == b"\r\n\r\n") {
                            break;
                        }
                    }
                }
            }
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            let _ = tls.write_all(response.as_bytes());
            let _ = tls.flush();
        });
        (addr, handle)
    }

    #[cfg(feature = "rustls-tls")]
    #[tokio::test]
    async fn m13_custom_ca_and_explicit_rustls_backend() {
        let (addr, server) = spawn_tls_origin(false, "trusted");
        let url = format!("https://127.0.0.1:{}/", addr.port());
        let client = AsyncClient::builder()
            .tls_backend(TlsBackend::Rustls)
            .tls_ca_cert_der(&include_bytes!("fixtures/ca.der")[..])
            .build()
            .unwrap();
        let resp = client.get(&url).send().await.expect("custom CA accepted");
        assert_eq!(resp.text().await.unwrap(), "trusted");
        server.join().unwrap();

        // Without the custom CA the same server must fail verification.
        let (addr, server) = spawn_tls_origin(false, "trusted");
        let url = format!("https://127.0.0.1:{}/", addr.port());
        let client = AsyncClient::builder().build().unwrap();
        let err = client
            .get(&url)
            .send()
            .await
            .expect_err("self-signed certificate is untrusted by default");
        assert!(err.is::<TlsError>(), "expected Tls error, got {err}");
        let _ = server.join();

        // verify_tls(false) still disables verification.
        let (addr, server) = spawn_tls_origin(false, "insecure");
        let url = format!("https://127.0.0.1:{}/", addr.port());
        let client = AsyncClient::builder().verify_tls(false).build().unwrap();
        let resp = client.get(&url).send().await.expect("verify disabled");
        assert_eq!(resp.text().await.unwrap(), "insecure");
        server.join().unwrap();
    }

    #[cfg(feature = "rustls-tls")]
    #[tokio::test]
    async fn m13_rustls_client_identity_is_presented() {
        let (addr, server) = spawn_tls_origin(true, "mtls");
        let url = format!("https://127.0.0.1:{}/", addr.port());
        let client = AsyncClient::builder()
            .tls_ca_cert_der(&include_bytes!("fixtures/ca.der")[..])
            .tls_client_identity_pkcs8(
                &include_bytes!("fixtures/client_cert.der")[..],
                &include_bytes!("fixtures/client_key.der")[..],
            )
            .build()
            .unwrap();
        let resp = client
            .get(&url)
            .send()
            .await
            .expect("client certificate accepted by mTLS server");
        assert_eq!(resp.text().await.unwrap(), "mtls");
        server.join().unwrap();
    }

    #[cfg(all(feature = "native-tls", not(feature = "rustls-tls")))]
    fn spawn_tls_origin(
        _require_client_auth: bool,
        body: &'static str,
    ) -> (std::net::SocketAddr, std::thread::JoinHandle<()>) {
        use std::io::{Read, Write};

        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        use base64::Engine as _;

        fn pem(der: &[u8], label: &str) -> Vec<u8> {
            let encoded = base64::engine::general_purpose::STANDARD.encode(der);
            let mut out = format!("-----BEGIN {label}-----\n");
            for chunk in encoded.as_bytes().chunks(64) {
                out.push_str(std::str::from_utf8(chunk).unwrap());
                out.push('\n');
            }
            out.push_str(&format!("-----END {label}-----\n"));
            out.into_bytes()
        }

        let cert_pem = pem(&include_bytes!("fixtures/cert.der")[..], "CERTIFICATE");
        let key_pem = pem(&include_bytes!("fixtures/key.der")[..], "PRIVATE KEY");
        let identity = native_tls::Identity::from_pkcs8(&cert_pem, &key_pem).unwrap();
        let acceptor = native_tls::TlsAcceptor::new(identity).unwrap();
        let handle = std::thread::spawn(move || {
            let Ok((tcp, _)) = listener.accept() else {
                return;
            };
            let Ok(mut tls) = acceptor.accept(tcp) else {
                return;
            };
            let mut buf = Vec::new();
            let mut tmp = [0u8; 1024];
            loop {
                match tls.read(&mut tmp) {
                    Ok(0) | Err(_) => break,
                    Ok(n) => {
                        buf.extend_from_slice(&tmp[..n]);
                        if buf.windows(4).any(|w| w == b"\r\n\r\n") {
                            break;
                        }
                    }
                }
            }
            let response = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            let _ = tls.write_all(response.as_bytes());
            let _ = tls.flush();
        });
        (addr, handle)
    }

    #[cfg(all(feature = "rustls-tls", feature = "native-tls"))]
    #[tokio::test]
    async fn m13_native_tls_client_identity_is_presented() {
        let (addr, server) = spawn_tls_origin(true, "native-mtls");
        let url = format!("https://127.0.0.1:{}/", addr.port());
        let client = AsyncClient::builder()
            .tls_backend(TlsBackend::NativeTls)
            .tls_ca_cert_der(&include_bytes!("fixtures/ca.der")[..])
            .tls_client_identity_pkcs8(
                &include_bytes!("fixtures/client_cert.der")[..],
                &include_bytes!("fixtures/client_key.der")[..],
            )
            .build()
            .unwrap();
        let resp = client
            .get(&url)
            .send()
            .await
            .expect("native-tls client certificate accepted by mTLS server");
        assert_eq!(resp.text().await.unwrap(), "native-mtls");
        server.join().unwrap();
    }

    #[cfg(feature = "native-tls")]
    #[tokio::test]
    async fn m13_native_tls_backend_with_custom_ca() {
        let (addr, server) = spawn_tls_origin(false, "native");
        let url = format!("https://127.0.0.1:{}/", addr.port());
        let client = AsyncClient::builder()
            .tls_backend(TlsBackend::NativeTls)
            .tls_ca_cert_der(&include_bytes!("fixtures/ca.der")[..])
            .build()
            .unwrap();
        let resp = client
            .get(&url)
            .send()
            .await
            .expect("native-tls backend with custom CA");
        assert_eq!(resp.text().await.unwrap(), "native");
        server.join().unwrap();
    }

    async fn spawn_keepalive_origin() -> (
        std::net::SocketAddr,
        Arc<std::sync::atomic::AtomicUsize>,
        JoinHandle<()>,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let accepts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = accepts.clone();
        let handle = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                tokio::spawn(async move {
                    loop {
                        let head = read_head(&mut stream).await;
                        if head.trim().is_empty() {
                            break;
                        }
                        if stream
                            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok")
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                });
            }
        });
        (addr, accepts, handle)
    }

    #[tokio::test]
    async fn r4_on_stats_and_connect_timeout_reuse_pooled_connections() {
        for with_stats in [true, false] {
            let (addr, accepts, server) = spawn_keepalive_origin().await;
            let builder = AsyncClient::builder();
            let builder = if with_stats {
                builder.on_stats(|_| {})
            } else {
                builder.connect_timeout(Duration::from_secs(2))
            };
            let client = builder.build().unwrap();
            let url = format!("http://127.0.0.1:{}/", addr.port());
            for _ in 0..2 {
                let resp = client.get(&url).send().await.expect("response");
                assert_eq!(resp.text().await.unwrap(), "ok");
            }
            assert_eq!(
                accepts.load(std::sync::atomic::Ordering::SeqCst),
                1,
                "connections must be pooled with with_stats={with_stats}"
            );
            server.abort();
        }
    }

    #[tokio::test]
    async fn r4_h1_response_head_delay_still_succeeds_with_on_stats_and_connect_timeout() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let _ = read_head(&mut stream).await;
            tokio::time::sleep(Duration::from_millis(250)).await;
            let _ = stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok")
                .await;
            let _ = stream.shutdown().await;
        });
        let client = AsyncClient::builder()
            .on_stats(|_| {})
            .connect_timeout(Duration::from_millis(80))
            .build()
            .unwrap();
        let url = format!("http://127.0.0.1:{}/slow", addr.port());
        let resp = client.get(&url).send().await.expect("response");
        assert_eq!(resp.text().await.unwrap(), "ok");
        server.await.unwrap();
    }

    #[tokio::test]
    async fn r3_manual_path_connects_to_bracketed_ipv6_literal() {
        let listener = TcpListener::bind("[::1]:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let head_slot: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
        let slot = head_slot.clone();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let head = read_head(&mut stream).await;
            *slot.lock().unwrap() = Some(head);
            let _ = stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nv6")
                .await;
            let _ = stream.shutdown().await;
        });
        let client = AsyncClient::builder()
            .connect_timeout(Duration::from_secs(2))
            .on_stats(|_| {})
            .build()
            .unwrap();
        let url = format!("http://[::1]:{}/v6", addr.port());
        let resp = client.get(&url).send().await.expect("IPv6 manual connect");
        assert_eq!(resp.text().await.unwrap(), "v6");
        server.await.unwrap();
        let head = head_slot
            .lock()
            .unwrap()
            .clone()
            .unwrap()
            .to_ascii_lowercase();
        assert!(head.starts_with("get /v6 http/1.1"), "head was: {head}");
        assert!(
            head.contains(&format!("host: [::1]:{}", addr.port())),
            "head was: {head}"
        );
    }

    #[cfg(feature = "redirect")]
    #[tokio::test]
    async fn r2_redirect_location_userinfo_becomes_basic_auth_without_host_leak() {
        let (target_addr, target_heads, target_server) = spawn_origin("arrived").await;
        let redirect_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let redirect_addr = redirect_listener.local_addr().unwrap();
        let location = format!(
            "http://alice:s%40cret@127.0.0.1:{}/final",
            target_addr.port()
        );
        let redirect_server = tokio::spawn(async move {
            let (mut stream, _) = redirect_listener.accept().await.unwrap();
            let _ = read_head(&mut stream).await;
            let response = format!(
                "HTTP/1.1 302 Found\r\nLocation: {location}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            );
            let _ = stream.write_all(response.as_bytes()).await;
            let _ = stream.shutdown().await;
        });
        let client = AsyncClient::builder().build().unwrap();
        let resp = client
            .get(format!("http://127.0.0.1:{}/start", redirect_addr.port()))
            .send()
            .await
            .expect("redirect followed");
        assert_eq!(resp.text().await.unwrap(), "arrived");
        redirect_server.await.unwrap();
        target_server.abort();
        let head = target_heads.lock().unwrap()[0].to_ascii_lowercase();
        assert!(
            head.contains("authorization: basic ywxpy2u6c0bjcmv0"),
            "head was: {head}"
        );
        assert!(
            head.contains(&format!("host: 127.0.0.1:{}", target_addr.port())),
            "head was: {head}"
        );
        assert!(!head.contains("alice"), "head leaked userinfo: {head}");
        assert!(!head.contains('@'), "head leaked userinfo: {head}");
    }

    #[cfg(feature = "redirect")]
    #[tokio::test]
    async fn r9_disabled_http_errors_does_not_leave_final_request_info_extension() {
        let (target_addr, _target_heads, target_server) = spawn_origin("done").await;
        let redirect_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let redirect_addr = redirect_listener.local_addr().unwrap();
        let location = format!("http://127.0.0.1:{}/final", target_addr.port());
        let redirect_server = tokio::spawn(async move {
            let (mut stream, _) = redirect_listener.accept().await.unwrap();
            let _ = read_head(&mut stream).await;
            let response = format!(
                "HTTP/1.1 302 Found\r\nLocation: {location}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            );
            let _ = stream.write_all(response.as_bytes()).await;
            let _ = stream.shutdown().await;
        });
        let client = AsyncClient::builder().build().unwrap();
        let resp = client
            .get(format!("http://127.0.0.1:{}/start", redirect_addr.port()))
            .http_errors(false)
            .send()
            .await
            .expect("302 followed to 200");
        let dump = format!("{:?}", resp.extensions());
        assert!(
            !dump.contains("FinalRequestInfo"),
            "internal extension leaked: {dump}"
        );
        assert_eq!(resp.text().await.unwrap(), "done");
        redirect_server.await.unwrap();
        target_server.abort();

        // Also verify a directly returned 4xx does not leak the extension when
        // status-to-error conversion is disabled.
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let _ = read_head(&mut stream).await;
            let _ = stream
                .write_all(
                    b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                )
                .await;
            let _ = stream.shutdown().await;
        });
        let resp = client
            .get(format!("http://127.0.0.1:{}/missing", addr.port()))
            .http_errors(false)
            .send()
            .await
            .expect("404 returned as response");
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
        let dump = format!("{:?}", resp.extensions());
        assert!(
            !dump.contains("FinalRequestInfo") && !dump.contains("FinalRequestSlot"),
            "extension leaked: {dump}"
        );
        server.await.unwrap();
    }

    #[cfg(feature = "rustls-tls")]
    #[tokio::test]
    async fn r6_manual_tls_failure_preserves_source() {
        let (addr, server) = spawn_tls_origin(false, "unused");
        let client = AsyncClient::builder()
            .connect_timeout(Duration::from_millis(500))
            .build()
            .unwrap();
        let url = format!("https://127.0.0.1:{}/", addr.port());
        let err = client
            .get(&url)
            .send()
            .await
            .expect_err("untrusted certificate must fail");
        assert!(err.is::<TlsError>(), "expected TlsError, got {err}");
        let tls = err.downcast_ref::<TlsError>().expect("TlsError");
        assert!(
            std::error::Error::source(tls).is_some(),
            "manual TLS error lost its source: {tls}"
        );
        let _ = server.join();
    }

    #[cfg(any(feature = "rustls-tls", feature = "native-tls"))]
    #[tokio::test]
    async fn r1_total_timeout_bounds_manual_connect_and_tls_handshake() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut buf = [0u8; 4096];
            let _ = stream.read(&mut buf).await;
            tokio::time::sleep(Duration::from_millis(700)).await;
        });
        let client = AsyncClient::builder()
            .connect_timeout(Duration::from_secs(1))
            .timeout(Duration::from_millis(100))
            .verify_tls(false)
            .build()
            .unwrap();
        let started = Instant::now();
        let err = client
            .get(format!("https://127.0.0.1:{}/", addr.port()))
            .send()
            .await
            .expect_err("total timeout must bound manual TLS handshake");
        assert!(
            started.elapsed() < Duration::from_millis(500),
            "waited too long: {:?}",
            started.elapsed()
        );
        let timeout = err
            .downcast_ref::<vidalia::TimeoutError>()
            .expect("timeout error");
        assert_eq!(timeout.phase(), TimeoutPhase::Connect);
        assert_eq!(timeout.duration(), Some(Duration::from_millis(100)));
        server.abort();
    }

    #[cfg(all(not(feature = "rustls-tls"), not(feature = "native-tls")))]
    #[tokio::test]
    async fn r11_https_without_tls_feature_is_tls_error() {
        let client = AsyncClient::builder().build().unwrap();
        let err = client
            .get("https://127.0.0.1:9/")
            .send()
            .await
            .expect_err("HTTPS requires TLS support");
        assert!(
            err.is::<vidalia::TlsError>(),
            "expected TlsError, got {err}"
        );
        assert!(err.to_string().contains("feature"), "err was: {err}");
    }

    async fn spawn_keepalive_status_origin(
        response: &'static [u8],
    ) -> (
        std::net::SocketAddr,
        Arc<std::sync::atomic::AtomicUsize>,
        JoinHandle<()>,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let accepts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = accepts.clone();
        let handle = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                tokio::spawn(async move {
                    loop {
                        let head = read_head(&mut stream).await;
                        if head.trim().is_empty() {
                            break;
                        }
                        if stream.write_all(response).await.is_err() {
                            break;
                        }
                    }
                });
            }
        });
        (addr, accepts, handle)
    }

    #[tokio::test]
    async fn r12_manual_path_returns_empty_body_connections_to_pool() {
        let cases: [(&str, bool, &'static [u8]); 4] = [
            ("204", false, b"HTTP/1.1 204 No Content\r\n\r\n"),
            ("304", false, b"HTTP/1.1 304 Not Modified\r\n\r\n"),
            (
                "cl0",
                false,
                b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n",
            ),
            (
                "head",
                true,
                b"HTTP/1.1 200 OK\r\nContent-Length: 123\r\n\r\n",
            ),
        ];
        for (path, is_head, response) in cases {
            for with_stats in [true, false] {
                let (addr, accepts, server) = spawn_keepalive_status_origin(response).await;
                let client = if with_stats {
                    AsyncClient::builder().on_stats(|_| {}).build().unwrap()
                } else {
                    AsyncClient::builder()
                        .connect_timeout(Duration::from_secs(2))
                        .build()
                        .unwrap()
                };
                let url = format!("http://127.0.0.1:{}/{path}", addr.port());
                for _ in 0..2 {
                    let resp = if is_head {
                        client.head(&url).send().await.expect("HEAD response")
                    } else {
                        client.get(&url).send().await.expect("GET response")
                    };
                    // Deliberately never read the response body.
                    drop(resp);
                }
                assert_eq!(
                    accepts.load(std::sync::atomic::Ordering::SeqCst),
                    1,
                    "manual path must return empty-body connection to pool for {path} with_stats={with_stats}"
                );
                server.abort();
            }
        }
    }

    #[cfg(feature = "http2")]
    #[tokio::test]
    async fn r1b_h2_handshake_is_bounded_by_connect_timeout() {
        for with_total in [false, true] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let server = tokio::spawn(async move {
                let (stream, _) = listener.accept().await.unwrap();
                // Keep the connection open without answering the HTTP/2 preface.
                let _ = stream;
                tokio::time::sleep(Duration::from_secs(5)).await;
            });
            let mut builder = AsyncClient::builder()
                .connect_timeout(Duration::from_millis(150))
                .http_version(HttpVersionPreference::Http2PriorKnowledge);
            if with_total {
                builder = builder.timeout(Duration::from_millis(800));
            }
            let client = builder.build().unwrap();
            let started = Instant::now();
            let err = client
                .get(format!("http://127.0.0.1:{}/h2", addr.port()))
                .send()
                .await
                .expect_err("silent server must hit connect timeout");
            let elapsed = started.elapsed();
            assert!(
                elapsed >= Duration::from_millis(100) && elapsed < Duration::from_millis(500),
                "with_total={with_total}: elapsed {elapsed:?}, err {err}"
            );
            let timeout = err
                .downcast_ref::<vidalia::TimeoutError>()
                .expect("expected TimeoutError");
            assert_eq!(timeout.phase(), TimeoutPhase::Connect);
            assert_eq!(timeout.duration(), Some(Duration::from_millis(150)));
            server.abort();
        }
    }

    #[cfg(feature = "redirect")]
    #[tokio::test]
    async fn r12b_same_origin_location_userinfo_keeps_explicit_authorization() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let records = Arc::new(Mutex::new(Vec::new()));
        let rec = records.clone();
        let location = format!("http://alice:secret@127.0.0.1:{}/final", addr.port());
        let server = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let rec = rec.clone();
                let location = location.clone();
                tokio::spawn(async move {
                    loop {
                        let head = read_head(&mut stream).await;
                        if head.trim().is_empty() {
                            break;
                        }
                        let is_start = head.starts_with("GET /start ");
                        rec.lock().unwrap().push(head);
                        let response = if is_start {
                            format!(
                                "HTTP/1.1 302 Found\r\nLocation: {location}\r\nContent-Length: 0\r\n\r\n"
                            )
                        } else {
                            "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok".to_string()
                        };
                        if stream.write_all(response.as_bytes()).await.is_err() {
                            break;
                        }
                    }
                });
            }
        });
        let client = AsyncClient::builder().build().unwrap();
        let resp = client
            .get(format!("http://127.0.0.1:{}/start", addr.port()))
            .header("authorization", "Bearer explicit")
            .unwrap()
            .send()
            .await
            .expect("same-origin redirect followed");
        assert_eq!(resp.text().await.unwrap(), "ok");
        server.abort();
        let records = records.lock().unwrap();
        assert!(records.len() >= 2, "expected two requests, got {records:?}");
        let final_head = records
            .iter()
            .find(|head| head.starts_with("GET /final "))
            .expect("final request recorded")
            .to_ascii_lowercase();
        assert!(
            final_head.contains("authorization: bearer explicit"),
            "explicit Authorization was overwritten: {final_head}"
        );
        assert!(
            !final_head.contains("authorization: basic"),
            "Location userinfo replaced explicit Authorization: {final_head}"
        );
        assert!(
            !final_head.contains("alice"),
            "leaked userinfo: {final_head}"
        );
        assert!(!final_head.contains('@'), "leaked userinfo: {final_head}");
    }

    #[cfg(feature = "redirect")]
    #[tokio::test]
    async fn r15_custom_redirect_stack_does_not_leak_final_request_slot() {
        let (target_addr, _target_heads, target_server) = spawn_origin("custom-ok").await;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let location = format!("http://127.0.0.1:{}/final", target_addr.port());
        let redirect_server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let _ = read_head(&mut stream).await;
            let response = format!(
                "HTTP/1.1 302 Found\r\nLocation: {location}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            );
            let _ = stream.write_all(response.as_bytes()).await;
            let _ = stream.shutdown().await;
        });
        let client = AsyncClient::builder()
            .without_default_middleware()
            .push(vidalia::middleware::Redirect::new())
            .build()
            .unwrap();
        let resp = client
            .get(format!("http://127.0.0.1:{}/start", addr.port()))
            .send()
            .await
            .expect("custom redirect stack succeeds");
        let dump = format!("{:?}", resp.extensions());
        assert!(
            !dump.contains("FinalRequestSlot") && !dump.contains("FinalRequestInfo"),
            "internal final-request extension leaked: {dump}"
        );
        assert_eq!(resp.text().await.unwrap(), "custom-ok");
        redirect_server.await.unwrap();
        target_server.abort();
    }

    #[cfg(feature = "http2")]
    async fn spawn_h2_test_origin(
        first_connection_delay: Duration,
        later_connection_delay: Duration,
    ) -> (
        std::net::SocketAddr,
        Arc<std::sync::atomic::AtomicUsize>,
        JoinHandle<()>,
    ) {
        use std::time::Duration as StdDuration;
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let accepts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = accepts.clone();
        let handle = tokio::spawn(async move {
            let mut index = 0usize;
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let delay = if index == 0 {
                    first_connection_delay
                } else {
                    later_connection_delay
                };
                index += 1;
                tokio::spawn(async move {
                    let service = hyper::service::service_fn(
                        move |_req: http::Request<hyper::body::Incoming>| async move {
                            if delay != StdDuration::ZERO {
                                tokio::time::sleep(delay).await;
                            }
                            let response = http::Response::builder()
                                .status(200)
                                .header("content-type", "text/plain")
                                .body(http_body_util::Full::new(bytes::Bytes::from_static(
                                    b"pong",
                                )))
                                .unwrap();
                            Ok::<_, std::convert::Infallible>(response)
                        },
                    );
                    let _ = hyper::server::conn::http2::Builder::new(
                        hyper_util::rt::TokioExecutor::new(),
                    )
                    .serve_connection(hyper_util::rt::TokioIo::new(stream), service)
                    .await;
                });
            }
        });
        (addr, accepts, handle)
    }

    #[cfg(feature = "http2")]
    #[tokio::test]
    async fn high1_h2_slow_response_head_is_bounded_only_by_total_timeout() {
        // connect_timeout 150ms, total 1000ms, slow response 300ms: succeeds.
        let (addr, accepts, server) =
            spawn_h2_test_origin(Duration::from_millis(300), Duration::ZERO).await;
        let client = AsyncClient::builder()
            .http_version(HttpVersionPreference::Http2PriorKnowledge)
            .connect_timeout(Duration::from_millis(150))
            .timeout(Duration::from_millis(1000))
            .build()
            .unwrap();
        let started = Instant::now();
        let resp = client
            .get(format!("http://{}/slow", addr))
            .send()
            .await
            .expect("slow H2 response head must not hit connect_timeout");
        assert_eq!(resp.status(), StatusCode::OK);
        let body = resp.text().await.unwrap();
        assert_eq!(body, "pong");
        let elapsed = started.elapsed();
        assert!(
            elapsed >= Duration::from_millis(250) && elapsed < Duration::from_millis(900),
            "unexpected elapsed {elapsed:?}"
        );
        assert_eq!(accepts.load(std::sync::atomic::Ordering::SeqCst), 1);
        server.abort();

        // connect_timeout 150ms, no total timeout: slow response succeeds.
        let (addr, _accepts, server) =
            spawn_h2_test_origin(Duration::from_millis(300), Duration::ZERO).await;
        let client = AsyncClient::builder()
            .http_version(HttpVersionPreference::Http2PriorKnowledge)
            .connect_timeout(Duration::from_millis(150))
            .build()
            .unwrap();
        let resp = client
            .get(format!("http://{}/slow-no-total", addr))
            .send()
            .await
            .expect("response wait must not be bounded by connect_timeout when no total is set");
        assert_eq!(resp.text().await.unwrap(), "pong");
        server.abort();

        // connect_timeout 150ms, total 100ms: total wins and reports ResponseHead.
        let (addr, _accepts, server) =
            spawn_h2_test_origin(Duration::from_millis(300), Duration::ZERO).await;
        let client = AsyncClient::builder()
            .http_version(HttpVersionPreference::Http2PriorKnowledge)
            .connect_timeout(Duration::from_millis(150))
            .timeout(Duration::from_millis(100))
            .build()
            .unwrap();
        let started = Instant::now();
        let err = client
            .get(format!("http://{}/slow-total-shorter", addr))
            .send()
            .await
            .expect_err("total timeout must bound response-head wait");
        assert!(started.elapsed() < Duration::from_millis(600));
        let timeout = err
            .downcast_ref::<vidalia::TimeoutError>()
            .expect("TimeoutError");
        assert_eq!(timeout.phase(), TimeoutPhase::ResponseHead);
        assert_eq!(timeout.duration(), Some(Duration::from_millis(100)));
        server.abort();

        // connect_timeout 800ms > total 100ms: total wins, phase is ResponseHead.
        let (addr, _accepts, server) =
            spawn_h2_test_origin(Duration::from_millis(300), Duration::ZERO).await;
        let client = AsyncClient::builder()
            .http_version(HttpVersionPreference::Http2PriorKnowledge)
            .connect_timeout(Duration::from_millis(800))
            .timeout(Duration::from_millis(100))
            .build()
            .unwrap();
        let started = Instant::now();
        let err = client
            .get(format!("http://{}/slow-connect-longer", addr))
            .send()
            .await
            .expect_err("total timeout must bound response-head wait");
        assert!(started.elapsed() < Duration::from_millis(600));
        let timeout = err
            .downcast_ref::<vidalia::TimeoutError>()
            .expect("TimeoutError");
        assert_eq!(timeout.phase(), TimeoutPhase::ResponseHead);
        assert_eq!(timeout.duration(), Some(Duration::from_millis(100)));
        server.abort();
    }

    #[cfg(feature = "http2")]
    #[tokio::test]
    async fn low2_h2_fresh_connection_is_pooled_only_after_first_success() {
        // Healthy connection: two sequential requests reuse one connection.
        let (addr, accepts, server) = spawn_h2_test_origin(Duration::ZERO, Duration::ZERO).await;
        let client = AsyncClient::builder()
            .http_version(HttpVersionPreference::Http2PriorKnowledge)
            .connect_timeout(Duration::from_millis(500))
            .timeout(Duration::from_secs(2))
            .build()
            .unwrap();
        for _ in 0..2 {
            let resp = client
                .get(format!("http://{}/ok", addr))
                .send()
                .await
                .expect("healthy h2 request");
            assert_eq!(resp.text().await.unwrap(), "pong");
        }
        assert_eq!(accepts.load(std::sync::atomic::Ordering::SeqCst), 1);
        server.abort();

        // First connection stalls before response headers; first request times
        // out. It must NOT have been pooled, so the next request opens a new
        // connection and succeeds even though the timeout is short.
        let (addr, accepts, server) =
            spawn_h2_test_origin(Duration::from_secs(3), Duration::ZERO).await;
        let client = AsyncClient::builder()
            .http_version(HttpVersionPreference::Http2PriorKnowledge)
            .connect_timeout(Duration::from_millis(500))
            .timeout(Duration::from_millis(300))
            .build()
            .unwrap();
        let first = client
            .get(format!("http://{}/stall", addr))
            .send()
            .await
            .expect_err("first request must time out on slow response");
        assert!(first.is_timeout(), "first error: {first}");
        let second = client
            .get(format!("http://{}/recover", addr))
            .send()
            .await
            .expect("failed first request must not poison the pool");
        assert_eq!(second.text().await.unwrap(), "pong");
        assert_eq!(
            accepts.load(std::sync::atomic::Ordering::SeqCst),
            2,
            "second request must establish a fresh connection after failed first request"
        );
        server.abort();
    }

    #[cfg(feature = "http2")]
    fn client_sent_h2_headers(bytes: &[u8]) -> bool {
        const MAGIC: &[u8] = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n";
        if !bytes.starts_with(MAGIC) {
            return false;
        }
        let mut pos = MAGIC.len();
        while pos + 9 <= bytes.len() {
            let len = ((bytes[pos] as usize) << 16)
                | ((bytes[pos + 1] as usize) << 8)
                | (bytes[pos + 2] as usize);
            if bytes[pos + 3] == 1 {
                return true;
            }
            if pos + 9 + len > bytes.len() {
                return false;
            }
            pos += 9 + len;
        }
        false
    }

    #[cfg(feature = "http2")]
    async fn spawn_scripted_h2_origin(
        settings_delay: Duration,
        include_magic: bool,
        byte_delay: Duration,
    ) -> (std::net::SocketAddr, JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                tokio::spawn(async move {
                    if !settings_delay.is_zero() {
                        tokio::time::sleep(settings_delay).await;
                    }
                    let mut preface = Vec::new();
                    if include_magic {
                        preface.extend_from_slice(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n");
                    }
                    preface.extend_from_slice(&[0, 0, 0, 4, 0, 0, 0, 0, 0]);
                    if byte_delay.is_zero() {
                        if stream.write_all(&preface).await.is_err() {
                            return;
                        }
                    } else {
                        for byte in preface {
                            if stream.write_all(&[byte]).await.is_err() {
                                return;
                            }
                            tokio::time::sleep(byte_delay).await;
                        }
                    }
                    if stream.flush().await.is_err() {
                        return;
                    }
                    let mut received = Vec::new();
                    let mut tmp = [0u8; 1024];
                    let deadline = tokio::time::Instant::now() + Duration::from_millis(1500);
                    while tokio::time::Instant::now() < deadline
                        && !client_sent_h2_headers(&received)
                    {
                        match tokio::time::timeout(
                            Duration::from_millis(100),
                            stream.read(&mut tmp),
                        )
                        .await
                        {
                            Ok(Ok(0)) | Ok(Err(_)) => return,
                            Ok(Ok(n)) => received.extend_from_slice(&tmp[..n]),
                            Err(_) => continue,
                        }
                    }
                    if !client_sent_h2_headers(&received) {
                        return;
                    }
                    // ACK the client's SETTINGS, then send :status 200 and "ok".
                    let response: &[u8] = &[
                        0, 0, 0, 4, 1, 0, 0, 0, 0, // SETTINGS ACK
                        0, 0, 1, 1, 4, 0, 0, 0, 1, 0x88, // HEADERS END_HEADERS stream 1
                        0, 0, 2, 0, 1, 0, 0, 0, 1, b'o', b'k', // DATA END_STREAM
                    ];
                    let _ = stream.write_all(response).await;
                    let _ = stream.flush().await;
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    let _ = stream.shutdown().await;
                });
            }
        });
        (addr, handle)
    }

    #[cfg(feature = "http2")]
    async fn spawn_one_byte_stall_origin() -> (std::net::SocketAddr, JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                tokio::spawn(async move {
                    let _ = stream.write_all(&[0]).await;
                    tokio::time::sleep(Duration::from_secs(4)).await;
                });
            }
        });
        (addr, handle)
    }

    #[cfg(feature = "http2")]
    async fn spawn_close_on_accept_origin() -> (std::net::SocketAddr, JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                drop(stream);
            }
        });
        (addr, handle)
    }

    #[cfg(feature = "http2")]
    async fn spawn_invalid_prefix_origin(
        payload: Vec<u8>,
    ) -> (std::net::SocketAddr, JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let payload = payload.clone();
                tokio::spawn(async move {
                    let _ = stream.write_all(&payload).await;
                    let _ = stream.flush().await;
                    tokio::time::sleep(Duration::from_secs(4)).await;
                });
            }
        });
        (addr, handle)
    }

    #[cfg(feature = "http2")]
    fn h2_prior_client(
        connect_timeout: Option<Duration>,
        total_timeout: Option<Duration>,
    ) -> AsyncClient {
        let mut builder =
            AsyncClient::builder().http_version(HttpVersionPreference::Http2PriorKnowledge);
        if let Some(timeout) = connect_timeout {
            builder = builder.connect_timeout(timeout);
        }
        if let Some(timeout) = total_timeout {
            builder = builder.timeout(timeout);
        }
        builder.build().unwrap()
    }

    #[cfg(feature = "http2")]
    #[tokio::test]
    async fn r5_1_h2_server_settings_are_required_for_readiness() {
        // A complete SETTINGS frame arriving after 400ms: a 150ms
        // connect_timeout must fire instead of accepting partial readiness.
        let (addr, server) =
            spawn_scripted_h2_origin(Duration::from_millis(400), false, Duration::ZERO).await;
        let client = h2_prior_client(Some(Duration::from_millis(150)), None);
        let started = Instant::now();
        let err = client
            .get(format!("http://{}/delayed", addr))
            .send()
            .await
            .expect_err("delayed SETTINGS must hit connect_timeout");
        let elapsed = started.elapsed();
        assert!(elapsed < Duration::from_millis(600), "elapsed {elapsed:?}");
        let timeout = err
            .downcast_ref::<vidalia::TimeoutError>()
            .unwrap_or_else(|| panic!("expected TimeoutError, got {err}"));
        assert_eq!(timeout.phase(), TimeoutPhase::Connect);
        assert_eq!(timeout.duration(), Some(Duration::from_millis(150)));
        server.abort();

        // With a 500ms connect_timeout, the same server succeeds and returns
        // the response written by the scripted origin.
        let (addr, server) =
            spawn_scripted_h2_origin(Duration::from_millis(400), false, Duration::ZERO).await;
        let client = h2_prior_client(
            Some(Duration::from_millis(500)),
            Some(Duration::from_secs(2)),
        );
        let started = Instant::now();
        let resp = client
            .get(format!("http://{}/delayed", addr))
            .send()
            .await
            .expect("SETTINGS within connect_timeout must succeed");
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(resp.text().await.unwrap(), "ok");
        let elapsed = started.elapsed();
        assert!(
            elapsed >= Duration::from_millis(350) && elapsed < Duration::from_millis(1500),
            "unexpected elapsed {elapsed:?}"
        );
        server.abort();

        // A server that prepends client-side connection magic before SETTINGS
        // uses an invalid server prefix; it must fail fast, not be accepted.
        let (addr, server) = spawn_scripted_h2_origin(Duration::ZERO, true, Duration::ZERO).await;
        let client = h2_prior_client(None, None);
        let started = Instant::now();
        let result = tokio::time::timeout(
            Duration::from_secs(1),
            client.get(format!("http://{}/magic", addr)).send(),
        )
        .await
        .unwrap_or_else(|_| panic!("server magic prefix hung"));
        let err = result.expect_err("client connection magic is not a valid server preface");
        assert!(
            !err.is_timeout(),
            "expected non-timeout prefix error: {err}"
        );
        assert!(started.elapsed() < Duration::from_millis(600));
        server.abort();

        // Fragmented SETTINGS (one byte every 30ms): readiness only after the
        // full 9-byte frame, so a 150ms connect_timeout fires, while 600ms
        // allows the exchange to complete.
        let (addr, server) =
            spawn_scripted_h2_origin(Duration::ZERO, false, Duration::from_millis(30)).await;
        let client = h2_prior_client(Some(Duration::from_millis(150)), None);
        let started = Instant::now();
        let err = client
            .get(format!("http://{}/fragmented", addr))
            .send()
            .await
            .expect_err("fragmented SETTINGS must not be ready after the first byte");
        let elapsed = started.elapsed();
        assert!(elapsed < Duration::from_millis(600), "elapsed {elapsed:?}");
        let timeout = err
            .downcast_ref::<vidalia::TimeoutError>()
            .unwrap_or_else(|| panic!("expected TimeoutError, got {err}"));
        assert_eq!(timeout.phase(), TimeoutPhase::Connect);
        assert_eq!(timeout.duration(), Some(Duration::from_millis(150)));
        server.abort();

        let (addr, server) =
            spawn_scripted_h2_origin(Duration::ZERO, false, Duration::from_millis(30)).await;
        let client = h2_prior_client(
            Some(Duration::from_millis(700)),
            Some(Duration::from_secs(2)),
        );
        let started = Instant::now();
        let resp = client
            .get(format!("http://{}/fragmented", addr))
            .send()
            .await
            .expect("byte-by-byte SETTINGS must eventually be ready");
        assert_eq!(resp.text().await.unwrap(), "ok");
        let elapsed = started.elapsed();
        assert!(
            elapsed >= Duration::from_millis(180) && elapsed < Duration::from_millis(1500),
            "unexpected elapsed {elapsed:?}"
        );
        server.abort();
    }

    #[cfg(feature = "http2")]
    #[tokio::test]
    async fn r5_1_h2_close_and_one_byte_stall_wake_immediately() {
        // Server accepts and immediately closes. With no timeout (manual path
        // via on_stats) and with connect_timeout(150ms), the real connection
        // error must be returned immediately instead of hanging or timing out.
        for mode in ["on_stats", "connect_timeout"] {
            let (addr, server) = spawn_close_on_accept_origin().await;
            let client = if mode == "on_stats" {
                AsyncClient::builder()
                    .http_version(HttpVersionPreference::Http2PriorKnowledge)
                    .on_stats(|_| {})
                    .build()
                    .unwrap()
            } else {
                h2_prior_client(Some(Duration::from_millis(150)), None)
            };
            let started = Instant::now();
            let result = tokio::time::timeout(
                Duration::from_secs(1),
                client.get(format!("http://{}/closed", addr)).send(),
            )
            .await
            .unwrap_or_else(|_| panic!("{mode}: close-on-accept hung"));
            let err = result.expect_err("closed connection must fail");
            assert!(
                !err.is_timeout(),
                "{mode}: expected a real connection error, got timeout: {err}"
            );
            assert!(
                started.elapsed() < Duration::from_millis(600),
                "{mode}: elapsed {:?}",
                started.elapsed()
            );
            server.abort();
        }

        // The server sends one byte (not even a full frame header) and stalls.
        // Both with and without a longer total timeout, connect_timeout(150ms)
        // must fire with Timeout(Connect, 150ms).
        for total in [None, Some(Duration::from_millis(800))] {
            let (addr, server) = spawn_one_byte_stall_origin().await;
            let client = h2_prior_client(Some(Duration::from_millis(150)), total);
            let started = Instant::now();
            let result = tokio::time::timeout(
                Duration::from_secs(1),
                client.get(format!("http://{}/stall", addr)).send(),
            )
            .await
            .unwrap_or_else(|_| panic!("one-byte stall hung (total={total:?})"));
            let err = result.expect_err("one-byte stall must fail");
            let elapsed = started.elapsed();
            assert!(
                elapsed >= Duration::from_millis(80) && elapsed < Duration::from_millis(600),
                "unexpected elapsed {elapsed:?}"
            );
            let timeout = err
                .downcast_ref::<vidalia::TimeoutError>()
                .unwrap_or_else(|| panic!("expected TimeoutError, got {err}"));
            assert_eq!(timeout.phase(), TimeoutPhase::Connect);
            assert_eq!(timeout.duration(), Some(Duration::from_millis(150)));
            server.abort();
        }
    }

    #[cfg(feature = "http2")]
    #[tokio::test]
    async fn r5_1_invalid_h2_server_prefix_fails_fast() {
        let cases: Vec<(&str, Vec<u8>)> = vec![
            (
                "http1-garbage",
                b"HTTP/1.1 400 Bad Request\r\n\r\n".to_vec(),
            ),
            ("headers-before-settings", vec![0, 0, 0, 1, 5, 0, 0, 0, 1]),
            ("settings-ack-first", vec![0, 0, 0, 4, 1, 0, 0, 0, 0]),
            (
                "settings-length-not-multiple-of-6",
                vec![0, 0, 5, 4, 0, 0, 0, 0, 0],
            ),
            (
                "settings-length-too-large",
                vec![0, 0x40, 0x01, 4, 0, 0, 0, 0, 0],
            ),
        ];
        for (label, payload) in cases {
            let (addr, server) = spawn_invalid_prefix_origin(payload).await;
            let client = AsyncClient::builder()
                .http_version(HttpVersionPreference::Http2PriorKnowledge)
                .on_stats(|_| {})
                .build()
                .unwrap();
            let started = Instant::now();
            let result = tokio::time::timeout(
                Duration::from_secs(1),
                client.get(format!("http://{}/invalid", addr)).send(),
            )
            .await
            .unwrap_or_else(|_| panic!("{label}: invalid prefix hung"));
            let err = result.expect_err("invalid prefix must fail");
            assert!(
                !err.is_timeout(),
                "{label}: expected a non-timeout error, got {err}"
            );
            assert!(
                started.elapsed() < Duration::from_millis(600),
                "{label}: elapsed {:?}",
                started.elapsed()
            );
            server.abort();
        }
    }

    #[cfg(all(feature = "http2", feature = "rustls-tls"))]
    async fn spawn_tls_h2_origin() -> (
        std::net::SocketAddr,
        Arc<std::sync::atomic::AtomicUsize>,
        JoinHandle<()>,
    ) {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let cert =
            rustls::pki_types::CertificateDer::from(&include_bytes!("fixtures/cert.der")[..]);
        let key = rustls::pki_types::PrivateKeyDer::Pkcs8(
            rustls::pki_types::PrivatePkcs8KeyDer::from(&include_bytes!("fixtures/key.der")[..]),
        );
        let mut config = rustls::ServerConfig::builder_with_provider(Arc::new(
            rustls::crypto::ring::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![cert], key)
        .unwrap();
        config.alpn_protocols = vec![b"h2".to_vec()];
        let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(config));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let accepts = Arc::new(AtomicUsize::new(0));
        let counter = accepts.clone();
        let handle = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                counter.fetch_add(1, Ordering::SeqCst);
                let acceptor = acceptor.clone();
                tokio::spawn(async move {
                    let Ok(tls) = acceptor.accept(stream).await else {
                        return;
                    };
                    if tls.get_ref().1.alpn_protocol() != Some(b"h2".as_slice()) {
                        return;
                    }
                    let service = hyper::service::service_fn(
                        |req: http::Request<hyper::body::Incoming>| async move {
                            if req.uri().path() == "/slow" {
                                tokio::time::sleep(Duration::from_millis(300)).await;
                            }
                            let response = http::Response::builder()
                                .status(200)
                                .header("content-type", "text/plain")
                                .body(http_body_util::Full::new(bytes::Bytes::from_static(
                                    b"tls-pong",
                                )))
                                .unwrap();
                            Ok::<_, std::convert::Infallible>(response)
                        },
                    );
                    let _ = hyper::server::conn::http2::Builder::new(
                        hyper_util::rt::TokioExecutor::new(),
                    )
                    .serve_connection(hyper_util::rt::TokioIo::new(tls), service)
                    .await;
                });
            }
        });
        (addr, accepts, handle)
    }

    #[cfg(all(feature = "http2", feature = "rustls-tls"))]
    #[tokio::test]
    async fn r5_1_https_alpn_h2_normal_and_delayed_response() {
        let (addr, accepts, server) = spawn_tls_h2_origin().await;
        let client = AsyncClient::builder()
            .http_version(HttpVersionPreference::Auto)
            .tls_ca_cert_der(&include_bytes!("fixtures/ca.der")[..])
            .connect_timeout(Duration::from_millis(150))
            .timeout(Duration::from_secs(1))
            .build()
            .unwrap();
        let resp = client
            .get(format!("https://127.0.0.1:{}/fast", addr.port()))
            .send()
            .await
            .expect("HTTPS + ALPN h2 normal request");
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(resp.text().await.unwrap(), "tls-pong");

        let started = Instant::now();
        let resp = client
            .get(format!("https://127.0.0.1:{}/slow", addr.port()))
            .send()
            .await
            .expect("delayed response over ALPN h2 must not hit connect_timeout");
        assert_eq!(resp.text().await.unwrap(), "tls-pong");
        let elapsed = started.elapsed();
        assert!(
            elapsed >= Duration::from_millis(250) && elapsed < Duration::from_millis(900),
            "unexpected elapsed {elapsed:?}"
        );
        assert_eq!(
            accepts.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "the two HTTPS/2 requests must reuse one connection"
        );
        server.abort();
    }

    async fn expect_cancel_pending<F: std::future::Future>(
        fut: F,
        ready: &mut tokio::sync::mpsc::UnboundedReceiver<()>,
    ) {
        let mut fut = Box::pin(fut);
        tokio::time::timeout(Duration::from_secs(2), async {
            tokio::select! {
                _ = ready.recv() => {}
                _ = &mut fut => panic!("request completed before cancellation"),
            }
        })
        .await
        .expect("server never reached the expected pending state");
        drop(fut);
    }

    async fn expect_server_closed(closed: &mut tokio::sync::mpsc::UnboundedReceiver<()>) {
        tokio::time::timeout(Duration::from_secs(1), closed.recv())
            .await
            .expect("server did not observe socket close after cancellation")
            .expect("server close signal channel ended");
    }

    async fn wait_for_eof<S: tokio::io::AsyncRead + Unpin>(stream: &mut S) {
        let mut tmp = [0u8; 1024];
        loop {
            match stream.read(&mut tmp).await {
                Ok(0) | Err(_) => return,
                Ok(_) => {}
            }
        }
    }

    #[cfg(feature = "http2")]
    async fn spawn_h2_wait_origin(
        stall_connections: usize,
        wait_for_headers: bool,
    ) -> (
        std::net::SocketAddr,
        tokio::sync::mpsc::UnboundedReceiver<()>,
        tokio::sync::mpsc::UnboundedReceiver<()>,
        Arc<std::sync::atomic::AtomicUsize>,
        JoinHandle<()>,
    ) {
        use std::sync::atomic::{AtomicUsize, Ordering};
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (ready_tx, ready_rx) = tokio::sync::mpsc::unbounded_channel();
        let (closed_tx, closed_rx) = tokio::sync::mpsc::unbounded_channel();
        let accepts = Arc::new(AtomicUsize::new(0));
        let counter = accepts.clone();
        let server = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let index = counter.fetch_add(1, Ordering::SeqCst);
                let ready_tx = ready_tx.clone();
                let closed_tx = closed_tx.clone();
                tokio::spawn(async move {
                    let mut received = Vec::new();
                    let mut tmp = [0u8; 1024];
                    // Wait for the client's HTTP/2 preface so the connection is
                    // definitely past TLS/connect and in the manual path.
                    loop {
                        match stream.read(&mut tmp).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => received.extend_from_slice(&tmp[..n]),
                        }
                        if received.windows(4).any(|w| w == b"PRI ") {
                            break;
                        }
                    }
                    if index < stall_connections {
                        if wait_for_headers {
                            if stream
                                .write_all(&[0, 0, 0, 4, 0, 0, 0, 0, 0])
                                .await
                                .is_err()
                            {
                                return;
                            }
                            if stream.flush().await.is_err() {
                                return;
                            }
                            while !client_sent_h2_headers(&received) {
                                match stream.read(&mut tmp).await {
                                    Ok(0) | Err(_) => return,
                                    Ok(n) => received.extend_from_slice(&tmp[..n]),
                                }
                            }
                        } else {
                            // Incomplete SETTINGS header: connection is not ready.
                            if stream.write_all(&[0, 0]).await.is_err() {
                                return;
                            }
                            if stream.flush().await.is_err() {
                                return;
                            }
                        }
                        let _ = ready_tx.send(());
                        wait_for_eof(&mut stream).await;
                        let _ = closed_tx.send(());
                        return;
                    }

                    // Subsequent connections answer one normal request: an
                    // empty SETTINGS frame, then :status 200 with body "ok"
                    // once the client's request HEADERS arrive.
                    if stream
                        .write_all(&[0, 0, 0, 4, 0, 0, 0, 0, 0])
                        .await
                        .is_err()
                    {
                        return;
                    }
                    if stream.flush().await.is_err() {
                        return;
                    }
                    while !client_sent_h2_headers(&received) {
                        match stream.read(&mut tmp).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => received.extend_from_slice(&tmp[..n]),
                        }
                    }
                    let response: &[u8] = &[
                        0, 0, 0, 4, 1, 0, 0, 0, 0, // SETTINGS ACK
                        0, 0, 1, 1, 4, 0, 0, 0, 1, 0x88, // HEADERS END_HEADERS stream 1
                        0, 0, 2, 0, 1, 0, 0, 0, 1, b'o', b'k', // DATA END_STREAM
                    ];
                    let _ = stream.write_all(response).await;
                    let _ = stream.flush().await;
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    let _ = stream.shutdown().await;
                });
            }
        });
        (addr, ready_rx, closed_rx, accepts, server)
    }

    #[cfg(feature = "http2")]
    #[tokio::test]
    async fn r6_1_cancelled_send_closes_h2_connections_without_pool_residue() {
        // Cancel while waiting for the initial SETTINGS frame (readiness).
        let (addr, mut ready, mut closed, accepts, server) = spawn_h2_wait_origin(3, false).await;
        let client = h2_prior_client(Some(Duration::from_secs(2)), None);
        for i in 0..3 {
            expect_cancel_pending(
                client
                    .get(format!("http://{}/cancel-ready-{i}", addr))
                    .send(),
                &mut ready,
            )
            .await;
            expect_server_closed(&mut closed).await;
        }
        assert_eq!(
            accepts.load(std::sync::atomic::Ordering::SeqCst),
            3,
            "cancelled connections must not be pooled and reused"
        );
        // A normal request on the same client after three cancelled connects
        // must open one fresh connection rather than taking a stale pooled
        // sender or reusing a cancelled connection.
        let response = client
            .get(format!("http://{}/after-cancelled-readiness", addr))
            .send()
            .await
            .expect("normal request after cancelled connections must succeed");
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.text().await.expect("response body"), "ok");
        assert_eq!(
            accepts.load(std::sync::atomic::Ordering::SeqCst),
            4,
            "normal request must establish exactly one fresh connection"
        );
        server.abort();

        // Cancel while waiting for response headers after the connection was
        // established (complete server SETTINGS, client HEADERS sent).
        let (addr, mut ready, mut closed, accepts, server) = spawn_h2_wait_origin(1, true).await;
        let client = h2_prior_client(Some(Duration::from_secs(2)), None);
        expect_cancel_pending(
            client.get(format!("http://{}/cancel-headers", addr)).send(),
            &mut ready,
        )
        .await;
        expect_server_closed(&mut closed).await;
        assert_eq!(accepts.load(std::sync::atomic::Ordering::SeqCst), 1);
        let response = client
            .get(format!("http://{}/after-cancelled-headers", addr))
            .send()
            .await
            .expect("normal request after cancelled response wait must succeed");
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.text().await.expect("response body"), "ok");
        assert_eq!(
            accepts.load(std::sync::atomic::Ordering::SeqCst),
            2,
            "normal request must establish exactly one fresh connection"
        );
        server.abort();
    }

    #[cfg(all(feature = "http2", feature = "rustls-tls"))]
    async fn spawn_tls_h2_wait_origin() -> (
        std::net::SocketAddr,
        tokio::sync::mpsc::UnboundedReceiver<()>,
        tokio::sync::mpsc::UnboundedReceiver<()>,
        JoinHandle<()>,
    ) {
        let cert =
            rustls::pki_types::CertificateDer::from(&include_bytes!("fixtures/cert.der")[..]);
        let key = rustls::pki_types::PrivateKeyDer::Pkcs8(
            rustls::pki_types::PrivatePkcs8KeyDer::from(&include_bytes!("fixtures/key.der")[..]),
        );
        let mut config = rustls::ServerConfig::builder_with_provider(Arc::new(
            rustls::crypto::ring::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![cert], key)
        .unwrap();
        config.alpn_protocols = vec![b"h2".to_vec()];
        let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(config));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (ready_tx, ready_rx) = tokio::sync::mpsc::unbounded_channel();
        let (closed_tx, closed_rx) = tokio::sync::mpsc::unbounded_channel();
        let server = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let acceptor = acceptor.clone();
                let ready_tx = ready_tx.clone();
                let closed_tx = closed_tx.clone();
                tokio::spawn(async move {
                    let Ok(mut tls) = acceptor.accept(stream).await else {
                        return;
                    };
                    if tls.get_ref().1.alpn_protocol() != Some(b"h2".as_slice()) {
                        return;
                    }
                    let mut tmp = [0u8; 1024];
                    match tls.read(&mut tmp).await {
                        Ok(0) | Err(_) => return,
                        Ok(_) => {}
                    }
                    if tls.write_all(&[0, 0]).await.is_err() {
                        return;
                    }
                    let _ = tls.flush().await;
                    let _ = ready_tx.send(());
                    wait_for_eof(&mut tls).await;
                    let _ = closed_tx.send(());
                });
            }
        });
        (addr, ready_rx, closed_rx, server)
    }

    #[cfg(all(feature = "http2", feature = "rustls-tls"))]
    #[tokio::test]
    async fn r6_1_cancelled_send_closes_tls_h2_connection() {
        let (addr, mut ready, mut closed, server) = spawn_tls_h2_wait_origin().await;
        let client = AsyncClient::builder()
            .http_version(HttpVersionPreference::Http2PriorKnowledge)
            .tls_ca_cert_der(&include_bytes!("fixtures/ca.der")[..])
            .connect_timeout(Duration::from_secs(2))
            .build()
            .unwrap();
        expect_cancel_pending(
            client
                .get(format!("https://127.0.0.1:{}/cancel-tls", addr.port()))
                .send(),
            &mut ready,
        )
        .await;
        expect_server_closed(&mut closed).await;
        server.abort();
    }

    async fn spawn_h1_wait_origin() -> (
        std::net::SocketAddr,
        tokio::sync::mpsc::UnboundedReceiver<()>,
        tokio::sync::mpsc::UnboundedReceiver<()>,
        JoinHandle<()>,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let (ready_tx, ready_rx) = tokio::sync::mpsc::unbounded_channel();
        let (closed_tx, closed_rx) = tokio::sync::mpsc::unbounded_channel();
        let server = tokio::spawn(async move {
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    break;
                };
                let ready_tx = ready_tx.clone();
                let closed_tx = closed_tx.clone();
                tokio::spawn(async move {
                    let _head = read_head(&mut stream).await;
                    let _ = ready_tx.send(());
                    wait_for_eof(&mut stream).await;
                    let _ = closed_tx.send(());
                });
            }
        });
        (addr, ready_rx, closed_rx, server)
    }

    #[tokio::test]
    async fn r6_1_cancelled_send_closes_h1_connection() {
        let (addr, mut ready, mut closed, server) = spawn_h1_wait_origin().await;
        let client = AsyncClient::builder()
            .connect_timeout(Duration::from_secs(2))
            .build()
            .unwrap();
        expect_cancel_pending(
            client.get(format!("http://{}/cancel-h1", addr)).send(),
            &mut ready,
        )
        .await;
        expect_server_closed(&mut closed).await;
        server.abort();
    }

    #[cfg(feature = "proxy")]
    #[tokio::test]
    async fn r6_1_cancelled_send_closes_proxy_connection() {
        let (proxy_addr, mut ready, mut closed, server) = spawn_h1_wait_origin().await;
        let proxy = vidalia::ProxyConfig::new(format!("http://{proxy_addr}")).unwrap();
        let client = AsyncClient::builder()
            .proxy(proxy)
            .connect_timeout(Duration::from_secs(2))
            .build()
            .unwrap();
        expect_cancel_pending(
            client.get("http://cancelled-target.invalid/r6").send(),
            &mut ready,
        )
        .await;
        expect_server_closed(&mut closed).await;
        server.abort();
    }
}

#[cfg(feature = "decompress")]
mod decompress_tests {
    use std::sync::Arc;
    use std::time::Duration;

    use bytes::Bytes;
    use futures_util::stream;
    use http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, Uri, Version};
    use vidalia::core::error::{Error, TimeoutPhase};
    use vidalia::core::options::Options;
    use vidalia::core::request::Request;
    use vidalia::core::response::Response;
    use vidalia::core::stack::{handler_fn, Stack};
    use vidalia::middleware::Decompress;
    use vidalia::Body;

    const DEFLATE_PAYLOAD: &[u8] = b"deflate zlib payload";
    const ZLIB_BYTES: &[u8] = &[
        120, 156, 75, 73, 77, 203, 73, 44, 73, 85, 168, 202, 201, 76, 82, 40, 72, 172, 204, 201,
        79, 76, 1, 0, 80, 123, 7, 177,
    ];
    const RAW_DEFLATE_BYTES: &[u8] = &[
        75, 73, 77, 203, 73, 44, 73, 85, 168, 202, 201, 76, 82, 40, 72, 172, 204, 201, 79, 76, 1, 0,
    ];
    const GZIP_BYTES: &[u8] = &[
        31, 139, 8, 0, 0, 0, 0, 0, 2, 255, 75, 73, 77, 203, 73, 44, 73, 85, 168, 202, 201, 76, 82,
        40, 72, 172, 204, 201, 79, 76, 1, 0, 98, 233, 155, 121, 20, 0, 0, 0,
    ];

    fn encoded_response(
        status: StatusCode,
        encoding: &'static str,
        bytes: &'static [u8],
    ) -> (StatusCode, HeaderMap, Option<&'static [u8]>) {
        let mut headers = HeaderMap::new();
        headers.insert(
            HeaderName::from_static("content-encoding"),
            HeaderValue::from_static(encoding),
        );
        headers.insert(
            HeaderName::from_static("content-length"),
            HeaderValue::from_str(&bytes.len().to_string()).unwrap(),
        );
        let body = if bytes.is_empty() { None } else { Some(bytes) };
        (status, headers, body)
    }

    async fn run_decompress(
        status: StatusCode,
        headers: HeaderMap,
        bytes: Option<&'static [u8]>,
    ) -> vidalia::Result<Response> {
        let headers = Arc::new(headers);
        let handler = handler_fn(move |_req, _opts| {
            let headers = (*headers).clone();
            async move {
                let body = match bytes {
                    Some(bytes) => Body::from_bytes(Bytes::from_static(bytes)),
                    None => Body::Empty,
                };
                Ok(Response::from_parts(
                    status,
                    headers,
                    body,
                    http::Extensions::new(),
                    Version::HTTP_11,
                ))
            }
        });
        let stack = Stack::new(vec![Arc::new(Decompress)], Arc::new(handler));
        let req = Request::new(Method::GET, Uri::from_static("http://test.invalid/"));
        stack.execute(req, Options::default()).await
    }

    #[tokio::test]
    async fn h2_deflate_decodes_zlib_wrapper() {
        let resp = run_decompress(
            StatusCode::OK,
            encoded_response(StatusCode::OK, "deflate", ZLIB_BYTES).1,
            Some(ZLIB_BYTES),
        )
        .await
        .unwrap();
        assert_eq!(resp.bytes().await.unwrap(), DEFLATE_PAYLOAD);
    }

    #[tokio::test]
    async fn h2_deflate_still_decodes_raw_deflate() {
        let resp = run_decompress(
            StatusCode::OK,
            encoded_response(StatusCode::OK, "deflate", RAW_DEFLATE_BYTES).1,
            Some(RAW_DEFLATE_BYTES),
        )
        .await
        .unwrap();
        assert_eq!(resp.bytes().await.unwrap(), DEFLATE_PAYLOAD);
    }

    #[tokio::test]
    async fn m1_empty_bodies_skip_decoder() {
        for status in [StatusCode::NO_CONTENT, StatusCode::NOT_MODIFIED] {
            let (status, headers, body) = encoded_response(status, "gzip", &[]);
            let resp = run_decompress(status, headers, body).await.unwrap();
            if status == StatusCode::NOT_MODIFIED {
                // 304 headers carry cached representation metadata.
                assert_eq!(
                    resp.headers()
                        .get("content-encoding")
                        .and_then(|v| v.to_str().ok()),
                    Some("gzip")
                );
                assert!(resp.headers().contains_key("content-length"));
            } else {
                assert!(!resp.headers().contains_key("content-encoding"));
                assert!(!resp.headers().contains_key("content-length"));
            }
            assert_eq!(resp.bytes().await.unwrap(), Bytes::new());
        }
        // HEAD response with Content-Encoding: gzip and no body: headers
        // describe the GET representation and must be preserved.
        let (status, headers, body) = encoded_response(StatusCode::OK, "gzip", &[]);
        let _ = body;
        let headers = Arc::new(headers);
        let handler = handler_fn(move |_req, _opts| {
            let headers = (*headers).clone();
            async move {
                Ok(Response::from_parts(
                    status,
                    headers,
                    Body::Empty,
                    http::Extensions::new(),
                    Version::HTTP_11,
                ))
            }
        });
        let stack = Stack::new(vec![Arc::new(Decompress)], Arc::new(handler));
        let req = Request::new(Method::HEAD, Uri::from_static("http://test.invalid/"));
        let resp = stack.execute(req, Options::default()).await.unwrap();
        assert_eq!(
            resp.headers()
                .get("content-encoding")
                .and_then(|v| v.to_str().ok()),
            Some("gzip")
        );
        assert!(resp.headers().contains_key("content-length"));
        assert_eq!(resp.bytes().await.unwrap(), Bytes::new());
    }

    #[tokio::test]
    async fn m2_decoder_propagates_timeout_error_variant() {
        let handler = handler_fn(|_req, _opts| async move {
            let first = Bytes::from_static(&GZIP_BYTES[..24]);
            let err = Error::Timeout(vidalia::TimeoutError::new(
                TimeoutPhase::Body,
                Some(Duration::from_millis(5)),
            ));
            let body_stream = stream::iter(vec![Ok(first), Err(err)]);
            let mut resp = Response::new(StatusCode::OK, Body::from_stream(body_stream));
            resp.headers_mut().insert(
                HeaderName::from_static("content-encoding"),
                HeaderValue::from_static("gzip"),
            );
            Ok(resp)
        });
        let stack = Stack::new(vec![Arc::new(Decompress)], Arc::new(handler));
        let req = Request::new(Method::GET, Uri::from_static("http://test.invalid/"));
        let resp = stack.execute(req, Options::default()).await.unwrap();
        let err = resp.bytes().await.expect_err("body error must surface");
        assert!(err.is_timeout(), "expected timeout, got {err:?} ({err})");
        let timeout = err
            .downcast_ref::<vidalia::TimeoutError>()
            .expect("original TimeoutError must remain downcastable");
        assert_eq!(timeout.phase(), TimeoutPhase::Body);
    }
}

#[cfg(feature = "cookies")]
mod cookie_tests {
    use std::sync::Arc;

    use url::Url;
    use vidalia::middleware::CookieStore;
    use vidalia::middleware::MemoryCookieStore;

    #[test]
    fn m7_secure_cookie_from_http_is_ignored_without_overwriting() {
        let store = MemoryCookieStore::new();
        let http_url = Url::parse("http://example.test/path").unwrap();
        store.store_cookies(&http_url, &["sid=original; Path=/".to_string()]);
        store.store_cookies(&http_url, &["sid=injected; Path=/; Secure".to_string()]);
        assert_eq!(store.cookies_for_url(&http_url), vec!["sid=original"]);
        assert_eq!(store.len(), 1);

        let https_url = Url::parse("https://example.test/path").unwrap();
        assert_eq!(store.cookies_for_url(&https_url), vec!["sid=original"]);
    }

    #[test]
    fn m7_secure_cookie_in_a_different_name_from_http_is_not_stored() {
        let store = MemoryCookieStore::new();
        let http_url = Url::parse("http://example.test/").unwrap();
        store.store_cookies(&http_url, &["new=value; Secure".to_string()]);
        assert!(store.is_empty());
        let https_url = Url::parse("https://example.test/").unwrap();
        assert!(store.cookies_for_url(&https_url).is_empty());
    }

    #[test]
    fn l5_single_label_domain_is_rejected() {
        let store = Arc::new(MemoryCookieStore::new());
        let url = Url::parse("http://sub.example.test/").unwrap();
        store.store_cookies(&url, &["bad=1; Domain=test".to_string()]);
        assert!(store.is_empty());
        store.store_cookies(&url, &["good=1; Domain=example.test".to_string()]);
        assert_eq!(store.cookies_for_url(&url), vec!["good=1"]);
    }
}

#[cfg(feature = "blocking")]
mod blocking_tests {
    use std::sync::Arc;
    use std::time::Duration;

    use bytes::Bytes;
    use futures_util::stream;
    use http::StatusCode;
    use vidalia::core::body::Body;
    use vidalia::core::error::{Error as CoreError, TimeoutPhase};
    use vidalia::core::response::Response as CoreResponse;
    use vidalia::core::stack::handler_fn;
    use vidalia::{Client, Error, TimeoutError};

    fn blocking_client_with(handler: impl vidalia::middleware::Handler) -> Client {
        Client::builder()
            .base_uri("http://example.test/")
            .unwrap()
            .handler(handler)
            .build()
            .unwrap()
    }

    #[test]
    fn m9_response_keeps_runtime_alive_after_client_drop() {
        let handler = handler_fn(|_req, _opts| async {
            Ok(CoreResponse::new(StatusCode::OK, "still alive"))
        });
        let client = blocking_client_with(handler);
        let resp = client.get("/data").send().expect("response");
        drop(client);
        assert_eq!(resp.text().expect("text after client drop"), "still alive");

        let handler = handler_fn(|_req, _opts| async {
            Ok(CoreResponse::new(StatusCode::OK, "reader alive"))
        });
        let client = blocking_client_with(handler);
        let resp = client.get("/reader").send().expect("response");
        drop(client);
        let mut reader = resp.into_reader();
        let mut text = String::new();
        std::io::Read::read_to_string(&mut reader, &mut text).unwrap();
        assert_eq!(text, "reader alive");
    }

    #[test]
    fn m10_blocking_error_walks_source_chain() {
        let timeout = TimeoutError::new(TimeoutPhase::ResponseHead, Some(Duration::from_millis(3)));
        let wrapped = Error::Other(Box::new(timeout));
        assert!(wrapped.is_timeout());
        assert!(wrapped.is::<TimeoutError>());
        assert!(wrapped.downcast_ref::<TimeoutError>().is_some());
        assert!(wrapped.source_as::<TimeoutError>().is_some());
        assert_eq!(
            wrapped.downcast_ref::<TimeoutError>().unwrap().phase(),
            TimeoutPhase::ResponseHead
        );

        #[derive(Debug)]
        struct Wrapper(TimeoutError);
        impl std::fmt::Display for Wrapper {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                write!(f, "wrapper: {}", self.0)
            }
        }
        impl std::error::Error for Wrapper {
            fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
                Some(&self.0)
            }
        }
        let nested = Error::custom(Wrapper(TimeoutError::new(
            TimeoutPhase::Body,
            Some(Duration::from_millis(7)),
        )));
        assert!(nested.is_timeout());
        assert!(nested.is::<TimeoutError>());
        let found = nested
            .downcast_ref::<TimeoutError>()
            .expect("nested timeout");
        assert_eq!(found.phase(), TimeoutPhase::Body);
        assert!(!nested.is_connect());
    }

    #[test]
    fn l1_failed_body_read_is_cached_and_returned_repeatedly() {
        let handler = handler_fn(|_req, _opts| async {
            let err = CoreError::Timeout(TimeoutError::new(
                TimeoutPhase::Body,
                Some(Duration::from_millis(11)),
            ));
            let body = Body::from_stream(stream::iter(vec![
                Ok(Bytes::from_static(b"part")),
                Err(err),
            ]));
            let mut resp = CoreResponse::new(StatusCode::OK, body);
            resp.headers_mut().insert(
                http::header::CONTENT_LENGTH,
                http::HeaderValue::from_static("100"),
            );
            Ok(resp)
        });
        let client = blocking_client_with(handler);
        let resp = Arc::new(client.get("/broken").send().expect("response"));
        let first = resp.bytes().expect_err("first read fails");
        assert!(first.is_timeout(), "first error: {first}");
        assert!(first.is::<TimeoutError>());

        let second = resp.bytes().expect_err("repeat read must keep failing");
        assert!(second.is_timeout(), "second error: {second}");
        assert!(second.is::<TimeoutError>());

        let handles: Vec<_> = (0..2)
            .map(|_| {
                let resp = resp.clone();
                std::thread::spawn(move || {
                    let err = resp.bytes().expect_err("concurrent read must fail");
                    assert!(err.is::<TimeoutError>(), "concurrent error: {err}");
                })
            })
            .collect();
        for handle in handles {
            handle.join().unwrap();
        }
    }

    #[test]
    fn r10_cached_failure_preserves_source_and_failed_body_is_replayed() {
        #[derive(Debug)]
        struct RootCause;
        impl std::fmt::Display for RootCause {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("root-cause")
            }
        }
        impl std::error::Error for RootCause {}

        fn failing_client() -> Client {
            let handler = handler_fn(|_req, _opts| async {
                let err = CoreError::Other(Box::new(RootCause));
                let body = Body::from_stream(stream::once(async move { Err(err) }));
                Ok::<_, CoreError>(CoreResponse::new(StatusCode::OK, body))
            });
            blocking_client_with(handler)
        }

        let client = failing_client();
        let resp = client.get("/broken").send().expect("response");
        let first = resp.bytes().expect_err("first read fails");
        assert_eq!(
            std::error::Error::source(&first)
                .map(|s| s.to_string())
                .as_deref(),
            Some("root-cause"),
            "first failure lost source: {first}"
        );
        assert!(first.is::<RootCause>(), "first lost typed source: {first}");
        assert!(first.downcast_ref::<RootCause>().is_some());
        let second = resp.bytes().expect_err("second read fails");
        assert_eq!(
            std::error::Error::source(&second)
                .map(|s| s.to_string())
                .as_deref(),
            Some("root-cause"),
            "cached failure lost source: {second}"
        );
        assert!(
            second.is::<RootCause>(),
            "cached failure lost typed source: {second}"
        );
        assert!(
            second.downcast_ref::<RootCause>().is_some(),
            "cached failure downcast_ref::<RootCause> failed: {second}"
        );
        assert!(second.source_as::<RootCause>().is_some());

        let mut reader = resp.into_reader();
        let mut buf = [0u8; 8];
        let io_err = std::io::Read::read(&mut reader, &mut buf)
            .expect_err("reader must replay the failure, not EOF");
        assert!(
            io_err.to_string().contains("root-cause"),
            "reader error was: {io_err}"
        );

        let client = failing_client();
        let resp = client.get("/broken-body").send().expect("response");
        let _ = resp.bytes().expect_err("read fails");
        let body = resp.into_body();
        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let err = rt
            .block_on(body.collect())
            .expect_err("into_body must yield the cached error, not an empty body");
        assert!(
            format!("{err}").contains("root-cause"),
            "body error was: {err}"
        );
    }

    #[test]
    fn r16_repeated_cached_failure_preserves_nested_typed_sources() {
        #[derive(Debug)]
        struct RootCause;
        impl std::fmt::Display for RootCause {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("typed-root-cause")
            }
        }
        impl std::error::Error for RootCause {}

        #[derive(Debug)]
        struct Wrapper(TimeoutError);
        impl std::fmt::Display for Wrapper {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                write!(f, "wrapper: {}", self.0)
            }
        }
        impl std::error::Error for Wrapper {
            fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
                Some(&self.0)
            }
        }

        fn nested_client() -> Client {
            let handler = handler_fn(|req, _opts| async move {
                let path = req.uri().path().to_string();
                let body = if path == "/timeout" {
                    let err = CoreError::Timeout(TimeoutError::with_source(
                        TimeoutPhase::Body,
                        Some(Duration::from_millis(9)),
                        RootCause,
                    ));
                    Body::from_stream(stream::once(async move { Err(err) }))
                } else {
                    let err = CoreError::Other(Box::new(Wrapper(TimeoutError::new(
                        TimeoutPhase::Body,
                        Some(Duration::from_millis(9)),
                    ))));
                    Body::from_stream(stream::once(async move { Err(err) }))
                };
                Ok::<_, CoreError>(CoreResponse::new(StatusCode::OK, body))
            });
            blocking_client_with(handler)
        }

        let client = nested_client();
        for path in ["/timeout", "/wrapper"] {
            let resp = client.get(path).send().expect("response");
            let first = resp.bytes().expect_err("first read fails");
            let second = resp.bytes().expect_err("second read fails");
            for (label, err) in [("first", &first), ("cached", &second)] {
                assert!(err.is_timeout(), "{label} not timeout: {err}");
                assert!(
                    err.is::<TimeoutError>(),
                    "{label} lost TimeoutError type: {err}"
                );
                let timeout = err
                    .downcast_ref::<TimeoutError>()
                    .unwrap_or_else(|| panic!("{label} TimeoutError downcast failed: {err}"));
                assert_eq!(timeout.phase(), TimeoutPhase::Body);
                assert_eq!(err.is::<RootCause>(), path == "/timeout");
                assert_eq!(
                    err.downcast_ref::<RootCause>().is_some(),
                    path == "/timeout"
                );
            }
        }
    }

    #[test]
    fn low1_standard_source_chains_and_reader_errors_keep_typed_sources() {
        use std::error::Error as StdError;

        #[derive(Debug)]
        struct RootCause;
        impl std::fmt::Display for RootCause {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("std-root-cause")
            }
        }
        impl StdError for RootCause {}

        #[derive(Debug)]
        struct Wrapper(TimeoutError);
        impl std::fmt::Display for Wrapper {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                write!(f, "std-wrapper: {}", self.0)
            }
        }
        impl StdError for Wrapper {
            fn source(&self) -> Option<&(dyn StdError + 'static)> {
                Some(&self.0)
            }
        }

        fn chain_has<E: StdError + 'static>(error: &(dyn StdError + 'static)) -> bool {
            let mut current = Some(error);
            while let Some(node) = current {
                if node.downcast_ref::<E>().is_some() {
                    return true;
                }
                current = node.source();
            }
            false
        }

        fn client_for_path() -> Client {
            let handler = handler_fn(|req, _opts| async move {
                let path = req.uri().path().to_string();
                let err = match path.as_str() {
                    "/timeout" => CoreError::Timeout(TimeoutError::with_source(
                        TimeoutPhase::Body,
                        Some(Duration::from_millis(13)),
                        RootCause,
                    )),
                    "/wrapper" => CoreError::Other(Box::new(Wrapper(TimeoutError::new(
                        TimeoutPhase::Body,
                        Some(Duration::from_millis(13)),
                    )))),
                    _ => CoreError::Other(Box::new(RootCause)),
                };
                let body = Body::from_stream(stream::once(async move { Err(err) }));
                Ok::<_, CoreError>(CoreResponse::new(StatusCode::OK, body))
            });
            blocking_client_with(handler)
        }

        fn assert_chain<E: StdError + 'static>(
            error: &(dyn StdError + 'static),
            expected_type: &str,
            class: &str,
        ) {
            assert!(
                chain_has::<E>(error),
                "{class} standard source chain lacks {expected_type}: {error}"
            );
        }

        let rt = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();

        for path in ["/timeout", "/wrapper", "/other"] {
            let client = client_for_path();

            // Direct and cached blocking failures: standard Error::source() chain.
            let resp = client.get(path).send().expect("response");
            let first = resp.bytes().expect_err("first read fails");
            let cached = resp.bytes().expect_err("cached read fails");
            for (label, err) in [("first", &first), ("cached", &cached)] {
                let std_err: &(dyn StdError + 'static) = err;
                match path {
                    "/timeout" => {
                        assert_chain::<TimeoutError>(std_err, "TimeoutError", label);
                        assert_chain::<RootCause>(std_err, "RootCause", label);
                    }
                    "/wrapper" => {
                        assert_chain::<Wrapper>(std_err, "Wrapper", label);
                        assert_chain::<TimeoutError>(std_err, "TimeoutError", label);
                    }
                    _ => assert_chain::<RootCause>(std_err, "RootCause", label),
                }
            }

            // Cached failure replayed through into_body: standard source chain.
            let body_err = rt
                .block_on(
                    client
                        .get(path)
                        .send()
                        .expect("response")
                        .into_body()
                        .collect(),
                )
                .expect_err("cached into_body error");
            let std_body: &(dyn StdError + 'static) = &body_err;
            match path {
                "/timeout" => {
                    assert_chain::<TimeoutError>(std_body, "TimeoutError", "cached-body");
                    assert_chain::<RootCause>(std_body, "RootCause", "cached-body");
                }
                "/wrapper" => {
                    assert_chain::<Wrapper>(std_body, "Wrapper", "cached-body");
                    assert_chain::<TimeoutError>(std_body, "TimeoutError", "cached-body");
                }
                _ => assert_chain::<RootCause>(std_body, "RootCause", "cached-body"),
            }

            // SyncBodyReader::read preserves io::Error kind, source and nested types, both on
            // a direct read and after a failed bytes() read has populated the cache.
            for cached_first in [false, true] {
                let resp = client.get(path).send().expect("response");
                if cached_first {
                    let _ = resp.bytes().expect_err("prime failure cache");
                }
                let mut reader = resp.into_reader();
                let io_err = std::io::Read::read(&mut reader, &mut [0u8; 8])
                    .expect_err("reader must yield the body error");
                let label = if cached_first {
                    "cached-reader"
                } else {
                    "direct-reader"
                };
                let std_io: &(dyn StdError + 'static) = &io_err;
                match path {
                    "/timeout" => {
                        assert_eq!(io_err.kind(), std::io::ErrorKind::TimedOut, "{label}");
                        assert!(
                            std_io
                                .source()
                                .and_then(|s| s.downcast_ref::<TimeoutError>())
                                .is_some(),
                            "{label} io source is not TimeoutError: {io_err}"
                        );
                        assert_chain::<TimeoutError>(std_io, "TimeoutError", label);
                        assert_chain::<RootCause>(std_io, "RootCause", label);
                    }
                    "/wrapper" => {
                        assert_eq!(io_err.kind(), std::io::ErrorKind::TimedOut, "{label}");
                        assert_chain::<Wrapper>(std_io, "Wrapper", label);
                        assert_chain::<TimeoutError>(std_io, "TimeoutError", label);
                    }
                    _ => {
                        assert_eq!(io_err.kind(), std::io::ErrorKind::Other, "{label}");
                        assert_chain::<RootCause>(std_io, "RootCause", label);
                    }
                }
            }
        }
    }

    #[test]
    fn r5_2_standard_source_chain_has_no_duplicate_shared_source_nodes() {
        #[derive(Debug)]
        struct RootCause;
        impl std::fmt::Display for RootCause {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("r5-root-cause")
            }
        }
        impl std::error::Error for RootCause {}

        #[derive(Debug)]
        struct Wrapper(TimeoutError);
        impl std::fmt::Display for Wrapper {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                write!(f, "r5-wrapper: {}", self.0)
            }
        }
        impl std::error::Error for Wrapper {
            fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
                Some(&self.0)
            }
        }

        fn client_for_path() -> Client {
            let handler = handler_fn(|req, _opts| async move {
                let err = match req.uri().path() {
                    "/timeout" => CoreError::Timeout(TimeoutError::with_source(
                        TimeoutPhase::Body,
                        Some(Duration::from_millis(13)),
                        RootCause,
                    )),
                    "/wrapper" => CoreError::Other(Box::new(Wrapper(TimeoutError::new(
                        TimeoutPhase::Body,
                        Some(Duration::from_millis(13)),
                    )))),
                    _ => CoreError::Other(Box::new(RootCause)),
                };
                let body = Body::from_stream(stream::once(async move { Err(err) }));
                Ok::<_, CoreError>(CoreResponse::new(StatusCode::OK, body))
            });
            blocking_client_with(handler)
        }

        fn source_texts(error: &(dyn std::error::Error + 'static)) -> Vec<String> {
            // Start at the first source node: the facade Error is a transparent
            // enum wrapper whose Display delegates to that node.
            let mut texts = Vec::new();
            let mut current = error.source();
            let mut hops = 0usize;
            while let Some(node) = current {
                hops += 1;
                assert!(hops <= 16, "source chain cycle or excessive depth");
                texts.push(node.to_string());
                current = node.source();
            }
            texts
        }

        for path in ["/timeout", "/wrapper", "/other"] {
            let client = client_for_path();
            let resp = client.get(path).send().expect("response");
            let first = resp.bytes().expect_err("first read fails");
            let cached = resp.bytes().expect_err("cached read fails");
            for (label, err) in [("first", &first), ("cached", &cached)] {
                let texts = source_texts(err);
                assert!(!texts.is_empty(), "{label}/{path}: empty source chain");
                for pair in texts.windows(2) {
                    assert_ne!(
                        pair[0], pair[1],
                        "{label}/{path}: duplicate adjacent source text node: {texts:?}"
                    );
                }
                let expected = match path {
                    "/timeout" | "/wrapper" => "r5-root-cause",
                    _ => "r5-root-cause",
                };
                if path != "/wrapper" {
                    assert_eq!(
                        texts
                            .iter()
                            .filter(|text| text.as_str() == expected)
                            .count(),
                        1,
                        "{label}/{path}: unexpected root-cause count in {texts:?}"
                    );
                }
            }
        }
    }

    #[test]
    fn r5_2_http_status_reader_error_is_documented_degradation() {
        use std::error::Error as _;
        use vidalia::core::error::{BodyError, HttpStatusError};

        let handler = handler_fn(|_req, _opts| async {
            let status = HttpStatusError::new(
                CoreResponse::new(StatusCode::IM_A_TEAPOT, "teapot"),
                http::Method::GET,
                http::Uri::from_static("http://test.invalid/tea"),
            );
            let body =
                Body::from_stream(stream::once(
                    async move { Err(CoreError::HttpStatus(status)) },
                ));
            Ok::<_, CoreError>(CoreResponse::new(StatusCode::OK, body))
        });
        let client = blocking_client_with(handler);
        let resp = client.get("/tea").send().expect("response");
        let mut reader = resp.into_reader();
        let io_err = std::io::Read::read(&mut reader, &mut [0u8; 8])
            .expect_err("reader must return the body stream error");
        assert_eq!(io_err.kind(), std::io::ErrorKind::Other);
        assert!(
            io_err.to_string().contains("418"),
            "degraded HttpStatus message lost status: {io_err}"
        );
        // `HttpStatusError` owns a `Response` containing a non-Sync streaming
        // body, so it cannot be stored as `Box<dyn Error + Send + Sync>`.
        // `io_error_from_core` therefore degrades it to a `BodyError` message;
        // this assertion pins that documented contract.
        let source = io_err.source().expect("io error source");
        assert!(
            source.downcast_ref::<BodyError>().is_some(),
            "expected BodyError degradation, got {source}"
        );
        assert!(
            source.downcast_ref::<HttpStatusError>().is_none(),
            "HttpStatusError is not Send+Sync and cannot be kept as BoxError"
        );
        let mut saw_http_status_error = false;
        let mut current = Some(source);
        while let Some(node) = current {
            if node.downcast_ref::<HttpStatusError>().is_some() {
                saw_http_status_error = true;
            }
            current = node.source();
        }
        assert!(!saw_http_status_error);
    }

    #[test]
    fn r6_2_sourceless_typed_errors_do_not_gain_fake_snapshot_source() {
        use std::error::Error as _;
        use vidalia::core::error::{
            BodyError, BuilderError, ConnectError, DecodeError, InvalidRequest, ProxyError,
            TlsError, TooManyRedirects,
        };

        fn client_for_path() -> Client {
            let handler = handler_fn(|req, _opts| async move {
                let path = req.uri().path().trim_start_matches('/').to_string();
                let err = match path.as_str() {
                    "builder" => CoreError::Builder(BuilderError::new("r6-builder")),
                    "invalid" => CoreError::InvalidRequest(InvalidRequest::new("r6-invalid")),
                    "connect" => CoreError::Connect(ConnectError::new("r6-connect")),
                    "timeout" => CoreError::Timeout(TimeoutError::new(
                        TimeoutPhase::Body,
                        Some(Duration::from_millis(13)),
                    )),
                    "tls" => CoreError::Tls(TlsError::new("r6-tls")),
                    "proxy" => CoreError::Proxy(ProxyError::new("r6-proxy")),
                    "decode" => CoreError::Decode(DecodeError::new("r6-decode")),
                    "body" => CoreError::Body(BodyError::new("r6-body")),
                    "redirect" => CoreError::Redirect(TooManyRedirects::new(3)),
                    _ => CoreError::Body(BodyError::new("r6-other")),
                };
                let body = Body::from_stream(stream::once(async move { Err(err) }));
                Ok::<_, CoreError>(CoreResponse::new(StatusCode::OK, body))
            });
            blocking_client_with(handler)
        }

        fn assert_no_duplicate_or_fake_source(err: &Error, label: &str) {
            assert!(err.source().is_some(), "{label}: outer source missing");
            let mut texts = Vec::new();
            let mut current = err.source();
            let mut hops = 0usize;
            while let Some(node) = current {
                hops += 1;
                assert!(hops <= 8, "{label}: source chain too deep");
                texts.push(node.to_string());
                current = node.source();
            }
            assert_eq!(texts.len(), 1, "{label}: fake source node in {texts:?}");
            for pair in texts.windows(2) {
                assert_ne!(pair[0], pair[1], "{label}: duplicate adjacent source node");
            }
            let inner = err.source().unwrap();
            assert!(
                inner.source().is_none(),
                "{label}: typed inner gained source"
            );
        }

        for path in [
            "builder", "invalid", "connect", "timeout", "tls", "proxy", "decode", "body",
            "redirect",
        ] {
            let client = client_for_path();
            let resp = client.get(format!("/{path}")).send().expect("response");
            let first = resp.bytes().expect_err("first read fails");
            let cached = resp.bytes().expect_err("cached read fails");
            for (label, err) in [("first", &first), ("cached", &cached)] {
                let label = format!("{path}/{label}");
                assert_no_duplicate_or_fake_source(err, &label);
                match path {
                    "builder" => assert!(err.is::<BuilderError>(), "{label}: {err}"),
                    "invalid" => assert!(err.is::<InvalidRequest>(), "{label}: {err}"),
                    "connect" => assert!(err.is::<ConnectError>(), "{label}: {err}"),
                    "timeout" => assert!(err.is::<TimeoutError>(), "{label}: {err}"),
                    "tls" => assert!(err.is::<TlsError>(), "{label}: {err}"),
                    "proxy" => assert!(err.is::<ProxyError>(), "{label}: {err}"),
                    "decode" => assert!(err.is::<DecodeError>(), "{label}: {err}"),
                    "body" => assert!(err.is::<BodyError>(), "{label}: {err}"),
                    "redirect" => {
                        assert!(
                            err.is::<TooManyRedirects>() || err.is::<BodyError>(),
                            "{label}: {err}"
                        )
                    }
                    _ => unreachable!(),
                }
            }
        }
    }
}

#[cfg(feature = "retry")]
mod retry_tests {
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use bytes::Bytes;
    use http::{Method, StatusCode, Uri};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;
    use vidalia::core::body::Body;
    use vidalia::core::options::Options;
    use vidalia::core::request::Request;
    use vidalia::core::response::Response;
    use vidalia::core::stack::{handler_fn, Stack};
    use vidalia::middleware::{Retry, RetryCount};
    use vidalia::{AsyncClient, RetryPolicy};

    #[tokio::test]
    async fn l2_retry_count_zero_for_unreplayable_body_early_return() {
        let handler = handler_fn(|_req, _opts| async { Ok(Response::new(StatusCode::OK, "once")) });
        let stack = Stack::new(vec![Arc::new(Retry)], Arc::new(handler));
        let req = Request::new(Method::POST, Uri::from_static("http://test.invalid/upload"));
        let mut req = req;
        *req.body_mut() = Body::from_stream(futures_util::stream::iter(vec![Ok(
            Bytes::from_static(b"stream"),
        )]));
        let opts = Options::default().retry(
            RetryPolicy::exponential(3)
                .base_delay(Duration::ZERO)
                .jitter(false),
        );
        let resp = stack.execute(req, opts).await.unwrap();
        let count = resp
            .extensions()
            .get::<RetryCount>()
            .expect("RetryCount inserted");
        assert_eq!(count.count(), 0);
    }

    #[tokio::test]
    async fn l2_retry_after_is_capped_by_max_delay_and_body_drain_bounded() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut tmp = [0u8; 1024];
            let _ = stream.read(&mut tmp).await;
            let head = "HTTP/1.1 503 Service Unavailable\r\nRetry-After: 3600\r\nContent-Length: 10000000\r\nConnection: close\r\n\r\n";
            let _ = stream.write_all(head.as_bytes()).await;
            let chunk = vec![b'x'; 16 * 1024];
            for _ in 0..8 {
                if stream.write_all(&chunk).await.is_err() {
                    break;
                }
            }

            let Ok(Ok((mut second, _))) =
                tokio::time::timeout(Duration::from_secs(1), listener.accept()).await
            else {
                return;
            };
            let _ = second.read(&mut tmp).await;
            let _ = second
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok")
                .await;
        });

        let policy = RetryPolicy::exponential(1)
            .base_delay(Duration::from_millis(5))
            .max_delay(Duration::from_millis(30))
            .jitter(false)
            .honor_retry_after(true);
        let client = AsyncClient::builder().retry(policy).build().unwrap();
        let url = format!("http://127.0.0.1:{}/retry", addr.port());
        let started = Instant::now();
        let resp = tokio::time::timeout(Duration::from_secs(2), client.get(&url).send())
            .await
            .expect("retry must not sleep 3600s nor drain huge body")
            .expect("eventually succeeds");
        assert!(started.elapsed() < Duration::from_millis(700));
        assert_eq!(
            resp.extensions().get::<RetryCount>().map(RetryCount::count),
            Some(1)
        );
        assert_eq!(resp.text().await.unwrap(), "ok");
        server.abort();
    }
}
