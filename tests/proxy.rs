#![cfg(feature = "proxy")]

use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use http::StatusCode;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinHandle;

use vidalia::core::error::{Error, ProxyError, TimeoutPhase};
use vidalia::{AsyncClient, ProxyConfig};

/// Read an HTTP request head (up to the blank line) from `stream`.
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
) -> (SocketAddr, Arc<Mutex<Vec<String>>>, JoinHandle<()>) {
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

/// A minimal HTTP forward proxy that rewrites absolute-form request targets
/// to origin-form before forwarding to the target server.
async fn spawn_forward_proxy() -> (SocketAddr, Arc<Mutex<Vec<String>>>, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let records = Arc::new(Mutex::new(Vec::new()));
    let rec = records.clone();
    let handle = tokio::spawn(async move {
        loop {
            let Ok((mut client, _)) = listener.accept().await else {
                break;
            };
            let rec = rec.clone();
            tokio::spawn(async move {
                let head = read_head(&mut client).await;
                rec.lock().unwrap().push(head.clone());
                let first = head.lines().next().unwrap_or_default();
                let mut parts = first.split_whitespace();
                let method = parts.next().unwrap_or("GET");
                let target = parts.next().unwrap_or("");
                let version = parts.next().unwrap_or("HTTP/1.1");
                let Ok(url) = url::Url::parse(target) else {
                    let _ = client
                        .write_all(b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                        .await;
                    return;
                };
                let host = url.host_str().unwrap_or("127.0.0.1").to_string();
                let port = url.port_or_known_default().unwrap_or(80);
                let path = match url.query() {
                    Some(query) => format!("{}?{query}", url.path()),
                    None => url.path().to_string(),
                };
                let Ok(mut upstream) = TcpStream::connect((host.as_str(), port)).await else {
                    let _ = client
                        .write_all(b"HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                        .await;
                    return;
                };
                let header_lines: Vec<&str> = head
                    .lines()
                    .skip(1)
                    .filter(|line| !line.is_empty())
                    .filter(|line| {
                        let lower = line.to_ascii_lowercase();
                        !lower.starts_with("proxy-authorization:")
                            && !lower.starts_with("proxy-connection:")
                    })
                    .collect();
                let forwarded = format!(
                    "{method} {path} {version}\r\n{}\r\n\r\n",
                    header_lines.join("\r\n")
                );
                if upstream.write_all(forwarded.as_bytes()).await.is_err() {
                    return;
                }
                let _ = tokio::io::copy_bidirectional(&mut client, &mut upstream).await;
            });
        }
    });
    (addr, records, handle)
}

#[derive(Clone, Copy)]
enum ConnectMode {
    Tunnel,
    Reject,
}

/// A minimal HTTP CONNECT proxy.
async fn spawn_connect_proxy(mode: ConnectMode) -> (SocketAddr, Arc<Mutex<Vec<String>>>, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let records = Arc::new(Mutex::new(Vec::new()));
    let rec = records.clone();
    let handle = tokio::spawn(async move {
        loop {
            let Ok((mut client, _)) = listener.accept().await else {
                break;
            };
            let rec = rec.clone();
            tokio::spawn(async move {
                let head = read_head(&mut client).await;
                rec.lock().unwrap().push(head.clone());
                let first = head.lines().next().unwrap_or_default();
                let mut parts = first.split_whitespace();
                let method = parts.next().unwrap_or("");
                let dest = parts.next().unwrap_or("");
                if method != "CONNECT" {
                    let _ = client
                        .write_all(b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                        .await;
                    return;
                }
                match mode {
                    ConnectMode::Reject => {
                        let _ = client
                            .write_all(b"HTTP/1.1 407 Proxy Authentication Required\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                            .await;
                        let _ = client.shutdown().await;
                    }
                    ConnectMode::Tunnel => {
                        match TcpStream::connect(dest).await {
                            Ok(mut upstream) => {
                                if client
                                    .write_all(b"HTTP/1.1 200 Connection Established\r\n\r\n")
                                    .await
                                    .is_ok()
                                {
                                    let _ =
                                        tokio::io::copy_bidirectional(&mut client, &mut upstream)
                                            .await;
                                }
                            }
                            Err(_) => {
                                let _ = client
                                    .write_all(b"HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                                    .await;
                            }
                        }
                    }
                }
            });
        }
    });
    (addr, records, handle)
}

#[cfg(feature = "rustls-tls")]
#[allow(deprecated)]
fn spawn_tls_origin(body: &'static str) -> (SocketAddr, std::thread::JoinHandle<()>) {
    use std::io::{Read, Write};

    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let cert =
        rustls::pki_types::CertificateDer::from(&include_bytes!("fixtures/cert.der")[..]);
    let key = rustls::pki_types::PrivateKeyDer::Pkcs8(
        rustls::pki_types::PrivatePkcs8KeyDer::from(&include_bytes!("fixtures/key.der")[..]),
    );
    let config = rustls::ServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_no_client_auth()
    .with_single_cert(vec![cert], key)
    .unwrap();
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
            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nContent-Type: text/plain\r\nConnection: close\r\n\r\n{}",
            body.len(),
            body
        );
        let _ = tls.write_all(response.as_bytes());
        let _ = tls.flush();
    });
    (addr, handle)
}

#[tokio::test]
async fn http_via_forward_proxy_uses_absolute_form_and_auth() {
    let (origin_addr, origin_records, origin_handle) = spawn_origin("hello via proxy").await;
    let (proxy_addr, proxy_records, proxy_handle) = spawn_forward_proxy().await;
    let proxy_url = format!("http://alice:secret@127.0.0.1:{}", proxy_addr.port());
    let client = AsyncClient::builder()
        .proxy(ProxyConfig::new(&proxy_url).unwrap())
        .build()
        .unwrap();
    let url = format!("http://127.0.0.1:{}/hello?x=1", origin_addr.port());
    let response = client.get(&url).send().await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.text().await.unwrap(), "hello via proxy");

    let proxy_requests = proxy_records.lock().unwrap();
    assert_eq!(proxy_requests.len(), 1);
    assert!(
        proxy_requests[0].starts_with(&format!(
            "GET http://127.0.0.1:{}/hello?x=1 HTTP/1.1",
            origin_addr.port()
        )),
        "{}",
        proxy_requests[0]
    );
    assert!(
        proxy_requests[0]
            .to_ascii_lowercase()
            .contains("proxy-authorization: basic ywxpy2u6c2vjcmv0"),
        "{}",
        proxy_requests[0]
    );

    let origin_requests = origin_records.lock().unwrap();
    assert_eq!(origin_requests.len(), 1);
    assert!(
        origin_requests[0].starts_with("GET /hello?x=1 HTTP/1.1"),
        "{}",
        origin_requests[0]
    );
    origin_handle.abort();
    proxy_handle.abort();
}

#[tokio::test]
async fn unreachable_proxy_is_proxy_error() {
    let port = {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.local_addr().unwrap().port()
    };
    let client = AsyncClient::builder()
        .proxy(ProxyConfig::new(format!("http://127.0.0.1:{port}")).unwrap())
        .build()
        .unwrap();
    let err = client
        .get("http://127.0.0.1:1/never")
        .send()
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Proxy(_)), "expected Proxy error, got {err:?}");
    assert!(err.is::<ProxyError>());
}

#[cfg(feature = "rustls-tls")]
#[tokio::test]
async fn https_via_connect_proxy_establishes_tunnel_and_tls() {
    let (tls_addr, tls_handle) = spawn_tls_origin("hello over tls");
    let (proxy_addr, proxy_records, proxy_handle) =
        spawn_connect_proxy(ConnectMode::Tunnel).await;
    let proxy_url = format!("http://user:pass@127.0.0.1:{}", proxy_addr.port());
    let client = AsyncClient::builder()
        .proxy(ProxyConfig::new(&proxy_url).unwrap())
        .verify_tls(false)
        .build()
        .unwrap();
    let url = format!("https://127.0.0.1:{}/secure", tls_addr.port());
    let response = client.get(&url).send().await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.text().await.unwrap(), "hello over tls");

    let records = proxy_records.lock().unwrap();
    assert_eq!(records.len(), 1);
    assert!(
        records[0].starts_with(&format!("CONNECT 127.0.0.1:{} HTTP/1.1", tls_addr.port())),
        "{}",
        records[0]
    );
    assert!(
        records[0]
            .to_ascii_lowercase()
            .contains("proxy-authorization: basic dxnlcjpwyxnz"),
        "{}",
        records[0]
    );
    drop(records);
    proxy_handle.abort();
    tls_handle.join().unwrap();
}

#[cfg(feature = "rustls-tls")]
#[tokio::test]
async fn connect_rejection_maps_to_proxy_error_with_auth_header() {
    let tls_port = {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.local_addr().unwrap().port()
    };
    let (proxy_addr, proxy_records, proxy_handle) =
        spawn_connect_proxy(ConnectMode::Reject).await;
    let proxy_url = format!("http://user:pass@127.0.0.1:{}", proxy_addr.port());
    let client = AsyncClient::builder()
        .proxy(ProxyConfig::new(&proxy_url).unwrap())
        .verify_tls(false)
        .build()
        .unwrap();
    let err = client
        .get(format!("https://127.0.0.1:{tls_port}/secure"))
        .send()
        .await
        .unwrap_err();
    assert!(
        matches!(err, Error::Proxy(_)),
        "expected Proxy error, got {err:?}"
    );
    assert!(err.is::<ProxyError>());

    let records = proxy_records.lock().unwrap();
    assert_eq!(records.len(), 1);
    assert!(
        records[0].starts_with(&format!("CONNECT 127.0.0.1:{tls_port} HTTP/1.1")),
        "{}",
        records[0]
    );
    assert!(
        records[0]
            .to_ascii_lowercase()
            .contains("proxy-authorization: basic dxnlcjpwyxnz"),
        "{}",
        records[0]
    );
    drop(records);
    proxy_handle.abort();
}

#[cfg(feature = "rustls-tls")]
#[tokio::test]
async fn connect_timeout_covers_proxy_tunnel() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let proxy_addr = listener.local_addr().unwrap();
    let proxy_handle = tokio::spawn(async move {
        if let Ok((mut stream, _)) = listener.accept().await {
            let _ = read_head(&mut stream).await;
            tokio::time::sleep(Duration::from_secs(5)).await;
        }
    });
    let client = AsyncClient::builder()
        .proxy(ProxyConfig::new(format!("http://127.0.0.1:{}", proxy_addr.port())).unwrap())
        .connect_timeout(Duration::from_millis(80))
        .verify_tls(false)
        .build()
        .unwrap();
    let started = Instant::now();
    let err = client
        .get("https://127.0.0.1:4443/never")
        .send()
        .await
        .unwrap_err();
    assert!(
        started.elapsed() < Duration::from_secs(2),
        "connect timeout took too long: {:?}",
        started.elapsed()
    );
    match err {
        Error::Timeout(timeout) => assert_eq!(timeout.phase(), TimeoutPhase::Connect),
        other => panic!("expected connect timeout, got {other:?}"),
    }
    proxy_handle.abort();
}
