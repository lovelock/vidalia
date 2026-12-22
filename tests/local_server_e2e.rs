//! End-to-end checks against a tiny std-only HTTP/1.1 server bound to
//! `127.0.0.1:0`. Unlike the closure-handler examples, these tests exercise
//! the real blocking/async facades, the default middleware stack and the
//! hyper transport over TCP.
#![cfg(all(feature = "blocking", feature = "hyper"))]
#![allow(clippy::result_large_err)]

use std::collections::HashMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::Duration;

use bytes::Bytes;
use vidalia::core::error::Error as CoreError;
use vidalia::middleware::StatusCode;
use vidalia::{Body, Client};

/// `gzip.compress(b"vidalia decompress example\n", mtime=0)`.
const GZIP_BODY: &[u8] = &[
    31, 139, 8, 0, 0, 0, 0, 0, 2, 255, 43, 203, 76, 73, 204, 201, 76, 84, 72, 73, 77, 206, 207, 45,
    40, 74, 45, 46, 86, 72, 173, 72, 204, 45, 200, 73, 229, 2, 0, 41, 249, 171, 92, 27, 0, 0, 0,
];

const CHUNKED_RESPONSE: &[&[u8]] = &[b"streamed-", b"from-", b"local-", b"server"];

struct LocalServer {
    addr: SocketAddr,
    stop: Arc<AtomicBool>,
    accept_thread: Option<JoinHandle<()>>,
    retry_hits: Arc<AtomicUsize>,
}

impl LocalServer {
    fn start() -> Self {
        let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind minimal local server");
        listener
            .set_nonblocking(true)
            .expect("nonblocking listener");
        let addr = listener.local_addr().expect("local server address");
        let stop = Arc::new(AtomicBool::new(false));
        let retry_hits = Arc::new(AtomicUsize::new(0));

        let stop_thread = Arc::clone(&stop);
        let retry_thread = Arc::clone(&retry_hits);
        let accept_thread = thread::spawn(move || {
            while !stop_thread.load(Ordering::SeqCst) {
                match listener.accept() {
                    Ok((stream, _)) => {
                        let retry_hits = Arc::clone(&retry_thread);
                        thread::spawn(move || handle_connection(stream, retry_hits));
                    }
                    Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(1));
                    }
                    Err(_) => break,
                }
            }
        });

        Self {
            addr,
            stop,
            accept_thread: Some(accept_thread),
            retry_hits,
        }
    }

    fn base_url(&self) -> String {
        format!("http://{}", self.addr)
    }

    fn retry_hits(&self) -> usize {
        self.retry_hits.load(Ordering::SeqCst)
    }
}

impl Drop for LocalServer {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(handle) = self.accept_thread.take() {
            let _ = handle.join();
        }
    }
}

fn handle_connection(mut stream: TcpStream, retry_hits: Arc<AtomicUsize>) {
    let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(5)));
    let Ok(reader_stream) = stream.try_clone() else {
        return;
    };
    let mut reader = BufReader::new(reader_stream);

    let mut request_line = String::new();
    if reader.read_line(&mut request_line).unwrap_or(0) == 0 {
        return;
    }
    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or("").to_ascii_uppercase();
    let target = parts.next().unwrap_or("/").to_string();

    let mut headers = HashMap::new();
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line).unwrap_or(0) == 0 {
            break;
        }
        let line = line.trim_end_matches(['\r', '\n']);
        if line.is_empty() {
            break;
        }
        if let Some((name, value)) = line.split_once(':') {
            headers.insert(name.trim().to_ascii_lowercase(), value.trim().to_string());
        }
    }

    let chunked_request = headers
        .get("transfer-encoding")
        .map(|value| value.to_ascii_lowercase().contains("chunked"))
        .unwrap_or(false);
    let body = if chunked_request {
        read_chunked_body(&mut reader)
    } else {
        let len = headers
            .get("content-length")
            .and_then(|value| value.parse::<usize>().ok())
            .unwrap_or(0);
        let mut buf = vec![0_u8; len];
        if len > 0 && reader.read_exact(&mut buf).is_err() {
            return;
        }
        buf
    };

    let (path, _query) = target
        .split_once('?')
        .map_or((target.as_str(), None), |(path, query)| (path, Some(query)));

    let mut status = 200_u16;
    let mut reply_headers: Vec<(String, String)> = Vec::new();
    let mut body_out = Vec::new();
    let mut chunked_reply = false;

    match (method.as_str(), path) {
        ("GET", "/hello") => {
            body_out = b"hello from local server".to_vec();
            reply_headers.push(("content-type".into(), "text/plain; charset=utf-8".into()));
            reply_headers.push(("x-local-server".into(), "vidalia".into()));
        }
        ("GET" | "POST" | "PUT" | "PATCH", "/echo") => {
            body_out = body;
            reply_headers.push((
                "content-type".into(),
                headers
                    .get("content-type")
                    .cloned()
                    .unwrap_or_else(|| "application/octet-stream".into()),
            ));
            reply_headers.push(("x-echo-method".into(), method.clone()));
            reply_headers.push(("x-echo-target".into(), target.clone()));
            for name in ["authorization", "x-client", "x-extra", "cookie"] {
                if let Some(value) = headers.get(name) {
                    reply_headers.push((format!("x-echo-{name}"), value.clone()));
                }
            }
        }
        ("GET", "/cookie-start") => {
            status = 302;
            reply_headers.push(("location".into(), "/cookie-check".into()));
            reply_headers.push(("set-cookie".into(), "session=local-cookie; Path=/".into()));
        }
        ("GET", "/cookie-check") => {
            let cookie = headers
                .get("cookie")
                .map(String::as_str)
                .unwrap_or("missing");
            body_out = format!("cookie={cookie}").into_bytes();
        }
        ("GET", "/retry") => {
            let hit = retry_hits.fetch_add(1, Ordering::SeqCst) + 1;
            if hit == 1 {
                status = 503;
                body_out = b"try again".to_vec();
                reply_headers.push(("retry-after".into(), "0".into()));
            } else {
                body_out = b"retried".to_vec();
            }
        }
        ("GET", "/gzip") => {
            reply_headers.push(("content-encoding".into(), "gzip".into()));
            body_out = GZIP_BODY.to_vec();
        }
        ("GET", "/chunked") => {
            chunked_reply = true;
            reply_headers.push(("content-type".into(), "text/plain".into()));
        }
        ("GET", "/not-found") => {
            status = 404;
            body_out = b"missing".to_vec();
        }
        _ => {
            status = 404;
            body_out = format!("not found: {method} {target}").into_bytes();
        }
    }

    let _ = write_response(
        &mut stream,
        status,
        &reply_headers,
        chunked_reply,
        &body_out,
    );
    let _ = stream.flush();
    let _ = stream.shutdown(Shutdown::Both);
}

fn read_chunked_body<R: BufRead>(reader: &mut R) -> Vec<u8> {
    let mut body = Vec::new();
    loop {
        let mut line = String::new();
        if reader.read_line(&mut line).unwrap_or(0) == 0 {
            break;
        }
        let size_text = line.trim().split(';').next().unwrap_or("");
        let size = match usize::from_str_radix(size_text, 16) {
            Ok(size) => size,
            Err(_) => break,
        };
        if size == 0 {
            loop {
                let mut trailer = String::new();
                if reader.read_line(&mut trailer).unwrap_or(0) == 0 {
                    break;
                }
                if trailer.trim().is_empty() {
                    break;
                }
            }
            break;
        }
        let mut chunk = vec![0_u8; size];
        if reader.read_exact(&mut chunk).is_err() {
            break;
        }
        body.extend_from_slice(&chunk);
        let mut crlf = [0_u8; 2];
        if reader.read_exact(&mut crlf).is_err() {
            break;
        }
    }
    body
}

fn write_response(
    stream: &mut TcpStream,
    status: u16,
    headers: &[(String, String)],
    chunked: bool,
    body: &[u8],
) -> std::io::Result<()> {
    let reason = match status {
        200 => "OK",
        302 => "Found",
        404 => "Not Found",
        503 => "Service Unavailable",
        _ => "Unknown",
    };
    let mut head = format!("HTTP/1.1 {status} {reason}\r\nConnection: close\r\n");
    for (name, value) in headers {
        head.push_str(&format!("{name}: {value}\r\n"));
    }
    if chunked {
        head.push_str("Transfer-Encoding: chunked\r\n\r\n");
        stream.write_all(head.as_bytes())?;
        for chunk in CHUNKED_RESPONSE {
            write!(stream, "{:x}\r\n", chunk.len())?;
            stream.write_all(chunk)?;
            stream.write_all(b"\r\n")?;
        }
        stream.write_all(b"0\r\n\r\n")?;
    } else {
        head.push_str(&format!("Content-Length: {}\r\n\r\n", body.len()));
        stream.write_all(head.as_bytes())?;
        stream.write_all(body)?;
    }
    stream.flush()
}

fn blocking_client(server: &LocalServer) -> Result<Client, Box<dyn std::error::Error>> {
    let client = Client::builder()
        .base_uri(server.base_url())?
        .default_header("x-client", "vidalia-e2e")?
        .timeout(Duration::from_secs(5))
        .connect_timeout(Duration::from_secs(5))
        .build()?;
    Ok(client)
}

#[test]
fn blocking_client_round_trips_over_real_http() -> Result<(), Box<dyn std::error::Error>> {
    let server = LocalServer::start();
    let client = blocking_client(&server)?;

    let response = client.get("/hello").send()?;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers().get("x-local-server").unwrap(), "vidalia");
    assert_eq!(response.text()?, "hello from local server");

    let response = client
        .get("/echo")
        .query([("page", "2")])
        .bearer_auth("real-token")
        .header("x-extra", "yes")?
        .send()?;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers().get("x-echo-method").unwrap(), "GET");
    assert_eq!(
        response.headers().get("x-echo-target").unwrap(),
        "/echo?page=2"
    );
    assert_eq!(
        response.headers().get("x-echo-authorization").unwrap(),
        "Bearer real-token"
    );
    assert_eq!(
        response.headers().get("x-echo-x-client").unwrap(),
        "vidalia-e2e"
    );
    assert_eq!(response.headers().get("x-echo-x-extra").unwrap(), "yes");
    assert_eq!(response.text()?, "");

    #[cfg(feature = "json")]
    {
        let response = client
            .post("/echo")
            .basic_auth("demo", Some("s3cret"))
            .json(&serde_json::json!({"name": "widget", "quantity": 3}))?
            .send()?;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers().get("content-type").unwrap(),
            "application/json"
        );
        assert_eq!(
            response.headers().get("x-echo-authorization").unwrap(),
            "Basic ZGVtbzpzM2NyZXQ="
        );
        let echoed: serde_json::Value = response.json()?;
        assert_eq!(echoed["name"], "widget");
        assert_eq!(echoed["quantity"], 3);
    }

    let response = client
        .post("/echo")
        .form([
            ("grant_type", "client_credentials"),
            ("scope", "read write"),
        ])
        .send()?;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers().get("content-type").unwrap(),
        "application/x-www-form-urlencoded"
    );
    assert_eq!(
        response.text()?,
        "grant_type=client_credentials&scope=read+write"
    );

    #[cfg(feature = "multipart")]
    {
        use vidalia::multipart::Multipart;

        let form = Multipart::with_boundary("vidalia-e2e-boundary")
            .field("title", "demo")
            .file("upload", "note.txt", *b"multipart body");
        let response = client.post("/echo").multipart(form).send()?;
        assert_eq!(response.status(), StatusCode::OK);
        let content_type = response
            .headers()
            .get("content-type")
            .unwrap()
            .to_str()?
            .to_string();
        assert_eq!(
            content_type,
            "multipart/form-data; boundary=vidalia-e2e-boundary"
        );
        let echoed = response.text()?;
        assert!(echoed.contains("name=\"title\""));
        assert!(echoed.contains("demo"));
        assert!(echoed.contains("filename=\"note.txt\""));
        assert!(echoed.contains("multipart body"));
    }

    Ok(())
}

#[cfg(all(feature = "retry", feature = "redirect", feature = "cookies"))]
#[test]
fn middleware_stack_round_trips_over_real_http() -> Result<(), Box<dyn std::error::Error>> {
    use vidalia::middleware::{MemoryCookieStore, RedirectPolicy, RetryPolicy};

    let server = LocalServer::start();
    let client = Client::builder()
        .base_uri(server.base_url())?
        .timeout(Duration::from_secs(5))
        .cookie_store(Arc::new(MemoryCookieStore::new()))
        .retry(
            RetryPolicy::exponential(2)
                .base_delay(Duration::from_millis(1))
                .jitter(false)
                .honor_retry_after(false),
        )
        .redirect(RedirectPolicy::limited(5))
        .build()?;

    let response = client.get("/retry").send()?;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.text()?, "retried");
    assert_eq!(server.retry_hits(), 2);

    let response = client.get("/cookie-start").send()?;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.text()?, "cookie=session=local-cookie");

    let error = client.get("/not-found").send().unwrap_err();
    assert!(
        error.to_string().contains("404"),
        "unexpected error: {error}"
    );

    let response = client.get("/not-found").http_errors(false).send()?;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    assert_eq!(response.text()?, "missing");

    Ok(())
}

#[test]
fn streaming_and_chunked_bodies_round_trip_over_real_http() -> Result<(), Box<dyn std::error::Error>>
{
    let server = LocalServer::start();
    let client = blocking_client(&server)?;

    let upload = futures_util::stream::iter([
        Ok::<Bytes, CoreError>(Bytes::from_static(b"chunk-one ")),
        Ok(Bytes::from_static(b"chunk-two ")),
        Ok(Bytes::from_static(b"chunk-three")),
    ]);
    let response = client
        .post("/echo")
        .body(Body::from_stream(upload))
        .send()?;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.text()?, "chunk-one chunk-two chunk-three");

    let response = client.get("/chunked").send()?;
    assert_eq!(response.status(), StatusCode::OK);
    let mut reader = response.into_reader();
    let mut downloaded = String::new();
    reader.read_to_string(&mut downloaded)?;
    assert_eq!(downloaded, "streamed-from-local-server");

    Ok(())
}

#[cfg(feature = "decompress")]
#[test]
fn decompression_round_trips_over_real_http() -> Result<(), Box<dyn std::error::Error>> {
    let server = LocalServer::start();
    let client = blocking_client(&server)?;

    let response = client.get("/gzip").send()?;
    assert_eq!(response.status(), StatusCode::OK);
    assert!(response.headers().get("content-encoding").is_none());
    assert!(response.headers().get("content-length").is_none());
    assert_eq!(response.text()?, "vidalia decompress example\n");

    let response = client.get("/gzip").decompress(false).send()?;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers().get("content-encoding").unwrap(), "gzip");
    assert_eq!(response.bytes()?.as_ref(), GZIP_BODY);

    Ok(())
}

#[test]
fn async_client_round_trips_over_real_http() -> Result<(), Box<dyn std::error::Error>> {
    use vidalia::AsyncClient;

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async {
        let server = LocalServer::start();
        let client = AsyncClient::builder()
            .base_uri(server.base_url())?
            .timeout(Duration::from_secs(5))
            .build()?;

        let response = client.get("/hello").send().await?;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.text().await?, "hello from local server");

        let response = client
            .post("/echo")
            .bearer_auth("async-token")
            .header("x-extra", "async")?
            .body("async body")
            .send()
            .await?;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers().get("x-echo-method").unwrap(), "POST");
        assert_eq!(
            response.headers().get("x-echo-authorization").unwrap(),
            "Bearer async-token"
        );
        assert_eq!(response.headers().get("x-echo-x-extra").unwrap(), "async");
        assert_eq!(response.text().await?, "async body");

        #[cfg(feature = "json")]
        {
            let response = client
                .post("/echo")
                .json(&serde_json::json!({"async": true}))?
                .send()
                .await?;
            assert_eq!(response.status(), StatusCode::OK);
            let echoed: serde_json::Value = response.json().await?;
            assert_eq!(echoed["async"], true);
        }

        let response = client.get("/chunked").send().await?;
        assert_eq!(response.text().await?, "streamed-from-local-server");

        Ok::<(), Box<dyn std::error::Error>>(())
    })?;
    Ok(())
}
