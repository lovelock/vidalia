//! Minimal std-only HTTP/1.1 server shared by the runnable examples.
//!
//! It listens on `127.0.0.1:0` and implements just enough HTTP to exercise the
//! real vidalia client stack over TCP: request bodies (including chunked
//! uploads), redirects, cookies, retries, chunked responses and gzip payloads.
#![allow(dead_code)]

use std::collections::HashMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Duration;

/// `gzip.compress(b"vidalia decompress example\n", mtime=0)`.
pub const GZIP_BODY: &[u8] = &[
    31, 139, 8, 0, 0, 0, 0, 0, 2, 255, 43, 203, 76, 73, 204, 201, 76, 84, 72, 73, 77, 206, 207, 45,
    40, 74, 45, 46, 86, 72, 173, 72, 204, 45, 200, 73, 229, 2, 0, 41, 249, 171, 92, 27, 0, 0, 0,
];

const CHUNKED_RESPONSE: &[&[u8]] = &[b"streamed-", b"from-", b"local-", b"server"];

/// A request observed by [`LocalServer`].
#[derive(Clone, Debug)]
pub struct RecordedRequest {
    /// Uppercase HTTP method.
    pub method: String,
    /// Origin-form request target, including any query string.
    pub target: String,
    /// Request headers with lowercase names.
    pub headers: HashMap<String, String>,
    /// Raw request body.
    pub body: Vec<u8>,
}

impl RecordedRequest {
    /// Look up a request header by case-insensitive name.
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .get(&name.to_ascii_lowercase())
            .map(String::as_str)
    }

    /// Path portion of the request target (without the query string).
    pub fn path(&self) -> &str {
        self.target
            .split_once('?')
            .map_or(self.target.as_str(), |(path, _)| path)
    }
}

#[derive(Default)]
struct State {
    records: Mutex<Vec<RecordedRequest>>,
    retry_hits: AtomicUsize,
    pipeline_hits: AtomicUsize,
    saw_pipeline_cookie: AtomicBool,
    gzip_hits: AtomicUsize,
}

/// Handle to the minimal local HTTP/1.1 server.
pub struct LocalServer {
    addr: SocketAddr,
    state: Arc<State>,
    stop: Arc<AtomicBool>,
    accept_thread: Option<JoinHandle<()>>,
}

impl LocalServer {
    /// Bind `127.0.0.1:0` and start serving on a background thread.
    pub fn start() -> Self {
        let listener = TcpListener::bind(("127.0.0.1", 0)).expect("bind minimal local server");
        listener
            .set_nonblocking(true)
            .expect("nonblocking listener");
        let addr = listener.local_addr().expect("local server address");
        let state = Arc::new(State::default());
        let stop = Arc::new(AtomicBool::new(false));

        let stop_thread = Arc::clone(&stop);
        let state_thread = Arc::clone(&state);
        let accept_thread = thread::spawn(move || {
            while !stop_thread.load(Ordering::SeqCst) {
                match listener.accept() {
                    Ok((stream, _)) => {
                        let state = Arc::clone(&state_thread);
                        thread::spawn(move || handle_connection(stream, state));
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
            state,
            stop,
            accept_thread: Some(accept_thread),
        }
    }

    /// Base URL suitable for `Client::builder().base_uri(...)`.
    pub fn base_url(&self) -> String {
        format!("http://{}", self.addr)
    }

    /// Snapshot of all requests received so far.
    pub fn records(&self) -> Vec<RecordedRequest> {
        self.state.records.lock().unwrap().clone()
    }

    /// Number of requests received so far.
    pub fn record_count(&self) -> usize {
        self.state.records.lock().unwrap().len()
    }

    /// Forget recorded requests (state counters are kept).
    pub fn clear_records(&self) {
        self.state.records.lock().unwrap().clear();
    }

    /// Number of requests that reached `/retry`.
    pub fn retry_hits(&self) -> usize {
        self.state.retry_hits.load(Ordering::SeqCst)
    }

    /// Number of requests that reached `/pipeline/start`.
    pub fn pipeline_hits(&self) -> usize {
        self.state.pipeline_hits.load(Ordering::SeqCst)
    }

    /// Whether `/pipeline/final` received the session cookie.
    pub fn saw_pipeline_cookie(&self) -> bool {
        self.state.saw_pipeline_cookie.load(Ordering::SeqCst)
    }

    /// Number of requests that reached `/gzip`.
    pub fn gzip_hits(&self) -> usize {
        self.state.gzip_hits.load(Ordering::SeqCst)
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

fn handle_connection(mut stream: TcpStream, state: Arc<State>) {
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
        .is_some_and(|value| value.to_ascii_lowercase().contains("chunked"));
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

    state.records.lock().unwrap().push(RecordedRequest {
        method: method.clone(),
        target: target.clone(),
        headers: headers.clone(),
        body: body.clone(),
    });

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
            echo_selected_headers(&headers, &mut reply_headers);
        }
        ("GET", "/json") => {
            body_out = br#"{"message":"hello from local server","ok":true}"#.to_vec();
            reply_headers.push(("content-type".into(), "application/json".into()));
            echo_selected_headers(&headers, &mut reply_headers);
        }
        ("GET" | "POST" | "PUT" | "PATCH" | "DELETE", "/echo") => {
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
            echo_selected_headers(&headers, &mut reply_headers);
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
            let hit = state.retry_hits.fetch_add(1, Ordering::SeqCst) + 1;
            if hit == 1 {
                status = 503;
                body_out = b"try again".to_vec();
                reply_headers.push(("retry-after".into(), "0".into()));
            } else {
                body_out = b"retried".to_vec();
            }
        }
        ("GET", "/pipeline/start") => {
            let hit = state.pipeline_hits.fetch_add(1, Ordering::SeqCst) + 1;
            if hit == 1 {
                status = 503;
                body_out = b"try again".to_vec();
                reply_headers.push(("retry-after".into(), "0".into()));
            } else {
                status = 302;
                reply_headers.push(("location".into(), "/pipeline/final".into()));
                reply_headers.push(("set-cookie".into(), "session=demo-session; Path=/".into()));
            }
        }
        ("GET", "/pipeline/final") => {
            let has_cookie = headers
                .get("cookie")
                .is_some_and(|value| value.contains("session=demo-session"));
            state
                .saw_pipeline_cookie
                .store(has_cookie, Ordering::SeqCst);
            body_out = b"pipeline complete".to_vec();
        }
        ("GET", "/gzip") => {
            state.gzip_hits.fetch_add(1, Ordering::SeqCst);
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
        ("GET", "/admin") => {
            body_out = b"reached server".to_vec();
        }
        ("GET", "/private") => {
            body_out = b"hello from local server".to_vec();
            echo_selected_headers(&headers, &mut reply_headers);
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

fn echo_selected_headers(headers: &HashMap<String, String>, reply: &mut Vec<(String, String)>) {
    for name in [
        "accept",
        "authorization",
        "user-agent",
        "x-client",
        "x-extra",
        "x-demo-client",
        "x-trace-id",
        "cookie",
    ] {
        if let Some(value) = headers.get(name) {
            reply.push((format!("x-echo-{name}"), value.clone()));
        }
    }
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
        401 => "Unauthorized",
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
