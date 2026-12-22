//! Minimal HTTP/1.1 keep-alive origin server for the vidalia vs reqwest benchmark.
//!
//! Endpoints:
//!   GET  /small   -> 1 KiB text/plain body
//!   GET  /large   -> 64 KiB text/plain body
//!   POST /echo    -> echoes the request body

use std::convert::Infallible;

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use tokio::net::TcpListener;

fn text_response(status: StatusCode, body: Bytes) -> Response<Full<Bytes>> {
    Response::builder()
        .status(status)
        .header(hyper::header::CONTENT_TYPE, "text/plain; charset=utf-8")
        .body(Full::new(body))
        .expect("valid response")
}

async fn handle(
    req: Request<Incoming>,
    small: Bytes,
    large: Bytes,
) -> Result<Response<Full<Bytes>>, Infallible> {
    let path = req.uri().path();
    let response = match (req.method(), path) {
        (&Method::GET, "/small") => text_response(StatusCode::OK, small),
        (&Method::GET, "/large") => text_response(StatusCode::OK, large),
        (&Method::POST, "/echo") => match req.into_body().collect().await {
            Ok(collected) => text_response(StatusCode::OK, collected.to_bytes()),
            Err(_) => text_response(
                StatusCode::BAD_REQUEST,
                Bytes::from_static(b"invalid request body"),
            ),
        },
        _ => text_response(StatusCode::NOT_FOUND, Bytes::from_static(b"not found")),
    };
    Ok(response)
}

async fn serve(bind: String, small: Bytes, large: Bytes) -> std::io::Result<()> {
    let listener = TcpListener::bind(&bind).await?;
    let local = listener.local_addr()?;
    println!("server listening on {local}");
    loop {
        let (stream, _peer) = listener.accept().await?;
        let _ = stream.set_nodelay(true);
        let small = small.clone();
        let large = large.clone();
        tokio::spawn(async move {
            let io = TokioIo::new(stream);
            let small = small.clone();
            let large = large.clone();
            let service = service_fn(move |req| handle(req, small.clone(), large.clone()));
            let _ = hyper::server::conn::http1::Builder::new()
                .keep_alive(true)
                .serve_connection(io, service)
                .await;
        });
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let bind = std::env::var("BIND_ADDR").unwrap_or_else(|_| "0.0.0.0:8080".to_string());
    let threads = std::env::var("SERVER_THREADS")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(4);

    let small = Bytes::from(vec![b'a'; 1024]);
    let large = Bytes::from(vec![b'b'; 64 * 1024]);
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(threads)
        .enable_all()
        .build()?;
    runtime.block_on(serve(bind, small, large))?;
    Ok(())
}
