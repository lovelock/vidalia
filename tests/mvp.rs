#![cfg(feature = "blocking")]

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
#[cfg(feature = "retry")]
use std::time::Duration;

#[cfg(feature = "decompress")]
use bytes::Bytes;
use http::{header, HeaderValue, Method, StatusCode};
use vidalia::core::error::Error as CoreError;
use vidalia::core::options::Options;
use vidalia::core::response::Response as CoreResponse;
use vidalia::core::stack::{handler_fn, middleware_fn, Middleware, Next};
#[cfg(feature = "decompress")]
use vidalia::Body;
use vidalia::{AsyncClient, Request};

#[cfg(feature = "hyper")]
fn spawn_one_shot_server(response: &'static [u8]) -> std::net::SocketAddr {
    use std::io::{Read, Write};

    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind local port");
    let addr = listener.local_addr().expect("local addr");
    std::thread::spawn(move || {
        if let Ok((mut stream, _)) = listener.accept() {
            let mut buf = [0u8; 4096];
            let _ = stream.read(&mut buf);
            let _ = stream.write_all(response);
            let _ = stream.flush();
        }
    });
    addr
}

fn recording_layer(
    log: Arc<Mutex<Vec<&'static str>>>,
    enter: &'static str,
    exit: &'static str,
) -> impl Middleware {
    middleware_fn(move |req, opts, next| {
        let log_enter = log.clone();
        let log_exit = log.clone();
        async move {
            log_enter.lock().unwrap().push(enter);
            let result = next.run(req, opts).await;
            log_exit.lock().unwrap().push(exit);
            result
        }
    })
}

#[tokio::test]
async fn onion_orders_layers_and_allows_short_circuit() {
    let log: Arc<Mutex<Vec<&'static str>>> = Arc::new(Mutex::new(Vec::new()));
    let handler_log = log.clone();
    let handler = handler_fn(move |_req: Request, _opts: Options| {
        let log = handler_log.clone();
        async move {
            log.lock().unwrap().push("handler");
            Ok::<_, CoreError>(CoreResponse::new(StatusCode::OK, "ok"))
        }
    });

    let client = AsyncClient::builder()
        .without_default_middleware()
        .push(recording_layer(log.clone(), "m1-in", "m1-out"))
        .push(recording_layer(log.clone(), "m2-in", "m2-out"))
        .handler(handler)
        .build()
        .expect("client");

    let resp = client
        .get("https://example.test/onion")
        .send()
        .await
        .expect("request");
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(resp.text().await.expect("text"), "ok");
    assert_eq!(
        log.lock().unwrap().as_slice(),
        ["m1-in", "m2-in", "handler", "m2-out", "m1-out"]
    );

    // Short-circuit: the handler must never be reached.
    let hits = Arc::new(AtomicUsize::new(0));
    let hits_handler = hits.clone();
    let unreachable_handler = handler_fn(move |_req: Request, _opts: Options| {
        let hits = hits_handler.clone();
        async move {
            hits.fetch_add(1, Ordering::SeqCst);
            Ok::<_, CoreError>(CoreResponse::new(StatusCode::OK, "unreachable"))
        }
    });
    let short_circuit = middleware_fn(
        |_req: Request, _opts: Options, _next: Next| async move {
            Ok::<_, CoreError>(CoreResponse::new(StatusCode::IM_A_TEAPOT, "short"))
        },
    );
    let short_client = AsyncClient::builder()
        .without_default_middleware()
        .push(short_circuit)
        .handler(unreachable_handler)
        .build()
        .expect("short client");
    let resp = short_client
        .get("https://example.test/short")
        .send()
        .await
        .expect("short request");
    assert_eq!(resp.status(), StatusCode::IM_A_TEAPOT);
    assert_eq!(resp.text().await.expect("text"), "short");
    assert_eq!(hits.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn next_is_cloneable_and_callable_multiple_times() {
    fn assert_next_bounds<T: Clone + Send + Sync + 'static>() {}
    assert_next_bounds::<Next>();

    let calls = Arc::new(AtomicUsize::new(0));
    let calls_handler = calls.clone();
    let handler = handler_fn(move |_req: Request, _opts: Options| {
        let calls = calls_handler.clone();
        async move {
            calls.fetch_add(1, Ordering::SeqCst);
            Ok::<_, CoreError>(CoreResponse::new(StatusCode::OK, "ok"))
        }
    });

    let twice = middleware_fn(|req: Request, opts: Options, next: Next| async move {
        let replayable = req.try_clone().expect("replayable request");
        let cloned_opts = opts.clone();
        let next2 = next.clone();
        let first = next.run(replayable, cloned_opts).await?;
        assert_eq!(first.status(), StatusCode::OK);
        next2.run(req, opts).await
    });

    let client = AsyncClient::builder()
        .without_default_middleware()
        .push(twice)
        .handler(handler)
        .build()
        .expect("client");

    let resp = client
        .get("https://example.test/twice")
        .send()
        .await
        .expect("request");
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[cfg(feature = "retry")]
#[tokio::test]
async fn retry_retries_replayable_request_and_records_count() {
    use vidalia::middleware::{Retry, RetryCount};
    use vidalia::RetryPolicy;

    let attempts = Arc::new(AtomicUsize::new(0));
    let bodies = Arc::new(Mutex::new(Vec::<String>::new()));
    let handler = {
        let attempts = attempts.clone();
        let bodies = bodies.clone();
        handler_fn(move |req: Request, _opts: Options| {
            let attempts = attempts.clone();
            let bodies = bodies.clone();
            async move {
                let attempt = attempts.fetch_add(1, Ordering::SeqCst) + 1;
                let body = req.into_body().collect().await?;
                bodies
                    .lock()
                    .unwrap()
                    .push(String::from_utf8_lossy(&body).into_owned());
                if attempt < 3 {
                    Ok::<_, CoreError>(CoreResponse::new(
                        StatusCode::SERVICE_UNAVAILABLE,
                        "busy",
                    ))
                } else {
                    Ok(CoreResponse::new(StatusCode::OK, "ok"))
                }
            }
        })
    };

    let client = AsyncClient::builder()
        .without_default_middleware()
        .push(Retry::new())
        .handler(handler)
        .build()
        .expect("client");

    let policy = RetryPolicy::exponential(5)
        .base_delay(Duration::from_millis(1))
        .max_delay(Duration::from_millis(2))
        .jitter(false)
        .retry_non_idempotent(true);

    let resp = client
        .post("https://example.test/retry")
        .body("payload")
        .retry(policy)
        .send()
        .await
        .expect("request");
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(
        resp.extensions().get::<RetryCount>().map(RetryCount::count),
        Some(2)
    );
    assert_eq!(attempts.load(Ordering::SeqCst), 3);
    assert_eq!(
        bodies.lock().unwrap().as_slice(),
        ["payload", "payload", "payload"]
    );
}

#[cfg(feature = "retry")]
#[tokio::test]
async fn retry_skips_non_idempotent_by_default() {
    use vidalia::middleware::Retry;
    use vidalia::RetryPolicy;

    let attempts = Arc::new(AtomicUsize::new(0));
    let attempts_handler = attempts.clone();
    let handler = handler_fn(move |_req: Request, _opts: Options| {
        let attempts = attempts_handler.clone();
        async move {
            attempts.fetch_add(1, Ordering::SeqCst);
            Ok::<_, CoreError>(CoreResponse::new(
                StatusCode::SERVICE_UNAVAILABLE,
                "busy",
            ))
        }
    });

    let client = AsyncClient::builder()
        .without_default_middleware()
        .push(Retry::new())
        .handler(handler)
        .build()
        .expect("client");

    let policy = RetryPolicy::exponential(3)
        .base_delay(Duration::from_millis(1))
        .jitter(false);
    let resp = client
        .post("https://example.test/retry")
        .body("payload")
        .retry(policy)
        .send()
        .await
        .expect("request");
    assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(attempts.load(Ordering::SeqCst), 1);
}

#[cfg(feature = "retry")]
#[tokio::test]
async fn default_stack_retries_transient_status() {
    use vidalia::middleware::RetryCount;
    use vidalia::RetryPolicy;

    let attempts = Arc::new(AtomicUsize::new(0));
    let attempts_handler = attempts.clone();
    let handler = handler_fn(move |_req: Request, _opts: Options| {
        let attempts = attempts_handler.clone();
        async move {
            let attempt = attempts.fetch_add(1, Ordering::SeqCst) + 1;
            if attempt == 1 {
                Ok::<_, CoreError>(CoreResponse::new(StatusCode::BAD_GATEWAY, "retry me"))
            } else {
                Ok(CoreResponse::new(StatusCode::OK, "ok"))
            }
        }
    });

    let client = AsyncClient::builder()
        .handler(handler)
        .build()
        .expect("client");
    let resp = client
        .get("https://example.test/flaky")
        .retry(
            RetryPolicy::exponential(2)
                .base_delay(Duration::from_millis(1))
                .jitter(false),
        )
        .send()
        .await
        .expect("request");
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(attempts.load(Ordering::SeqCst), 2);
    assert_eq!(
        resp.extensions().get::<RetryCount>().map(RetryCount::count),
        Some(1)
    );
}

#[cfg(feature = "redirect")]
#[tokio::test]
async fn redirect_follows_location_and_records_history() {
    use vidalia::middleware::{Redirect, RedirectHistory};
    use vidalia::RedirectPolicy;

    let seen = Arc::new(Mutex::new(Vec::<String>::new()));
    let handler = {
        let seen = seen.clone();
        handler_fn(move |req: Request, _opts: Options| {
            let seen = seen.clone();
            async move {
                let path = req.uri().path().to_string();
                seen.lock().unwrap().push(path.clone());
                match path.as_str() {
                    "/start" => {
                        let mut resp = CoreResponse::new(StatusCode::FOUND, "redirect");
                        resp.headers_mut()
                            .insert(header::LOCATION, HeaderValue::from_static("/final"));
                        Ok::<_, CoreError>(resp)
                    }
                    "/final" => Ok(CoreResponse::new(StatusCode::OK, "done")),
                    other => panic!("unexpected path {other}"),
                }
            }
        })
    };

    let client = AsyncClient::builder()
        .without_default_middleware()
        .push(Redirect::new())
        .handler(handler)
        .build()
        .expect("client");

    let resp = client
        .get("https://example.test/start")
        .send()
        .await
        .expect("request");
    assert_eq!(resp.status(), StatusCode::OK);
    let history = resp
        .extensions()
        .get::<RedirectHistory>()
        .cloned()
        .expect("redirect history extension");
    assert_eq!(history.hops().len(), 1);
    assert_eq!(history.hops()[0].status(), StatusCode::FOUND);
    assert_eq!(history.hops()[0].location(), "/final");
    assert_eq!(
        history.final_url().map(|u| u.to_string()),
        Some("https://example.test/final".to_string())
    );
    assert_eq!(
        seen.lock().unwrap().as_slice(),
        ["/start".to_string(), "/final".to_string()]
    );
    assert_eq!(resp.text().await.expect("text"), "done");

    // Exceeding the hop limit is a redirect error.
    let loop_handler = handler_fn(|_req: Request, _opts: Options| async move {
        let mut resp = CoreResponse::new(StatusCode::FOUND, "loop");
        resp.headers_mut()
            .insert(header::LOCATION, HeaderValue::from_static("/loop"));
        Ok::<_, CoreError>(resp)
    });
    let loop_client = AsyncClient::builder()
        .without_default_middleware()
        .push(Redirect::new())
        .handler(loop_handler)
        .build()
        .expect("loop client");
    let err = loop_client
        .get("https://example.test/loop")
        .redirect(RedirectPolicy::limited(2))
        .send()
        .await
        .expect_err("redirect loop must fail");
    match err {
        CoreError::Redirect(too_many) => {
            assert_eq!(too_many.max_hops(), 2);
        }
        other => panic!("expected redirect error, got {other:?}"),
    }
}

#[tokio::test]
async fn http_errors_converts_statuses_and_retains_response() {
    let handler = handler_fn(|_req: Request, _opts: Options| async move {
        let mut resp = CoreResponse::new(StatusCode::NOT_FOUND, "missing");
        resp.headers_mut()
            .insert(header::CONTENT_TYPE, HeaderValue::from_static("text/plain"));
        Ok::<_, CoreError>(resp)
    });
    let client = AsyncClient::builder()
        .handler(handler)
        .build()
        .expect("client");

    let err = client
        .get("https://example.test/missing")
        .send()
        .await
        .expect_err("404 should be an error");
    assert_eq!(err.status(), Some(StatusCode::NOT_FOUND));
    let resp = err.into_response().expect("retained response");
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    assert_eq!(
        resp.headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok()),
        Some("text/plain")
    );
    assert_eq!(resp.text().await.expect("text"), "missing");

    // Per-request opt out returns the 404 as a normal response.
    let resp = client
        .get("https://example.test/missing")
        .http_errors(false)
        .send()
        .await
        .expect("disabled http_errors");
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);
}

#[cfg(feature = "decompress")]
async fn run_decompress_case(encoding: &'static str, encoded: Vec<u8>, expected: &'static str) {
    use vidalia::middleware::Decompress;

    let handler = handler_fn(move |_req: Request, _opts: Options| {
        let encoded = encoded.clone();
        async move {
            let chunks: Vec<Bytes> = encoded
                .chunks(7)
                .map(Bytes::copy_from_slice)
                .collect::<Vec<_>>();
            let stream = futures_util::stream::iter(chunks.into_iter().map(Ok::<_, CoreError>));
            let mut resp = CoreResponse::new(StatusCode::OK, Body::from_stream(stream));
            resp.headers_mut()
                .insert(header::CONTENT_ENCODING, HeaderValue::from_static(encoding));
            resp.headers_mut()
                .insert(header::CONTENT_LENGTH, HeaderValue::from_static("999"));
            Ok::<_, CoreError>(resp)
        }
    });

    let client = AsyncClient::builder()
        .without_default_middleware()
        .push(Decompress::new())
        .handler(handler)
        .build()
        .expect("client");
    let resp = client
        .get("https://example.test/encoded")
        .send()
        .await
        .expect("request");
    assert!(!resp.headers().contains_key(header::CONTENT_ENCODING));
    assert!(!resp.headers().contains_key(header::CONTENT_LENGTH));
    assert_eq!(resp.text().await.expect("text"), expected);
}

#[cfg(all(feature = "decompress", feature = "gzip"))]
async fn encode_gzip(data: &[u8]) -> Vec<u8> {
    use tokio::io::AsyncReadExt;
    let mut encoder =
        async_compression::tokio::bufread::GzipEncoder::new(tokio::io::BufReader::new(data));
    let mut out = Vec::new();
    encoder.read_to_end(&mut out).await.expect("gzip encode");
    out
}

#[cfg(all(feature = "decompress", feature = "deflate"))]
async fn encode_deflate(data: &[u8]) -> Vec<u8> {
    use tokio::io::AsyncReadExt;
    let mut encoder =
        async_compression::tokio::bufread::DeflateEncoder::new(tokio::io::BufReader::new(data));
    let mut out = Vec::new();
    encoder.read_to_end(&mut out).await.expect("deflate encode");
    out
}

#[cfg(all(feature = "decompress", feature = "brotli"))]
async fn encode_brotli(data: &[u8]) -> Vec<u8> {
    use tokio::io::AsyncReadExt;
    let mut encoder =
        async_compression::tokio::bufread::BrotliEncoder::new(tokio::io::BufReader::new(data));
    let mut out = Vec::new();
    encoder.read_to_end(&mut out).await.expect("brotli encode");
    out
}

#[cfg(all(feature = "decompress", feature = "zstd"))]
async fn encode_zstd(data: &[u8]) -> Vec<u8> {
    use tokio::io::AsyncReadExt;
    let mut encoder =
        async_compression::tokio::bufread::ZstdEncoder::new(tokio::io::BufReader::new(data));
    let mut out = Vec::new();
    encoder.read_to_end(&mut out).await.expect("zstd encode");
    out
}

#[cfg(all(feature = "decompress", feature = "gzip"))]
#[tokio::test]
async fn decompress_decodes_gzip_streaming() {
    let encoded = encode_gzip(b"hello streaming gzip").await;
    run_decompress_case("gzip", encoded, "hello streaming gzip").await;
}

#[cfg(all(feature = "decompress", feature = "deflate"))]
#[tokio::test]
async fn decompress_decodes_deflate_streaming() {
    let encoded = encode_deflate(b"hello streaming deflate").await;
    run_decompress_case("deflate", encoded, "hello streaming deflate").await;
}

#[cfg(all(feature = "decompress", feature = "brotli"))]
#[tokio::test]
async fn decompress_decodes_brotli_streaming() {
    let encoded = encode_brotli(b"hello streaming brotli").await;
    run_decompress_case("br", encoded, "hello streaming brotli").await;
}

#[cfg(all(feature = "decompress", feature = "zstd"))]
#[tokio::test]
async fn decompress_decodes_zstd_streaming() {
    let encoded = encode_zstd(b"hello streaming zstd").await;
    run_decompress_case("zstd", encoded, "hello streaming zstd").await;
}

#[cfg(all(feature = "decompress", feature = "gzip"))]
#[tokio::test]
async fn decompress_can_be_disabled_per_request() {
    use vidalia::middleware::Decompress;

    let encoded = encode_gzip(b"encoded").await;
    let encoded_handler = encoded.clone();
    let handler = handler_fn(move |_req: Request, _opts: Options| {
        let encoded = encoded_handler.clone();
        async move {
            let mut resp = CoreResponse::new(StatusCode::OK, encoded);
            resp.headers_mut()
                .insert(header::CONTENT_ENCODING, HeaderValue::from_static("gzip"));
            Ok::<_, CoreError>(resp)
        }
    });
    let client = AsyncClient::builder()
        .without_default_middleware()
        .push(Decompress::new())
        .handler(handler)
        .build()
        .expect("client");
    let resp = client
        .get("https://example.test/encoded")
        .decompress(false)
        .send()
        .await
        .expect("request");
    assert_eq!(
        resp.headers()
            .get(header::CONTENT_ENCODING)
            .and_then(|v| v.to_str().ok()),
        Some("gzip")
    );
    assert_eq!(resp.bytes().await.expect("bytes").as_ref(), encoded.as_slice());
}

#[cfg(all(feature = "decompress", feature = "gzip"))]
#[tokio::test]
async fn default_stack_decodes_before_http_errors_and_user_layers() {
    use vidalia::middleware::Decompress;

    let encoded = encode_gzip(b"missing decoded").await;
    let encoded_handler = encoded.clone();
    let handler = handler_fn(move |_req: Request, _opts: Options| {
        let encoded = encoded_handler.clone();
        async move {
            let mut resp = CoreResponse::new(StatusCode::NOT_FOUND, encoded);
            resp.headers_mut()
                .insert(header::CONTENT_ENCODING, HeaderValue::from_static("gzip"));
            Ok::<_, CoreError>(resp)
        }
    });

    let saw_decoded = Arc::new(Mutex::new(false));
    let user_layer = {
        let saw_decoded = saw_decoded.clone();
        middleware_fn(move |req: Request, opts: Options, next: Next| {
            let saw_decoded = saw_decoded.clone();
            async move {
                let resp = next.run(req, opts).await?;
                *saw_decoded.lock().unwrap() =
                    !resp.headers().contains_key(header::CONTENT_ENCODING);
                Ok::<_, CoreError>(resp)
            }
        })
    };

    // Default stack: HttpErrors -> ... -> user layer -> Decompress -> handler.
    let client = AsyncClient::builder()
        .push(user_layer)
        .handler(handler)
        .build()
        .expect("client");
    let err = client
        .get("https://example.test/missing-compressed")
        .send()
        .await
        .expect_err("404 after decompression must be an error");
    assert!(*saw_decoded.lock().unwrap());
    let resp = err.into_response().expect("retained response");
    assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    assert_eq!(resp.text().await.expect("text"), "missing decoded");

    // Also ensure Decompress can still be constructed explicitly.
    let _ = Decompress::new();
}

#[cfg(feature = "cookies")]
#[tokio::test]
async fn cookies_middleware_stores_and_replays_cookies() {
    use vidalia::middleware::{Cookies, MemoryCookieStore};

    let store = Arc::new(MemoryCookieStore::new());
    let seen = Arc::new(Mutex::new(Vec::<Option<String>>::new()));
    let handler = {
        let seen = seen.clone();
        handler_fn(move |req: Request, _opts: Options| {
            let seen = seen.clone();
            async move {
                let cookie = req
                    .headers()
                    .get(header::COOKIE)
                    .and_then(|v| v.to_str().ok())
                    .map(str::to_string);
                let path = req.uri().path().to_string();
                seen.lock().unwrap().push(cookie);
                let mut resp = CoreResponse::new(StatusCode::OK, "ok");
                if path == "/set" {
                    resp.headers_mut().append(
                        header::SET_COOKIE,
                        HeaderValue::from_static("session=abc; Path=/"),
                    );
                }
                Ok::<_, CoreError>(resp)
            }
        })
    };

    let client = AsyncClient::builder()
        .without_default_middleware()
        .cookie_store(store)
        .push(Cookies::new())
        .handler(handler)
        .build()
        .expect("client");

    client
        .get("https://example.test/set")
        .send()
        .await
        .expect("set cookie");
    client
        .get("https://example.test/get")
        .send()
        .await
        .expect("get with cookie");

    let seen = seen.lock().unwrap();
    assert_eq!(seen[0], None);
    assert_eq!(seen[1].as_deref(), Some("session=abc"));
}

#[cfg(feature = "history")]
#[tokio::test]
async fn history_middleware_records_requests() {
    use vidalia::middleware::History;

    let handler = handler_fn(|_req: Request, _opts: Options| async move {
        Ok::<_, CoreError>(CoreResponse::new(StatusCode::OK, "ok"))
    });
    let history = History::new();
    let client = AsyncClient::builder()
        .without_default_middleware()
        .push(history.clone())
        .handler(handler)
        .build()
        .expect("client");

    client
        .get("https://example.test/history")
        .header("X-Trace", "abc")
        .unwrap()
        .send()
        .await
        .expect("request");
    let snapshots = history.snapshots();
    let guard = snapshots.lock().unwrap();
    assert_eq!(guard.len(), 1);
    assert_eq!(guard[0].method(), Method::GET);
    assert_eq!(guard[0].uri().to_string(), "https://example.test/history");
    assert_eq!(
        guard[0]
            .headers()
            .get("x-trace")
            .and_then(|v| v.to_str().ok()),
        Some("abc")
    );
}

#[cfg(feature = "mock")]
#[tokio::test]
async fn mock_handler_supports_full_pipeline_without_network() {
    use vidalia::MockHandler;

    let mock = MockHandler::handler(|req: Request, _opts: Options| async move {
        let body = req.into_body().collect().await?;
        let mut resp = CoreResponse::new(StatusCode::CREATED, body);
        resp.headers_mut()
            .insert(header::CONTENT_TYPE, HeaderValue::from_static("application/json"));
        Ok::<_, CoreError>(resp)
    });
    let records = mock.record_requests();
    let client = AsyncClient::builder()
        .handler(mock)
        .build()
        .expect("client");
    let resp = client
        .post("https://example.test/echo")
        .header("X-Mock", "yes")
        .unwrap()
        .body(r#"{"a":1}"#)
        .send()
        .await
        .expect("request");
    assert_eq!(resp.status(), StatusCode::CREATED);
    assert_eq!(
        resp.headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok()),
        Some("application/json")
    );
    assert_eq!(resp.text().await.expect("text"), r#"{"a":1}"#);
    let recorded = records.lock().unwrap();
    assert_eq!(recorded.len(), 1);
    assert_eq!(recorded[0].method, Method::POST);
    assert_eq!(recorded[0].uri.to_string(), "https://example.test/echo");
    assert_eq!(
        recorded[0]
            .headers
            .get("x-mock")
            .and_then(|v| v.to_str().ok()),
        Some("yes")
    );
    assert_eq!(
        recorded[0].body.as_deref(),
        Some(&b"{\"a\":1}"[..])
    );
}

#[test]
fn blocking_facade_runs_middleware_pipeline_and_returns_response() {
    use vidalia::Client;

    let seen = Arc::new(Mutex::new(None::<(Method, String, String)>));
    let seen_handler = seen.clone();
    let handler = handler_fn(move |req: Request, _opts: Options| {
        let seen = seen_handler.clone();
        async move {
            let method = req.method().clone();
            let uri = req.uri().to_string();
            let test_header = req
                .headers()
                .get("x-test")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("")
                .to_string();
            let body = req.into_body().collect().await?;
            *seen.lock().unwrap() = Some((
                method,
                uri,
                String::from_utf8_lossy(&body).into_owned(),
            ));
            let mut resp = CoreResponse::new(StatusCode::CREATED, "created");
            resp.headers_mut()
                .insert(header::CONTENT_TYPE, HeaderValue::from_static("text/plain"));
            resp.headers_mut().insert(
                header::HeaderName::from_static("x-test"),
                HeaderValue::from_str(&test_header).expect("ascii header"),
            );
            Ok::<_, CoreError>(resp)
        }
    });

    let client = Client::builder()
        .base_uri("https://example.test/api/")
        .expect("base uri")
        .handler(handler)
        .build()
        .expect("client");

    let resp = client
        .post("items?draft=1")
        .header("X-Test", "yes")
        .expect("header")
        .body("data")
        .send()
        .expect("blocking send");
    assert_eq!(resp.status(), StatusCode::CREATED);
    assert_eq!(resp.headers().get(header::CONTENT_TYPE).unwrap(), "text/plain");
    assert_eq!(resp.text().expect("text"), "created");
    let (method, uri, body) = seen.lock().unwrap().clone().expect("handler seen");
    assert_eq!(method, Method::POST);
    assert_eq!(uri, "https://example.test/api/items?draft=1");
    assert_eq!(body, "data");
}

#[test]
fn blocking_facade_http_error_retains_sync_response() {
    use vidalia::Client;

    let handler = handler_fn(|_req: Request, _opts: Options| async move {
        Ok::<_, CoreError>(CoreResponse::new(StatusCode::NOT_FOUND, "nope"))
    });
    let client = Client::builder()
        .handler(handler)
        .build()
        .expect("client");
    let err = client
        .get("https://example.test/missing")
        .send()
        .expect_err("404 must be an error");
    assert_eq!(err.status(), Some(StatusCode::NOT_FOUND));
    assert_eq!(err.response().and_then(|r| r.text().ok()).as_deref(), Some("nope"));
}

#[cfg(feature = "hyper")]
#[test]
fn blocking_client_makes_real_http_request() {
    use vidalia::Client;

    let addr = spawn_one_shot_server(
        b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\nContent-Type: text/plain\r\nConnection: close\r\n\r\nhello",
    );
    let client = Client::new();
    let resp = client
        .get(format!("http://{addr}/sync-real"))
        .send()
        .expect("real blocking request");
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(resp.text().expect("text"), "hello");
}

#[cfg(feature = "hyper")]
#[tokio::test]
async fn async_client_makes_real_http_request() {
    let addr = spawn_one_shot_server(
        b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\nContent-Type: text/plain\r\nConnection: close\r\n\r\nhello",
    );
    let client = AsyncClient::new();
    let resp = client
        .get(format!("http://{addr}/async-real"))
        .send()
        .await
        .expect("real async request");
    assert_eq!(resp.status(), StatusCode::OK);
    assert_eq!(resp.text().await.expect("text"), "hello");
}
