#![cfg(feature = "blocking")]

use std::sync::{Arc, Mutex};
#[cfg(feature = "retry")]
use std::time::Duration;

use bytes::Bytes;
use futures_util::future::BoxFuture;
use http::{header, HeaderValue, Method, StatusCode};
use vidalia::core::Response;
use vidalia::middleware::{async_trait, Handler, Next, Request};
use vidalia::{AsyncClient, Body, Client, Options, RedirectPolicy, Sink};

type HandlerResult = vidalia::Result<Response>;

#[derive(Clone, Debug)]
struct RecordedRequest {
    method: Method,
    uri: http::Uri,
    headers: http::HeaderMap,
    body: Option<bytes::Bytes>,
}

#[derive(Clone)]
struct MockHandler {
    responder: Arc<dyn Fn(Request, Options) -> BoxFuture<'static, HandlerResult> + Send + Sync>,
    requests: Arc<Mutex<Vec<RecordedRequest>>>,
}

impl MockHandler {
    fn handler<F, Fut>(f: F) -> Self
    where
        F: Fn(Request, Options) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = HandlerResult> + Send + 'static,
    {
        Self {
            responder: Arc::new(move |req, opts| Box::pin(f(req, opts))),
            requests: Arc::new(Mutex::new(Vec::new())),
        }
    }

    fn ok(body: impl Into<Body>) -> Self {
        let body: Bytes = match body.into() {
            Body::Empty => Bytes::new(),
            Body::Bytes(bytes) => bytes,
            Body::Stream(_) => panic!("MockHandler::ok requires a replayable body"),
        };
        Self::handler(move |_, _| {
            let body = body.clone();
            async move {
                let mut resp = Response::new(StatusCode::OK, body);
                resp.headers_mut().insert(
                    header::CONTENT_TYPE,
                    HeaderValue::from_static("text/plain; charset=utf-8"),
                );
                Ok(resp)
            }
        })
    }

    fn new(response: Response) -> Self {
        let body: Bytes = match response.body().try_clone().expect("replayable body") {
            Body::Empty => Bytes::new(),
            Body::Bytes(body) => body,
            Body::Stream(_) => unreachable!("try_clone never returns Stream"),
        };
        let (status, headers, extensions, version) = (
            response.status(),
            response.headers().clone(),
            response.extensions().clone(),
            response.version(),
        );
        Self::handler(move |_, _| {
            let body = body.clone();
            let headers = headers.clone();
            let extensions = extensions.clone();
            async move {
                Ok(Response::from_parts(
                    status,
                    headers,
                    Body::Bytes(body),
                    extensions,
                    version,
                ))
            }
        })
    }

    fn record_requests(&self) -> Arc<Mutex<Vec<RecordedRequest>>> {
        self.requests.clone()
    }
}

#[async_trait]
impl Handler for MockHandler {
    async fn handle(&self, req: Request, opts: Options) -> HandlerResult {
        self.requests.lock().unwrap().push(RecordedRequest {
            method: req.method().clone(),
            uri: req.uri().clone(),
            headers: req.headers().clone(),
            body: match req.body() {
                Body::Empty => Some(bytes::Bytes::new()),
                Body::Bytes(b) => Some(b.clone()),
                Body::Stream(_) => None,
            },
        });
        (self.responder)(req, opts).await
    }
}
#[cfg(feature = "retry")]
use vidalia::RetryPolicy;

fn test_client(handler: MockHandler) -> Client {
    Client::builder()
        .base_uri("https://example.test/api/")
        .expect("valid base uri")
        .handler(handler)
        .build()
        .expect("client builds")
}

#[test]
fn blocking_get_resolves_uri_merges_headers_and_query() {
    let mock = MockHandler::ok("hello");
    let recorded = mock.record_requests();
    let client = Client::builder()
        .base_uri("https://example.test/api/")
        .expect("base uri")
        .default_header("x-default", "one")
        .expect("default header")
        .default_header("x-replaced", "default")
        .expect("default header")
        .handler(mock)
        .build()
        .expect("client");

    let response = client
        .get("users?existing=1")
        .header("x-request", "yes")
        .expect("request header")
        .header("x-replaced", "request")
        .expect("request header")
        .query([("page", "2"), ("q", "a b")])
        .send()
        .expect("response");

    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.text().expect("text"), "hello");

    let requests = recorded.lock().expect("recorded requests");
    assert_eq!(requests.len(), 1);
    let req = &requests[0];
    assert_eq!(req.method, Method::GET);
    assert_eq!(
        req.uri.to_string(),
        "https://example.test/api/users?existing=1&page=2&q=a+b"
    );
    assert_eq!(
        req.headers.get("x-default"),
        Some(&HeaderValue::from_static("one"))
    );
    assert_eq!(
        req.headers.get("x-request"),
        Some(&HeaderValue::from_static("yes"))
    );
    assert_eq!(
        req.headers.get("x-replaced"),
        Some(&HeaderValue::from_static("request"))
    );
}

#[test]
fn blocking_form_and_json_requests_write_bodies() {
    let mock = MockHandler::ok("");
    let recorded = mock.record_requests();
    let client = test_client(mock);

    client
        .post("form")
        .form([("name", "adar"), ("role", "admin")])
        .send()
        .expect("form response");

    #[cfg(feature = "json")]
    client
        .post("json")
        .json(&serde_json::json!({"name": "adar", "count": 2}))
        .expect("json value")
        .send()
        .expect("json response");

    let requests = recorded.lock().expect("recorded requests");
    #[cfg(feature = "json")]
    assert_eq!(requests.len(), 2);
    #[cfg(not(feature = "json"))]
    assert_eq!(requests.len(), 1);
    assert_eq!(
        requests[0].headers.get(header::CONTENT_TYPE),
        Some(&HeaderValue::from_static(
            "application/x-www-form-urlencoded"
        ))
    );
    assert_eq!(
        requests[0].body.as_deref(),
        Some(b"name=adar&role=admin".as_slice())
    );
    #[cfg(feature = "json")]
    {
        assert_eq!(
            requests[1].headers.get(header::CONTENT_TYPE),
            Some(&HeaderValue::from_static("application/json"))
        );
        assert_eq!(
            requests[1].body.as_deref(),
            Some(br#"{"count":2,"name":"adar"}"#.as_slice())
        );
    }
}

#[test]
fn http_errors_default_on_and_opt_out() {
    let mock = MockHandler::handler(|_, _| async {
        let mut resp = Response::new(StatusCode::NOT_FOUND, "missing");
        resp.headers_mut()
            .insert(header::CONTENT_TYPE, HeaderValue::from_static("text/plain"));
        Ok(resp)
    });
    let client = test_client(mock);

    let err = client
        .get("/missing")
        .send()
        .expect_err("default http_errors turns 404 into an error");
    assert_eq!(err.status(), Some(StatusCode::NOT_FOUND));
    assert_eq!(
        err.response().expect("response retained").status(),
        StatusCode::NOT_FOUND
    );

    let response = client
        .get("/missing")
        .http_errors(false)
        .send()
        .expect("disabled http_errors returns 404");
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    assert_eq!(response.text().expect("text"), "missing");
}

#[test]
fn middleware_onion_order_short_circuit_and_extensions() {
    let events = Arc::new(Mutex::new(Vec::<&'static str>::new()));
    let mock = MockHandler::handler(|req, _| async move {
        assert_eq!(
            req.extensions().get::<u32>().copied(),
            Some(7),
            "request extension reaches handler"
        );
        let mut resp = Response::new(StatusCode::OK, "body");
        resp.extensions_mut().insert(99_u32);
        Ok(resp)
    });

    let inner_events = events.clone();
    let outer_events = events.clone();
    let client = Client::builder()
        .base_uri("https://example.test")
        .expect("base uri")
        .push_fn(move |req, opts, next: Next| {
            let events = inner_events.clone();
            async move {
                events.lock().unwrap().push("inner-before");
                let resp = next.run(req, opts).await?;
                events.lock().unwrap().push("inner-after");
                Ok(resp)
            }
        })
        .push_fn(move |req, opts, next: Next| {
            let events = outer_events.clone();
            async move {
                events.lock().unwrap().push("outer-before");
                let resp = next.run(req, opts).await?;
                events.lock().unwrap().push("outer-after");
                Ok(resp)
            }
        })
        .handler(mock)
        .build()
        .expect("client");

    let resp = client.get("/ok").extension(7_u32).send().expect("response");
    assert_eq!(resp.extensions().get::<u32>().copied(), Some(99));
    assert_eq!(
        *events.lock().unwrap(),
        vec!["inner-before", "outer-before", "outer-after", "inner-after"]
    );

    // A middleware can short-circuit the onion without invoking the handler.
    let handler = MockHandler::handler(|_, _| async {
        panic!("handler must not be called when a middleware short-circuits");
    });
    let recorded = handler.record_requests();
    let client = Client::builder()
        .base_uri("https://example.test")
        .expect("base uri")
        .push_fn(|_req: Request, _opts: Options, _next: Next| async {
            Ok(Response::empty(StatusCode::NO_CONTENT))
        })
        .handler(handler)
        .build()
        .expect("client");
    let resp = client.get("/blocked").send().expect("short-circuit");
    assert_eq!(resp.status(), StatusCode::NO_CONTENT);
    assert!(recorded.lock().unwrap().is_empty());
}

#[cfg(feature = "retry")]
#[test]
fn retry_repeats_retryable_status_and_records_count() {
    let calls = Arc::new(Mutex::new(0_usize));
    let call_count = calls.clone();
    let mock = MockHandler::handler(move |_, _| {
        let call_count = call_count.clone();
        async move {
            let mut n = call_count.lock().unwrap();
            *n += 1;
            if *n < 3 {
                let mut resp = Response::empty(StatusCode::SERVICE_UNAVAILABLE);
                resp.headers_mut()
                    .insert("retry-after", HeaderValue::from_static("0"));
                Ok(resp)
            } else {
                Ok(Response::new(StatusCode::OK, "recovered"))
            }
        }
    });
    let recorded = mock.record_requests();
    let policy = RetryPolicy::exponential(3)
        .base_delay(Duration::ZERO)
        .jitter(false);
    let client = Client::builder()
        .base_uri("https://example.test")
        .expect("base uri")
        .retry(policy)
        .handler(mock)
        .build()
        .expect("client");

    let resp = client.get("/flaky").send().expect("eventually succeeds");
    assert_eq!(resp.text().expect("text"), "recovered");
    assert_eq!(recorded.lock().unwrap().len(), 3);
    let count = resp
        .extensions()
        .get::<vidalia::middleware::RetryCount>()
        .expect("retry count");
    assert_eq!(count.count(), 2);
}

#[cfg(feature = "redirect")]
#[test]
fn redirect_303_rewrites_post_to_get_and_strips_body() {
    let mock = MockHandler::handler(|req, _| async move {
        if req.uri().path().ends_with("/from") {
            let mut resp = Response::empty(StatusCode::SEE_OTHER);
            resp.headers_mut()
                .insert(header::LOCATION, HeaderValue::from_static("to"));
            Ok(resp)
        } else {
            Ok(Response::new(StatusCode::OK, "redirected"))
        }
    });
    let recorded = mock.record_requests();
    let client = test_client(mock);

    let resp = client
        .post("from")
        .body("payload")
        .send()
        .expect("redirect succeeds");
    assert_eq!(resp.text().expect("text"), "redirected");
    let requests = recorded.lock().unwrap();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0].method, Method::POST);
    assert_eq!(requests[0].body.as_deref(), Some(b"payload".as_slice()));
    assert_eq!(requests[1].method, Method::GET);
    assert_eq!(requests[1].uri.path(), "/api/to");
    assert_eq!(requests[1].body.as_deref(), Some(b"".as_slice()));
}

#[cfg(feature = "cookies")]
#[test]
fn cookie_store_persists_set_cookie_across_requests() {
    let mock = MockHandler::handler(|req, _| async move {
        let mut resp = Response::new(StatusCode::OK, "ok");
        if req.uri().path().ends_with("/login") {
            resp.headers_mut().insert(
                header::SET_COOKIE,
                HeaderValue::from_static("sid=abc; Path=/; HttpOnly"),
            );
        }
        Ok(resp)
    });
    let recorded = mock.record_requests();
    let store = Arc::new(vidalia::middleware::MemoryCookieStore::new());
    let client = Client::builder()
        .base_uri("https://example.test")
        .expect("base uri")
        .cookie_store(store.clone())
        .handler(mock)
        .build()
        .expect("client");

    client.get("/login").send().expect("login response");
    client.get("/me").send().expect("me response");
    assert!(!store.is_empty(), "cookie was stored");

    let requests = recorded.lock().unwrap();
    assert_eq!(requests.len(), 2);
    assert!(requests[0].headers.get(header::COOKIE).is_none());
    assert_eq!(
        requests[1].headers.get(header::COOKIE),
        Some(&HeaderValue::from_static("sid=abc"))
    );
}

#[test]
fn sink_drains_and_clears_the_response_body() {
    let mock = MockHandler::handler(|_, _| async {
        let body = Body::from_stream(futures_util::stream::iter(vec![
            Ok(bytes::Bytes::from_static(b"hello ")),
            Ok(bytes::Bytes::from_static(b"world")),
        ]));
        Ok(Response::new(StatusCode::OK, body))
    });
    let client = test_client(mock);
    let sink = Sink::memory();

    let mut resp = client
        .get("/stream")
        .sink(sink.clone())
        .send()
        .expect("streamed response");
    assert_eq!(sink.bytes(), b"hello world");
    assert_eq!(resp.status(), StatusCode::OK);
    assert!(resp.body_mut().is_empty(), "sink consumed the body");
}

#[cfg(any(feature = "gzip", feature = "decompress"))]
#[test]
fn decompress_gzip_streaming_response() {
    use tokio::io::AsyncWriteExt;

    let mock = MockHandler::handler(|_, _| async {
        let mut encoder = async_compression::tokio::write::GzipEncoder::new(Vec::new());
        encoder
            .write_all(b"compressed payload")
            .await
            .expect("write gzip input");
        encoder.shutdown().await.expect("finish gzip");
        let compressed = encoder.into_inner();
        let mut resp = Response::new(StatusCode::OK, Body::from_bytes(compressed));
        resp.headers_mut()
            .insert(header::CONTENT_ENCODING, HeaderValue::from_static("gzip"));
        Ok(resp)
    });
    let client = test_client(mock);

    let resp = client.get("/gzip").send().expect("gzip response");
    assert_eq!(resp.text().expect("decoded text"), "compressed payload");
}

#[cfg(feature = "history")]
#[test]
fn history_records_requests_when_pushed() {
    let mock = MockHandler::ok("ok");
    let history = vidalia::middleware::History::with_bodies();
    let client = Client::builder()
        .base_uri("https://example.test")
        .expect("base uri")
        .push(history.clone())
        .handler(mock)
        .build()
        .expect("client");

    client.post("/one").body("abc").send().expect("response");
    let snapshots = history.records();
    assert_eq!(snapshots.len(), 1);
    assert_eq!(snapshots[0].method(), &Method::POST);
    assert_eq!(snapshots[0].uri().path(), "/one");
    assert_eq!(
        snapshots[0].body().map(|b| b.as_ref()),
        Some(b"abc".as_slice())
    );
}

#[tokio::test]
async fn async_and_blocking_clients_share_behavior() {
    let response = Response::new(StatusCode::OK, "same");
    let mock = MockHandler::new(response);
    let async_client = AsyncClient::builder()
        .base_uri("https://example.test")
        .expect("base uri")
        .handler(mock)
        .build()
        .expect("async client");
    let text = async_client
        .get("/same")
        .send()
        .await
        .expect("async response")
        .text()
        .await
        .expect("text");
    assert_eq!(text, "same");

    // The blocking client owns its own background runtime and must not panic
    // when called from inside another Tokio runtime.
    let mock = MockHandler::ok("blocking");
    let sync_client = test_client(mock);
    let response = sync_client.get("/sync").send().expect("blocking response");
    assert_eq!(response.text().expect("text"), "blocking");
}

#[test]
fn redirect_policy_none_returns_3xx_without_following() {
    let mock = MockHandler::handler(|_, _| async {
        let mut resp = Response::empty(StatusCode::FOUND);
        resp.headers_mut()
            .insert(header::LOCATION, HeaderValue::from_static("/next"));
        Ok(resp)
    });
    let recorded = mock.record_requests();
    let client = Client::builder()
        .base_uri("https://example.test")
        .expect("base uri")
        .redirect(RedirectPolicy::disabled())
        .handler(mock)
        .build()
        .expect("client");

    let resp = client.get("/start").send().expect("response");
    assert_eq!(resp.status(), StatusCode::FOUND);
    assert_eq!(recorded.lock().unwrap().len(), 1);
}
