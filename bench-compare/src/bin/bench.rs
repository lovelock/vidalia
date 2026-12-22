//! Load generator comparing vidalia against reqwest over real HTTP/1.1.
//!
//! Usage:
//!   bench --client vidalia|reqwest --mode async|sync \
//!         --url http://127.0.0.1:8080/small --concurrency 16 \
//!         --duration 5 --warmup 1 --threads 2 [--minimal]

use std::future::Future;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;

const USAGE: &str = "usage: bench --client vidalia|reqwest --mode async|sync --url URL \
--concurrency N --duration SECONDS --warmup SECONDS --threads N [--minimal] \
[--matched] [--no-redirect] [--preparsed-url] [--only-layer NAME]";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ClientKind {
    Vidalia,
    Reqwest,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mode {
    Async,
    Sync,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum MethodKind {
    Get,
    Post,
}

#[derive(Clone, Debug)]
struct Args {
    client: ClientKind,
    mode: Mode,
    method: MethodKind,
    minimal: bool,
    matched: bool,
    no_redirect: bool,
    preparsed_url: bool,
    only_layer: Option<String>,
    url: String,
    body_size: usize,
    concurrency: usize,
    duration: Duration,
    warmup: Duration,
    threads: usize,
}

fn parse_args() -> Result<Args, String> {
    let mut args = Args {
        client: ClientKind::Vidalia,
        mode: Mode::Async,
        method: MethodKind::Get,
        minimal: false,
        matched: false,
        no_redirect: false,
        preparsed_url: false,
        only_layer: None,
        url: "http://127.0.0.1:8080/small".to_string(),
        body_size: 1024,
        concurrency: 1,
        duration: Duration::from_secs(5),
        warmup: Duration::from_secs(1),
        threads: 2,
    };

    let raw: Vec<String> = std::env::args().skip(1).collect();
    let mut i = 0;
    while i < raw.len() {
        let flag = raw[i].as_str();
        i += 1;
        match flag {
            "-h" | "--help" => {
                println!("{USAGE}");
                std::process::exit(0);
            }
            "--minimal" => match raw.get(i).map(String::as_str) {
                Some("true") => {
                    args.minimal = true;
                    i += 1;
                }
                Some("false") => {
                    args.minimal = false;
                    i += 1;
                }
                _ => args.minimal = true,
            },
            "--matched" => args.matched = true,
            "--no-redirect" => args.no_redirect = true,
            "--preparsed-url" => args.preparsed_url = true,
            _ => {
                let value = raw
                    .get(i)
                    .ok_or_else(|| format!("missing value for {flag}"))?;
                i += 1;
                match flag {
                    "--client" => {
                        args.client = match value.as_str() {
                            "vidalia" => ClientKind::Vidalia,
                            "reqwest" => ClientKind::Reqwest,
                            other => return Err(format!("unknown client: {other}")),
                        };
                    }
                    "--mode" => {
                        args.mode = match value.as_str() {
                            "async" => Mode::Async,
                            "sync" => Mode::Sync,
                            other => return Err(format!("unknown mode: {other}")),
                        };
                    }
                    "--method" => {
                        args.method = match value.as_str() {
                            "get" | "GET" => MethodKind::Get,
                            "post" | "POST" => MethodKind::Post,
                            other => return Err(format!("unknown method: {other}")),
                        };
                    }
                    "--body-size" => {
                        args.body_size = value
                            .parse()
                            .map_err(|_| format!("invalid body-size: {value}"))?;
                    }
                    "--url" => args.url = value.clone(),
                    "--only-layer" => args.only_layer = Some(value.clone()),
                    "--concurrency" => {
                        args.concurrency = value
                            .parse()
                            .map_err(|_| format!("invalid concurrency: {value}"))?;
                    }
                    "--duration" => {
                        let seconds: f64 = value
                            .parse()
                            .map_err(|_| format!("invalid duration: {value}"))?;
                        args.duration = Duration::from_secs_f64(seconds.max(0.0));
                    }
                    "--warmup" => {
                        let seconds: f64 = value
                            .parse()
                            .map_err(|_| format!("invalid warmup: {value}"))?;
                        args.warmup = Duration::from_secs_f64(seconds.max(0.0));
                    }
                    "--threads" => {
                        args.threads = value
                            .parse()
                            .map_err(|_| format!("invalid threads: {value}"))?;
                    }
                    other => return Err(format!("unknown flag: {other}")),
                }
            }
        }
    }
    if args.concurrency == 0 {
        return Err("concurrency must be greater than zero".to_string());
    }
    if args.threads == 0 {
        return Err("threads must be greater than zero".to_string());
    }
    if args.matched && (args.minimal || args.no_redirect || args.only_layer.is_some()) {
        return Err(
            "--matched cannot be combined with --minimal/--no-redirect/--only-layer".to_string(),
        );
    }
    Ok(args)
}

#[derive(Default)]
struct WorkerStats {
    latencies_ns: Vec<u64>,
    bytes: u64,
    errors: u64,
    first_error: Option<String>,
}

impl WorkerStats {
    fn record(&mut self, result: Result<usize, String>, elapsed: Duration) {
        match result {
            Ok(bytes) => {
                self.latencies_ns.push(elapsed.as_nanos() as u64);
                self.bytes += bytes as u64;
            }
            Err(error) => {
                self.errors += 1;
                if self.first_error.is_none() {
                    self.first_error = Some(error);
                }
            }
        }
    }

    fn merge(&mut self, other: WorkerStats) {
        self.latencies_ns.extend(other.latencies_ns);
        self.bytes += other.bytes;
        self.errors += other.errors;
        if self.first_error.is_none() {
            self.first_error = other.first_error;
        }
    }
}

#[derive(Clone, Copy, Default)]
struct Usage {
    cpu_s: f64,
    max_rss_kb: i64,
}

fn usage() -> Usage {
    let mut ru: libc::rusage = unsafe { std::mem::zeroed() };
    let rc = unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut ru) };
    if rc != 0 {
        return Usage::default();
    }
    let cpu_s = ru.ru_utime.tv_sec as f64
        + ru.ru_utime.tv_usec as f64 / 1_000_000.0
        + ru.ru_stime.tv_sec as f64
        + ru.ru_stime.tv_usec as f64 / 1_000_000.0;
    Usage {
        cpu_s,
        max_rss_kb: ru.ru_maxrss as i64,
    }
}

async fn run_async_load<F, Fut>(
    concurrency: usize,
    duration: Duration,
    request: Arc<F>,
) -> (WorkerStats, Duration)
where
    F: Fn() -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<usize, String>> + Send + 'static,
{
    let start = Instant::now();
    let deadline = start + duration;
    let mut handles = Vec::with_capacity(concurrency);
    for _ in 0..concurrency {
        let request = Arc::clone(&request);
        handles.push(tokio::spawn(async move {
            let mut local = WorkerStats::default();
            while Instant::now() < deadline {
                let request_start = Instant::now();
                let result = request().await;
                local.record(result, request_start.elapsed());
                if local.errors >= 1000 {
                    break;
                }
            }
            local
        }));
    }
    let mut total = WorkerStats::default();
    for handle in handles {
        total.merge(handle.await.expect("async worker panicked"));
    }
    (total, start.elapsed())
}

fn run_blocking_load<F>(
    concurrency: usize,
    duration: Duration,
    request: Arc<F>,
) -> (WorkerStats, Duration)
where
    F: Fn() -> Result<usize, String> + Send + Sync + 'static,
{
    let start = Instant::now();
    let deadline = start + duration;
    let mut handles = Vec::with_capacity(concurrency);
    for _ in 0..concurrency {
        let request = Arc::clone(&request);
        handles.push(std::thread::spawn(move || {
            let mut local = WorkerStats::default();
            while Instant::now() < deadline {
                let request_start = Instant::now();
                let result = request();
                local.record(result, request_start.elapsed());
                if local.errors >= 1000 {
                    break;
                }
            }
            local
        }));
    }
    let mut total = WorkerStats::default();
    for handle in handles {
        total.merge(handle.join().expect("blocking worker panicked"));
    }
    (total, start.elapsed())
}

fn percentile(sorted: &[u64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let rank = ((p / 100.0) * sorted.len() as f64).ceil() as usize;
    let index = rank.saturating_sub(1).min(sorted.len() - 1);
    sorted[index] as f64 / 1000.0
}

fn path_of(url: &str) -> String {
    let path = url
        .splitn(4, '/')
        .nth(3)
        .map(|rest| format!("/{rest}"))
        .unwrap_or_else(|| "/".to_string());
    path.replace(' ', "_")
}

fn client_label(args: &Args) -> String {
    if let Some(layer) = &args.only_layer {
        return format!("vidalia-only-{layer}");
    }
    match args.client {
        ClientKind::Vidalia if args.minimal => "vidalia-minimal".to_string(),
        ClientKind::Vidalia if args.matched => "vidalia-matched".to_string(),
        ClientKind::Vidalia if args.no_redirect => "vidalia-default-no-redirect".to_string(),
        ClientKind::Vidalia => "vidalia-default".to_string(),
        ClientKind::Reqwest if args.minimal => "reqwest-minimal".to_string(),
        ClientKind::Reqwest if args.matched => "reqwest-matched".to_string(),
        ClientKind::Reqwest if args.no_redirect => "reqwest-no-redirect".to_string(),
        ClientKind::Reqwest if args.preparsed_url => "reqwest-preparsed-url".to_string(),
        ClientKind::Reqwest => "reqwest".to_string(),
    }
}

fn mode_label(mode: Mode) -> &'static str {
    match mode {
        Mode::Async => "async",
        Mode::Sync => "sync",
    }
}

fn method_label(method: MethodKind) -> &'static str {
    match method {
        MethodKind::Get => "get",
        MethodKind::Post => "post",
    }
}

fn print_result(args: &Args, stats: &WorkerStats, elapsed: Duration, before: Usage, after: Usage) {
    let mut latencies = stats.latencies_ns.clone();
    latencies.sort_unstable();
    let count = latencies.len();
    let total_ns: u128 = latencies.iter().map(|&value| value as u128).sum();
    let mean_us = if count == 0 {
        0.0
    } else {
        total_ns as f64 / count as f64 / 1000.0
    };
    let elapsed_s = elapsed.as_secs_f64();
    let rps = if elapsed_s > 0.0 {
        count as f64 / elapsed_s
    } else {
        0.0
    };
    let mib_s = stats.bytes as f64 / 1024.0 / 1024.0 / elapsed_s.max(1e-9);
    let cpu_s = (after.cpu_s - before.cpu_s).max(0.0);
    let cpu_pct = if elapsed_s > 0.0 {
        cpu_s / elapsed_s * 100.0
    } else {
        0.0
    };
    let rss_mib = after.max_rss_kb as f64 / 1024.0;
    let first_error = stats
        .first_error
        .as_deref()
        .unwrap_or("-")
        .replace(' ', "_");

    println!(
        "RESULT client={} mode={} method={} body_size={} path={} concurrency={} duration_s={:.3} requests={} errors={} \
rps={:.1} bytes_total={} mib_s={:.2} mean_us={:.2} p50_us={:.2} p90_us={:.2} p99_us={:.2} \
p999_us={:.2} max_us={:.2} elapsed_s={:.3} cpu_s={:.3} cpu_pct={:.1} rss_mib={:.1} first_error={}",
        client_label(args),
        mode_label(args.mode),
        method_label(args.method),
        args.body_size,
        path_of(&args.url),
        args.concurrency,
        args.duration.as_secs_f64(),
        count,
        stats.errors,
        rps,
        stats.bytes,
        mib_s,
        mean_us,
        percentile(&latencies, 50.0),
        percentile(&latencies, 90.0),
        percentile(&latencies, 99.0),
        percentile(&latencies, 99.9),
        percentile(&latencies, 100.0),
        elapsed_s,
        cpu_s,
        cpu_pct,
        rss_mib,
        first_error
    );
}

async fn measure_async<F, Fut>(
    args: &Args,
    request: Arc<F>,
) -> Result<(), Box<dyn std::error::Error>>
where
    F: Fn() -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<usize, String>> + Send + 'static,
{
    if !args.warmup.is_zero() {
        let (warmup, _) = run_async_load(args.concurrency, args.warmup, Arc::clone(&request)).await;
        if warmup.errors > 0 {
            eprintln!(
                "warning: warmup had {} errors (first: {})",
                warmup.errors,
                warmup.first_error.as_deref().unwrap_or("-")
            );
        }
    }
    let before = usage();
    let (stats, elapsed) = run_async_load(args.concurrency, args.duration, request).await;
    let after = usage();
    print_result(args, &stats, elapsed, before, after);
    Ok(())
}

fn measure_blocking<F>(args: &Args, request: Arc<F>) -> Result<(), Box<dyn std::error::Error>>
where
    F: Fn() -> Result<usize, String> + Send + Sync + 'static,
{
    if !args.warmup.is_zero() {
        let (warmup, _) = run_blocking_load(args.concurrency, args.warmup, Arc::clone(&request));
        if warmup.errors > 0 {
            eprintln!(
                "warning: warmup had {} errors (first: {})",
                warmup.errors,
                warmup.first_error.as_deref().unwrap_or("-")
            );
        }
    }
    let before = usage();
    let (stats, elapsed) = run_blocking_load(args.concurrency, args.duration, request);
    let after = usage();
    print_result(args, &stats, elapsed, before, after);
    Ok(())
}

fn run_async(args: &Args) -> Result<(), Box<dyn std::error::Error>> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(args.threads)
        .enable_all()
        .build()?;
    runtime.block_on(async {
        match args.client {
            ClientKind::Vidalia => {
                let mut builder = vidalia::AsyncClient::builder().timeout(Duration::from_secs(30));
                if args.minimal {
                    builder = builder.without_default_middleware();
                }
                if args.matched {
                    // Align with reqwest's default behavior: do not turn 4xx/5xx
                    // into errors automatically. Redirect(5), Decompress and the
                    // (inactive, no store) Cookies layer stay enabled.
                    builder = builder.http_errors(false);
                }
                if args.no_redirect {
                    builder = builder.redirect(vidalia::RedirectPolicy::disabled());
                }
                if let Some(layer) = args.only_layer.as_deref() {
                    builder = builder.without_default_middleware();
                    builder = match layer {
                        "http_errors" => builder.push(vidalia::middleware::HttpErrors::new()),
                        "retry" => builder.push(vidalia::middleware::Retry::new()),
                        "redirect" => builder.push(vidalia::middleware::Redirect::new()),
                        "cookies" => builder.push(vidalia::middleware::Cookies::new()),
                        "decompress" => builder.push(vidalia::middleware::Decompress::new()),
                        other => return Err(format!("unknown layer: {other}").into()),
                    };
                }
                let client = Arc::new(builder.build()?);
                let url = args.url.clone();
                let method = args.method;
                let body = Bytes::from(vec![b'x'; args.body_size]);
                let request = Arc::new(move || {
                    let client = Arc::clone(&client);
                    let url = url.clone();
                    let body = body.clone();
                    async move {
                        let builder = match method {
                            MethodKind::Get => client.get(url),
                            MethodKind::Post => client.post(url).body(body),
                        };
                        let response = builder
                            .send()
                            .await
                            .map_err(|error| format!("request error: {error}"))?;
                        let status = response.status();
                        if !status.is_success() {
                            return Err(format!("unexpected status {status}"));
                        }
                        let body = response
                            .bytes()
                            .await
                            .map_err(|error| format!("body error: {error}"))?;
                        Ok(body.len())
                    }
                });
                measure_async(args, request).await?;
            }
            ClientKind::Reqwest => {
                let mut reqwest_builder = reqwest::Client::builder()
                    .timeout(Duration::from_secs(30))
                    .no_proxy();
                if args.minimal || args.no_redirect {
                    reqwest_builder = reqwest_builder.redirect(reqwest::redirect::Policy::none());
                } else if args.matched {
                    reqwest_builder =
                        reqwest_builder.redirect(reqwest::redirect::Policy::limited(5));
                }
                let client = Arc::new(reqwest_builder.build()?);
                let url = args.url.clone();
                let parsed_url = if args.preparsed_url {
                    Some(reqwest::Url::parse(&args.url)?)
                } else {
                    None
                };
                let method = args.method;
                let body = Bytes::from(vec![b'x'; args.body_size]);
                let request = Arc::new(move || {
                    let client = Arc::clone(&client);
                    let url = url.clone();
                    let parsed_url = parsed_url.clone();
                    let body = body.clone();
                    async move {
                        let builder = match (method, parsed_url) {
                            (MethodKind::Get, Some(url)) => client.get(url),
                            (MethodKind::Post, Some(url)) => client.post(url).body(body),
                            (MethodKind::Get, None) => client.get(url),
                            (MethodKind::Post, None) => client.post(url).body(body),
                        };
                        let response = builder
                            .send()
                            .await
                            .map_err(|error| format!("request error: {error}"))?;
                        let status = response.status();
                        if !status.is_success() {
                            return Err(format!("unexpected status {status}"));
                        }
                        let body = response
                            .bytes()
                            .await
                            .map_err(|error| format!("body error: {error}"))?;
                        Ok(body.len())
                    }
                });
                measure_async(args, request).await?;
            }
        }
        Ok::<(), Box<dyn std::error::Error>>(())
    })
}

fn run_sync(args: &Args) -> Result<(), Box<dyn std::error::Error>> {
    match args.client {
        ClientKind::Vidalia => {
            let mut builder = vidalia::Client::builder().timeout(Duration::from_secs(30));
            if args.minimal {
                builder = builder.without_default_middleware();
            }
            if args.matched {
                // Align with reqwest's default behavior: do not turn 4xx/5xx
                // into errors automatically. Redirect(5), Decompress and the
                // (inactive, no store) Cookies layer stay enabled.
                builder = builder.http_errors(false);
            }
            if args.no_redirect {
                builder = builder.redirect(vidalia::RedirectPolicy::disabled());
            }
            if let Some(layer) = args.only_layer.as_deref() {
                builder = builder.without_default_middleware();
                builder = match layer {
                    "http_errors" => builder.push(vidalia::middleware::HttpErrors::new()),
                    "retry" => builder.push(vidalia::middleware::Retry::new()),
                    "redirect" => builder.push(vidalia::middleware::Redirect::new()),
                    "cookies" => builder.push(vidalia::middleware::Cookies::new()),
                    "decompress" => builder.push(vidalia::middleware::Decompress::new()),
                    other => return Err(format!("unknown layer: {other}").into()),
                };
            }
            let client = builder.build()?;
            let url = args.url.clone();
            let method = args.method;
            let body = Bytes::from(vec![b'x'; args.body_size]);
            let request = Arc::new(move || {
                let builder = match method {
                    MethodKind::Get => client.get(url.clone()),
                    MethodKind::Post => client.post(url.clone()).body(body.clone()),
                };
                let response = builder
                    .send()
                    .map_err(|error| format!("request error: {error}"))?;
                let status = response.status();
                if !status.is_success() {
                    return Err(format!("unexpected status {status}"));
                }
                let body = response
                    .bytes()
                    .map_err(|error| format!("body error: {error}"))?;
                Ok(body.len())
            });
            measure_blocking(args, request)?;
        }
        ClientKind::Reqwest => {
            let mut reqwest_builder = reqwest::blocking::Client::builder()
                .timeout(Duration::from_secs(30))
                .no_proxy();
            if args.minimal || args.no_redirect {
                reqwest_builder = reqwest_builder.redirect(reqwest::redirect::Policy::none());
            } else if args.matched {
                reqwest_builder = reqwest_builder.redirect(reqwest::redirect::Policy::limited(5));
            }
            let client = reqwest_builder.build()?;
            let url = args.url.clone();
            let parsed_url = if args.preparsed_url {
                Some(reqwest::Url::parse(&args.url)?)
            } else {
                None
            };
            let method = args.method;
            let body = Bytes::from(vec![b'x'; args.body_size]);
            let request = Arc::new(move || {
                let parsed_url = parsed_url.clone();
                let url = url.clone();
                let body = body.clone();
                let builder = match (method, parsed_url) {
                    (MethodKind::Get, Some(url)) => client.get(url),
                    (MethodKind::Post, Some(url)) => client.post(url).body(body),
                    (MethodKind::Get, None) => client.get(url),
                    (MethodKind::Post, None) => client.post(url).body(body),
                };
                let response = builder
                    .send()
                    .map_err(|error| format!("request error: {error}"))?;
                let status = response.status();
                if !status.is_success() {
                    return Err(format!("unexpected status {status}"));
                }
                let body = response
                    .bytes()
                    .map_err(|error| format!("body error: {error}"))?;
                Ok(body.len())
            });
            measure_blocking(args, request)?;
        }
    }
    Ok(())
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = match parse_args() {
        Ok(args) => args,
        Err(message) => {
            eprintln!("error: {message}\n{USAGE}");
            std::process::exit(2);
        }
    };
    match args.mode {
        Mode::Async => run_async(&args),
        Mode::Sync => run_sync(&args),
    }
}
