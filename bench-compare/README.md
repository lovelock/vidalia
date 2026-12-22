# vidalia vs reqwest containerized benchmark

This directory is a standalone benchmark crate (not part of the `vidalia` package
build). It compares `vidalia` against `reqwest` over real HTTP/1.1 loopback traffic
with both the server and the load generator running in Podman containers.

## Equal-condition cohorts

The comparison is run under two matched configurations:

1. **minimal** — neither client enables optional middleware:
   - `vidalia`: `ClientBuilder::without_default_middleware()`
     (`vidalia-minimal`)
   - `reqwest`: `default-features = false, features = ["blocking"]`,
     `redirect(Policy::none())`, no decompression/cookie features
     (`reqwest-minimal`)
2. **matched** — equivalent common middleware capabilities enabled on both:
   - `vidalia`: default stack with `.http_errors(false)` and no cookie store or
     retry policy: Redirect(5), Decompress (gzip/deflate/brotli/zstd), Cookies
     (feature enabled, no store), Retry (layer present, no policy), no automatic
     4xx/5xx error conversion (`vidalia-matched`)
   - `reqwest`: built with `reqwest-matched` features
     (`gzip,deflate,brotli,zstd,cookies,http2`), `redirect(Policy::limited(5))`,
     no cookie store, no retry configuration, no `error_for_status()`
     (`reqwest-matched`)

Both cohorts exercise plain HTTP/1.1; TLS is disabled/unused on both sides.
`reqwest`'s tower-based `Retry`/`FollowRedirect` wrappers are always compiled in,
so "minimal" means optional middleware/features disabled rather than removing
reqwest's internal wrappers.

## Layout

- `src/bin/server.rs` — minimal hyper 1.13 / hyper-util HTTP/1.1 keep-alive origin
  with `/small` (1 KiB), `/large` (64 KiB) and `POST /echo`.
- `src/bin/bench.rs` — load generator for `vidalia` and `reqwest`, async or
  blocking, with warmup, latency percentiles, process CPU time and max RSS.
  Flags: `--minimal` (no optional middleware), `--matched` (matched middleware
  capabilities), plus diagnostic `--no-redirect`, `--preparsed-url`,
  `--only-layer NAME`.
- `run-fair.sh` — canonical equal-condition runner. Creates a Podman pod, starts
  the server and runs both clients for each workload in `minimal` and `matched`
  cohorts.
- `run-containers.sh` — early unequal-configuration runner (vidalia default stack
  vs HTTP-only reqwest), retained for history only; conclusions must use
  `run-fair.sh` / `results/equal-results.txt`.
- `results/equal-results.txt` — raw output of the equal-condition run.
- `results/container-results*.txt`, `results/decomposition-*.txt` — earlier
  exploratory runs used for the cost breakdown, not the headline comparison.

## Environment

- Host: AMD Ryzen 5 3600 (6C/12T), Linux 7.3.9-1-cachyos, Podman 6.2.1 rootless.
- Image: `docker.io/library/rust:1-slim` (rustc/cargo 1.99.1), same image for both
  server and client.
- Server container: `--cpus 4 --memory 1g`, `SERVER_THREADS=4`.
- Client container: `--cpus 2 --memory 1g`, tokio `worker_threads=2`.
- Networking: containers run in the same Podman pod (shared network namespace), so
  traffic goes over loopback between client and server containers.
- Workload: 1 s warmup followed by 5 s measured load per case. Every case reported
  `errors=0`.

## Build and run

```sh
# From the repository root; binaries are written under bench-compare/target.
# Base build: reqwest has no optional decompression/cookie features.
cargo build --release --locked --manifest-path bench-compare/Cargo.toml --bin bench
cp bench-compare/target/release/bench bench-compare/target/release/bench-basic

# Matched build: reqwest compiled with decompression, cookies and http2 features.
cargo build --release --locked --manifest-path bench-compare/Cargo.toml \
  --features reqwest-matched --bin bench
cp bench-compare/target/release/bench bench-compare/target/release/bench-matched

cargo build --release --locked --manifest-path bench-compare/Cargo.toml --bin server
./bench-compare/run-fair.sh
```

`run-fair.sh` removes the benchmark pod on exit and writes
`results/equal-results.txt`.

## Equal-condition results (1 s warmup + 5 s measured per case)

`rps` is completed requests/second, `p50` is microseconds, `cpu us/req` is process
CPU time divided by completed requests, and `vs reqwest` is the throughput delta
relative to reqwest for the same workload and cohort.

### Minimal cohort (no optional middleware)

| Workload | Client | rps | p50 us | CPU us/req | vs reqwest |
|---|---|---:|---:|---:|---:|
| async GET /small, c=1 | reqwest-minimal | 34,243 | 27.5 | 19.95 | — |
| | vidalia-minimal | 36,725 | 25.4 | 18.24 | **+7.2%** |
| async GET /small, c=16 | reqwest-minimal | 95,972 | 157.8 | 18.93 | — |
| | vidalia-minimal | 107,071 | 141.7 | 16.57 | **+11.6%** |
| async GET /small, c=64 | reqwest-minimal | 104,635 | 600.6 | 17.20 | — |
| | vidalia-minimal | 122,233 | 517.4 | 14.61 | **+16.8%** |
| async GET /large (64 KiB), c=16 | reqwest-minimal | 70,993 | 214.3 | 24.61 | — |
| | vidalia-minimal | 73,216 | 206.6 | 23.74 | **+3.1%** |
| async POST /echo (1 KiB), c=16 | reqwest-minimal | 81,175 | 187.5 | 22.14 | — |
| | vidalia-minimal | 87,001 | 173.6 | 20.16 | **+7.2%** |
| sync GET /small, c=1 | reqwest-minimal | 27,072 | 33.9 | 30.40 | — |
| | vidalia-minimal | 22,109 | 42.0 | 36.50 | -18.3% |
| sync GET /small, c=8 | reqwest-minimal | 53,279 | 150.2 | 25.53 | — |
| | vidalia-minimal | 49,608 | 142.5 | 27.70 | -6.9% |
| sync GET /large (64 KiB), c=8 | reqwest-minimal | 38,185 | 205.6 | 32.53 | — |
| | vidalia-minimal | 31,223 | 256.5 | 39.33 | -18.2% |
| sync POST /echo (1 KiB), c=4 | reqwest-minimal | 46,412 | 82.8 | 26.83 | — |
| | vidalia-minimal | 43,453 | 90.6 | 29.96 | -6.4% |

### Matched cohort (Redirect(5) + Decompress + Cookies(no store))

| Workload | Client | rps | p50 us | CPU us/req | vs reqwest |
|---|---|---:|---:|---:|---:|
| async GET /small, c=1 | reqwest-matched | 29,192 | 31.5 | 24.22 | — |
| | vidalia-matched | 27,395 | 33.0 | 25.84 | -6.2% |
| async GET /small, c=16 | reqwest-matched | 87,188 | 174.4 | 20.84 | — |
| | vidalia-matched | 80,394 | 187.9 | 22.75 | -7.8% |
| async GET /small, c=64 | reqwest-matched | 95,042 | 658.2 | 19.24 | — |
| | vidalia-matched | 88,463 | 706.5 | 20.71 | -6.9% |
| async GET /large (64 KiB), c=16 | reqwest-matched | 70,070 | 218.2 | 25.36 | — |
| | vidalia-matched | 61,742 | 244.8 | 29.15 | -11.9% |
| async POST /echo (1 KiB), c=16 | reqwest-matched | 77,939 | 195.7 | 23.38 | — |
| | vidalia-matched | 71,837 | 212.0 | 25.57 | -7.8% |
| sync GET /small, c=1 | reqwest-matched | 23,896 | 38.5 | 34.69 | — |
| | vidalia-matched | 18,722 | 50.9 | 44.97 | -21.7% |
| sync GET /small, c=8 | reqwest-matched | 49,267 | 162.9 | 26.98 | — |
| | vidalia-matched | 42,145 | 169.3 | 30.80 | -14.5% |
| sync GET /large (64 KiB), c=8 | reqwest-matched | 37,388 | 211.7 | 32.63 | — |
| | vidalia-matched | 30,512 | 239.2 | 38.67 | -18.4% |
| sync POST /echo (1 KiB), c=4 | reqwest-matched | 43,197 | 89.3 | 28.06 | — |
| | vidalia-matched | 36,609 | 112.3 | 33.65 | -15.2% |

## Observations

- **Minimal vs minimal**: `vidalia` is faster in async mode (+3% to +17%) but
  slower in blocking mode (-6% to -18%). The blocking gap is largest at c=1.
- **Matched middleware vs matched middleware**: `vidalia` trails reqwest by roughly
  6–12% in async mode and 14–22% in blocking mode across all tested workloads.
- High-concurrency async cases saturate the 2-CPU client quota for both clients
  (~174–183%), so per-request CPU cost translates directly into throughput.
- The remaining differences are per-request CPU overhead, not server/network
  capacity: vidalia's onion stack (`async_trait` boxed futures, per-layer `Next`
  clones, Redirect URL parse/clones/Options clone, HttpErrors slot mutex) and the
  blocking facade's second cross-thread runtime roundtrip for body collection.
  Reqwest also pays non-zero overhead (always-on tower Retry/FollowRedirect,
  CookieService URL parsing with cookies feature enabled, `Url` parsing, `Pending`
  boxing), which is why the gap varies by cohort.

## Caveats

- Plain HTTP/1.1 only. TLS handshake/session resumption and HTTP/2 are not covered.
- `reqwest` was built without TLS to keep the HTTP/1.1 comparison focused on
  middleware/facade costs; `vidalia` compiles default features but its TLS/HTTP2
  paths are unused for `http://` URLs. `reqwest` cookies/decompression features are
  enabled only for the matched cohort via the `reqwest-matched` feature.
- The server and client are in the same pod network namespace on loopback. Absolute
  throughput is not comparable to WAN/real-NIC deployments; relative comparisons
  share the same synthetic origin.
- Each client case ran once per complete equal-condition run (5 s measured);
  earlier repeated runs showed roughly 2–3% run-to-run RPS variation, smaller than
  the reported cohort gaps but relevant for individual small deltas.

## Post-optimization sync results (2026-12-22)

After the blocking facade change (response body collection and request
preparation polled on the calling thread while request execution still goes
through the private runtime; see `equal-results-after-sync-opt.txt`), the
same container setup was re-run for 3 s/0.5 s warmup:

| Workload | vidalia-minimal before -> after | reqwest-minimal (after run) | vidalia-matched before -> after | reqwest-matched (after run) |
|---|---:|---:|---:|---:|
| sync GET /small, c=1 | 22,109 -> 25,874 (+17.0%) | 22,126 | 18,722 -> 20,794 (+11.1%) | 25,303 |
| sync GET /small, c=8 | 49,608 -> 57,778 (+16.5%) | 50,976 | 42,145 -> 46,742 (+10.9%) | 48,127 |
| sync GET /large, c=8 | 31,223 -> 39,541 (+26.6%) | 36,618 | 30,512 -> 32,779 (+7.4%) | 37,538 |
| sync POST /echo, c=4 | 43,452 -> 44,479 (+2.4%) | 44,310 | 36,609 -> 42,360 (+15.7%) | 43,865 |

The minimal sync case now matches or beats reqwest at every concurrency; the
matched case narrowed the gap substantially but still trails where vidalia's
active onion middleware stack adds per-request CPU. The after-run also shows
non-trivial run-to-run/container noise on reqwest-minimal c=1 (27,072 before vs
22,126 after), so treat single-run small deltas accordingly.

### Final optimization: caller-thread stack execution + middleware hot path (adopted)

The full Stage 3 change moves `stack.execute` onto the calling thread as well
(private runtime thread drives I/O/timers only), and the middleware hot path now
skips per-request `Options` clones, URL parsing on non-redirect responses,
`HttpErrors` mutex extensions, and redundant stack `Arc` clones. Full equal-run
results are in `results/equal-results-stage3-mw.txt` (3 s measured, 0.5 s warmup):

| Workload | vidalia-minimal baseline -> final | reqwest-minimal final | vs reqwest | vidalia-matched baseline -> final | reqwest-matched final | vs reqwest |
|---|---:|---:|---:|---:|---:|---:|
| async GET /small, c=1 | 36,725 -> 35,676 | 31,820 | **+12.1%** | 27,395 -> 31,853 (+16.3%) | 30,437 | **+4.7%** |
| async GET /small, c=16 | 107,071 -> 107,589 | 82,490 | **+30.4%** | 80,394 -> 91,164 (+13.4%) | 83,138 | **+9.7%** |
| async GET /small, c=64 | 122,233 -> 120,620 | 99,639 | **+21.1%** | 88,463 -> 98,989 (+11.9%) | 96,854 | **+2.2%** |
| async GET /large, c=16 | 73,216 -> 72,834 | 61,610 | **+18.2%** | 61,742 -> 53,368 (noisy) | 60,184 | -11.3%* |
| async POST /echo, c=16 | 87,001 -> 91,756 | 82,892 | **+10.7%** | 71,837 -> 74,875 | 65,810 | **+13.8%** |
| sync GET /small, c=1 | 22,109 -> 25,446 | 22,310 | **+14.0%** | 18,722 -> 24,143 (+29.0%) | 21,544 | **+12.1%** |
| sync GET /small, c=8 | 49,608 -> 71,702 | 51,850 | **+38.3%** | 42,145 -> 60,947 (+44.6%) | 48,386 | **+26.0%** |
| sync GET /large, c=8 | 31,223 -> 54,323 | 36,988 | **+46.9%** | 30,512 -> 49,518 (+62.3%) | 36,429 | **+35.9%** |
| sync POST /echo, c=4 | 43,452 -> 72,452 | 46,627 | **+55.4%** | 36,609 -> 63,898 (+74.5%) | 43,169 | **+48.0%** |

\* A focused 3x repeat of matched async GET /large c=16 (4 s measured, 1 s warmup)
gave vidalia 64,090 / 63,917 / 65,752 rps vs reqwest 59,540 / 68,156 / 58,447 rps
(vidalia median +7.6%, so the single 3 s outlier is run noise).

All errors were 0. Sync vidalia now beats reqwest in every tested workload and
cohort; async matched vidalia beats reqwest on 4/5 workloads in the single run
and on the focused large-body repeat, with the remaining gap within run-to-run
noise. This does trade away DESIGN.md §4.1's literal channel-dispatched request
execution model in favor of direct caller-thread polling with the private
runtime as I/O driver (documented in the optimization report).
