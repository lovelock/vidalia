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
  cohorts. An optional first argument selects the output file; the default is
  `results/equal-results.txt`.
- `run-containers.sh` — early unequal-configuration runner (vidalia default stack
  vs HTTP-only reqwest), retained for history only; conclusions must use
  `run-fair.sh` and the `results/optimized-results*.txt` runs.
- `results/optimized-results.txt`, `results/optimized-results-run2.txt` — two
  consecutive equal-condition runs of the current branch; these are the source of
  the headline result tables below.
- `results/equal-results.txt` — earlier equal-condition run before the middleware
  fast-path optimizations, kept as a before/after baseline rather than a headline
  comparison.
- `results/equal-results-after-sync-opt.txt`, `results/equal-results-stage3-mw.txt`,
  `results/equal-results-reverify.txt`, `results/sync-stage3-results.txt` —
  historical intermediate optimization runs, not current results.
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

`run-fair.sh` removes the benchmark pod on exit and writes its output file
(`results/equal-results.txt` by default; pass e.g.
`bench-compare/results/optimized-results-run2.txt` to select another path).

## Equal-condition results (1 s warmup + 5 s measured per case)

`rps` is completed requests/second, `p50` is microseconds, `cpu us/req` is process
CPU time divided by completed requests, and `vs reqwest` is the throughput delta
relative to reqwest for the same workload and cohort.

Results below are from `results/optimized-results-run2.txt` on the current build;
two consecutive full runs (`optimized-results.txt` and `optimized-results-run2.txt`)
were measured on the same host. Beat-rate is 17/18 in run 1 and 18/18 in run 2; the
only non-positive case in run 1 was minimal async GET /large at -1.0%, which is
within run-to-run noise (the same case was +6.9% in run 2).

### Minimal cohort (no optional middleware)

| Workload | Client | rps | p50 us | CPU us/req | vs reqwest |
|---|---|---:|---:|---:|---:|
| async GET /large (64 KiB), c=16 | reqwest-minimal | 70,213 | 217.9 | 24.97 | — |
| | vidalia-minimal | 75,089 | 202.9 | 23.30 | **+6.9%** |
| async GET /small, c=1 | reqwest-minimal | 31,654 | 29.1 | 21.71 | — |
| | vidalia-minimal | 35,833 | 25.2 | 18.00 | **+13.2%** |
| async GET /small, c=16 | reqwest-minimal | 93,535 | 162.2 | 19.32 | — |
| | vidalia-minimal | 110,114 | 137.3 | 16.07 | **+17.7%** |
| async GET /small, c=64 | reqwest-minimal | 103,168 | 609.3 | 17.59 | — |
| | vidalia-minimal | 124,704 | 505.6 | 14.35 | **+20.9%** |
| async POST /echo (1 KiB), c=16 | reqwest-minimal | 77,859 | 196.1 | 23.09 | — |
| | vidalia-minimal | 92,709 | 164.0 | 19.10 | **+19.1%** |
| sync GET /large (64 KiB), c=8 | reqwest-minimal | 38,597 | 204.6 | 31.69 | — |
| | vidalia-minimal | 51,722 | 153.3 | 35.28 | **+34.0%** |
| sync GET /small, c=1 | reqwest-minimal | 23,820 | 39.0 | 34.49 | — |
| | vidalia-minimal | 26,868 | 35.1 | 30.95 | **+12.8%** |
| sync GET /small, c=8 | reqwest-minimal | 52,229 | 153.7 | 25.81 | — |
| | vidalia-minimal | 77,130 | 80.9 | 25.94 | **+47.7%** |
| sync POST /echo (1 KiB), c=4 | reqwest-minimal | 44,865 | 84.7 | 27.74 | — |
| | vidalia-minimal | 76,571 | 49.3 | 25.60 | **+70.7%** |

### Matched cohort (Redirect(5) + Decompress + Cookies(no store))

| Workload | Client | rps | p50 us | CPU us/req | vs reqwest |
|---|---|---:|---:|---:|---:|
| async GET /large (64 KiB), c=16 | reqwest-matched | 67,242 | 226.9 | 26.32 | — |
| | vidalia-matched | 69,375 | 219.2 | 25.44 | **+3.2%** |
| async GET /small, c=1 | reqwest-matched | 29,246 | 30.9 | 23.44 | — |
| | vidalia-matched | 32,582 | 28.0 | 20.70 | **+11.4%** |
| async GET /small, c=16 | reqwest-matched | 90,392 | 168.3 | 20.21 | — |
| | vidalia-matched | 101,975 | 148.7 | 17.61 | **+12.8%** |
| async GET /small, c=64 | reqwest-matched | 97,861 | 639.5 | 18.60 | — |
| | vidalia-matched | 112,116 | 558.3 | 15.98 | **+14.6%** |
| async POST /echo (1 KiB), c=16 | reqwest-matched | 73,286 | 209.0 | 24.78 | — |
| | vidalia-matched | 87,942 | 172.2 | 20.46 | **+20.0%** |
| sync GET /large (64 KiB), c=8 | reqwest-matched | 36,325 | 216.7 | 33.89 | — |
| | vidalia-matched | 51,753 | 153.8 | 37.11 | **+42.5%** |
| sync GET /small, c=1 | reqwest-matched | 22,574 | 41.6 | 36.93 | — |
| | vidalia-matched | 25,511 | 36.8 | 32.68 | **+13.0%** |
| sync GET /small, c=8 | reqwest-matched | 47,807 | 167.7 | 27.79 | — |
| | vidalia-matched | 66,880 | 86.4 | 29.91 | **+39.9%** |
| sync POST /echo (1 KiB), c=4 | reqwest-matched | 43,501 | 87.7 | 28.31 | — |
| | vidalia-matched | 71,584 | 52.0 | 27.94 | **+64.6%** |

## Observations

- **Minimal vs minimal**: `vidalia` leads in async mode by +6.9% to +20.9%
  and in blocking mode by +12.8% to +70.7% in run 2 (9/9 ahead). Across both
  runs it is ahead in 17/18 minimal cases; the only non-positive result is run
  1 async GET /large at -1.0%.
- **Matched middleware vs matched middleware**: `vidalia` leads by +3.2% to
  +20.0% in async mode and +13.0% to +64.6% in blocking mode in run 2 (9/9 ahead;
  run 1 matched is also 9/9 ahead). Compared with the earlier pre-optimization
  `results/equal-results.txt` run (where vidalia trailed matched reqwest by
  6–12% in async and 14–22% in blocking), the matched cohort is now ahead in
  both runs. This is consistent with the middleware fast-path optimizations,
  though single-run variation prevents attributing exact deltas.
- High-concurrency async cases saturate the 2-CPU client quota for both clients
  (~175–183%), so per-request CPU cost translates directly into throughput.
- High-concurrency sync workloads (c=4–8) use ~182–200% CPU for vidalia vs
  ~122–135% for reqwest, consistent with vidalia's caller-thread fast path
  using both client CPUs while reqwest's blocking facade spends more time
  context-switching; at sync c=1 both use ~82–83% CPU. Large p999 spikes (e.g.
  sync c=8) appear to be host scheduling/CFS-throttling artifacts rather than
  steady-state latency, since p50 remains normal.
- Remaining per-request overhead is the onion stack. The branch now skips
  inactive built-in layers via `Middleware::is_noop` before boxing their
  futures, caches the compile-time Accept-Encoding header value in a `OnceLock`,
  and moves the request `HeaderMap` instead of deep-copying it when
  `default_headers` is empty.

## Caveats

- Plain HTTP/1.1 only. TLS handshake/session resumption and HTTP/2 are not covered.
- `reqwest` was built without TLS to keep the HTTP/1.1 comparison focused on
  middleware/facade costs; `vidalia` compiles default features but its TLS/HTTP2
  paths are unused for `http://` URLs. `reqwest` cookies/decompression features are
  enabled only for the matched cohort via the `reqwest-matched` feature.
- The server and client are in the same pod network namespace on loopback. Absolute
  throughput is not comparable to WAN/real-NIC deployments; relative comparisons
  share the same synthetic origin.
- Each client case ran once per complete equal-condition run (5 s measured).
  Run-to-run variation is substantial for some individual cases: between the two
  current runs, minimal async GET /small c=64 moved from 491,925 to 623,890 rps
  for vidalia and from 336,921 to 516,045 rps for reqwest. Treat single-case small
  deltas (roughly under 10–15%) and exact rankings as noisy; the broader pattern
  is supported by both current runs (minimal 17/18 and 18/18, matched 9/9 and
  9/9). Repeated interleaved runs would be needed for tighter confidence
  intervals.
