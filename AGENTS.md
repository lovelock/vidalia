# AGENTS.md

Guidance for coding agents working on `vidalia`, an onion-middleware-first Rust HTTP client.

## Project Overview

`vidalia` provides:

- A blocking facade `Client` (default feature `blocking`) whose calling threads drive request preparation, middleware execution, and response body reads. A private single-threaded Tokio runtime drives transport I/O and timers in the background.
- An async facade `AsyncClient` sharing the same middleware, configuration, and transport model.
- Ordinary `async` middleware (`Middleware` / `Next`) arranged as an onion stack. There is no `tower` / `Service` / `Layer` abstraction.
- A protocol stack built directly on `hyper` + `hyper-util`; TLS uses `hyper-rustls` (`rustls`) by default, with optional `native-tls`.

Design details live in [`DESIGN.md`](DESIGN.md). User-facing usage lives in [`README.md`](README.md). Benchmark methodology and results live in [`bench-compare/README.md`](bench-compare/README.md).

## Repository Layout

- `src/client/` — `Client` (blocking), `AsyncClient`, builders, and configuration.
- `src/core/` — request/response types, body abstraction, options, errors, TLS settings, and `Stack` / `Next` / `Middleware`.
- `src/middleware/` — built-in `HttpErrors`, `Retry`, `Redirect`, `Cookies`, `Decompress`, and optional `History`.
- `src/transport/` — `hyper` transport and `MockHandler`.
- `src/util/` — header constants and URI helpers.
- `tests/` — unit/integration tests, local-server e2e, proxy tests, review regressions, and allocation gate.
- `benches/pipeline.rs` — Criterion middleware/pipeline benchmarks.
- `bench-compare/` — containerized fair comparison against `reqwest` and recorded results.

## Development Commands

Run commands from the repository root:

```sh
# Fast compile check
cargo check --locked

# Default-feature tests
cargo test --locked

# Full-feature tests (expected baseline)
cargo test --locked --all-features

# Feature-minimal checks, especially when touching cfg-gated code
cargo check --locked --no-default-features
cargo check --locked --no-default-features --features mock
cargo check --locked --no-default-features --features mock,decompress

# Examples
cargo check --locked --examples --all-features

# Lints
cargo clippy --locked --all-targets --all-features -- -D warnings

# Formatting
cargo fmt --all
cargo fmt --all -- --check

# Criterion benchmarks
cargo bench --bench pipeline
```

Notes:

- Warning `both rustls-tls and native-tls are enabled` is expected with `--all-features`; do not treat it as a regression.
- `bench-compare/` is a separate Cargo project. Do not add its dependencies to the main crate.
- Container benchmark commands and host/CPU caveats are documented in `bench-compare/README.md`.

## Core Invariants and Constraints

- **English documentation:** `README.md`, `DESIGN.md`, `AGENTS.md`, and benchmark documentation must be written in English. Keep docs synchronized when changing behavior, features, or benchmark claims.
- **No `tower`:** Do not introduce `tower` / `Service` / `Layer` abstractions into the core API.
- **Middleware ordering:** default stack order is `HttpErrors → Retry → Redirect → Cookies → user middleware → Decompress → Handler`. User middleware must run again on every retry and redirect and must see the decompressed streaming response.
- **No-op layer skipping:** built-in layers with no corresponding configuration must return `true` from `Middleware::is_noop(&opts)` so `Next` skips them before boxing a future. Keep these conditions aligned with each layer's early-return behavior.
- **Zero-copy hot path:** normal requests must not copy body bytes or deep-copy entire header maps when default headers are empty. `tests/alloc.rs` is a regression gate using a counting allocator; update it only when allocations are intentionally changed, and keep its tests free of parallel-allocation noise.
- **Streaming response bodies:** preserve `HttpBody::is_end_stream` / `size_hint` behavior and connection-pool semantics. Empty bodies must release pooled connections even if dropped unread; partially read new-connection bodies must not return connections to the pool.
- **Blocking facade:** do not revert to running every blocking call on a single shared runtime thread. Preserve per-call parallel execution driven by caller threads while keeping runtime context available for timers and I/O.
- **Error contracts:** preserve replayable/cached errors in blocking `Response`, error kind/source chains, downcast behavior, and `Error::HttpStatus` response preservation. Internal extensions such as `FinalRequestInfo` must not leak onto normal responses or custom stacks.
- **Decompression semantics:** stream-decode gzip/deflate/brotli/zstd without full-body buffering; support RFC 1950 zlib and raw-deflate fallback; preserve `Content-Encoding` / `Content-Length` on HEAD and 304, remove them for 204/1xx and other known empty bodies; propagate decode-stream errors unchanged.
- **Feature gating:** every feature combination used in CI/tests must compile. Gate imports and test code with the exact features that provide them.

## Testing Guidance

- Add focused regression tests for bug fixes in `tests/review_fixes.rs` or the most relevant existing test file.
- Keep `tests/alloc.rs` allocation assertions deterministic: avoid global allocator measurements that overlap with concurrently running tests.
- For transport or protocol changes, use the local `std::net` server e2e tests instead of external networks.
- When touching middleware ordering, retries, redirects, decompression, blocking runtime behavior, or connection reuse, run both default and `--all-features` test suites.
- Check `README.md`, `DESIGN.md`, and `bench-compare/README.md` for stale claims after symbolic or behavioral changes.
- For benchmark claims, distinguish measured medians/RPS from CPU observations and avoid overstating causality; record noise and outliers.

## Code Style

- Match existing Rust style and module patterns; prefer small, focused changes.
- Keep public API documentation and examples compiling under `--all-features`.
- Avoid adding dependencies unless clearly necessary; keep the feature matrix intentional.
- Do not commit generated build artifacts (`target/`, package output) or host-specific files.
