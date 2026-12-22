#!/usr/bin/env bash
# Equal-conditions containerized benchmark: vidalia vs reqwest over HTTP/1.1.
#
# Two matched cohorts are measured:
#   1. minimal: neither client enables optional middleware.
#      - vidalia: without_default_middleware()  (no redirect/decompress/cookies/retry/http_errors)
#      - reqwest: HTTP-only build, redirect Policy::none(), no decompression features
#   2. matched: equivalent common middleware capabilities enabled on both sides.
#      - vidalia: default stack with http_errors(false); Redirect(5), Decompress
#        (gzip/deflate/brotli/zstd), Cookies (no store), Retry (no policy, pass-through)
#      - reqwest: built with reqwest-matched features (gzip/deflate/brotli/zstd,
#        cookies, http2), redirect Policy::limited(5); no cookie store, no retry config.
# Both cohorts use plain HTTP/1.1; TLS is not exercised on either side.
#
# Requirements: podman, docker.io/library/rust:1-slim image, and
# bench-compare/target/release/{server,bench-basic,bench-matched} prebuilt.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
IMAGE="docker.io/library/rust:1-slim"
POD="vidalia-bench-equal"
TARGET_DIR="$ROOT/bench-compare/target"
OUT="${1:-$ROOT/bench-compare/results/equal-results.txt}"
DURATION="${DURATION:-5}"
WARMUP="${WARMUP:-1}"

mkdir -p "$(dirname "$OUT")"

cleanup() {
  podman pod rm -f "$POD" >/dev/null 2>&1 || true
}
trap cleanup EXIT

podman pod rm -f "$POD" >/dev/null 2>&1 || true
podman pod create --name "$POD" >/dev/null

podman run -d --pull=never --pod "$POD" --name "$POD-server" \
  --cpus 4 --memory 1g \
  -v "$TARGET_DIR:/bench:ro" \
  -e SERVER_THREADS=4 \
  -w /bench/release \
  "$IMAGE" /bench/release/server >/dev/null

for _ in $(seq 1 200); do
  if podman logs "${POD}-server" 2>&1 | grep -q "server listening"; then
    break
  fi
done
if ! podman logs "${POD}-server" 2>&1 | grep -q "server listening"; then
  echo "server failed to start" >&2
  podman logs "${POD}-server" >&2 || true
  exit 1
fi

run_one() {
  local binary="$1"
  local client="$2"
  local mode="$3"
  local url="$4"
  local concurrency="$5"
  local method="$6"
  local body_size="$7"
  local extra=("${@:8}")

  podman run --rm --pull=never --pod "$POD" \
    --cpus 2 --memory 1g \
    -v "$TARGET_DIR:/bench:ro" \
    -w /bench/release \
    "$IMAGE" "/bench/release/${binary}" \
    --client "$client" --mode "$mode" --method "$method" \
    --body-size "$body_size" --url "$url" \
    --concurrency "$concurrency" \
    --duration "$DURATION" --warmup "$WARMUP" --threads 2 \
    "${extra[@]}"
}

run_pair() {
  local cohort="$1"
  local mode="$2"
  local method="$3"
  local url="$4"
  local body_size="$5"
  local concurrency="$6"

  if [ "$cohort" = "minimal" ]; then
    echo "== [minimal: no optional middleware] ${mode} ${method} ${url} c${concurrency} ==" >>"$OUT"
    run_one bench-basic vidalia "$mode" "$url" "$concurrency" "$method" "$body_size" --minimal >>"$OUT"
    run_one bench-basic reqwest "$mode" "$url" "$concurrency" "$method" "$body_size" --minimal >>"$OUT"
  else
    echo "== [matched: Redirect(5)+Decompress+Cookies(no store)] ${mode} ${method} ${url} c${concurrency} ==" >>"$OUT"
    run_one bench-matched vidalia "$mode" "$url" "$concurrency" "$method" "$body_size" --matched >>"$OUT"
    run_one bench-matched reqwest "$mode" "$url" "$concurrency" "$method" "$body_size" --matched >>"$OUT"
  fi
}

: >"$OUT"
echo "== vidalia vs reqwest equal-conditions benchmark (plain HTTP/1.1) ==" >>"$OUT"
echo "== server: 4 CPU / 1 GiB / 4 threads; client: 2 CPU / 1 GiB / 2 threads; warmup ${WARMUP}s, measure ${DURATION}s ==" >>"$OUT"

for cohort in minimal matched; do
  run_pair "$cohort" async get "http://127.0.0.1:8080/small" 1024 1
  run_pair "$cohort" async get "http://127.0.0.1:8080/small" 1024 16
  run_pair "$cohort" async get "http://127.0.0.1:8080/small" 1024 64
  run_pair "$cohort" async get "http://127.0.0.1:8080/large" 1024 16
  run_pair "$cohort" async post "http://127.0.0.1:8080/echo" 1024 16
  run_pair "$cohort" sync get "http://127.0.0.1:8080/small" 1024 1
  run_pair "$cohort" sync get "http://127.0.0.1:8080/small" 1024 8
  run_pair "$cohort" sync get "http://127.0.0.1:8080/large" 1024 8
  run_pair "$cohort" sync post "http://127.0.0.1:8080/echo" 1024 4
done

echo "results written to $OUT" >&2
