#!/usr/bin/env bash
# Legacy unequal-configuration matrix (vidalia default stack vs HTTP-only reqwest).
# Retained for history; use run-fair.sh for the equal-condition comparison.
# Requirements: podman, docker.io/library/rust:1-slim image, and release binaries
# already built in bench-compare/target/release/{server,bench}.
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
IMAGE="docker.io/library/rust:1-slim"
POD="vidalia-bench"
TARGET_DIR="$ROOT/bench-compare/target"
OUT="${1:-$ROOT/bench-compare/results/container-results.txt}"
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
  local client="$1"
  local mode="$2"
  local url="$3"
  local concurrency="$4"
  local method="$5"
  local body_size="$6"
  local extra=("${@:7}")

  podman run --rm --pull=never --pod "$POD" \
    --cpus 2 --memory 1g \
    -v "$TARGET_DIR:/bench:ro" \
    -w /bench/release \
    "$IMAGE" /bench/release/bench \
    --client "$client" --mode "$mode" --method "$method" \
    --body-size "$body_size" --url "$url" \
    --concurrency "$concurrency" \
    --duration "$DURATION" --warmup "$WARMUP" --threads 2 \
    "${extra[@]}"
}

: >"$OUT"
run_matrix() {
  local mode="$1" method="$2" url="$3" body_size="$4" concurrency="$5"
  run_one vidalia async "$url" "$concurrency" "$method" "$body_size" >>"$OUT"
  run_one vidalia async "$url" "$concurrency" "$method" "$body_size" --minimal >>"$OUT"
  run_one reqwest async "$url" "$concurrency" "$method" "$body_size" >>"$OUT"
}

echo "== async GET /small (1 KiB), concurrency 1 ==" >>"$OUT"
run_matrix async get "http://127.0.0.1:8080/small" 1024 1
echo "== async GET /small (1 KiB), concurrency 16 ==" >>"$OUT"
run_matrix async get "http://127.0.0.1:8080/small" 1024 16
echo "== async GET /small (1 KiB), concurrency 64 ==" >>"$OUT"
run_matrix async get "http://127.0.0.1:8080/small" 1024 64
echo "== async GET /small (1 KiB), concurrency 128 ==" >>"$OUT"
run_matrix async get "http://127.0.0.1:8080/small" 1024 128
echo "== async GET /large (64 KiB), concurrency 16 ==" >>"$OUT"
run_matrix async get "http://127.0.0.1:8080/large" 1024 16
echo "== async POST /echo (1 KiB body), concurrency 16 ==" >>"$OUT"
run_matrix async post "http://127.0.0.1:8080/echo" 1024 16

run_sync_matrix() {
  local mode="sync" method="$1" url="$2" body_size="$3" concurrency="$4"
  run_one vidalia "$mode" "$url" "$concurrency" "$method" "$body_size" >>"$OUT"
  run_one vidalia "$mode" "$url" "$concurrency" "$method" "$body_size" --minimal >>"$OUT"
  run_one reqwest "$mode" "$url" "$concurrency" "$method" "$body_size" >>"$OUT"
}

echo "== sync GET /small (1 KiB), concurrency 1 ==" >>"$OUT"
run_sync_matrix get "http://127.0.0.1:8080/small" 1024 1
echo "== sync GET /small (1 KiB), concurrency 8 ==" >>"$OUT"
run_sync_matrix get "http://127.0.0.1:8080/small" 1024 8
echo "== sync GET /large (64 KiB), concurrency 8 ==" >>"$OUT"
run_sync_matrix get "http://127.0.0.1:8080/large" 1024 8
echo "== sync POST /echo (1 KiB body), concurrency 4 ==" >>"$OUT"
run_sync_matrix post "http://127.0.0.1:8080/echo" 1024 4

echo "results written to $OUT" >&2
