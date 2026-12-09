#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "$0")" && pwd)"
DIST_DIR="${1:-$ROOT_DIR/dist}"

if ! command -v tinygo >/dev/null 2>&1; then
  echo "tinygo is required but was not found in PATH" >&2
  echo "Install: https://tinygo.org/getting-started/install/" >&2
  exit 1
fi

mkdir -p "$DIST_DIR"
DIST_DIR="$(cd "$DIST_DIR" && pwd)"

(
    cd "$ROOT_DIR/rate-limiter"
    GOWORK=off GOFLAGS="${GOFLAGS:-} -buildvcs=false" \
      tinygo build -o "$DIST_DIR/rate-limiter-plugin.wasm" -scheduler=none -target=wasi -buildmode=wasi-legacy ./cmd/wasm
)
sha256sum "$DIST_DIR/rate-limiter-plugin.wasm"
