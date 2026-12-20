#!/usr/bin/env bash
set -euo pipefail

ROOT="$(git rev-parse --show-toplevel)"
OUT="${OUT_DIR:-/tmp/yoke-module-cache-bench}"
WASM_DIR="$OUT/wasm"
RES_DIR="$OUT/results"
ROUNDS="${ROUNDS:-10}"
WORKLOAD="${WORKLOAD:-B}" # B (default) or all

mkdir -p "$WASM_DIR" "$RES_DIR"

build_wasm() {
  local name=$1 pkg=$2
  local target="$WASM_DIR/${name}.wasm"
  if [[ ! -f "$target" ]]; then
    echo "Building $pkg -> $target" >&2
    (cd "$ROOT" && GOOS=wasip1 GOARCH=wasm go build -o "$target" "$pkg")
  fi
}

build_wasm examples_basic       ./examples/basic
build_wasm flight_prune         ./cmd/atc/internal/testing/flights/prune
build_wasm examples_redis       ./examples/redis
build_wasm examples_embeddedfs  ./examples/embeddedfs
build_wasm cmd_yokecd-installer ./cmd/yokecd-installer

BIN="$OUT/gcbench"
echo "Building benchmark harness -> $BIN" >&2
(cd "$ROOT" && go build -o "$BIN" ./bench/module-cache)

B5="$WASM_DIR/examples_basic.wasm,$WASM_DIR/flight_prune.wasm,$WASM_DIR/examples_redis.wasm,$WASM_DIR/examples_embeddedfs.wasm,$WASM_DIR/cmd_yokecd-installer.wasm"

SUMMARY_FILE="$RES_DIR/summaries.jsonl"
: > "$SUMMARY_FILE"

run_case() {
  local name=$1 lru=$2 gogc=$3 lim=$4 extra_mods=$5 rounds=$6
  shift 6
  local fs
  fs="$(mktemp -d -p "$OUT" fs.XXXXXX)"
  local envs=(env -u GOGC -u GOMEMLIMIT)
  [[ -n "$gogc" ]] && envs+=(GOGC="$gogc")
  [[ -n "$lim" ]]  && envs+=(GOMEMLIMIT="$lim")

  echo "Running $name (lru=$lru GOGC=${gogc:-default} GOMEMLIMIT=${lim:-none})..." >&2
  local logfile="$RES_DIR/${name}.out"
  "${envs[@]}" "$BIN" \
    -label "$name" \
    -lru "$lru" \
    -mods "$extra_mods" \
    -rounds "$rounds" \
    -cachefs "$fs" \
    -warm \
    -trace \
    "$@" > "$logfile"
  rm -rf "$fs"

  grep '^SUMMARY ' "$logfile" | sed 's/^SUMMARY //' >> "$SUMMARY_FILE"
}

# Workload B: 5 rotating flights x ROUNDS (pre-warmed disk cache)
run_case weak-default      0 ""    ""       "$B5" "$ROUNDS"
run_case weak-gogc400      0 400   ""       "$B5" "$ROUNDS"
run_case weak-gogc1000     0 1000  ""       "$B5" "$ROUNDS"
run_case weak-off-256m     0 off   256MiB   "$B5" "$ROUNDS"
run_case weak-off-512m     0 off   512MiB   "$B5" "$ROUNDS"
run_case weak-off-1g       0 off   1GiB     "$B5" "$ROUNDS"
run_case lru8-default      8 ""    ""       "$B5" "$ROUNDS"
run_case lru8-512m         8 ""    512MiB   "$B5" "$ROUNDS"
run_case lru8-fromsource   8 ""    ""       "$B5" "$ROUNDS" -src

if [[ "$WORKLOAD" == "all" ]]; then
  # Workload A: single small / single large flight x 50 rounds
  A_ROUNDS="${A_ROUNDS:-50}"
  run_case A-small-weak-default  0 ""    ""     "$WASM_DIR/examples_basic.wasm" "$A_ROUNDS"
  run_case A-small-lru8-default  8 ""    ""     "$WASM_DIR/examples_basic.wasm" "$A_ROUNDS"
  run_case A-large-weak-default  0 ""    ""     "$WASM_DIR/examples_redis.wasm" "$A_ROUNDS"
  run_case A-large-weak-off-256m 0 off   256MiB "$WASM_DIR/examples_redis.wasm" "$A_ROUNDS"
  run_case A-large-lru8-default  8 ""    ""     "$WASM_DIR/examples_redis.wasm" "$A_ROUNDS"
  run_case A-large-lru8-512m     8 ""    512MiB "$WASM_DIR/examples_redis.wasm" "$A_ROUNDS"
fi

echo ""
if command -v python3 >/dev/null 2>&1; then
  python3 - "$SUMMARY_FILE" <<'PY'
import json, sys

rows = [json.loads(line) for line in open(sys.argv[1]) if line.strip()]
print("| config | lru | src | GOGC | GOMEMLIMIT | hits | misses | NumGC | total s | p50 ms | p95 ms | peak Heap MiB | VmHWM MiB |")
print("|---|---:|---|---|---|---:|---:|---:|---:|---:|---:|---:|---:|")
for r in rows:
    print(
        f"| {r['label']} | {r['lru']} | {'yes' if r['src'] else 'no'} "
        f"| {r['GOGC'] or '100'} | {r['GOMEMLIMIT'] or 'none'} "
        f"| {r['hits']}/{r['possibleHits']} | {r['misses']} | {r['numGC']} "
        f"| {r['totalS']:.1f} | {r['p50Ms']:.0f} | {r['p95Ms']:.0f} "
        f"| {r['peakHeapAllocMB']:.0f} | {r['VmHWMMB']:.0f} |"
    )
PY
else
  cat "$SUMMARY_FILE"
fi
echo ""
echo "Full per-eval traces saved in: $RES_DIR"
