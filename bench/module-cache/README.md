# Module Cache GC & LRU Benchmark

Self-contained harness for benchmarking `internal/wasi/cache.ModuleCache` across `weak.Pointer`-only (`-lru 0`), LRU-pinned (`-lru N`), `FromURL` vs `FromSource` (`-src`), and Go GC settings (`GOGC`, `GOMEMLIMIT`).

## Quick start

From the repository root (Linux recommended so `/proc/self/status` reports `VmRSS` / `VmHWM`):

```bash
./bench/module-cache/run.sh
```

What `run.sh` does:
1. Compiles 5 real `wasip1` flights from this repo into `/tmp/yoke-module-cache-bench/wasm/` (cached across re-runs):
   - Small (~18 MB): `examples/basic`, `cmd/atc/internal/testing/flights/prune`
   - Large (~85 MB): `examples/redis`, `examples/embeddedfs`, `cmd/yokecd-installer`
2. Builds `./bench/module-cache`.
3. Runs **Workload B** (5 rotating flights × 10 rounds = 50 evals, pre-warmed disk cache, 3 MiB JSON churn per eval) sequentially in fresh subprocesses across:
   - `lru=0` (weak-pointer pool only): default `GOGC=100`, `GOGC=400`, `GOGC=1000`, `GOGC=off` + `GOMEMLIMIT=256MiB/512MiB/1GiB`
   - `lru=8`: default `GOGC=100`, `GOGC=100` + `GOMEMLIMIT=512MiB`, and `FromSource` (`-src`)
4. Prints a Markdown summary table and writes full per-eval `TRACE` logs to `/tmp/yoke-module-cache-bench/results/`.

### Useful overrides

```bash
# Also run Workload A (single small / single large flight x 50 rounds)
WORKLOAD=all ./bench/module-cache/run.sh

# Quick smoke run (2 rounds instead of 10)
ROUNDS=2 ./bench/module-cache/run.sh

# Run a single custom case directly
go build -o /tmp/gcbench ./bench/module-cache
GOGC=off GOMEMLIMIT=512MiB /tmp/gcbench \
  -lru 0 -rounds 10 -warm -cachefs "$(mktemp -d)" \
  -mods /tmp/yoke-module-cache-bench/wasm/examples_basic.wasm
```

## Methodology notes
- `evalOnce` is marked `//go:noinline` so the local `*wasi.Module` reference is dropped from the stack after every evaluation (matching an HTTP/gRPC handler).
- In-memory hit detection compares `lastSeen[m] == weak.Make(mod)` so the harness itself never holds a strong reference.
- `-warm` primes both the gzipped `.wasm` disk cache and wazero's on-disk compilation cache in a throwaway `ModuleCache` followed by `runtime.GC()`, so the timed run starts with warm disk caches and an empty in-memory cache.
