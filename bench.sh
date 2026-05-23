#!/bin/bash
set -e

DURATION=10
THREADS=4
CONNECTIONS=128
PORT=8081
BASE_URL="http://127.0.0.1:$PORT"
BIN_DIR="target/release"

# Build
echo "=== Building release ==="
cargo build --release 2>&1

echo ""
echo "================================================================"
echo " Benchmark: $THREADS threads, $CONNECTIONS connections, ${DURATION}s"
echo "================================================================"

cleanup_port() {
  local pids
  pids=$(lsof -ti tcp:$PORT 2>/dev/null || true)
  if [ -n "$pids" ]; then
    echo "$pids" | xargs kill -9 2>/dev/null || true
    sleep 1
  fi
}

# ── Run a Rust server benchmark ────────────────────────────────
# $1 = display name
# $2 = binary name
# $3 = listener mode (reuseport|dispatch)
# $4 = URL path to bench (e.g. /json or /db)
# $5 = worker count (optional, defaults to all cores)
run_bench() {
  local name=$1
  local bin=$2
  local mode=$3
  local path=$4
  local workers=${5:-}
  local url="${BASE_URL}${path}"

  cleanup_port

  local label="$name ($mode)"
  if [ -n "$workers" ]; then
    label="$name ($mode, ${workers}w)"
  fi

  echo ""
  echo "--- $label → $path ---"
  if [ -n "$workers" ]; then
    BENCH_DURATION=$((DURATION + 5)) $BIN_DIR/$bin $mode $workers &
  else
    BENCH_DURATION=$((DURATION + 5)) $BIN_DIR/$bin $mode &
  fi
  local pid=$!
  sleep 1

  # Warmup
  wrk -t$THREADS -c$CONNECTIONS -d2s $url >/dev/null 2>&1

  # Actual bench
  wrk -t$THREADS -c$CONNECTIONS -d${DURATION}s $url
  echo ""

  # Wait for the server to print distribution and exit
  wait $pid 2>/dev/null || true
  sleep 1
}

# ── Bun benchmark ──────────────────────────────────────────────
run_bench_bun() {
  local path=$1
  local url="${BASE_URL}${path}"

  cleanup_port

  echo ""
  echo "--- Bun (Bun.serve) → $path ---"
  bun run src/bun_server.ts &
  local pid=$!
  sleep 1

  wrk -t$THREADS -c$CONNECTIONS -d2s $url >/dev/null 2>&1
  wrk -t$THREADS -c$CONNECTIONS -d${DURATION}s $url
  echo ""

  kill -9 $pid 2>/dev/null || true
  wait $pid 2>/dev/null || true
  sleep 1
}

echo ""
echo "╔══════════════════════════════════════════════════════════════╗"
echo "║  SECTION 1: /json throughput (static response)             ║"
echo "╚══════════════════════════════════════════════════════════════╝"

run_bench "Tokio+Hyper"   "tokio-hyper-server" "reuseport" "/json"
run_bench "Tokio+Hyper"   "tokio-hyper-server" "dispatch"  "/json"
run_bench "Tokio Raw TCP" "tokio-raw-server"   "reuseport" "/json"
run_bench "Tokio Raw TCP" "tokio-raw-server"   "dispatch"  "/json"
run_bench "Monoio Raw"    "monoio-server"      "reuseport" "/json"
run_bench_bun "/json"

echo ""
echo "╔══════════════════════════════════════════════════════════════╗"
echo "║  SECTION 2: /db throughput (simulated ~100µs query)        ║"
echo "║  Shows worker distribution — key for per-worker DB conns   ║"
echo "╚══════════════════════════════════════════════════════════════╝"

run_bench "Tokio+Pool"    "tokio-pool-server"  "reuseport" "/db"
run_bench "Tokio+Pool"    "tokio-pool-server"  "dispatch"  "/db"

echo ""
echo "╔══════════════════════════════════════════════════════════════╗"
echo "║  SECTION 3: /json throughput with pool server              ║"
echo "║  Can dispatch serve /json fast enough?                     ║"
echo "╚══════════════════════════════════════════════════════════════╝"

run_bench "Tokio+Pool"    "tokio-pool-server"  "reuseport" "/json"
run_bench "Tokio+Pool"    "tokio-pool-server"  "dispatch"  "/json"

NUM_CORES=$(sysctl -n hw.logicalcpu 2>/dev/null || nproc 2>/dev/null || echo 4)

echo ""
echo "╔══════════════════════════════════════════════════════════════╗"
echo "║  SECTION 4: Single-core vs Multi-core (Tokio+Hyper)        ║"
echo "║  1 worker vs ${NUM_CORES} workers — /json and /db                     ║"
echo "╚══════════════════════════════════════════════════════════════╝"

run_bench "Tokio+Hyper" "tokio-hyper-server" "dispatch" "/json" 1
run_bench "Tokio+Hyper" "tokio-hyper-server" "dispatch" "/json" "$NUM_CORES"
run_bench "Tokio+Hyper" "tokio-hyper-server" "dispatch" "/db"  1
run_bench "Tokio+Hyper" "tokio-hyper-server" "dispatch" "/db"  "$NUM_CORES"

echo ""
echo "╔══════════════════════════════════════════════════════════════╗"
echo "║  SECTION 5: Single-core vs Multi-core (Tokio+Pool)         ║"
echo "║  1 worker vs ${NUM_CORES} workers — /json and /db                     ║"
echo "╚══════════════════════════════════════════════════════════════╝"

run_bench "Tokio+Pool" "tokio-pool-server" "dispatch" "/json" 1
run_bench "Tokio+Pool" "tokio-pool-server" "dispatch" "/json" "$NUM_CORES"
run_bench "Tokio+Pool" "tokio-pool-server" "dispatch" "/db"  1
run_bench "Tokio+Pool" "tokio-pool-server" "dispatch" "/db"  "$NUM_CORES"

echo ""
echo "=== Done ==="
