#!/usr/bin/env bash
# End-to-end benchmark for raft_simulated_quorum_skip_probability (Design 1).
#
# Runs three Redpanda nodes on dm-delay simulated disks, then measures
# produce throughput and latency for each skip-probability variant.
#
# Usage: sudo ./redpanda_metronome_bench.sh [options]
#
# Options:
#   --delay-ms N        Write latency per fsync in ms     (default: 5)
#   --record-size N     Producer record size in bytes     (default: 1024)
#   --num-records N     Records per variant run           (default: 200000)
#   --partitions N      Topic partition count             (default: 1)
#   --results-dir DIR   Where to write results            (default: ./bench_results)
#   --skip-build        Skip 'bazel build' (binary must already exist)
#   --skip-disk-setup   Skip dm-delay setup (disks must already be mounted)
#   --no-teardown       Leave nodes and disks running after the benchmark

set -euo pipefail

# ── defaults ────────────────────────────────────────────────────────────────
DELAY_MS=5
RECORD_SIZE=1024
NUM_RECORDS=200000
PARTITIONS=1
RESULTS_DIR="$(pwd)/bench_results"
SKIP_BUILD=false
SKIP_DISK_SETUP=false
NO_TEARDOWN=false

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
RPK="${SCRIPT_DIR}/bazel-bin/rpk"
REDPANDA="${SCRIPT_DIR}/bazel-bin/redpanda"
LOG_DIR="/tmp/rp-bench-logs"
PIDS_FILE="/tmp/rp-bench-pids"

# ── argument parsing ─────────────────────────────────────────────────────────
while [[ $# -gt 0 ]]; do
  case "$1" in
    --delay-ms)        DELAY_MS="$2";       shift 2 ;;
    --record-size)     RECORD_SIZE="$2";    shift 2 ;;
    --num-records)     NUM_RECORDS="$2";    shift 2 ;;
    --partitions)      PARTITIONS="$2";     shift 2 ;;
    --results-dir)     RESULTS_DIR="$2";    shift 2 ;;
    --skip-build)      SKIP_BUILD=true;     shift   ;;
    --skip-disk-setup) SKIP_DISK_SETUP=true; shift  ;;
    --no-teardown)     NO_TEARDOWN=true;    shift   ;;
    *) echo "Unknown option: $1"; exit 1 ;;
  esac
done

BROKERS="127.0.0.1:9092"

# ── helpers ───────────────────────────────────────────────────────────────────
log()  { echo "[$(date '+%H:%M:%S')] $*"; }
die()  { echo "ERROR: $*" >&2; exit 1; }

wait_for_cluster() {
  log "Waiting for cluster to form..."
  local attempts=0
  until "$RPK" cluster info --brokers "$BROKERS" >/dev/null 2>&1; do
    (( attempts++ ))
    [[ $attempts -ge 60 ]] && die "Cluster did not form after 60s"
    sleep 1
  done
  log "Cluster is up."
}

stop_nodes() {
  if [[ -f "$PIDS_FILE" ]]; then
    log "Stopping Redpanda nodes..."
    while IFS= read -r pid; do
      kill "$pid" 2>/dev/null || true
    done < "$PIDS_FILE"
    # wait for them to exit
    while IFS= read -r pid; do
      local i=0
      while kill -0 "$pid" 2>/dev/null; do
        sleep 0.5
        (( i++ ))
        [[ $i -ge 20 ]] && { kill -9 "$pid" 2>/dev/null || true; break; }
      done
    done < "$PIDS_FILE"
    rm -f "$PIDS_FILE"
  fi
}

teardown() {
  stop_nodes
  if [[ "$SKIP_DISK_SETUP" == false ]]; then
    log "Tearing down simulated disks..."
    "$SCRIPT_DIR/redpanda_teardown_sim_disks.sh" || true
  fi
}

verify_fsync_latency() {
  log "Verifying dm-delay latency on /mnt/rp1..."
  local ms
  ms=$(python3 -c "
import time, os, sys
try:
    f = open('/mnt/rp1/probe', 'wb')
    t0 = time.monotonic()
    for _ in range(10):
        f.write(b'x'*4096)
        os.fsync(f.fileno())
    print(f'{(time.monotonic()-t0)/10*1000:.1f}')
except Exception as e:
    print('0', file=sys.stderr)
    sys.exit(1)
")
  log "  Measured: ${ms}ms per fsync (target: ~${DELAY_MS}ms)"
  if python3 -c "import sys; sys.exit(0 if float('${ms}') >= ${DELAY_MS} * 0.5 else 1)" 2>/dev/null; then
    log "  Latency looks correct."
  else
    log "  WARNING: measured latency (${ms}ms) is below half of target (${DELAY_MS}ms)."
    log "  The skip knob may not show a signal on this hardware. Continuing anyway."
  fi
}

run_variant() {
  local label="$1"
  local skip_prob="$2"
  local out="${RESULTS_DIR}/${label}.txt"

  log "--- Variant: $label (skip_prob=${skip_prob}) ---"

  # Apply config (no restart needed)
  "$RPK" cluster config set raft_simulated_quorum_skip_probability "$skip_prob" \
    --brokers "$BROKERS" >/dev/null
  # Let the new value propagate to all nodes
  sleep 3

  # Confirm the value is set
  local actual
  actual=$("$RPK" cluster config get raft_simulated_quorum_skip_probability \
    --brokers "$BROKERS" 2>/dev/null | tail -1 || echo "?")
  log "  raft_simulated_quorum_skip_probability = $actual"

  if command -v kafka-producer-perf-test.sh >/dev/null 2>&1; then
    kafka-producer-perf-test.sh \
      --topic bench-topic \
      --num-records "$NUM_RECORDS" \
      --record-size "$RECORD_SIZE" \
      --throughput -1 \
      --producer-props \
        bootstrap.servers="$BROKERS" \
        acks=all \
        linger.ms=0 \
      2>&1 | tee "$out"
  else
    # Fallback: rpk produce loop (measures end-to-end latency)
    log "  kafka-producer-perf-test.sh not found; using rpk produce loop"
    local payload
    payload=$(python3 -c "print('x' * ${RECORD_SIZE})")
    local t0 t1 count=0
    t0=$(date +%s%3N)
    for i in $(seq 1 "$NUM_RECORDS"); do
      echo "$payload"
    done | "$RPK" topic produce bench-topic --acks -1 --brokers "$BROKERS" \
      > /dev/null
    t1=$(date +%s%3N)
    local elapsed_s elapsed_ms recs_per_sec
    elapsed_ms=$(( t1 - t0 ))
    elapsed_s=$(python3 -c "print(f'{${elapsed_ms}/1000:.2f}')")
    recs_per_sec=$(python3 -c "print(f'{${NUM_RECORDS}/${elapsed_ms}*1000:.0f}')")
    echo "${NUM_RECORDS} records sent in ${elapsed_s}s, ${recs_per_sec} records/sec" \
      | tee "$out"
  fi

  log "  Results saved to $out"
}

print_summary() {
  log ""
  log "═══════════════════════════════════════════════════════"
  log " RESULTS SUMMARY"
  log "═══════════════════════════════════════════════════════"
  log " delay_ms=${DELAY_MS}  record_size=${RECORD_SIZE}  num_records=${NUM_RECORDS}"
  log ""
  for f in "${RESULTS_DIR}"/*.txt; do
    local label
    label=$(basename "$f" .txt)
    # Extract the last summary line from kafka-producer-perf-test output
    local summary
    summary=$(grep -E "records sent|records/sec" "$f" | tail -1 || echo "(no data)")
    printf "  %-20s %s\n" "$label" "$summary"
  done
  log ""
  log " Capture fractions (requires at least baseline + p33 + p100):"
  python3 - "${RESULTS_DIR}" <<'PYEOF'
import sys, os, re

d = sys.argv[1]
def parse_recs_per_sec(path):
    try:
        with open(path) as f:
            for line in f:
                m = re.search(r'([\d.]+)\s+records/sec', line)
                if m:
                    return float(m.group(1))
    except Exception:
        pass
    return None

files = {os.path.basename(p)[:-4]: p for p in
         (os.path.join(d, f) for f in os.listdir(d) if f.endswith('.txt'))}

b   = parse_recs_per_sec(files.get('baseline',''))
p33 = parse_recs_per_sec(files.get('A_p33',''))
p100= parse_recs_per_sec(files.get('A_p100',''))

if b and p33 and p100 and p100 != b:
    cap = (p33 - b) / (p100 - b)
    print(f"  design1_capture_fraction = {cap:.2%}  (p33 gain / p100 gain)")
    print(f"  ceiling_improvement      = {(p100-b)/b:.2%}  (p100 vs baseline)")
else:
    missing = [k for k,v in {'baseline':b,'A_p33':p33,'A_p100':p100}.items() if not v]
    print(f"  Cannot compute capture fraction; missing: {missing}")
PYEOF
  log "═══════════════════════════════════════════════════════"
}

# ── main ─────────────────────────────────────────────────────────────────────

[[ "$(id -u)" -eq 0 ]] || die "This script must run as root (needed for dm-delay setup)"

mkdir -p "$RESULTS_DIR" "$LOG_DIR"

# Trap cleanup on exit
if [[ "$NO_TEARDOWN" == false ]]; then
  trap teardown EXIT
fi

# 1. Build
if [[ "$SKIP_BUILD" == false ]]; then
  log "Building Redpanda and rpk..."
  cd "$SCRIPT_DIR"
  bazel build --config=release //:redpanda //:rpk
  log "Build complete."
fi

[[ -x "$REDPANDA" ]] || die "Binary not found: $REDPANDA  (run without --skip-build)"
[[ -x "$RPK" ]]      || die "Binary not found: $RPK"

# 2. Set up simulated disks
if [[ "$SKIP_DISK_SETUP" == false ]]; then
  log "Setting up simulated disks (${DELAY_MS}ms write latency)..."
  "$SCRIPT_DIR/redpanda_setup_sim_disks.sh" "$DELAY_MS"
fi
verify_fsync_latency

# 3. Start three Redpanda nodes
log "Starting Redpanda nodes..."
rm -f "$PIDS_FILE"

"$REDPANDA" start \
  --node-id 0 --rpc-addr 127.0.0.1:33145 --kafka-addr 127.0.0.1:9092 \
  --advertise-rpc-addr 127.0.0.1:33145 --advertise-kafka-addr 127.0.0.1:9092 \
  --seeds "127.0.0.1:33145" --data-dir /mnt/rp1/data \
  --set redpanda.default_topic_replications=3 \
  > "$LOG_DIR/node0.log" 2>&1 &
echo $! >> "$PIDS_FILE"

"$REDPANDA" start \
  --node-id 1 --rpc-addr 127.0.0.1:33146 --kafka-addr 127.0.0.1:9093 \
  --advertise-rpc-addr 127.0.0.1:33146 --advertise-kafka-addr 127.0.0.1:9093 \
  --seeds "127.0.0.1:33145" --data-dir /mnt/rp2/data \
  > "$LOG_DIR/node1.log" 2>&1 &
echo $! >> "$PIDS_FILE"

"$REDPANDA" start \
  --node-id 2 --rpc-addr 127.0.0.1:33147 --kafka-addr 127.0.0.1:9094 \
  --advertise-rpc-addr 127.0.0.1:33147 --advertise-kafka-addr 127.0.0.1:9094 \
  --seeds "127.0.0.1:33145" --data-dir /mnt/rp3/data \
  > "$LOG_DIR/node2.log" 2>&1 &
echo $! >> "$PIDS_FILE"

log "  Node logs: $LOG_DIR/node{0,1,2}.log"

wait_for_cluster

# 4. Create benchmark topic
log "Creating bench-topic (partitions=${PARTITIONS}, replicas=3)..."
"$RPK" topic create bench-topic \
  --partitions "$PARTITIONS" \
  --replicas 3 \
  --brokers "$BROKERS" || true   # ignore if already exists

# 5. Run variants
run_variant baseline 0
run_variant A_p33    0.333
run_variant A_p100   1.0

# 6. Summary
print_summary

log "Done. Raw results in: $RESULTS_DIR"
