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
#   --write-mb-s N      Write bandwidth cap in MB/s       (default: 0, uncapped)
#   --warmup-records N  Unmeasured records before each run (default: 0)
#   --cooldown-seconds N Seconds to wait after each run    (default: 0)
#   --settle-seconds N  Seconds after topic/config changes (default: 5)
#   --throughput N      Kafka producer throughput cap      (default: -1, uncapped)
#   --producer-linger-ms N Kafka producer linger.ms        (default: 0)
#   --producer-batch-size N Kafka producer batch.size      (optional)
#   --producer-buffer-memory N Kafka producer buffer.memory (optional)
#   --producer-extra-prop K=V Extra kafka producer property (repeatable)
#   --variant-isolation MODE  none|topic|restart           (default: topic)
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
WRITE_MB_S=0
WARMUP_RECORDS=0
COOLDOWN_SECONDS=0
SETTLE_SECONDS=5
THROUGHPUT=-1
PRODUCER_LINGER_MS=0
PRODUCER_BATCH_SIZE=""
PRODUCER_BUFFER_MEMORY=""
PRODUCER_EXTRA_PROPS=()
VARIANT_ISOLATION="topic"
SKIP_BUILD=false
SKIP_DISK_SETUP=false
NO_TEARDOWN=false

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
RPK="${SCRIPT_DIR}/bazel-bin/src/go/rpk/cmd/rpk/rpk_/rpk"
REDPANDA="${SCRIPT_DIR}/bazel-bin/src/v/redpanda/redpanda"
LOG_DIR="/tmp/rp-bench-logs"
PIDS_FILE="/tmp/rp-bench-pids"
CONFIG_DIR="/tmp/rp-bench-config"

# ── argument parsing ─────────────────────────────────────────────────────────
while [[ $# -gt 0 ]]; do
  case "$1" in
    --delay-ms)        DELAY_MS="$2";       shift 2 ;;
    --record-size)     RECORD_SIZE="$2";    shift 2 ;;
    --num-records)     NUM_RECORDS="$2";    shift 2 ;;
    --partitions)      PARTITIONS="$2";     shift 2 ;;
    --results-dir)     RESULTS_DIR="$2";    shift 2 ;;
    --write-mb-s)      WRITE_MB_S="$2";     shift 2 ;;
    --warmup-records)  WARMUP_RECORDS="$2"; shift 2 ;;
    --cooldown-seconds) COOLDOWN_SECONDS="$2"; shift 2 ;;
    --settle-seconds)  SETTLE_SECONDS="$2"; shift 2 ;;
    --throughput)      THROUGHPUT="$2";     shift 2 ;;
    --producer-linger-ms) PRODUCER_LINGER_MS="$2"; shift 2 ;;
    --producer-batch-size) PRODUCER_BATCH_SIZE="$2"; shift 2 ;;
    --producer-buffer-memory) PRODUCER_BUFFER_MEMORY="$2"; shift 2 ;;
    --producer-extra-prop) PRODUCER_EXTRA_PROPS+=("$2"); shift 2 ;;
    --variant-isolation) VARIANT_ISOLATION="$2"; shift 2 ;;
    --skip-build)      SKIP_BUILD=true;     shift   ;;
    --skip-disk-setup) SKIP_DISK_SETUP=true; shift  ;;
    --no-teardown)     NO_TEARDOWN=true;    shift   ;;
    *) echo "Unknown option: $1"; exit 1 ;;
  esac
done

case "$VARIANT_ISOLATION" in
  none|topic|restart) ;;
  *) echo "Unknown --variant-isolation: $VARIANT_ISOLATION (expected none|topic|restart)"; exit 1 ;;
esac

BROKERS="127.0.0.1:9092"
RPK_FLAGS=(-X "brokers=${BROKERS}" -X "admin.hosts=127.0.0.1:9644")

# ── helpers ───────────────────────────────────────────────────────────────────
log()  { echo "[$(date '+%H:%M:%S')] $*"; }
die()  { echo "ERROR: $*" >&2; exit 1; }

wait_for_cluster() {
  log "Waiting for cluster to form..."
  local attempts=0
  until "$RPK" "${RPK_FLAGS[@]}" cluster info >/dev/null 2>&1; do
    (( ++attempts ))
    [[ $attempts -ge 60 ]] && die "Cluster did not form after 60s"
    sleep 1
  done
  log "Cluster is up."
}

wait_for_brokers() {
  log "Waiting for 3 brokers to register..."
  local attempts=0
  until [[ "$("$RPK" "${RPK_FLAGS[@]}" redpanda admin brokers list 2>/dev/null | grep -cE '^[[:space:]]*[0-9]+' || true)" -ge 3 ]]; do
    (( ++attempts ))
    [[ $attempts -ge 60 ]] && die "Cluster did not register 3 brokers after 60s"
    sleep 1
  done
  log "All brokers registered."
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
        (( ++i ))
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
  local node mnt ms
  for node in 1 2 3; do
    mnt="/mnt/rp${node}"
    log "Verifying dm-delay latency on ${mnt}..."
    ms=$(python3 - "$mnt" <<'PY'
import time, os, sys
mnt = sys.argv[1]
try:
    f = open(os.path.join(mnt, 'probe'), 'wb')
    t0 = time.monotonic()
    for _ in range(10):
        f.write(b'x'*4096)
        os.fsync(f.fileno())
    print(f'{(time.monotonic()-t0)/10*1000:.1f}')
except Exception as e:
    print('0', file=sys.stderr)
    sys.exit(1)
PY
)
    log "  ${mnt}: measured ${ms}ms per fsync (target: ~${DELAY_MS}ms)"
    if python3 -c "import sys; sys.exit(0 if float('${ms}') >= ${DELAY_MS} * 0.5 else 1)" 2>/dev/null; then
      log "  ${mnt}: latency looks correct."
    else
      log "  WARNING: measured latency on ${mnt} (${ms}ms) is below half of target (${DELAY_MS}ms)."
      log "  The skip knob may not show a signal on this hardware. Continuing anyway."
    fi
  done
}

write_node_config() {
  local node_id="$1"
  local rpc_port="$2"
  local kafka_port="$3"
  local admin_port="$4"
  local data_dir="$5"
  local cfg="${CONFIG_DIR}/node${node_id}.yaml"
  local seed_servers

  if [[ "$node_id" == "0" ]]; then
    seed_servers=" []"
  else
    seed_servers="
    - host:
        address: 127.0.0.1
        port: 33145"
  fi

  cat > "$cfg" <<EOF
redpanda:
  node_id: ${node_id}
  data_directory: ${data_dir}
  rpc_server:
    address: 127.0.0.1
    port: ${rpc_port}
  advertised_rpc_api:
    address: 127.0.0.1
    port: ${rpc_port}
  kafka_api:
    address: 127.0.0.1
    port: ${kafka_port}
  advertised_kafka_api:
    address: 127.0.0.1
    port: ${kafka_port}
  admin:
    address: 127.0.0.1
    port: ${admin_port}
  seed_servers:${seed_servers}
rpk:
  kafka_api:
    brokers:
      - 127.0.0.1:${kafka_port}
EOF
}

assign_node_cgroup() {
  local disk_node="$1"
  local pid="$2"
  local cgroup_file="/tmp/rp-sim/node${disk_node}.cgroup"

  if [[ -f "$cgroup_file" ]]; then
    local cgroup
    cgroup=$(cat "$cgroup_file")
    if [[ -d "$cgroup" ]]; then
      echo "$pid" > "$cgroup/cgroup.procs"
      log "  Assigned node $(( disk_node - 1 )) pid $pid to $cgroup"
    fi
  fi
}

start_nodes() {
  log "Starting Redpanda nodes..."
  rm -f "$PIDS_FILE"
  rm -rf "$CONFIG_DIR"
  mkdir -p "$CONFIG_DIR"

  write_node_config 0 33145 9092 9644 /mnt/rp1/data
  write_node_config 1 33146 9093 9645 /mnt/rp2/data
  write_node_config 2 33147 9094 9646 /mnt/rp3/data

  "$REDPANDA" --redpanda-cfg "$CONFIG_DIR/node0.yaml" \
    > "$LOG_DIR/node0.log" 2>&1 &
  echo $! >> "$PIDS_FILE"
  assign_node_cgroup 1 "$!"

  "$REDPANDA" --redpanda-cfg "$CONFIG_DIR/node1.yaml" \
    > "$LOG_DIR/node1.log" 2>&1 &
  echo $! >> "$PIDS_FILE"
  assign_node_cgroup 2 "$!"

  "$REDPANDA" --redpanda-cfg "$CONFIG_DIR/node2.yaml" \
    > "$LOG_DIR/node2.log" 2>&1 &
  echo $! >> "$PIDS_FILE"
  assign_node_cgroup 3 "$!"

  log "  Node logs: $LOG_DIR/node{0,1,2}.log"

  wait_for_cluster
  wait_for_brokers
}

delete_topic_if_exists() {
  if "$RPK" "${RPK_FLAGS[@]}" topic describe bench-topic >/dev/null 2>&1; then
    log "Deleting existing bench-topic..."
    "$RPK" "${RPK_FLAGS[@]}" topic delete bench-topic >/dev/null
    local attempts=0
    while "$RPK" "${RPK_FLAGS[@]}" topic describe bench-topic >/dev/null 2>&1; do
      (( ++attempts ))
      [[ $attempts -ge 60 ]] && die "bench-topic did not delete after 60s"
      sleep 1
    done
  fi
}

create_topic() {
  log "Creating bench-topic (partitions=${PARTITIONS}, replicas=3)..."
  "$RPK" "${RPK_FLAGS[@]}" topic create bench-topic \
    --partitions "$PARTITIONS" \
    --replicas 3 >/dev/null
  log "Settling topic metadata for ${SETTLE_SECONDS}s..."
  sleep "$SETTLE_SECONDS"
  "$RPK" "${RPK_FLAGS[@]}" topic describe bench-topic
}

prepare_topic_for_variant() {
  case "$VARIANT_ISOLATION" in
    none)
      if ! "$RPK" "${RPK_FLAGS[@]}" topic describe bench-topic >/dev/null 2>&1; then
        create_topic
      else
        log "Reusing existing bench-topic (--variant-isolation=none)."
      fi
      ;;
    topic|restart)
      delete_topic_if_exists
      create_topic
      ;;
  esac
}

producer_props() {
  local props=(
    "bootstrap.servers=${BROKERS}"
    "acks=all"
    "linger.ms=${PRODUCER_LINGER_MS}"
  )

  if [[ -n "$PRODUCER_BATCH_SIZE" ]]; then
    props+=("batch.size=${PRODUCER_BATCH_SIZE}")
  fi
  if [[ -n "$PRODUCER_BUFFER_MEMORY" ]]; then
    props+=("buffer.memory=${PRODUCER_BUFFER_MEMORY}")
  fi
  if [[ "${#PRODUCER_EXTRA_PROPS[@]}" -gt 0 ]]; then
    props+=("${PRODUCER_EXTRA_PROPS[@]}")
  fi

  printf '%s\n' "${props[@]}"
}

run_producer() {
  local records="$1"
  local out="$2"

  if command -v kafka-producer-perf-test.sh >/dev/null 2>&1; then
    local props=()
    while IFS= read -r prop; do
      props+=("$prop")
    done < <(producer_props)

    kafka-producer-perf-test.sh \
      --topic bench-topic \
      --num-records "$records" \
      --record-size "$RECORD_SIZE" \
      --throughput "$THROUGHPUT" \
      --producer-props "${props[@]}" \
      2>&1 | tee "$out"
  else
    # Fallback: rpk produce loop (measures end-to-end latency)
    log "  kafka-producer-perf-test.sh not found; using rpk produce loop"
    local payload
    payload=$(python3 -c "print('x' * ${RECORD_SIZE})")
    local t0 t1 elapsed_s elapsed_ms recs_per_sec
    t0=$(date +%s%3N)
    for i in $(seq 1 "$records"); do
      echo "$payload"
    done | "$RPK" "${RPK_FLAGS[@]}" topic produce bench-topic --acks -1 \
      > /dev/null
    t1=$(date +%s%3N)
    elapsed_ms=$(( t1 - t0 ))
    elapsed_s=$(python3 -c "print(f'{${elapsed_ms}/1000:.2f}')")
    recs_per_sec=$(python3 -c "print(f'{${records}/${elapsed_ms}*1000:.0f}')")
    echo "${records} records sent in ${elapsed_s}s, ${recs_per_sec} records/sec" \
      | tee "$out"
  fi
}

capture_io_stat() {
  local out="$1"
  for node in 1 2 3; do
    local cgroup_file="/tmp/rp-sim/node${node}.cgroup"
    if [[ -f "$cgroup_file" ]]; then
      local cgroup
      cgroup=$(cat "$cgroup_file")
      if [[ -f "$cgroup/io.stat" ]]; then
        echo "## node${node} ${cgroup}/io.stat" >> "$out"
        cat "$cgroup/io.stat" >> "$out"
      fi
    fi
  done
}

capture_fsync_metrics() {
  local out="$1"
  local port
  for port in 9644 9645 9646; do
    echo "## admin port ${port} segment_appender_fsyncs" >> "$out"
    curl -sf "http://127.0.0.1:${port}/metrics" 2>/dev/null \
      | grep 'segment_appender_fsyncs' >> "$out" || true
  done
}

write_variant_metadata() {
  local label="$1"
  local skip_prob="$2"
  local meta="$3"

  {
    echo "label=${label}"
    echo "skip_probability=${skip_prob}"
    echo "delay_ms=${DELAY_MS}"
    echo "write_mb_s=${WRITE_MB_S}"
    echo "record_size=${RECORD_SIZE}"
    echo "num_records=${NUM_RECORDS}"
    echo "partitions=${PARTITIONS}"
    echo "warmup_records=${WARMUP_RECORDS}"
    echo "cooldown_seconds=${COOLDOWN_SECONDS}"
    echo "settle_seconds=${SETTLE_SECONDS}"
    echo "throughput=${THROUGHPUT}"
    echo "producer_properties:"
    producer_props | sed 's/^/  /'
    echo ""
    echo "cluster config:"
    "$RPK" "${RPK_FLAGS[@]}" cluster config get raft_simulated_quorum_skip_probability 2>/dev/null || true
    "$RPK" "${RPK_FLAGS[@]}" cluster config get raft_replica_max_flush_delay_ms 2>/dev/null || true
    echo ""
    echo "topic:"
    "$RPK" "${RPK_FLAGS[@]}" topic describe bench-topic 2>/dev/null || true
    echo ""
    echo "io.stat before:"
  } > "$meta"
  capture_io_stat "$meta"
  echo "" >> "$meta"
  echo "fsync metrics before:" >> "$meta"
  capture_fsync_metrics "$meta"
}

finish_variant_metadata() {
  local meta="$1"
  {
    echo ""
    echo "io.stat after:"
  } >> "$meta"
  capture_io_stat "$meta"
  echo "" >> "$meta"
  echo "fsync metrics after:" >> "$meta"
  capture_fsync_metrics "$meta"
}

run_variant() {
  local label="$1"
  local skip_prob="$2"
  local out="${RESULTS_DIR}/${label}.txt"
  local meta="${RESULTS_DIR}/${label}.metadata.txt"

  log "--- Variant: $label (skip_prob=${skip_prob}) ---"

  if [[ "$VARIANT_ISOLATION" == "restart" ]]; then
    stop_nodes
    start_nodes
  fi

  prepare_topic_for_variant

  # Apply config (no restart needed)
  "$RPK" "${RPK_FLAGS[@]}" cluster config set \
    raft_simulated_quorum_skip_probability "$skip_prob" >/dev/null
  # Let topic metadata and the new value propagate to all nodes.
  log "Settling config for ${SETTLE_SECONDS}s..."
  sleep "$SETTLE_SECONDS"

  # Confirm the value is set
  local actual
  actual=$("$RPK" "${RPK_FLAGS[@]}" cluster config get \
    raft_simulated_quorum_skip_probability 2>/dev/null | tail -1 || echo "?")
  log "  raft_simulated_quorum_skip_probability = $actual"

  if [[ "$WARMUP_RECORDS" -gt 0 ]]; then
    log "  Warmup: producing ${WARMUP_RECORDS} records (not included in summary)..."
    run_producer "$WARMUP_RECORDS" "${RESULTS_DIR}/${label}.warmup.txt" >/dev/null
  fi

  write_variant_metadata "$label" "$skip_prob" "$meta"
  run_producer "$NUM_RECORDS" "$out"
  finish_variant_metadata "$meta"

  log "  Results saved to $out"
  log "  Metadata saved to $meta"

  if [[ "$COOLDOWN_SECONDS" -gt 0 ]]; then
    log "  Cooling down for ${COOLDOWN_SECONDS}s..."
    sleep "$COOLDOWN_SECONDS"
  fi
}

print_summary() {
  log ""
  log "═══════════════════════════════════════════════════════"
  log " RESULTS SUMMARY"
  log "═══════════════════════════════════════════════════════"
  log " delay_ms=${DELAY_MS}  record_size=${RECORD_SIZE}  num_records=${NUM_RECORDS}"
  log ""
  for f in "${RESULTS_DIR}"/*.txt; do
    [[ "$f" == *.warmup.txt || "$f" == *.metadata.txt ]] && continue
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
    recs_per_sec = None
    try:
        with open(path) as f:
            for line in f:
                m = re.search(r'([\d.]+)\s+records/sec', line)
                if m:
                    # kafka-producer-perf-test emits periodic interval samples
                    # before the final aggregate; keep the last match.
                    recs_per_sec = float(m.group(1))
    except Exception:
        pass
    return recs_per_sec

files = {os.path.basename(p)[:-4]: p for p in
         (os.path.join(d, f) for f in os.listdir(d)
          if f.endswith('.txt')
          and not f.endswith('.warmup.txt')
          and not f.endswith('.metadata.txt'))}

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
  log "Setting up simulated disks (${DELAY_MS}ms write latency, ${WRITE_MB_S} MB/s write cap; 0=uncapped)..."
  "$SCRIPT_DIR/redpanda_setup_sim_disks.sh" "$DELAY_MS" "$WRITE_MB_S"
fi
verify_fsync_latency

# 3. Start three Redpanda nodes
start_nodes

# 4. Run variants
run_variant baseline 0
run_variant A_p33    0.333
run_variant A_p100   1.0

# 5. Summary
print_summary

log "Done. Raw results in: $RESULTS_DIR"
