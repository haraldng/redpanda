#!/usr/bin/env bash
# Runs redpanda_metronome_bench.sh across multiple simulated disk tiers.
#
# Usage: sudo ./redpanda_metronome_tier_bench.sh [options]
#
# Options:
#   --num-records N     Records per variant run       (default: 200000)
#   --record-size N     Producer record size          (default: 1024)
#   --partitions N      Topic partition count         (default: 1)
#   --results-dir DIR   Root output directory         (default: ./bench_results_tiers/<timestamp>)
#   --skip-build        Reuse existing Bazel binaries
#   --aio-max-nr N      fs.aio-max-nr value to set    (default: 1048576)
#   --no-aio-tune       Do not change fs.aio-max-nr

set -uo pipefail

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
BENCH="${SCRIPT_DIR}/redpanda_metronome_bench.sh"
TEARDOWN="${SCRIPT_DIR}/redpanda_teardown_sim_disks.sh"

NUM_RECORDS=200000
RECORD_SIZE=1024
PARTITIONS=1
RESULTS_DIR="${SCRIPT_DIR}/bench_results_tiers/$(date '+%Y%m%d-%H%M%S')"
SKIP_BUILD=false
AIO_MAX_NR=1048576
TUNE_AIO=true

# Tier definitions: "name delay_ms write_mb_s"
# delay_ms   — dm-delay write latency added to each block-layer completion
# write_mb_s — cgroups v2 io.max wbps cap (0 = uncapped)
TIERS=(
  "nvme      0   0"
  "ssd-fast  1   400"
  "ssd-slow  3   240"
  "hdd       8   100"
)

log() { echo "[$(date '+%H:%M:%S')] $*"; }
die() { echo "ERROR: $*" >&2; exit 1; }

parse_recs_per_sec() {
  local file="$1"
  python3 - "$file" <<'PY'
import re
import sys

path = sys.argv[1]
try:
    with open(path) as f:
        text = f.read()
except OSError:
    print("-")
    raise SystemExit

matches = re.findall(r"([\d.]+)\s+records/sec", text)
print(matches[-1] if matches else "-")
PY
}

print_final_summary() {
  echo ""
  log "============================================================"
  log "FINAL TIER RESULTS"
  log "============================================================"
  printf "%-10s %8s %10s %12s %12s %12s %12s %12s\n" \
    "tier" "delay_ms" "write_mb_s" "baseline" "A_p33" "A_p100" "capture" "ceiling"

  for tier in "${TIERS[@]}"; do
    read -r name delay_ms write_mb_s <<< "$tier"
    tier_dir="${RESULTS_DIR}/${name}"
    baseline=$(parse_recs_per_sec "${tier_dir}/baseline.txt")
    p33=$(parse_recs_per_sec "${tier_dir}/A_p33.txt")
    p100=$(parse_recs_per_sec "${tier_dir}/A_p100.txt")

    read -r capture ceiling < <(python3 - "$baseline" "$p33" "$p100" <<'PY'
import sys

try:
    b, p33, p100 = (float(v) for v in sys.argv[1:4])
    if b and p100 != b:
        capture = (p33 - b) / (p100 - b) * 100
        ceiling = (p100 - b) / b * 100
        print(f"{capture:.2f}% {ceiling:.2f}%")
    else:
        print("- -")
except Exception:
    print("- -")
PY
)

    printf "%-10s %8s %10s %12s %12s %12s %12s %12s\n" \
      "$name" "$delay_ms" "$write_mb_s" "$baseline" "$p33" "$p100" "$capture" "$ceiling"
  done

  echo ""
  log "Per-tier logs and raw results: ${RESULTS_DIR}"
  log "Status file: ${STATUS_FILE}"
}

usage() {
  sed -n '2,15p' "$0" | sed 's/^# \{0,1\}//'
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --num-records) NUM_RECORDS="$2"; shift 2 ;;
    --record-size) RECORD_SIZE="$2"; shift 2 ;;
    --partitions) PARTITIONS="$2"; shift 2 ;;
    --results-dir) RESULTS_DIR="$2"; shift 2 ;;
    --skip-build) SKIP_BUILD=true; shift ;;
    --aio-max-nr) AIO_MAX_NR="$2"; shift 2 ;;
    --no-aio-tune) TUNE_AIO=false; shift ;;
    -h|--help) usage; exit 0 ;;
    *) die "Unknown option: $1" ;;
  esac
done

[[ "$(id -u)" -eq 0 ]] || die "This script must run as root"
[[ -x "$BENCH" ]] || die "Benchmark script not executable: $BENCH"
[[ -x "$TEARDOWN" ]] || die "Teardown script not executable: $TEARDOWN"

mkdir -p "$RESULTS_DIR"
STATUS_FILE="${RESULTS_DIR}/status.tsv"
printf "tier\tdelay_ms\twrite_mb_s\tstatus\tresults_dir\n" > "$STATUS_FILE"

if [[ "$TUNE_AIO" == true ]]; then
  log "Setting fs.aio-max-nr=${AIO_MAX_NR}"
  sysctl -w "fs.aio-max-nr=${AIO_MAX_NR}" >/dev/null
fi

if [[ "$SKIP_BUILD" == false ]]; then
  log "Building Redpanda and rpk once before tier runs..."
  (cd "$SCRIPT_DIR" && bazel build --config=release //:redpanda //:rpk) || exit 1
  log "Build complete."
fi

overall_status=0

for tier in "${TIERS[@]}"; do
  read -r name delay_ms write_mb_s <<< "$tier"
  tier_dir="${RESULTS_DIR}/${name}"
  log_file="${tier_dir}/run.log"
  mkdir -p "$tier_dir"

  log "============================================================"
  log "Tier ${name}: delay_ms=${delay_ms}, write_mb_s=${write_mb_s}"
  log "Results: ${tier_dir}"

  # Always start from a clean simulated disk state, even after a failed run.
  "$TEARDOWN" >/dev/null 2>&1 || true

  "$BENCH" \
    --skip-build \
    --delay-ms "$delay_ms" \
    --write-mb-s "$write_mb_s" \
    --record-size "$RECORD_SIZE" \
    --num-records "$NUM_RECORDS" \
    --partitions "$PARTITIONS" \
    --results-dir "$tier_dir" \
    2>&1 | tee "$log_file"
  status=${PIPESTATUS[0]}

  "$TEARDOWN" >/dev/null 2>&1 || true

  if [[ "$status" -eq 0 ]]; then
    log "Tier ${name} completed successfully."
    printf "%s\t%s\t%s\tok\t%s\n" "$name" "$delay_ms" "$write_mb_s" "$tier_dir" >> "$STATUS_FILE"
  else
    log "Tier ${name} failed with exit code ${status}; continuing to next tier."
    printf "%s\t%s\t%s\tfailed:%s\t%s\n" "$name" "$delay_ms" "$write_mb_s" "$status" "$tier_dir" >> "$STATUS_FILE"
    overall_status=1
  fi
done

print_final_summary

log "============================================================"
log "Tier campaign complete. Status: ${STATUS_FILE}"
log "Results root: ${RESULTS_DIR}"

exit "$overall_status"
