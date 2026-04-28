# Metronome benchmark instructions

This document describes how to run the benchmarks for the quorum-rotating Raft WAL
sync feature (`raft_simulated_quorum_skip_probability`).

Two tiers exist. Run Tier A first; it takes ~minutes and gives a quick signal about
whether fsync cost is visible at all on your hardware. Tier B is the meaningful
experiment and requires cloud-attached storage.

---

## Build prerequisites

Build must happen in a Linux environment (macOS aarch64 is not supported by the
Redpanda toolchain). On a Linux x86-64 host:

```bash
# Install Bazelisk once
wget -O ~/bin/bazel https://github.com/bazelbuild/bazelisk/releases/latest/download/bazelisk-linux-amd64
chmod +x ~/bin/bazel
export PATH="$HOME/bin:$PATH"

# Install system deps (first time or after updates)
sudo ./bazel/install-deps.sh
```

---

## Tier A — in-process microbenchmark

Uses `raft_replicate_rpbench`, which runs a 3-node in-process Raft group and measures
`replicate()` latency without real disk I/O (the storage layer uses Seastar's in-memory
testing back-end). This bench is fast but **will not show a signal for WAL-related
changes on NVMe or faster hardware** — it is useful only as a sanity check that the
code path is exercised.

### Build

```bash
bazel build --config=release //src/v/raft/tests:raft_replicate_rpbench
```

### Run baseline (no skip)

```bash
bazel run --config=release //src/v/raft/tests:raft_replicate_rpbench -- \
  --perf-tests-iterations 5000 \
  2>&1 | tee bench_baseline.txt
```

The benchmark runs the following cases automatically:
- `quorum_ack_enqueue_16B` / `quorum_ack_enqueue_16KiB`
- `quorum_ack_replicate_16B` / `quorum_ack_replicate_16KiB`
- `leader_ack_replicate_16B` / `leader_ack_replicate_16KiB`

Output format (Seastar perf-tests):
```
quorum_ack_replicate_16B:  avg=12.3 µs  median=11.8 µs  99%=18.4 µs
```

### Run with skip probability

Set the `RAFT_SKIP_PROB` environment variable before running:

```bash
RAFT_SKIP_PROB=0.333 bazel run --config=release //src/v/raft/tests:raft_replicate_rpbench -- \
  --perf-tests-iterations 5000 \
  2>&1 | tee bench_skip_p33.txt
```

The benchmark reads `RAFT_SKIP_PROB` at startup and calls
`config::shard_local_cfg().raft_simulated_quorum_skip_probability.set_value(p)` on
all shards before the first iteration.

**Expected result on NVMe / in-memory:** no statistically significant difference
(p ≈ 0.10–0.50 across 5 runs). This is expected — NVMe fsync latency is ~0.05–0.1 ms,
which is below the noise floor of a 3-node loopback test. If you see no difference,
proceed to Tier B.

---

## Tier B — end-to-end cluster benchmark

This is the meaningful experiment. It requires three machines with **network-attached
SSD** (see hardware requirements below).

### Hardware requirements

| Platform | Recommended disk | Avoid |
|----------|-----------------|-------|
| GCP | `pd-ssd`, 500 GB, `n2-standard-8` | local SSD (`--local-ssd`), `pd-extreme` |
| AWS | `gp3`, 500 GB, 6000 IOPS, `m6i.2xlarge` | instance store, `gp2` |

**Simulated disks (single Linux host):** If you do not have cloud-attached storage,
`redpanda_setup_sim_disks.sh` creates three dm-delay loop devices that add configurable
write latency to `fdatasync`. This is sufficient to validate that the skip knob produces
a signal — the gains are proportional to simulated latency.

```bash
# Add 5ms write latency (models a typical pd-ssd)
sudo ./redpanda_setup_sim_disks.sh 5

# Verify: should print ~5ms per fsync
python3 -c "
  import time, os
  f = open('/mnt/rp1/probe', 'wb')
  t0 = time.monotonic()
  [f.write(b'x'*4096) or os.fsync(f.fileno()) for _ in range(20)]
  print(f'{(time.monotonic()-t0)/20*1000:.1f}ms per fsync')
"

# Tear down after the benchmark
sudo ./redpanda_teardown_sim_disks.sh
```

All three nodes should run on separate data dirs (/mnt/rp{1,2,3}/data) to ensure
each gets its own dm-delay device. Running multiple nodes on the same physical
device would merge their I/O queues and reduce the visible latency benefit.

Before running, verify the disk is the bottleneck. Start the cluster and check the
`segment_appender_fsyncs` metric (see Metrics section below). If p50 fsync latency is
below 0.5 ms, the workload is not disk-bound and the feature will show no signal on
this hardware.

### Build

Build Redpanda and `rpk` on a Linux x86-64 host:

```bash
bazel build --config=release //:redpanda //:rpk
```

Binaries will be at:
- `bazel-bin/redpanda`
- `bazel-bin/rpk`

### Cluster setup (3 nodes)

**On real hardware** (three separate machines), start Redpanda on each:

```bash
# Replace <node_N_ip> with actual IPs
redpanda start \
  --node-id 0 \                          # change per node: 0, 1, 2
  --seeds "<node_0_ip>:33145" \
  --advertise-rpc-addr "<this_node_ip>:33145" \
  --advertise-kafka-addr "<this_node_ip>:9092" \
  --data-dir /var/lib/redpanda/data \
  --set redpanda.default_topic_replications=3
```

**On a single Linux host with simulated disks** (after running `redpanda_setup_sim_disks.sh`):

```bash
# Node 0 (foreground terminal 1)
redpanda start \
  --node-id 0 \
  --rpc-addr 127.0.0.1:33145 \
  --kafka-addr 127.0.0.1:9092 \
  --advertise-rpc-addr 127.0.0.1:33145 \
  --advertise-kafka-addr 127.0.0.1:9092 \
  --seeds "127.0.0.1:33145" \
  --data-dir /mnt/rp1/data

# Node 1 (terminal 2)
redpanda start \
  --node-id 1 \
  --rpc-addr 127.0.0.1:33146 \
  --kafka-addr 127.0.0.1:9093 \
  --advertise-rpc-addr 127.0.0.1:33146 \
  --advertise-kafka-addr 127.0.0.1:9093 \
  --seeds "127.0.0.1:33145" \
  --data-dir /mnt/rp2/data

# Node 2 (terminal 3)
redpanda start \
  --node-id 2 \
  --rpc-addr 127.0.0.1:33147 \
  --kafka-addr 127.0.0.1:9094 \
  --advertise-rpc-addr 127.0.0.1:33147 \
  --advertise-kafka-addr 127.0.0.1:9094 \
  --seeds "127.0.0.1:33145" \
  --data-dir /mnt/rp3/data
```

Wait for the cluster to form:
```bash
rpk cluster info --brokers 127.0.0.1:9092    # single-host
# or
rpk cluster info --brokers <node_0_ip>:9092  # multi-host
```

### Create a benchmark topic

```bash
rpk topic create bench-topic \
  --partitions 1 \
  --replicas 3 \
  --brokers <node_0_ip>:9092
```

For a higher-concurrency test, use `--partitions 16`.

### Set config knobs

All settings take effect immediately (no restart). Set them via `rpk`:

```bash
# Baseline: all defaults (write_caching off, skip_prob 0)
rpk cluster config set write_caching_default default_false --brokers <node_0_ip>:9092
rpk cluster config set raft_simulated_quorum_skip_probability 0 --brokers <node_0_ip>:9092
```

### Run the workload

Use `rpk topic produce` in a loop, or use a Kafka benchmark client
(e.g., `kafka-producer-perf-test.sh` from the Apache Kafka distribution):

```bash
# rpk approach (simple, measures produce latency on the client side)
for i in $(seq 1 100000); do
  echo "payload-$i"
done | rpk topic produce bench-topic \
  --acks -1 \                            # acks=all (quorum ack)
  --brokers <node_0_ip>:9092 \
  2>&1 | tail -5
```

Or use kafka-producer-perf-test for throughput-focused measurement:

```bash
kafka-producer-perf-test.sh \
  --topic bench-topic \
  --num-records 500000 \
  --record-size 1024 \
  --throughput -1 \
  --producer-props \
    bootstrap.servers=<node_0_ip>:9092 \
    acks=all \
    linger.ms=0 \
  2>&1 | tee results_baseline.txt
```

Output format:
```
500000 records sent, 38420 records/sec (37.52 MB/sec), 25.4 ms avg latency, 87.0 ms max latency
```

The helper script uses `kafka-producer-perf-test.sh` automatically when it is on
`PATH`. It also supports warmup, cooldown, topic isolation, and producer tuning:

```bash
sudo ./redpanda_metronome_bench.sh \
  --skip-build \
  --num-records 5000000 \
  --record-size 4096 \
  --partitions 32 \
  --delay-ms 8 \
  --write-mb-s 100 \
  --warmup-records 250000 \
  --settle-seconds 15 \
  --cooldown-seconds 10 \
  --throughput -1 \
  --producer-linger-ms 10 \
  --producer-batch-size 262144 \
  --producer-buffer-memory 268435456 \
  --variant-isolation topic \
  --results-dir bench_results_hdd_p32_rec4k
```

`--variant-isolation topic` is the default. It deletes and recreates
`bench-topic` for each variant, then runs settle, warmup, the measured workload,
and cooldown. Use `--variant-isolation restart` for stricter isolation between
variants, or `--variant-isolation none` only for quick smoke tests.

Each variant writes:
- `<label>.txt`: measured producer output used by the summary
- `<label>.warmup.txt`: unmeasured warmup output when `--warmup-records > 0`
- `<label>.metadata.txt`: producer properties, topic/config state, cgroup
  `io.stat`, and `segment_appender_fsyncs` snapshots before and after the run

### Variants to run

Run each variant for at least 60 seconds of steady-state throughput. Capture
`records/sec` and `avg latency` for each.

| Label | Commands to set before the run |
|-------|-------------------------------|
| `baseline` | `write_caching_default=default_false`, `raft_simulated_quorum_skip_probability=0` |
| `wc_on` | `write_caching_default=default_true`, `raft_simulated_quorum_skip_probability=0` |
| `A_p33` | `write_caching_default=default_false`, `raft_simulated_quorum_skip_probability=0.333` |
| `A_p100` | `write_caching_default=default_false`, `raft_simulated_quorum_skip_probability=1.0` |
| `A_wc_p33` | `write_caching_default=default_true`, `raft_simulated_quorum_skip_probability=0.333` |

### Change a setting between runs

```bash
rpk cluster config set raft_simulated_quorum_skip_probability 0.333 \
  --brokers <node_0_ip>:9092

# Verify it took effect
rpk cluster config get raft_simulated_quorum_skip_probability \
  --brokers <node_0_ip>:9092
```

Wait ~5 seconds after each change for the new value to propagate to all nodes before
starting the next run.

### Warmup, cooldown, and cleanup

Warmup is useful because the first few seconds of a run often include metadata
refresh, leader movement, allocation, and cache effects. Use `--warmup-records`
to send unmeasured traffic after the topic and config settle but before the
measured producer run.

Cooldown is useful after a measured run because queued producer requests, Raft
flushers, dirty writeback, and metadata updates can otherwise spill into the next
variant. Use `--cooldown-seconds` when comparing latency tails or when the logs
show `NOT_LEADER_OR_FOLLOWER` warnings.

The script still performs full process-level cleanup on exit: it stops Redpanda,
unmounts `/mnt/rp{1,2,3}`, removes dm-delay devices, detaches loop devices, and
removes cgroups. Image files under `/tmp/rp-sim` are intentionally retained so
the next setup can reuse allocation; fresh setup reformats the simulated devices.

For per-variant cleanup, prefer the default `--variant-isolation topic`. It
recreates the topic before each variant and avoids carrying topic data or stale
partitioning across baseline, `A_p33`, and `A_p100`. Use
`--variant-isolation restart` if you need to eliminate broker-local state between
variants as well.

### Metrics

Monitor fsync activity on any node via the Prometheus endpoint (port 9644 by default):

```bash
# Raw fsync counter (increases with each fdatasync call)
curl -s http://<node_ip>:9644/metrics | grep segment_appender_fsyncs

# Watch it increment during a run
watch -n 1 "curl -s http://<node_ip>:9644/metrics | grep segment_appender_fsyncs"
```

At `raft_simulated_quorum_skip_probability=1.0` you should see the fsync rate on
follower nodes drop toward the bytes-threshold-driven rate (one fsync per 256 KB of
appended data by default, set by `raft_replica_max_pending_flush_bytes`).

The flusher timer interval is controlled by `raft_replica_max_flush_delay_ms` (default
100 ms). You can widen it to make the difference between `baseline` and `A_p100` more
pronounced:

```bash
rpk cluster config set raft_replica_max_flush_delay_ms 500 \
  --brokers <node_0_ip>:9092
```

### Analysis

Compute capture fractions (matching the formulas in METRONOME-README.md):

```
# Throughput (higher is better)
design1_capture = (A_p33 - baseline) / (A_p100 - baseline)
wc_capture      = (wc_on  - baseline) / (A_p100 - baseline)

# Latency (lower is better, so invert the sign)
design1_lat_capture = (baseline_lat - A_p33_lat) / (baseline_lat - A_p100_lat)
```

**Interpretation:**

- `wc_capture ≈ design1_capture`: `write_caching` already captures most of the gain;
  per-entry rotating skip adds little marginal benefit. Proceed to Phase B
  (commit-quorum relaxation) if further improvement is wanted.
- `design1_capture` is large and `wc_capture` is small: the per-entry timer-skip knob
  provides gain beyond what write_caching delivers. This would be surprising given the
  architecture, but worth investigating further.
- All gains near zero: the workload is not disk-bound on this hardware. Verify
  `segment_appender_fsyncs` is actually increasing during the run and check fsync
  latency with `iostat -x 1` on the host.

---

## Troubleshooting

**Commits stall / producer times out at high skip probability:**
The bytes threshold flush is not firing fast enough. Lower
`raft_replica_max_pending_flush_bytes` to force more frequent bytes-path flushes:
```bash
rpk cluster config set raft_replica_max_pending_flush_bytes 4096 \
  --brokers <node_0_ip>:9092
```

**No difference between baseline and A_p100:**
Check that fsync latency is above 0.5 ms on this hardware using `iostat`:
```bash
iostat -x 1 5    # look at await (ms) for the data disk device
```
If await < 0.5 ms, the disk is not the bottleneck and this feature will not show
signal on this hardware.

**Throughput gains are small but latency tails improve:**
Try a throughput-focused profile with more partitions, larger records, and
producer batching:

```bash
sudo ./redpanda_metronome_bench.sh \
  --skip-build \
  --num-records 5000000 \
  --record-size 4096 \
  --partitions 32 \
  --delay-ms 8 \
  --write-mb-s 100 \
  --warmup-records 250000 \
  --settle-seconds 15 \
  --cooldown-seconds 10 \
  --producer-linger-ms 10 \
  --producer-batch-size 262144 \
  --producer-buffer-memory 268435456 \
  --results-dir bench_results_hdd_p32_rec4k
```

For a controlled-latency profile, cap offered load near the baseline saturation
point instead of using max-throughput mode:

```bash
sudo ./redpanda_metronome_bench.sh \
  --skip-build \
  --num-records 1000000 \
  --record-size 1024 \
  --partitions 16 \
  --delay-ms 8 \
  --write-mb-s 100 \
  --warmup-records 100000 \
  --throughput 6500 \
  --settle-seconds 15 \
  --cooldown-seconds 10 \
  --results-dir bench_results_hdd_p16_fixed6500
```

**Cluster loses leader during benchmark:**
High skip probability means followers flush less often. If the leader times out
waiting for follower acks, it may step down. Increase the election timeout:
```bash
rpk cluster config set raft_heartbeat_timeout_ms 5000 \
  --brokers <node_0_ip>:9092
```

**Data loss after restart:**
This is expected and documented. `raft_simulated_quorum_skip_probability > 0`
intentionally reduces durability guarantees. Do not use in production. Always
restart the cluster from scratch between benchmark runs.
