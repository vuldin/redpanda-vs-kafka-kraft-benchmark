# Redpanda vs. Kafka (KRaft mode) benchmark

An [OpenMessaging Benchmark](https://github.com/openmessaging/benchmark)
(OMB) harness that stands up a Redpanda cluster and an Apache Kafka cluster
running in [KRaft mode](https://kafka.apache.org/documentation/#kraft) (no
ZooKeeper) on comparable cloud hardware, runs the same workload against
both, and summarizes the results side by side.

The workload is a conventional single-topic, high-rate shape (1 topic, 12
partitions, 1024B messages, 100k msg/s target) - the kind most published
OMB comparisons use, so results here are easy to sanity-check against
other published numbers for comparable hardware.

This is not a claim that one system is always faster than the other - see
`docs/05-known-limitations.md` for what this harness does and doesn't
actually model, read before trusting any number it produces.

## A note on tuning

Neither backend received workload-specific or performance-motivated
tuning. Nothing here was adjusted after watching a result come back and
trying to make either system look better, and nothing differs between
the two backends' client-side config (`driver/*.yaml` is identical
field-for-field wherever both drivers support the same key).

That's a different claim from "untouched install defaults", though -
a literal hands-off default config isn't representative of how either
system is actually run, and applying that literally would have
asymmetrically penalized Kafka, whose out-of-the-box heap and thread
pools aren't sized to run at any real throughput at all (not "run more
slowly" - it would fail to keep up or fall over). Concretely:

- **Redpanda** runs `rpk redpanda mode production`
  (`ansible/deploy-redpanda.yaml`) - Redpanda's own standard production
  startup profile (OS/NIC/CPU tuning), not the raw state it's in right
  after `apt install`. `write_caching_default=true` is also set: by
  default Redpanda fsyncs to disk before acking an `acks=all` produce,
  where Kafka's `acks=all` doesn't fsync - write caching makes Redpanda
  ack the same way Kafka does.
- **Kafka** runs with its JVM heap raised from Apache Kafka's own
  shipped default (~1GB) to 8GB, and `num.network.threads`,
  `num.replica.fetchers`, `replica.fetch.max.bytes`, and
  `message.max.bytes` raised above their shipped defaults
  (`ansible/templates/server.properties.j2`,
  `ansible/templates/kafka.service.j2`). Without this it doesn't run at
  this throughput, period. It also gets its own normal production OS
  tuning (swappiness, TCP buffers, disabled THP, NVMe scheduler) as the
  parity for Redpanda's `mode production` tuner.
- A few other `server.properties` lines that look like deviations -
  `log.retention.hours`, `log.segment.bytes`,
  `offsets.topic.replication.factor`, the `transaction.state.log.*`
  settings - are actually Apache Kafka's own real shipped defaults,
  just stated explicitly rather than left implicit.
- Replication factor 3 and `min.insync.replicas=2` are applied
  identically on both sides (`driver/*.yaml`'s `topicConfig`, and
  Kafka's broker-level defaults) for a symmetric durability posture,
  not a performance choice for either one.

If you want a strict default-vs-default comparison, or want to tune
either side further for your own hardware or workload, that's exactly
what this repo is a starting point for - just apply any change to both
sides the same way, or say plainly in your own write-up if you don't.

## Example results

Single run (3-broker clusters, `i4i.xlarge`, one cluster placement group
per backend, one AZ - see `terraform/variables.tf`). Not statistically
validated - see `docs/04-compare-results.md`.

```
=== steady-aggregate-throughput ===
backend        runs  publish MB/s  consume MB/s  backlog max pub failed cons failed
redpanda          1       102.449       204.899          869          0           0
kafka-kraft       1       102.436       204.871          284          0           0

publish latency percentiles:
backend            p50 ms     p90 ms     p95 ms     p99 ms   p99.9 ms
redpanda              1.8        4.1        5.3        7.9       11.7
kafka-kraft           1.4        1.9        2.1        3.8       17.1

end-to-end latency percentiles:
backend            p50 ms     p90 ms     p95 ms     p99 ms   p99.9 ms
redpanda              2.5        4.6        5.8        8.4       12.2
kafka-kraft           2.1        2.8        3.0        4.6       17.8

publish p99 tail jitter (variability of p99 across the run's sampling
windows, not the single aggregated p99 above - see docs/04-compare-results.md):
backend         stdev ms   cov %   min ms   max ms  windows
redpanda            0.65     8.1     7.42    13.25       90
kafka-kraft         2.67    75.7     2.36    25.70       90
```

See "A note on tuning" above for exactly what each backend's
configuration does and doesn't deviate from its own shipped defaults.

## Prerequisites

- An AWS account and credentials in your shell environment (or another
  cloud, with the Terraform adapted - see `terraform/main.tf`).
- Terraform >= 1.3, Ansible >= 2.14, and the `ansible.posix` /
  `community.general` collections (`ansible-galaxy collection install -r
  ansible/requirements.yaml`).
- An SSH key pair to import into EC2.
- [Redpanda's OMB fork](https://github.com/redpanda-data/openmessaging-benchmark),
  either built from source on first run (the default; needs a JDK + Maven on
  the client machines, which `ansible/deploy-clients.yaml` installs) or
  pre-built and pointed at via `OMB_LOCAL_TARBALL`.

## Quickstart

```sh
BENCH_PUB_KEY=~/.ssh/id_rsa.pub BENCH_SSH_KEY=~/.ssh/id_rsa \
  ./scripts/run-comparison.sh
```

This provisions both clusters and the OMB clients, runs
`workloads/steady-aggregate-throughput.yaml` against each backend in turn,
writes one result JSON per backend to `results/`, prints a comparison
table, and tears everything down. Set `KEEP=1` to leave the clusters up
for follow-up runs or debugging.

**Expect ~55-65 minutes start to finish** (infrastructure provisioning
and setup is ~15-20 minutes; the workload itself is a fixed ~20 minutes
per backend, ~40 minutes total, set by `warmupDurationMinutes`/
`testDurationMinutes` in `workloads/steady-aggregate-throughput.yaml`).

### Accumulating results across runs

Runs accumulate in `results/` and the summary averages all of them, so
only keep runs from the same deployment there - clear it out after any
`terraform/` change (instance type, broker count, placement group, etc.).

**`RUNBOOK.md` has the same sequence broken into individual steps** -
exact commands, what to check after each one, and a per-step timing
table - for running it by hand, understanding each stage, or debugging
one in isolation instead of running the single script above.

For the concepts and reasoning behind each stage (not needed just to run
it, but useful if something looks wrong or you're adapting this repo):

1. **Provision both clusters.** `terraform apply`, then the three Ansible
   playbooks. -> `docs/01-provision-clusters.md`
2. **Understand the benchmark clients.** How `deploy-clients.yaml` sets
   them up, the client-placement/sizing concepts that still apply even
   though this is automated, and OMB's distributed-workers mechanism.
   -> `docs/02-deploy-benchmark-clients.md`
3. **Run the workload.** What it models, and how to read more than just
   p99 out of the result. -> `docs/03-run-steady-throughput-workload.md`
4. **Read the comparison.** How to read `scripts/summarize.py`'s tables,
   and what "delta%" does and doesn't tell you. -> `docs/04-compare-results.md`
5. **Read the limitations.** What this harness doesn't model, and why.
   -> `docs/05-known-limitations.md`

## Repo layout

```
driver/
  driver-redpanda.yaml                 OMB driver-redpanda config
  driver-kafka-kraft.yaml              OMB driver-kafka config, same client settings
workloads/
  steady-aggregate-throughput.yaml     conventional single-topic, high-rate shape
terraform/
  main.tf, variables.tf, outputs.tf    both backends + OMB clients, one VPC
  hosts.ini.tpl                        renders the Ansible inventory
ansible/
  deploy-clients.yaml                  OMB build/install, backend-agnostic
  deploy-redpanda.yaml                 Redpanda cluster bootstrap
  deploy-kafka-kraft.yaml              Kafka KRaft cluster bootstrap (no ZooKeeper)
  templates/                           server.properties.j2, kafka.service.j2
scripts/
  run-comparison.sh                    single entry point: both backends, the workload
  summarize.py                         parses OMB result JSONs into throughput + latency tables
  benchmark-worker.service             systemd unit for an OMB distributed worker
docs/
  01-05                                see Quickstart above
results/                               run output (git-ignored)
```

Start with `docs/01-provision-clusters.md`.
