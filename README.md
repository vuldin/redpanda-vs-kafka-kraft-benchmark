# Redpanda vs. Kafka (KRaft mode) benchmark

An [OpenMessaging Benchmark](https://github.com/openmessaging/benchmark)
(OMB) harness that deploys a Redpanda cluster and an Apache Kafka cluster
running in [KRaft mode](https://kafka.apache.org/documentation/#kraft)
on comparable cloud hardware, tunes both with production tuning, runs the
same workload against both, and summarizes the results side by side.

The workload is 1 topic, 12 partitions, 1024B messages, and a 100k msg/s
target. This is the kind of workload most published OMB comparisons use,
so results here are easy to sanity-check against other published numbers
for comparable hardware.

This is not a claim that one system is always faster than the other. See
`docs/05-known-limitations.md` for what this harness does and doesn't
actually model.

## A note on tuning

Neither backend received workload-specific or performance-motivated
tuning. Nothing here was adjusted after watching a result come back and
trying to make either system look better, and nothing differs between
the two backends' client-side config.

But neither Kafka nor Redpanda are being tested "out of the box". A
literal hands-off default config isn't representative of how either
system actually performs, and applying that literally would have
asymmetrically penalized Kafka, whose out-of-the-box heap and thread
pools aren't sized to run at any real throughput at all. More details
one what is changed:


- **Redpanda** runs `rpk redpanda mode production`
  (`ansible/deploy-redpanda.yaml`) - Redpanda's own standard production
  startup profile (OS/NIC/CPU tuning). `write_caching_default=true` is also set: by
  default Redpanda fsyncs to disk before acking an `acks=all` produce,
  where Kafka's `acks=all` doesn't fsync. Write caching makes Redpanda
  ack the same way Kafka does.
- **Kafka** runs with its JVM heap raised from Apache Kafka's own
  shipped default (~1GB) to 8GB, and `num.network.threads`,
  `num.replica.fetchers`, `replica.fetch.max.bytes`, and
  `message.max.bytes` raised above their shipped defaults
  (`ansible/templates/server.properties.j2`,
  `ansible/templates/kafka.service.j2`). Without this it doesn't run at
  this throughput. It also gets its own normal production OS
  tuning (swappiness, TCP buffers, disabled THP, NVMe scheduler) as the
  parity for Redpanda's `mode production` tuner.
- A few other `server.properties` lines that look like deviations
  (`log.retention.hours`, `log.segment.bytes`,
  `offsets.topic.replication.factor`, the `transaction.state.log.*`
  settings) are actually Kafka's own real shipped defaults
  just stated explicitly.
- Replication factor 3 and `min.insync.replicas=2` are applied
  identically on both sides (`driver/*.yaml`'s `topicConfig`, and
  Kafka's broker-level defaults) for symmetry.

## Example results

Averaged across every run captured in `results/` for the current
deployment (3-broker clusters, `i4i.xlarge`, one cluster placement group
per backend, one AZ - see `terraform/variables.tf`). See "Accumulating
results across runs" below for how this average is kept current as more
runs land, and `docs/04-compare-results.md` for how to read it.

```
=== steady-aggregate-throughput ===
backend        runs  publish MB/s  consume MB/s  backlog max pub failed cons failed
redpanda          4       102.446       204.892          181          0           0
kafka-kraft       4       102.443       204.886          406          0           0

publish latency percentiles:
backend            p50 ms     p90 ms     p95 ms     p99 ms   p99.9 ms
redpanda               1.0        1.4        1.5        1.7        2.3
kafka-kraft            1.3        1.8        2.0        3.9       18.1

end-to-end latency percentiles:
backend            p50 ms     p90 ms     p95 ms     p99 ms   p99.9 ms
redpanda               1.7        2.2        2.4        2.7        3.5
kafka-kraft            2.0        2.7        2.9        4.7       18.8

publish p99 tail jitter (variability of p99 across the run's sampling
windows, not the single aggregated p99 above - see docs/04-compare-results.md):
backend         stdev ms   cov %   min ms   max ms  windows
redpanda             0.01     0.5     1.72     1.77      360
kafka-kraft          3.41    94.2     2.36    31.14      360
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
