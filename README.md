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

## Example results

From a single run on AWS (3-broker clusters, `i4i.xlarge`; 2 OMB clients,
`c5n.xlarge`; see `terraform/variables.tf` for the full default sizing).
**Single run, not a statistically validated difference** - see
`docs/04-compare-results.md` before reading anything into the deltas.

```
=== steady-aggregate-throughput ===
backend         publish MB/s  consume MB/s  backlog max pub failed cons failed
redpanda             102.446       204.891          179          0           0
kafka-kraft          102.423       204.845        1,639          0           0

publish latency percentiles:
backend            p50 ms     p90 ms     p95 ms     p99 ms   p99.9 ms
redpanda              2.5        4.6        5.8        8.5       12.5
kafka-kraft           4.9       10.3       11.4       13.6       23.3

end-to-end latency percentiles:
backend            p50 ms     p90 ms     p95 ms     p99 ms   p99.9 ms
redpanda              3.2        5.2        6.3        8.9       13.0
kafka-kraft           5.4       10.8       11.9       14.2       23.9
```

At identical throughput (both saturating the same 100k msg/s target),
Redpanda's latency was lower across the *whole* distribution, not just
the tail: publish p50 roughly half of Kafka-KRaft's (2.5ms vs 4.9ms), p90
less than half (4.6ms vs 10.3ms), and p99 about a third lower (8.5ms vs
13.6ms) - the same pattern holds for end-to-end latency. Max backlog was
also about 9x lower for Redpanda (179 vs 1,639 messages). `publishFailed`/
`consumeFailed` were 0 for both runs. No tuning beyond what's in
`driver/*.yaml` and `terraform/variables.tf`'s defaults was applied to
either backend.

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
