# Redpanda vs. Kafka (KRaft mode) benchmark

An [OpenMessaging Benchmark](https://github.com/openmessaging/benchmark)
(OMB) harness that stands up a Redpanda cluster and an Apache Kafka cluster
running in [KRaft mode](https://kafka.apache.org/documentation/#kraft) (no
ZooKeeper) on comparable cloud hardware, runs the same workloads against
both, and summarizes the results side by side.

The primary workload here isn't a generic high-throughput firehose. It
models **a fleet of many short-lived worker processes, each producing to
and consuming from its own small topic** - a pattern common to batch job
schedulers, CI systems, and telemetry fleets generally, where the thing
that stresses a cluster is topic/partition/connection *count*, not raw
MB/s. A second, conventional few-topic/high-rate workload is included
alongside it as a sanity check, since the first workload's numbers aren't
comparable to typical published OMB results on their own.

This is not a claim that one system is always faster than the other - see
`docs/06-known-limitations.md` for what this harness does and doesn't
actually model, read before trusting any number it produces.

## Example results

From a single run on AWS (3-broker clusters, `i4i.xlarge`; 2 OMB clients,
`c5n.xlarge`; see `terraform/variables.tf` for the full default sizing).
**Single run, not a statistically validated difference** - see
`docs/05-compare-results.md` before reading anything into the deltas, and
`docs/06-known-limitations.md` for why `many-small-topics-job-fleet.yaml`
runs at 300 topics here, not the tens of thousands its source shape
generalizes.

```
=== many-small-topics-job-fleet (300 topics) ===
backend         publish MB/s  consume MB/s  pub p99 ms  pub p999 ms  e2e p99 ms  backlog max
redpanda               0.006         0.006       105.0        106.6       105.4           47
kafka-kraft            0.006         0.006       103.0        103.4       103.1          186

=== steady-aggregate-throughput ===
backend         publish MB/s  consume MB/s  pub p99 ms  pub p999 ms  e2e p99 ms  backlog max
redpanda             102.446       204.891         8.5         12.5         8.9          179
kafka-kraft          102.423       204.845        13.6         23.3        14.2        1,639
```

Topic *creation* time (part of what `many-small-topics-job-fleet.yaml`
measures, see `docs/03`) differed sharply: Redpanda took 175s to create
300 topics, Kafka-KRaft took 8.5s. `publishFailed`/`consumeFailed` were 0
for every run. No tuning beyond what's in `driver/*.yaml` and
`terraform/variables.tf`'s defaults was applied to either backend.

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
`workloads/many-small-topics-job-fleet.yaml` and
`workloads/steady-aggregate-throughput.yaml` against each backend in turn,
writes one result JSON per (workload, backend) to `results/`, prints a
comparison table, and tears everything down. Set `KEEP=1` to leave the
clusters up for follow-up runs or debugging.

Doing it step by step instead (recommended the first time, so you can
confirm each stage):

1. **Provision both clusters.** `terraform apply`, then the three Ansible
   playbooks. -> `docs/01-provision-clusters.md`
2. **Understand the benchmark clients.** How `deploy-clients.yaml` sets
   them up, the client-placement/sizing concepts that still apply even
   though this is automated, and OMB's distributed-workers mechanism.
   -> `docs/02-deploy-benchmark-clients.md`
3. **Run the primary workload.** The many-small-topics job-fleet shape -
   what it models, what it doesn't, and what to watch while it runs.
   -> `docs/03-run-many-topics-workload.md`
4. **Run the sanity-check workload.** A conventional few-topic/high-rate
   run, so you have a result that's comparable to typical published OMB
   numbers. -> `docs/04-run-steady-throughput-workload.md`
5. **Read the comparison.** How to read `scripts/summarize.py`'s table,
   and what "delta%" does and doesn't tell you. -> `docs/05-compare-results.md`
6. **Read the limitations.** What this harness doesn't model about the
   real-world shape it's generalized from, and why. Required reading
   given this repo's whole premise. -> `docs/06-known-limitations.md`

## Repo layout

```
driver/
  driver-redpanda.yaml                 OMB driver-redpanda config
  driver-kafka-kraft.yaml              OMB driver-kafka config, same client settings
workloads/
  many-small-topics-job-fleet.yaml     primary: topic-count-dominated shape
  shared-control-topics.yaml           optional overlay: a small shared-topic cohort
  steady-aggregate-throughput.yaml     secondary: conventional few-topic sanity check
terraform/
  main.tf, variables.tf, outputs.tf    both backends + OMB clients, one VPC
  hosts.ini.tpl                        renders the Ansible inventory
ansible/
  deploy-clients.yaml                  OMB build/install, backend-agnostic
  deploy-redpanda.yaml                 Redpanda cluster bootstrap
  deploy-kafka-kraft.yaml              Kafka KRaft cluster bootstrap (no ZooKeeper)
  templates/                           server.properties.j2, kafka.service.j2
scripts/
  run-comparison.sh                    single entry point: both backends, both workloads
  summarize.py                         parses OMB result JSONs into one table
  benchmark-worker.service             systemd unit for an OMB distributed worker
docs/
  01-06                                see Quickstart above
results/                               run output (git-ignored)
```

Start with `docs/01-provision-clusters.md`.
