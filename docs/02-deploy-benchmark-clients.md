# 2. The benchmark clients

`ansible/deploy-clients.yaml` automates client setup, but the concepts
behind it still matter - especially if you add client machines by hand,
change instance types, or see a number that looks off.

## What the playbook does

On every `client` host: raises `vm.max_map_count` for the JVM, installs a
JDK (+ Maven/git if building OMB from source, the default - pass
`-e omb_local_tarball=/path/to/*-bin.tar.gz` to ship a pre-built one
instead and skip the build), installs this repo's `driver/` and
`workloads/` files into `/opt/benchmark`, points `driver-redpanda.yaml`
and `driver-kafka-kraft.yaml` at each backend's seed broker, and installs
`scripts/benchmark-worker.service` so the worker starts automatically and
survives a reboot.

## Client placement and latency still matters

This benchmark exists to characterize Redpanda and Kafka, not your
corporate network. Any meaningful network hop between an OMB client and
the brokers dominates the result and measures that hop instead - running
a client from outside the VPC this repo's Terraform creates isn't a
slower variant of this test, it's a different test. The Terraform keeps
clients and both broker groups in one VPC specifically to avoid this; if
you add client machines outside it, check round-trip time first:

```sh
for h in <broker-ip-1> <broker-ip-2> <broker-ip-3>; do
  t0=$(date +%s%N)
  timeout 2 bash -c "exec 3<>/dev/tcp/$h/9092" 2>/dev/null && ok=ok || ok=FAILED
  t1=$(date +%s%N)
  printf '%-40s %6d ms (%s)\n' "$h" $(( (t1 - t0) / 1000000 )) "$ok"
done
```

Sub-millisecond to a few ms is same-AZ and fine. Tens of ms or more means
you're on a WAN link - stop, and fix placement before trusting any number.

## Sizing: how many threads, and how many machines

Raising a workload's `producerRate` does not add parallelism - it only
raises the ceiling a *fixed* number of threads are allowed to try to hit.
Actual achievable throughput is bounded by how many producer/consumer
threads you run (`producersPerTopic`, `consumerPerSubscription` in the
workload files) and how much each one can push.

If you want to push past this repo's shipped workload sizes: run once as
shipped, divide achieved MB/s by thread count to get a rough per-thread
rate (re-baseline after any client placement change before trusting it),
then size `partitionsPerTopic` / `producersPerTopic` /
`consumerPerSubscription` to your target the same way you would for any
OMB workload. Watch *client* CPU and network while it runs - if a client
itself is pegged, you're measuring the client, not either broker system.

## Running more than one client: distributed workers

A single machine can only drive so many concurrent connections before its
own CPU or NIC becomes the limit. `scripts/run-comparison.sh` already
passes `--workers http://client1:8080,http://client2:8080,...` (every
client the Terraform created) to `bin/benchmark`, so this is handled for
you by default - `client_count` in `terraform/variables.tf` controls how
many. OMB has no single-remote-worker mode, so this repo's default of 2
is the minimum that actually exercises distributed mode rather than
silently falling back to one embedded process.

To confirm a worker is actually up before trusting a run against it (the
worker, built on Javalin, has no handler for `/` and returns 404 there
even when healthy - don't use `curl -f`, which treats the 404 itself as
failure):

```sh
curl -s -o /dev/null http://<client-ip>:8080/ && echo "worker up" || echo "worker NOT responding"
```

Once you're confident in client placement and sizing, move on to
`03-run-steady-throughput-workload.md`.
