# 3. Run the many-small-topics job-fleet workload

This is the primary workload this repo exists to run:
`workloads/many-small-topics-job-fleet.yaml`.

## What it models

A fleet of many short-lived worker processes, each producing to and
consuming from its own small topic - a pattern common to batch job
schedulers, CI systems, and telemetry fleets generally. Concretely:

- 5000 topics, the overwhelming majority with exactly 1 partition each -
  the topic *count* is the thing under test, not per-topic throughput.
- Small messages (600 bytes), not OMB's usual 1-4KB+ defaults.
- RF=3 (set in `driver/driver-*.yaml`, not the workload file).
- A modest per-topic produce rate (10 msg/s), which at 5000 topics still
  adds up to a real aggregate (~30 MB/s) - but the point of this workload
  is topic/connection count, not that aggregate number.

Read `06-known-limitations.md` before you run this - it's short, and it
tells you what *not* to conclude from the result.

## Run it

```sh
ssh ubuntu@<coordinator-ip>
cd /opt/benchmark
bin/benchmark --workers http://client1:8080,http://client2:8080 \
  -d driver/driver-redpanda.yaml workloads/many-small-topics-job-fleet.yaml
```

Then again with `-d driver/driver-kafka-kraft.yaml` against the same
client machines. `scripts/run-comparison.sh` does both automatically, in
that order, and saves the result JSONs.

## What to watch while it runs - and why this workload is slow to start

Topic *creation* at this count is itself part of what you're timing, not
overhead to route around. OMB's `AdminClient.createTopics()` call is
issued once per topic (there's no batch-create path in OMB's driver
code), so 5000 topics means 5000 individual controller round trips before
the first message is even produced. `driver/driver-*.yaml` raises
`request.timeout.ms`/`default.api.timeout.ms` to 120s on both backends
specifically to give this room to complete without the run failing outright.

Expect the setup phase (before `warmupDurationMinutes` even starts) to
take noticeably longer than you're used to from a conventional OMB
workload. **Record how long topic creation took on each backend** - that
number is itself one of the more interesting outputs of this workload,
separate from the throughput/latency numbers in the final result.

## Layering in the shared-topic cohort (optional)

The real-world shape this workload generalizes also has a small cohort of
shared/stable topics with a higher, fixed partition count alongside the
mass of one-partition job topics. OMB has exactly one
`topics`/`partitionsPerTopic` pair per workload file, so that bimodal mix
can't be expressed in a single run. If you want it layered in, run
`workloads/shared-control-topics.yaml` as a **second, concurrent**
`bin/benchmark` invocation against the same cluster (same `-d` driver
file, different workload file, different terminal/coordinator process).

Once you have a result, run `04-run-steady-throughput-workload.md` before
trying to interpret it in isolation.
