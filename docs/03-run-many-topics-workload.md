# 3. Run the many-small-topics job-fleet workload

This is the primary workload this repo exists to run:
`workloads/many-small-topics-job-fleet.yaml`.

## What it models

A fleet of many short-lived worker processes, each producing to and
consuming from its own small topic - a pattern common to batch job
schedulers, CI systems, and telemetry fleets generally. Concretely:

- 300 topics (capped down from the source shape's real tens-of-thousands
  count by two hard OMB limits - see "why this workload is slow to start"
  below), the overwhelming majority with exactly 1 partition each - the
  topic *count* is the thing under test, not per-topic throughput.
- Small messages (600 bytes), not OMB's usual 1-4KB+ defaults.
- RF=3 (set in `driver/driver-*.yaml`, not the workload file).
- A modest per-topic produce rate (10 msg/s) - the point of this workload
  is topic/connection count, not aggregate throughput.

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
code), so 300 topics means 300 individual controller round trips before
the first message is even produced. `driver/driver-*.yaml` raises
`request.timeout.ms`/`default.api.timeout.ms` to 250s on both backends to
give individual AdminClient calls room, but that setting can't rescue a
run from the *real* ceiling: OMB's coordinator-to-worker HTTP client
(`DistributedWorkersEnsemble.java`) hardcodes a 300-second timeout on
every call, including the single `/create-topics` call that creates every
topic for the run, and no driver.yaml setting reaches it. Found running
this live: at 5000 topics (the source shape's generalized scale before
this cap), the run failed outright every time with "Worker request failed
... status: 500" because topic creation couldn't finish inside 300s on
either backend; at 400 topics, Redpanda finished in 242s - too close to
that ceiling for comfort. 300 was chosen empirically to leave real margin
(measured ~2.3 topics/sec against Redpanda on an empty cluster -
`i4i.xlarge` brokers, 50 topics in 22.1s during this repo's own smoke
test).

A second, independent hard limit also showed up running this live: both
drivers create every topic via a `CompletableFuture.runAsync()` call that
blocks on Java's shared `ForkJoinPool.commonPool()`, whose compensation
mechanism for blocked tasks caps out at 256 spare threads by default,
regardless of CPU core count. At exactly 400 concurrent create-topic
calls, Kafka-KRaft hit `RejectedExecutionException: Thread limit exceeded
replacing blocked worker` on its very first attempt against an
otherwise-empty cluster. `scripts/benchmark-worker.service` raises this
cap via `JAVA_TOOL_OPTIONS`, but that only removes the *risk* of hitting
it - it doesn't buy any room against the 300s ceiling above, which is the
one that actually bounds `topics`.

If you raise `topics`, confirm the run still completes well within 300s
on your own hardware before trusting the result - don't assume either
constraint scales linearly or affects both backends equally.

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
