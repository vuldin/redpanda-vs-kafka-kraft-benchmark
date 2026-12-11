# 3. Run the steady-aggregate-throughput workload

`workloads/steady-aggregate-throughput.yaml` is a conventional
single-topic, high-rate shape (1 topic, 12 partitions, 1024B messages,
100k msg/s target). It's the kind of shape most published Redpanda-vs-Kafka
OMB results use, which makes it easy to sanity-check against other
numbers for comparable hardware.

Run it against both backends from the coordinator:

```sh
ssh ubuntu@<coordinator-ip>
cd /opt/benchmark
bin/benchmark --workers http://client1:8080,http://client2:8080 \
  -d driver/driver-redpanda.yaml workloads/steady-aggregate-throughput.yaml
bin/benchmark --workers http://client1:8080,http://client2:8080 \
  -d driver/driver-kafka-kraft.yaml workloads/steady-aggregate-throughput.yaml
```

`scripts/run-comparison.sh` does both automatically, in that order, and
saves the result JSONs.

If this workload's numbers look wrong (far below what the instance type
and partition count should support, or wildly different between repeated
runs), fix that before trusting anything else out of this repo.

## Reading more than just p99

A single tail percentile can hide more than it shows. `scripts/summarize.py`
prints p50/p90/p95/p99/p999 for both publish and end-to-end latency
specifically so you can see the *shape* of the distribution, not just one
point on it:

- **p50 vs p90/p99 spread** tells you how consistent latency is under
  load, not just how bad the worst case gets. A system with a low p50 but
  a p99 many multiples higher is a system whose "typical" number is
  misleading.
- Every percentile OMB records (`aggregatedPublishLatency*pct` and
  `aggregatedEndToEndLatency*pct` in the raw JSON) is itself computed from
  a `t-digest`-style `*Quantiles` map (2000+ points per run); `jq` can
  pull any percentile summarize.py doesn't print:
  ```sh
  jq '.aggregatedEndToEndLatencyQuantiles | to_entries | min_by((.key|tonumber) - 90)' \
    results/<ts>.steady-aggregate-throughput.redpanda.json
  ```

Once both backends have run, move on to `04-compare-results.md`.
