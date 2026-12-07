# 4. Run the steady-aggregate-throughput sanity check

`workloads/many-small-topics-job-fleet.yaml` (step 3) is deliberately
dominated by topic/connection-count overhead. On its own, its numbers
aren't comparable to any typical published Redpanda-vs-Kafka OMB result,
which makes it hard to tell whether either cluster is even healthy versus
whether the job-fleet shape itself is just slow by nature. This workload -
`workloads/steady-aggregate-throughput.yaml` - is the sanity check: a
conventional single-topic, high-rate shape (1 topic, 12 partitions, 1024B
messages, 100k msg/s target) that should land in a plausible range versus
other published OMB numbers for comparable hardware.

Run it the same way as step 3, against both backends:

```sh
bin/benchmark --workers http://client1:8080,http://client2:8080 \
  -d driver/driver-redpanda.yaml workloads/steady-aggregate-throughput.yaml
bin/benchmark --workers http://client1:8080,http://client2:8080 \
  -d driver/driver-kafka-kraft.yaml workloads/steady-aggregate-throughput.yaml
```

If this workload's numbers look wrong (far below what the instance type
and partition count should support, or wildly different between repeated
runs), fix that before trusting anything from step 3 - the job-fleet
workload has enough of its own overhead already without also carrying an
unrelated infrastructure problem.

Once both workloads have run against both backends, move on to
`05-compare-results.md`.
