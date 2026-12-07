# 5. Read the comparison

`scripts/summarize.py` parses every `results/<ts>.<workload>.<backend>.json`
OMB produced and prints one table per workload:

```sh
python3 scripts/summarize.py results/20261207-120000.*.json
```

OMB's result schema is driver-agnostic - both drivers populate the exact
same fields, so one script handles both backends without any
backend-specific parsing. Per workload, you get:

- `publish MB/s` / `consume MB/s` - mean of the run's sampled rate arrays
  (more robust than a single endpoint value).
- `pub p99 ms` / `pub p999 ms` - publish-latency percentiles
  (`aggregatedPublishLatency99pct`/`999pct` in the raw JSON).
- `e2e p99 ms` - end-to-end latency (produce to consume), the number that
  usually matters most for a real application.
- `backlog max` - whether consumers kept up with producers at all.
- `pub failed` / `cons failed` - anything other than 0 here means the run
  itself had problems; fix those before reading the rest of the row.

## The delta% line

When both backends have a result for a workload, the script also prints a
`delta%` line comparing Redpanda against Kafka-KRaft on a few key metrics.
**This is a single-run delta, not a statistically validated difference.**
Don't read a one-run gap as a settled performance claim in either
direction - re-run before drawing a conclusion you intend to rely on, and
watch for the setup-phase effects called out in
`03-run-many-topics-workload.md` (topic-creation time isn't captured in
these steady-state metrics at all, but it's a real, often large,
difference between the two systems at this topic count that a glance at
only this table would miss entirely).

## Reading the raw JSON directly

Every field summarize.py uses (and several it doesn't) is in the result
JSON itself - `jq` is enough for anything the script doesn't cover:

```sh
jq '.aggregatedEndToEndLatencyQuantiles' results/<ts>.many-small-topics-job-fleet.redpanda.json
```

Once you've read the numbers, read `06-known-limitations.md` - it covers
what this comparison does and doesn't tell you about the real-world shape
it's generalized from, which matters more than any single delta%.
