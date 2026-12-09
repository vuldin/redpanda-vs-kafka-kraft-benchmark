# 4. Read the comparison

`scripts/summarize.py` parses every `results/<ts>.<workload>.<backend>.json`
OMB produced and prints, per workload, a throughput table, two latency
tables, and two p99 tail-jitter tables:

```sh
python3 scripts/summarize.py results/20261207-120000.*.json
```

OMB's result schema is driver-agnostic - both drivers populate the exact
same fields, so one script handles both backends without any
backend-specific parsing.

- **Throughput table**: `publish MB/s` / `consume MB/s` (mean of the run's
  sampled rate arrays, more robust than a single endpoint value),
  `backlog max` (whether consumers kept up with producers at all), and
  `pub failed` / `cons failed` (anything other than 0 here means the run
  itself had problems - fix those before reading the rest of the row).
- **Publish latency** and **end-to-end latency** tables: p50/p90/p95/p99/p999
  in milliseconds, for both backends. End-to-end (produce to consume) is
  usually the number that matters most for a real application; publish
  latency isolates the broker-side write path from consumer-side effects.
  Looking at more than p99 matters here - see `03-run-steady-throughput-workload.md`'s
  "Reading more than just p99" for why.
- **p99 tail jitter** tables: the latency tables above use
  `aggregatedPublishLatency99pct`/`aggregatedEndToEndLatency99pct` - a
  single p99 computed over the *whole* run. OMB separately reports p99 for
  each ~10s sampling window during the run (`publishLatency99pct` /
  `endToEndLatency99pct`, arrays, not single values), and this table
  summarizes how much *that* moves around: `stdev`/`cov%` (stdev as a
  percentage of the mean, so it's comparable between backends sitting at
  different absolute latency) and the `min`/`max` windowed p99 actually
  seen. A backend can have a fine-looking aggregated p99 while its p99
  swings wildly window to window - this is what would show that, which the
  single aggregated number above cannot.

## The delta% line

When both backends have a result for a workload, the script also prints a
`delta%` line comparing Redpanda against Kafka-KRaft on a few key metrics.
**This is a single-run delta, not a statistically validated difference.**
Don't read a one-run gap as a settled performance claim in either
direction - re-run before drawing a conclusion you intend to rely on.

## Reading the raw JSON directly

Every field summarize.py uses (and several it doesn't) is in the result
JSON itself - `jq` is enough for anything the script doesn't cover:

```sh
jq '.aggregatedEndToEndLatencyQuantiles' results/<ts>.steady-aggregate-throughput.redpanda.json
```

Once you've read the numbers, read `05-known-limitations.md` - it covers
what this comparison does and doesn't tell you, which matters more than
any single delta%.
