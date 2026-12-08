#!/usr/bin/env python3
"""Summarize OMB result JSONs from scripts/run-comparison.sh into a
side-by-side Redpanda-vs-Kafka-KRaft comparison table per workload.

OMB's result schema is driver-agnostic (both drivers populate the same
fields), so this script doesn't care which backend produced a given file --
it groups by the workload/backend encoded in the filename, which
run-comparison.sh writes as:

    results/<timestamp>.<workload>.<backend>.json

Usage:
    summarize.py results/20261207-120000.*.json
"""
import json
import sys
from collections import defaultdict
from pathlib import Path
from statistics import mean


def load(path):
    try:
        with open(path) as f:
            data = json.load(f)
    except (OSError, json.JSONDecodeError) as e:
        print(f"ERROR: could not parse {path}: {e}", file=sys.stderr)
        sys.exit(1)

    stem = Path(path).stem  # "<ts>.<workload>.<backend>"
    parts = stem.split(".")
    if len(parts) < 3:
        print(f"ERROR: {path} doesn't match '<ts>.<workload>.<backend>.json'", file=sys.stderr)
        sys.exit(1)
    workload, backend = parts[-2], parts[-1]

    def g(key, default=0.0):
        return data.get(key, default)

    # publishRate/consumeRate/backlog/publishFailed/consumeFailed are all
    # per-sample-interval arrays (one entry per sampleRateMillis tick), not
    # cumulative scalars -- confirmed directly against a real OMB result
    # file, not assumed from the schema alone.
    publish_rate = g("publishRate", []) or [0.0]
    consume_rate = g("consumeRate", []) or [0.0]
    backlog = g("backlog", []) or [0.0]
    publish_failed = g("publishFailed", []) or [0]
    consume_failed = g("consumeFailed", []) or [0]
    # publishRate/consumeRate are msg/s, not MB/s -- OMB's JSON has no
    # separate throughput-in-bytes field. Its own console log derives MB/s
    # as rate * messageSize / 1e6 (confirmed against a real run's "Pub rate
    # ... msg/s / ... MB/s" log line, not assumed); this script previously
    # reported raw msg/s under a "publish MB/s" header, which looked
    # plausible for small per-topic rates (10 msg/s) but was off by ~1000x
    # for steady-aggregate-throughput's 100,000 msg/s.
    message_size = g("messageSize", 0)

    return {
        "workload": workload,
        "backend": backend,
        "driver_name": data.get("driver", ""),
        "workload_name": data.get("workload", ""),
        "publish_rate_avg": mean(publish_rate) * message_size / 1e6,
        "consume_rate_avg": mean(consume_rate) * message_size / 1e6,
        "backlog_max": max(backlog),
        "pub_lat_avg": g("aggregatedPublishLatencyAvg"),
        "pub_lat_p99": g("aggregatedPublishLatency99pct"),
        "pub_lat_p999": g("aggregatedPublishLatency999pct"),
        "e2e_lat_avg": g("aggregatedEndToEndLatencyAvg"),
        "e2e_lat_p99": g("aggregatedEndToEndLatency99pct"),
        "e2e_lat_p999": g("aggregatedEndToEndLatency999pct"),
        "publish_failed": sum(publish_failed),
        "consume_failed": sum(consume_failed),
    }


def delta_pct(a, b):
    """a vs b, as a signed percentage. Positive = a is higher."""
    if b == 0:
        return float("nan")
    return (a - b) / b * 100.0


def main():
    paths = sys.argv[1:]
    if not paths:
        print(__doc__)
        sys.exit(1)

    rows = [load(p) for p in paths]

    by_workload = defaultdict(dict)
    for r in rows:
        by_workload[r["workload"]][r["backend"]] = r

    for workload, backends in sorted(by_workload.items()):
        print(f"\n=== {workload} ===")
        print(
            f"{'backend':<14} {'publish MB/s':>13} {'consume MB/s':>13} "
            f"{'pub p99 ms':>11} {'pub p999 ms':>12} {'e2e p99 ms':>11} "
            f"{'backlog max':>12} {'pub failed':>10} {'cons failed':>11}"
        )
        for backend in ("redpanda", "kafka-kraft"):
            r = backends.get(backend)
            if not r:
                print(f"{backend:<14} (no result file)")
                continue
            print(
                f"{backend:<14} {r['publish_rate_avg']:>13,.3f} {r['consume_rate_avg']:>13,.3f} "
                f"{r['pub_lat_p99']:>11,.1f} {r['pub_lat_p999']:>12,.1f} {r['e2e_lat_p99']:>11,.1f} "
                f"{r['backlog_max']:>12,.0f} {r['publish_failed']:>10,.0f} {r['consume_failed']:>11,.0f}"
            )

        if "redpanda" in backends and "kafka-kraft" in backends:
            rp, kf = backends["redpanda"], backends["kafka-kraft"]
            print(
                "delta% (redpanda vs kafka-kraft, single run -- not a statistically "
                "validated difference; see docs/05-compare-results.md):"
            )
            for label, key in (
                ("publish rate", "publish_rate_avg"),
                ("consume rate", "consume_rate_avg"),
                ("publish p99 latency", "pub_lat_p99"),
                ("e2e p99 latency", "e2e_lat_p99"),
            ):
                print(f"  {label:<22} {delta_pct(rp[key], kf[key]):+.1f}%")


if __name__ == "__main__":
    main()
