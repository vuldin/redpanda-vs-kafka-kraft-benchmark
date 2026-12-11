#!/usr/bin/env python3
"""Summarize OMB result JSONs from scripts/run-comparison.sh into a
side-by-side Redpanda-vs-Kafka-KRaft comparison per workload: one
throughput table, a publish-latency and an end-to-end-latency percentile
table (p50/p90/p95/p99/p99.9), and a p99 tail-jitter table (how much p99
itself moves around across the run, not just where it sits on average).

OMB's result schema is driver-agnostic (both drivers populate the same
fields), so this script doesn't care which backend produced a given file --
it groups by the workload/backend encoded in the filename, which
run-comparison.sh writes as:

    results/<timestamp>.<workload>.<backend>.json

Pass more than one result file per (workload, backend) and this averages
them, on the assumption that everything passed in is a like-for-like
run on the same deployment -- don't mix result files across a deployment
change (different instance types, placement groups, etc.); clear out
results/ when the deployment changes instead, per the README.

Usage:
    summarize.py results/*.json
"""
import json
import sys
from collections import defaultdict
from pathlib import Path
from statistics import mean, pstdev

# p99 alone can hide a system whose typical (p50) latency is worse, or
# whose spread under load (p90/p95) is much wider, even when the tail
# looks fine. These five give the shape of the distribution, not just one
# point on it.
PERCENTILES = (50, 90, 95, 99, 99.9)

# OMB only exposes these percentiles as exact, named fields
# (aggregatedPublishLatency<suffix>, aggregatedEndToEndLatency<suffix>).
# p90 isn't one of them -- it's derived from OMB's own *Quantiles map below.
_EXACT_SUFFIX = {50: "50pct", 75: "75pct", 95: "95pct", 99: "99pct", 99.9: "999pct", 99.99: "9999pct"}


def pct_label(p):
    return f"p{p:g}"


def nearest_quantile(quantiles, target_pct):
    """quantiles: OMB's own {percentile-as-string: latency-ms} t-digest map
    (2000+ points/run). Nearest-match, not exact -- only used when OMB
    doesn't expose the percentile as a named field (e.g. p90)."""
    if not quantiles:
        return float("nan")
    return min(quantiles.items(), key=lambda kv: abs(float(kv[0]) - target_pct))[1]


def latency_percentiles(data, prefix):
    """prefix: 'aggregatedPublishLatency' or 'aggregatedEndToEndLatency'."""
    quantiles = data.get(prefix + "Quantiles", {})
    result = {}
    for p in PERCENTILES:
        suffix = _EXACT_SUFFIX.get(p)
        if suffix and prefix + suffix in data:
            result[p] = data[prefix + suffix]
        else:
            result[p] = nearest_quantile(quantiles, p)
    return result


def tail_jitter(data, field):
    """field: a per-interval OMB field like 'publishLatency99pct' -- the raw
    one-value-per-sampling-window series (90 points for a 15min test at the
    default 10s sampleRateMillis), NOT 'aggregatedPublishLatency99pct' (a
    single value over the whole run). A run-aggregated p99 can look fine
    while the tail actually swings wildly from one window to the next; this
    measures that swing instead of hiding it in one number."""
    series = data.get(field, [])
    if not series:
        return {"stdev": float("nan"), "cov": float("nan"), "min": float("nan"), "max": float("nan"), "n": 0}
    m = mean(series)
    sd = pstdev(series)
    return {
        "stdev": sd,
        "cov": (sd / m * 100.0) if m else float("nan"),
        "min": min(series),
        "max": max(series),
        "n": len(series),
    }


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
    # ... msg/s / ... MB/s" log line, not assumed).
    message_size = g("messageSize", 0)

    return {
        "workload": workload,
        "backend": backend,
        "publish_rate_avg": mean(publish_rate) * message_size / 1e6,
        "consume_rate_avg": mean(consume_rate) * message_size / 1e6,
        "backlog_max": max(backlog),
        "pub_lat": latency_percentiles(data, "aggregatedPublishLatency"),
        "e2e_lat": latency_percentiles(data, "aggregatedEndToEndLatency"),
        "pub_p99_jitter": tail_jitter(data, "publishLatency99pct"),
        "e2e_p99_jitter": tail_jitter(data, "endToEndLatency99pct"),
        "publish_failed": sum(publish_failed),
        "consume_failed": sum(consume_failed),
    }


def aggregate(runs):
    """Average a list of load() records for the same (workload, backend)
    into one record with the same fields, plus n_runs and (for n_runs > 1)
    run_to_run -- how much the headline numbers themselves moved between
    runs, the across-run analog of the within-run p99 jitter above. For
    n_runs == 1 this is just that run, unchanged."""
    n = len(runs)
    pub_rates = [r["publish_rate_avg"] for r in runs]
    pub_p99s = [r["pub_lat"][99] for r in runs]
    e2e_p99s = [r["e2e_lat"][99] for r in runs]

    agg = {
        "workload": runs[0]["workload"],
        "backend": runs[0]["backend"],
        "n_runs": n,
        "publish_rate_avg": mean(pub_rates),
        "consume_rate_avg": mean(r["consume_rate_avg"] for r in runs),
        "backlog_max": mean(r["backlog_max"] for r in runs),
        "publish_failed": sum(r["publish_failed"] for r in runs),
        "consume_failed": sum(r["consume_failed"] for r in runs),
        "pub_lat": {p: mean(r["pub_lat"][p] for r in runs) for p in PERCENTILES},
        "e2e_lat": {p: mean(r["e2e_lat"][p] for r in runs) for p in PERCENTILES},
        "pub_p99_jitter": aggregate_jitter([r["pub_p99_jitter"] for r in runs]),
        "e2e_p99_jitter": aggregate_jitter([r["e2e_p99_jitter"] for r in runs]),
    }
    if n > 1:
        agg["run_to_run"] = {
            "publish_rate_cov": cov(pub_rates),
            "pub_p99_cov": cov(pub_p99s),
            "e2e_p99_cov": cov(e2e_p99s),
        }
    return agg


def cov(values):
    m = mean(values)
    return (pstdev(values) / m * 100.0) if m else float("nan")


def aggregate_jitter(jitters):
    return {
        "stdev": mean(j["stdev"] for j in jitters),
        "cov": mean(j["cov"] for j in jitters),
        "min": mean(j["min"] for j in jitters),
        "max": mean(j["max"] for j in jitters),
        "n": sum(j["n"] for j in jitters),
    }


def delta_pct(a, b):
    """a vs b, as a signed percentage. Positive = a is higher."""
    if b == 0:
        return float("nan")
    return (a - b) / b * 100.0


def print_latency_table(title, backends, field):
    print(f"\n{title}")
    header = f"{'backend':<14}" + "".join(f"{pct_label(p) + ' ms':>11}" for p in PERCENTILES)
    print(header)
    for backend in ("redpanda", "kafka-kraft"):
        r = backends.get(backend)
        if not r:
            print(f"{backend:<14} (no result file)")
            continue
        row = f"{backend:<14}" + "".join(f"{r[field][p]:>11,.1f}" for p in PERCENTILES)
        print(row)


def print_jitter_table(title, backends, field):
    print(f"\n{title}")
    header = f"{'backend':<14}{'stdev ms':>10}{'cov %':>8}{'min ms':>9}{'max ms':>9}{'windows':>9}"
    print(header)
    for backend in ("redpanda", "kafka-kraft"):
        r = backends.get(backend)
        if not r:
            print(f"{backend:<14} (no result file)")
            continue
        j = r[field]
        print(
            f"{backend:<14}{j['stdev']:>10.2f}{j['cov']:>8.1f}{j['min']:>9.2f}"
            f"{j['max']:>9.2f}{j['n']:>9}"
        )


def print_run_to_run_table(backends):
    if not any(r.get("n_runs", 1) > 1 for r in backends.values()):
        return
    print(
        "\nrun-to-run variability (cov% = stdev/mean *across* runs averaged "
        "above, not within a run -- high here means the average needs more "
        "runs before trusting it):"
    )
    header = f"{'backend':<14}{'runs':>6}{'pub rate cov%':>15}{'pub p99 cov%':>14}{'e2e p99 cov%':>14}"
    print(header)
    for backend in ("redpanda", "kafka-kraft"):
        r = backends.get(backend)
        if not r:
            continue
        rtr = r.get("run_to_run")
        if not rtr:
            print(f"{backend:<14}{r['n_runs']:>6} (n=1, no run-to-run spread)")
            continue
        print(
            f"{backend:<14}{r['n_runs']:>6}{rtr['publish_rate_cov']:>15.1f}"
            f"{rtr['pub_p99_cov']:>14.1f}{rtr['e2e_p99_cov']:>14.1f}"
        )


def main():
    paths = sys.argv[1:]
    if not paths:
        print(__doc__)
        sys.exit(1)

    rows = [load(p) for p in paths]

    by_workload = defaultdict(lambda: defaultdict(list))
    for r in rows:
        by_workload[r["workload"]][r["backend"]].append(r)

    for workload, backend_runs in sorted(by_workload.items()):
        backends = {backend: aggregate(runs) for backend, runs in backend_runs.items()}

        print(f"\n=== {workload} ===")
        print(
            f"{'backend':<14}{'runs':>5} {'publish MB/s':>13} {'consume MB/s':>13} "
            f"{'backlog max':>12} {'pub failed':>10} {'cons failed':>11}"
        )
        for backend in ("redpanda", "kafka-kraft"):
            r = backends.get(backend)
            if not r:
                print(f"{backend:<14} (no result file)")
                continue
            print(
                f"{backend:<14}{r['n_runs']:>5} {r['publish_rate_avg']:>13,.3f} {r['consume_rate_avg']:>13,.3f} "
                f"{r['backlog_max']:>12,.0f} {r['publish_failed']:>10,.0f} {r['consume_failed']:>11,.0f}"
            )

        print_latency_table("publish latency percentiles:", backends, "pub_lat")
        print_latency_table("end-to-end latency percentiles:", backends, "e2e_lat")

        print_jitter_table(
            "publish p99 tail jitter (variability of p99 *across* sampling "
            "windows, not the single run-aggregated p99 above -- cov% = "
            "stdev/mean, scale-independent so it's comparable across backends "
            "at different absolute latency):",
            backends, "pub_p99_jitter",
        )
        print_jitter_table(
            "end-to-end p99 tail jitter (same, for end-to-end latency):",
            backends, "e2e_p99_jitter",
        )

        print_run_to_run_table(backends)

        if "redpanda" in backends and "kafka-kraft" in backends:
            rp, kf = backends["redpanda"], backends["kafka-kraft"]
            run_note = f"redpanda avg of {rp['n_runs']}, kafka-kraft avg of {kf['n_runs']}"
            print(
                f"\ndelta% (redpanda vs kafka-kraft, {run_note} -- see "
                "docs/04-compare-results.md before reading much into small deltas):"
            )
            print(f"  {'publish rate':<22} {delta_pct(rp['publish_rate_avg'], kf['publish_rate_avg']):+.1f}%")
            print(f"  {'consume rate':<22} {delta_pct(rp['consume_rate_avg'], kf['consume_rate_avg']):+.1f}%")
            for p in PERCENTILES:
                label = f"publish {pct_label(p)} latency"
                print(f"  {label:<22} {delta_pct(rp['pub_lat'][p], kf['pub_lat'][p]):+.1f}%")
            for p in PERCENTILES:
                label = f"e2e {pct_label(p)} latency"
                print(f"  {label:<22} {delta_pct(rp['e2e_lat'][p], kf['e2e_lat'][p]):+.1f}%")
            print(
                f"  {'publish p99 jitter (cov)':<22} "
                f"{delta_pct(rp['pub_p99_jitter']['cov'], kf['pub_p99_jitter']['cov']):+.1f}%"
            )
            print(
                f"  {'e2e p99 jitter (cov)':<22} "
                f"{delta_pct(rp['e2e_p99_jitter']['cov'], kf['e2e_p99_jitter']['cov']):+.1f}%"
            )


if __name__ == "__main__":
    main()
