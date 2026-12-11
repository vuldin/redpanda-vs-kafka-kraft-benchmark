# 5. Known limitations

Read this before presenting any result from this repo as more
representative than it is.

## It's a sanity-check shape, not your production traffic

`steady-aggregate-throughput.yaml` is a conventional single-topic,
high-rate shape because that's the shape most published OMB
comparisons use. It tells you whether both clusters are healthy and in a
plausible range given the hardware. It does not say whether either system fits your
own workload. If your real traffic pattern looks different (many topics,
many small connections, bursty rather than steady, etc.), then build a
workload file that reflects that and treat the numbers in this repo as
only a baseline sanity check.

## OMB's connection model is simpler than most real deployments

OMB opens persistent producer/consumer connections for the whole run and
keeps them busy the entire time. There is no connection churn, no idle timeout,
no concentration of load onto a few processes while most clients
stay quiet. But these aspects do impact performance of any deployment, which is why it
is important to not rely solely on numbers from a synthetic benchmark. We recommend
running benchmarks with your actual clients in a separate test deployment, on
infrastructure that is as similar to your production deployment as possible.

## Topic creation cost isn't part of this workload's result

`steady-aggregate-throughput.yaml` creates one topic, so topic-creation
cost doesn't show up as a factor in the results at all. If you're evaluating
a workload with many topics, then make sure to measure topic-creation cost
directly. Topics are made of partitions, and (like most things) partitions are
pinned to a specific core in Redpanda. So the cost here is primarily the CPU
utilization which scales with every new partition that is added.

## Instance sizing is a starting point

`terraform/variables.tf` defaults both backends to the same instance type
and broker count for a fair starting comparison. That doesn't mean it's
the *right* sizing for either system at your target scale. Kafka's JVM
and page-cache-reliant design and Redpanda's thread-per-core design can
have very different sweet spots for a given instance type.

## Dedicated KRaft controllers aren't wired in

`docs/01-provision-clusters.md` already flags this: every Kafka node runs
combined broker+controller roles, which is the simplest topology and not the
production-recommended dedicated-controller topology.

## Config isn't strictly default in either deployment

Neither backend got workload-specific or performance-motivated tuning, but a
few settings (Redpanda's production-mode startup, Kafka's heap and
thread-pool sizing) are different from each system's defaults
because the literal defaults aren't viable at this throughput.

