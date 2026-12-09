# 5. Known limitations

Read this before presenting any result from this repo as more
representative than it is.

## It's a sanity-check shape, not your production traffic

`steady-aggregate-throughput.yaml` is a conventional single-topic,
high-rate shape precisely because that's the shape most published OMB
comparisons use - it tells you whether both clusters are healthy and in a
plausible range for the hardware, not whether either system fits your
own workload. If your real traffic pattern looks different (many topics,
many small connections, bursty rather than steady, etc.), build a
workload file that reflects that and treat this repo's shipped numbers
only as a baseline sanity check, not a substitute.

## OMB's connection model is simpler than most real deployments

OMB opens persistent producer/consumer connections for the whole run and
keeps them busy the entire time - no connection churn, no idle timeout,
no concentration of load onto a few "hub" processes while most clients
stay quiet. If your real workload's connection behavior (count, idle
ratio, churn) materially affects cluster load, that effect won't show up
in anything this harness measures.

## Topic creation cost isn't part of this workload's result

`steady-aggregate-throughput.yaml` creates one topic, so topic-creation
cost is negligible here and doesn't show up as a factor in the results at
all. If you're evaluating a workload with many topics, budget time
separately to measure topic-creation cost directly - OMB issues one
`AdminClient.createTopics()` round trip per topic on both drivers (no
batch-create path exists in either), and that cost does not scale the
same way on every backend. Don't assume it's negligible just because it's
negligible here.

## Instance sizing is a starting point, not a verdict

`terraform/variables.tf` defaults both backends to the same instance type
and broker count for a fair starting comparison. That doesn't mean it's
the *right* sizing for either system at your target scale - Kafka's JVM
and page-cache-reliant design and Redpanda's thread-per-core design can
have very different sweet spots for a given instance type.
`kafka_broker_instance_type` exists specifically so you can test
asymmetric sizing deliberately, once you have a reason to.

## Dedicated KRaft controllers aren't wired in

`docs/01-provision-clusters.md` already flags this: every Kafka node runs
combined broker+controller roles, the simplest topology, not the
production-recommended dedicated-controller topology. A result from this
repo describes the combined-role topology specifically, not "Kafka KRaft"
in general.

## Config isn't literally "both at defaults", see the README

The README's "A note on tuning" section covers this in detail: neither
backend got workload-specific or performance-motivated tuning, but a
few settings (Redpanda's production-mode startup, Kafka's heap and
thread-pool sizing) deviate from each system's raw install defaults
because the literal defaults aren't viable at this throughput, not
because either side was being optimized past the other.

## No customer-specific detail anywhere in this repo

Every number in `workloads/*.yaml` is a rounded, generalized shape, not a
number lifted from any specific deployment. If you're adapting this
workload to your own traffic, that's the right thing to do - just do it
deliberately (see the sizing guidance in
`02-deploy-benchmark-clients.md`), rather than assuming the shipped
numbers already match your case.
