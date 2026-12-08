# 6. Known limitations

This repo's primary workload is a generic model of a real-world traffic
shape, not a reproduction of it. Read this before presenting any result
from `many-small-topics-job-fleet.yaml` as more representative than it is.

## What OMB can't model about the real shape

The real-world pattern this workload generalizes isn't just "many small
topics" - it's many small topics **plus** a connection model that OMB has
no way to reproduce:

- **No connection churn.** The real shape involves a very large number of
  mostly-idle client connections, overwhelmingly outnumbering actual
  throughput, with a heavy-tailed fan-out across client processes (a few
  "hub" processes holding most of the connections, most processes holding
  only a handful). OMB opens persistent producer/consumer connections for
  the whole run and keeps them busy the entire time - no idle connections,
  no connection timeout, no way to concentrate load onto a few hub
  processes while most stay quiet. This workload's actual connection
  count will be far smaller, and far flatter, than the shape it's
  generalized from.
- **No short-lived processes.** The real shape is driven by worker
  processes that start, do a small amount of work, and exit - some
  cleanly, some not. OMB's producers/consumers live for the whole test
  duration. A connection or partition-ownership problem caused
  specifically by processes exiting without a clean shutdown (not
  something this harness can produce) is a different failure mode than
  anything a result from this repo will show you.
- **No bimodal topic mix in one run.** The real shape has a small cohort
  of shared/stable topics with a higher, fixed partition count alongside
  the mass of single-partition job topics. OMB has exactly one
  `topics`/`partitionsPerTopic` pair per workload file. This repo ships
  `workloads/shared-control-topics.yaml` as a separate overlay you can run
  concurrently (see `03-run-many-topics-workload.md`), but that's two
  OMB processes approximating one real mixed cluster, not a true single
  model of it.

If your actual interest is specifically the idle-connection-buildup
failure mode itself (not just "many topics"), this repo's result won't
show it to you - that failure mode lives in client lifecycle behavior OMB
doesn't reproduce, not in cluster-side topic/partition handling, which is
what this harness actually stresses.

## What topic creation at this scale is (and isn't) measuring

300 individual `AdminClient.createTopics()` round trips (see
`03-run-many-topics-workload.md`) is a real, intentional stress on both
controllers' metadata paths. It is a legitimate thing to compare. But:

- **`topics` is capped at 300, not the source shape's real tens-of-
  thousands scale, by two hard limits in OMB itself - confirmed by
  running this live, not assumed from reading the code.**
  1. OMB's coordinator-to-worker HTTP client
     (`DistributedWorkersEnsemble.java`) hardcodes a 300-second timeout on
     every call it makes, including the single `/create-topics` call that
     creates every topic for a run, and that constant isn't exposed
     through any driver.yaml setting - `request.timeout.ms`/
     `default.api.timeout.ms` only bound the *individual* AdminClient
     call inside the worker, not the outer HTTP call the coordinator is
     waiting on. At 5000 topics (this workload's original, pre-discovery
     default) the run failed outright on both backends every time, with
     "Worker request failed (status != 200), status: 500" - not a slow
     result, a hard failure, because topic creation couldn't finish
     inside 300s regardless of how generous the driver-level timeouts
     were. At 400 topics, Redpanda's run finished in 242s - a real
     result, but only 58s under the ceiling. Measured topic-creation
     throughput against Redpanda on this repo's reference hardware
     (`i4i.xlarge` brokers, `c5n.xlarge` clients) was ~2.3 topics/sec
     against an empty cluster (50 topics in 22.1s, from this repo's own
     smoke test).
  2. Both drivers create every topic via `CompletableFuture.runAsync(() ->
     {...admin.createTopics(...).all().get();...})`, which blocks on
     Java's shared `ForkJoinPool.commonPool()` with no dedicated
     executor. That pool's compensation mechanism for blocked tasks caps
     out at 256 spare threads by default, independent of CPU core count.
     At exactly 400 concurrent create-topic calls, Kafka-KRaft hit
     `RejectedExecutionException: Thread limit exceeded replacing blocked
     worker` on its very first attempt against an otherwise-empty
     cluster - Redpanda's 400-topic run happened not to trip this same
     race that same run, which is exactly the problem with relying on
     it: it's timing-dependent, not something `topics` being "under 400"
     reliably avoids. `scripts/benchmark-worker.service` raises the cap
     via `JAVA_TOOL_OPTIONS` so this doesn't come back as flakiness at
     whatever `topics` value you choose - it does not do anything about
     constraint 1.

  300 leaves real margin against both. If you raise `topics`, verify
  empirically that the run still completes well within 300s on your own
  hardware before trusting the result - don't assume a larger
  `request.timeout.ms` buys you more room, since it doesn't touch either
  actual binding constraint.
- OMB has no batch-topic-creation path on either driver, so this measures
  "serial per-topic creation cost," not "the fastest way either system can
  actually create topics at scale" (both expose faster bulk paths outside
  OMB - this harness intentionally doesn't use them, since the point is a
  like-for-like client-driven comparison).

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

## No customer-specific detail anywhere in this repo

Every number in `workloads/*.yaml` is a rounded, generalized shape, not a
number lifted from any specific deployment. If you're adapting this
workload to your own traffic, that's the right thing to do - just do it
deliberately (see the sizing guidance in
`02-deploy-benchmark-clients.md`), rather than assuming the shipped
numbers already match your case.
