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

5000 individual `AdminClient.createTopics()` round trips (see
`03-run-many-topics-workload.md`) is a real, intentional stress on both
controllers' metadata paths. It is a legitimate thing to compare. But:

- It's sensitive to `request.timeout.ms`/`default.api.timeout.ms` (raised
  to 120s in `driver/driver-*.yaml` on both backends) - a harsher timeout
  would fail the run outright rather than produce a slower number, so
  don't read "it didn't time out" as "it was fast."
- OMB has no batch-topic-creation path on either driver, so this measures
  "serial per-topic creation cost," not "the fastest way either system can
  actually create 5000 topics" (both expose faster bulk paths outside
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
