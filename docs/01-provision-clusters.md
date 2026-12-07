# 1. Provision both clusters

This step stands up a Redpanda cluster, a Kafka-in-KRaft-mode cluster, and
the OMB benchmark client(s), all in one VPC so network conditions between
clients and either broker group are identical.

## What gets created

`terraform/main.tf` provisions, by default:

- 3 Redpanda brokers and 3 Kafka (KRaft) brokers, the same EC2 instance
  type (`i4i.xlarge` - NVMe-backed, needed for both), so a throughput/latency
  difference traces to the systems, not to unequal hardware. Override with
  `-var broker_instance_type=...` (applies to both) or
  `-var kafka_broker_instance_type=...` (Kafka only, if you deliberately
  want to test asymmetric sizing).
- 2 OMB client machines (`client[0]` doubles as the benchmark coordinator).
- One shared VPC, subnet-per-AZ, and security group - full connectivity
  inside the VPC, SSH/admin open only from the machine running Terraform.

Set `-var deploy_redpanda=false` or `-var deploy_kafka=false` to stand up
only one backend (useful for isolating a provisioning problem to one side).

Every Kafka node runs **combined KRaft broker+controller roles** - the
simplest topology, and the one that keeps node count directly comparable
to Redpanda's N-broker model. Dedicated controller nodes are the
production-recommended KRaft topology for a real deployment, but aren't
wired into this repo's Ansible; if you want to test that topology, you'll
need to add a `kafka_controller` instance group and teach
`ansible/deploy-kafka-kraft.yaml` to split `process.roles` by group.

## Apply

```sh
cd terraform
terraform init
terraform apply -var "public_key_path=$HOME/.ssh/id_rsa.pub"
```

This also renders `terraform/hosts.ini` (git-ignored), the Ansible
inventory, with three groups: `redpanda_broker`, `kafka_broker`, `client`.

## Deploy

From `ansible/`, in this order (handled for you by
`scripts/run-comparison.sh`, shown here so you can run or re-run any one
stage independently):

```sh
ansible-galaxy collection install -r requirements.yaml

# Backend-agnostic: OMB build/install, runs once regardless of which
# backend(s) you deployed.
ansible-playbook deploy-clients.yaml --private-key ~/.ssh/id_rsa

# Only if you deployed Redpanda:
ansible-playbook deploy-redpanda.yaml --private-key ~/.ssh/id_rsa

# Only if you deployed Kafka:
ansible-playbook deploy-kafka-kraft.yaml --private-key ~/.ssh/id_rsa
```

`deploy-redpanda.yaml` does the usual: NVMe -> XFS, installs Redpanda from
the public apt repo, `rpk redpanda config bootstrap`, `rpk redpanda mode
production`, waits for every broker to join.

`deploy-kafka-kraft.yaml` is the one with no local precedent to lean on.
It generates a cluster UUID on the first broker, renders
`templates/server.properties.j2` (combined `process.roles=broker,controller`,
`controller.quorum.voters` pointing at every node), runs `kafka-storage.sh
format` on every node - idempotent, so re-running the playbook against a
live cluster is safe - and then, because there's no ZooKeeper to wait on
instead, verifies the KRaft quorum itself came up healthy via
`kafka-metadata-quorum.sh describe --status` before calling the deploy
done.

Both playbooks support an optional SASL/SCRAM admin user
(`-e sasl_enabled=true`), matching the auth model the primary workload's
shape is generalized from. It's off by default so the quickstart needs no
cert/credential setup. If you turn it on for Kafka: SCRAM credentials
can't be set inline in a broker's JAAS config (that syntax is client-side
only - SCRAM credentials are salted/hashed and must live in the metadata
store), so `deploy-kafka-kraft.yaml` provisions the admin user via
`kafka-storage.sh format --add-scram` at bootstrap time instead.

## Confirm both clusters are healthy before running anything

```sh
# Redpanda
ssh ubuntu@<redpanda-broker-ip> rpk redpanda admin brokers list

# Kafka KRaft
ssh ubuntu@<kafka-broker-ip> /opt/kafka/bin/kafka-metadata-quorum.sh \
  --bootstrap-server localhost:9092 describe --status
```

Once both are healthy, move on to `02-deploy-benchmark-clients.md`.
