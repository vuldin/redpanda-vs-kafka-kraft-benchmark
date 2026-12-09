# Runbook: run the full Redpanda vs. Kafka-KRaft comparison

Follow this top to bottom, in order. Every command is meant to be
copy-pasted as-is (substitute `<...>` placeholders only). Each step says
what to expect and how long it typically takes - see the timing table at
the end for the full picture before you start.

If you'd rather run everything with one command instead of following each
step by hand, see the README's Quickstart (`scripts/run-comparison.sh`).
This runbook is the same sequence broken out, for understanding each
stage or debugging one in isolation.

**Validated end-to-end** against real AWS infrastructure, step by step
exactly as written above, including a full-length (not smoke-scale) run
of both benchmarks and a clean teardown. One real bug turned up along
the way (a cluster-UUID caching script in `deploy-kafka-kraft.yaml` that
never regenerated a fresh UUID because of an `echo`/trailing-newline
bug) and was fixed; nothing else needed changing.

## 0. Prerequisites

- AWS credentials in your shell (`aws sts get-caller-identity` should
  succeed) with permission to create VPCs/EC2 instances/security groups.
- Terraform >= 1.3, Ansible >= 2.14, `jq`.
- An SSH key pair. These steps assume `~/.ssh/id_rsa` / `~/.ssh/id_rsa.pub`;
  substitute your own throughout if different.
- From the repo root:
  ```sh
  cd ansible && ansible-galaxy collection install -r requirements.yaml && cd ..
  ```

## 1. Provision the infrastructure

```sh
cd terraform
terraform init
terraform apply -var "public_key_path=$HOME/.ssh/id_rsa.pub"
```

Type `yes` when prompted. This creates one VPC, 3 Redpanda brokers, 3
Kafka (KRaft) brokers, and 2 OMB clients (`i4i.xlarge` / `c5n.xlarge` by
default), and writes `terraform/hosts.ini` (the Ansible inventory).

**Check:** the apply ends with `Apply complete! Resources: 18 added.` and
no errors. `terraform state list` should show all 3 instance groups.

## 2. Wait for SSH on every node

New EC2 instances can take a minute or two after `terraform apply`
reports success before sshd actually accepts connections.

```sh
for ip in $(terraform output -json redpanda_broker_public_ips | jq -r '.[]') \
          $(terraform output -json kafka_broker_public_ips | jq -r '.[]') \
          $(terraform output -json client_public_ips | jq -r '.[]'); do
  echo -n "$ip: "
  for i in $(seq 1 40); do
    ssh -o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o ConnectTimeout=5 \
      -i ~/.ssh/id_rsa "ubuntu@$ip" true 2>/dev/null && { echo ok; break; }
    sleep 5
  done
done
```

**Check:** every IP prints `ok`. If one doesn't after a few minutes,
check the instance in the AWS console before continuing.

## 3. Deploy the OMB clients

```sh
cd ../ansible
ansible-playbook deploy-clients.yaml --private-key ~/.ssh/id_rsa
```

Backend-agnostic: installs a JDK, builds OMB from source (the default -
pass `-e omb_local_tarball=/path/to/*-bin.tar.gz` to skip the build if
you have a prebuilt tarball), and starts `benchmark-worker` on both
client machines.

**Check:** `PLAY RECAP` shows `failed=0` for both client hosts.

## 4. Deploy Redpanda

```sh
ansible-playbook deploy-redpanda.yaml --private-key ~/.ssh/id_rsa
```

**Check:** `PLAY RECAP` shows `failed=0`, and the `cluster_join` debug
task prints `all 3/3 brokers joined`. If you want to verify by hand too:

```sh
ssh -i ~/.ssh/id_rsa ubuntu@<any-redpanda-broker-public-ip> rpk redpanda admin brokers list
```

should list all 3 brokers as `MEMBERSHIP-STATUS active`.

## 5. Deploy Kafka (KRaft)

```sh
ansible-playbook deploy-kafka-kraft.yaml --private-key ~/.ssh/id_rsa
```

**Check:** `PLAY RECAP` shows `failed=0`, and the `quorum_check` debug
task prints `quorum healthy: leader=<N> voters=3/3`. By hand:

```sh
ssh -i ~/.ssh/id_rsa ubuntu@<any-kafka-broker-public-ip> \
  /opt/kafka/bin/kafka-metadata-quorum.sh --bootstrap-server localhost:9092 describe --status
```

## 6. Run the benchmark against Redpanda

Get the coordinator and worker addresses:

```sh
cd ../terraform
COORD=$(terraform output -raw coordinator_public_ip)
WORKERS=$(terraform output -json client_private_ips | jq -r '[.[] | "http://" + . + ":8080"] | join(",")')
echo "coordinator=$COORD workers=$WORKERS"
```

Then, from the coordinator:

```sh
ssh -i ~/.ssh/id_rsa "ubuntu@$COORD" \
  "cd /opt/benchmark && bin/benchmark --workers $WORKERS -d driver/driver-redpanda.yaml workloads/steady-aggregate-throughput.yaml"
```

**This takes ~20 minutes** (5 min warmup + 15 min test, per
`workloads/steady-aggregate-throughput.yaml`). It prints a `Pub rate ...
msg/s / ... MB/s` line roughly once a second while running - that's
normal, not a hang.

**Check:** the run ends by printing the path to a result JSON (e.g.
`steady-aggregate-throughput-<date>.json`) on the coordinator, with no
exception/stack trace above it.

Pull the result to your machine:

```sh
mkdir -p ../results
RESULT=$(ssh -i ~/.ssh/id_rsa "ubuntu@$COORD" "ls -1t /opt/benchmark/*.json | head -1")
TS=$(date +%Y%m%d-%H%M%S)
scp -i ~/.ssh/id_rsa "ubuntu@$COORD:$RESULT" "../results/${TS}.steady-aggregate-throughput.redpanda.json"
```

## 7. Run the benchmark against Kafka-KRaft

Same as step 6, but `-d driver/driver-kafka-kraft.yaml`, and clear the
previous result first so you don't accidentally re-pull it:

```sh
ssh -i ~/.ssh/id_rsa "ubuntu@$COORD" "rm -f /opt/benchmark/*.json"
ssh -i ~/.ssh/id_rsa "ubuntu@$COORD" \
  "cd /opt/benchmark && bin/benchmark --workers $WORKERS -d driver/driver-kafka-kraft.yaml workloads/steady-aggregate-throughput.yaml"
RESULT=$(ssh -i ~/.ssh/id_rsa "ubuntu@$COORD" "ls -1t /opt/benchmark/*.json | head -1")
scp -i ~/.ssh/id_rsa "ubuntu@$COORD:$RESULT" "../results/${TS}.steady-aggregate-throughput.kafka-kraft.json"
```

Another ~20 minutes.

## 8. Read the results

```sh
cd ..
python3 scripts/summarize.py results/${TS}.*.json
```

**Check:** both a throughput table and two latency-percentile tables
print, with `pub failed`/`cons failed` at 0 for both backends. If either
is nonzero, something went wrong with that run - don't trust its
latency/throughput numbers, fix the cause, and re-run step 6 or 7 for
that backend only.

## 9. Tear down

```sh
cd terraform
terraform destroy -var "public_key_path=$HOME/.ssh/id_rsa.pub"
```

Type `yes` when prompted.

**Check:** ends with `Destroy complete! Resources: 18 destroyed.` and
`terraform state list` prints nothing afterward. Also spot-check the AWS
console (EC2 instances, VPCs) if you want extra confidence nothing was
left running and billing.

## Timing summary

| Step | Typical time |
|---|---|
| 1. Provision infrastructure | 2-3 min |
| 2. Wait for SSH | 1-2 min |
| 3. Deploy clients (builds OMB from source) | 5-10 min |
| 4. Deploy Redpanda | 3-5 min |
| 5. Deploy Kafka-KRaft | 2-4 min |
| 6. Benchmark vs. Redpanda | ~20 min (fixed by the workload file) |
| 7. Benchmark vs. Kafka-KRaft | ~20 min (fixed by the workload file) |
| 8. Read results | <1 min |
| 9. Tear down | ~1 min |
| **Total** | **~55-65 minutes**, start to finish |

Steps 6-7 dominate and are fixed by `warmupDurationMinutes`/
`testDurationMinutes` in `workloads/steady-aggregate-throughput.yaml` -
lower those for a faster (less statistically meaningful) smoke test; see
`docs/03-run-steady-throughput-workload.md`.
