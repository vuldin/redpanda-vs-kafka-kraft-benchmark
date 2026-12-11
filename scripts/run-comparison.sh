#!/usr/bin/env bash
#
# End-to-end comparison run: terraform apply (both backends + clients) ->
# ansible deploy all three playbooks -> run each workload against Redpanda,
# then against Kafka-KRaft, saving one result JSON per (workload, backend)
# -> summarize.py -> table -> terraform destroy (unless KEEP=1).
#
#   AWS_PROFILE=... ./scripts/run-comparison.sh
#
# Env:
#   WORKLOADS      space-separated workload basenames, no .yaml
#                  (default: "steady-aggregate-throughput")
#   BENCH_PUB_KEY  SSH public key Terraform imports   (default ~/.ssh/id_rsa.pub)
#   BENCH_SSH_KEY  matching private key                (default ~/.ssh/id_rsa)
#   OMB_LOCAL_TARBALL  path to a prebuilt OMB *-bin.tar.gz (speeds up client setup)
#   SASL_ENABLED   "true" to provision SASL/SCRAM on both backends (default: false)
#   KEEP=1         leave the clusters up at the end (for debugging)
#
set -euo pipefail

REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PUB_KEY="${BENCH_PUB_KEY:-$HOME/.ssh/id_rsa.pub}"
SSH_KEY="${BENCH_SSH_KEY:-$HOME/.ssh/id_rsa}"
WORKLOADS="${WORKLOADS:-steady-aggregate-throughput}"
TS="$(date +%Y%m%d-%H%M%S)"
SSH_OPTS="-o StrictHostKeyChecking=no -o UserKnownHostsFile=/dev/null -o IdentitiesOnly=yes -o PreferredAuthentications=publickey -i $SSH_KEY"

cd "$REPO/terraform"
echo ">>> terraform apply"
terraform init -input=false >/dev/null
APPLY_VARS=(-var "public_key_path=$PUB_KEY")
terraform apply -auto-approve "${APPLY_VARS[@]}"

REDPANDA_PUBS=($(terraform output -json redpanda_broker_public_ips | jq -r '.[]'))
KAFKA_PUBS=($(terraform output -json kafka_broker_public_ips | jq -r '.[]'))
COORD_PUB=$(terraform output -raw coordinator_public_ip)
CLIENT_PUBS=($(terraform output -json client_public_ips | jq -r '.[]'))
CLIENT_PRIVS=($(terraform output -json client_private_ips | jq -r '.[]'))
WORKERS=$(printf 'http://%s:8080,' "${CLIENT_PRIVS[@]}")
WORKERS=${WORKERS%,}
echo ">>> redpanda brokers=${REDPANDA_PUBS[*]:-none}  kafka brokers=${KAFKA_PUBS[*]:-none}  coordinator=$COORD_PUB  workers=$WORKERS"

cleanup() {
  if [[ "${KEEP:-0}" != "1" ]]; then
    echo ">>> terraform destroy"
    cd "$REPO/terraform" && terraform destroy -auto-approve "${APPLY_VARS[@]}"
  else
    echo ">>> KEEP=1, leaving clusters up (coordinator=$COORD_PUB)"
  fi
}
trap cleanup EXIT

echo ">>> waiting for SSH"
for host in "${REDPANDA_PUBS[@]:-}" "${KAFKA_PUBS[@]:-}" "${CLIENT_PUBS[@]}"; do
  [[ -z "$host" ]] && continue
  for i in $(seq 1 40); do
    ssh $SSH_OPTS "ubuntu@$host" true 2>/dev/null && break
    sleep 5
  done
done

cd "$REPO/ansible"
ansible-galaxy collection install -r requirements.yaml >/dev/null
EXTRA_VARS="sasl_enabled=${SASL_ENABLED:-false}"
[[ -n "${OMB_LOCAL_TARBALL:-}" ]] && EXTRA_VARS="$EXTRA_VARS omb_local_tarball=${OMB_LOCAL_TARBALL}"

echo ">>> ansible: clients"
ANSIBLE_CONFIG="$REPO/ansible/ansible.cfg" ansible-playbook "$REPO/ansible/deploy-clients.yaml" \
  --private-key "$SSH_KEY" -e "$EXTRA_VARS"

if [[ ${#REDPANDA_PUBS[@]} -gt 0 ]]; then
  echo ">>> ansible: redpanda"
  ANSIBLE_CONFIG="$REPO/ansible/ansible.cfg" ansible-playbook "$REPO/ansible/deploy-redpanda.yaml" \
    --private-key "$SSH_KEY" -e "$EXTRA_VARS"
fi

if [[ ${#KAFKA_PUBS[@]} -gt 0 ]]; then
  echo ">>> ansible: kafka-kraft"
  ANSIBLE_CONFIG="$REPO/ansible/ansible.cfg" ansible-playbook "$REPO/ansible/deploy-kafka-kraft.yaml" \
    --private-key "$SSH_KEY" -e "$EXTRA_VARS"
fi

mkdir -p "$REPO/results"

for WL in $WORKLOADS; do
  for BACKEND in redpanda kafka-kraft; do
    if [[ "$BACKEND" == "redpanda" && ${#REDPANDA_PUBS[@]} -eq 0 ]]; then continue; fi
    if [[ "$BACKEND" == "kafka-kraft" && ${#KAFKA_PUBS[@]} -eq 0 ]]; then continue; fi
    echo ">>> running workload '$WL' against $BACKEND"
    ssh $SSH_OPTS "ubuntu@$COORD_PUB" "rm -f /opt/benchmark/*.json" || true
    ssh $SSH_OPTS "ubuntu@$COORD_PUB" \
      "cd /opt/benchmark && bin/benchmark --workers $WORKERS -d driver/driver-${BACKEND}.yaml workloads/${WL}.yaml" \
      2>&1 | tee "$REPO/results/${TS}.${WL}.${BACKEND}.log"
    RESULT_JSON=$(ssh $SSH_OPTS "ubuntu@$COORD_PUB" "ls -1t /opt/benchmark/*.json 2>/dev/null | head -1")
    [[ -n "$RESULT_JSON" ]] && scp $SSH_OPTS "ubuntu@$COORD_PUB:$RESULT_JSON" "$REPO/results/${TS}.${WL}.${BACKEND}.json"
  done
done

echo ">>> summary (all like-for-like runs in results/ -- clear that dir out after a deployment change, see README)"
python3 "$REPO/scripts/summarize.py" "$REPO"/results/*.json

echo ">>> done. this run's results: $REPO/results/${TS}.*"
