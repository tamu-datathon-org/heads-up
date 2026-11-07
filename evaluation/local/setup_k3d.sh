#!/usr/bin/env bash
# Create a local Kubernetes cluster (k3s, run inside Docker by k3d) that stands
# in for the VM's k3s, and write evaluation/local/scheduler.env for the scheduler.
#
#   evaluation/local/setup_k3d.sh          (after evaluation/local/setup_local.sh)
#
# Delete the cluster with: k3d cluster delete heads-up
set -euo pipefail

repo=$(cd "$(dirname "$0")/../.." && pwd)
here="$repo/evaluation/local"
# shellcheck source=evaluation/local/common.sh
source "$here/common.sh"
cluster=heads-up
net="k3d-$cluster"

if ! k3d cluster get "$cluster" >/dev/null 2>&1; then
    # traefik (a web router) isn't needed; NetworkPolicy enforcement is on by default in k3s.
    k3d cluster create "$cluster" --servers 1 --agents 0 \
        --k3s-arg "--disable=traefik@server:0" \
        --registry-config "$here/k3d-registries.yaml" --wait
fi

# The registry and database join the cluster's Docker network, so the node
# can pull images and judge pods can reach Postgres (as the VM's host would).
for c in heads-up-local-registry heads-up-local-db; do
    docker network connect "$net" "$c" 2>/dev/null || true
done
db_ip=$(docker inspect -f "{{(index .NetworkSettings.Networks \"$net\").IPAddress}}" heads-up-local-db)

# The judge image goes to the registry too, so pods run it by digest.
judge_ref=localhost:5002/tournament/judge:local
docker tag heads-up-judge "$judge_ref"
judge_digest=$(docker push "$judge_ref" | grep -oE 'sha256:[0-9a-f]{64}' | tail -1)

cat > "$here/scheduler.env" <<ENV
# Written by setup_k3d.sh for the LOCAL cluster. Load with: set -a; source evaluation/local/scheduler.env; set +a
DATABASE_URL=postgresql://poker:$POKER_PASSWORD@localhost:5434/poker
JUDGE_DATABASE_URL=postgresql://judge:$JUDGE_PASSWORD@$db_ip:5432/poker
DB_CIDR=$db_ip/32
JUDGE_IMAGE=localhost:5002/tournament/judge@$judge_digest
K8S_CONTEXT=k3d-$cluster
CRICTL="docker exec k3d-$cluster-server-0 crictl"
# Smaller than the VM (1 CPU / 4Gi per bot) so a few halves fit in Docker Desktop.
BOT_CPU=1
BOT_MEMORY=512Mi
JUDGE_CPU=500m
JUDGE_MEMORY=256Mi
LOG_DIR=$here/out/scheduler-logs
ENV
echo "cluster ready; settings in $here/scheduler.env"
kubectl --context "k3d-$cluster" get nodes
