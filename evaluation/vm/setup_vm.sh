#!/usr/bin/env bash
# setup_vm.sh - turn a fresh Ubuntu 24.04 GCP VM into a tournament machine.
#
# Run it from the repo checkout, as your normal user (it uses sudo itself).
# SSH in with `-A` so the VM can use your GitHub key for the private repo:
#     mkdir -p -m 700 ~/.ssh && ssh-keyscan github.com >> ~/.ssh/known_hosts
#     git clone -b evaluation-scheduler git@github.com:tamu-datathon-org/heads-up.git ~/heads-up
#     GCP_PROJECT=<project> AR_LOCATION=<region> ~/heads-up/evaluation/vm/setup_vm.sh
#
# GCP_PROJECT and AR_LOCATION pick the Artifact Registry (repo AGENTS_REPO,
# default poker-agents) that images go to; the VM's service account needs
# write access to it. If BASE_IMAGE isn't given, the registry's agent_base:v1
# is used, or built here if the registry has none.
#
# On a machine already set up by build-pipeline/SETUP.md (the event VM), load
# its build.env first, so the existing `poker` login and BASE_IMAGE are reused:
#     set -a; . ~/heads-up/build-pipeline/build.env; set +a
#     ~/heads-up/evaluation/vm/setup_vm.sh
#
# What it sets up, in order:
#   1. packages: git, Python venv, Postgres, Docker
#   2. the metadata-server block (containers and pods can't get the VM's credentials)
#   3. k3s, the one-machine Kubernetes the matches run on
#   4. Postgres: the `poker` database, the restricted `judge` login, tables,
#      and access for judge pods
#   5. a Python venv with the scheduler's and builder's libraries
#   6. the base image (if the registry lacks one) and the judge image, built
#      here (so they're linux/amd64) and pushed to the registry
#   7. the cluster: namespace, network rules, judge password
#   8. checks that the block and DNS behave
#
# Settings and passwords go in ~/heads-up.env (created once, then reused).
# Safe to run again: every step checks what's already done, and the tables
# are only created if they don't exist (schema.sql would delete all data).
# Run it again after reloading schema.sql (e.g. `build_submissions.py --clean`):
# that drops the judge login's grants, and this restores them.
set -euo pipefail

REPO=$(cd "$(dirname "$0")/../.." && pwd)
ENV_FILE=$HOME/heads-up.env
# On a re-run, the settings file wins.
if [ -f "$ENV_FILE" ]; then set -a; . "$ENV_FILE"; set +a; fi
GCP_PROJECT=${GCP_PROJECT:-tamu-datathon-26}
AR_LOCATION=${AR_LOCATION:-us-south1}
AGENTS_REPO=${AGENTS_REPO:-poker-agents}
REGISTRY=$AR_LOCATION-docker.pkg.dev/$GCP_PROJECT/$AGENTS_REPO
export GCP_PROJECT AR_LOCATION AGENTS_REPO   # kept across the docker-group restart
POD_CIDR=10.42.0.0/16    # k3s's default pod network

step() { printf '\n==> %s\n' "$*"; }

# --- 1. Packages --------------------------------------------------------------
step "1/8 packages"
if ! command -v docker >/dev/null || ! command -v psql >/dev/null \
   || ! python3 -c 'import ensurepip' 2>/dev/null; then
    sudo apt-get update -q
    sudo DEBIAN_FRONTEND=noninteractive apt-get install -y -q git python3-venv postgresql curl
    command -v docker >/dev/null || curl -fsSL https://get.docker.com | sudo sh
fi
if ! id -nG | grep -qw docker; then
    sudo usermod -aG docker "$USER"
    echo "added $USER to the docker group; restarting this script with it"
    exec sg docker -c "$(readlink -f "$0")"
fi

# --- 2. Metadata-server block ---------------------------------------------------
step "2/8 metadata-server block"
# The older SETUP.md saved the rules with iptables-persistent; at boot those
# come back without the DNS exception. This service replaces them.
if systemctl is-enabled -q netfilter-persistent 2>/dev/null; then
    sudo systemctl disable -q netfilter-persistent
fi
sudo install -m 755 "$REPO/build-pipeline/block-metadata.sh" /usr/local/sbin/
sudo install -m 644 "$REPO/build-pipeline/block-metadata.service" /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable block-metadata
sudo systemctl restart block-metadata

# --- 3. k3s ---------------------------------------------------------------------
step "3/8 k3s"
if ! command -v k3s >/dev/null; then
    curl -sfL https://get.k3s.io | sh -s - --disable traefik
fi
mkdir -p ~/.kube
sudo k3s kubectl config view --raw > ~/.kube/config
chmod 600 ~/.kube/config
export KUBECONFIG=$HOME/.kube/config
grep -q 'KUBECONFIG=' ~/.bashrc || echo 'export KUBECONFIG=$HOME/.kube/config' >> ~/.bashrc
for _ in $(seq 60); do
    kubectl get nodes 2>/dev/null | grep -q ' Ready' && break
    sleep 2
done
kubectl get nodes
# k3s adds firewall rules as it starts; re-apply ours (they're in a chain k3s
# doesn't touch, but this is cheap insurance).
sudo systemctl restart block-metadata

# --- 4. Postgres ----------------------------------------------------------------
step "4/8 Postgres"
VM_IP=$(ip -4 route get 1.1.1.1 | awk '{for (i = 1; i < NF; i++) if ($i == "src") print $(i + 1)}')
pg() { sudo -u postgres psql -v ON_ERROR_STOP=1 -qAt "$@"; }
if [ ! -f "$ENV_FILE" ]; then
    if [ -z "${DATABASE_URL:-}" ]; then
        if [ -n "$(pg -c "SELECT 1 FROM pg_roles WHERE rolname = 'poker'")" ]; then
            echo "Postgres already has a 'poker' login. Load its DATABASE_URL first, e.g.:" >&2
            echo "  set -a; . $REPO/build-pipeline/build.env; set +a; $0" >&2
            exit 1
        fi
        DATABASE_URL=postgresql://poker:$(openssl rand -hex 16)@localhost:5432/poker
    fi
    JUDGE_PW=$(openssl rand -hex 16)
    umask 077
    cat > "$ENV_FILE" <<EOF
DATABASE_URL=$DATABASE_URL
JUDGE_DATABASE_URL=postgresql://judge:$JUDGE_PW@$VM_IP:5432/poker
DB_CIDR=$VM_IP/32
GCP_PROJECT=$GCP_PROJECT
AR_LOCATION=$AR_LOCATION
AGENTS_REPO=$AGENTS_REPO
MAX_ADDED_BYTES=${MAX_ADDED_BYTES:-3221225472}
SMOKE_CPUS=${SMOKE_CPUS:-1}
SMOKE_MEMORY=${SMOKE_MEMORY:-4g}
BUILD_TIMEOUT=${BUILD_TIMEOUT:-1800}
LOG_DIR=$HOME/scheduler-logs
EOF
    umask 022
    echo "wrote $ENV_FILE"
fi
set -a; . "$ENV_FILE"; set +a
POKER_PW=$(sed -E 's|.*//poker:([^@]+)@.*|\1|' <<<"$DATABASE_URL")
JUDGE_PW=$(sed -E 's|.*//judge:([^@]+)@.*|\1|' <<<"$JUDGE_DATABASE_URL")
if [ -z "$(pg -c "SELECT 1 FROM pg_roles WHERE rolname = 'poker'")" ]; then
    pg -c "CREATE USER poker WITH PASSWORD '$POKER_PW';"
fi
if [ -z "$(pg -c "SELECT 1 FROM pg_database WHERE datname = 'poker'")" ]; then
    pg -c "CREATE DATABASE poker OWNER poker;"
fi
if [ -z "$(psql "$DATABASE_URL" -qAtc "SELECT to_regclass('agents')")" ]; then
    psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -q -f "$REPO/build-pipeline/schema.sql"
elif [ -z "$(psql "$DATABASE_URL" -qAtc "SELECT to_regclass('half_logs')")" ]; then
    echo "This database was made by an older schema.sql (it has no half_logs table)." >&2
    echo "Reload it, which DELETES all tournament data, then run this script again:" >&2
    echo "  psql \"\$DATABASE_URL\" -v ON_ERROR_STOP=1 -f $REPO/build-pipeline/schema.sql" >&2
    exit 1
else
    echo "tables already exist; leaving them (and their data) alone"
fi
# The judge login is created by the superuser: `poker` may not create logins.
pg -d poker -v judge_password="'$JUDGE_PW'" -f - < "$REPO/evaluation/db/judge_role.sql"

# Judge pods reach Postgres at the VM's internal address. Only the `judge`
# login may connect from the pod network.
PG_DIR=$(ls -d /etc/postgresql/*/main | tail -1)
sudo sed -i -E "s/^#?listen_addresses.*/listen_addresses = 'localhost,$VM_IP'/" "$PG_DIR/postgresql.conf"
HBA="host poker judge $POD_CIDR scram-sha-256"
sudo grep -qxF "$HBA" "$PG_DIR/pg_hba.conf" || echo "$HBA" | sudo tee -a "$PG_DIR/pg_hba.conf" >/dev/null
sudo systemctl restart postgresql

# --- 5. Python ------------------------------------------------------------------
step "5/8 Python venv"
[ -d ~/venv ] || python3 -m venv ~/venv
~/venv/bin/pip install -q -r "$REPO/evaluation/scheduler/requirements.txt" \
                          -r "$REPO/build-pipeline/requirements-builder.txt"
grep -q 'venv/bin/activate' ~/.bashrc || echo 'source ~/venv/bin/activate' >> ~/.bashrc

# --- 6. Judge image -------------------------------------------------------------
step "6/8 base and judge images"
gcloud auth configure-docker "$AR_LOCATION-docker.pkg.dev" --quiet
if [ -z "${BASE_IMAGE:-}" ]; then
    if docker pull -q "$REGISTRY/agent_base:v1" >/dev/null 2>&1; then
        echo "using the registry's base image"
    else
        echo "building the base image (Python, FastAPI, numpy, CPU torch; a few minutes)"
        docker pull -q python:3.12-slim >/dev/null
        PY=$(docker inspect --format '{{index .RepoDigests 0}}' python:3.12-slim)
        docker build -q --build-arg PYTHON_IMAGE="$PY" -t "$REGISTRY/agent_base:v1" \
            - < "$REPO/build-pipeline/Dockerfile.base"
        docker push -q "$REGISTRY/agent_base:v1"
    fi
    BASE_IMAGE=$(docker inspect --format '{{index .RepoDigests 0}}' "$REGISTRY/agent_base:v1")
fi
sed -i '/^BASE_IMAGE=/d' "$ENV_FILE"
echo "BASE_IMAGE=$BASE_IMAGE" >> "$ENV_FILE"
echo "base:  $BASE_IMAGE"
docker build -q --build-context bundle="$REPO/participant-bundle" \
    -t "$REGISTRY/tournament-judge:v1" "$REPO/evaluation/judge"
docker push -q "$REGISTRY/tournament-judge:v1"
JUDGE_IMAGE=$(docker inspect --format '{{index .RepoDigests 0}}' "$REGISTRY/tournament-judge:v1")
sed -i '/^JUDGE_IMAGE=/d' "$ENV_FILE"
echo "JUDGE_IMAGE=$JUDGE_IMAGE" >> "$ENV_FILE"
export JUDGE_IMAGE
echo "judge: $JUDGE_IMAGE"

# --- 7. Cluster -----------------------------------------------------------------
step "7/8 cluster"
~/venv/bin/python "$REPO/evaluation/scheduler/scheduler.py" setup-cluster

# --- 8. Checks ------------------------------------------------------------------
step "8/8 checks"
probe='wget -T 3 -qO- http://169.254.169.254/ >/dev/null 2>&1 && echo OPEN || echo blocked'
ok=true
check() {   # check <what> <expected> <actual>
    printf '  %-34s %s\n' "$1" "$3"
    [ "$3" = "$2" ] || ok=false
}
check "container -> metadata server" blocked "$(docker run --rm busybox sh -c "$probe")"
check "build step -> metadata server" blocked "$(printf 'FROM busybox\nRUN %s\n' "$probe" \
    | docker build --no-cache --progress plain - 2>&1 | grep -oE '(OPEN|blocked)$' | tail -1)"
check "pod -> metadata server" blocked "$(kubectl run mdcheck --rm -i --restart=Never --quiet \
    --image=busybox -- sh -c "$probe" 2>/dev/null | grep -oE '^(OPEN|blocked)$')"
check "container DNS (pypi.org)" works "$(docker run --rm busybox nslookup pypi.org >/dev/null 2>&1 \
    && echo works || echo FAILED)"
check "network policies in heads-up" 3 "$(kubectl -n heads-up get networkpolicy --no-headers | wc -l)"

if $ok; then
    printf '\nVM is ready. In a new shell (or after `source ~/.bashrc`):\n'
    printf '  set -a; source ~/heads-up.env; set +a\n'
else
    printf '\nSOME CHECKS FAILED (see above)\n' >&2
    exit 1
fi
