# Tournament scheduler: runbook

`scheduler.py` runs a round robin as Kubernetes Jobs on the VM's k3s cluster.
Each **half** of each match is three pods, each with its own network stack:

- `<half>-agent1` and `<half>-agent2`: one bot each, on port 8080, with its
  own `AGENT_TOKEN`. Each is reached through a Service of the same name.
- `<half>`: a Job whose pod runs `judge-core.py`. It plays the half against
  the two Services, then writes the half (and the match verdict once both
  halves are in) to Postgres.

Two NetworkPolicies per half let only that half's judge talk to only that
half's bots. Bots can't open any connection themselves. The Job is created
suspended and resumed once both bots have started, so the judge always
starts after the bots. All of a half's objects carry `poker/half-id=<half>`,
and the scheduler deletes them together.

The scheduler only creates rows, starts Jobs, and cleans up after pods that
died without reporting (OOM, deadline, missing image). Postgres is the source
of truth, so you can stop the scheduler (Ctrl-C) and start it again at any time.

```bash
cd eval-infra
set -a; source ../build-pipeline/build.env; set +a   # DATABASE_URL, GCP_PROJECT, JUDGE_IMAGE
. ../build-pipeline/.venv/bin/activate               # or: pip install -r requirements-scheduler.txt
```

## 1. Judge image (once, and after every change to judge-core.py or the engine)

```bash
PUSH=1 ./build_judge.sh v2      # builds from THIS repo, pushes, prints the digest
echo 'JUDGE_IMAGE=us-south1-docker.pkg.dev/.../tournament-judge@sha256:...' >> ../build-pipeline/build.env
```

The image must match `judge-core.py` and `schema.sql` in this repo. (The old
`tournament-judge:v1` is a prototype with a different interface; don't use it.)

## 2. Let pods reach Postgres (once)

Judge pods connect to Postgres at the node's IP (`kubectl get nodes -o wide`,
here `10.206.0.3`). By default Postgres listens only on localhost.

```bash
sudo -u postgres psql -c "ALTER SYSTEM SET listen_addresses = 'localhost,10.206.0.3'"
HBA=$(sudo -u postgres psql -Atc 'show hba_file')
echo 'host  poker  poker  10.42.0.0/16  scram-sha-256' | sudo tee -a "$HBA"   # k3s pod network only
sudo systemctl restart postgresql
```

Only the judge container has the password (from the `judge-db` Secret), and
only judge pods may open connections to `<node-ip>:5432`. Bot pods can't reach
it at all.

## 2b. Limit processes per pod and check pod slots (once)

Without a per-pod process limit, one bot's fork bomb fills the VM's process
table and stalls every match, judges included. k3s has no limit by default.

```bash
sudo mkdir -p /etc/rancher/k3s
cat <<'EOF' | sudo tee -a /etc/rancher/k3s/config.yaml
kubelet-arg:
  - "pod-max-pids=1024"
  - "max-pods=150"
EOF
sudo systemctl restart k3s
```

`max-pods=150` makes room for `--parallel 30` (30 halves x 3 pods = 90, plus
system pods); the k3s default is 110. If `config.yaml` already has a
`kubelet-arg:` list, add the two lines to it instead. `setup` and `run`
print a WARNING while either setting is missing.

Match isolation also needs k3s's built-in NetworkPolicy controller. It is on
unless k3s was started with `--disable-network-policy`.

## 3. Database schema

A fresh `schema.sql` has everything. A database created with the OLD
`schema.sql` (no `failed_agent` / `forfeited_agent` columns) needs the
additive migration, which keeps all data:

```bash
psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f ../build-pipeline/migrate_001_forfeits.sql
```

## 4. Cluster objects (once)

```bash
python scheduler.py setup     # namespace poker-matches (restricted pod security), NetworkPolicies, judge-db Secret
```

Re-run it if `DATABASE_URL` changes, and once after upgrading from the
one-pod-per-half scheduler (it replaces the old policy). Don't re-run it while
a run started by the old scheduler still has pods: their judges lack the new
`poker/role=judge` label, so they would lose access to Postgres. Set `JUDGE_DATABASE_URL` if pods must
use a different address than "DATABASE_URL with localhost replaced by the node IP".

## 5. A tournament

```bash
python scheduler.py create practice-1 --num-deals 1000   # every pair of active agents
python scheduler.py prepull practice-1                   # judge + agent images -> k3s (by digest)
python scheduler.py run practice-1                       # until every match is decided
python scheduler.py standings practice-1
```

- `create` can be repeated: it only adds pairs that are missing (e.g. a team
  built late). `--teams slug1 slug2 ...` limits a run to some teams.
- `run` checks and pulls missing images first; pods never pull from the
  registry themselves (`imagePullPolicy: IfNotPresent`).
- `--parallel` (default 30): each half is 3 pods reserving 3 CPUs (1 per bot,
  1 judge), so 30 halves use 90 of the VM's 96 CPUs and 90 pod slots.
- `--start-timeout` (default 180 s): both bot pods must start within this
  long, or the half is retried with no blame.
- `--deadline` (default 900 s): a half's judge is killed this long after it
  starts.
- Logs of every pod (judge in full, last 300 lines of each bot) are saved in
  `match-logs/<run>/<job>.{judge,agent1,agent2}.log` before the half is
  deleted. If a bot crashed and was restarted, its log also has the end of
  the crashed run.

## What happens when things go wrong

| Situation | Result |
|---|---|
| A bot crashes, never starts, or makes 5 errors | The judge records the forfeit; that bot loses the match (0 points). Not retried. A crashed bot is restarted, but its errors still count. |
| Pod killed, OOM, deadline, DB down, image missing | Half marked `failed` with no blame and retried, up to `--max-attempts` (default 3). |
| A bot pod can't start (image missing, never scheduled, rejected) | Same: no blame, retried. The judge is never started. |
| A bot pod is evicted or killed by the node during the half | If the judge blamed that bot, the scheduler removes the blame and reopens the match, and the half is retried. Filling up its own `/tmp` is still the bot's fault. |
| Scheduler stopped while creating a half | Leftover pods, Services and policies with no Job are deleted on the next loop. |
| A half fails `--max-attempts` times | `run` exits 1 and lists it. Fix the cause, then `run <name> --max-attempts 5`. |
| Half saved but verdict not written | `run` decides the match itself (`judge-core.py combine`). |
| Scheduler stopped or the VM rebooted mid-run | Run `run <name>` again: it picks up the Jobs that are still running; halves left `running` with no Job are retried. |

`python scheduler.py status <name>` shows progress and every failed half with
its reason. `python scheduler.py print-job <name> --match-id N --half 1`
prints a Job manifest without submitting it.

## How bots are kept apart

Each bot runs in its own pod, so it has its own ports, loopback, outbound
port range and shared memory (`/dev/shm`, SysV IPC). One bot can't take the
other's port, flood it, use up the judge's outbound ports or touch its shared
memory. The NetworkPolicies decide who can talk to whom:

| From \ to | its own bots | other halves' bots | Postgres | DNS / API / internet |
|---|---|---|---|---|
| judge | yes (port 8080) | no | yes | no |
| bot | no | no | no | no |

Each bot is reached through a Service that only selects pods with its half's
id and role. If a bot pod dies and its IP is reused, the judge still can't end
up talking to a different bot. The tokens stay as a second layer.

What is shared: the VM's CPU and memory (bounded by each container's limits),
and the process table (bounded by `pod-max-pids`, step 2b).

To check isolation after a change, run the red-team bot in `redteam/`
(see `redteam/README.md`).
