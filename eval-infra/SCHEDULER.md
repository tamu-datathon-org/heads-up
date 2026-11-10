# Tournament scheduler: runbook

`scheduler.py` runs a round robin as Kubernetes Jobs on the VM's k3s cluster.
Each **half** of each match is one Job: one pod with `agent1` and `agent2`
(native sidecars, each on a random `$PORT` with its own `AGENT_TOKEN`) and the
`judge` container (`judge-core.py`), which plays the half over localhost and
writes the half, and the match verdict once both halves are in, to Postgres.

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

Only the judge container has the password (from the `judge-db` Secret). The
NetworkPolicy lets match pods send traffic to `<node-ip>:5432` and nowhere
else, and allows nothing in.

## 3. Database schema

A fresh `schema.sql` has everything. A database created with the OLD
`schema.sql` (no `failed_agent` / `forfeited_agent` columns) needs the
additive migration, which keeps all data:

```bash
psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f ../build-pipeline/migrate_001_forfeits.sql
```

A database created before Swiss support needs `migrate_swiss.sql` (also
additive; safe to run twice). Never re-run `schema.sql` on a live database:
it drops every table.

```bash
pg_dump "$DATABASE_URL" > backup_before_swiss.sql
psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f ../build-pipeline/migrate_swiss.sql
```

## 4. Cluster objects (once)

```bash
python scheduler.py setup     # namespace poker-matches (restricted pod security), NetworkPolicy, judge-db Secret
```

Re-run it if `DATABASE_URL` changes. Set `JUDGE_DATABASE_URL` if pods must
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
- `--parallel` (default 30): each pod reserves 3 CPUs (1 per bot, 1 judge),
  so 30 uses 90 of the VM's 96.
- `--deadline` (default 900 s): a half's pod is killed after this long.
- `--poll` (default 2 s): time between checks. Saving logs and deleting
  finished Jobs happens in background threads, so launching never waits on it.
- Logs of every pod (judge in full, last 300 lines of each bot) are saved in
  `match-logs/<run>/<job>.{judge,agent1,agent2}.log` before the Job is deleted.

## 6. A Swiss tournament

8 Swiss rounds, then a round robin final for the top 8 in a separate run.
The rules are in `swiss.py` (ranking: points, then average bb/deal, then a
random draw; the bye goes to the lowest-ranked agent without one; no rematches).

```bash
python scheduler.py swiss-pairings swiss-final --dry-run   # preview round 1 (writes nothing)
python scheduler.py swiss swiss-final --num-deals 1000     # freeze the field, then pair + play 8 rounds
python scheduler.py swiss-standings swiss-final            # the Swiss table, any time
```

- The field is frozen (agents AND images) when `swiss` first runs; later
  changes to `is_active` or rebuilds don't affect the Swiss.
- `swiss` is resumable: after Ctrl-C or a crash, run the same command again.
  It plays the latest round to the end, then pairs the next. A round is
  saved in one transaction, so it is never half-paired or paired twice.
- Round barrier: if a match can't be decided (a half failed `--max-attempts`
  times with no bot to blame), `swiss` stops before pairing the next round.
  Fix the cause, then `swiss <name> --max-attempts 5`.
- At the end it prints the final standings (saying so if a random draw decided
  8th place) and the exact `create <name>-top8 --teams ...` and `run` commands.
- `--rounds` and `--num-deals` are fixed when the run is created.
- Tests for the pairing rules: `python -m unittest test_swiss -v`.

## What happens when things go wrong

| Situation | Result |
|---|---|
| A bot crashes, never starts, or makes 5 errors | The judge records the forfeit; that bot loses the match (0 points). Not retried. |
| Pod killed, OOM, deadline, DB down, image missing | Half marked `failed` with no blame and retried, up to `--max-attempts` (default 3). |
| A half fails `--max-attempts` times | `run` exits 1 and lists it. Fix the cause, then `run <name> --max-attempts 5`. |
| Half saved but verdict not written | `run` decides the match itself (`judge-core.py combine`). |
| Scheduler stopped or the VM rebooted mid-run | Run `run <name>` again: it picks up the Jobs that are still running; halves left `running` with no Job are retried. |

`python scheduler.py status <name>` shows progress and every failed half with
its reason. `python scheduler.py print-job <name> --match-id N --half 1`
prints a Job manifest without submitting it.

## Known limitation: both bots share the pod's network

The two agents in a pod share `localhost`. The tokens stop one bot from
calling the other bot's server, and random ports make it hard to guess where
the other bot listens. But a malicious bot that binds many ports could take the
other bot's port before that bot starts, and answer in its place. Fully
preventing this needs each agent in its own pod (its own network namespace),
with the judge reaching them over the pod network.
