# Agent build pipeline: setup and runbook

Everything here runs on the tournament VM (c4d-standard-96, x86-64). The
steps marked **once** are done one time. Section 6 is the normal workflow.

```
pipeline/
  Dockerfile.base          base image recipe (also shipped to participants)
  Dockerfile.agent         builds one team on the base (also shipped)
  smoke_test.py            "does the bot work?" check (also shipped)
  build_agent.sh           builds ONE team: fetch, build, size, smoke test, push
  build_submissions.py     builds EVERY team from the CSV and records them in Postgres
  schema.sql               the whole tournament database (drops and recreates it)
  build.env.example        settings; copy to build.env
  requirements-builder.txt the runner's only dependency (psycopg)
```

---

## 1. Google Cloud (once)

Run these from **Cloud Shell** (or your laptop, logged in as a project
owner), NOT from the VM: the VM's own account isn't allowed to change IAM.

```bash
gcloud config set project tamu-datathon-26
VM=poker-bot-machine
ZONE=$(gcloud compute instances list --filter="name=$VM" --format="value(zone)")

# One private Docker repository in Dallas holds the base AND every agent.
# (Skip this if poker-agents already exists.)
gcloud artifacts repositories create poker-agents --repository-format=docker --location=us-south1

# A VM account that can ONLY manage this one repository. Bots and build
# steps could reach this account's token if anything slips past the
# firewall rule in step 3, so give it nothing else.
gcloud iam service-accounts create poker-vm --display-name "Poker tournament VM"
SA="poker-vm@tamu-datathon-26.iam.gserviceaccount.com"
gcloud artifacts repositories add-iam-policy-binding poker-agents --location=us-south1 \
  --member="serviceAccount:$SA" --role=roles/artifactregistry.repoAdmin

# Attach it to the VM. Changing the account and scopes needs the VM stopped.
gcloud compute instances stop "$VM" --zone="$ZONE"
gcloud compute instances set-service-account "$VM" --zone="$ZONE" \
  --service-account="$SA" --scopes=cloud-platform
gcloud compute instances start "$VM" --zone="$ZONE"
```

The base image is stored as `poker-agents/agent_base`. The underscore matters:
team slugs only ever contain letters, digits and `-`, so no team can ever be
named `agent_base`.

Put the VM in `us-south1` if C4D is offered there, so pulls are fast and
egress is free. Give the VM a boot disk of **at least 300 GB**. Agent images
are cached locally, and Kubernetes deletes cached images when the disk fills up.

## 2. VM software (once)

```bash
# Docker Engine: https://docs.docker.com/engine/install/ubuntu/
sudo usermod -aG docker "$USER"      # log out and back in afterwards

# git (2.27+), Python, Postgres, the Google Cloud CLI
sudo apt-get install -y git python3 python3-venv postgresql

# Let Docker push to / pull from Artifact Registry using the VM's account.
gcloud auth configure-docker us-south1-docker.pkg.dev

# The runner's Python dependency
cd pipeline
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements-builder.txt
```

## 3. Block containers from the GCP metadata server (once, important)

Every GCP VM has a metadata server at `169.254.169.254` that hands out the
VM's credentials to anyone who asks. A participant's `pip install` (during
the build) or their bot (during a match) could ask it. These rules drop that
traffic from containers, while the VM itself can still use it.

```bash
# Docker containers, including build steps
sudo iptables -I DOCKER-USER -d 169.254.169.254 -j DROP
# k3s pods (10.42.0.0/16 is k3s's default pod network)
sudo iptables -I FORWARD -s 10.42.0.0/16 -d 169.254.169.254 -j DROP

# Keep the rules after a reboot
sudo apt-get install -y iptables-persistent && sudo netfilter-persistent save
```

Check that it works. Both commands should print `blocked`:
```bash
docker run --rm busybox sh -c 'wget -T 3 -qO- http://169.254.169.254/ >/dev/null 2>&1 && echo OPEN || echo blocked'
printf 'FROM busybox\nRUN wget -T 3 -qO- http://169.254.169.254/ >/dev/null 2>&1 && echo OPEN || echo blocked\n' \
  | docker build --no-cache --progress plain - 2>&1 | grep -E 'OPEN|blocked'
```

After k3s is installed, check pods too. k3s adds its own firewall rules, so
this proves the block still applies; it should also print `blocked`:
```bash
sudo k3s kubectl run mdtest --rm -i --restart=Never --image=busybox -- \
  sh -c 'wget -T 3 -qO- http://169.254.169.254/ >/dev/null 2>&1 && echo OPEN || echo blocked'
```
If it prints `OPEN`, rerun the `FORWARD` rule above after k3s has started.
The match pods' NetworkPolicy (section 9) is the second layer of protection.

## 4. Postgres (once, then whenever you want a clean database)

```bash
sudo -u postgres psql -c "CREATE USER poker WITH PASSWORD 'CHANGE_ME';"
sudo -u postgres psql -c "CREATE DATABASE poker OWNER poker;"

cp build.env.example build.env        # fill in DATABASE_URL and the rest
set -a; source build.env; set +a

# Creates every table. WARNING: re-running it DELETES all tournament data.
psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f schema.sql
```

## 5. The base image (once, and again only if you change it)

```bash
# Pin the Python image by digest, so the base can be rebuilt identically.
docker pull python:3.12-slim
PY=$(docker inspect --format '{{index .RepoDigests 0}}' python:3.12-slim)

BASE=us-south1-docker.pkg.dev/$GCP_PROJECT/poker-agents/agent_base:v1
docker build --build-arg PYTHON_IMAGE="$PY" -t "$BASE" - < Dockerfile.base
docker push "$BASE"

# Put this value in build.env as BASE_IMAGE:
docker inspect --format '{{index .RepoDigests 0}}' "$BASE"
```

- **Participants' copy:** the template ships the same `Dockerfile.base` in
  `docker/`. After editing the base, copy it there too (`diff` should be empty).
- **Changing the base later:** push it as `:v2`, update `BASE_IMAGE`, then
  rebuild everyone with `build --force`.
- **Pinning torch:** `--build-arg TORCH_SPEC="torch==<version>"`. Tell
  participants which version the base has (it's listed in
  `/opt/poker/base-packages.txt` inside the image).

## 6. Building submissions (each time)

**The CSV:** no header, exactly three columns, one row per team:
```
Ace High,https://github.com/jdoe/poker-bot,3f9a1c0e8b7d6a5f4e3d2c1b0a9f8e7d6c5b4a39
```
Blank lines and lines starting with `#` are ignored. Team names may not
contain commas (the form's regex already blocks them).

```bash
set -a; source build.env; set +a
. .venv/bin/activate

python build_submissions.py build submissions.csv --dry-run   # check the CSV first
python build_submissions.py build submissions.csv              # build everyone who needs it
```

Each run writes `build-logs/<date_time>/`, containing one `<team>.log` per
team (the full build output) and `summary.csv` (one row per team: status,
reason, image, size, log path). The command exits with 1 if any team failed.

| Status | Meaning |
|---|---|
| `BUILT` | built, smoke-tested, pushed, and saved in `agents` |
| `SKIPPED` | `agents` already has this team at this exact commit |
| `FAILED` | something went wrong; the reason is in the summary. If the team had a working build before, **its old image is kept**. |
| `INVALID` | the CSV row itself is wrong; nothing was built |

**Common follow-ups:**
```bash
# Rebuild one team (after they fix something, or after a hiccup)
python build_submissions.py build submissions.csv --only "Ace High" --force

# A team sent a new commit: edit their CSV row, then rerun the normal build;
# only that team is rebuilt (everyone else is SKIPPED).

python build_submissions.py list                      # what's in the database
python build_submissions.py remove "Ace High"         # delete a team (only before it has played)
python build_submissions.py export-sql seed.sql       # backup of the agents table
```

To debug ONE build by hand (no database involved):
```bash
NO_PUSH=1 KEEP_IMAGE=1 ./build_agent.sh "Ace High" https://github.com/jdoe/poker-bot <sha>
```

**Parallel builds:** the default is 8 at a time (`--jobs`). Builds mostly wait
on downloads and disk writes, not CPU, so going higher mostly makes each one
slower. With 45 teams, expect one batch run to take minutes, not hours.
`--jobs 12` is reasonable if the first run looks idle.

**Disk:** the shared pip download cache lives in Docker's build cache.
`docker builder prune --filter until=168h` trims it without losing the
current week. After the tournament, `docker system prune -a` frees everything.

## 7. The build's exit codes (in summary.csv)

| Code | Meaning | Usually means |
|---|---|---|
| 1 | bad usage or settings | `build.env` not loaded |
| 2 | bad team name | no letters/digits, or too long |
| 3 | bad repo URL | not `https://github.com/<owner>/<repo>` |
| 4 | bad commit SHA | not 40 hex characters |
| 5 | repo not downloadable | private, misspelled, or deleted |
| 6 | commit not in this repo | not pushed, or copied from another team's fork |
| 7 | missing agent.py / requirements.txt | moved, or not at the repo root |
| 8 | docker build failed | bad package name or version, or a FastAPI/uvicorn version conflict |
| 9 | over the 3 GB cap | GPU packages, datasets not in `.dockerignore` |
| 10 | smoke test failed | crash, illegal action, >1 s decision, >15 s startup |
| 11 | push failed | `gcloud auth configure-docker` not run, or missing IAM role |

## 8. Google Form

For each **Short answer** question: **⋮** (bottom right) → **Response
validation** → **Regular expression** → **Matches**, then the pattern:

| Question | Pattern | Error text |
|---|---|---|
| Team name | `^[A-Za-z0-9][A-Za-z0-9 _.'-]{0,39}$` | 1–40 characters: letters, digits, spaces, `_ . ' -` (no commas) |
| Repo URL | `^https://github\.com/[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$` | Your repo's main page, like https://github.com/you/your-bot |
| Commit SHA | `^[0-9a-fA-F]{40}$` | The full 40-character commit ID |

- SHA help text: *Run `git rev-parse HEAD`, or open the commit on GitHub and click the copy icon next to its ID. Only this exact commit is built; later pushes are ignored.*
- Turn on **Settings → Responses → Allow response editing**, so a team can change its commit without making a second row.

## 9. Notes for the scheduler and match pods (next phase)

Set these up so a bot that passed the smoke test behaves the same in a match:

- **Which images:** `SELECT agent_id, image_digest FROM agents WHERE is_active`.
  Copy the digests into `matches.agent1_image` / `agent2_image` when scheduling,
  and always pull **by digest**.
- **Pre-pull before the tournament** into k3s's own image store (separate from
  Docker's), so no pod ever waits for a download:
  `sudo k3s crictl pull --creds "oauth2accesstoken:$(gcloud auth print-access-token)" <image_digest>`.
  Pods then use `imagePullPolicy: IfNotPresent`, and k3s needs no registry login.
- **Match the smoke test's restrictions** in each agent container:
  `runAsNonRoot: true`, `runAsUser: 10001`, `readOnlyRootFilesystem: true` with
  a 512 Mi `emptyDir` at `/tmp`, `allowPrivilegeEscalation: false`, drop ALL
  capabilities, `seccompProfile: RuntimeDefault`,
  `automountServiceAccountToken: false`, limits of 1 CPU / 4 Gi (same as
  `SMOKE_CPUS` / `SMOKE_MEMORY`), and a NetworkPolicy that denies agent egress.

## Pipeline regression checks and VM acceptance

Run `python3 -m unittest -v test_pipeline` and `bash -n build_agent.sh`
from this directory. These checks need no cloud credentials. The deployment
host requires Linux, Docker Engine running, GNU `timeout`, Git, Python 3.10+
and `requirements-builder.txt` installed. macOS does not ship GNU `timeout`.
Batch registration rejects `NO_PUSH=1` and `SKIP_SMOKE=1`; use the standalone
shell script for those debugging modes.

On the VM, load `build.env`, then validate a three-column, headerless CSV
with `python build_submissions.py build submissions.csv --dry-run`.
Build one known participant with `--only TEAM`. Confirm its digest exists
in Artifact Registry and matches `SELECT team_slug, repo_url, commit_sha,
image_digest FROM agents`. Pull that exact digest before using it in matches.
Rerun the same CSV and confirm SKIPPED. Submit a deliberately invalid
requirements file at a new commit and confirm FAILED while the old database
row remains unchanged. Restore the valid submission, then build the full CSV.
A repository URL change at the same commit must trigger a rebuild.

Local regression tests do not establish registry authentication, VM firewall
behavior, real Docker builds, or Postgres integration; complete the VM checks
before accepting tournament submissions.
