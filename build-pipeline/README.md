# Build Pipeline

Turns a team's submission (GitHub repo + commit SHA) into a tested Docker image in Artifact Registry.

| File | What it is |
|---|---|
| `base/Dockerfile`, `base/requirements.txt` | The base image: Python 3.12 plus **every package a bot may use**. |
| `agent/Dockerfile` | The organizer Dockerfile used for every submission. A team's own Dockerfile is ignored. |
| `build_one.py` | Builds one submission: fetch → check → build → size → smoke test → push. Standard library only. |
| `check_fixtures.py` | Runs `build_one` on a good submission and on deliberately broken ones, and checks each ends at the right step. |

`build_one()` is the single code path. The rolling build service will call it for each new form row, and the end-of-contest backup script will call it for each team's final row.

## How a build works

1. **fetch:** downloads only that commit (`git fetch --depth 1 <url> <sha>`), then deletes `.git`.
2. **check:** `agent.py` and `requirements.txt` are at the repo root, `agent.py` reads `PORT` and listens on `0.0.0.0`, and the repo is under 200 MB.
3. **build:** `docker build --network=none` with `agent/Dockerfile` on top of the base image. With no network, `pip install --no-index` can only "install" packages already in the base image. Anything else fails with a message naming the package.
4. **size:** the image must be under 1 GB.
5. **smoke:** a 50-deal duplicate match against the random baseline, refereed by **our** copy of `judge_engine.py`. It runs on an `--internal` Docker network (no internet), with the bot limited to 2 GB of memory, 1 CPU and a read-only filesystem. The build fails if the bot doesn't start within 15 s or makes any error. It warns if the bot's speed would use more than 80% of the 8 s time bank in a full half.
6. **push** (only with `--registry`): pushes `REGISTRY/<team>:<build-id>` and records the digest (`REGISTRY/<team>@sha256:...`). The tournament should run that digest.

The result is one JSON object with `status` set to `passed`, `failed` (the team's fault; `message` is written for the team) or `error` (our side; retry). The exit code is 0, 1 or 2 to match.

## Run it locally

You need Docker. On a Mac, either install Docker Desktop, or:

```bash
brew install colima docker docker-buildx && colima start --cpu 4 --memory 8
```

Build the base image. For local testing, use your machine's own architecture:

```bash
docker build -t heads-up-base:dev build-pipeline/base
```

Check every fixture (about 2 minutes; a few cases wait out the 15 s startup limit):

```bash
python3 build-pipeline/check_fixtures.py
```

Build a real submission:

```bash
python3 build-pipeline/build_one.py --team team-042 --repo https://github.com/OWNER/REPO --sha FULL_40_CHAR_SHA
```

`check_fixtures.py --no-docker` runs only the cases that fail before Docker is needed (validate, fetch, check).

## On the GCP VM

```bash
docker build --platform linux/amd64 -t us-central1-docker.pkg.dev/PROJECT_ID/heads-up/base:2026 build-pipeline/base
```

Push it, then set these two variables (or pass `--base-image` and `--registry`) so every build pins the base image by digest and pushes passing images:

```bash
export HEADS_UP_BASE_IMAGE=us-central1-docker.pkg.dev/PROJECT_ID/heads-up/base@sha256:...
export HEADS_UP_REGISTRY=us-central1-docker.pkg.dev/PROJECT_ID/heads-up
```

Also block containers from the GCE metadata server, which would otherwise give them the VM's credentials:

```bash
sudo iptables -I DOCKER-USER -d 169.254.169.254 -j DROP
```

## Decisions to confirm with the challenges team

- **Allowed packages:** currently only `fastapi` and `uvicorn`, matching the participant README. Add others (e.g. numpy) to `base/requirements.txt` before the event and rebuild the base image.
- **Limits:** 200 MB repo, 1 GB image, 2 GB memory, 1 CPU, 50 smoke deals. These are constants at the top of `build_one.py`.
- **Bot location:** `agent.py` must be at the repo root, as in the template.

## Not built yet

- The rolling service: poll the Google Sheet, queue builds in SQLite, run 2 build workers, run as a systemd service.
- A status view for teams, the deadline lock (last form row per team; fall back to their last passing build), and exporting the final `team → image@digest` manifest.
