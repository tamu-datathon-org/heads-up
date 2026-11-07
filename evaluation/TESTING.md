# Pipeline test report — 2026-11-07

End-to-end test of the tournament pipeline on a real GCP VM:
CSV → build (lead's `build_submissions.py`) → Artifact Registry → isolation
test → tournament (scheduler + judge pods on k3s) → standings.

**Result: everything passed.** Four bugs were found and fixed along the way
(see *Problems found*).

## Setup

| | |
|---|---|
| VM | `heads-up-testing`, c4d-standard-8 (8 vCPU), Ubuntu 24.04, us-east1-b |
| Project | `caleb-heads-up-testing`. This is a personal project: the org project has a quota, so test VMs don't go there |
| Registry | `us-east1-docker.pkg.dev/caleb-heads-up-testing/poker-agents` |
| VM identity | service account `heads-up-vm`, with writer access to that one registry and nothing else |
| Setup | `evaluation/vm/setup_vm.sh`: one command, safe to re-run |
| Code | `evaluation-scheduler` at `c14a296` (includes main's `9385f13`, "judge core implemented") |

**Teams.** Four public dummy repos, each a self-contained `agent.py` and
`requirements.txt`. They contain no bundle files, so no challenge material is
published.

| Team | Repo | Strategy |
|---|---|---|
| calling-station | `RW-77/heads-up-dummy-calling-station` | always check or call |
| pot-raiser | `RW-77/heads-up-dummy-pot-raiser` | raise the pot whenever allowed |
| random | `RW-77/heads-up-dummy-random` | random legal action; also installs one PyPI package, to test pip in builds |
| check-fold | `RW-77/heads-up-dummy-check-fold` | check when free, else fold |

The CSV was written by hand in the build script's format
(`team,repo_url,commit_sha`, no header). The Google Form export step was not
part of this test.

## Results

### 1. VM setup: passed (fresh VM, and again when re-run on the set-up VM)
`setup_vm.sh` checks itself at the end:
- a container, a build step and a pod each try the GCP metadata server, and
  all three are **blocked**;
- containers can still use DNS;
- all 3 NetworkPolicies exist.

The re-run kept the database (4 agents, 6 matches) and rebuilt the judge.

### 2. Build from CSV: passed (4/4 built)
- Every team was cloned at its commit, built for linux/amd64 and size-checked
  (0 MB added). The smoke test ran under match limits (no network, read-only,
  1 CPU, 4 GB) and passed. Each image was pushed and its row added to `agents`.
- The random bot's build downloaded `tabulate` from PyPI. Builds have working
  internet access, while the metadata server stays blocked.
- `--dry-run` correctly listed all 4 teams as PLANNED, without building.

### 3. Isolation (`evaluation/isolation/run_k8s.py`): passed (38/38, twice)
These are real match pods, built by the scheduler's own code.
- **Each bot:** can reach only its own server. It cannot reach the other bot,
  Postgres, the Kubernetes API (service or node), the kubelet, cluster DNS, the
  internet (by name or IP) or the metadata server. It cannot read a Kubernetes
  token or change its own code.
- **The judge:** can reach both bots and Postgres, and a bot rejects it with
  401 when it sends no token. It cannot reach anything else.
- **The judge's DB login:** can read match settings. It cannot read `agents`
  or change a verdict.

On a laptop, the metadata check and the judge → Postgres-on-the-host path
can't be tested; this was the first run of both.

### 4. Tournament: passed (2 runs × 6 matches × 2 halves × 1000 deals)
Each run took about 45 s with `--parallel 2`. No retries, no forfeits, no
leftover pods. Every verdict was written after both of its halves finished.

Run `vm-test-2` (merged code, including the lead's `judge_engine.py` fix):

| Team | Played | W | Chop | L | Points | Avg bb/deal |
|---|---|---|---|---|---|---|
| pot-raiser | 3 | 2 | 1 | 0 | 2.5 | +3.31 |
| calling-station | 3 | 1 | 2 | 0 | 2.0 | +0.28 |
| random | 3 | 1 | 1 | 1 | 1.5 | −2.56 |
| check-fold | 3 | 0 | 0 | 3 | 0.0 | −1.02 |

**The results behave as expected:**
- **Pot-raiser vs calling-station** is a chop at exactly 0.000 in both runs.
  Neither bot looks at its cards, so every hand goes to showdown. Duplicate
  seating then cancels every deal exactly.
- **Check-fold vs pot-raiser** is exactly −1.500 per deal in both runs.
  Check-fold folds its small blind (0.5) in one half and its big blind (1) in
  the other.
- **The only match that differed between runs is calling-station vs random.**
  It was a win in run 1, with a 95% interval of [+0.07, +2.05], and a chop in
  run 2 (mean +0.32). The two runs use different seeds, and in run 1 the
  interval nearly touched 0, so a close match flipping is normal.

## Problems found and fixed

| # | Problem | Effect | Fix |
|---|---|---|---|
| 1 | The metadata block (SETUP §3) dropped *all* traffic to 169.254.169.254, but on GCP that is also the DNS server | every build's `pip install` failed | let port 53 through (`d459154`) |
| 2 | `iptables-persistent` saved Docker's and k3s's rules too, and they fail to restore at boot | after a reboot the metadata block was **silently gone** | `block-metadata.service` re-adds only our rules at boot (`7b46cf9`) |
| 3 | kube-router keeps its own rule at the top of FORWARD and accepts pod traffic, so the DROP in FORWARD never matched | **pods could reach the metadata server** | rules moved to `raw` PREROUTING, before Docker and k3s rules (`0639ce7`) |
| 4 | k3s has no registry credentials (by design), and the isolation test assumed its images were already on the node | the test could not start on the VM | the test pulls its images like `prepull` does (`6446c96`) |

Also: `setup_vm.sh` loads `schema.sql` only when the tables don't exist yet.
That script drops every table, so a blind re-run would wipe tournament data
(`cba364e`).

## Not tested yet
- **A reboot** with `block-metadata.service`. It was enabled and run, but the
  VM was never restarted.
- **The full-size run** on c4d-standard-96 with real submissions and
  `--parallel` near 30. Halves are launched one at a time, so starting them
  may become the bottleneck.
- **Failure paths on the VM:** a bot that crashes, times out or never starts;
  a retry after a judge-pod failure. These were tested locally, not on the VM.
- **The Google Form → CSV export.**

## Open questions for the team
- **Two judges now exist.** `evaluation/judge/tournament_judge.py` is the one
  the scheduler runs, and the one tested here. `eval-infra/judge-core.py`
  came from main. They differ in interface (`--match-id/--half` vs
  `HALF_ID`) and in forfeit policy (judge-core makes a forfeiting bot lose
  the match outright). judge-core also writes a `failed_agent` column that
  `schema.sql` doesn't have, and its Dockerfile copies a
  `requirements-judge.txt` that doesn't exist. Pick one, and decide the
  forfeit rule.
- **`build-pipeline/build.env.example` was deleted on main**, but SETUP.md §4
  still tells you to copy it. `setup_vm.sh` writes its own `~/heads-up.env`
  instead.
- **Builds run untrusted `pip install`** on the same VM as Postgres and k3s.
  A separate build VM would keep a malicious build away from the database.

## Reproduce
```bash
# on a fresh Ubuntu 24.04 VM (SSH in with -A), with a service account that can write the registry:
mkdir -p -m 700 ~/.ssh && ssh-keyscan github.com >> ~/.ssh/known_hosts
git clone -b evaluation-scheduler git@github.com:tamu-datathon-org/heads-up.git ~/heads-up
GCP_PROJECT=<project> AR_LOCATION=<region> ~/heads-up/evaluation/vm/setup_vm.sh

cd ~/heads-up && set -a && . ~/heads-up.env && set +a
(cd build-pipeline && python build_submissions.py build ~/submissions.csv)
export CRICTL_CREDS="oauth2accesstoken:$(gcloud auth print-access-token)"
python evaluation/isolation/run_k8s.py
python evaluation/scheduler/scheduler.py plan my-run
python evaluation/scheduler/scheduler.py prepull my-run
python evaluation/scheduler/scheduler.py run my-run --parallel 2
python evaluation/scheduler/scheduler.py status my-run
```
