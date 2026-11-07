# Running the pipeline yourself

A hands-on walkthrough on the test VM: make practice submissions the way a
contestant would (good ones and broken ones), build them from a CSV, check
isolation, run a tournament and read the results.

Every command block is labelled **Mac** (your laptop) or **VM** (inside SSH).

The test setup, created once (see `setup_vm.sh` to make another):

| | |
|---|---|
| GCP project | `caleb-heads-up-testing`, personal (the org project has a quota; don't make test VMs there) |
| VM | `heads-up-testing`, us-east1-b, 8 cores; already set up with `setup_vm.sh` |
| Registry | `us-east1-docker.pkg.dev/caleb-heads-up-testing/poker-agents` |
| On the VM | repo in `~/heads-up`, settings and passwords in `~/heads-up.env`, Python in `~/venv` |

---

## 1. Start the VM (Mac)

```bash
gcloud compute instances start heads-up-testing --zone us-east1-b --project caleb-heads-up-testing
```

It bills about $0.35/hour while running. Stop it when you're done (section 9).

## 2. Make practice submissions, as a contestant (Mac)

A contestant gives us three things: a team name, a **public** GitHub repo
with `agent.py` and `requirements.txt` at the root, and the **full 40-character
commit SHA** they want built.

Start each practice bot from one of the dummy repos. Each is a single
self-contained `agent.py`, so it publishes no challenge files. (A real
contestant repo also holds the bundle's `game.py` and `evaluator.py`. Don't
make a public practice repo out of those before the event.)

```bash
mkdir -p ~/practice-bots && cd ~/practice-bots
git clone -q https://github.com/RW-77/heads-up-dummy-check-fold practice-good
cd practice-good && rm -rf .git && git init -q -b main
# edit agent.py if you like: the strategy is choose_action()
git add -A && git commit -qm "practice bot"
gh repo create RW-77/practice-good --public --source . --push
git rev-parse HEAD        # the commit SHA for the CSV
```

### Broken submissions, and what should happen to each

Make each one the same way (new folder, new repo name), with one change.
The build should **reject** every one of these, with the exit code shown.

| Name | The change | Expected result |
|---|---|---|
| `practice-crash` | add `raise RuntimeError("boom")` near the top of `agent.py` | exit 10, "smoke test failed: the bot did not respond correctly"; the team's log shows the bot's traceback |
| `practice-illegal` | make `choose_action` `return "SHOVE"` | exit 10, smoke test: answered `'SHOVE'`, not a legal action |
| `practice-slow` | add `import time` and `time.sleep(1.5)` at the start of `choose_action` | exit 10, smoke test: took longer than 1 s per decision |
| `practice-no-reqs` | `git rm requirements.txt` | exit 7, `requirements.txt` missing from the repo root |
| `practice-bad-dep` | add `this-package-does-not-exist==1.0` to `requirements.txt` | exit 8, `docker build` failed (pip can't find it) |
| `practice-private` | create it with `--private` instead of `--public` | exit 5, repo can't be downloaded |
| wrong SHA | put a SHA that isn't in that repo in the CSV (e.g. change one character) | exit 6, commit not part of the repo |

These two **pass** the build but misbehave in a match. They show what the
judge does with a bot that breaks mid-game:

| Name | The change | Expected in the tournament |
|---|---|---|
| `practice-late-crash` | in `choose_action`, `if obs["hand_index"] >= 100: raise RuntimeError("late")` | after 5 errors the bot is forfeited: from then on it checks when it's free and folds otherwise, and it loses badly. The judge's log says `FORFEITED` and shows the first traceback |
| `practice-time-hog` | `time.sleep(0.05)` in `choose_action` | it uses up its 8-second time bank for the half, then its moves are played as check-or-fold. The judge's log says `TIME BANK EMPTY (N calls skipped)` |

## 3. Write the CSV and copy it to the VM (Mac)

No header, exactly three columns: `team name,repo url,commit sha`. Lines
starting with `#` are ignored.

```text
Practice Good,https://github.com/RW-77/practice-good,<sha>
Practice Crash,https://github.com/RW-77/practice-crash,<sha>
```

```bash
gcloud compute scp submissions.csv heads-up-testing:~/submissions.csv --zone us-east1-b --project caleb-heads-up-testing
```

(The real CSV comes from the Google Form export. That step isn't covered here.)

## 4. SSH in and get ready (Mac → VM)

```bash
gcloud compute ssh heads-up-testing --zone us-east1-b --project caleb-heads-up-testing -- -A
```

`-A` lets the VM use your GitHub key, which `git pull` needs because the repo
is private.

**VM**: use `tmux`, so a dropped connection doesn't kill a long build or run
(reconnect and type `tmux attach`). Then load the settings and update the code:

```bash
tmux new -s poker            # or: tmux attach -t poker
cd ~/heads-up && git pull
set -a; source ~/heads-up.env; set +a
```

If the pull changed the judge (`evaluation/judge/` or `participant-bundle/`),
run `evaluation/vm/setup_vm.sh` again. It's safe to re-run: it rebuilds and
pushes the judge, updates `JUDGE_IMAGE`, and never touches the database tables.

## 5. Build the submissions (VM)

```bash
cd ~/heads-up/build-pipeline
python build_submissions.py build ~/submissions.csv --dry-run    # check the CSV only; builds nothing
python build_submissions.py build ~/submissions.csv
```

**What you'll see.** One line per team as each one finishes. Several teams
build at once (8 by default), so the order varies:

```text
building 3 team(s), 8 at a time; logs in build-logs/2026-11-07_040508/
[1/3] BUILT   Practice Good  built, tested and pushed
[2/3] FAILED  Practice Crash  smoke test failed: the server did not answer GET / within 15 s ...
[3/3] FAILED  Practice No Reqs  requirements.txt is missing from the repo root ...
```

Then a summary table with every team's status, size, time and reason. Only
`BUILT` teams go into the `agents` table. A failed build never touches the
database, and if it was a rebuild, the team's last working image is kept.

**Each team's full output** (clone, `docker build`, size, every smoke-test
check, push) is in `build-logs/<time>/<team-slug>.log`. To watch a team live,
open a second tmux window (`Ctrl-b c`) and run:

```bash
tail -f ~/heads-up/build-pipeline/build-logs/*/practice-good.log
```

**To debug a single team** with everything streamed to your screen, run the
per-team script directly. `NO_PUSH=1` builds and tests without pushing, and
this script never writes to the database:

```bash
NO_PUSH=1 ./build_agent.sh "Practice Crash" https://github.com/RW-77/practice-crash <sha>
echo "exit code: $?"
```

Rebuild rules:
- A team whose current row already has the submitted commit is **skipped**.
- `--only "Team Name" --force` rebuilds one team anyway.
- A new commit SHA in the CSV replaces the team's row once it builds successfully.

Every exit code is listed at the top of `build_agent.sh` (1–11).

## 6. Choose who plays (VM)

`plan` makes a match for every pair of **active** teams. To see them:

```bash
python build_submissions.py list
```

To bench a team without deleting it (e.g. the four dummies, when you only
want your practice bots to play), and to bring one back:

```bash
psql "$DATABASE_URL" -c "UPDATE agents SET is_active = FALSE WHERE team_slug LIKE 'pipeline-test-%'"
psql "$DATABASE_URL" -c "UPDATE agents SET is_active = TRUE  WHERE team_slug = 'pipeline-test-random'"
```

`python build_submissions.py remove "Team Name"` deletes a team's row, but
only if it has never played a match.

## 7. Isolation test (VM; after setup, or any infra change)

```bash
cd ~/heads-up
export CRICTL_CREDS="oauth2accesstoken:$(gcloud auth print-access-token)"
python evaluation/isolation/run_k8s.py
```

It starts one match's pods (two bots from the first active team's image, plus
a judge) and probes from inside each. You should see 38 `PASS` lines, then
`ALL ISOLATION CHECKS PASSED`.

`CRICTL_CREDS` is a one-hour token that lets the node download images from
the registry. k3s itself has no registry password, on purpose. If a later
command says `403 Forbidden`, export it again.

## 8. Run a tournament (VM)

```bash
cd ~/heads-up
S="python evaluation/scheduler/scheduler.py"
export CRICTL_CREDS="oauth2accesstoken:$(gcloud auth print-access-token)"

$S plan practice-1                 # one match per pair of active teams; --deals 1000 is the default
$S prepull practice-1              # download every image onto the node
$S run practice-1 --parallel 2     # 2 halves at a time (each uses 3 cores)
$S status practice-1               # progress, failed halves, standings
```

Use a new run name each time (`practice-2`, ...). Running `plan` again with
the same name only adds matches for newly active pairs. `run` can be stopped
with `Ctrl-C` and started again: it continues where it left off.

**What you'll see** during `run`:

```text
[04:07:43] half 9 (practice-good vs practice-late-crash, half 1): started try 1
[04:07:49] half 9 (practice-good vs practice-late-crash, half 1): done
[04:07:49] match 5: RESULT: AGENT1_WIN
[04:07:59] run 'practice-1' finished
```

At the end it prints the standings: wins, chops, losses, points (win 1,
chop 0.5) and average big blinds per deal.

**To watch the pods** being created and deleted, in a second tmux window:

```bash
kubectl -n heads-up get pods -w
```

**Where the details are:**
- **Each pod's output:** `~/scheduler-logs/<run>/half-<id>-try<n>-judge.log`,
  plus `-bot1.log` and `-bot2.log`. The judge's log has a line per bot with
  its thinking time, calls and errors, flagged `FORFEITED` or
  `TIME BANK EMPTY` when that happened. A bot's log has its own prints and
  crash tracebacks.
- **Match results** with their confidence intervals:

  ```bash
  psql "$DATABASE_URL" -c "SELECT match_id, verdict, round(mean_bb::numeric,2) AS mean_bb, round(ci_low::numeric,2) AS lo, round(ci_high::numeric,2) AS hi, reason FROM matches ORDER BY match_id"
  ```
- **Every hand** of a half, as JSON:

  ```bash
  psql "$DATABASE_URL" -c "SELECT half_id, jsonb_array_length(hands) AS hands FROM half_logs"
  psql "$DATABASE_URL" -Atc "SELECT jsonb_pretty(hands->0) FROM half_logs WHERE half_id = 1"
  ```

A half whose pods fail (a crash, or a judge error) is retried up to 3 times,
then marked failed. `status` lists failed halves and the reason for each.

## 9. Clean up (Mac)

```bash
gcloud compute instances stop heads-up-testing --zone us-east1-b --project caleb-heads-up-testing
```

While it's stopped, you only pay for its disk and the stored images (a few
dollars a month). Practice repos can be deleted with
`gh repo delete RW-77/<name> --yes` (this needs the `delete_repo` scope:
`gh auth refresh -s delete_repo`). When testing is over for good, delete the
whole project:

```bash
gcloud projects delete caleb-heads-up-testing
```
