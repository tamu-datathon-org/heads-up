# Heads-up poker bot tournament: complete data export

Everything recorded during the tournament on 2026-11-08, exported from the
tournament database and the match pods. Made for building a visualizer.

- 65 bots (verified submissions that built and passed the smoke test)
- 3 tournament runs, 2,364 matches, 4,728 halves, 4.7 million deals
- No forfeits and no failed matches in any run

Regenerate the data files with `eval-infra/export_tournament_data.py`.

## The three runs

| run | format | matches | what it is |
|---|---|---|---|
| `swiss-final` | Swiss, 8 rounds | 256 | All 65 bots. Each round pairs bots with similar scores; one bye per round (65 is odd). |
| `swiss-final-top8` | round robin | 28 | The top 8 of the Swiss play each other once. |
| `round-robin` | round robin | 2,080 | All 65 bots play each other once. The most reliable ranking. |

## How a match works (needed to read the numbers)

- A **match** is two **halves** played on the **same cards** (same `match_seed`)
  with the seats swapped. This "duplicate" format cancels most card luck.
- Each half has 1,000 **deals** (1 deal = 1 hand), so a match is 2,000 hands.
- Big blind = 2 chips. Stacks reset to 80 chips (40 big blinds) every hand.
- **bb/deal** (`mean_bb`) = agent1's chips over both halves / 2 / 1,000.
  Positive means agent1 won chips.
- **Verdict**: a 95% confidence interval (`ci_low`..`ci_high`) is put around
  `mean_bb`. Entirely above 0: `AGENT1_WIN`. Entirely below 0: `AGENT2_WIN`.
  Otherwise `CHOP` (not enough evidence either way).
- **Points**: win 1, chop 0.5, loss 0. A Swiss bye is worth 1 point.
- **Ranking**: points, then average bb/deal. In the Swiss an exact tie after
  that is settled by a saved random draw (`final_tiebreak`, smaller ranks higher).
- **Time bank**: 8 s of thinking per bot per half. A bot that runs out is not
  disqualified; it just checks or folds for the rest of the half
  (`timed_out`, `skipped_calls` in `halves.csv`).
- **Forfeit**: 5 errors in a half, or not starting, loses the match (none happened).

## Files

### `tournament.json`
Everything except the per-deal chips, in one file: `rules`, `runs`, `agents`,
`matches` (same fields as `matches.csv` plus bot names and half durations),
`standings` (one list per run) and `swiss` (`entrants`, `byes`).
The easiest place for a visualizer to start.

### `csv/agents.csv`: one row per bot
`agent_id` (used everywhere else), `team_slug` (short id), `team_name`,
`repo_url`, `commit_sha` (exact commit built), `image_digest` (the Docker image
that played), `added_bytes` (image size on top of the base), `is_active`, `built_at`.

### `csv/runs.csv`: one row per run
`run_id`, `name`, `format` (`swiss` / `round_robin`), `swiss_rounds`,
`num_deals` (per half), `status`, `notes`, `created_at`, `finished_at`, `matches`.

### `csv/matches.csv`: one row per match
| column | meaning |
|---|---|
| `match_id`, `run_name` | ids |
| `swiss_round` | round 1-8 for Swiss matches, empty otherwise |
| `agent1_*`, `agent2_*` | the two bots (`_id`, `_slug`, `_team`, `_image`) |
| `status` | `done` for every match |
| `verdict` | `AGENT1_WIN`, `AGENT2_WIN` or `CHOP` |
| `points_agent1`, `points_agent2` | 1 / 0.5 / 0 |
| `mean_bb` | agent1's bb/deal over the match (agent2's is the negative) |
| `std_bb`, `stderr_bb` | spread of the per-deal results, and its standard error |
| `ci_low`, `ci_high` | the 95% interval used for the verdict |
| `reason` | the verdict in words |
| `num_deals` | deals per half (1000) |
| `match_seed` | the seed that dealt the cards (secret during play; the tournament is over) |
| `half1_agent1_chips`, `half2_agent1_chips` | agent1's chip total in each half |
| `created_at`, `finished_at` | timestamps (UTC) |

### `csv/halves.csv`: one row per half
`match_id`, `run_name`, `half` (1 or 2), `status`, `attempts` (pod launches),
`k8s_job_name` (matches the pod log file names), `agent1_seat` (0 or 1),
`agent1_chips`, `agent2_chips`, `elapsed_seconds`, `started_at`, `finished_at`,
`agent1_bot_name`, `agent2_bot_name` (name the bot reported itself), and for
each bot: `calls` (requests the judge made), `errors`, `forfeited`,
`timed_out` (ran out of time bank), `time_seconds` (thinking time used of 8),
`wall_seconds`, `skipped_calls` (actions auto-played after the time bank ran out).

### `csv/standings_<run>.csv`
Final table of each run, in rank order. Swiss: `rank`, `points` (byes
included), `avg_bb_per_deal`, `matches_played`, `wins`, `chops`, `losses`,
`forfeits`, `byes`, `final_tiebreak`. Round robin: the same without the Swiss columns.

### `csv/swiss_entrants.csv`, `csv/swiss_byes.csv`
The frozen Swiss field (with the image each bot played with) and who sat out each round.

### `csv/head_to_head_<run>.csv`
For round-robin runs: a matrix in standings order. The cell in row A,
column B is A's bb/deal against B (positive = A won chips).

### `csv/verified-bots-submissions.csv`
The submission list the bots were built from (team, repo, commit). Four
teams on it failed to build and did not play: 404 Brain Not Found, AlphaZero,
Dead Man's Hand (no `agent.py` in the repo root) and GridWise (no
`requirements.txt`); see `logs/build/`.

### `per_deal/<run>.jsonl`: chips won in every deal
One JSON object per line (one per match):
```json
{"match_id": 285, "run_name": "round-robin", "swiss_round": null,
 "agent1_slug": "twostack", "agent2_slug": "goop", "verdict": "AGENT1_WIN", "mean_bb": 6.7155,
 "half1_agent1_chips_per_deal": [12, -2, 2, ...],   // 1000 numbers
 "half2_agent1_chips_per_deal": [-4, 6, 0, ...]}    // 1000 numbers
```
- Agent2's chips are always the negative of agent1's.
- Deal `d` of half 1 and deal `d` of half 2 used the same cards, so
  `(half1[d] + half2[d]) / 2` is agent1's luck-reduced result for that deal in
  big blinds. A running sum of those gives a "chips over time" line.
- The arrays add up exactly to `half1_agent1_chips` / `half2_agent1_chips` in
  `matches.csv` (checked for all 2,364 matches).

### `logs/`
- `pods/<run>/<job>.judge.log`: the judge's report of each half (chips, thinking time, speed).
  `<job>` is `k8s_job_name` from `halves.csv`, e.g. `r3-m1000-h1-b008ec` = run 3, match 1000, half 1.
- `pods/<run>/<job>.agent1.log`, `.agent2.log`: the last 300 lines each bot printed.
- `scheduler/<run>.console.log`: the scheduler's live output (pairings, progress).
- `build/`: one build log per team plus `summary.csv` (sizes, failures).

## What is NOT available
- **Hand-by-hand actions** (who bet/raised/folded, which cards were shown) were
  not recorded: the judge only stores each deal's chip result. The cards
  themselves can be re-dealt exactly: deal `d` (0-999) of a match is
  `make_deal(match_seed, d)` in `participant-bundle/judge_engine.py` (same in
  both halves). The bots' actions can't be recovered.
- The `swiss-test` dry run and earlier practice builds were deleted before the
  official runs and are not included.
