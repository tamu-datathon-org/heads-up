-- =============================================================================
-- schema.sql - the whole Poker Bot Tournament database, created fresh.
--
-- WARNING: this DELETES every existing tournament table and all its data,
-- then creates empty tables. Run it once before the tournament, or whenever
-- you want a clean start:
--
--     psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f schema.sql
--
-- Everything runs in one transaction: if any statement fails, nothing changes.
--
-- The tables, in the order the tournament uses them:
--
--   agents           one row per team: the bot image that will play
--                    (written by build_submissions.py after a successful build)
--   tournament_runs  one row per tournament run (a full round robin)
--   matches          one row per pairing of two agents in a run
--   half_results     two rows per match: half 1 and half 2, each played in
--                    its own Kubernetes pod and reported by the internal judge
--   half_logs        every hand of a half (cards, actions, nets), for replays;
--                    kept apart from half_results so that table stays small
--   standings        a VIEW (a saved query, not a table): the leaderboard
-- =============================================================================

BEGIN;

-- Hide "table does not exist, skipping" notices on the first run.
SET LOCAL client_min_messages = warning;

-- -----------------------------------------------------------------------------
-- 0. Remove the old schema (children first, so foreign keys don't complain)
-- -----------------------------------------------------------------------------
DROP VIEW  IF EXISTS standings;
DROP TABLE IF EXISTS half_logs       CASCADE;
DROP TABLE IF EXISTS half_results    CASCADE;
DROP TABLE IF EXISTS matches         CASCADE;
DROP TABLE IF EXISTS tournament_runs CASCADE;
DROP TABLE IF EXISTS agents          CASCADE;

-- -----------------------------------------------------------------------------
-- 1. agents: the current, working bot image for each team
-- -----------------------------------------------------------------------------
-- Exactly ONE row per team (team_slug is UNIQUE). A rebuild REPLACES the row
-- instead of adding another one ("upsert"), so there are never duplicates.
-- A row is only written after the build, smoke test and push all succeed,
-- so every row points at an image that is known to work.
CREATE TABLE agents (
    agent_id      BIGSERIAL   PRIMARY KEY,           -- stable ID; matches point at this
    team_slug     TEXT        NOT NULL UNIQUE        -- "Ace's High!" -> "ace-s-high"
                  CHECK (team_slug ~ '^[a-z0-9]+(-[a-z0-9]+)*$'),
    team_name     TEXT        NOT NULL,              -- as typed in the form
    repo_url      TEXT        NOT NULL,              -- https://github.com/<owner>/<repo>
    commit_sha    TEXT        NOT NULL               -- the exact commit that was built
                  CHECK (commit_sha ~ '^[0-9a-f]{40}$'),
    image_ref     TEXT        NOT NULL,              -- registry/.../team:commit (human-readable tag)
    image_digest  TEXT        NOT NULL               -- registry/.../team@sha256:... (what pods pull)
                  CHECK (image_digest ~ '@sha256:[0-9a-f]{64}$'),
    added_bytes   BIGINT      CHECK (added_bytes >= 0),  -- size added on top of the base image
    is_active     BOOLEAN     NOT NULL DEFAULT TRUE, -- set FALSE to bench a team without deleting it
    built_at      TIMESTAMPTZ NOT NULL DEFAULT now() -- when this image was built
);

COMMENT ON TABLE agents IS
    'One row per team: its current working bot image. Written by build_submissions.py.';
COMMENT ON COLUMN agents.image_digest IS
    'Pods must pull by digest, so a rebuilt tag can never change a scheduled match.';

-- -----------------------------------------------------------------------------
-- 2. tournament_runs: one full round robin
-- -----------------------------------------------------------------------------
-- Keeping runs separate lets you do a practice run and the real run without
-- mixing their results.
CREATE TABLE tournament_runs (
    run_id      BIGSERIAL   PRIMARY KEY,
    name        TEXT        NOT NULL UNIQUE,          -- e.g. 'practice-1', 'final'
    num_deals   INTEGER     NOT NULL DEFAULT 1000 CHECK (num_deals > 0),  -- deals per half
    status      TEXT        NOT NULL DEFAULT 'pending'
                CHECK (status IN ('pending', 'running', 'done', 'cancelled')),
    notes       TEXT,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at TIMESTAMPTZ
);

-- -----------------------------------------------------------------------------
-- 3. matches: one pairing of two agents inside a run
-- -----------------------------------------------------------------------------
-- The scheduler creates these rows (and their two half_results rows), then
-- launches one pod per half. After both halves are 'done', the combine step
-- (judge_engine.combine_halves) fills in the verdict columns.
CREATE TABLE matches (
    match_id       BIGSERIAL   PRIMARY KEY,
    run_id         BIGINT      NOT NULL REFERENCES tournament_runs (run_id) ON DELETE CASCADE,

    -- ON DELETE RESTRICT: an agent that has played can't be deleted by
    -- accident (that would erase its results). Re-run schema.sql to start over.
    agent1_id      BIGINT      NOT NULL REFERENCES agents (agent_id) ON DELETE RESTRICT,
    agent2_id      BIGINT      NOT NULL REFERENCES agents (agent_id) ON DELETE RESTRICT,

    -- The exact images (by digest) chosen when the match was scheduled.
    -- Copied here so a later rebuild of a team can't change this match.
    agent1_image   TEXT        NOT NULL CHECK (agent1_image ~ '@sha256:[0-9a-f]{64}$'),
    agent2_image   TEXT        NOT NULL CHECK (agent2_image ~ '@sha256:[0-9a-f]{64}$'),

    -- SECRET: both half pods get this seed so they deal the same cards.
    -- Never show it to bots or participants before the run is over.
    match_seed     TEXT        NOT NULL,
    num_deals      INTEGER     NOT NULL CHECK (num_deals > 0),

    status         TEXT        NOT NULL DEFAULT 'pending'
                   CHECK (status IN ('pending', 'running', 'done', 'failed')),

    -- Filled in when both halves are combined (copied from MatchResult).
    verdict        TEXT        CHECK (verdict IN ('AGENT1_WIN', 'AGENT2_WIN', 'CHOP')),
    points_agent1  NUMERIC(2,1) CHECK (points_agent1 IN (0, 0.5, 1)),
    points_agent2  NUMERIC(2,1) CHECK (points_agent2 IN (0, 0.5, 1)),
    mean_bb        DOUBLE PRECISION,   -- agent1's average result, big blinds per deal
    std_bb         DOUBLE PRECISION,
    stderr_bb      DOUBLE PRECISION,
    ci_low         DOUBLE PRECISION,   -- 95% confidence interval on mean_bb
    ci_high        DOUBLE PRECISION,
    reason         TEXT,               -- e.g. 'interval [+0.120, +0.410] is entirely above 0'
    result         JSONB,              -- MatchResult.to_dict(include_logs=False)

    created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at    TIMESTAMPTZ,

    CONSTRAINT no_self_match       CHECK (agent1_id <> agent2_id),                     -- a bot never plays itself
    CONSTRAINT done_needs_verdict  CHECK (status <> 'done' OR verdict IS NOT NULL),    -- a finished match has a verdict
    CONSTRAINT points_add_up_to_1  CHECK (verdict IS NULL OR points_agent1 + points_agent2 = 1)
);

-- Round robin: each PAIR of agents meets once per run, whichever one is
-- listed as agent1. (LEAST/GREATEST put the pair in a fixed order.)
CREATE UNIQUE INDEX matches_one_per_pair
    ON matches (run_id, LEAST(agent1_id, agent2_id), GREATEST(agent1_id, agent2_id));

CREATE INDEX matches_by_status ON matches (run_id, status);

-- -----------------------------------------------------------------------------
-- 4. half_results: the two halves of each match
-- -----------------------------------------------------------------------------
-- Each half is played in its own pod (so a bot can't remember half 1's cards
-- in half 2). The internal judge in that pod writes HalfResult.to_dict()
-- into `result` and sets status = 'done'.
CREATE TABLE half_results (
    half_id       BIGSERIAL   PRIMARY KEY,
    match_id      BIGINT      NOT NULL REFERENCES matches (match_id) ON DELETE CASCADE,
    half          SMALLINT    NOT NULL CHECK (half IN (1, 2)),  -- 1: agent1 in seat 0; 2: seats swapped

    status        TEXT        NOT NULL DEFAULT 'pending'
                  CHECK (status IN ('pending', 'running', 'done', 'failed')),
    k8s_job_name  TEXT,                           -- the Job that played (or is playing) this half
    attempts      INTEGER     NOT NULL DEFAULT 0, -- how many times a pod was launched for it

    agent1_chips  INTEGER,    -- agent1's total chips won (+) or lost (-) this half
    agent2_chips  INTEGER,    -- always -agent1_chips
    result        JSONB,      -- HalfResult.to_dict(include_logs=False); feed to HalfResult.from_dict()
    error         TEXT,       -- why the half failed, if it did (pod crash, judge error, ...)

    started_at    TIMESTAMPTZ,
    finished_at   TIMESTAMPTZ,

    CONSTRAINT one_row_per_half     UNIQUE (match_id, half),
    CONSTRAINT done_needs_result    CHECK (status <> 'done' OR result IS NOT NULL),     -- a finished half has its result
    CONSTRAINT chips_are_zero_sum   CHECK (agent1_chips IS NULL OR agent2_chips IS NULL OR agent1_chips + agent2_chips = 0)
);

-- The scheduler repeatedly asks "which halves still need a pod?". This small
-- index only covers unfinished halves, so that question stays fast.
CREATE INDEX half_results_unfinished
    ON half_results (status, match_id)
    WHERE status IN ('pending', 'running', 'failed');

-- -----------------------------------------------------------------------------
-- 4b. half_logs: every hand of a half, for replaying and debugging
-- -----------------------------------------------------------------------------
-- The judge writes HalfResult.logs here (about 1 MB of JSON per half, which
-- Postgres compresses). One row per half, replaced if the half is replayed.
CREATE TABLE half_logs (
    half_id  BIGINT PRIMARY KEY REFERENCES half_results (half_id) ON DELETE CASCADE,
    hands    JSONB  NOT NULL   -- list of judge_engine._hand_log() records
);

-- -----------------------------------------------------------------------------
-- 5. standings: the leaderboard (a view, so it is always up to date)
-- -----------------------------------------------------------------------------
-- Every finished match appears twice below: once from agent1's side and once
-- from agent2's side (agent2's bb/deal is the negative of agent1's). Then we
-- add up each agent's results within each run.
--
--     SELECT * FROM standings WHERE run_name = 'final';
CREATE VIEW standings AS
WITH sides AS (
    SELECT run_id, agent1_id AS agent_id, points_agent1 AS points, mean_bb AS bb_per_deal,
           verdict = 'AGENT1_WIN' AS won, verdict = 'AGENT2_WIN' AS lost, verdict = 'CHOP' AS chopped
    FROM matches WHERE status = 'done'
    UNION ALL
    SELECT run_id, agent2_id, points_agent2, -mean_bb,
           verdict = 'AGENT2_WIN', verdict = 'AGENT1_WIN', verdict = 'CHOP'
    FROM matches WHERE status = 'done'
)
SELECT r.run_id,
       r.name                                  AS run_name,
       a.team_slug,
       a.team_name,
       COUNT(*)                                AS matches_played,
       SUM(s.won::int)                         AS wins,
       SUM(s.chopped::int)                     AS chops,
       SUM(s.lost::int)                        AS losses,
       SUM(s.points)                           AS points,
       ROUND(AVG(s.bb_per_deal)::numeric, 3)   AS avg_bb_per_deal  -- tie-breaker
FROM sides s
JOIN agents a          ON a.agent_id = s.agent_id
JOIN tournament_runs r ON r.run_id   = s.run_id
GROUP BY r.run_id, r.name, a.team_slug, a.team_name
ORDER BY r.run_id, points DESC, avg_bb_per_deal DESC;

COMMIT;
