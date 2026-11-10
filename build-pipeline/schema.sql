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
--   standings        a VIEW (a saved query, not a table): the leaderboard
--
-- Swiss-system runs (scheduler.py swiss) also use:
--   swiss_entrants   the field of a Swiss run, frozen when round 1 is made
--   swiss_byes       who sat out each Swiss round (worth 1 point)
--   swiss_standings  a VIEW: the Swiss table (points including byes)
-- (An existing database gets these from migrate_swiss.sql instead.)
-- =============================================================================

BEGIN;

-- Hide "table does not exist, skipping" notices on the first run.
SET LOCAL client_min_messages = warning;

-- -----------------------------------------------------------------------------
-- 0. Remove the old schema (children first, so foreign keys don't complain)
-- -----------------------------------------------------------------------------
DROP VIEW  IF EXISTS swiss_standings;
DROP VIEW  IF EXISTS standings;
DROP TABLE IF EXISTS swiss_byes      CASCADE;
DROP TABLE IF EXISTS swiss_entrants  CASCADE;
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
    -- Number of Swiss rounds; NULL for a normal round-robin run.
    swiss_rounds INTEGER    CHECK (swiss_rounds >= 1),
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

    -- Set when status = 'failed': the agent that forfeited a half and so lost
    -- the match ('both' = both lost, 0 points each). Written by judge-core.py.
    forfeited_agent TEXT               CHECK (forfeited_agent IN ('agent1', 'agent2', 'both')),

    -- Swiss round of this match (1, 2, ...); NULL for round-robin matches.
    swiss_round    INTEGER     CHECK (swiss_round >= 1),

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

COMMENT ON COLUMN tournament_runs.swiss_rounds IS
    'Number of Swiss rounds; NULL for a normal round-robin run.';
COMMENT ON COLUMN matches.swiss_round IS
    'Swiss round of this match (1, 2, ...); NULL for round-robin matches.';

-- "Is every match of Swiss round N decided?" is asked often, so index it.
CREATE INDEX matches_by_swiss_round
    ON matches (run_id, swiss_round) WHERE swiss_round IS NOT NULL;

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
    -- Which bot forfeited this half ('both' = both did). NULL on a 'failed'
    -- half means nobody's bot was to blame (pod/judge/DB trouble): the
    -- scheduler retries those halves.
    failed_agent  TEXT        CHECK (failed_agent IN ('agent1', 'agent2', 'both')),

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
-- 5. standings: the leaderboard (a view, so it is always up to date)
-- -----------------------------------------------------------------------------
-- Every finished match appears twice below: once from agent1's side and once
-- from agent2's side (agent2's bb/deal is the negative of agent1's). Then we
-- add up each agent's results within each run.
--
-- "Finished" includes matches decided by a forfeit (status 'failed'): the
-- forfeiting agent has 0 points and its opponent 1. Win/chop/loss are read
-- from the points, so a double forfeit (0 and 0) is a loss for both. Forfeits
-- have no bb/deal (NULL), which AVG skips.
--
--     SELECT * FROM standings WHERE run_name = 'final';
CREATE VIEW standings AS
WITH sides AS (
    SELECT run_id, agent1_id AS agent_id, points_agent1 AS points, mean_bb AS bb_per_deal
    FROM matches WHERE status IN ('done', 'failed') AND points_agent1 IS NOT NULL
    UNION ALL
    SELECT run_id, agent2_id, points_agent2, -mean_bb
    FROM matches WHERE status IN ('done', 'failed') AND points_agent2 IS NOT NULL
)
SELECT r.run_id,
       r.name                                  AS run_name,
       a.team_slug,
       a.team_name,
       COUNT(*)                                AS matches_played,
       SUM((s.points = 1)::int)                AS wins,
       SUM((s.points = 0.5)::int)              AS chops,
       SUM((s.points = 0)::int)                AS losses,
       SUM(s.points)                           AS points,
       ROUND(AVG(s.bb_per_deal)::numeric, 3)   AS avg_bb_per_deal  -- tie-breaker
FROM sides s
JOIN agents a          ON a.agent_id = s.agent_id
JOIN tournament_runs r ON r.run_id   = s.run_id
GROUP BY r.run_id, r.name, a.team_slug, a.team_name
ORDER BY r.run_id, points DESC, avg_bb_per_deal DESC NULLS LAST;

-- Sections 6-8 are kept identical to migrate_swiss.sql (sections 3-5).

-- -----------------------------------------------------------------------------
-- 6. swiss_entrants: the field, frozen when round 1 is created
-- -----------------------------------------------------------------------------
-- Later rounds pair only these agents, even if agents.is_active changes. The
-- image is frozen too, so a team that rebuilds mid-Swiss keeps playing the
-- same bot in every round.
CREATE TABLE swiss_entrants (
    run_id         BIGINT  NOT NULL REFERENCES tournament_runs (run_id) ON DELETE CASCADE,
    agent_id       BIGINT  NOT NULL REFERENCES agents (agent_id) ON DELETE RESTRICT,
    image_digest   TEXT    NOT NULL CHECK (image_digest ~ '@sha256:[0-9a-f]{64}$'),
    -- A random number drawn ONCE after the last round. It only matters when
    -- two agents are tied on points AND average bb per deal; saving it means
    -- the final ranking (and so the top-8 cut) never changes when re-printed.
    final_tiebreak DOUBLE PRECISION,
    PRIMARY KEY (run_id, agent_id)
);

COMMENT ON TABLE swiss_entrants IS
    'The frozen field of a Swiss run (agents and their images at round 1).';

-- -----------------------------------------------------------------------------
-- 7. swiss_byes: who sat out which round
-- -----------------------------------------------------------------------------
-- With an odd number of entrants, one agent sits out each round and gets
-- 1 point. The constraints enforce the rules in the database itself:
--   PRIMARY KEY (run_id, round)  -> at most one bye per round
--   UNIQUE (run_id, agent_id)    -> no agent ever gets two byes
--   foreign key to swiss_entrants -> only an entrant can get a bye
CREATE TABLE swiss_byes (
    run_id     BIGINT      NOT NULL,
    round      INTEGER     NOT NULL CHECK (round >= 1),
    agent_id   BIGINT      NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, round),
    UNIQUE (run_id, agent_id),
    FOREIGN KEY (run_id, agent_id)
        REFERENCES swiss_entrants (run_id, agent_id) ON DELETE CASCADE
);

COMMENT ON TABLE swiss_byes IS
    'One row per Swiss round with an odd field: the agent that sat out (1 point).';

-- -----------------------------------------------------------------------------
-- 8. swiss_standings: the Swiss table (a view, so it is always up to date)
-- -----------------------------------------------------------------------------
-- One row per entrant of each Swiss run, even before it has played.
--
-- A match counts once it is DECIDED: 'done', or 'failed' WITH a
-- forfeited_agent (decided by forfeit). A 'failed' match without one is not
-- decided yet (the scheduler retries it), so it doesn't count.
--
--   points          = match points (win 1, chop 0.5, loss 0) + 1 per bye
--   avg_bb_per_deal = average of the agent's bb/deal over PLAYED matches.
--                     Forfeit matches have no bb/deal (NULL) and AVG skips
--                     them; byes aren't matches. NULL = nothing played yet
--                     (the scheduler ranks that as 0). Not rounded, so the
--                     ranking uses the exact value.
--   forfeits        = matches this agent lost by forfeiting (these are also
--                     counted in losses)
--
--     SELECT * FROM swiss_standings WHERE run_name = 'swiss-final';
CREATE VIEW swiss_standings AS
WITH decided AS (
    SELECT * FROM matches
    WHERE swiss_round IS NOT NULL
      AND (status = 'done' OR (status = 'failed' AND forfeited_agent IS NOT NULL))
),
sides AS (   -- every decided match twice: once from each agent's side
    SELECT run_id, agent1_id AS agent_id, points_agent1 AS points, mean_bb AS bb_per_deal,
           forfeited_agent IN ('agent1', 'both') AS forfeited
    FROM decided
    UNION ALL
    SELECT run_id, agent2_id, points_agent2, -mean_bb,
           forfeited_agent IN ('agent2', 'both')
    FROM decided
),
match_totals AS (
    SELECT run_id, agent_id,
           COUNT(*)                                 AS matches_played,
           SUM((points = 1)::int)                   AS wins,
           SUM((points = 0.5)::int)                 AS chops,
           SUM((points = 0)::int)                   AS losses,
           SUM(COALESCE(forfeited, FALSE)::int)     AS forfeits,
           SUM(points)                              AS match_points,
           AVG(bb_per_deal)                         AS avg_bb_per_deal
    FROM sides
    GROUP BY run_id, agent_id
),
bye_totals AS (
    SELECT run_id, agent_id, COUNT(*) AS byes
    FROM swiss_byes
    GROUP BY run_id, agent_id
)
SELECT e.run_id,
       r.name                                             AS run_name,
       e.agent_id,
       a.team_slug,
       a.team_name,
       COALESCE(mt.matches_played, 0)                     AS matches_played,
       COALESCE(mt.wins, 0)                               AS wins,
       COALESCE(mt.chops, 0)                              AS chops,
       COALESCE(mt.losses, 0)                             AS losses,
       COALESCE(mt.forfeits, 0)                           AS forfeits,
       COALESCE(bt.byes, 0)                               AS byes,
       COALESCE(mt.match_points, 0) + COALESCE(bt.byes, 0) AS points,
       mt.avg_bb_per_deal,
       e.final_tiebreak
FROM swiss_entrants e
JOIN agents a            ON a.agent_id = e.agent_id
JOIN tournament_runs r   ON r.run_id   = e.run_id
LEFT JOIN match_totals mt ON mt.run_id = e.run_id AND mt.agent_id = e.agent_id
LEFT JOIN bye_totals bt   ON bt.run_id = e.run_id AND bt.agent_id = e.agent_id
ORDER BY e.run_id, points DESC, COALESCE(mt.avg_bb_per_deal, 0) DESC, e.final_tiebreak NULLS LAST;

COMMIT;
