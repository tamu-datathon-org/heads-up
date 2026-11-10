-- =============================================================================
-- migrate_swiss.sql - adds Swiss-system tournaments to an EXISTING database.
--
-- Unlike schema.sql, this file never drops or empties anything: it only ADDS
-- columns, tables, an index and a view. Run it once on a database that was
-- created with the older schema.sql (running it again is harmless):
--
--     pg_dump "$DATABASE_URL" > backup_before_swiss.sql      # backup first
--     psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -f migrate_swiss.sql
--
-- A fresh database made with the current schema.sql already has all of this.
-- Everything runs in one transaction: if any statement fails, nothing changes.
--
-- How a Swiss run is stored
-- -------------------------
--   tournament_runs.swiss_rounds   how many Swiss rounds the run has
--                                  (NULL = a normal round-robin run)
--   swiss_entrants                 the field, frozen when round 1 is made
--   matches.swiss_round            which round a match belongs to
--   swiss_byes                     who sat out each round (worth 1 point)
--   swiss_standings                a VIEW: the Swiss table (points incl. byes)
-- =============================================================================

BEGIN;

-- Hide "already exists, skipping" notices when this is run a second time.
SET LOCAL client_min_messages = warning;

-- -----------------------------------------------------------------------------
-- 1. Mark a run as Swiss, and remember its number of rounds
-- -----------------------------------------------------------------------------
ALTER TABLE tournament_runs
    ADD COLUMN IF NOT EXISTS swiss_rounds INTEGER CHECK (swiss_rounds >= 1);

COMMENT ON COLUMN tournament_runs.swiss_rounds IS
    'Number of Swiss rounds; NULL for a normal round-robin run.';

-- -----------------------------------------------------------------------------
-- 2. Which Swiss round each match belongs to
-- -----------------------------------------------------------------------------
ALTER TABLE matches
    ADD COLUMN IF NOT EXISTS swiss_round INTEGER CHECK (swiss_round >= 1);

COMMENT ON COLUMN matches.swiss_round IS
    'Swiss round of this match (1, 2, ...); NULL for round-robin matches.';

-- "Is every match of round N decided?" is asked often, so index it.
CREATE INDEX IF NOT EXISTS matches_by_swiss_round
    ON matches (run_id, swiss_round) WHERE swiss_round IS NOT NULL;

-- -----------------------------------------------------------------------------
-- 3. swiss_entrants: the field, frozen when round 1 is created
-- -----------------------------------------------------------------------------
-- Later rounds pair only these agents, even if agents.is_active changes. The
-- image is frozen too, so a team that rebuilds mid-Swiss keeps playing the
-- same bot in every round.
CREATE TABLE IF NOT EXISTS swiss_entrants (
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
-- 4. swiss_byes: who sat out which round
-- -----------------------------------------------------------------------------
-- With an odd number of entrants, one agent sits out each round and gets
-- 1 point. The constraints enforce the rules in the database itself:
--   PRIMARY KEY (run_id, round)  -> at most one bye per round
--   UNIQUE (run_id, agent_id)    -> no agent ever gets two byes
--   foreign key to swiss_entrants -> only an entrant can get a bye
CREATE TABLE IF NOT EXISTS swiss_byes (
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
-- 5. swiss_standings: the Swiss table (a view, so it is always up to date)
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
CREATE OR REPLACE VIEW swiss_standings AS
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
