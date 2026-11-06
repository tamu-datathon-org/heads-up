-- judge_role.sql - the database login that judge pods use.
--
-- Judge pods run next to untrusted bots, so their login can do as little as
-- possible: read the one match setting it needs (seed, deals) and write its
-- own half's result. It cannot read or change agents, verdicts or standings.
--
-- Run after schema.sql, as the database owner, with the password as a variable:
--     psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -v judge_password="'...'" -f judge_role.sql
-- (schema.sql recreates the tables, which drops these grants: run this again after it.)

DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'judge') THEN
        CREATE ROLE judge LOGIN;
    END IF;
END
$$;
ALTER ROLE judge WITH LOGIN PASSWORD :judge_password;

GRANT SELECT (match_id, match_seed, num_deals) ON matches TO judge;
GRANT SELECT (half_id, match_id, half, status) ON half_results TO judge;
GRANT UPDATE (status, agent1_chips, agent2_chips, result, error, started_at, finished_at)
    ON half_results TO judge;
GRANT SELECT, INSERT, UPDATE ON half_logs TO judge;
