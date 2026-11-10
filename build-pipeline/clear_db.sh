#!/bin/bash
#
# clear_db.sh
# -----------
# Deletes every row from the tournament database (agents, tournament_runs,
# matches, half_results, and the Swiss tables swiss_entrants and swiss_byes)
# and resets the ID counters back to 1. The tables, indexes and the views
# (standings, swiss_standings) are kept, so nothing needs re-creating.
#
# It does NOT touch Artifact Registry images or Kubernetes jobs.
#
# Usage:
#   ./clear_db.sh        show row counts, ask for confirmation, then clear
#   ./clear_db.sh -y     skip the confirmation prompt
#
# DATABASE_URL comes from the environment, or from build.env next to this
# script if it isn't set.

set -euo pipefail

cd "$(dirname "$0")"

if [[ -z "${DATABASE_URL:-}" && -f build.env ]]; then
    set -a; source build.env; set +a
fi
if [[ -z "${DATABASE_URL:-}" ]]; then
    echo "DATABASE_URL is not set (and not found in build.env)" >&2
    exit 1
fi

psql_q() { psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -X -q "$@"; }

show_counts() {
    psql_q -c "
        SELECT 'agents'          AS table, COUNT(*) AS rows FROM agents
        UNION ALL SELECT 'tournament_runs', COUNT(*) FROM tournament_runs
        UNION ALL SELECT 'matches',         COUNT(*) FROM matches
        UNION ALL SELECT 'half_results',    COUNT(*) FROM half_results
        UNION ALL SELECT 'swiss_entrants',  COUNT(*) FROM swiss_entrants
        UNION ALL SELECT 'swiss_byes',      COUNT(*) FROM swiss_byes;"
}

echo "Database: ${DATABASE_URL%%\?*}" | sed -E 's#://([^:@/]+):[^@]*@#://\1:***@#'
show_counts

if [[ "${1:-}" != "-y" ]]; then
    read -r -p "Delete ALL rows above? Type 'yes' to continue: " answer
    [[ "$answer" == "yes" ]] || { echo "Aborted."; exit 1; }
fi

# Every table is listed: Postgres refuses to empty a table that another
# (non-emptied) table still points at with a foreign key.
psql_q -c "TRUNCATE half_results, matches, swiss_byes, swiss_entrants, tournament_runs, agents RESTART IDENTITY;"

echo "Cleared."
show_counts
