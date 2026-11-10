#!/bin/bash
#
# show_db.sh
# ----------
# Prints every table and view in the tournament database (public schema):
# a row count and all rows for each. Tables are found automatically, so new
# tables show up without editing this script.
#
# Long values (JSONB results, error text, ...) are cut to 60 characters by
# default so the output stays readable; use --full to see them whole.
#
# Build details are hidden: commit SHA, GitHub repo link and Docker image
# addresses (agents.commit_sha / repo_url / image_ref / image_digest and
# matches.agent1_image / agent2_image).
#
# When showing everything, the standings and swiss_standings views are not
# dumped as tables; instead a leaderboard for each tournament run is printed
# at the end (round robin: by wins; Swiss: by points, byes included).
#
# Usage:
#   ./show_db.sh                 all tables and views, long values truncated
#   ./show_db.sh --full          don't truncate anything
#   ./show_db.sh matches agents  only the named tables/views (no leaderboard)
#   ./show_db.sh | less -S       scroll wide tables sideways
#
# DATABASE_URL comes from the environment, or from build.env next to this
# script if it isn't set. Read-only: this script never changes the database.

set -euo pipefail

cd "$(dirname "$0")"

if [[ -z "${DATABASE_URL:-}" && -f build.env ]]; then
    set -a; source build.env; set +a
fi
if [[ -z "${DATABASE_URL:-}" ]]; then
    echo "DATABASE_URL is not set (and not found in build.env)" >&2
    exit 1
fi

max_len=60
tables=()
for arg in "$@"; do
    case "$arg" in
        --full)    max_len=0 ;;
        -h|--help) sed -n '2,27p' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
        -*)        echo "Unknown option: $arg" >&2; exit 1 ;;
        *)         tables+=("$arg") ;;
    esac
done

psql_q() {
    PGOPTIONS="-c default_transaction_read_only=on" \
        psql "$DATABASE_URL" -v ON_ERROR_STOP=1 -X -q "$@"
}

echo "Database: ${DATABASE_URL%%\?*}" | sed -E 's#://([^:@/]+):[^@]*@#://\1:***@#'

# Columns never shown: build/commit details and Docker image addresses.
hidden_cols="'commit_sha','repo_url','image_ref','image_digest','agent1_image','agent2_image'"

# All base tables (in foreign-key-friendly order) then views. The standings
# view is skipped here because the leaderboard at the end replaces it.
show_leaderboard=0
if [[ ${#tables[@]} -eq 0 ]]; then
    show_leaderboard=1
    mapfile -t tables < <(psql_q -At -c "
        SELECT table_name FROM information_schema.tables
        WHERE table_schema = 'public' AND table_name NOT IN ('standings', 'swiss_standings')
        ORDER BY CASE table_type WHEN 'BASE TABLE' THEN 0 ELSE 1 END,
                 CASE table_name WHEN 'agents' THEN 0 WHEN 'tournament_runs' THEN 1
                                 WHEN 'matches' THEN 2 WHEN 'half_results' THEN 3
                                 WHEN 'swiss_entrants' THEN 4 WHEN 'swiss_byes' THEN 5 ELSE 6 END,
                 table_name;")
fi

if [[ ${#tables[@]} -eq 0 && $show_leaderboard -eq 0 ]]; then
    echo "No tables found in the public schema."
    exit 0
fi

for t in "${tables[@]}"; do
    kind=$(psql_q -At -v t="$t" <<< "
        SELECT CASE table_type WHEN 'VIEW' THEN 'view' ELSE 'table' END
        FROM information_schema.tables
        WHERE table_schema = 'public' AND table_name = :'t';")
    if [[ -z "$kind" ]]; then
        echo; echo "!! '$t' is not a table or view in the public schema" >&2
        continue
    fi

    count=$(psql_q -At -c "SELECT COUNT(*) FROM public.\"$t\";")
    echo
    echo "==================================================================="
    echo " $t  ($kind, $count rows)"
    echo "==================================================================="

    if [[ "$count" -eq 0 ]]; then
        echo "(empty)"
        continue
    fi

    # Build the SELECT list: every column, cut to max_len characters when
    # truncating. Rows are ordered by the first column (the ID for tables),
    # except views, which keep their own ORDER BY.
    select_list=$(psql_q -At -v t="$t" -v n="$max_len" <<< "
        SELECT string_agg(
                 CASE WHEN :n::int > 0 THEN
                   format('CASE WHEN length(%1\$I::text) > %2\$s
                                THEN left(%1\$I::text, %2\$s) || ''…''
                                ELSE %1\$I::text END AS %1\$I', column_name, :n::int)
                 ELSE format('%I', column_name) END,
                 ', ' ORDER BY ordinal_position)
        FROM information_schema.columns
        WHERE table_schema = 'public' AND table_name = :'t'
          AND column_name NOT IN ($hidden_cols);")

    order=""
    [[ "$kind" == "table" ]] && order="ORDER BY 1"

    psql_q -P pager=off -P null='∅' -c "SELECT $select_list FROM public.\"$t\" $order;"
done

[[ $show_leaderboard -eq 1 ]] || exit 0

# ---------------------------------------------------------------------------
# Leaderboard: one table per tournament run. Round-robin runs are ranked by
# wins (ties broken by points, then average big blinds per deal), from the
# standings view. Swiss runs are ranked by points (byes count 1 point), then
# average bb per deal, from the swiss_standings view.
# ---------------------------------------------------------------------------
echo
echo "###################################################################"
echo "     LEADERBOARD  (round robin: by wins / Swiss: by points)"
echo "###################################################################"

has_view=$(psql_q -At -c "
    SELECT COUNT(*) FROM information_schema.views
    WHERE table_schema = 'public' AND table_name = 'standings';")
if [[ "$has_view" -eq 0 ]]; then
    echo "(standings view not found; run schema.sql)"
    exit 0
fi

mapfile -t runs < <(psql_q -At -F $'\t' -c "
    SELECT DISTINCT run_id, run_name FROM standings ORDER BY run_id;")

if [[ ${#runs[@]} -eq 0 ]]; then
    echo
    echo "(no finished matches yet)"
    exit 0
fi

for row in "${runs[@]}"; do
    run_id=${row%%$'\t'*}
    run_name=${row#*$'\t'}
    is_swiss=$(psql_q -At -v r="$run_id" <<< "
        SELECT COUNT(*) FROM tournament_runs WHERE run_id = :'r' AND swiss_rounds IS NOT NULL;")
    echo
    if [[ "$is_swiss" -eq 1 ]]; then
        # Swiss: same order as scheduler.py swiss-standings (the saved random
        # draw only breaks exact ties, after the last round).
        echo "Run: $run_name  (run_id $run_id, Swiss)"
        psql_q -P pager=off -P null='-' -v r="$run_id" <<< "
            SELECT RANK() OVER (ORDER BY points DESC, COALESCE(avg_bb_per_deal, 0) DESC) AS rank,
                   team_name                                 AS team,
                   points,
                   wins,
                   chops,
                   losses,
                   forfeits,
                   byes,
                   ROUND(avg_bb_per_deal::numeric, 3)        AS \"bb/deal\"
            FROM swiss_standings
            WHERE run_id = :'r'
            ORDER BY points DESC, COALESCE(avg_bb_per_deal, 0) DESC,
                     final_tiebreak NULLS LAST, team_name;"
        continue
    fi
    echo "Run: $run_name  (run_id $run_id)"
    psql_q -P pager=off -P null='-' -v r="$run_id" <<< "
        SELECT RANK() OVER (ORDER BY wins DESC)          AS rank,
               team_name                                 AS team,
               wins,
               losses,
               chops,
               matches_played                            AS played,
               points,
               avg_bb_per_deal                           AS \"bb/deal\"
        FROM standings
        WHERE run_id = :'r'
        ORDER BY wins DESC, points DESC, avg_bb_per_deal DESC NULLS LAST, team_name;"
done
