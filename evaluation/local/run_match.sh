#!/usr/bin/env bash
# Play one duplicate match between two agents from the local database, the
# way the tournament will (with plain Docker standing in for Kubernetes):
#
#   1. create the match (secret seed) and its two halves in Postgres;
#   2. for each half, start BRAND-NEW bot containers, each on its own private
#      network that only the judge also joins. The judge reads its half from
#      Postgres, plays it, and writes the result back. Bots can reach nothing:
#      not the internet, not the other bot, not the database;
#   3. combine the two halves into a verdict (the scheduler's job).
#
#   evaluation/local/run_match.sh <agent1-slug> <agent2-slug> [deals]
#
# Run evaluation/local/setup_local.sh first. Replaces any earlier match
# between the same two agents in the 'local' run. Bot logs land in
# evaluation/local/out/match-<id>/.
set -euo pipefail

if [[ $# -lt 2 ]]; then
    echo "usage: $0 <agent1-slug> <agent2-slug> [deals]" >&2
    exit 2
fi
slug1=$1
slug2=$2
deals=${3:-1000}

here=$(cd "$(dirname "$0")" && pwd)
# shellcheck source=evaluation/local/common.sh
source "$here/common.sh"

# ---- 1. schedule: one match, two halves --------------------------------------
seed=$(openssl rand -hex 16)
match_id=$(psql_owner -tA <<SQL
INSERT INTO tournament_runs (name) VALUES ('local') ON CONFLICT (name) DO NOTHING;
DELETE FROM matches m USING tournament_runs r
 WHERE m.run_id = r.run_id AND r.name = 'local'
   AND LEAST(m.agent1_id, m.agent2_id) IN (SELECT agent_id FROM agents WHERE team_slug IN ('$slug1', '$slug2'))
   AND GREATEST(m.agent1_id, m.agent2_id) IN (SELECT agent_id FROM agents WHERE team_slug IN ('$slug1', '$slug2'));
INSERT INTO matches (run_id, agent1_id, agent2_id, agent1_image, agent2_image, match_seed, num_deals)
SELECT r.run_id, a1.agent_id, a2.agent_id, a1.image_digest, a2.image_digest, '$seed', $deals
  FROM tournament_runs r, agents a1, agents a2
 WHERE r.name = 'local' AND a1.team_slug = '$slug1' AND a2.team_slug = '$slug2'
RETURNING match_id;
SQL
)
if [[ -z "$match_id" ]]; then
    echo "no such agents: $slug1 / $slug2 (see: SELECT team_slug FROM agents)" >&2
    exit 2
fi
read -r image1 image2 < <(psql_owner -tA -F ' ' -c \
    "SELECT agent1_image, agent2_image FROM matches WHERE match_id = $match_id")
psql_owner -c "INSERT INTO half_results (match_id, half) VALUES ($match_id, 1), ($match_id, 2);"

out="$here/out/match-$match_id"
mkdir -p "$out"
echo "match $match_id: $slug1 vs $slug2, $deals deals per half"

# ---- 2. play each half in fresh, isolated containers ------------------------
trap 'stop_half m$match_id-h1; stop_half m$match_id-h2' EXIT

play_half() {
    local h=$1 prefix="m$match_id-h$1"
    local half_id
    half_id=$(psql_owner -tA -c "SELECT half_id FROM half_results WHERE match_id = $match_id AND half = $h")
    start_half "$prefix" "$image1" "$image2" "$half_id"

    echo "=== half $h (half_id $half_id) ==="
    local status=0
    docker start -a "$prefix-judge" || status=$?
    docker logs "$prefix-bot1" >"$out/half$h-agent1.log" 2>&1 || true
    docker logs "$prefix-bot2" >"$out/half$h-agent2.log" 2>&1 || true
    stop_half "$prefix"
    return "$status"
}

play_half 1
play_half 2

# ---- 3. combine (the scheduler does this on the VM) -------------------------
echo "=== combined ==="
docker run --rm --network "$DB_NET" "${JUDGE_HARDENING[@]}" -e DATABASE_URL="$OWNER_DB_URL" \
    heads-up-judge combine "$match_id" | tail -6
echo "bot logs: $out"
