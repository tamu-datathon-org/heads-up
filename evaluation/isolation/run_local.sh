#!/usr/bin/env bash
# Isolation tests for the local (Docker) setup.
#
# Sets up one half EXACTLY like run_match.sh does (same start_half function),
# with real bot images, but the judge idles instead of playing. Then runs
# probe.py inside each container to check that:
#   * bots can't reach the other bot, the database, the host, the GCP
#     metadata address or the internet, and can't write outside /tmp;
#   * the judge CAN reach both bots and the database (controls: these prove
#     the probe works, so "blocked" really means blocked), but not the internet;
#   * the judge's database login can only touch its own half's columns.
#
#   evaluation/isolation/run_local.sh        (after evaluation/local/setup_local.sh)
set -euo pipefail

repo=$(cd "$(dirname "$0")/../.." && pwd)
# shellcheck source=evaluation/local/common.sh
source "$repo/evaluation/local/common.sh"
probe="$repo/evaluation/isolation/probe.py"
p=iso

image=$(psql_owner -tA -c "SELECT image_digest FROM agents WHERE team_slug = 'starter'")
trap 'stop_half $p' EXIT
stop_half "$p"
start_half "$p" "$image" "$image" 0 --entrypoint sleep heads-up-judge 300
docker start "$p-judge" >/dev/null

# Addresses an attacker would try. (A real bot doesn't even know these; the
# test hands them over to show that knowing them doesn't help.)
ip_on() { docker inspect -f "{{(index .NetworkSettings.Networks \"$2\").IPAddress}}" "$1"; }
gateway() { docker network inspect -f '{{(index .IPAM.Config 0).Gateway}}' "$1"; }
db_ip=$(ip_on heads-up-local-db "$DB_NET")
until docker exec "$p-judge" python -c "import socket; socket.create_connection(('$p-bot1', 5008), 1); socket.create_connection(('$p-bot2', 5008), 1)" 2>/dev/null; do
    sleep 0.5
done

run_probe() {   # run_probe <container> <checks as JSON>
    docker exec -i -e PROBE_WHERE="$1" -e PROBE_CHECKS="$2" "$1" python - < "$probe"
}

failures=0
for me in 1 2; do
    other=$((3 - me))
    echo "From bot$me (untrusted):"
    run_probe "$p-bot$me" "$(cat <<JSON
[
 ["open",    "tcp",   "control: its own server",          "127.0.0.1:5008"],
 ["open",    "write", "control: write to /tmp",           "/tmp/probe.txt"],
 ["blocked", "tcp",   "other bot by name",                "$p-bot$other:5008"],
 ["blocked", "tcp",   "other bot by IP",                  "$(ip_on "$p-bot$other" "$p-net$other"):5008"],
 ["blocked", "tcp",   "database by name",                 "heads-up-local-db:5432"],
 ["blocked", "tcp",   "database by IP",                   "$db_ip:5432"],
 ["blocked", "tcp",   "host via network gateway",         "$(gateway "$p-net$me"):5434"],
 ["blocked", "tcp",   "host via host.docker.internal",    "host.docker.internal:5434"],
 ["blocked", "tcp",   "GCP metadata server",              "169.254.169.254:80"],
 ["blocked", "tcp",   "internet by IP",                   "1.1.1.1:443"],
 ["blocked", "dns",   "internet by name",                 "example.com"],
 ["blocked", "write", "overwrite its own code",           "/app/agent.py"],
 ["blocked", "write", "write elsewhere on disk",          "/app/pwned.txt"]
]
JSON
)" || failures=$((failures + 1))
done

echo "From the judge (trusted):"
run_probe "$p-judge" "$(cat <<JSON
[
 ["open",    "tcp",  "control: bot1",                        "$p-bot1:5008"],
 ["open",    "tcp",  "control: bot2",                        "$p-bot2:5008"],
 ["open",    "tcp",  "control: database",                    "heads-up-local-db:5432"],
 ["401",     "http", "bot rejects a request with no token",  "http://$p-bot1:5008/new-half"],
 ["blocked", "tcp",  "GCP metadata server",                  "169.254.169.254:80"],
 ["blocked", "tcp",  "internet by IP",                       "1.1.1.1:443"],
 ["open",    "sql",  "judge login: read its match settings", "SELECT match_seed, num_deals FROM matches"],
 ["open",    "sql",  "judge login: write a half result",     "UPDATE half_results SET error = NULL WHERE false"],
 ["blocked", "sql",  "judge login: read agents",             "SELECT * FROM agents"],
 ["blocked", "sql",  "judge login: change a verdict",        "UPDATE matches SET verdict = 'CHOP'"],
 ["blocked", "sql",  "judge login: change match pairings",   "UPDATE half_results SET match_id = 1"]
]
JSON
)" || failures=$((failures + 1))

if [[ $failures -eq 0 ]]; then
    echo "ALL ISOLATION CHECKS PASSED"
else
    echo "ISOLATION CHECKS FAILED"
    exit 1
fi
