#!/usr/bin/env bash
# Set up a local copy of the tournament on your own machine:
#
#   heads-up-local-registry   a private image registry on localhost:5002
#                       (stands in for Artifact Registry)
#   heads-up-local-db         Postgres on localhost:5434, with schema.sql and the
#                       judge login (stands in for the VM's Postgres)
#   poker-agent-base:local, heads-up-judge
#                       the lead's base image and the tournament judge
#   one bot per baseline in participant-bundle/baseline-bots/, built with
#   build-pipeline/Dockerfile.agent, pushed to the registry and recorded in
#   the agents table, like build_submissions.py does for real teams.
#
#   evaluation/local/setup_local.sh            # everything (wipes the local database)
#
# The passwords below are for this throwaway local database only.
set -euo pipefail

repo=$(cd "$(dirname "$0")/../.." && pwd)
bundle="$repo/participant-bundle"
registry=localhost:5002

# shellcheck source=evaluation/local/common.sh
source "$repo/evaluation/local/common.sh"

echo "==> registry and database"
docker network inspect "$DB_NET" >/dev/null 2>&1 || docker network create --internal "$DB_NET" >/dev/null
if ! docker container inspect heads-up-local-registry >/dev/null 2>&1; then
    docker run -d --name heads-up-local-registry --restart unless-stopped \
        -p 127.0.0.1:5002:5000 registry:2 >/dev/null
fi
if ! docker container inspect heads-up-local-db >/dev/null 2>&1; then
    # On the default network (so port 5434 reaches it from your Mac) AND on
    # the internal db network (so judge containers can reach it).
    docker run -d --name heads-up-local-db --restart unless-stopped \
        -e POSTGRES_USER=poker -e POSTGRES_PASSWORD="$POKER_PASSWORD" -e POSTGRES_DB=poker \
        -p 127.0.0.1:5434:5432 postgres:16 >/dev/null
    docker network connect "$DB_NET" heads-up-local-db
fi
until docker exec heads-up-local-db pg_isready -U poker -d poker >/dev/null 2>&1; do sleep 1; done
psql_owner -f - < "$repo/build-pipeline/schema.sql"
psql_owner -v judge_password="'$JUDGE_PASSWORD'" -f - < "$repo/evaluation/db/judge_role.sql"

echo "==> base and judge images"
if ! docker image inspect poker-agent-base:local >/dev/null 2>&1; then
    docker build -t poker-agent-base:local - < "$repo/build-pipeline/Dockerfile.base"
fi
docker build -q --build-context bundle="$bundle" -t heads-up-judge "$repo/evaluation/judge"

echo "==> baseline bots"
# Each baseline is a copy of the agent.py template, so build it the way a team
# repo is built: the bundle's files, with the baseline as agent.py.
stage=$(mktemp -d)
trap 'rm -rf "$stage"' EXIT
build_bot() {   # build_bot <slug> <team name> <agent.py source>
    local slug=$1 team=$2 source=$3
    rm -rf "${stage:?}"/* && cp "$bundle"/{game.py,evaluator.py,requirements.txt,.dockerignore} "$stage"/
    cp "$source" "$stage/agent.py"
    local ref="$registry/poker-agents/$slug:local"
    docker build -q -f "$repo/build-pipeline/Dockerfile.agent" \
        --build-arg BASE_IMAGE=poker-agent-base:local -t "$ref" "$stage" >/dev/null
    local digest
    digest=$(docker push "$ref" | grep -oE 'sha256:[0-9a-f]{64}' | tail -1)
    local sha
    sha=$(shasum "$source" | cut -c1-40)    # stands in for the team's commit SHA
    psql_owner -c "INSERT INTO agents (team_slug, team_name, repo_url, commit_sha, image_ref, image_digest)
                   VALUES ('$slug', '$team', 'local:$source', '$sha', '$ref',
                           '$registry/poker-agents/$slug@$digest')
                   ON CONFLICT (team_slug) DO UPDATE SET commit_sha = EXCLUDED.commit_sha,
                       image_ref = EXCLUDED.image_ref, image_digest = EXCLUDED.image_digest,
                       built_at = now();"
    echo "  $slug -> $registry/poker-agents/$slug@${digest:0:19}..."
}
build_bot starter "Starter Template" "$bundle/agent.py"
for baseline in "$bundle"/baseline-bots/baseline_*.py; do
    name=$(basename "$baseline" .py)
    name=${name#baseline_}
    build_bot "${name//_/-}" "Baseline ${name//_/ }" "$baseline"
done

echo "==> agents table"
psql_owner -c "SELECT agent_id, team_slug, left(split_part(image_digest, '@', 2), 19) AS digest FROM agents ORDER BY agent_id;"
