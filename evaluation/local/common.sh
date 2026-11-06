# Shared settings for the local scripts (sourced, not run).
# These passwords protect a throwaway local database only.

POKER_PASSWORD=local-owner
JUDGE_PASSWORD=local-judge

# psql_owner <psql args...>: run psql inside the database container as the owner.
psql_owner() {
    docker exec -i heads-up-local-db psql -U poker -d poker -v ON_ERROR_STOP=1 -qX "$@"
}

# Same restrictions as the lead's smoke test and the planned pod spec.
BOT_HARDENING=(--read-only --tmpfs /tmp:rw,nosuid,nodev,size=512m --cap-drop ALL
               --security-opt no-new-privileges --pids-limit 256 --cpus 1 --memory 4g)
JUDGE_HARDENING=(--read-only --tmpfs /tmp:rw,nosuid,nodev,size=64m --cap-drop ALL
                 --security-opt no-new-privileges --pids-limit 64 --cpus 1 --memory 512m)

DB_NET=heads-up-db-net
JUDGE_DB_URL="postgresql://judge:$JUDGE_PASSWORD@heads-up-local-db:5432/poker"
OWNER_DB_URL="postgresql://poker:$POKER_PASSWORD@heads-up-local-db:5432/poker"

# start_half <name-prefix> <agent1-image> <agent2-image> <half_id> [judge command...]
#
# Sets up ONE half, the way every half is isolated:
#   <prefix>-net1, <prefix>-net2   two private --internal networks (no internet)
#   <prefix>-bot1, <prefix>-bot2   brand-new bot containers, one per network
#   <prefix>-judge                 CREATED (not started) on the database network
#                                  and both bot networks
# The judge command defaults to "play-half". Start it with: docker start -a <prefix>-judge
# Clean up with: stop_half <prefix>
start_half() {
    local prefix=$1 image1=$2 image2=$3 half_id=$4
    shift 4
    local judge_cmd=("$@")
    [[ ${#judge_cmd[@]} -gt 0 ]] || judge_cmd=(heads-up-judge play-half)
    # Fresh secret tokens per half: a bot only answers requests carrying its own token.
    local token1 token2
    token1=$(openssl rand -hex 16)
    token2=$(openssl rand -hex 16)

    docker network create --internal "$prefix-net1" >/dev/null
    docker network create --internal "$prefix-net2" >/dev/null
    docker run -d --name "$prefix-bot1" --network "$prefix-net1" "${BOT_HARDENING[@]}" \
        -e AGENT_TOKEN="$token1" "$image1" >/dev/null
    docker run -d --name "$prefix-bot2" --network "$prefix-net2" "${BOT_HARDENING[@]}" \
        -e AGENT_TOKEN="$token2" "$image2" >/dev/null

    # A container is created on one network; the others are connected before it starts.
    docker create --name "$prefix-judge" --network "$DB_NET" "${JUDGE_HARDENING[@]}" \
        -e DATABASE_URL="$JUDGE_DB_URL" -e HALF_ID="$half_id" \
        -e AGENT1_URL="http://$prefix-bot1:5008" -e AGENT2_URL="http://$prefix-bot2:5008" \
        -e AGENT1_TOKEN="$token1" -e AGENT2_TOKEN="$token2" \
        "${judge_cmd[@]}" >/dev/null
    docker network connect "$prefix-net1" "$prefix-judge"
    docker network connect "$prefix-net2" "$prefix-judge"
}

# stop_half <name-prefix>: remove a half's containers and networks.
stop_half() {
    local prefix=$1
    docker rm -f "$prefix-judge" "$prefix-bot1" "$prefix-bot2" >/dev/null 2>&1 || true
    docker network rm "$prefix-net1" "$prefix-net2" >/dev/null 2>&1 || true
}
