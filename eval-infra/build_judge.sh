#!/bin/bash
# build_judge.sh - build the judge image from THIS repo and (optionally) push it.
#
# judge.Dockerfile needs judge-core.py plus the participant bundle's engine
# (judge_engine.py, game.py, evaluator.py) side by side, so this script puts
# them in one temporary build folder. The engine files come straight from
# participant-bundle/, so the tournament judges exactly the game participants test.
#
# Usage:
#   ./build_judge.sh <tag>            build locally, e.g. ./build_judge.sh v2
#   PUSH=1 ./build_judge.sh <tag>     build, push, and print the digest for JUDGE_IMAGE
#
# Settings: GCP_PROJECT (required), AR_LOCATION (us-south1), AGENTS_REPO (poker-agents)
set -euo pipefail

TAG="${1:?usage: ./build_judge.sh <tag>}"
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
BUNDLE="$HERE/../participant-bundle"
: "${GCP_PROJECT:?GCP_PROJECT is not set (source build-pipeline/build.env)}"
IMAGE="${AR_LOCATION:-us-south1}-docker.pkg.dev/${GCP_PROJECT}/${AGENTS_REPO:-poker-agents}/tournament-judge"

CTX=$(mktemp -d -t judge-build-XXXXXX)
trap 'rm -rf "$CTX"' EXIT
cp "$HERE/judge-core.py" "$HERE/requirements-judge.txt" "$CTX/"
cp "$BUNDLE/judge_engine.py" "$BUNDLE/game.py" "$BUNDLE/evaluator.py" "$CTX/"

docker build --platform linux/amd64 -f "$HERE/judge.Dockerfile" -t "$IMAGE:$TAG" "$CTX"

if [ "${PUSH:-0}" = "1" ]; then
  docker push "$IMAGE:$TAG"
  echo
  echo "Put this in build.env:"
  echo "JUDGE_IMAGE=$(docker inspect --format '{{index .RepoDigests 0}}' "$IMAGE:$TAG")"
else
  echo "built $IMAGE:$TAG (not pushed; PUSH=1 to push)"
fi
