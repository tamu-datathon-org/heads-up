#!/bin/bash
#
# build_agent.sh
# --------------
# Builds ONE team's poker bot and pushes it to Artifact Registry:
#
#   1. check the inputs (team name, GitHub URL, full commit SHA)
#   2. download the repo and switch to exactly that commit
#   3. build the image from Dockerfile.agent on top of the base image
#   4. check the image size (the part the team added on top of the base)
#   5. smoke-test the image under tournament-like restrictions
#   6. push it to Artifact Registry and read back its digest
#   7. clean up the download, the test container and the local image
#
# It does NOT touch the database. build_submissions.py records successful
# builds in Postgres. You can run this script by hand to debug one build.
#
# Usage:
#   ./build_agent.sh "<team name>" <github_repo_url> <40-char commit sha>
#
# Settings come from environment variables (see build.env.example):
#   GCP_PROJECT     (required) GCP project ID that owns the Artifact Registry
#   BASE_IMAGE      (required) the base image, pinned by digest:
#                   us-south1-docker.pkg.dev/<project>/poker-agents/agent_base@sha256:...
#   AR_LOCATION     registry region                (default: us-south1)
#   AGENTS_REPO     registry repository for agents (default: poker-agents)
#   MAX_ADDED_BYTES size cap on top of the base    (default: 3 GiB)
#   SMOKE_CPUS      CPUs for the smoke test        (default: 1)
#   SMOKE_MEMORY    memory for the smoke test      (default: 4g)
#   BUILD_TIMEOUT   seconds allowed for docker build (default: 1800)
#   NO_PUSH=1       build and test only; don't push (for debugging)
#   SKIP_SMOKE=1    skip the smoke test (ONLY for testing the pipeline itself)
#   KEEP_IMAGE=1    keep the local image afterwards (for debugging)
#
# Output: normal progress lines, then ALWAYS one final line that starts with
# "RESULT_JSON " followed by a JSON object (build_submissions.py reads it).
#
# Exit codes (each failure has its own, so reports can say WHY):
#   0  success
#   1  bad usage or missing settings
#   2  team name has no letters/digits, or is too long
#   3  repo URL is not https://github.com/<owner>/<repo>
#   4  commit SHA is not exactly 40 hex characters
#   5  repo could not be downloaded (private, misspelled, or deleted)
#   6  commit is not part of this repo (not pushed, or from another fork)
#   7  agent.py or requirements.txt missing from the repo root
#   8  docker build failed
#   9  image is over the size cap, or its size could not be read
#   10 smoke test failed (crash, illegal action, too slow, no startup)
#   11 push to Artifact Registry failed, or the digest could not be read

# -u: using an unset variable is an error. -o pipefail: a pipeline fails if
# any command in it fails. (No -e: every important step checks its own result.)
set -uo pipefail
export LC_ALL=C

# ---------------------------------------------------------------------------
# Settings
# ---------------------------------------------------------------------------

# Folder this script lives in, so Dockerfile.agent and smoke_test.py are
# found no matter which folder you run the script from.
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DOCKERFILE="$SCRIPT_DIR/Dockerfile.agent"
SMOKE_TEST="$SCRIPT_DIR/smoke_test.py"

GCP_PROJECT="${GCP_PROJECT:-}"
BASE_IMAGE="${BASE_IMAGE:-}"
AR_LOCATION="${AR_LOCATION:-us-south1}"
AGENTS_REPO="${AGENTS_REPO:-poker-agents}"
MAX_ADDED_BYTES="${MAX_ADDED_BYTES:-3221225472}"   # 3 GiB
SMOKE_CPUS="${SMOKE_CPUS:-1}"
SMOKE_MEMORY="${SMOKE_MEMORY:-4g}"
BUILD_TIMEOUT="${BUILD_TIMEOUT:-1800}"
NO_PUSH="${NO_PUSH:-0}"
KEEP_IMAGE="${KEEP_IMAGE:-0}"
SKIP_SMOKE="${SKIP_SMOKE:-0}"

# Never let git stop and ask for a password (a private repo must fail fast
# instead of hanging), and never download Git LFS files.
export GIT_TERMINAL_PROMPT=0
export GIT_LFS_SKIP_SMUDGE=1

TEAM_NAME_RAW="${1:-}"
REPO_URL="${2:-}"
COMMIT_SHA="${3:-}"

# Filled in as the script runs. They start empty so cleanup() is always safe.
TEAM_SLUG=""
WORK_DIR=""
IMAGE_REF=""       # registry/path/team:sha   (the tag we build and push)
IMAGE_DIGEST=""    # registry/path/team@sha256:...  (what matches should use)
ADDED_BYTES=""
SMOKE_CONTAINER=""

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

# log <message>: one progress line, prefixed so it stands out in the log.
log() {
  echo "[build] $*"
}

# emit_result <status> <exit_code> <message>
# Prints the final machine-readable line. python3 builds the JSON so quotes
# or odd characters in messages can't break it.
emit_result() {
  python3 - "$@" "$TEAM_SLUG" "$COMMIT_SHA" "$IMAGE_REF" "$IMAGE_DIGEST" "$ADDED_BYTES" <<'PY'
import json, sys
status, code, message, slug, sha, ref, digest, added = sys.argv[1:9]
print("RESULT_JSON " + json.dumps({
    "status": status, "exit_code": int(code), "message": message,
    "team_slug": slug, "commit_sha": sha, "image_ref": ref,
    "image_digest": digest, "added_bytes": int(added) if added else None,
}))
PY
}

# cleanup: runs automatically when the script exits, success or failure.
# shellcheck disable=SC2329  # it IS used: the "trap" line below calls it
cleanup() {
  if [ -n "$SMOKE_CONTAINER" ]; then
    docker rm -f "$SMOKE_CONTAINER" >/dev/null 2>&1
  fi
  if [ -n "$IMAGE_REF" ] && [ "$KEEP_IMAGE" != "1" ]; then
    # The pushed copy stays in Artifact Registry; this only frees local disk.
    docker rmi "$IMAGE_REF" >/dev/null 2>&1
  fi
  if [ -n "$WORK_DIR" ] && [ -d "$WORK_DIR" ]; then
    rm -rf "$WORK_DIR"
  fi
}
trap cleanup EXIT

# fail <exit_code> <message>: report the problem and stop.
fail() {
  local code=$1
  shift
  echo "ERROR: $*" >&2
  emit_result failed "$code" "$*"
  exit "$code"
}

# slugify <text>: a team name -> a safe image name. "Ace's High!" -> "ace-s-high"
# Lowercase, turn every run of other characters into one "-", trim the ends.
# build_submissions.py uses the SAME rule; keep the two in sync.
slugify() {
  LC_ALL=C printf '%s' "$1" \
    | tr '[:upper:]' '[:lower:]' \
    | sed -E 's/[^a-z0-9]+/-/g; s/^-+//; s/-+$//'
}

# image_size <image>: the image's size in bytes, as Docker reports it.
image_size() {
  docker image inspect --format '{{.Size}}' "$1" 2>/dev/null
}

# ---------------------------------------------------------------------------
# 1. Check the inputs and settings
# ---------------------------------------------------------------------------

if [ $# -ne 3 ] || [ -z "$TEAM_NAME_RAW" ] || [ -z "$REPO_URL" ] || [ -z "$COMMIT_SHA" ]; then
  echo 'Usage: ./build_agent.sh "<team name>" <github_repo_url> <40-char commit sha>' >&2
  emit_result failed 1 "bad usage: expected 3 arguments"
  exit 1
fi

[ -n "$GCP_PROJECT" ] || fail 1 "GCP_PROJECT is not set (see build.env.example)"
[ -n "$BASE_IMAGE" ]  || fail 1 "BASE_IMAGE is not set (see build.env.example)"
[[ "$BASE_IMAGE" =~ ^[^[:space:]@]+@sha256:[0-9a-f]{64}$ ]] || fail 1 "BASE_IMAGE must be pinned by digest (...@sha256:...), got '$BASE_IMAGE'"
[ -f "$DOCKERFILE" ] || fail 1 "missing $DOCKERFILE"
[ -f "$SMOKE_TEST" ] || fail 1 "missing $SMOKE_TEST"

[[ "$MAX_ADDED_BYTES" =~ ^[0-9]+$ ]] || fail 1 "MAX_ADDED_BYTES must be nonnegative integer bytes"
[[ "$BUILD_TIMEOUT" =~ ^[1-9][0-9]*$ ]] || fail 1 "BUILD_TIMEOUT must be positive integer seconds"

# Team name -> slug. Docker image names allow at most a few hundred
# characters, but short names keep logs readable; the form allows 40.
TEAM_SLUG=$(slugify "$TEAM_NAME_RAW")
if [ -z "$TEAM_SLUG" ]; then
  fail 2 "team name '$TEAM_NAME_RAW' has no letters or digits"
fi
if [ ${#TEAM_SLUG} -gt 63 ]; then
  fail 2 "team name '$TEAM_NAME_RAW' is too long (slug '$TEAM_SLUG' is over 63 characters)"
fi

# Repo URL: accept the forms people usually paste, then demand exactly
# https://github.com/<owner>/<repo>. Being strict here also blocks tricks
# like URLs that start with "-" (git would read them as options).
REPO_URL="${REPO_URL%/}"       # drop one trailing "/"
REPO_URL="${REPO_URL%.git}"    # drop a trailing ".git"
if [[ ! "$REPO_URL" =~ ^https://github\.com/[A-Za-z0-9_-][A-Za-z0-9_.-]*/[A-Za-z0-9_-][A-Za-z0-9_.-]*$ ]]; then
  fail 3 "'$REPO_URL' is not a GitHub repo URL like https://github.com/<owner>/<repo>"
fi

# Commit SHA: exactly 40 hex characters (lowercase it so A-F also works).
COMMIT_SHA=$(printf '%s' "$COMMIT_SHA" | tr '[:upper:]' '[:lower:]')
if [[ ! "$COMMIT_SHA" =~ ^[0-9a-f]{40}$ ]]; then
  fail 4 "'$COMMIT_SHA' is not a full commit SHA (expected exactly 40 hex characters)"
fi

# Where the image will live in Artifact Registry:
#   us-south1-docker.pkg.dev/<project>/poker-agents/<team-slug>:<commit sha>
# Tagging by commit SHA means a rebuild of a NEW commit never overwrites
# the image an older match used.
IMAGE_REPO="${AR_LOCATION}-docker.pkg.dev/${GCP_PROJECT}/${AGENTS_REPO}/${TEAM_SLUG}"
IMAGE_REF="${IMAGE_REPO}:${COMMIT_SHA}"

log "team:   $TEAM_NAME_RAW  (slug: $TEAM_SLUG)"
log "repo:   $REPO_URL"
log "commit: $COMMIT_SHA"
log "image:  $IMAGE_REF"

# ---------------------------------------------------------------------------
# 2. Download the repo and switch to the submitted commit
# ---------------------------------------------------------------------------

WORK_DIR=$(mktemp -d -t "agent-build-${TEAM_SLUG}-XXXXXX")
REPO_DIR="$WORK_DIR/repo"

# "--filter=tree:0" downloads the commit HISTORY but not the files yet,
# which is fast even for big repos. "--no-checkout" waits until we know
# which commit we want.
log "downloading repository history..."
if ! timeout 300 git clone --quiet --filter=tree:0 --no-checkout "$REPO_URL.git" "$REPO_DIR"; then
  fail 5 "could not download $REPO_URL (is the repo public and the URL spelled right?)"
fi

# Is the commit really part of THIS repo? GitHub stores all forks of a repo
# together, so asking for a commit by SHA can return a commit that only
# exists in someone else's fork. We only accept commits that are reachable
# from one of this repo's own branches or tags.
# (GIT_NO_LAZY_FETCH=1 stops git from quietly downloading a missing commit.)
if ! GIT_NO_LAZY_FETCH=1 git -C "$REPO_DIR" rev-list --all | grep -x "$COMMIT_SHA" >/dev/null; then
  fail 6 "commit $COMMIT_SHA is not on any branch or tag of $REPO_URL (was it pushed to this repo?)"
fi

# Download that commit's files and switch to it ("detached HEAD" is normal).
log "checking out $COMMIT_SHA..."
if ! timeout 600 git -C "$REPO_DIR" -c advice.detachedHead=false checkout --quiet "$COMMIT_SHA"; then
  fail 6 "could not check out commit $COMMIT_SHA"
fi

# The image doesn't need git's own data, and it can be large.
rm -rf "$REPO_DIR/.git"

# ---------------------------------------------------------------------------
# 3. Check the repo layout
# ---------------------------------------------------------------------------

# Both files must be real files at the repo root (not folders, not symlinks).
for required in agent.py requirements.txt; do
  if [ ! -f "$REPO_DIR/$required" ] || [ -L "$REPO_DIR/$required" ]; then
    echo "Files in the repo root:" >&2
    ls -la "$REPO_DIR" >&2
    fail 7 "$required is missing from the repo root (it must be a regular file there)"
  fi
done

# Warn (not fail) about libraries that are often big. The size cap below is
# the real limit.
for lib in torch tensorflow jax cupy transformers opencv; do
  if grep -qiE "^[[:space:]]*${lib}" "$REPO_DIR/requirements.txt"; then
    log "note: requirements.txt mentions '${lib}', which can make the image large"
  fi
done

# ---------------------------------------------------------------------------
# 4. Build the image
# ---------------------------------------------------------------------------

log "building image (limit ${BUILD_TIMEOUT}s)..."
if ! timeout "$BUILD_TIMEOUT" docker build \
      --platform linux/amd64 \
      --progress plain \
      --build-arg "BASE_IMAGE=$BASE_IMAGE" \
      --label "poker.team=$TEAM_SLUG" \
      --label "poker.commit=$COMMIT_SHA" \
      -f "$DOCKERFILE" \
      -t "$IMAGE_REF" \
      "$REPO_DIR"; then
  fail 8 "docker build failed (or took longer than ${BUILD_TIMEOUT}s); see the build output above"
fi

# ---------------------------------------------------------------------------
# 5. Check the size: only what the team ADDED on top of the base counts,
#    because the base layers are shared by every agent and stored once.
# ---------------------------------------------------------------------------

IMAGE_BYTES=$(image_size "$IMAGE_REF")
BASE_BYTES=$(image_size "$BASE_IMAGE")
if [[ ! "$IMAGE_BYTES" =~ ^[0-9]+$ ]] || [[ ! "$BASE_BYTES" =~ ^[0-9]+$ ]]; then
  fail 9 "could not read the image sizes (image: '$IMAGE_BYTES', base: '$BASE_BYTES')"
fi
ADDED_BYTES=$(( IMAGE_BYTES - BASE_BYTES ))
if [ "$ADDED_BYTES" -lt 0 ]; then ADDED_BYTES=0; fi

added_mb=$(( ADDED_BYTES / 1048576 ))
cap_mb=$(( MAX_ADDED_BYTES / 1048576 ))
log "size added on top of the base: ${added_mb} MB (cap ${cap_mb} MB)"
if [ "$ADDED_BYTES" -gt "$MAX_ADDED_BYTES" ]; then
  echo "To shrink an image: remove unused libraries from requirements.txt, use CPU-only" >&2
  echo "editions (no [cuda] extras), and list big unneeded files in .dockerignore." >&2
  fail 9 "image adds ${added_mb} MB on top of the base, over the ${cap_mb} MB cap"
fi

# ---------------------------------------------------------------------------
# 6. Smoke test, with the same restrictions as a tournament match:
#    no network, read-only files except /tmp, no Linux capabilities,
#    no privilege escalation, limited processes, CPU and memory.
# ---------------------------------------------------------------------------

if [ "$SKIP_SMOKE" = "1" ]; then
  log "SKIP_SMOKE=1: skipping the smoke test (pipeline testing only!)"
else
  SMOKE_CONTAINER="smoke-${TEAM_SLUG}-$$"
  SMOKE_TOKEN=$(head -c 16 /dev/urandom | od -An -tx1 | tr -d ' \n')

  log "smoke test: starting the bot..."
  if ! docker run --detach --name "$SMOKE_CONTAINER" \
        --network none \
        --read-only \
        --tmpfs /tmp:rw,nosuid,nodev,size=512m \
        --cap-drop ALL \
        --security-opt no-new-privileges \
        --pids-limit 256 \
        --cpus "$SMOKE_CPUS" \
        --memory "$SMOKE_MEMORY" \
        --env PORT=5008 \
        --env AGENT_TOKEN="$SMOKE_TOKEN" \
        --volume "$SMOKE_TEST:/smoke/smoke_test.py:ro" \
        "$IMAGE_REF" >/dev/null; then
    fail 10 "could not start the image for the smoke test"
  fi

  # The checker runs INSIDE the container (there's no network to reach it
  # from outside) and talks to the bot on localhost.
  SMOKE_OUTPUT="$WORK_DIR/smoke.log"
  if ! timeout 120 docker exec "$SMOKE_CONTAINER" python /smoke/smoke_test.py --port 5008 --startup 15 \
         2>&1 | tee "$SMOKE_OUTPUT"; then
    echo "---- last lines the bot printed ----" >&2
    docker logs --tail 40 "$SMOKE_CONTAINER" >&2 2>&1
    # Put the checker's own explanation in the result, so the summary says WHY.
    reason=$(grep -m1 'SMOKE TEST FAILED' "$SMOKE_OUTPUT" | sed 's/^SMOKE TEST FAILED: //')
    fail 10 "smoke test failed: ${reason:-the bot did not respond correctly (see the log)}"
  fi

  docker rm -f "$SMOKE_CONTAINER" >/dev/null 2>&1
  SMOKE_CONTAINER=""
fi

# ---------------------------------------------------------------------------
# 7. Push to Artifact Registry and read back the digest
# ---------------------------------------------------------------------------

if [ "$NO_PUSH" = "1" ]; then
  log "NO_PUSH=1: skipping the push"
  emit_result ok 0 "built and tested (not pushed)"
  exit 0
fi

log "pushing to Artifact Registry..."
PUSH_OUTPUT="$WORK_DIR/push.log"
if ! timeout 1800 docker push "$IMAGE_REF" 2>&1 | tee "$PUSH_OUTPUT"; then
  fail 11 "docker push failed (is 'gcloud auth configure-docker ${AR_LOCATION}-docker.pkg.dev' set up?)"
fi

# The digest (sha256:...) names this exact image forever, even if a tag is
# moved later. Matches should always pull by digest.
DIGEST=$(grep -oE 'digest: sha256:[0-9a-f]{64}' "$PUSH_OUTPUT" | tail -1 | cut -d' ' -f2)
if [ -z "$DIGEST" ]; then
  # Fallback: ask Docker which registry digest it recorded for the image.
  DIGEST=$(docker image inspect --format '{{range .RepoDigests}}{{println .}}{{end}}' "$IMAGE_REF" \
             | grep -F "${IMAGE_REPO}@" | head -1 | cut -d@ -f2)
fi
if [[ ! "$DIGEST" =~ ^sha256:[0-9a-f]{64}$ ]]; then
  fail 11 "pushed, but could not read the image digest"
fi
IMAGE_DIGEST="${IMAGE_REPO}@${DIGEST}"

log "done: $IMAGE_DIGEST"
emit_result ok 0 "built, tested and pushed"
exit 0
