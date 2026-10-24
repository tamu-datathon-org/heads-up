#!/usr/bin/env python3
"""
build_one.py - turn one team submission (GitHub repo + commit SHA) into a
tested Docker image.

    python build-pipeline/build_one.py --team team-042 \\
        --repo https://github.com/someone/their-bot --sha <40-character commit SHA>

Steps (each can fail the build with a message meant for the team):
    fetch   clone exactly that commit
    check   required files are present and sane
    build   docker build with the organizer Dockerfile and NO network
    size    image is under the size limit
    smoke   a short duplicate match against a baseline bot, refereed by our judge
    push    (only with --registry) push the image and record its digest

Prints the BuildResult as JSON on stdout; progress goes to stderr.
Exit code: 0 passed, 1 failed (the submission's fault), 2 error (our side: retry it).

The rolling build service and the end-of-contest backup script both call
build_one(), so they behave identically. Standard library only.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import secrets
import shutil
import subprocess
import sys
import tempfile
import time
import traceback
from contextlib import contextmanager
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable, Iterator, Optional

HERE = Path(__file__).resolve().parent
AGENT_DOCKERFILE = HERE / "agent" / "Dockerfile"
ALLOWED_REQUIREMENTS = HERE / "base" / "requirements.txt"
DEFAULT_BUNDLE_DIR = HERE.parent / "participant-bundle"  # organizer copy: judge + baseline bot

DEFAULT_BASE_IMAGE = os.environ.get("HEADS_UP_BASE_IMAGE", "heads-up-base:dev")
DEFAULT_REGISTRY = os.environ.get("HEADS_UP_REGISTRY")  # e.g. us-central1-docker.pkg.dev/PROJECT/heads-up

# Limits
MAX_REPO_BYTES = 200 * 1024 ** 2
MAX_IMAGE_BYTES = 1024 ** 3
SMOKE_DEALS = 50

# Timeouts (seconds) for each external command
GIT_TIMEOUT = 120
BUILD_TIMEOUT = 600
SMOKE_TIMEOUT = 300
PUSH_TIMEOUT = 600
DOCKER_TIMEOUT = 60

# How agent containers run (the tournament should use the same limits)
AGENT_PORT = 8080
AGENT_MEMORY = "2g"
AGENT_CPUS = "1"
AGENT_PIDS = "256"

# Match rules used to project time-bank use. Keep in sync with participant-bundle/game.py.
FULL_MATCH_DEALS = 1000
TIME_BANK_SECONDS = 8.0
STARTUP_TIMEOUT_SECONDS = 15

TEAM_RE = re.compile(r"^[a-z0-9][a-z0-9-]{0,62}$")
SHA_RE = re.compile(r"^[0-9a-f]{40}$")
GITHUB_RE = re.compile(r"^https://github\.com/([A-Za-z0-9_.-]+)/([A-Za-z0-9_.-]+?)(?:\.git)?/?$")
RESULT_MARKER = "@@HEADS_UP_RESULT_JSON@@"
LABEL_PREFIX = "org.tamudatathon.heads-up"


class BuildFailed(Exception):
    """The submission is at fault. The message is shown to the team."""

    def __init__(self, message: str, log: str = "") -> None:
        super().__init__(message)
        self.message = message
        self.log = log


class InfraError(Exception):
    """Something on our side broke (Docker, network, registry). Retry the build."""

    def __init__(self, message: str, log: str = "") -> None:
        super().__init__(message)
        self.message = message
        self.log = log


@dataclass
class BuildResult:
    """Everything the build service stores about one build."""

    team: str
    repo: str
    sha: str
    build_id: str
    status: str = "error"          # passed | failed | error
    step: str = ""                 # the step that failed, or "done"
    message: str = ""              # human-readable, safe to show the team
    log_tail: str = ""             # last lines of the failing step's output
    warnings: list[str] = field(default_factory=list)
    image_size_bytes: Optional[int] = None
    local_tag: Optional[str] = None
    image_ref: Optional[str] = None  # registry/team@sha256:... once pushed
    smoke: Optional[dict] = None
    step_seconds: dict[str, float] = field(default_factory=dict)
    started_at: str = ""
    finished_at: str = ""


# ---------------------------------------------------------------------------
# Small helpers
# ---------------------------------------------------------------------------

def log_stderr(message: str) -> None:
    print(message, file=sys.stderr, flush=True)


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def tail(text: str, lines: int = 60) -> str:
    return "\n".join(text.rstrip().splitlines()[-lines:])


def run(cmd: list[str], timeout: float, env: Optional[dict] = None) -> tuple[Optional[int], str]:
    """Run cmd and return (exit code, stdout+stderr). Exit code None = timed out."""
    try:
        proc = subprocess.run(cmd, env=env, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                              text=True, errors="replace", timeout=timeout)
    except FileNotFoundError:
        raise InfraError(f"{cmd[0]} is not installed or not on PATH")
    except subprocess.TimeoutExpired as exc:
        out = exc.output or ""
        return None, out.decode(errors="replace") if isinstance(out, bytes) else out
    return proc.returncode, proc.stdout


def docker(*args: str, timeout: float = DOCKER_TIMEOUT) -> tuple[Optional[int], str]:
    return run(["docker", *args], timeout)


def allowed_packages() -> list[str]:
    """Package lines from base/requirements.txt, for error messages."""
    lines = ALLOWED_REQUIREMENTS.read_text().splitlines()
    return [line.strip() for line in lines if line.strip() and not line.strip().startswith("#")]


def default_build_id(sha: str) -> str:
    """Unique, tag-safe id such as 20261022-153000-1a2b3c4."""
    return datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S") + "-" + sha[:7]


@contextmanager
def stage(result: BuildResult, name: str, log: Callable[[str], None]) -> Iterator[None]:
    """Mark the current step and time it."""
    result.step = name
    log(f"[{result.team}] {name} ...")
    start = time.monotonic()
    try:
        yield
    finally:
        result.step_seconds[name] = round(time.monotonic() - start, 2)


# ---------------------------------------------------------------------------
# 1. Fetch
# ---------------------------------------------------------------------------

def normalize_repo(repo: str, allow_local: bool) -> str:
    """Turn what a team pasted into a URL git can fetch from."""
    repo = re.sub(r"/(tree|blob|commit)/.*$", "", repo.strip())  # pasted a branch/file link
    match = GITHUB_RE.match(repo)
    if match:
        return f"https://github.com/{match[1]}/{match[2]}.git"
    if allow_local and Path(repo).is_dir():
        return Path(repo).resolve().as_uri()  # local test repos (check_fixtures.py)
    raise BuildFailed(f"{repo!r} is not a GitHub repository URL like https://github.com/owner/repo")


def fetch(url: str, sha: str, dest: Path) -> None:
    """Download exactly one commit into dest (no history, no .git left behind)."""
    env = {**os.environ, "GIT_TERMINAL_PROMPT": "0", "GIT_LFS_SKIP_SMUDGE": "1"}
    code, out = run(["git", "init", "-q", str(dest)], GIT_TIMEOUT, env)
    if code != 0:
        raise InfraError("git init failed", out)

    code, out = run(["git", "-C", str(dest), "fetch", "-q", "--depth", "1", "--no-tags", url, sha],
                    GIT_TIMEOUT, env)
    if code is None:
        raise InfraError("git fetch timed out", out)
    if code != 0:
        lowered = out.lower()
        if "could not resolve host" in lowered or "connection timed out" in lowered:
            raise InfraError("network problem reaching GitHub", out)
        if ("repository not found" in lowered or "could not read username" in lowered
                or "authentication failed" in lowered):
            raise BuildFailed("Could not read the repository. Check the URL, and make sure the "
                              "repository is public (or that the organizers' GitHub account has access).", out)
        if ("not our ref" in lowered or "remote ref" in lowered or "unadvertised object" in lowered
                or "upload-pack" in lowered):
            raise BuildFailed(f"Commit {sha} is not in the repository. Did you push it?", out)
        raise BuildFailed("git could not fetch that commit.", out)

    code, out = run(["git", "-C", str(dest), "-c", "advice.detachedHead=false",
                     "checkout", "-q", "FETCH_HEAD"], GIT_TIMEOUT, env)
    if code != 0:
        raise BuildFailed("git could not check out that commit.", out)
    code, out = run(["git", "-C", str(dest), "rev-parse", "HEAD"], GIT_TIMEOUT, env)
    if code != 0 or out.strip() != sha:
        raise InfraError(f"checked out {out.strip()!r}, expected {sha}", out)
    shutil.rmtree(dest / ".git")  # keeps .git out of the image


# ---------------------------------------------------------------------------
# 2. Check
# ---------------------------------------------------------------------------

def tree_size(root: Path) -> int:
    """Total bytes under root, without following symlinks."""
    total = 0
    for dirpath, _, filenames in os.walk(root, followlinks=False):
        for name in filenames:
            total += os.lstat(os.path.join(dirpath, name)).st_size
    return total


def find_files(root: Path, name: str, limit: int = 5) -> list[str]:
    """Relative paths of files called `name` anywhere under root."""
    found = []
    for dirpath, _, filenames in os.walk(root, followlinks=False):
        if name in filenames:
            found.append(str(Path(dirpath, name).relative_to(root)))
    return sorted(found)[:limit]


def check_files(src: Path) -> list[str]:
    """Fail on anything that can't work; return warnings for the rest."""
    for required in ("agent.py", "requirements.txt"):
        path = src / required
        if not path.is_file() or path.is_symlink():
            found = find_files(src, required)
            hint = f" Found: {', '.join(found)}. Move your bot's files to the repository root." if found else ""
            raise BuildFailed(f"{required} must be at the top level of your repository.{hint}")

    agent = (src / "agent.py").read_text(errors="replace")
    if 'os.environ.get("PORT"' not in agent:
        raise BuildFailed('agent.py must read its port from the PORT environment variable. '
                          'Keep the last lines of the template agent.py.')
    if "0.0.0.0" not in agent:
        raise BuildFailed("agent.py must listen on host 0.0.0.0 so the judge can reach it. "
                          "Keep the last lines of the template agent.py.")

    size = tree_size(src)
    if size > MAX_REPO_BYTES:
        raise BuildFailed(f"Your repository is {size / 1024 ** 2:.0f} MB; the limit is "
                          f"{MAX_REPO_BYTES / 1024 ** 2:.0f} MB. Remove large files from it.")

    warnings = []
    if (src / "Dockerfile").exists():
        warnings.append("Your Dockerfile is ignored: every bot is built with the organizers' Dockerfile.")
    return warnings


# ---------------------------------------------------------------------------
# 3-4. Build and size
# ---------------------------------------------------------------------------

def ensure_base_image(base_image: str) -> str:
    """Make sure the base image is available locally and return its image id."""
    code, out = docker("image", "inspect", "-f", "{{.Id}}", base_image)
    if code != 0:
        code, out = docker("pull", "-q", base_image, timeout=PUSH_TIMEOUT)
        if code != 0:
            raise InfraError(f"base image {base_image} is not available locally and could not be pulled", out)
        code, out = docker("image", "inspect", "-f", "{{.Id}}", base_image)
        if code != 0:
            raise InfraError(f"could not inspect base image {base_image}", out)
    return out.strip()


def docker_build(context: Path, tag: str, base_image: str, labels: dict[str, str]) -> tuple[Optional[int], str]:
    """Build `context` with the organizer Dockerfile and no network."""
    cmd = ["docker", "build", "--network=none", "--progress=plain",
           "-f", str(AGENT_DOCKERFILE), "--build-arg", f"BASE_IMAGE={base_image}", "-t", tag]
    for key, value in labels.items():
        cmd += ["--label", f"{LABEL_PREFIX}.{key}={value}"]
    cmd.append(str(context))
    return run(cmd, BUILD_TIMEOUT)


def build_image(src: Path, tag: str, base_image: str, labels: dict[str, str]) -> None:
    code, out = docker_build(src, tag, base_image, labels)
    if code is None:
        raise BuildFailed(f"The Docker build took longer than {BUILD_TIMEOUT}s.", out)
    if code == 0:
        return
    missing = sorted(set(re.findall(r"satisfies the requirement ([^\s(]+)", out)))
    if missing:
        raise BuildFailed(
            f"requirements.txt asks for {', '.join(missing)}, which is not in the allowed set of "
            f"packages ({', '.join(allowed_packages())}). Remove it, or ask the organizers to add it.", out)
    if base_image in out and ("not found" in out or "pull access denied" in out):
        raise InfraError(f"Docker could not use the base image {base_image}", out)
    raise BuildFailed("The Docker build failed. See the log below.", out)


def image_size(tag: str) -> int:
    code, out = docker("image", "inspect", "-f", "{{.Size}}", tag)
    if code != 0:
        raise InfraError(f"could not inspect {tag}", out)
    return int(out.strip())


# ---------------------------------------------------------------------------
# 5. Smoke test
# ---------------------------------------------------------------------------

def ensure_referee_image(bundle_dir: Path, base_image: str, base_image_id: str) -> str:
    """An image holding our judge and the random baseline bot (as agent.py).

    Built with the same organizer Dockerfile as team bots, and tagged by a hash
    of its inputs so it is rebuilt only when the judge, bot or base changes.
    """
    files = {
        "agent.py": bundle_dir / "baseline-bots" / "baseline_random.py",
        "game.py": bundle_dir / "game.py",
        "evaluator.py": bundle_dir / "evaluator.py",
        "judge_engine.py": bundle_dir / "judge_engine.py",
        "requirements.txt": bundle_dir / "requirements.txt",
    }
    digest = hashlib.sha256(base_image_id.encode() + AGENT_DOCKERFILE.read_bytes())
    for name, path in sorted(files.items()):
        if not path.is_file():
            raise InfraError(f"organizer bundle is missing {path}")
        digest.update(name.encode() + b"\0" + path.read_bytes())
    tag = f"heads-up-referee:{digest.hexdigest()[:12]}"

    code, _ = docker("image", "inspect", "-f", "{{.Id}}", tag)
    if code == 0:
        return tag
    with tempfile.TemporaryDirectory(prefix="heads-up-referee-") as context:
        for name, path in files.items():
            shutil.copyfile(path, Path(context, name))
        code, out = docker_build(Path(context), tag, base_image, {"role": "referee"})
    if code != 0:
        raise InfraError("could not build the referee image", out)
    return tag


def start_bot(name: str, network: str, alias: str, image: str, token: str) -> None:
    """Start one bot container with the tournament's limits."""
    code, out = docker(
        "run", "-d", "--name", name, "--network", network, "--network-alias", alias,
        "--memory", AGENT_MEMORY, "--memory-swap", AGENT_MEMORY, "--cpus", AGENT_CPUS,
        "--pids-limit", AGENT_PIDS, "--read-only", "--tmpfs", "/tmp:size=64m",
        "--cap-drop", "ALL", "--security-opt", "no-new-privileges",
        "-e", f"PORT={AGENT_PORT}", "-e", f"AGENT_TOKEN={token}", image)
    if code != 0:
        raise InfraError(f"could not start container {name}", out)


def container_logs(name: str) -> str:
    _, out = docker("logs", "--tail", "80", name)
    return out


def oom_killed(name: str) -> bool:
    code, out = docker("inspect", "-f", "{{.State.OOMKilled}}", name)
    return code == 0 and out.strip() == "true"


def smoke_test(tag: str, referee: str, deals: int, warnings: list[str]) -> dict:
    """Play `deals` duplicate deals: the team's bot (agent1) vs the random baseline (agent2).

    Everything runs on an internal Docker network: the bots can reach each
    other and the judge, but not the internet or the cloud metadata server.
    """
    name = f"hu-smoke-{secrets.token_hex(6)}"
    agent, opponent, judge = f"{name}-agent", f"{name}-opp", f"{name}-judge"
    agent_token, opponent_token = secrets.token_hex(16), secrets.token_hex(16)
    try:
        code, out = docker("network", "create", "--internal", name)
        if code != 0:
            raise InfraError("could not create the smoke-test network", out)
        start_bot(agent, name, "agent", tag, agent_token)
        start_bot(opponent, name, "opponent", referee, opponent_token)

        script = (f"python judge_engine.py --agent1 http://agent:{AGENT_PORT} "
                  f"--agent2 http://opponent:{AGENT_PORT} --deals {deals} --seed smoke "
                  f"--json /tmp/result.json; code=$?; echo; echo {RESULT_MARKER}; "
                  f"cat /tmp/result.json 2>/dev/null; exit $code")
        code, out = docker(
            "run", "--rm", "--name", judge, "--network", name, "--read-only", "--tmpfs", "/tmp",
            "--cap-drop", "ALL", "--security-opt", "no-new-privileges",
            "-e", f"AGENT1_TOKEN={agent_token}", "-e", f"AGENT2_TOKEN={opponent_token}",
            referee, "sh", "-c", script, timeout=SMOKE_TIMEOUT)
        return judge_smoke(code, out, deals, container_logs(agent), lambda: oom_killed(agent), warnings)
    finally:
        docker("rm", "-f", agent, opponent, judge)
        docker("network", "rm", name)


def judge_smoke(code: Optional[int], out: str, deals: int, bot_logs: str,
                was_oom_killed: Callable[[], bool], warnings: list[str]) -> dict:
    """Decide pass/fail from the judge's output (report, marker, result JSON).
    Separate from smoke_test() so it can be tested without Docker."""
    report, _, raw_json = out.partition(RESULT_MARKER)
    diagnostics = f"--- judge report ---\n{report.strip()}\n\n--- your bot's output ---\n{bot_logs.strip()}"

    def oom_note() -> str:
        return f" It was killed for using more than {AGENT_MEMORY} of memory." if was_oom_killed() else ""

    if code is None:
        raise BuildFailed(f"The {deals}-deal test match took longer than {SMOKE_TIMEOUT}s.", diagnostics)
    if "agent1 did not answer" in report:
        raise BuildFailed(f"Your bot's server did not answer within {STARTUP_TIMEOUT_SECONDS}s "
                          f"of starting.{oom_note()} See your bot's output below.", diagnostics)
    if code != 0 or not raw_json.strip():
        raise InfraError(f"the judge exited with code {code} and no result", diagnostics)
    result = json.loads(raw_json)
    mine = result["agent_stats"]["agent1"]
    theirs = result["agent_stats"]["agent2"]
    if "agent2 did not answer" in report or any(h["errors"] for h in theirs):
        raise InfraError("the baseline opponent misbehaved", diagnostics)

    errors = sum(h["errors"] for h in mine)
    if errors or any(h["forfeited"] for h in mine):
        first = next((m for h in mine for m in h["error_messages"]), "(no message)")
        raise BuildFailed(f"Your bot made {errors} error(s) in a {deals}-deal test match.{oom_note()} "
                          f"First error:\n{first}", diagnostics)

    think = sum(h["time_seconds"] for h in mine)
    calls = sum(h["calls"] for h in mine)
    projected = think / len(mine) * FULL_MATCH_DEALS / deals  # seconds per full half
    if any(h["timed_out"] for h in mine) or projected > 0.8 * TIME_BANK_SECONDS:
        warnings.append(f"At this speed your bot would use about {projected:.1f}s of its "
                        f"{TIME_BANK_SECONDS:g}s time bank per {FULL_MATCH_DEALS}-deal half. "
                        f"Once the bank is empty it plays check-or-fold.")
    return {
        "deals": deals,
        "verdict_vs_random": result["verdict"],
        "mean_bb_per_deal": round(result["mean_bb_per_deal"], 3),
        "calls": calls,
        "think_seconds": round(think, 3),
        "avg_ms_per_call": round(1000 * think / calls, 2) if calls else None,
        "projected_bank_seconds_per_half": round(projected, 2),
    }


# ---------------------------------------------------------------------------
# 6. Push
# ---------------------------------------------------------------------------

def push(local_tag: str, registry: str, team: str, build_id: str) -> str:
    """Push to the registry and return the pinned reference registry/team@sha256:..."""
    remote = f"{registry.rstrip('/')}/{team}:{build_id}"
    code, out = docker("tag", local_tag, remote)
    if code != 0:
        raise InfraError(f"could not tag {remote}", out)
    code, out = docker("push", remote, timeout=PUSH_TIMEOUT)
    if code != 0:
        raise InfraError(f"could not push {remote}", out)
    code, out = docker("image", "inspect", "-f", "{{json .RepoDigests}}", remote)
    if code != 0:
        raise InfraError(f"could not read the digest of {remote}", out)
    repo = remote.rsplit(":", 1)[0]
    for ref in json.loads(out):
        if ref.startswith(repo + "@"):
            return ref
    raise InfraError(f"no digest for {repo} after pushing", out)


# ---------------------------------------------------------------------------
# The whole pipeline
# ---------------------------------------------------------------------------

def build_one(team: str, repo: str, sha: str, *, build_id: Optional[str] = None,
              base_image: str = DEFAULT_BASE_IMAGE, registry: Optional[str] = DEFAULT_REGISTRY,
              bundle_dir: Path = DEFAULT_BUNDLE_DIR, smoke_deals: int = SMOKE_DEALS,
              max_image_bytes: int = MAX_IMAGE_BYTES, allow_local: bool = False,
              keep_workdir: bool = False, log: Callable[[str], None] = log_stderr) -> BuildResult:
    """Fetch, check, build, size-check, smoke-test and (optionally) push one submission.
    Never raises: every outcome is described by the returned BuildResult."""
    sha = sha.strip().lower()
    build_id = build_id or default_build_id(sha)
    result = BuildResult(team=team, repo=repo, sha=sha, build_id=build_id, started_at=now_iso())
    workdir = Path(tempfile.mkdtemp(prefix=f"heads-up-{team}-"))
    src = workdir / "src"
    local_tag = f"heads-up-agent/{team}:{build_id}"
    built = False
    try:
        with stage(result, "validate", log):
            if not TEAM_RE.match(team):
                raise InfraError(f"team id {team!r} must be lowercase letters, digits and dashes")
            if not SHA_RE.match(sha):
                raise BuildFailed(f"{sha!r} is not a full 40-character commit SHA "
                                  "(copy it from `git rev-parse HEAD` or GitHub).")

        with stage(result, "fetch", log):
            fetch(normalize_repo(repo, allow_local), sha, src)

        with stage(result, "check", log):
            result.warnings += check_files(src)

        with stage(result, "build", log):
            base_image_id = ensure_base_image(base_image)
            build_image(src, local_tag, base_image,
                        {"team": team, "sha": sha, "build-id": build_id, "repo": repo})
            built = True
            result.local_tag = local_tag

        with stage(result, "size", log):
            result.image_size_bytes = image_size(local_tag)
            if result.image_size_bytes > max_image_bytes:
                raise BuildFailed(f"Your image is {result.image_size_bytes / 1024 ** 2:.0f} MB; the limit is "
                                  f"{max_image_bytes / 1024 ** 2:.0f} MB. Add large files your bot doesn't "
                                  f"need to .dockerignore.")

        with stage(result, "smoke", log):
            referee = ensure_referee_image(bundle_dir, base_image, base_image_id)
            result.smoke = smoke_test(local_tag, referee, smoke_deals, result.warnings)

        if registry:
            with stage(result, "push", log):
                result.image_ref = push(local_tag, registry, team, build_id)

        result.status, result.step, result.message = "passed", "done", "Build passed."
    except BuildFailed as exc:
        result.status, result.message, result.log_tail = "failed", exc.message, tail(exc.log)
    except InfraError as exc:
        result.status, result.message, result.log_tail = "error", exc.message, tail(exc.log)
    except Exception as exc:  # a bug in this script: report it rather than crash the service
        result.status, result.message = "error", f"{type(exc).__name__}: {exc}"
        result.log_tail = tail(traceback.format_exc())
    finally:
        result.finished_at = now_iso()
        if built and result.status != "passed":
            docker("image", "rm", "-f", local_tag)  # don't keep images that can't be used
            result.local_tag = None
        if keep_workdir:
            log(f"[{team}] kept source in {src}")
        else:
            shutil.rmtree(workdir, ignore_errors=True)
    log(f"[{team}] {result.status} at {result.step}: {(result.message.splitlines() or [''])[0]}")
    return result


def main(argv: Optional[list[str]] = None) -> int:
    p = argparse.ArgumentParser(description="Build and test one Heads Up! submission.")
    p.add_argument("--team", required=True, help="team id: lowercase letters, digits, dashes (e.g. team-042)")
    p.add_argument("--repo", required=True, help="https://github.com/owner/repo")
    p.add_argument("--sha", required=True, help="full 40-character commit SHA")
    p.add_argument("--build-id", help="unique id for this build (default: timestamp + short SHA)")
    p.add_argument("--base-image", default=DEFAULT_BASE_IMAGE,
                   help=f"base image (env HEADS_UP_BASE_IMAGE, default {DEFAULT_BASE_IMAGE})")
    p.add_argument("--registry", default=DEFAULT_REGISTRY,
                   help="push here when the build passes (env HEADS_UP_REGISTRY; default: don't push)")
    p.add_argument("--bundle-dir", type=Path, default=DEFAULT_BUNDLE_DIR,
                   help="organizer copy of the participant bundle (judge + baseline bot)")
    p.add_argument("--smoke-deals", type=int, default=SMOKE_DEALS, help=f"deals in the test match (default {SMOKE_DEALS})")
    p.add_argument("--max-image-mb", type=int, default=MAX_IMAGE_BYTES // 1024 ** 2)
    p.add_argument("--allow-local", action="store_true", help="accept a local git repo path as --repo (testing)")
    p.add_argument("--keep-workdir", action="store_true", help="keep the checked-out source for debugging")
    p.add_argument("--json-out", type=Path, help="also write the result JSON to this file")
    args = p.parse_args(argv)

    result = build_one(args.team, args.repo, args.sha, build_id=args.build_id, base_image=args.base_image,
                       registry=args.registry, bundle_dir=args.bundle_dir, smoke_deals=args.smoke_deals,
                       max_image_bytes=args.max_image_mb * 1024 ** 2, allow_local=args.allow_local,
                       keep_workdir=args.keep_workdir)
    text = json.dumps(asdict(result), indent=2)
    print(text)
    if args.json_out:
        args.json_out.write_text(text + "\n")
    return {"passed": 0, "failed": 1}.get(result.status, 2)


if __name__ == "__main__":
    sys.exit(main())
