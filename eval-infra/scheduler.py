"""
scheduler.py - runs a poker bot tournament as Kubernetes Jobs on k3s.

Two formats are supported:
    round robin   every pair of agents plays once (`create` + `run`)
    Swiss         8 rounds where agents with similar scores meet, then a
                  round robin final for the top 8 (`swiss`, see below)

Every pairing of two agents is one MATCH, and every match has two HALVES
(the seats swap between them). Each half runs as its own Kubernetes Job,
in one pod with three containers:

    agent1   the first bot's image (by digest), listening on $PORT
    agent2   the second bot's image, on a different $PORT
    judge    judge-core.py: plays the half against both bots over localhost
             and saves the result (and the match verdict) in Postgres

The agents are "native sidecars" (init containers with restartPolicy:
Always). Kubernetes starts them before the judge and stops them by itself
when the judge exits, so the Job ends as soon as the half is over.

What the scheduler does, and what the judge does
------------------------------------------------
    scheduler                              judge (inside the pod)
    ---------                              ----------------------
    creates the run, matches (with the     reads the seed, claims the half,
    secret seed) and half_results rows     plays it, saves it, decides the match
    starts one Job per half
    notices pods that died without         (couldn't report: killed, out of
    reporting, records why, retries them    memory, deadline, image missing)
    saves each pod's logs, deletes the Job

Postgres is the single source of truth, so the scheduler can be stopped
(Ctrl-C) and started again at any time: it picks up the Jobs that are still
running and carries on.

Commands
--------
    python scheduler.py setup                  namespace, NetworkPolicy, DB secret (once)
    python scheduler.py create final           make the run + every pairing of active agents
    python scheduler.py prepull final          pull the judge and every agent image into k3s
    python scheduler.py run final              play every half; returns when the run is finished
    python scheduler.py status final           progress, failures, running Jobs
    python scheduler.py standings final        the leaderboard
    python scheduler.py cancel final           stop every Job of the run, mark it cancelled
    python scheduler.py print-job final --match-id 3 --half 1     show one Job's manifest

Swiss tournament (rules in swiss.py)
------------------------------------
    python scheduler.py swiss swiss-final                 freeze the field, then pair and play
                                                          round after round (resumable: just
                                                          run it again after Ctrl-C or a crash)
    python scheduler.py swiss-pairings swiss-final --dry-run   preview the next round (writes nothing)
    python scheduler.py swiss-standings swiss-final       the Swiss table
After the last round, `swiss` prints the exact `create --teams` and `run`
commands for the top-8 round robin final (a separate run, "<run>-top8").

Settings (environment variables; `set -a; source build.env; set +a`):
    DATABASE_URL        Postgres for the scheduler itself (e.g. on localhost)
    JUDGE_IMAGE         the judge image, pinned by digest (...@sha256:...)
    JUDGE_DATABASE_URL  optional: Postgres as the PODS reach it. By default it is
                        DATABASE_URL with localhost swapped for the node's IP.

Needs: Python 3.10+, `pip install "psycopg[binary]"`, kubectl pointed at the
cluster, and passwordless sudo for `k3s crictl` (only for prepull).
"""

from __future__ import annotations

import argparse
import base64
import json
import os
import random
import secrets
import signal
import subprocess
import sys
import time
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime
from itertools import combinations
from pathlib import Path
from typing import Optional
from urllib.parse import urlsplit, urlunsplit

import psycopg

import swiss   # the Swiss rules: ranking, byes, pairing (pure logic, no DB)

HERE = Path(__file__).resolve().parent
JUDGE_CORE = HERE / "judge-core.py"
BUNDLE_DIR = HERE.parent / "participant-bundle"   # judge_engine.py, game.py, evaluator.py

NAMESPACE = os.environ.get("MATCH_NAMESPACE", "poker-matches")
DB_SECRET = "judge-db"          # Secret holding DATABASE_URL for the judge container
APP_LABEL = "poker-match"
L_RUN, L_MATCH, L_HALF = "poker/run-id", "poker/match-id", "poker/half"

# Per-container resources. Agents get the same limits as the build's smoke
# test (SMOKE_CPUS=1, SMOKE_MEMORY=4g), with requests == limits so every bot
# gets a full, guaranteed core: the time bank is wall-clock, so this is fair.
AGENT_CPU, AGENT_MEMORY = "1", "4Gi"
AGENT_TMP_SIZE = "512Mi"        # same as the smoke test's tmpfs
JUDGE_CPU, JUDGE_MEMORY = "1", "1Gi"

# Each half gets two random ports from this range. A bot only learns its own
# port, so it can't simply guess the other bot's port and take it first.
PORT_RANGE = (20000, 60000)

DEFAULT_PARALLEL = 30           # pods at once: 30 x 3 CPUs = 90 of the VM's 96
DEFAULT_MAX_ATTEMPTS = 3        # launches per half before it needs a human
DEFAULT_DEADLINE = 900          # seconds before Kubernetes kills a half's pod
DEFAULT_POLL = 2.0              # seconds between checks
CLEANUP_WORKERS = 8             # threads saving logs / deleting finished Jobs

DEFAULT_SWISS_ROUNDS = 8        # Swiss rounds before the final
FINAL_SIZE = 8                  # how many Swiss leaders play the round robin final
SWISS_LOCK = 7301               # advisory-lock namespace: one `swiss` command per run at a time

# A pod stuck in one of these states will never start, so give up on it.
FATAL_WAIT_REASONS = {"ErrImagePull", "ImagePullBackOff", "InvalidImageName",
                      "CreateContainerConfigError", "CreateContainerError"}

FINISHED_MATCH = ("done", "failed")   # 'failed' = decided by a forfeit (it HAS a result)


class SchedulerError(Exception):
    """Something the operator has to fix (printed without a traceback)."""


# ---------------------------------------------------------------------------
# Settings
# ---------------------------------------------------------------------------

def env_required(name: str) -> str:
    """Read a required environment variable, or stop with a clear message."""
    value = os.environ.get(name)
    if not value:
        raise SchedulerError(f"{name} is not set (did you `set -a; source build.env; set +a`?)")
    return value


def judge_image() -> str:
    """The judge image from JUDGE_IMAGE; must be pinned by digest so every pod runs the same judge."""
    image = env_required("JUDGE_IMAGE")
    if "@sha256:" not in image:
        raise SchedulerError(f"JUDGE_IMAGE must be pinned by digest (...@sha256:...), got {image!r}")
    return image


def connect() -> psycopg.Connection:
    """Open an autocommit Postgres connection and check that the tournament tables exist."""
    try:
        conn = psycopg.connect(env_required("DATABASE_URL"), autocommit=True)
    except psycopg.OperationalError as exc:
        raise SchedulerError(f"cannot connect to Postgres: {exc}") from None
    if conn.execute("SELECT to_regclass('public.matches')").fetchone()[0] is None:
        raise SchedulerError("the tournament tables don't exist; run build-pipeline/schema.sql first")
    if conn.execute("SELECT to_regclass('public.swiss_entrants')").fetchone()[0] is None:
        raise SchedulerError("the Swiss tables don't exist; apply build-pipeline/migrate_swiss.sql "
                             "(it only adds things; back up with pg_dump first)")
    return conn


# ---------------------------------------------------------------------------
# kubectl
# ---------------------------------------------------------------------------

def kubectl(*args: str, stdin: Optional[str] = None, check: bool = True) -> subprocess.CompletedProcess:
    """Run a kubectl command and return the finished process (raises SchedulerError on failure if check=True)."""
    proc = subprocess.run(["kubectl", *args], input=stdin, capture_output=True, text=True)
    if check and proc.returncode != 0:
        raise SchedulerError(f"kubectl {' '.join(args[:3])} failed: {proc.stderr.strip()}")
    return proc


def kube_json(*args: str) -> dict:
    """Run a kubectl command with `-o json` and return the parsed output."""
    return json.loads(kubectl(*args, "-o", "json").stdout)


def kube_apply(obj: dict) -> None:
    """Create or update a Kubernetes object (`kubectl apply`) from a Python dict."""
    kubectl("apply", "-f", "-", stdin=json.dumps(obj))


def node_ip() -> str:
    """The (single) k3s node's internal IP: how pods reach services on the VM."""
    for node in kube_json("get", "nodes")["items"]:
        for addr in node["status"]["addresses"]:
            if addr["type"] == "InternalIP":
                return addr["address"]
    raise SchedulerError("could not find the node's InternalIP")


def pod_database_url() -> str:
    """Postgres as the pods see it: localhost on the VM is the node IP to a pod."""
    explicit = os.environ.get("JUDGE_DATABASE_URL")
    if explicit:
        return explicit
    url = urlsplit(env_required("DATABASE_URL"))
    if url.hostname not in ("localhost", "127.0.0.1", "::1"):
        return url.geturl()
    netloc = url.netloc.rsplit("@", 1)
    host_port = node_ip() + (f":{url.port}" if url.port else "")
    return urlunsplit(url._replace(netloc=f"{netloc[0]}@{host_port}" if len(netloc) == 2 else host_port))


# ---------------------------------------------------------------------------
# setup: namespace, NetworkPolicy, Secret
# ---------------------------------------------------------------------------

def cmd_setup(args: argparse.Namespace) -> int:
    """`setup`: create the namespace, the NetworkPolicy and the judge's DB secret (run once)."""
    db_url = pod_database_url()
    parsed = urlsplit(db_url)
    db_host, db_port = parsed.hostname, parsed.port or 5432
    if not db_host or not db_host.replace(".", "").isdigit():
        raise SchedulerError(f"the pods' Postgres host must be an IPv4 address (for the NetworkPolicy), "
                             f"got {db_host!r}; set JUDGE_DATABASE_URL")

    # "restricted" Pod Security: Kubernetes itself rejects any pod in this
    # namespace that runs as root, keeps capabilities, etc.
    kube_apply({
        "apiVersion": "v1", "kind": "Namespace",
        "metadata": {"name": NAMESPACE, "labels": {
            "pod-security.kubernetes.io/enforce": "restricted",
            "pod-security.kubernetes.io/enforce-version": "latest"}},
    })
    kube_apply({
        "apiVersion": "v1", "kind": "Secret", "type": "Opaque",
        "metadata": {"name": DB_SECRET, "namespace": NAMESPACE},
        "data": {"DATABASE_URL": base64.b64encode(db_url.encode()).decode()},
    })
    # Match pods talk to each other over localhost (not affected by this). The
    # only traffic allowed out of a pod is to Postgres; nothing may come in.
    # NOTE: the policy covers the whole pod, so the agents can also reach the
    # Postgres port; they just don't have the password (it is only in the
    # judge container's environment).
    kube_apply({
        "apiVersion": "networking.k8s.io/v1", "kind": "NetworkPolicy",
        "metadata": {"name": "match-pods", "namespace": NAMESPACE},
        "spec": {
            "podSelector": {},
            "policyTypes": ["Ingress", "Egress"],
            "ingress": [],
            "egress": [{"to": [{"ipBlock": {"cidr": f"{db_host}/32"}}],
                        "ports": [{"protocol": "TCP", "port": db_port}]}],
        },
    })
    print(f"namespace {NAMESPACE}: restricted pod security, NetworkPolicy, secret {DB_SECRET}")
    print(f"pods will reach Postgres at {db_host}:{db_port}")
    print("Postgres must accept connections from pods: see eval-infra/SCHEDULER.md, step 2.")
    return 0


# ---------------------------------------------------------------------------
# Images: pre-pull into k3s's containerd (pods use imagePullPolicy: IfNotPresent)
# ---------------------------------------------------------------------------

def crictl(*args: str, check: bool = False) -> subprocess.CompletedProcess:
    """Run `k3s crictl` (talks to k3s's container runtime) through passwordless sudo."""
    return subprocess.run(["sudo", "-n", "k3s", "crictl", *args], capture_output=True, text=True, check=check)


def image_present(image: str) -> bool:
    """True if k3s already has this image locally."""
    return crictl("inspecti", "-q", image).returncode == 0


def ensure_images(images: list[str], pull: bool) -> list[str]:
    """Return the images that are still missing (after pulling them if pull=True)."""
    missing = [img for img in images if not image_present(img)]
    if not missing or not pull:
        return missing
    token = subprocess.run(["gcloud", "auth", "print-access-token"],
                           capture_output=True, text=True)
    if token.returncode != 0:
        raise SchedulerError(f"gcloud auth print-access-token failed: {token.stderr.strip()}")
    creds = f"oauth2accesstoken:{token.stdout.strip()}"

    def pull_one(img: str) -> tuple[str, bool, str]:
        """Pull one image into k3s; returns (image, ok, error text)."""
        proc = crictl("pull", "--creds", creds, img)
        return img, proc.returncode == 0, (proc.stderr or proc.stdout).strip()

    print(f"pulling {len(missing)} image(s) into k3s ...", flush=True)
    still_missing = []
    # Agents share the base image's layers, so a few pulls at once is plenty.
    with ThreadPoolExecutor(max_workers=4) as pool:
        for img, ok, detail in pool.map(pull_one, missing):
            print(f"  {'ok    ' if ok else 'FAILED'} {img}" + ("" if ok else f"\n         {detail}"), flush=True)
            if not ok:
                still_missing.append(img)
    return still_missing


def run_images(conn: psycopg.Connection, run_id: int) -> list[str]:
    """Every image a run needs: the judge plus each agent image used by its matches."""
    rows = conn.execute(
        "SELECT agent1_image FROM matches WHERE run_id = %s UNION "
        "SELECT agent2_image FROM matches WHERE run_id = %s", (run_id, run_id)).fetchall()
    return [judge_image()] + sorted(r[0] for r in rows)


def cmd_prepull(args: argparse.Namespace) -> int:
    """`prepull`: pull the judge and every agent image of a run into k3s."""
    conn = connect()
    run = get_run(conn, args.run)
    images = run_images(conn, run.run_id)
    missing = ensure_images(images, pull=True)
    print(f"{len(images) - len(missing)}/{len(images)} images present in k3s")
    return 1 if missing else 0


# ---------------------------------------------------------------------------
# create: the run, its matches and their halves
# ---------------------------------------------------------------------------

@dataclass
class Run:
    """One row of tournament_runs."""
    run_id: int
    name: str
    num_deals: int
    status: str
    swiss_rounds: Optional[int]     # None = a round-robin run


def get_run(conn: psycopg.Connection, name: str) -> Run:
    """Look a run up by name; SchedulerError if it doesn't exist."""
    row = conn.execute("SELECT run_id, name, num_deals, status, swiss_rounds FROM tournament_runs "
                       "WHERE name = %s", (name,)).fetchone()
    if row is None:
        raise SchedulerError(f"no run named {name!r} (make it with: scheduler.py create {name})")
    return Run(*row)


def cmd_create(args: argparse.Namespace) -> int:
    """Create the run (if new) and every missing pairing of active agents.

    Safe to repeat: pairs that already have a match are skipped, so running
    it again after building a late team adds just that team's matches.
    """
    conn = connect()
    rng = random.SystemRandom()
    with conn.transaction():
        conn.execute(
            "INSERT INTO tournament_runs (name, num_deals, notes) VALUES (%s, %s, %s) "
            "ON CONFLICT (name) DO NOTHING",
            (args.run, args.num_deals, args.notes))
        run = get_run(conn, args.run)
        if run.status == "cancelled":
            raise SchedulerError(f"run {run.name!r} was cancelled; pick a new name")
        if run.swiss_rounds is not None:
            raise SchedulerError(f"run {run.name!r} is a Swiss run; its matches are made by "
                                 f"`scheduler.py swiss {run.name}`")
        if args.num_deals != run.num_deals:
            print(f"note: run {run.name!r} already exists with {run.num_deals} deals per half; keeping that")

        query = "SELECT agent_id, team_slug, image_digest FROM agents WHERE is_active"
        params: tuple = ()
        if args.teams:
            query += " AND team_slug = ANY(%s)"
            params = (args.teams,)
        agents = conn.execute(query + " ORDER BY agent_id", params).fetchall()
        if args.teams and len(agents) != len(set(args.teams)):
            found = {a[1] for a in agents}
            raise SchedulerError(f"not active agents: {', '.join(sorted(set(args.teams) - found))}")
        if len(agents) < 2:
            raise SchedulerError(f"need at least 2 active agents, found {len(agents)}")

        added = 0
        for a, b in combinations(agents, 2):
            if rng.random() < 0.5:   # who is "agent1" doesn't matter (seats swap), but don't make it the lower id
                a, b = b, a
            row = conn.execute(
                """
                INSERT INTO matches (run_id, agent1_id, agent2_id, agent1_image, agent2_image,
                                     match_seed, num_deals)
                VALUES (%s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT DO NOTHING
                RETURNING match_id
                """,
                (run.run_id, a[0], b[0], a[2], b[2], secrets.token_hex(16), run.num_deals),
            ).fetchone()
            if row:
                conn.execute("INSERT INTO half_results (match_id, half) VALUES (%s, 1), (%s, 2)",
                             (row[0], row[0]))
                added += 1
        if added and run.status == "done":
            conn.execute("UPDATE tournament_runs SET status = 'pending', finished_at = NULL WHERE run_id = %s",
                         (run.run_id,))
        total = conn.execute("SELECT count(*) FROM matches WHERE run_id = %s", (run.run_id,)).fetchone()[0]

    print(f"run {run.name!r} (id {run.run_id}): {len(agents)} agents, "
          f"{added} new match(es), {total} in total, {run.num_deals} deals per half")
    return 0


# ---------------------------------------------------------------------------
# The Job for one half
# ---------------------------------------------------------------------------

@dataclass
class Half:
    match_id: int
    half: int
    status: str
    failed_agent: Optional[str]
    attempts: int
    match_status: str
    agent1_image: str
    agent2_image: str
    agent1_slug: str
    agent2_slug: str

    @property
    def key(self) -> tuple[int, int]:
        """(match_id, half): identifies this half."""
        return (self.match_id, self.half)

    @property
    def label(self) -> str:
        """A short readable name for log lines, e.g. 'm3 h1 (alpha vs beta)'."""
        return f"m{self.match_id} h{self.half} ({self.agent1_slug} vs {self.agent2_slug})"


def load_halves(conn: psycopg.Connection, run_id: int) -> list[Half]:
    """Every half of a run, with its match's status, images and team slugs."""
    rows = conn.execute(
        """
        SELECT h.match_id, h.half, h.status, h.failed_agent, h.attempts, m.status,
               m.agent1_image, m.agent2_image, a1.team_slug, a2.team_slug
          FROM half_results h
          JOIN matches m ON m.match_id = h.match_id
          JOIN agents a1 ON a1.agent_id = m.agent1_id
          JOIN agents a2 ON a2.agent_id = m.agent2_id
         WHERE m.run_id = %s
         ORDER BY h.match_id, h.half
        """, (run_id,)).fetchall()
    return [Half(*r) for r in rows]


def agent_container(name: str, image: str, port: int, token: str) -> dict:
    """The container spec for one bot (a native sidecar of the judge)."""
    return {
        "name": name,
        "image": image,
        "imagePullPolicy": "IfNotPresent",
        # restartPolicy: Always on an init container = a native sidecar: it starts
        # before the judge and is stopped automatically when the judge exits.
        "restartPolicy": "Always",
        "env": [{"name": "PORT", "value": str(port)},
                {"name": "AGENT_TOKEN", "value": token}],
        "resources": {"requests": {"cpu": AGENT_CPU, "memory": AGENT_MEMORY},
                      "limits": {"cpu": AGENT_CPU, "memory": AGENT_MEMORY}},
        "securityContext": {"allowPrivilegeEscalation": False, "readOnlyRootFilesystem": True,
                            "capabilities": {"drop": ["ALL"]}},
        "volumeMounts": [{"name": f"{name}-tmp", "mountPath": "/tmp"}],
    }


def build_job(run_id: int, h: Half, judge: str, deadline: int) -> dict:
    """The Job manifest for one half. Every call makes new ports and tokens."""
    rng = random.SystemRandom()
    port1, port2 = rng.sample(range(*PORT_RANGE), 2)
    token1, token2 = secrets.token_urlsafe(24), secrets.token_urlsafe(24)
    name = f"r{run_id}-m{h.match_id}-h{h.half}-{secrets.token_hex(3)}"
    labels = {"app": APP_LABEL, L_RUN: str(run_id), L_MATCH: str(h.match_id), L_HALF: str(h.half)}

    def tmp(name_: str, size: str) -> dict:
        # Memory-backed like the smoke test's tmpfs; counts against the container's memory limit.
        """A memory-backed /tmp volume of the given size."""
        return {"name": name_, "emptyDir": {"medium": "Memory", "sizeLimit": size}}

    return {
        "apiVersion": "batch/v1",
        "kind": "Job",
        "metadata": {"name": name, "namespace": NAMESPACE, "labels": labels},
        "spec": {
            "backoffLimit": 0,                    # the scheduler decides about retries
            "activeDeadlineSeconds": deadline,    # a hung half is killed
            "ttlSecondsAfterFinished": 86400,     # safety net; the scheduler deletes Jobs itself
            "template": {
                "metadata": {"labels": labels},
                "spec": {
                    "restartPolicy": "Never",
                    "automountServiceAccountToken": False,
                    "enableServiceLinks": False,
                    "terminationGracePeriodSeconds": 5,
                    "securityContext": {"runAsNonRoot": True, "runAsUser": 10001, "runAsGroup": 10001,
                                        "seccompProfile": {"type": "RuntimeDefault"}},
                    "initContainers": [
                        agent_container("agent1", h.agent1_image, port1, token1),
                        agent_container("agent2", h.agent2_image, port2, token2),
                    ],
                    "containers": [{
                        "name": "judge",
                        "image": judge,
                        "imagePullPolicy": "IfNotPresent",
                        "env": [
                            {"name": "MATCH_ID", "value": str(h.match_id)},
                            {"name": "HALF", "value": str(h.half)},
                            {"name": "AGENT1_URL", "value": f"http://127.0.0.1:{port1}"},
                            {"name": "AGENT2_URL", "value": f"http://127.0.0.1:{port2}"},
                            {"name": "AGENT1_TOKEN", "value": token1},
                            {"name": "AGENT2_TOKEN", "value": token2},
                            {"name": "JOB_NAME", "value": name},
                            {"name": "DATABASE_URL", "valueFrom": {"secretKeyRef": {
                                "name": DB_SECRET, "key": "DATABASE_URL"}}},
                        ],
                        "resources": {"requests": {"cpu": JUDGE_CPU, "memory": JUDGE_MEMORY},
                                      "limits": {"cpu": JUDGE_CPU, "memory": JUDGE_MEMORY}},
                        "securityContext": {"allowPrivilegeEscalation": False, "readOnlyRootFilesystem": True,
                                            "capabilities": {"drop": ["ALL"]}},
                        "volumeMounts": [{"name": "judge-tmp", "mountPath": "/tmp"}],
                    }],
                    # Each container gets its OWN /tmp, so the bots can't read each other's files.
                    "volumes": [tmp("agent1-tmp", AGENT_TMP_SIZE), tmp("agent2-tmp", AGENT_TMP_SIZE),
                                tmp("judge-tmp", "64Mi")],
                },
            },
        },
    }


# ---------------------------------------------------------------------------
# Reading Jobs and pods
# ---------------------------------------------------------------------------

@dataclass
class JobInfo:
    name: str
    key: tuple[int, int]          # (match_id, half)
    finished: bool
    succeeded: bool
    reason: str                   # why it failed, if it did
    pod: Optional[dict]


def job_condition(job: dict) -> tuple[bool, bool, str]:
    """(finished, succeeded, reason) from the Job's status conditions."""
    for cond in job.get("status", {}).get("conditions") or []:
        if cond.get("status") != "True":
            continue
        if cond["type"] == "Complete":
            return True, True, ""
        if cond["type"] == "Failed":
            return True, False, f"{cond.get('reason', 'Failed')}: {cond.get('message', '')}".strip(": ")
    return False, False, ""


def container_states(pod: Optional[dict]) -> dict[str, dict]:
    """Map container name -> its status entry from the pod (init containers included)."""
    if not pod:
        return {}
    status = pod.get("status", {})
    return {c["name"]: c for c in (status.get("initContainerStatuses") or []) +
            (status.get("containerStatuses") or [])}


def describe_pod_failure(pod: Optional[dict]) -> str:
    """A short human reason from container states, e.g. 'judge OOMKilled (exit 137)'."""
    parts = []
    for name, cs in container_states(pod).items():
        state = cs.get("state", {})
        if "waiting" in state and state["waiting"].get("reason") in FATAL_WAIT_REASONS:
            parts.append(f"{name} {state['waiting']['reason']}: {state['waiting'].get('message', '')[:200]}")
        term = state.get("terminated") or cs.get("lastState", {}).get("terminated")
        if name == "judge" and term and term.get("exitCode", 0) != 0:
            parts.append(f"judge {term.get('reason', 'Error')} (exit {term.get('exitCode')})")
    return "; ".join(parts)


def fatal_wait(pod: Optional[dict]) -> str:
    """Non-empty if the pod can never start (bad image, missing secret, ...)."""
    for name, cs in container_states(pod).items():
        waiting = cs.get("state", {}).get("waiting") or {}
        if waiting.get("reason") in FATAL_WAIT_REASONS:
            return f"{name} {waiting['reason']}: {waiting.get('message', '')[:300]}"
    return ""


def list_jobs(run_id: int) -> dict[str, JobInfo]:
    """This run's Jobs, by name, each with its pod and whether it finished."""
    selector = f"{L_RUN}={run_id}"
    jobs = kube_json("get", "jobs", "-n", NAMESPACE, "-l", selector)["items"]
    pods = kube_json("get", "pods", "-n", NAMESPACE, "-l", selector)["items"]
    pod_by_job = {p["metadata"]["labels"].get("job-name"): p for p in pods}
    out = {}
    for job in jobs:
        meta = job["metadata"]
        finished, succeeded, reason = job_condition(job)
        key = (int(meta["labels"][L_MATCH]), int(meta["labels"][L_HALF]))
        out[meta["name"]] = JobInfo(meta["name"], key, finished, succeeded, reason, pod_by_job.get(meta["name"]))
    return out


def save_logs(job: JobInfo, log_dir: Path) -> None:
    """Keep each container's log next to the run (the pod is deleted afterwards)."""
    if not job.pod:
        return
    log_dir.mkdir(parents=True, exist_ok=True)
    pod_name = job.pod["metadata"]["name"]
    for container, tail in (("judge", "-1"), ("agent1", "300"), ("agent2", "300")):
        proc = kubectl("logs", "-n", NAMESPACE, pod_name, "-c", container, f"--tail={tail}", check=False)
        text = proc.stdout if proc.returncode == 0 else f"(no log: {proc.stderr.strip()})\n"
        (log_dir / f"{job.name}.{container}.log").write_text(text, encoding="utf-8")


def delete_job(name: str) -> None:
    """Delete a Job (and so its pod) without waiting for it to disappear."""
    kubectl("delete", "job", "-n", NAMESPACE, name, "--wait=false", "--ignore-not-found", check=False)


def archive_job(job: JobInfo, log_dir: Path) -> None:
    """Save a finished Job's logs, then delete it.

    This makes 4 slow kubectl calls, so the run loop hands it to a pool of
    background threads instead of waiting: the loop can keep launching pods
    meanwhile. It never touches Postgres (a DB connection must not be shared
    between threads; the loop records results itself before calling this).
    """
    save_logs(job, log_dir)
    delete_job(job.name)


# ---------------------------------------------------------------------------
# run: the dispatch loop
# ---------------------------------------------------------------------------

def record_infra_failure(conn: psycopg.Connection, key: tuple[int, int], reason: str) -> bool:
    """The pod ended but the judge never recorded an outcome (killed, out of
    memory, deadline, image missing, ...). Mark the half failed with NO blame
    so it is retried. If the judge never even claimed the half, count this
    launch as an attempt ourselves. Returns True if a row was changed."""
    cur = conn.execute(
        """
        UPDATE half_results
           SET status = 'failed', failed_agent = NULL, error = %s, finished_at = now(),
               attempts = attempts + CASE WHEN status = 'pending' THEN 1 ELSE 0 END
         WHERE match_id = %s AND half = %s AND status IN ('pending', 'running')
        """, (f"scheduler: {reason}", *key))
    return cur.rowcount > 0


def combine_match(match_id: int) -> str:
    """Re-run the judge's decide step locally (only needed if the pod saved its
    half but failed to write the verdict)."""
    env = {**os.environ, "PYTHONPATH": str(BUNDLE_DIR)}
    proc = subprocess.run([sys.executable, str(JUDGE_CORE), "combine", "--match-id", str(match_id)],
                          capture_output=True, text=True, env=env, cwd=BUNDLE_DIR)
    last = (proc.stdout.strip().splitlines() or [proc.stderr.strip()])[-1]
    return last if proc.returncode == 0 else f"combine failed: {proc.stderr.strip()[:300]}"


def half_outcome(conn: psycopg.Connection, key: tuple[int, int]) -> str:
    """One line describing how a half ended, plus the match verdict if it is decided."""
    row = conn.execute(
        "SELECT h.status, h.failed_agent, h.agent1_chips, h.error, m.status, m.verdict "
        "FROM half_results h JOIN matches m USING (match_id) WHERE h.match_id = %s AND h.half = %s",
        key).fetchone()
    status, failed_agent, chips, error, m_status, verdict = row
    if status == "done":
        text = f"done, agent1 {chips:+d} chips"
    elif failed_agent:
        text = f"{failed_agent} forfeited: {(error or '').splitlines()[0][:120] if error else ''}"
    else:
        text = f"FAILED (no blame, will retry): {(error or '').strip().splitlines()[-1][:160] if error else ''}"
    if m_status in FINISHED_MATCH:
        text += f"  -> match {verdict or 'BOTH_FORFEIT'}"
    return text


def decidable_but_open(halves: list[Half]) -> list[int]:
    """Matches whose halves are finished but whose verdict was never written."""
    by_match: dict[int, list[Half]] = {}
    for h in halves:
        by_match.setdefault(h.match_id, []).append(h)
    out = []
    for match_id, hs in by_match.items():
        if hs[0].match_status in FINISHED_MATCH:
            continue
        both_done = len(hs) == 2 and all(h.status == "done" for h in hs)
        blamed = any(h.status == "failed" and h.failed_agent for h in hs)
        if both_done or blamed:
            out.append(match_id)
    return out


def progress_line(conn: psycopg.Connection, run_id: int, active: int) -> str:
    """A timestamped one-line summary of how many matches of the run are finished."""
    counts = dict(conn.execute("SELECT status, count(*) FROM matches WHERE run_id = %s GROUP BY status",
                               (run_id,)).fetchall())
    total = sum(counts.values())
    finished = counts.get("done", 0) + counts.get("failed", 0)
    return (f"[{datetime.now():%H:%M:%S}] matches {finished}/{total} finished "
            f"({counts.get('done', 0)} played, {counts.get('failed', 0)} by forfeit) | {active} pod(s) running")


@dataclass
class LoopOptions:
    """Settings for run_loop(), from the command line (`run` and `swiss` share them)."""
    parallel: int
    max_attempts: int
    deadline: int
    poll: float
    log_dir: Path


def loop_options(args: argparse.Namespace) -> LoopOptions:
    """Collect the run-loop settings from parsed command-line options."""
    return LoopOptions(args.parallel, args.max_attempts, args.deadline, args.poll, Path(args.log_dir))


def check_cluster_ready() -> None:
    """Fail early if `scheduler.py setup` was never run (no DB secret for the judge)."""
    if kubectl("get", "secret", "-n", NAMESPACE, DB_SECRET, check=False).returncode != 0:
        raise SchedulerError(f"secret {DB_SECRET} not found in namespace {NAMESPACE}; run: scheduler.py setup")


def run_loop(run: Run, opts: LoopOptions, finish_run: bool = True) -> int:
    """Play every pending half of a run, and return when nothing is left to do.

    Each pass ("tick") of the loop:
      1. handles Jobs that finished (records pod failures, hands the Job to
         a background thread that saves its logs and deletes it),
      2. notices halves whose Job vanished,
      3. writes verdicts the judge couldn't write,
      4. launches new pods for ready halves, up to opts.parallel,
      5. prints progress, and stops when nothing is running or ready.

    It only launches halves that are still pending (or failed with no bot to
    blame), so it can be called again after new matches are added to the run.
    That is how `swiss` plays one round after another.

    finish_run=False leaves the run's status as 'running' at the end (used
    between Swiss rounds, since more matches will follow).

    Returns 0 when every match of the run is decided, 1 when some match
    could not be finished (a half failed opts.max_attempts times with no bot
    to blame), and 130 when stopped with Ctrl-C.
    """
    judge = judge_image()
    conn = connect()
    conn.execute("UPDATE tournament_runs SET status = 'running' WHERE run_id = %s AND status <> 'running'",
                 (run.run_id,))
    log_dir = opts.log_dir / run.name

    # Ctrl-C (or a kill) only sets a flag; the loop stops cleanly at the end
    # of the current tick. The old handlers are put back when we return.
    stop = {"now": False}

    def on_signal(signum, _frame):
        """Ctrl-C / SIGTERM handler: ask the loop to stop at the end of this tick."""
        stop["now"] = True
    old_handlers = {sig: signal.signal(sig, on_signal) for sig in (signal.SIGINT, signal.SIGTERM)}

    # Background threads that save logs and delete finished Jobs (see archive_job).
    cleanup_pool = ThreadPoolExecutor(max_workers=CLEANUP_WORKERS, thread_name_prefix="cleanup")
    cleaning: dict[str, Future] = {}   # Job name -> its cleanup task, while it runs
    handled: set[str] = set()          # Jobs already dealt with; they may still be listed
                                       # by Kubernetes for a while until deleted

    print(f"run {run.name!r}: up to {opts.parallel} pods at once, {opts.max_attempts} attempts per half; "
          f"logs in {log_dir}/", flush=True)
    last_progress, last_progress_at = "", 0.0

    try:
        while not stop["now"]:
            try:
                conn.execute("SELECT 1")
            except psycopg.OperationalError:
                print("lost the Postgres connection; reconnecting ...", flush=True)
                time.sleep(opts.poll)
                conn = connect()
                continue

            # 0. Report cleanup tasks that have finished (only errors are interesting).
            for name, task in list(cleaning.items()):
                if task.done():
                    del cleaning[name]
                    if task.exception() is not None:
                        print(f"  {name}: saving logs / deleting the Job failed: {task.exception()}", flush=True)

            jobs = list_jobs(run.run_id)

            # 1. Finished Jobs (and pods that can never start): record the
            #    outcome now, and let a background thread save logs and delete.
            for job in jobs.values():
                if job.name in handled:
                    continue
                stuck = "" if job.finished else fatal_wait(job.pod)
                if not job.finished and not stuck:
                    continue
                handled.add(job.name)
                if stuck or not job.succeeded:
                    reason = stuck or "; ".join(p for p in (job.reason, describe_pod_failure(job.pod)) if p)
                    record_infra_failure(conn, job.key, reason or "the pod failed")
                print(f"  m{job.key[0]} h{job.key[1]} {job.name}: {half_outcome(conn, job.key)}", flush=True)
                cleaning[job.name] = cleanup_pool.submit(archive_job, job, log_dir)
            active_keys = {j.key for j in jobs.values()
                           if j.name not in handled and not j.finished and not fatal_wait(j.pod)}

            halves = load_halves(conn, run.run_id)

            # 2. Halves the DB thinks are running but no Job is running (the
            #    scheduler was restarted after a Job vanished): treat as infra failures.
            for h in halves:
                if h.status == "running" and h.key not in active_keys:
                    if record_infra_failure(conn, h.key, "no Kubernetes Job is running this half"):
                        print(f"  {h.label}: orphaned (no Job); will retry", flush=True)

            # 3. Verdicts the judge couldn't write.
            for match_id in decidable_but_open(halves):
                print(f"  m{match_id}: deciding the match: {combine_match(match_id)}", flush=True)

            halves = load_halves(conn, run.run_id)

            # 4. Launch what is ready, up to the parallel limit.
            def ready(h: Half) -> bool:
                """True if this half should get a new pod now (pending, or a retryable failure)."""
                if h.match_status in FINISHED_MATCH or h.key in active_keys:
                    return False
                return h.status == "pending" or (
                    h.status == "failed" and not h.failed_agent and h.attempts < opts.max_attempts)

            # Fresh halves first, so a half that keeps failing can't starve the rest.
            launchable = sorted((h for h in halves if ready(h)), key=lambda h: (h.status == "failed", h.key))
            slots = max(0, opts.parallel - len(active_keys))
            for h in launchable[:slots]:
                if h.status == "failed":
                    # Back to 'pending' for the new launch. If this pod also dies before
                    # the judge claims the half, record_infra_failure() then counts the
                    # attempt (the judge counts it itself when it does claim the half).
                    conn.execute("UPDATE half_results SET status = 'pending' WHERE match_id = %s AND half = %s "
                                 "AND status = 'failed' AND failed_agent IS NULL", h.key)
                manifest = build_job(run.run_id, h, judge, opts.deadline)
                proc = kubectl("create", "-f", "-", stdin=json.dumps(manifest), check=False)
                if proc.returncode != 0:
                    print(f"  {h.label}: could not create the Job: {proc.stderr.strip()}", flush=True)
                    break   # probably the API server; try again next tick
                active_keys.add(h.key)
                retry = f" (retry, attempt {h.attempts + 1})" if h.status == "failed" else ""
                print(f"  {h.label}: started {manifest['metadata']['name']}{retry}", flush=True)

            # 5. Progress, and are we done?
            line = progress_line(conn, run.run_id, len(active_keys))
            if line.split("] ", 1)[1] != last_progress or time.monotonic() - last_progress_at > 60:
                print(line, flush=True)
                last_progress, last_progress_at = line.split("] ", 1)[1], time.monotonic()

            if not active_keys and not any(ready(h) for h in halves):
                break
            time.sleep(opts.poll)
    finally:
        # Let the background threads finish saving logs before we return.
        if any(not t.done() for t in cleaning.values()):
            print(f"saving the logs of {sum(not t.done() for t in cleaning.values())} finished Job(s) ...",
                  flush=True)
        cleanup_pool.shutdown(wait=True)
        for sig, handler in old_handlers.items():
            signal.signal(sig, handler)

    if stop["now"]:
        return 130

    open_matches = count_open_matches(conn, run.run_id)
    if open_matches == 0:
        if finish_run:
            conn.execute("UPDATE tournament_runs SET status = 'done', finished_at = now() WHERE run_id = %s",
                         (run.run_id,))
        return 0
    return 1


def count_open_matches(conn: psycopg.Connection, run_id: int) -> int:
    """Matches of the run that are not decided yet (not 'done' or 'failed')."""
    return conn.execute("SELECT count(*) FROM matches WHERE run_id = %s AND status NOT IN ('done', 'failed')",
                        (run_id,)).fetchone()[0]


def cmd_run(args: argparse.Namespace) -> int:
    """`run`: play every half of a run (resumable)."""
    judge_image()
    conn = connect()
    run = get_run(conn, args.run)
    if run.status == "cancelled":
        raise SchedulerError(f"run {run.name!r} was cancelled")
    check_cluster_ready()

    # Every image must already be in k3s: pods never pull from the registry.
    if not args.skip_image_check:
        missing = ensure_images(run_images(conn, run.run_id), pull=True)
        if missing:
            raise SchedulerError(f"{len(missing)} image(s) are not in k3s; fix them or rerun prepull")

    code = run_loop(run, loop_options(args))
    if code == 130:
        print("\nstopped. Jobs already started keep running; run this command again to pick them up.")
    elif code == 0:
        print(f"\nrun {run.name!r} finished. Standings: python scheduler.py standings {run.name}")
    else:
        print(f"\n{count_open_matches(conn, run.run_id)} match(es) could not be finished (a half failed "
              f"{args.max_attempts} times with no bot to blame). See: python scheduler.py status {run.name}")
        print(f"After fixing the cause, retry with: python scheduler.py run {run.name} "
              f"--max-attempts {args.max_attempts + 2}")
    return code


# ---------------------------------------------------------------------------
# status, standings, cancel, print-job
# ---------------------------------------------------------------------------

def cmd_status(args: argparse.Namespace) -> int:
    """`status`: progress, half counts and every failed half of a run."""
    conn = connect()
    run = get_run(conn, args.run)
    print(f"run {run.name!r} (id {run.run_id}): {run.status}, {run.num_deals} deals per half")
    print(progress_line(conn, run.run_id, sum(1 for j in list_jobs(run.run_id).values() if not j.finished)))
    halves = load_halves(conn, run.run_id)
    counts: dict[str, int] = {}
    for h in halves:
        counts[h.status] = counts.get(h.status, 0) + 1
    print("halves: " + ", ".join(f"{k} {v}" for k, v in sorted(counts.items())))

    problems = conn.execute(
        """
        SELECT h.match_id, h.half, h.attempts, h.failed_agent, h.error
          FROM half_results h JOIN matches m USING (match_id)
         WHERE m.run_id = %s AND h.status = 'failed'
         ORDER BY h.failed_agent NULLS FIRST, h.match_id, h.half
        """, (run.run_id,)).fetchall()
    if problems:
        print("\nfailed halves:")
        for match_id, half, attempts, failed_agent, error in problems:
            who = f"{failed_agent} forfeited" if failed_agent else f"no blame, {attempts} attempt(s)"
            first = (error or "").strip().splitlines()
            print(f"  m{match_id} h{half}: {who}: {first[0][:140] if first else ''}")
    return 0


def cmd_standings(args: argparse.Namespace) -> int:
    """`standings`: the leaderboard of a round-robin run (Swiss runs: the Swiss table)."""
    conn = connect()
    run = get_run(conn, args.run)
    if run.swiss_rounds is not None:
        # The standings view doesn't know about byes, so use the Swiss table.
        print_swiss_standings(conn, run)
        return 0
    rows = conn.execute(
        "SELECT team_name, matches_played, wins, chops, losses, points, avg_bb_per_deal "
        "FROM standings WHERE run_name = %s", (args.run,)).fetchall()
    print(f"{'#':>3}  {'TEAM':30} {'PLAYED':>6} {'W':>4} {'C':>4} {'L':>4} {'POINTS':>7} {'BB/DEAL':>8}")
    for i, (team, played, w, c, l, pts, bb) in enumerate(rows, 1):
        print(f"{i:>3}  {team[:30]:30} {played:>6} {w:>4} {c:>4} {l:>4} {pts:>7} {bb if bb is not None else '':>8}")
    return 0


def cmd_cancel(args: argparse.Namespace) -> int:
    """`cancel`: delete every Job of a run and mark it cancelled."""
    conn = connect()
    run = get_run(conn, args.run)
    kubectl("delete", "jobs", "-n", NAMESPACE, "-l", f"{L_RUN}={run.run_id}", "--wait=false", check=False)
    conn.execute("UPDATE tournament_runs SET status = 'cancelled' WHERE run_id = %s", (run.run_id,))
    print(f"run {run.name!r} cancelled and its Jobs deleted")
    return 0


def cmd_print_job(args: argparse.Namespace) -> int:
    """`print-job`: print the Job manifest one half would get (nothing is submitted)."""
    conn = connect()
    run = get_run(conn, args.run)
    for h in load_halves(conn, run.run_id):
        if h.key == (args.match_id, args.half):
            print(json.dumps(build_job(run.run_id, h, judge_image(), args.deadline), indent=2))
            return 0
    raise SchedulerError(f"no half {args.half} of match {args.match_id} in run {run.name!r}")


# ---------------------------------------------------------------------------
# Swiss tournament: swiss, swiss-pairings, swiss-standings
# ---------------------------------------------------------------------------
# The RULES (ranking, byes, pairing) live in swiss.py. This part only moves
# data between Postgres and those rules, and plays each round with run_loop().
#
# What is stored where (see build-pipeline/migrate_swiss.sql):
#   tournament_runs.swiss_rounds  the number of rounds (marks the run as Swiss)
#   swiss_entrants                the frozen field (agent + image), from round 1
#   matches.swiss_round           the round of each match
#   swiss_byes                    who sat out each round (1 point)
#   swiss_standings (view)        points incl. byes, bb/deal, W/C/L, ...
#
# Because all of this is in Postgres, `swiss` can be stopped at any moment
# and started again: it looks at the latest round in the database and
# carries on from there, never pairing a round twice.

# A match counts as decided when it is 'done', or 'failed' WITH a forfeiting
# agent. 'failed' without one is an unfinished infrastructure failure.
DECIDED_SQL = "(m.status = 'done' OR (m.status = 'failed' AND m.forfeited_agent IS NOT NULL))"


def get_swiss_run(conn: psycopg.Connection, name: str) -> Run:
    """Look up a run and make sure it is a Swiss run."""
    run = get_run(conn, name)
    if run.swiss_rounds is None:
        raise SchedulerError(f"run {name!r} is a round-robin run, not a Swiss run")
    return run


def create_swiss_run(conn: psycopg.Connection, name: str, rounds: int, num_deals: int,
                     notes: Optional[str]) -> Run:
    """Create the Swiss run if it is new, and return it.

    An existing run keeps its own number of rounds and deals per half (they
    can't change halfway through a tournament); a note says so if the
    command line asked for something else.
    """
    conn.execute(
        "INSERT INTO tournament_runs (name, num_deals, notes, swiss_rounds) VALUES (%s, %s, %s, %s) "
        "ON CONFLICT (name) DO NOTHING",
        (name, num_deals, notes, rounds))
    run = get_run(conn, name)
    if run.swiss_rounds is None:
        raise SchedulerError(f"run {name!r} already exists as a round-robin run; pick another name")
    if run.status == "cancelled":
        raise SchedulerError(f"run {name!r} was cancelled; pick a new name")
    if rounds != run.swiss_rounds:
        print(f"note: run {name!r} was created with {run.swiss_rounds} rounds; keeping that")
    if num_deals != run.num_deals:
        print(f"note: run {name!r} was created with {run.num_deals} deals per half; keeping that")
    return run


def active_agents(conn: psycopg.Connection, teams: Optional[list[str]]) -> list[tuple[int, str, str]]:
    """(agent_id, team_slug, image_digest) of every active agent, or only of
    the given team slugs (all of which must exist and be active)."""
    query = "SELECT agent_id, team_slug, image_digest FROM agents WHERE is_active"
    params: tuple = ()
    if teams:
        query += " AND team_slug = ANY(%s)"
        params = (teams,)
    agents = conn.execute(query + " ORDER BY agent_id", params).fetchall()
    if teams and len(agents) != len(set(teams)):
        found = {a[1] for a in agents}
        raise SchedulerError(f"not active agents: {', '.join(sorted(set(teams) - found))}")
    return agents


def freeze_entrants(conn: psycopg.Connection, run: Run, teams: Optional[list[str]]) -> int:
    """Save the field (agents and their images) the first time; return its size.

    Rule 1: the entrants are the active agents when round 1 is created, and
    later rounds use the same field even if is_active changes. So once the
    list is saved it is never changed again (and --teams is then ignored).
    """
    with conn.transaction():
        # Lock the run row so two commands can't freeze the field at once.
        conn.execute("SELECT 1 FROM tournament_runs WHERE run_id = %s FOR UPDATE", (run.run_id,))
        existing = conn.execute("SELECT count(*) FROM swiss_entrants WHERE run_id = %s",
                                (run.run_id,)).fetchone()[0]
        if existing:
            if teams:
                print(f"note: the field of {run.name!r} is already frozen ({existing} agents); ignoring --teams")
            return existing
        agents = active_agents(conn, teams)
        if len(agents) < 2:
            raise SchedulerError(f"need at least 2 active agents, found {len(agents)}")
        swiss.check_round_count(len(agents), run.swiss_rounds)   # before anything is saved
        for agent_id, _slug, image in agents:
            conn.execute("INSERT INTO swiss_entrants (run_id, agent_id, image_digest) VALUES (%s, %s, %s)",
                         (run.run_id, agent_id, image))
    print(f"froze the field of {run.name!r}: {len(agents)} agents")
    return len(agents)


def latest_round(conn: psycopg.Connection, run_id: int) -> int:
    """The highest Swiss round that has been paired (0 = none yet)."""
    return conn.execute(
        """
        SELECT GREATEST(
            (SELECT COALESCE(MAX(swiss_round), 0) FROM matches    WHERE run_id = %s),
            (SELECT COALESCE(MAX(round), 0)       FROM swiss_byes WHERE run_id = %s))
        """, (run_id, run_id)).fetchone()[0]


def undecided_matches(conn: psycopg.Connection, run_id: int, rnd: int) -> list[tuple]:
    """Matches of round `rnd` that are not decided yet: (match_id, slug1, slug2, status)."""
    return conn.execute(
        f"""
        SELECT m.match_id, a1.team_slug, a2.team_slug, m.status
          FROM matches m
          JOIN agents a1 ON a1.agent_id = m.agent1_id
          JOIN agents a2 ON a2.agent_id = m.agent2_id
         WHERE m.run_id = %s AND m.swiss_round = %s AND NOT {DECIDED_SQL}
         ORDER BY m.match_id
        """, (run_id, rnd)).fetchall()


def load_entrants(conn: psycopg.Connection, run_id: int) -> list[swiss.Entrant]:
    """The frozen field with everyone's results so far, ready for swiss.py.

    Points, bb/deal and byes come from the swiss_standings view. Opponents
    include EVERY Swiss match of the run, decided or not, so a pairing that
    exists can never be made again.
    """
    rows = conn.execute(
        "SELECT agent_id, team_slug, points, avg_bb_per_deal, byes FROM swiss_standings WHERE run_id = %s",
        (run_id,)).fetchall()
    entrants = {agent_id: swiss.Entrant(agent_id=agent_id, slug=slug, points=float(points),
                                        avg_bb=None if bb is None else float(bb), had_bye=byes > 0)
                for agent_id, slug, points, bb, byes in rows}
    for a1, a2 in conn.execute("SELECT agent1_id, agent2_id FROM matches "
                               "WHERE run_id = %s AND swiss_round IS NOT NULL", (run_id,)).fetchall():
        entrants[a1].opponents.add(a2)
        entrants[a2].opponents.add(a1)
    return list(entrants.values())


def plan_round(entrants: list[swiss.Entrant]) -> swiss.RoundPlan:
    """Pair a round with fresh randomness (tiebreaks and seats) from SystemRandom."""
    rng = random.SystemRandom()
    try:
        return swiss.plan_round(entrants, swiss.draw_tiebreaks(entrants, rng), rng)
    except swiss.SwissError as exc:
        raise SchedulerError(str(exc)) from None


def pair_and_save(conn: psycopg.Connection, run: Run, rnd: int) -> swiss.RoundPlan:
    """Pair round `rnd` and save it: its matches (with secret seeds), their
    half_results rows, and the bye. All in ONE transaction, so a crash can
    never leave a half-saved round behind.

    Safety checks inside the transaction (the run row is locked):
      * the round must not be paired already (never pair a round twice);
      * every match of the previous round must be decided (round barrier).
    """
    with conn.transaction():
        conn.execute("SELECT 1 FROM tournament_runs WHERE run_id = %s FOR UPDATE", (run.run_id,))
        if latest_round(conn, run.run_id) >= rnd:
            raise SchedulerError(f"round {rnd} of {run.name!r} is already paired")
        if rnd > 1 and undecided_matches(conn, run.run_id, rnd - 1):
            raise SchedulerError(f"round {rnd - 1} is not fully decided yet; can't pair round {rnd}")

        plan = plan_round(load_entrants(conn, run.run_id))
        images = dict(conn.execute("SELECT agent_id, image_digest FROM swiss_entrants WHERE run_id = %s",
                                   (run.run_id,)).fetchall())
        for a, b in plan.pairs:
            match_id = conn.execute(
                """
                INSERT INTO matches (run_id, agent1_id, agent2_id, agent1_image, agent2_image,
                                     match_seed, num_deals, swiss_round)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                RETURNING match_id
                """,
                (run.run_id, a.agent_id, b.agent_id, images[a.agent_id], images[b.agent_id],
                 secrets.token_hex(16), run.num_deals, rnd),
            ).fetchone()[0]
            conn.execute("INSERT INTO half_results (match_id, half) VALUES (%s, 1), (%s, 2)",
                         (match_id, match_id))
        if plan.bye is not None:
            conn.execute("INSERT INTO swiss_byes (run_id, round, agent_id) VALUES (%s, %s, %s)",
                         (run.run_id, rnd, plan.bye.agent_id))
        conn.execute("UPDATE tournament_runs SET status = 'running', finished_at = NULL WHERE run_id = %s",
                     (run.run_id,))
    return plan


def fmt_bb(bb: Optional[float]) -> str:
    """bb/deal for printing: 3 decimals with a sign, or '-' if nothing was played yet."""
    return "-" if bb is None else f"{bb:+.3f}"


def print_round(plan: swiss.RoundPlan, rnd: int, total: int) -> None:
    """Print a round's pairings, top table first, with each agent's rank and score."""
    rank = {e.agent_id: i for i, e in enumerate(plan.ranked, 1)}

    def who(e: swiss.Entrant) -> str:
        """One side of a pairing, e.g. '#3 alpha (2 pts, +0.120)'."""
        return f"#{rank[e.agent_id]} {e.slug} ({e.points:g} pts, {fmt_bb(e.avg_bb)})"

    print(f"\nround {rnd} of {total}: {len(plan.pairs)} match(es)"
          + (f", bye: {who(plan.bye)}" if plan.bye else ""))
    for warning in plan.warnings:
        print(f"  WARNING: {warning}")
    for table, (a, b) in enumerate(plan.pairs, 1):
        print(f"  {table:>3}. {who(a)}  vs  {who(b)}")


def swiss_rows(conn: psycopg.Connection, run_id: int) -> list[tuple]:
    """swiss_standings rows: (agent_id, slug, team, points, bb, played, W, C, L, forfeits, byes, tiebreak)."""
    return conn.execute(
        "SELECT agent_id, team_slug, team_name, points, avg_bb_per_deal, matches_played, "
        "       wins, chops, losses, forfeits, byes, final_tiebreak "
        "FROM swiss_standings WHERE run_id = %s", (run_id,)).fetchall()


def ranked_rows(rows: list[tuple]) -> tuple[list[tuple], bool]:
    """Sort swiss_standings rows best-first, the same way the rules rank.

    After the last round every entrant has a saved final_tiebreak, which
    decides exact ties. Before that there is no draw yet, so tied agents are
    listed alphabetically and share a rank. Returns (rows, final) where
    final says whether the saved draw was used.
    """
    final = bool(rows) and all(r[11] is not None for r in rows)

    def bb(r: tuple) -> float:
        """A row's bb/deal for sorting (no played matches counts as 0)."""
        return 0.0 if r[4] is None else float(r[4])

    rows = sorted(rows, key=lambda r: (-float(r[3]), -bb(r), r[11] if final else 0.0, r[1]))
    return rows, final


def print_swiss_standings(conn: psycopg.Connection, run: Run) -> list[tuple]:
    """Print the Swiss table and return its rows, best first."""
    rows, final = ranked_rows(swiss_rows(conn, run.run_id))
    rnd = latest_round(conn, run.run_id)
    open_now = len(undecided_matches(conn, run.run_id, rnd)) if rnd else 0
    state = (f"round {rnd} of {run.swiss_rounds}" + (f", {open_now} match(es) still open" if open_now else
                                                      ", complete")) if rnd else "not started"
    print(f"\nSwiss standings: {run.name} ({state})")
    print(f"{'RANK':>5}  {'TEAM':30} {'POINTS':>6} {'BB/DEAL':>8} {'W':>3} {'C':>3} {'L':>3} "
          f"{'FORF':>4} {'BYES':>4} {'PLAYED':>6}")
    prev_key, prev_rank = None, 0
    for i, (_aid, slug, team, pts, bb, played, w, c, l, forf, byes, _tb) in enumerate(rows, 1):
        # Before the final draw, agents with exactly the same score share a rank ("=").
        key = (float(pts), 0.0 if bb is None else float(bb))
        shared = not final and key == prev_key
        rank_txt = f"={prev_rank}" if shared else str(i)
        if not shared:
            prev_rank = i
        prev_key = key
        print(f"{rank_txt:>5}  {team[:30]:30} {float(pts):>6g} {fmt_bb(None if bb is None else float(bb)):>8} "
              f"{w:>3} {c:>3} {l:>3} {forf:>4} {byes:>4} {played:>6}")
    print("(forfeits are also counted as losses; a bye is worth 1 point)")
    return rows


def finish_swiss(conn: psycopg.Connection, run: Run) -> None:
    """After the last round: draw the final tiebreak once, print the
    standings, and print the commands for the top-8 round robin final."""
    rng = random.SystemRandom()
    with conn.transaction():
        # Drawn only once: rows that already have a draw keep it, so the
        # top-8 cut can never change when this is run again.
        missing = conn.execute("SELECT agent_id FROM swiss_entrants WHERE run_id = %s AND final_tiebreak IS NULL "
                               "FOR UPDATE", (run.run_id,)).fetchall()
        for (agent_id,) in missing:
            conn.execute("UPDATE swiss_entrants SET final_tiebreak = %s WHERE run_id = %s AND agent_id = %s",
                         (rng.random(), run.run_id, agent_id))
        conn.execute("UPDATE tournament_runs SET status = 'done', finished_at = COALESCE(finished_at, now()) "
                     "WHERE run_id = %s", (run.run_id,))

    rows = print_swiss_standings(conn, run)
    size = min(FINAL_SIZE, len(rows))
    top = rows[:size]

    # Was the random draw needed to decide who gets the last final spot?
    if len(rows) > size:
        def score(r: tuple) -> tuple[float, float]:
            """(points, bb/deal) of a row: what decides places before the random draw."""
            return float(r[3]), 0.0 if r[4] is None else float(r[4])
        cut_score = score(rows[size - 1])
        tied = [r for r in rows if score(r) == cut_score]
        if score(rows[size]) == cut_score:
            print(f"\nRANDOM DRAW for place {size}: these agents are tied on points and bb/deal; "
                  f"the smaller draw ranks higher:")
            for r in tied:
                place = rows.index(r) + 1
                print(f"  {r[1]:30} draw {r[11]:.6f}  -> place {place}"
                      + ("  (in the final)" if place <= size else ""))

    # The final uses `create --teams`, which takes each team's CURRENT image
    # and needs it to be active. Warn if that differs from the Swiss.
    slugs = [r[1] for r in top]
    for agent_id, slug, active, current, frozen in conn.execute(
            "SELECT a.agent_id, a.team_slug, a.is_active, a.image_digest, e.image_digest "
            "FROM agents a JOIN swiss_entrants e ON e.agent_id = a.agent_id AND e.run_id = %s "
            "WHERE a.team_slug = ANY(%s)", (run.run_id, slugs)).fetchall():
        if not active:
            print(f"WARNING: {slug} is no longer active; `create --teams` will refuse it until it is re-activated")
        if current != frozen:
            print(f"WARNING: {slug} was rebuilt since the Swiss; the final would use its NEW image")

    final_name = f"{run.name}-top{size}"
    print(f"\nThe top {size} play a round robin final in a separate run ({final_name}).")
    print("Places 1-{0} come from that run's standings; places {1} and below are the Swiss ranks above.".format(
        size, size + 1))
    print("Commands:")
    print(f"  python scheduler.py create {final_name} --num-deals {run.num_deals} --teams {' '.join(slugs)}")
    print(f"  python scheduler.py run {final_name}")
    print(f"  python scheduler.py standings {final_name}")


def cmd_swiss(args: argparse.Namespace) -> int:
    """`swiss`: run a whole Swiss tournament, one round after another.

    Steps: create the run, freeze the field, pull every image, then repeat:
    play the latest round to the end (run_loop), check the round barrier,
    pair the next round. Resumable: run the same command again after Ctrl-C
    or a crash and it continues from the latest round in the database.
    """
    judge_image()                         # fail early if JUDGE_IMAGE is wrong
    conn = connect()
    run = create_swiss_run(conn, args.run, args.rounds, args.num_deals, args.notes)

    # Only one `swiss` command per run at a time (two would pair the same
    # round twice). A Postgres advisory lock is released automatically when
    # this process exits, even if it crashes.
    lock_conn = psycopg.connect(env_required("DATABASE_URL"), autocommit=True)
    try:
        if not lock_conn.execute("SELECT pg_try_advisory_lock(%s, %s)", (SWISS_LOCK, run.run_id)).fetchone()[0]:
            raise SchedulerError(f"another `swiss {run.name}` command is already running")
        return swiss_main(conn, run, args)
    finally:
        lock_conn.close()


def swiss_main(conn: psycopg.Connection, run: Run, args: argparse.Namespace) -> int:
    """The body of cmd_swiss, run while holding the per-run lock."""
    try:
        size = freeze_entrants(conn, run, args.teams)
        swiss.check_round_count(size, run.swiss_rounds)
    except swiss.SwissError as exc:
        raise SchedulerError(str(exc)) from None
    check_cluster_ready()
    total = run.swiss_rounds

    # Pull the judge and every entrant's image once, up front (pods never
    # pull from the registry), so later rounds don't have to check again.
    if not args.skip_image_check:
        images = [judge_image()] + sorted(r[0] for r in conn.execute(
            "SELECT DISTINCT image_digest FROM swiss_entrants WHERE run_id = %s", (run.run_id,)).fetchall())
        missing = ensure_images(images, pull=True)
        if missing:
            raise SchedulerError(f"{len(missing)} image(s) are not in k3s; fix them or rerun prepull")

    opts = loop_options(args)
    while True:
        rnd = latest_round(conn, run.run_id)

        # 1. Play the latest round to the end (does nothing if it is already done).
        if rnd > 0:
            print(f"\n=== round {rnd} of {total}: playing ===", flush=True)
            code = run_loop(run, opts, finish_run=False)
            if code == 130:
                print("\nstopped. Jobs already started keep running; run the same `swiss` command "
                      "again to continue from this round.")
                return 130

            # 2. Round barrier: every match of this round must be decided.
            stuck = undecided_matches(conn, run.run_id, rnd)
            if stuck:
                print(f"\nROUND {rnd} IS NOT FINISHED: {len(stuck)} match(es) could not be decided "
                      f"(a half failed {args.max_attempts} times with no bot to blame).")
                for match_id, s1, s2, status in stuck:
                    print(f"  m{match_id}: {s1} vs {s2} ({status})")
                print("A human must fix the cause before the next round is paired. Then:")
                print(f"  python scheduler.py status {run.name}          # see the errors")
                print(f"  python scheduler.py swiss {run.name} --max-attempts {args.max_attempts + 2}")
                return 1
            done, forfeits = conn.execute(
                "SELECT count(*) FILTER (WHERE status = 'done'), count(*) FILTER (WHERE status = 'failed') "
                "FROM matches WHERE run_id = %s AND swiss_round = %s", (run.run_id, rnd)).fetchone()
            print(f"round {rnd} of {total} complete: {done} played, {forfeits} decided by forfeit", flush=True)

        if rnd >= total:
            break

        # 3. Pair the next round (saved in one transaction) and loop to play it.
        plan = pair_and_save(conn, run, rnd + 1)
        print_round(plan, rnd + 1, total)

    finish_swiss(conn, run)
    return 0


def cmd_swiss_pairings(args: argparse.Namespace) -> int:
    """`swiss-pairings --dry-run`: show the next round's pairings. Writes nothing.

    Works before the run exists too (then it previews round 1 from the
    currently active agents). The random parts (round 1's order, tiebreaks
    between equal scores, seats) are drawn again when the round is really
    paired, so those can differ from this preview.
    """
    conn = connect()
    row = conn.execute("SELECT 1 FROM tournament_runs WHERE name = %s", (args.run,)).fetchone()
    run = get_swiss_run(conn, args.run) if row else None
    total = run.swiss_rounds if run else args.rounds
    rnd = latest_round(conn, run.run_id) if run else 0

    if rnd >= total:
        print(f"all {total} rounds of {args.run!r} are paired; nothing to preview")
        return 0
    if rnd > 0:
        open_matches = undecided_matches(conn, run.run_id, rnd)
        if open_matches:
            print(f"round {rnd} still has {len(open_matches)} undecided match(es); round {rnd + 1} "
                  "can only be paired once all of them are decided")
            return 1

    has_field = run is not None and conn.execute(
        "SELECT count(*) FROM swiss_entrants WHERE run_id = %s", (run.run_id,)).fetchone()[0] > 0
    if has_field:
        entrants = load_entrants(conn, run.run_id)
    else:
        # Not frozen yet: preview round 1 with the agents that would be frozen now.
        entrants = [swiss.Entrant(agent_id=a, slug=s) for a, s, _ in active_agents(conn, args.teams)]
        try:
            swiss.check_round_count(len(entrants), total)
        except swiss.SwissError as exc:
            raise SchedulerError(str(exc)) from None

    plan = plan_round(entrants)
    print(f"PREVIEW ONLY: nothing was saved. Random parts (round 1, ties, seats) are drawn again "
          f"when `swiss {args.run}` really pairs the round.")
    print_round(plan, rnd + 1, total)
    return 0


def cmd_swiss_standings(args: argparse.Namespace) -> int:
    """`swiss-standings`: print the Swiss table."""
    conn = connect()
    print_swiss_standings(conn, get_swiss_run(conn, args.run))
    return 0


# ---------------------------------------------------------------------------
# Command line
# ---------------------------------------------------------------------------

def build_parser() -> argparse.ArgumentParser:
    """All commands and their options."""
    p = argparse.ArgumentParser(description="Run the poker tournament as Kubernetes Jobs.")
    sub = p.add_subparsers(dest="command", required=True)

    sub.add_parser("setup", help="namespace, NetworkPolicy and DB secret").set_defaults(func=cmd_setup)

    c = sub.add_parser("create", help="create a run and its pairings (repeatable: adds missing pairs)")
    c.add_argument("run")
    c.add_argument("--num-deals", type=int, default=1000, help="deals per half (default 1000)")
    c.add_argument("--teams", nargs="+", metavar="SLUG", help="only these team slugs (default: all active)")
    c.add_argument("--notes")
    c.set_defaults(func=cmd_create)

    pp = sub.add_parser("prepull", help="pull the judge and the run's agent images into k3s")
    pp.add_argument("run")
    pp.set_defaults(func=cmd_prepull)

    def add_run_options(parser: argparse.ArgumentParser) -> None:
        """Options of the run loop, shared by `run` and `swiss`."""
        parser.add_argument("--parallel", type=int, default=DEFAULT_PARALLEL,
                            help=f"pods at once (default {DEFAULT_PARALLEL}; each uses 3 CPUs)")
        parser.add_argument("--max-attempts", type=int, default=DEFAULT_MAX_ATTEMPTS,
                            help=f"launches per half when no bot is to blame (default {DEFAULT_MAX_ATTEMPTS})")
        parser.add_argument("--deadline", type=int, default=DEFAULT_DEADLINE,
                            help=f"seconds before a half's pod is killed (default {DEFAULT_DEADLINE})")
        parser.add_argument("--poll", type=float, default=DEFAULT_POLL,
                            help=f"seconds between checks (default {DEFAULT_POLL:g})")
        parser.add_argument("--log-dir", default=str(HERE / "match-logs"), help="where pod logs are kept")
        parser.add_argument("--skip-image-check", action="store_true", help="don't check/pull images first")

    r = sub.add_parser("run", help="play every half of a run (resumable)")
    r.add_argument("run")
    add_run_options(r)
    r.set_defaults(func=cmd_run)

    sw = sub.add_parser("swiss", help="play a Swiss tournament round by round (resumable)")
    sw.add_argument("run")
    sw.add_argument("--rounds", type=int, default=DEFAULT_SWISS_ROUNDS,
                    help=f"Swiss rounds (default {DEFAULT_SWISS_ROUNDS}; fixed when the run is created)")
    sw.add_argument("--num-deals", type=int, default=1000,
                    help="deals per half (default 1000; fixed when the run is created)")
    sw.add_argument("--teams", nargs="+", metavar="SLUG",
                    help="only these team slugs (default: all active; only used when the field is frozen)")
    sw.add_argument("--notes")
    add_run_options(sw)
    sw.set_defaults(func=cmd_swiss)

    sp = sub.add_parser("swiss-pairings", help="preview the next Swiss round's pairings (writes nothing)")
    sp.add_argument("run")
    sp.add_argument("--dry-run", action="store_true",
                    help="accepted for clarity; this command never writes anything")
    sp.add_argument("--rounds", type=int, default=DEFAULT_SWISS_ROUNDS,
                    help="rounds, if the run doesn't exist yet (default %(default)s)")
    sp.add_argument("--teams", nargs="+", metavar="SLUG",
                    help="if the field isn't frozen yet: preview with only these team slugs")
    sp.set_defaults(func=cmd_swiss_pairings)

    for name, func, help_ in (("status", cmd_status, "progress and failures"),
                              ("standings", cmd_standings, "the leaderboard"),
                              ("swiss-standings", cmd_swiss_standings, "the Swiss table"),
                              ("cancel", cmd_cancel, "delete the run's Jobs and mark it cancelled")):
        s = sub.add_parser(name, help=help_)
        s.add_argument("run")
        s.set_defaults(func=func)

    j = sub.add_parser("print-job", help="print one half's Job manifest (nothing is submitted)")
    j.add_argument("run")
    j.add_argument("--match-id", type=int, required=True)
    j.add_argument("--half", type=int, choices=(1, 2), required=True)
    j.add_argument("--deadline", type=int, default=DEFAULT_DEADLINE)
    j.set_defaults(func=cmd_print_job)
    return p


def main(argv: Optional[list[str]] = None) -> int:
    """Parse the command line and run the chosen command; returns the exit code."""
    args = build_parser().parse_args(argv)
    if getattr(args, "parallel", 1) < 1:
        print("--parallel must be at least 1")
        return 2
    try:
        return args.func(args)
    except SchedulerError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        # Outside the run loop (e.g. while pairing). Database writes happen in
        # transactions, so an interrupted step saved nothing half-way.
        print("\ninterrupted; nothing was left half-saved. Run the same command again to continue.",
              file=sys.stderr)
        return 130


if __name__ == "__main__":
    sys.exit(main())
