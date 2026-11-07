"""
scheduler.py - runs a round-robin tournament as Kubernetes Jobs on k3s.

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
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime
from itertools import combinations
from pathlib import Path
from typing import Optional
from urllib.parse import urlsplit, urlunsplit

import psycopg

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
DEFAULT_POLL = 5.0              # seconds between checks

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
    value = os.environ.get(name)
    if not value:
        raise SchedulerError(f"{name} is not set (did you `set -a; source build.env; set +a`?)")
    return value


def judge_image() -> str:
    image = env_required("JUDGE_IMAGE")
    if "@sha256:" not in image:
        raise SchedulerError(f"JUDGE_IMAGE must be pinned by digest (...@sha256:...), got {image!r}")
    return image


def connect() -> psycopg.Connection:
    try:
        conn = psycopg.connect(env_required("DATABASE_URL"), autocommit=True)
    except psycopg.OperationalError as exc:
        raise SchedulerError(f"cannot connect to Postgres: {exc}") from None
    if conn.execute("SELECT to_regclass('public.matches')").fetchone()[0] is None:
        raise SchedulerError("the tournament tables don't exist; run build-pipeline/schema.sql first")
    return conn


# ---------------------------------------------------------------------------
# kubectl
# ---------------------------------------------------------------------------

def kubectl(*args: str, stdin: Optional[str] = None, check: bool = True) -> subprocess.CompletedProcess:
    proc = subprocess.run(["kubectl", *args], input=stdin, capture_output=True, text=True)
    if check and proc.returncode != 0:
        raise SchedulerError(f"kubectl {' '.join(args[:3])} failed: {proc.stderr.strip()}")
    return proc


def kube_json(*args: str) -> dict:
    return json.loads(kubectl(*args, "-o", "json").stdout)


def kube_apply(obj: dict) -> None:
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
    return subprocess.run(["sudo", "-n", "k3s", "crictl", *args], capture_output=True, text=True, check=check)


def image_present(image: str) -> bool:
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
    rows = conn.execute(
        "SELECT agent1_image FROM matches WHERE run_id = %s UNION "
        "SELECT agent2_image FROM matches WHERE run_id = %s", (run_id, run_id)).fetchall()
    return [judge_image()] + sorted(r[0] for r in rows)


def cmd_prepull(args: argparse.Namespace) -> int:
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
    run_id: int
    name: str
    num_deals: int
    status: str


def get_run(conn: psycopg.Connection, name: str) -> Run:
    row = conn.execute("SELECT run_id, name, num_deals, status FROM tournament_runs WHERE name = %s",
                       (name,)).fetchone()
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
        return (self.match_id, self.half)

    @property
    def label(self) -> str:
        return f"m{self.match_id} h{self.half} ({self.agent1_slug} vs {self.agent2_slug})"


def load_halves(conn: psycopg.Connection, run_id: int) -> list[Half]:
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
    kubectl("delete", "job", "-n", NAMESPACE, name, "--wait=false", "--ignore-not-found", check=False)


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
    counts = dict(conn.execute("SELECT status, count(*) FROM matches WHERE run_id = %s GROUP BY status",
                               (run_id,)).fetchall())
    total = sum(counts.values())
    finished = counts.get("done", 0) + counts.get("failed", 0)
    return (f"[{datetime.now():%H:%M:%S}] matches {finished}/{total} finished "
            f"({counts.get('done', 0)} played, {counts.get('failed', 0)} by forfeit) | {active} pod(s) running")


def cmd_run(args: argparse.Namespace) -> int:
    judge = judge_image()
    conn = connect()
    run = get_run(conn, args.run)
    if run.status == "cancelled":
        raise SchedulerError(f"run {run.name!r} was cancelled")
    if kubectl("get", "secret", "-n", NAMESPACE, DB_SECRET, check=False).returncode != 0:
        raise SchedulerError(f"secret {DB_SECRET} not found in namespace {NAMESPACE}; run: scheduler.py setup")

    # Every image must already be in k3s: pods never pull from the registry.
    if not args.skip_image_check:
        missing = ensure_images(run_images(conn, run.run_id), pull=True)
        if missing:
            raise SchedulerError(f"{len(missing)} image(s) are not in k3s; fix them or rerun prepull")

    conn.execute("UPDATE tournament_runs SET status = 'running' WHERE run_id = %s AND status <> 'running'",
                 (run.run_id,))
    log_dir = Path(args.log_dir) / run.name

    stop = {"now": False}

    def on_signal(signum, _frame):
        stop["now"] = True
    signal.signal(signal.SIGINT, on_signal)
    signal.signal(signal.SIGTERM, on_signal)

    print(f"run {run.name!r}: up to {args.parallel} pods at once, {args.max_attempts} attempts per half; "
          f"logs in {log_dir}/", flush=True)
    last_progress, last_progress_at = "", 0.0

    while not stop["now"]:
        try:
            conn.execute("SELECT 1")
        except psycopg.OperationalError:
            print("lost the Postgres connection; reconnecting ...", flush=True)
            time.sleep(args.poll)
            conn = connect()
            continue

        jobs = list_jobs(run.run_id)

        # 1. Finished Jobs (and pods that can never start): reconcile, keep logs, delete.
        for job in jobs.values():
            stuck = "" if job.finished else fatal_wait(job.pod)
            if not job.finished and not stuck:
                continue
            save_logs(job, log_dir)
            if stuck or not job.succeeded:
                reason = stuck or "; ".join(p for p in (job.reason, describe_pod_failure(job.pod)) if p)
                record_infra_failure(conn, job.key, reason or "the pod failed")
            delete_job(job.name)
            print(f"  m{job.key[0]} h{job.key[1]} {job.name}: {half_outcome(conn, job.key)}", flush=True)
        active_keys = {j.key for j in jobs.values() if not j.finished and not fatal_wait(j.pod)}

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
            if h.match_status in FINISHED_MATCH or h.key in active_keys:
                return False
            return h.status == "pending" or (
                h.status == "failed" and not h.failed_agent and h.attempts < args.max_attempts)

        # Fresh halves first, so a half that keeps failing can't starve the rest.
        launchable = sorted((h for h in halves if ready(h)), key=lambda h: (h.status == "failed", h.key))
        slots = max(0, args.parallel - len(active_keys))
        for h in launchable[:slots]:
            if h.status == "failed":
                # Back to 'pending' for the new launch. If this pod also dies before
                # the judge claims the half, record_infra_failure() then counts the
                # attempt (the judge counts it itself when it does claim the half).
                conn.execute("UPDATE half_results SET status = 'pending' WHERE match_id = %s AND half = %s "
                             "AND status = 'failed' AND failed_agent IS NULL", h.key)
            manifest = build_job(run.run_id, h, judge, args.deadline)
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
        time.sleep(args.poll)

    if stop["now"]:
        print("\nstopped. Jobs already started keep running; run this command again to pick them up.")
        return 130

    open_matches = conn.execute(
        "SELECT count(*) FROM matches WHERE run_id = %s AND status NOT IN ('done', 'failed')",
        (run.run_id,)).fetchone()[0]
    if open_matches == 0:
        conn.execute("UPDATE tournament_runs SET status = 'done', finished_at = now() WHERE run_id = %s",
                     (run.run_id,))
        print(f"\nrun {run.name!r} finished. Standings: python scheduler.py standings {run.name}")
        return 0
    print(f"\n{open_matches} match(es) could not be finished (a half failed {args.max_attempts} times "
          f"with no bot to blame). See: python scheduler.py status {run.name}")
    print(f"After fixing the cause, retry with: python scheduler.py run {run.name} "
          f"--max-attempts {args.max_attempts + 2}")
    return 1


# ---------------------------------------------------------------------------
# status, standings, cancel, print-job
# ---------------------------------------------------------------------------

def cmd_status(args: argparse.Namespace) -> int:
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
    conn = connect()
    get_run(conn, args.run)
    rows = conn.execute(
        "SELECT team_name, matches_played, wins, chops, losses, points, avg_bb_per_deal "
        "FROM standings WHERE run_name = %s", (args.run,)).fetchall()
    print(f"{'#':>3}  {'TEAM':30} {'PLAYED':>6} {'W':>4} {'C':>4} {'L':>4} {'POINTS':>7} {'BB/DEAL':>8}")
    for i, (team, played, w, c, l, pts, bb) in enumerate(rows, 1):
        print(f"{i:>3}  {team[:30]:30} {played:>6} {w:>4} {c:>4} {l:>4} {pts:>7} {bb if bb is not None else '':>8}")
    return 0


def cmd_cancel(args: argparse.Namespace) -> int:
    conn = connect()
    run = get_run(conn, args.run)
    kubectl("delete", "jobs", "-n", NAMESPACE, "-l", f"{L_RUN}={run.run_id}", "--wait=false", check=False)
    conn.execute("UPDATE tournament_runs SET status = 'cancelled' WHERE run_id = %s", (run.run_id,))
    print(f"run {run.name!r} cancelled and its Jobs deleted")
    return 0


def cmd_print_job(args: argparse.Namespace) -> int:
    conn = connect()
    run = get_run(conn, args.run)
    for h in load_halves(conn, run.run_id):
        if h.key == (args.match_id, args.half):
            print(json.dumps(build_job(run.run_id, h, judge_image(), args.deadline), indent=2))
            return 0
    raise SchedulerError(f"no half {args.half} of match {args.match_id} in run {run.name!r}")


# ---------------------------------------------------------------------------
# Command line
# ---------------------------------------------------------------------------

def build_parser() -> argparse.ArgumentParser:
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

    r = sub.add_parser("run", help="play every half of a run (resumable)")
    r.add_argument("run")
    r.add_argument("--parallel", type=int, default=DEFAULT_PARALLEL,
                   help=f"pods at once (default {DEFAULT_PARALLEL}; each uses 3 CPUs)")
    r.add_argument("--max-attempts", type=int, default=DEFAULT_MAX_ATTEMPTS,
                   help=f"launches per half when no bot is to blame (default {DEFAULT_MAX_ATTEMPTS})")
    r.add_argument("--deadline", type=int, default=DEFAULT_DEADLINE,
                   help=f"seconds before a half's pod is killed (default {DEFAULT_DEADLINE})")
    r.add_argument("--poll", type=float, default=DEFAULT_POLL, help="seconds between checks")
    r.add_argument("--log-dir", default=str(HERE / "match-logs"), help="where pod logs are kept")
    r.add_argument("--skip-image-check", action="store_true", help="don't check/pull images first")
    r.set_defaults(func=cmd_run)

    for name, func, help_ in (("status", cmd_status, "progress and failures"),
                              ("standings", cmd_standings, "the leaderboard"),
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
    args = build_parser().parse_args(argv)
    if getattr(args, "parallel", 1) < 1:
        print("--parallel must be at least 1")
        return 2
    try:
        return args.func(args)
    except SchedulerError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
