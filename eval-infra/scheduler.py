"""
scheduler.py - runs a round-robin tournament as Kubernetes Jobs on k3s.

Every pairing of two agents is one MATCH, and every match has two HALVES
(the seats swap between them). Each half runs as THREE pods, each with its
own network stack, so one bot can't touch the other bot or the judge:

    <half>-agent1   pod: the first bot's image (by digest), on port 8080
    <half>-agent2   pod: the second bot's image, on port 8080
    <half>          Job (judge pod): judge-core.py plays the half against both
                    bots over the pod network and saves the result (and the
                    match verdict) in Postgres

plus two Services (<half>-agent1/2: a fixed IP for each bot that only ever
points at THAT half's bot pod) and two NetworkPolicies: the bots accept
traffic only from their own judge and can send nothing anywhere; the judge
can reach only its two bots and Postgres. Every object carries the label
poker/half-id=<half>, which is how they are found and deleted together.

The Job is created suspended. Once both bots have started, the scheduler
resumes it, so (as before) the judge always starts after the bots.

What the scheduler does, and what the judge does
------------------------------------------------
    scheduler                              judge (inside the pod)
    ---------                              ----------------------
    creates the run, matches (with the     reads the seed, claims the half,
    secret seed) and half_results rows     plays it, saves it, decides the match
    starts each half's objects, resumes
    the judge once both bots have started
    notices pods that died without         (couldn't report: killed, out of
    reporting, records why, retries them    memory, deadline, image missing)
    saves each pod's logs, deletes the half's objects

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
from dataclasses import dataclass, field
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
L_HALF_ID = "poker/half-id"     # = the Job's name; on every object of one half
L_ROLE = "poker/role"           # judge, agent1 or agent2 (pods and Services)
AGENTS = ("agent1", "agent2")

# Per-container resources. Agents get the same limits as the build's smoke
# test (SMOKE_CPUS=1, SMOKE_MEMORY=4g), with requests == limits so every bot
# gets a full, guaranteed core: the time bank is wall-clock, so this is fair.
AGENT_CPU, AGENT_MEMORY = "1", "4Gi"
AGENT_TMP_SIZE = "512Mi"        # same as the smoke test's tmpfs
JUDGE_CPU, JUDGE_MEMORY = "1", "1Gi"

# Every bot has its own pod (and network stack), so they all use the same port.
AGENT_PORT = 8080

DEFAULT_PARALLEL = 30           # halves at once: 30 x 3 CPUs = 90 of the VM's 96
DEFAULT_MAX_ATTEMPTS = 3        # launches per half before it needs a human
DEFAULT_DEADLINE = 900          # seconds before Kubernetes kills a half's judge
DEFAULT_START_TIMEOUT = 180     # seconds for both bot pods to start before the half is retried
DEFAULT_POLL = 5.0              # seconds between checks
PODS_PER_HALF = 3

# A pod stuck in one of these states will never start, so give up on it.
FATAL_WAIT_REASONS = {"ErrImagePull", "ImagePullBackOff", "InvalidImageName",
                      "CreateContainerConfigError", "CreateContainerError", "RunContainerError"}
# A container that "ended" for one of these reasons never actually ran.
NEVER_RAN_REASONS = {"StartError", "ContainerCannotRun"}

# Settings shared by every match pod.
POD_HARDENING = {
    "automountServiceAccountToken": False,   # no Kubernetes API access
    "enableServiceLinks": False,             # no env vars listing other halves' Services
    "terminationGracePeriodSeconds": 5,
    "securityContext": {"runAsNonRoot": True, "runAsUser": 10001, "runAsGroup": 10001,
                        "seccompProfile": {"type": "RuntimeDefault"}},
}
CONTAINER_HARDENING = {"allowPrivilegeEscalation": False, "readOnlyRootFilesystem": True,
                       "capabilities": {"drop": ["ALL"]}}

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
    # Default: no pod in the namespace may send or receive anything. Each half
    # then opens exactly judge <-> its own two bots (half_policies), and the
    # policy below lets judges (only) reach Postgres. Bots get nothing else.
    kube_apply({
        "apiVersion": "networking.k8s.io/v1", "kind": "NetworkPolicy",
        "metadata": {"name": "match-pods", "namespace": NAMESPACE},
        "spec": {"podSelector": {}, "policyTypes": ["Ingress", "Egress"], "ingress": [], "egress": []},
    })
    kube_apply({
        "apiVersion": "networking.k8s.io/v1", "kind": "NetworkPolicy",
        "metadata": {"name": "judge-postgres", "namespace": NAMESPACE},
        "spec": {
            "podSelector": {"matchLabels": {L_ROLE: "judge"}},
            "policyTypes": ["Egress"],
            "egress": [{"to": [{"ipBlock": {"cidr": f"{db_host}/32"}}],
                        "ports": [{"protocol": "TCP", "port": db_port}]}],
        },
    })
    print(f"namespace {NAMESPACE}: restricted pod security, NetworkPolicies, secret {DB_SECRET}")
    print(f"judges will reach Postgres at {db_host}:{db_port}; bots can reach nothing but their judge")
    print("Postgres must accept connections from pods: see eval-infra/SCHEDULER.md, step 2.")
    check_node_limits(DEFAULT_PARALLEL)
    return 0


def check_node_limits(parallel: int) -> None:
    """Warn about kubelet settings that let one bot hurt everyone else:
    no per-pod process limit (a fork bomb fills the node's process table),
    or too few pod slots for `parallel` halves of 3 pods each."""
    try:
        nodes = kube_json("get", "nodes")["items"]
    except SchedulerError as exc:
        print(f"WARNING: could not read the nodes to check kubelet limits: {exc}")
        return
    for node in nodes:
        name = node["metadata"]["name"]
        proc = kubectl("get", "--raw", f"/api/v1/nodes/{name}/proxy/configz", check=False)
        if proc.returncode != 0:
            print(f"WARNING: could not read node {name}'s kubelet config; check pod-max-pids by hand "
                  "(SCHEDULER.md, step 2b).")
            continue
        config = json.loads(proc.stdout).get("kubeletconfig", {})
        pids = config.get("podPidsLimit", -1)
        if not pids or pids <= 0:
            print(f"WARNING: node {name} has no per-pod process limit, so one bot's fork bomb can stall "
                  "every match on the node. Set kubelet-arg pod-max-pids (SCHEDULER.md, step 2b).")
        max_pods = config.get("maxPods", 110)
        if parallel * PODS_PER_HALF + 10 > max_pods:
            print(f"WARNING: node {name} allows {max_pods} pods; --parallel {parallel} needs "
                  f"{parallel * PODS_PER_HALF} plus system pods. Lower --parallel or raise max-pods.")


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


def half_name(run_id: int, h: Half) -> str:
    """A new, unique name for one launch of a half (Job, and prefix of its other objects)."""
    return f"r{run_id}-m{h.match_id}-h{h.half}-{secrets.token_hex(3)}"


def half_labels(run_id: int, h: Half, name: str) -> dict:
    return {"app": APP_LABEL, L_RUN: str(run_id), L_MATCH: str(h.match_id), L_HALF: str(h.half),
            L_HALF_ID: name}


def memory_tmp(name: str, size: str) -> dict:
    # Memory-backed like the smoke test's tmpfs; counts against the container's memory limit.
    return {"name": name, "emptyDir": {"medium": "Memory", "sizeLimit": size}}


def agent_service(name: str, labels: dict, role: str) -> dict:
    """A fixed address for one bot. It only ever sends traffic to the pod with
    THIS half's id and role, even if that pod dies and its IP is given to
    another pod, so the judge can't end up talking to some other bot."""
    return {
        "apiVersion": "v1", "kind": "Service",
        "metadata": {"name": f"{name}-{role}", "namespace": NAMESPACE, "labels": {**labels, L_ROLE: role}},
        "spec": {
            "type": "ClusterIP",
            "selector": {L_HALF_ID: name, L_ROLE: role},
            "ports": [{"name": "http", "protocol": "TCP", "port": AGENT_PORT, "targetPort": AGENT_PORT}],
        },
    }


def half_policies(name: str, labels: dict) -> list[dict]:
    """The two NetworkPolicies that let ONLY this half's judge talk to ONLY
    this half's bots. Together with the namespace's default deny (setup):
      * a bot accepts connections only from its own judge, on AGENT_PORT,
        and can't open any connection itself (no DNS, no Postgres, no other bot);
      * the judge can reach its own two bots (plus Postgres, from setup)."""
    agents = {"matchLabels": {L_HALF_ID: name},
              "matchExpressions": [{"key": L_ROLE, "operator": "In", "values": list(AGENTS)}]}
    judge = {"matchLabels": {L_HALF_ID: name, L_ROLE: "judge"}}
    port = [{"protocol": "TCP", "port": AGENT_PORT}]

    def policy(suffix: str, spec: dict) -> dict:
        return {"apiVersion": "networking.k8s.io/v1", "kind": "NetworkPolicy",
                "metadata": {"name": f"{name}-{suffix}", "namespace": NAMESPACE, "labels": labels},
                "spec": spec}

    return [
        policy("agents", {"podSelector": agents, "policyTypes": ["Ingress", "Egress"],
                          "ingress": [{"from": [{"podSelector": judge}], "ports": port}],
                          "egress": []}),
        policy("judge", {"podSelector": judge, "policyTypes": ["Egress"],
                         "egress": [{"to": [{"podSelector": agents}], "ports": port}]}),
    ]


def agent_pod(name: str, labels: dict, role: str, image: str, token: str, lifetime: int) -> dict:
    return {
        "apiVersion": "v1", "kind": "Pod",
        "metadata": {"name": f"{name}-{role}", "namespace": NAMESPACE, "labels": {**labels, L_ROLE: role}},
        "spec": {
            # Always: a bot that crashes is restarted (with back-off), as the old
            # sidecar containers were. The scheduler deletes the pod after the half.
            "restartPolicy": "Always",
            "activeDeadlineSeconds": lifetime,    # safety net if the scheduler is gone
            **POD_HARDENING,
            "containers": [{
                "name": "agent",
                "image": image,
                "imagePullPolicy": "IfNotPresent",
                "env": [{"name": "PORT", "value": str(AGENT_PORT)},
                        {"name": "AGENT_TOKEN", "value": token}],
                "ports": [{"name": "http", "containerPort": AGENT_PORT, "protocol": "TCP"}],
                "resources": {"requests": {"cpu": AGENT_CPU, "memory": AGENT_MEMORY},
                              "limits": {"cpu": AGENT_CPU, "memory": AGENT_MEMORY}},
                "securityContext": CONTAINER_HARDENING,
                "volumeMounts": [{"name": "tmp", "mountPath": "/tmp"}],
            }],
            "volumes": [memory_tmp("tmp", AGENT_TMP_SIZE)],
        },
    }


def judge_job(name: str, labels: dict, h: Half, judge: str, deadline: int,
              urls: dict[str, str], tokens: dict[str, str]) -> dict:
    return {
        "apiVersion": "batch/v1",
        "kind": "Job",
        "metadata": {"name": name, "namespace": NAMESPACE, "labels": labels},
        "spec": {
            "suspend": True,                      # resumed once both bots have started
            "backoffLimit": 0,                    # the scheduler decides about retries
            "activeDeadlineSeconds": deadline,    # a hung half is killed (counted from the resume)
            "ttlSecondsAfterFinished": 86400,     # safety net; the scheduler deletes Jobs itself
            "template": {
                "metadata": {"labels": {**labels, L_ROLE: "judge"}},
                "spec": {
                    "restartPolicy": "Never",
                    **POD_HARDENING,
                    "containers": [{
                        "name": "judge",
                        "image": judge,
                        "imagePullPolicy": "IfNotPresent",
                        "env": [
                            {"name": "MATCH_ID", "value": str(h.match_id)},
                            {"name": "HALF", "value": str(h.half)},
                            {"name": "AGENT1_URL", "value": urls["agent1"]},
                            {"name": "AGENT2_URL", "value": urls["agent2"]},
                            {"name": "AGENT1_TOKEN", "value": tokens["agent1"]},
                            {"name": "AGENT2_TOKEN", "value": tokens["agent2"]},
                            {"name": "JOB_NAME", "value": name},
                            {"name": "DATABASE_URL", "valueFrom": {"secretKeyRef": {
                                "name": DB_SECRET, "key": "DATABASE_URL"}}},
                        ],
                        "resources": {"requests": {"cpu": JUDGE_CPU, "memory": JUDGE_MEMORY},
                                      "limits": {"cpu": JUDGE_CPU, "memory": JUDGE_MEMORY}},
                        "securityContext": CONTAINER_HARDENING,
                        "volumeMounts": [{"name": "tmp", "mountPath": "/tmp"}],
                    }],
                    "volumes": [memory_tmp("tmp", "64Mi")],
                },
            },
        },
    }


def half_objects(run_id: int, h: Half, judge: str, deadline: int, start_timeout: int,
                 name: str, urls: dict[str, str]) -> list[dict]:
    """Everything for one half except the Services: 2 NetworkPolicies, 2 bot
    pods, the suspended judge Job. Every call makes new tokens."""
    labels = half_labels(run_id, h, name)
    tokens = {role: secrets.token_urlsafe(24) for role in AGENTS}
    images = {"agent1": h.agent1_image, "agent2": h.agent2_image}
    # A bot pod may wait up to start_timeout for the judge to be resumed, then
    # the judge has `deadline`; the bot pod outlives both.
    lifetime = deadline + start_timeout + 60
    return (half_policies(name, labels)
            + [agent_pod(name, labels, role, images[role], tokens[role], lifetime) for role in AGENTS]
            + [judge_job(name, labels, h, judge, deadline, urls, tokens)])


def kube_create(objs: list[dict]) -> None:
    kubectl("create", "-f", "-", stdin=json.dumps({"apiVersion": "v1", "kind": "List", "items": objs}))


def launch_half(run_id: int, h: Half, judge: str, deadline: int, start_timeout: int) -> str:
    """Create one half's objects and return its name. The Job starts suspended.

    Order: Services first (their IPs go into the judge's settings), then the
    policies (so the bots never run unprotected), then the bot pods, then the
    Job. If anything fails, whatever was created is deleted again."""
    name = half_name(run_id, h)
    labels = half_labels(run_id, h, name)
    try:
        kube_create([agent_service(name, labels, role) for role in AGENTS])
        services = kube_json("get", "services", "-n", NAMESPACE, "-l", f"{L_HALF_ID}={name}")["items"]
        ips = {s["metadata"]["labels"].get(L_ROLE): s["spec"].get("clusterIP") for s in services}
        if any(not ips.get(role) or ips[role] == "None" for role in AGENTS):
            raise SchedulerError(f"Services for {name} have no cluster IP: {ips}")
        urls = {role: f"http://{ips[role]}:{AGENT_PORT}" for role in AGENTS}
        kube_create(half_objects(run_id, h, judge, deadline, start_timeout, name, urls))
    except SchedulerError:
        delete_half(name)
        raise
    return name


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
    pod: Optional[dict]           # the judge's pod (none while the Job is suspended)
    suspended: bool = False
    created: float = 0.0          # when the Job was created (Unix time)
    agents: dict = field(default_factory=dict)   # "agent1"/"agent2" -> that bot's pod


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


def parse_time(stamp: Optional[str]) -> float:
    """Kubernetes timestamps look like 2026-11-07T12:00:00Z."""
    if not stamp:
        return time.time()
    return datetime.fromisoformat(stamp.replace("Z", "+00:00")).timestamp()


def list_jobs(run_id: int) -> tuple[dict[str, JobInfo], set[str]]:
    """Every half of the run that has a Job, plus the names of 'orphan' halves:
    bot pods, Services or policies whose Job is gone (e.g. the scheduler was
    stopped in the middle of creating a half). One kubectl call for all of it."""
    items = kube_json("get", "jobs,pods,services,networkpolicies", "-n", NAMESPACE,
                      "-l", f"{L_RUN}={run_id}")["items"]
    jobs = [i for i in items if i["kind"] == "Job"]
    judge_pods: dict[str, dict] = {}
    agent_pods: dict[str, dict[str, dict]] = {}
    for p in (i for i in items if i["kind"] == "Pod"):
        labels = p["metadata"].get("labels", {})
        if labels.get("job-name"):
            judge_pods[labels["job-name"]] = p
        elif labels.get(L_ROLE) in AGENTS and labels.get(L_HALF_ID):
            agent_pods.setdefault(labels[L_HALF_ID], {})[labels[L_ROLE]] = p

    out = {}
    for job in jobs:
        meta = job["metadata"]
        finished, succeeded, reason = job_condition(job)
        key = (int(meta["labels"][L_MATCH]), int(meta["labels"][L_HALF]))
        out[meta["name"]] = JobInfo(
            meta["name"], key, finished, succeeded, reason, judge_pods.get(meta["name"]),
            suspended=bool(job.get("spec", {}).get("suspend")),
            created=parse_time(meta.get("creationTimestamp")),
            agents=agent_pods.get(meta["name"], {}))

    orphans = set()
    for i in items:
        labels = i["metadata"].get("labels", {})
        half_id = labels.get(L_HALF_ID)
        # Judge pods are removed together with their Job by Kubernetes itself.
        if half_id and half_id not in out and i["kind"] != "Job" and not labels.get("job-name"):
            orphans.add(half_id)
    return out, orphans


def agent_started(pod: Optional[dict]) -> bool:
    """True once the bot's container has really run (it may have crashed since:
    that is the bot's own fault, and the judge will see it)."""
    cs = container_states(pod).get("agent")
    if not cs:
        return False
    if "running" in cs.get("state", {}):
        return True
    for term in (cs.get("state", {}).get("terminated"), cs.get("lastState", {}).get("terminated")):
        if term and term.get("reason") not in NEVER_RAN_REASONS:
            return True
    return False


def pod_not_started(pod: Optional[dict]) -> str:
    """Why a bot pod hasn't started yet, e.g. 'Pending: 0/1 nodes are available: ...'."""
    if pod is None:
        return "pod missing"
    status = pod.get("status", {})
    for cond in status.get("conditions") or []:
        if cond.get("type") == "PodScheduled" and cond.get("status") != "True":
            return f"not scheduled: {cond.get('reason', '')} {cond.get('message', '')[:200]}".strip()
    cs = container_states(pod).get("agent", {})
    waiting = cs.get("state", {}).get("waiting") or {}
    return f"{status.get('phase', '?')}" + (f", {waiting.get('reason')}" if waiting.get("reason") else "")


def agent_start_problem(job: JobInfo, start_timeout: int) -> str:
    """Non-empty if a SUSPENDED half can't start for a reason that is not a
    bot's fault (image missing, pod rejected or evicted, never scheduled).
    Such a half is retried with no blame."""
    for role in AGENTS:
        pod = job.agents.get(role)
        stuck = fatal_wait(pod)
        if stuck:
            return f"{role} pod: {stuck}"
        if pod is not None and pod.get("status", {}).get("phase") == "Failed":
            status = pod["status"]
            return f"{role} pod failed before the half: {status.get('reason', '')} {status.get('message', '')}"
    if time.time() - job.created > start_timeout and not all(agent_started(job.agents.get(r)) for r in AGENTS):
        waiting = "; ".join(f"{r}: {pod_not_started(job.agents.get(r))}"
                            for r in AGENTS if not agent_started(job.agents.get(r)))
        return f"the bots did not start within {start_timeout}s ({waiting})"
    return ""


def agent_pod_lost(job: JobInfo) -> dict[str, str]:
    """Bots whose POD (not their program) died during the half, e.g. evicted
    by the node. The judge can't tell that apart from a crashed bot, so the
    scheduler takes the blame off them afterwards. Running out of the bot's
    own /tmp is still the bot's fault."""
    lost = {}
    for role, pod in job.agents.items():
        status = pod.get("status", {})
        if status.get("phase") != "Failed":
            continue
        message = f"{status.get('reason', 'Failed')}: {status.get('message', '')}".strip(": ")
        if "emptydir" in message.lower() or "ephemeral" in message.lower():
            continue
        lost[role] = message
    return lost


def resume_job(name: str) -> None:
    proc = kubectl("patch", "job", "-n", NAMESPACE, name, "--type", "merge",
                   "-p", '{"spec":{"suspend":false}}', check=False)
    if proc.returncode != 0:   # tried again next tick
        print(f"  {name}: could not resume the judge: {proc.stderr.strip()}", flush=True)


def save_logs(job: JobInfo, log_dir: Path) -> None:
    """Keep each pod's log next to the run (the pods are deleted afterwards)."""
    log_dir.mkdir(parents=True, exist_ok=True)
    pods = [("judge", job.pod, "judge", "-1")] + [(role, job.agents.get(role), "agent", "300") for role in AGENTS]
    for label, pod, container, tail in pods:
        if pod is None:
            continue
        pod_name = pod["metadata"]["name"]
        proc = kubectl("logs", "-n", NAMESPACE, pod_name, "-c", container, f"--tail={tail}", check=False)
        text = proc.stdout if proc.returncode == 0 else f"(no log: {proc.stderr.strip()})\n"
        # A bot that crashed and was restarted: keep the end of the crashed run too.
        if container_states(pod).get(container, {}).get("restartCount", 0) > 0:
            prev = kubectl("logs", "-n", NAMESPACE, pod_name, "-c", container, "--previous",
                           f"--tail={tail}", check=False)
            if prev.returncode == 0:
                text = f"===== before the last restart =====\n{prev.stdout}\n===== current =====\n{text}"
        (log_dir / f"{job.name}.{label}.log").write_text(text, encoding="utf-8")


def delete_half(name: str) -> None:
    """Delete a half's Job, bot pods, Services and policies (all carry its half-id)."""
    kubectl("delete", "jobs,pods,services,networkpolicies", "-n", NAMESPACE, "-l", f"{L_HALF_ID}={name}",
            "--wait=false", "--ignore-not-found", check=False)
    # Jobs made before half-ids existed only have their name.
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


def unblame_half(conn: psycopg.Connection, key: tuple[int, int], lost: dict[str, str]) -> bool:
    """A bot's pod was killed by the node during the half (evicted, ...), so if
    the judge blamed that bot, the blame is wrong. Turn the half into a no-blame
    failure (it is retried) and reopen the match. The other half is untouched:
    once this one is replayed (or if the other half has a real forfeit), the
    match is decided again as usual. Returns True if anything changed."""
    with conn.transaction():
        row = conn.execute(
            "SELECT h.status, h.failed_agent FROM half_results h JOIN matches m USING (match_id) "
            "WHERE h.match_id = %s AND h.half = %s FOR UPDATE", key).fetchone()
        if row is None or row[0] != "failed" or not row[1]:
            return False
        blamed = set(AGENTS) if row[1] == "both" else {row[1]}
        if not blamed & set(lost):
            return False   # the bot that was blamed is not the one whose pod died
        reason = "; ".join(f"{role} pod died: {msg}" for role, msg in sorted(lost.items()))
        conn.execute(
            "UPDATE half_results SET failed_agent = NULL, "
            "error = 'scheduler: blame removed (' || %s || ')' || E'\\n' || COALESCE(error, '') "
            "WHERE match_id = %s AND half = %s", (reason, *key))
        conn.execute(
            """
            UPDATE matches
               SET status = 'running', verdict = NULL, points_agent1 = NULL, points_agent2 = NULL,
                   mean_bb = NULL, std_bb = NULL, stderr_bb = NULL, ci_low = NULL, ci_high = NULL,
                   reason = NULL, result = NULL, forfeited_agent = NULL, finished_at = NULL
             WHERE match_id = %s
            """, (key[0],))
    return True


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
            f"({counts.get('done', 0)} played, {counts.get('failed', 0)} by forfeit) | {active} half(s) running")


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

    check_node_limits(args.parallel)

    conn.execute("UPDATE tournament_runs SET status = 'running' WHERE run_id = %s AND status <> 'running'",
                 (run.run_id,))
    log_dir = Path(args.log_dir) / run.name

    stop = {"now": False}

    def on_signal(signum, _frame):
        stop["now"] = True
    signal.signal(signal.SIGINT, on_signal)
    signal.signal(signal.SIGTERM, on_signal)

    print(f"run {run.name!r}: up to {args.parallel} halves at once, {args.max_attempts} attempts per half; "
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

        jobs, orphans = list_jobs(run.run_id)

        # 0. Leftovers of halves whose Job is gone (e.g. stopped mid-launch).
        for name in orphans:
            delete_half(name)

        # 1. Halves waiting for their bots: resume the judge once both bots run,
        #    or give up (no blame) if a bot pod can't start.
        # 2. Finished halves (and pods that can never start): reconcile, keep logs, delete.
        handled = set()
        for job in jobs.values():
            if job.suspended and not job.finished:
                stuck = agent_start_problem(job, args.start_timeout)
                if not stuck:
                    if all(agent_started(job.agents.get(r)) for r in AGENTS):
                        resume_job(job.name)
                    continue
            else:
                stuck = "" if job.finished else fatal_wait(job.pod)
                if not job.finished and not stuck:
                    continue
            handled.add(job.name)
            save_logs(job, log_dir)
            if stuck or not job.succeeded:
                reason = stuck or "; ".join(p for p in (job.reason, describe_pod_failure(job.pod)) if p)
                record_infra_failure(conn, job.key, reason or "the pod failed")
            lost = agent_pod_lost(job)
            if lost and unblame_half(conn, job.key, lost):
                print(f"  m{job.key[0]} h{job.key[1]} {job.name}: a bot's pod died during the half "
                      f"({'; '.join(f'{r}: {m}' for r, m in lost.items())}); blame removed, will retry",
                      flush=True)
            delete_half(job.name)
            print(f"  m{job.key[0]} h{job.key[1]} {job.name}: {half_outcome(conn, job.key)}", flush=True)
        active_keys = {j.key for j in jobs.values() if j.name not in handled}

        halves = load_halves(conn, run.run_id)

        # 3. Halves the DB thinks are running but no Job is running (the
        #    scheduler was restarted after a Job vanished): treat as infra failures.
        for h in halves:
            if h.status == "running" and h.key not in active_keys:
                if record_infra_failure(conn, h.key, "no Kubernetes Job is running this half"):
                    print(f"  {h.label}: orphaned (no Job); will retry", flush=True)

        # 4. Verdicts the judge couldn't write.
        for match_id in decidable_but_open(halves):
            print(f"  m{match_id}: deciding the match: {combine_match(match_id)}", flush=True)

        halves = load_halves(conn, run.run_id)

        # 5. Launch what is ready, up to the parallel limit.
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
            try:
                name = launch_half(run.run_id, h, judge, args.deadline, args.start_timeout)
            except SchedulerError as exc:
                print(f"  {h.label}: could not create the half: {exc}", flush=True)
                break   # probably the API server; try again next tick
            active_keys.add(h.key)
            retry = f" (retry, attempt {h.attempts + 1})" if h.status == "failed" else ""
            print(f"  {h.label}: started {name}{retry}", flush=True)

        # 6. Progress, and are we done?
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
    print(progress_line(conn, run.run_id, sum(1 for j in list_jobs(run.run_id)[0].values() if not j.finished)))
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
    kubectl("delete", "jobs,pods,services,networkpolicies", "-n", NAMESPACE, "-l", f"{L_RUN}={run.run_id}",
            "--wait=false", check=False)
    conn.execute("UPDATE tournament_runs SET status = 'cancelled' WHERE run_id = %s", (run.run_id,))
    print(f"run {run.name!r} cancelled and its pods, Jobs, Services and policies deleted")
    return 0


def cmd_print_job(args: argparse.Namespace) -> int:
    conn = connect()
    run = get_run(conn, args.run)
    for h in load_halves(conn, run.run_id):
        if h.key == (args.match_id, args.half):
            name = half_name(run.run_id, h)
            labels = half_labels(run.run_id, h, name)
            # The real IPs are only known once the Services exist.
            urls = {role: f"http://<cluster IP of Service {name}-{role}>:{AGENT_PORT}" for role in AGENTS}
            objs = ([agent_service(name, labels, role) for role in AGENTS]
                    + half_objects(run.run_id, h, judge_image(), args.deadline, args.start_timeout, name, urls))
            print(json.dumps({"apiVersion": "v1", "kind": "List", "items": objs}, indent=2))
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
                   help=f"halves at once (default {DEFAULT_PARALLEL}; each is 3 pods using 3 CPUs)")
    r.add_argument("--max-attempts", type=int, default=DEFAULT_MAX_ATTEMPTS,
                   help=f"launches per half when no bot is to blame (default {DEFAULT_MAX_ATTEMPTS})")
    r.add_argument("--deadline", type=int, default=DEFAULT_DEADLINE,
                   help=f"seconds before a half's judge is killed (default {DEFAULT_DEADLINE})")
    r.add_argument("--start-timeout", type=int, default=DEFAULT_START_TIMEOUT,
                   help=f"seconds for both bot pods to start before the half is retried "
                        f"with no blame (default {DEFAULT_START_TIMEOUT})")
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

    j = sub.add_parser("print-job", help="print one half's manifests: Services, policies, bot pods, "
                                         "judge Job (nothing is submitted)")
    j.add_argument("run")
    j.add_argument("--match-id", type=int, required=True)
    j.add_argument("--half", type=int, choices=(1, 2), required=True)
    j.add_argument("--deadline", type=int, default=DEFAULT_DEADLINE)
    j.add_argument("--start-timeout", type=int, default=DEFAULT_START_TIMEOUT)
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
