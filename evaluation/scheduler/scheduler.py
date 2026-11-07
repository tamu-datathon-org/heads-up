"""
scheduler.py - runs the round-robin tournament on Kubernetes (k3s).

Every pair of active agents plays one match. Every match is two halves on
the same secret seed. Every half is played by three FRESH pods:

    half-<id>-try<n>-bot1    agent1's bot   (untrusted)
    half-<id>-try<n>-bot2    agent2's bot   (untrusted)
    half-<id>-try<n>-judge   a Job running tournament_judge.py play-half

The NetworkPolicies made by `setup-cluster` let a judge reach bots and
Postgres, and let bots reach nothing at all (not each other, not the
database, not the internet). The judge writes its own result to Postgres.

All state lives in Postgres (build-pipeline/schema.sql), so the scheduler can
be stopped (Ctrl-C) and started again at any time; it picks up where it left off.

Commands:
    setup-cluster              namespace, NetworkPolicies, the judge's DB secret (once)
    plan <run> [--deals N]     create a run: one match per pair of active agents
    prepull <run>              pull every image the run needs onto the node
    run <run> [--parallel K]   play every unfinished half, K at a time
    status <run>               progress and standings

Settings (environment variables; evaluation/vm/setup_vm.sh writes them to ~/heads-up.env):
    DATABASE_URL         the scheduler's own login (full access)
    JUDGE_DATABASE_URL   the restricted login judge pods use; its host must be an IP
    DB_CIDR              Postgres's address for the NetworkPolicy, e.g. 10.128.0.30/32
    JUDGE_IMAGE          the judge image, by digest
    CRICTL_CREDS         "user:password" for pulling from the registry (prepull), e.g.
                         oauth2accesstoken:$(gcloud auth print-access-token)
    BOT_CPU, BOT_MEMORY, JUDGE_CPU, JUDGE_MEMORY
                         per-pod CPU and memory (default 1 / 4Gi / 1 / 512Mi)
    LOG_DIR              where each pod's output is saved (default ./scheduler-logs)
"""

from __future__ import annotations

import argparse
import itertools
import os
import secrets
import subprocess
import sys
import time
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlparse

import psycopg
from kubernetes import client, config
from kubernetes.client.rest import ApiException

# The match code (combine_match) lives with the judge, which imports the game
# from the participant bundle. Both folders are part of this repo.
REPO = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(REPO / "evaluation" / "judge"), str(REPO / "participant-bundle")]
from tournament_judge import combine_match  # noqa: E402

BOT_PORT = 5008                # the port every bot listens on (each pod has its own address)
MAX_ATTEMPTS = 3               # tries per half before it is marked failed
BOT_START_TIMEOUT = 120        # seconds for bot containers to start before a try is abandoned
JUDGE_DEADLINE = 900           # seconds a judge may run (a half normally takes well under 1 minute)
POD_DEADLINE = 1800            # seconds any pod may live: a backstop against leftovers
FINISHED_JOB_TTL = 3600        # finished Jobs (and their bots) are deleted after this if we didn't
POLL_SECONDS = 2
LABELS = {"app": "heads-up"}
NAMESPACE = "heads-up"
CRICTL = ["sudo", "k3s", "crictl"]   # pulls images onto the k3s node
JUDGE_DB_SECRET = "judge-db"

# A container that is stuck in one of these states will not start by itself.
STUCK_REASONS = {"ErrImagePull", "ImagePullBackOff", "InvalidImageName",
                 "CreateContainerConfigError", "CreateContainerError"}


# ---------------------------------------------------------------------------
# Settings
# ---------------------------------------------------------------------------

@dataclass
class Settings:
    database_url: str
    judge_database_url: str
    db_cidr: str
    judge_image: str
    crictl_creds: str | None
    bot_cpu: str
    bot_memory: str
    judge_cpu: str
    judge_memory: str
    log_dir: Path

    @classmethod
    def from_env(cls) -> "Settings":
        env = os.environ.get
        return cls(
            database_url=env("DATABASE_URL", ""),
            judge_database_url=env("JUDGE_DATABASE_URL", ""),
            db_cidr=env("DB_CIDR", ""),
            judge_image=env("JUDGE_IMAGE", ""),
            crictl_creds=env("CRICTL_CREDS") or None,
            bot_cpu=env("BOT_CPU", "1"),
            bot_memory=env("BOT_MEMORY", "4Gi"),
            judge_cpu=env("JUDGE_CPU", "1"),
            judge_memory=env("JUDGE_MEMORY", "512Mi"),
            log_dir=Path(env("LOG_DIR", "scheduler-logs")),
        )

    def require(self, *names: str) -> None:
        missing = [n for n in names if not getattr(self, n)]
        if missing:
            sys.exit("missing settings: " + ", ".join(n.upper() for n in missing))


def log(message: str) -> None:
    print(f"[{time.strftime('%H:%M:%S')}] {message}", flush=True)


def connect(settings: Settings) -> psycopg.Connection:
    settings.require("database_url")
    return psycopg.connect(settings.database_url, autocommit=True)


class Kube:
    """The three Kubernetes APIs the scheduler uses."""

    def __init__(self, settings: Settings) -> None:
        config.load_kube_config()
        self.core = client.CoreV1Api()
        self.batch = client.BatchV1Api()
        self.net = client.NetworkingV1Api()
        self.ns = NAMESPACE


def apply(create, replace, namespace: str | None, body) -> None:
    """Create an object, or replace it if it already exists."""
    name = body.metadata.name
    args = (namespace, body) if namespace else (body,)
    try:
        create(*args)
    except ApiException as exc:
        if exc.status != 409:
            raise
        replace(name, *args)


# ---------------------------------------------------------------------------
# Pod specs. Every container runs with the restrictions of the lead's smoke
# test, so "passes the smoke test" means "runs in a match".
# ---------------------------------------------------------------------------

def hardened_container(name: str, image: str, env: list, cpu: str, memory: str,
                       command: list[str] | None = None) -> client.V1Container:
    resources = {"cpu": cpu, "memory": memory}
    return client.V1Container(
        name=name,
        image=image,
        image_pull_policy="IfNotPresent",     # images are pre-pulled; never download mid-tournament
        command=command,
        env=env,
        # requests == limits: each pod gets its CPU guaranteed, so a busy
        # machine can't make a bot look slow (its time bank is wall-clock).
        resources=client.V1ResourceRequirements(requests=resources, limits=resources),
        security_context=client.V1SecurityContext(
            run_as_non_root=True,
            run_as_user=10001,
            run_as_group=10001,
            read_only_root_filesystem=True,
            allow_privilege_escalation=False,
            capabilities=client.V1Capabilities(drop=["ALL"]),
            seccomp_profile=client.V1SeccompProfile(type="RuntimeDefault"),
        ),
        volume_mounts=[client.V1VolumeMount(name="tmp", mount_path="/tmp")],
    )


def pod_spec(container: client.V1Container, tmp_size: str) -> client.V1PodSpec:
    return client.V1PodSpec(
        containers=[container],
        restart_policy="Never",
        automount_service_account_token=False,   # no Kubernetes API credentials in the pod
        enable_service_links=False,              # no environment variables describing other services
        active_deadline_seconds=POD_DEADLINE,
        volumes=[client.V1Volume(name="tmp", empty_dir=client.V1EmptyDirVolumeSource(size_limit=tmp_size))],
    )


def bot_pod(settings: Settings, name: str, run_id: int, half_id: int, image: str, token: str) -> client.V1Pod:
    labels = {**LABELS, "role": "bot", "run-id": str(run_id), "half-id": str(half_id)}
    env = [client.V1EnvVar(name="PORT", value=str(BOT_PORT)),
           client.V1EnvVar(name="AGENT_TOKEN", value=token)]
    container = hardened_container("bot", image, env, settings.bot_cpu, settings.bot_memory)
    return client.V1Pod(metadata=client.V1ObjectMeta(name=name, labels=labels),
                        spec=pod_spec(container, "512Mi"))


def judge_pod_spec(settings: Settings, half_id: int, bot_ips: tuple[str, str],
                   tokens: tuple[str, str], command: list[str] | None = None) -> client.V1PodSpec:
    env = [
        # The judge's database password comes from a Secret, so it never
        # appears in the Job itself.
        client.V1EnvVar(name="DATABASE_URL", value_from=client.V1EnvVarSource(
            secret_key_ref=client.V1SecretKeySelector(name=JUDGE_DB_SECRET, key="url"))),
        client.V1EnvVar(name="HALF_ID", value=str(half_id)),
        client.V1EnvVar(name="AGENT1_URL", value=f"http://{bot_ips[0]}:{BOT_PORT}"),
        client.V1EnvVar(name="AGENT2_URL", value=f"http://{bot_ips[1]}:{BOT_PORT}"),
        client.V1EnvVar(name="AGENT1_TOKEN", value=tokens[0]),
        client.V1EnvVar(name="AGENT2_TOKEN", value=tokens[1]),
    ]
    container = hardened_container("judge", settings.judge_image, env,
                                   settings.judge_cpu, settings.judge_memory, command)
    return pod_spec(container, "64Mi")


def judge_job(settings: Settings, name: str, run_id: int, half_id: int, bot_ips: tuple[str, str],
              tokens: tuple[str, str]) -> client.V1Job:
    labels = {**LABELS, "role": "judge", "run-id": str(run_id), "half-id": str(half_id)}
    return client.V1Job(
        metadata=client.V1ObjectMeta(name=name, labels=labels),
        spec=client.V1JobSpec(
            backoff_limit=0,                      # the scheduler decides about retries, not Kubernetes
            active_deadline_seconds=JUDGE_DEADLINE,
            ttl_seconds_after_finished=FINISHED_JOB_TTL,
            template=client.V1PodTemplateSpec(
                metadata=client.V1ObjectMeta(labels=labels),
                spec=judge_pod_spec(settings, half_id, bot_ips, tokens),
            ),
        ),
    )


# ---------------------------------------------------------------------------
# setup-cluster
# ---------------------------------------------------------------------------

def network_policies(settings: Settings) -> list[client.V1NetworkPolicy]:
    """Deny everything, then allow exactly: judge -> bots, judge -> Postgres."""
    def policy(name, selector, types, ingress=None, egress=None):
        return client.V1NetworkPolicy(
            metadata=client.V1ObjectMeta(name=name, labels=LABELS),
            spec=client.V1NetworkPolicySpec(
                pod_selector=client.V1LabelSelector(match_labels=selector),
                policy_types=types, ingress=ingress, egress=egress))

    def port(number):
        return [client.V1NetworkPolicyPort(protocol="TCP", port=number)]

    judges = client.V1NetworkPolicyPeer(pod_selector=client.V1LabelSelector(match_labels={"role": "judge"}))
    bots = client.V1NetworkPolicyPeer(pod_selector=client.V1LabelSelector(match_labels={"role": "bot"}))
    database = client.V1NetworkPolicyPeer(ip_block=client.V1IPBlock(cidr=settings.db_cidr))
    db_port = urlparse(settings.judge_database_url).port or 5432
    return [
        # Every pod in the namespace: no traffic in or out unless allowed below.
        policy("default-deny-all", None, ["Ingress", "Egress"]),
        # Bots accept connections only from judges, on the bot port.
        policy("bots-accept-judges", {"role": "bot"}, ["Ingress"],
               ingress=[client.V1NetworkPolicyIngressRule(_from=[judges], ports=port(BOT_PORT))]),
        # Judges may connect to bots and to Postgres, nothing else (not even DNS:
        # they are given IP addresses).
        policy("judges-reach-bots-and-db", {"role": "judge"}, ["Egress"],
               egress=[client.V1NetworkPolicyEgressRule(to=[bots], ports=port(BOT_PORT)),
                       client.V1NetworkPolicyEgressRule(to=[database], ports=port(db_port))]),
    ]


def cmd_setup_cluster(settings: Settings) -> int:
    settings.require("judge_database_url", "db_cidr")
    host = urlparse(settings.judge_database_url).hostname or ""
    if not host.replace(".", "").isdigit():
        sys.exit("JUDGE_DATABASE_URL must use an IP address: judge pods have no DNS access")
    kube = Kube(settings)
    namespace = client.V1Namespace(metadata=client.V1ObjectMeta(name=kube.ns, labels=LABELS))
    apply(kube.core.create_namespace, kube.core.replace_namespace, None, namespace)
    secret = client.V1Secret(metadata=client.V1ObjectMeta(name=JUDGE_DB_SECRET, labels=LABELS),
                             string_data={"url": settings.judge_database_url})
    apply(kube.core.create_namespaced_secret, kube.core.replace_namespaced_secret, kube.ns, secret)
    for policy in network_policies(settings):
        apply(kube.net.create_namespaced_network_policy, kube.net.replace_namespaced_network_policy,
              kube.ns, policy)
        log(f"network policy {policy.metadata.name}")
    log(f"namespace {kube.ns} is ready")
    return 0


# ---------------------------------------------------------------------------
# plan
# ---------------------------------------------------------------------------

def run_id_for(conn: psycopg.Connection, run_name: str) -> int:
    row = conn.execute("SELECT run_id FROM tournament_runs WHERE name = %s", (run_name,)).fetchone()
    if row is None:
        sys.exit(f"no run named {run_name!r} (create it with: plan {run_name})")
    return row[0]


def cmd_plan(settings: Settings, run_name: str, deals: int) -> int:
    with connect(settings) as conn, conn.transaction():
        conn.execute("INSERT INTO tournament_runs (name, num_deals) VALUES (%s, %s) "
                     "ON CONFLICT (name) DO NOTHING", (run_name, deals))
        run_id, num_deals = conn.execute(
            "SELECT run_id, num_deals FROM tournament_runs WHERE name = %s", (run_name,)).fetchone()
        agents = conn.execute(
            "SELECT agent_id, image_digest FROM agents WHERE is_active ORDER BY agent_id").fetchall()
        added = 0
        for (id1, image1), (id2, image2) in itertools.combinations(agents, 2):
            # One secret seed per match; both halves deal the same cards from it.
            row = conn.execute(
                """INSERT INTO matches (run_id, agent1_id, agent2_id, agent1_image, agent2_image,
                                        match_seed, num_deals)
                   VALUES (%s, %s, %s, %s, %s, %s, %s)
                   ON CONFLICT DO NOTHING RETURNING match_id""",
                (run_id, id1, id2, image1, image2, secrets.token_hex(16), num_deals)).fetchone()
            if row:
                conn.execute("INSERT INTO half_results (match_id, half) VALUES (%s, 1), (%s, 2)",
                             (row[0], row[0]))
                added += 1
    log(f"run {run_name!r}: {len(agents)} active agents, {added} new matches "
        f"({len(agents) * (len(agents) - 1) // 2} in total), {num_deals} deals per half")
    return 0


# ---------------------------------------------------------------------------
# prepull
# ---------------------------------------------------------------------------

def pull_images(settings: Settings, images) -> list[str]:
    """Pull images onto the node with crictl; returns the ones that failed.
    The cluster itself has no registry credentials, so pods only start from
    images pulled here first."""
    creds = ["--creds", settings.crictl_creds] if settings.crictl_creds else []
    failed = []
    for i, image in enumerate(sorted(images), 1):
        result = subprocess.run([*CRICTL, "pull", *creds, image], capture_output=True, text=True)
        status = "ok" if result.returncode == 0 else "FAILED"
        log(f"[{i}/{len(images)}] {status}  {image}")
        if result.returncode != 0:
            failed.append(image)
            print(result.stderr.strip(), file=sys.stderr)
    return failed


def cmd_prepull(settings: Settings, run_name: str) -> int:
    settings.require("judge_image")
    with connect(settings) as conn:
        run_id = run_id_for(conn, run_name)
        images = {settings.judge_image}
        for a, b in conn.execute("SELECT agent1_image, agent2_image FROM matches WHERE run_id = %s",
                                 (run_id,)):
            images.update((a, b))
    failed = pull_images(settings, images)
    if failed:
        log(f"{len(failed)} image(s) failed to pull; their matches would fail")
        return 1
    return 0


# ---------------------------------------------------------------------------
# run
# ---------------------------------------------------------------------------

@dataclass
class Half:
    half_id: int
    match_id: int
    half: int
    attempts: int
    job_name: str | None
    image1: str
    image2: str
    label: str           # "random vs starter, half 1" (for the log)


HALF_QUERY = """
    SELECT h.half_id, h.match_id, h.half, h.attempts, h.k8s_job_name,
           m.agent1_image, m.agent2_image, a1.team_slug || ' vs ' || a2.team_slug || ', half ' || h.half
      FROM half_results h
      JOIN matches m USING (match_id)
      JOIN agents a1 ON a1.agent_id = m.agent1_id
      JOIN agents a2 ON a2.agent_id = m.agent2_id
     WHERE {where}
     ORDER BY h.half_id"""


def halves(conn: psycopg.Connection, where: str, params: tuple) -> list[Half]:
    return [Half(*row) for row in conn.execute(HALF_QUERY.format(where=where), params)]


def judge_jobs(kube: Kube, run_id: int) -> dict[int, client.V1Job]:
    """Every judge Job that still exists, by half_id. A half is "in flight"
    exactly while its Job exists: the scheduler deletes the Job (and with it
    the bots) once it has recorded the outcome."""
    jobs = kube.batch.list_namespaced_job(kube.ns, label_selector=f"app=heads-up,role=judge,run-id={run_id}").items
    return {int(job.metadata.labels["half-id"]): job for job in jobs}


def is_finished(job: client.V1Job) -> bool:
    return bool(job.status.succeeded or job.status.failed)


def delete_half_pods(kube: Kube, half_id: int) -> None:
    """Remove every pod and Job of a half (all tries)."""
    selector = f"app=heads-up,half-id={half_id}"
    kube.batch.delete_collection_namespaced_job(kube.ns, label_selector=selector,
                                                propagation_policy="Background")
    kube.core.delete_collection_namespaced_pod(kube.ns, label_selector=selector)


def wait_for_bots(kube: Kube, names: tuple[str, str]) -> tuple[str, str]:
    """Wait until both bot containers have started (or crashed: that is the
    bot's own fault, and it forfeits). Returns their pod IPs. Raises
    RuntimeError if a container can't start for reasons outside the bot."""
    deadline = time.monotonic() + BOT_START_TIMEOUT
    while True:
        ips = []
        for name in names:
            pod = kube.core.read_namespaced_pod(name, kube.ns)
            statuses = pod.status.container_statuses or []
            state = statuses[0].state if statuses else None
            if state and state.waiting and state.waiting.reason in STUCK_REASONS:
                raise RuntimeError(f"{name}: {state.waiting.reason}: {state.waiting.message}")
            started = state is not None and (state.running or state.terminated)
            if started and pod.status.pod_ip:
                ips.append(pod.status.pod_ip)
        if len(ips) == 2:
            return ips[0], ips[1]
        if time.monotonic() > deadline:
            raise RuntimeError(f"bots did not start within {BOT_START_TIMEOUT}s")
        time.sleep(0.25)


def launch_half(settings: Settings, kube: Kube, conn: psycopg.Connection, run_id: int, half: Half) -> None:
    """Start one try of a half: two fresh bot pods, then the judge Job."""
    attempt = half.attempts + 1
    prefix = f"half-{half.half_id}-try{attempt}"
    job_name = f"{prefix}-judge"
    conn.execute(
        """UPDATE half_results SET status = 'running', attempts = %s, k8s_job_name = %s,
                  started_at = now(), finished_at = NULL WHERE half_id = %s""",
        (attempt, job_name, half.half_id))
    conn.execute("UPDATE matches SET status = 'running' WHERE match_id = %s AND status = 'pending'",
                 (half.match_id,))
    # Fresh secret tokens every try: a bot only answers requests carrying its own.
    tokens = (secrets.token_hex(16), secrets.token_hex(16))
    names = (f"{prefix}-bot1", f"{prefix}-bot2")
    for name, image, token in zip(names, (half.image1, half.image2), tokens):
        kube.core.create_namespaced_pod(kube.ns, bot_pod(settings, name, run_id, half.half_id, image, token))
    bot_ips = wait_for_bots(kube, names)
    job = kube.batch.create_namespaced_job(
        kube.ns, judge_job(settings, job_name, run_id, half.half_id, bot_ips, tokens))
    # Make the Job the bots' owner, so deleting the Job deletes the bots too.
    owner = client.V1OwnerReference(api_version="batch/v1", kind="Job", name=job_name,
                                    uid=job.metadata.uid, block_owner_deletion=False)
    for name in names:
        kube.core.patch_namespaced_pod(name, kube.ns, {"metadata": {"ownerReferences": [owner]}})
    log(f"half {half.half_id} ({half.label}): started try {attempt}")


def save_logs(settings: Settings, kube: Kube, run_name: str, job_name: str) -> None:
    """Keep each pod's output (the judge's report, the bots' prints and crashes)."""
    folder = settings.log_dir / run_name
    folder.mkdir(parents=True, exist_ok=True)
    prefix = job_name.removesuffix("-judge")
    pods = kube.core.list_namespaced_pod(kube.ns, label_selector=f"job-name={job_name}").items
    names = [(p.metadata.name, "judge") for p in pods] + [(f"{prefix}-bot1", "bot1"), (f"{prefix}-bot2", "bot2")]
    for pod_name, role in names:
        try:
            text = kube.core.read_namespaced_pod_log(pod_name, kube.ns)
        except ApiException as exc:
            text = f"(no log: {exc.reason})"
        (folder / f"{prefix}-{role}.log").write_text(text)


def retry_or_fail(conn: psycopg.Connection, half: Half, reason: str) -> None:
    if half.attempts >= MAX_ATTEMPTS:
        conn.execute("UPDATE half_results SET status = 'failed', error = %s, finished_at = now() "
                     "WHERE half_id = %s", (reason, half.half_id))
        conn.execute("UPDATE matches SET status = 'failed' WHERE match_id = %s", (half.match_id,))
        log(f"half {half.half_id} ({half.label}): FAILED for good after {half.attempts} tries: {reason}")
    else:
        conn.execute("UPDATE half_results SET status = 'pending', error = %s WHERE half_id = %s",
                     (reason, half.half_id))
        log(f"half {half.half_id} ({half.label}): try {half.attempts} failed, will retry: {reason}")


def finish_half(settings: Settings, kube: Kube, conn: psycopg.Connection, run_name: str,
                half: Half, job: client.V1Job | None) -> None:
    """A half's judge has finished (or its Job is gone): save the logs, delete
    its pods, and retry it if the judge didn't save a result."""
    if job is not None:
        save_logs(settings, kube, run_name, job.metadata.name)
    delete_half_pods(kube, half.half_id)

    # The judge writes its own result; Postgres says how the half really went.
    status, error = conn.execute("SELECT status, error FROM half_results WHERE half_id = %s",
                                 (half.half_id,)).fetchone()
    if status == "done":
        log(f"half {half.half_id} ({half.label}): done")
        return
    if job is None:
        reason = "judge Job disappeared (scheduler restarted mid-launch?)"
    elif error:
        reason = error.strip().splitlines()[-1]
    else:
        conditions = [c.reason or c.type for c in (job.status.conditions or [])]
        reason = "judge pod failed without saving a result: " + (", ".join(conditions) or "unknown")
    retry_or_fail(conn, half, reason)


def combine_finished_matches(conn: psycopg.Connection, run_id: int) -> None:
    ready = conn.execute(
        """SELECT m.match_id FROM matches m
            WHERE m.run_id = %s AND m.status <> 'done'
              AND (SELECT count(*) FROM half_results h
                    WHERE h.match_id = m.match_id AND h.status = 'done') = 2""",
        (run_id,)).fetchall()
    for (match_id,) in ready:
        report = combine_match(conn, match_id)
        log(f"match {match_id}: {report.splitlines()[-1]}")


def progress(conn: psycopg.Connection, run_id: int) -> dict[str, int]:
    rows = conn.execute(
        """SELECT h.status, count(*) FROM half_results h JOIN matches m USING (match_id)
            WHERE m.run_id = %s GROUP BY h.status""", (run_id,)).fetchall()
    return {status: n for status, n in rows}


def cmd_run(settings: Settings, run_name: str, parallel: int) -> int:
    settings.require("judge_image")
    kube = Kube(settings)
    with connect(settings) as conn:
        run_id = run_id_for(conn, run_name)
        # Reloading schema.sql (e.g. build_submissions.py --clean) drops the
        # judge's grants, and then every half would fail on "permission denied".
        if not conn.execute("SELECT to_regclass('half_logs') IS NOT NULL AND "
                            "has_table_privilege('judge', 'half_logs', 'INSERT')").fetchone()[0]:
            sys.exit("the judge login can't write results (schema.sql was reloaded?): "
                     "run evaluation/vm/setup_vm.sh again to restore its grants")
        conn.execute("UPDATE tournament_runs SET status = 'running' WHERE run_id = %s", (run_id,))
        log(f"run {run_name!r}: up to {parallel} halves at a time")
        last = None
        while True:
            # 1. Record halves whose judge finished. Kubernetes says WHETHER a
            #    judge is done; Postgres (written by the judge) says HOW it went.
            jobs = judge_jobs(kube, run_id)
            done_ids = tuple(h for h, job in jobs.items() if is_finished(job))
            if done_ids:
                for half in halves(conn, "h.half_id = ANY(%s)", (list(done_ids),)):
                    finish_half(settings, kube, conn, run_name, half, jobs[half.half_id])
            # Halves marked running with no Job at all: the scheduler stopped
            # mid-launch. Clean up and try again.
            for half in halves(conn, "m.run_id = %s AND h.status = 'running' AND NOT h.half_id = ANY(%s)",
                               (run_id, list(jobs))):
                finish_half(settings, kube, conn, run_name, half, None)
            combine_finished_matches(conn, run_id)

            # 2. Start pending halves while fewer than `parallel` judges are playing.
            running = sum(1 for h, job in jobs.items() if h not in done_ids)
            pending = halves(conn, "m.run_id = %s AND h.status = 'pending' AND m.status <> 'failed'",
                             (run_id,))
            for half in pending[: max(0, parallel - running)]:
                try:
                    launch_half(settings, kube, conn, run_id, half)
                except (RuntimeError, ApiException) as exc:
                    delete_half_pods(kube, half.half_id)
                    half.attempts += 1
                    retry_or_fail(conn, half, f"could not start: {exc}")

            counts = progress(conn, run_id)
            if counts != last:
                log("halves: " + ", ".join(f"{n} {s}" for s, n in sorted(counts.items())))
                last = counts
            unfinished_matches = conn.execute(
                "SELECT count(*) FROM matches WHERE run_id = %s AND status IN ('pending', 'running')",
                (run_id,)).fetchone()[0]
            if not unfinished_matches and not judge_jobs(kube, run_id):
                break
            time.sleep(POLL_SECONDS)

        conn.execute("UPDATE tournament_runs SET status = 'done', finished_at = now() WHERE run_id = %s",
                     (run_id,))
    log(f"run {run_name!r} finished")
    return cmd_status(settings, run_name)


# ---------------------------------------------------------------------------
# status
# ---------------------------------------------------------------------------

def print_table(cursor) -> None:
    headers = [c.name for c in cursor.description]
    rows = [["" if v is None else str(v) for v in row] for row in cursor.fetchall()]
    widths = [max(len(h), *(len(r[i]) for r in rows)) if rows else len(h) for i, h in enumerate(headers)]
    print("  ".join(h.ljust(w) for h, w in zip(headers, widths)))
    for row in rows:
        print("  ".join(v.ljust(w) for v, w in zip(row, widths)))


def cmd_status(settings: Settings, run_name: str) -> int:
    with connect(settings) as conn:
        run_id = run_id_for(conn, run_name)
        counts = progress(conn, run_id)
        print(f"\nrun {run_name!r} halves: " + ", ".join(f"{n} {s}" for s, n in sorted(counts.items())))
        failed = conn.execute(
            """SELECT h.half_id, h.match_id, h.half, h.attempts, left(h.error, 120) AS error
                 FROM half_results h JOIN matches m USING (match_id)
                WHERE m.run_id = %s AND h.status = 'failed'""", (run_id,))
        if failed.rowcount:
            print("\nfailed halves:")
            print_table(failed)
        print("\nstandings:")
        print_table(conn.execute(
            """SELECT team_slug, matches_played AS played, wins, chops, losses, points,
                      avg_bb_per_deal FROM standings WHERE run_id = %s
                ORDER BY points DESC, avg_bb_per_deal DESC""", (run_id,)))
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Round-robin tournament scheduler.")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("setup-cluster", help="namespace, NetworkPolicies and the judge's DB secret")
    p = sub.add_parser("plan", help="create a run with one match per pair of active agents")
    p.add_argument("run")
    p.add_argument("--deals", type=int, default=1000, help="deals per half (default 1000)")
    p = sub.add_parser("prepull", help="pull every image the run needs onto the node")
    p.add_argument("run")
    p = sub.add_parser("run", help="play every unfinished half")
    p.add_argument("run")
    p.add_argument("--parallel", type=int, default=4, help="halves at a time (default 4)")
    p = sub.add_parser("status", help="progress and standings")
    p.add_argument("run")
    args = parser.parse_args(argv)

    settings = Settings.from_env()
    if args.command == "setup-cluster":
        return cmd_setup_cluster(settings)
    if args.command == "plan":
        return cmd_plan(settings, args.run, args.deals)
    if args.command == "prepull":
        return cmd_prepull(settings, args.run)
    if args.command == "run":
        return cmd_run(settings, args.run, args.parallel)
    return cmd_status(settings, args.run)


if __name__ == "__main__":
    try:
        sys.exit(main())
    except KeyboardInterrupt:
        print("\nstopped; run the same command again to continue", file=sys.stderr)
        sys.exit(130)
