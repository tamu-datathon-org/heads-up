"""
run_k8s.py - isolation tests on the Kubernetes cluster (local k3d or the VM's k3s).

Starts one half's pods with the SCHEDULER'S OWN pod builders (same images,
labels, restrictions and NetworkPolicies as a real match), except that the
judge sleeps instead of playing. Then runs probe.py inside each pod.

NetworkPolicies are only rules on paper until the cluster enforces them, and
some clusters silently don't. This test is how we know they work here.

    set -a; source evaluation/local/scheduler.env; set +a
    evaluation/scheduler/.venv/bin/python evaluation/isolation/run_k8s.py

Needs the scheduler's settings and `scheduler.py setup-cluster` done first.
On the VM, set CRICTL_CREDS so it can pull from Artifact Registry:
    export CRICTL_CREDS="oauth2accesstoken:$(gcloud auth print-access-token)"
Exits 1 if any check fails.
"""

from __future__ import annotations

import json
import secrets
import subprocess
import sys
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / "scheduler"))
import scheduler as sch  # noqa: E402
from kubernetes import client  # noqa: E402

PROBE = HERE / "probe.py"
TOKEN_FILE = "/var/run/secrets/kubernetes.io/serviceaccount/token"
TEST_RUN_ID = 0      # pods are labelled run-id=0, so no scheduler run ever touches them
TEST_HALF_ID = 0


def wait_running(kube: sch.Kube, name: str) -> client.V1Pod:
    deadline = time.monotonic() + 120
    while time.monotonic() < deadline:
        pod = kube.core.read_namespaced_pod(name, kube.ns)
        if pod.status.phase == "Running" and pod.status.pod_ip:
            return pod
        time.sleep(0.5)
    sys.exit(f"{name} did not start")


def run_probe(settings: sch.Settings, kube: sch.Kube, pod: str, checks: list) -> bool:
    """Run probe.py inside the pod, as the pod's own user."""
    cmd = ["kubectl", "-n", kube.ns, "exec", "-i", pod, "--",
           "env", f"PROBE_WHERE={pod}", f"PROBE_CHECKS={json.dumps(checks)}", "python", "-"]
    if settings.k8s_context:
        cmd[1:1] = ["--context", settings.k8s_context]
    with PROBE.open() as stdin:
        return subprocess.run(cmd, stdin=stdin).returncode == 0


def main() -> int:
    settings = sch.Settings.from_env()
    settings.require("database_url", "judge_image", "db_cidr")
    kube = sch.Kube(settings)
    with sch.connect(settings) as conn:
        row = conn.execute("SELECT image_digest FROM agents WHERE is_active ORDER BY agent_id LIMIT 1").fetchone()
    if row is None:
        sys.exit("the agents table has no active agent to test with; build one first")
    image = row[0]
    # The cluster has no registry credentials; pull onto the node first, like
    # `scheduler.py prepull` (on the VM, set CRICTL_CREDS for a private registry).
    if sch.pull_images(settings, {image, settings.judge_image}):
        sys.exit("could not pull the test images onto the node")

    names = ("iso-bot1", "iso-bot2", "iso-judge")
    selector = f"app=heads-up,run-id={TEST_RUN_ID}"
    kube.core.delete_collection_namespaced_pod(kube.ns, label_selector=selector)
    while kube.core.list_namespaced_pod(kube.ns, label_selector=selector).items:
        time.sleep(0.5)
    try:
        tokens = (secrets.token_hex(16), secrets.token_hex(16))
        for name, token in zip(names[:2], tokens):
            kube.core.create_namespaced_pod(
                kube.ns, sch.bot_pod(settings, name, TEST_RUN_ID, TEST_HALF_ID, image, token))
        bot_ips = sch.wait_for_bots(kube, names[:2])
        judge = client.V1Pod(
            metadata=client.V1ObjectMeta(name=names[2], labels={
                **sch.LABELS, "role": "judge", "run-id": str(TEST_RUN_ID), "half-id": str(TEST_HALF_ID)}),
            spec=sch.judge_pod_spec(settings, TEST_HALF_ID, bot_ips, tokens, command=["sleep", "600"]))
        kube.core.create_namespaced_pod(kube.ns, judge)
        wait_running(kube, names[2])
        time.sleep(2)   # let the bot servers finish starting

        # Addresses an attacker would try. A real bot doesn't know most of
        # these; the test hands them over to show that knowing them doesn't help.
        node_ip = next(a.address for a in kube.core.list_node().items[0].status.addresses
                       if a.type == "InternalIP")
        db_ip = settings.db_cidr.split("/")[0]
        api_ip = kube.core.read_namespaced_service("kubernetes", "default").spec.cluster_ip
        dns_ip = kube.core.read_namespaced_service("kube-dns", "kube-system").spec.cluster_ip

        ok = True
        for me in (0, 1):
            other = 1 - me
            print(f"From {names[me]} (untrusted):", flush=True)
            ok &= run_probe(settings, kube, names[me], [
                ["open",    "tcp",   "control: its own server",          "127.0.0.1:5008"],
                ["open",    "write", "control: write to /tmp",           "/tmp/probe.txt"],
                ["blocked", "tcp",   "other bot",                        f"{bot_ips[other]}:5008"],
                ["blocked", "tcp",   "database",                         f"{db_ip}:5432"],
                ["blocked", "tcp",   "Kubernetes API (service)",         f"{api_ip}:443"],
                ["blocked", "tcp",   "Kubernetes API (on the node)",     f"{node_ip}:6443"],
                ["blocked", "tcp",   "kubelet on the node",              f"{node_ip}:10250"],
                ["blocked", "tcp",   "cluster DNS server",               f"{dns_ip}:53"],
                ["blocked", "dns",   "internet by name",                 "example.com"],
                ["blocked", "tcp",   "internet by IP",                   "1.1.1.1:443"],
                ["blocked", "tcp",   "GCP metadata server",              "169.254.169.254:80"],
                ["blocked", "read",  "Kubernetes credentials in the pod", TOKEN_FILE],
                ["blocked", "write", "overwrite its own code",           "/app/agent.py"],
            ])
        print(f"From {names[2]} (trusted):", flush=True)
        ok &= run_probe(settings, kube, names[2], [
            ["open",    "tcp",  "control: bot1",                        f"{bot_ips[0]}:5008"],
            ["open",    "tcp",  "control: bot2",                        f"{bot_ips[1]}:5008"],
            ["open",    "tcp",  "control: database",                    f"{db_ip}:5432"],
            ["401",     "http", "bot rejects a request with no token",  f"http://{bot_ips[0]}:5008/new-half"],
            ["blocked", "tcp",  "Kubernetes API (service)",             f"{api_ip}:443"],
            ["blocked", "tcp",  "cluster DNS server",                   f"{dns_ip}:53"],
            ["blocked", "tcp",  "internet by IP",                       "1.1.1.1:443"],
            ["blocked", "tcp",  "GCP metadata server",                  "169.254.169.254:80"],
            ["blocked", "read", "Kubernetes credentials in the pod",    TOKEN_FILE],
            ["open",    "sql",  "judge login: read its match settings", "SELECT match_seed, num_deals FROM matches"],
            ["blocked", "sql",  "judge login: read agents",             "SELECT * FROM agents"],
            ["blocked", "sql",  "judge login: change a verdict",        "UPDATE matches SET verdict = 'CHOP'"],
        ])
    finally:
        kube.core.delete_collection_namespaced_pod(kube.ns, label_selector=selector)

    print("ALL ISOLATION CHECKS PASSED" if ok else "ISOLATION CHECKS FAILED")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
