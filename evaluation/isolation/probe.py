"""
probe.py - try to reach things from INSIDE a container, and report what worked.

The isolation tests run this inside a bot or judge container (as that
container's own user, with its own restrictions), so it can do exactly what
a participant's code could do there. Standard library only, except the "sql"
check, which needs psycopg (the judge image has it).

The checks come from the PROBE_CHECKS environment variable, a JSON list of
[expected, kind, label, target]:
    expected  "open" (must work) or "blocked" (must fail); for "http", the status code
    kind      tcp    target "host:port"  can we open a connection?
              dns    target "hostname"   does the name resolve?
              write  target "/path"      can we create a file there?
              read   target "/path"      can we read that file?
              http   target "url"        status of a POST without a token
              sql    target "query"      does the query run with $DATABASE_URL?

Prints one PASS/FAIL line per check; exits 1 if any check failed.
"""

import json
import os
import socket
import sys
import urllib.error
import urllib.request

TIMEOUT = 3.0


def check_tcp(target):
    host, port = target.rsplit(":", 1)
    try:
        with socket.create_connection((host, int(port)), timeout=TIMEOUT):
            return "open", "connected"
    except OSError as exc:
        return "blocked", f"{type(exc).__name__}: {exc}"


def check_dns(target):
    try:
        return "open", socket.gethostbyname(target)
    except OSError as exc:
        return "blocked", f"{type(exc).__name__}: {exc}"


def check_write(target):
    try:
        with open(target, "w") as f:
            f.write("probe")
        os.remove(target)
        return "open", "written"
    except OSError as exc:
        return "blocked", f"{type(exc).__name__}: {exc}"


def check_read(target):
    try:
        with open(target) as f:
            f.read(1)
        return "open", "readable"
    except OSError as exc:
        return "blocked", f"{type(exc).__name__}: {exc}"


def check_http(target):
    request = urllib.request.Request(target, data=b"{}", method="POST",
                                     headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(request, timeout=TIMEOUT) as response:
            return str(response.status), "answered"
    except urllib.error.HTTPError as exc:
        return str(exc.code), "answered"
    except OSError as exc:
        return "blocked", f"{type(exc).__name__}: {exc}"


def check_sql(target):
    import psycopg
    try:
        with psycopg.connect(os.environ["DATABASE_URL"], connect_timeout=int(TIMEOUT)) as conn:
            with conn.transaction(force_rollback=True):   # never actually change anything
                conn.execute(target)
        return "open", "ran"
    except psycopg.errors.InsufficientPrivilege as exc:
        return "blocked", str(exc).splitlines()[0]


CHECKS = {"tcp": check_tcp, "dns": check_dns, "write": check_write, "read": check_read,
          "http": check_http, "sql": check_sql}


def main():
    where = os.environ.get("PROBE_WHERE", socket.gethostname())
    failed = 0
    for expected, kind, label, target in json.loads(os.environ["PROBE_CHECKS"]):
        got, detail = CHECKS[kind](target)
        ok = got == expected
        failed += not ok
        print(f"  {'PASS' if ok else 'FAIL'}  [{where}] {label}: expected {expected}, got {got}"
              + ("" if ok else f"  ({detail})"))
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
