"""
build_submissions.py - build every team's bot and record the good ones in Postgres.

It reads the submissions CSV, runs build_agent.sh once per team (several at a
time), and for every build that SUCCEEDS it saves the team's image in the
`agents` table. Failed builds never touch the database: they go to a summary
CSV and a log file per team, so you can see exactly what went wrong.

Commands
--------
    python build_submissions.py build submissions.csv          build everyone who needs it
    python build_submissions.py build submissions.csv --dry-run  only check the CSV, build nothing
    python build_submissions.py build submissions.csv --only "Ace High" --force
                                                             rebuild one team, even if unchanged
    python build_submissions.py build submissions.csv --clean  WIPE the database, then build everyone
    python build_submissions.py list                          show the agents table
    python build_submissions.py remove "Ace High"             delete a team's row
    python build_submissions.py export-sql seed.sql           save the agents table as SQL

The CSV (no header row, exactly three columns):
    team name,github repo url,full 40-character commit sha
    Ace High,https://github.com/jdoe/poker-bot,3f9a1c0e8b7d6a5f4e3d2c1b0a9f8e7d6c5b4a39
Blank lines and lines starting with "#" are ignored.

Why there are never duplicates
------------------------------
Each team has ONE row in `agents` (team_slug is UNIQUE). A successful rebuild
REPLACES that row. A team whose row already has the submitted commit is
skipped (use --force to rebuild anyway). If a rebuild fails, the old row, and
so the team's last working image, is kept.

Settings come from environment variables (see build.env.example):
    DATABASE_URL   Postgres connection, e.g. postgresql://poker@localhost/poker
    GCP_PROJECT, BASE_IMAGE, ... are passed straight through to build_agent.sh

Needs: Python 3.10+, `pip install -r requirements-builder.txt` (psycopg).
"""

from __future__ import annotations

import argparse
import csv
import json
import math
import shutil
import uuid
import os
import re
import signal
import subprocess
import sys
import time
from concurrent.futures import Future, ThreadPoolExecutor, as_completed
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Optional

import psycopg

HERE = Path(__file__).resolve().parent
BUILD_SCRIPT = HERE / "build_agent.sh"
SCHEMA_FILE = HERE / "schema.sql"

DEFAULT_JOBS = 8                 # builds running at the same time
DEFAULT_TIMEOUT = 3600           # seconds before one team's whole build is stopped

# Final statuses a team can end up with in the summary.
BUILT = "BUILT"        # built, smoke-tested, pushed, and saved in the database
SKIPPED = "SKIPPED"    # already in the database at this exact commit
FAILED = "FAILED"      # build_agent.sh failed (the log says why)
INVALID = "INVALID"    # the CSV row itself is wrong; nothing was built
PLANNED = "PLANNED"    # --dry-run: would be built

# Same checks build_agent.sh makes, done early so bad rows fail instantly.
GITHUB_URL = re.compile(r"^https://github\.com/[A-Za-z0-9_-][A-Za-z0-9_.-]*/[A-Za-z0-9_-][A-Za-z0-9_.-]*$")
FULL_SHA = re.compile(r"^[0-9a-f]{40}$")


# ---------------------------------------------------------------------------
# Reading the CSV
# ---------------------------------------------------------------------------

def slugify(name: str) -> str:
    """Team name -> image-safe slug. "Ace's High!" -> "ace-s-high".

    Must give exactly the same answer as slugify() in build_agent.sh:
    lowercase A-Z, turn every run of other characters into one "-", and
    trim "-" from both ends. (Non-ASCII letters count as "other".)
    """
    lowered = "".join(ch.lower() if ch.isascii() else "-" for ch in name)
    return re.sub(r"[^a-z0-9]+", "-", lowered).strip("-")


def normalize_url(url: str) -> str:
    """Drop one trailing "/" and a trailing ".git", like build_agent.sh does."""
    url = url.strip()
    if url.endswith("/"):
        url = url[:-1]
    if url.endswith(".git"):
        url = url[:-4]
    return url


@dataclass
class Submission:
    """One row of the CSV, plus what happened to it."""

    line: int                  # line number in the CSV (for error messages)
    team_name: str
    repo_url: str
    commit_sha: str
    slug: str
    status: str = ""
    exit_code: Optional[int] = None
    message: str = ""
    image_digest: str = ""
    added_bytes: Optional[int] = None
    seconds: float = 0.0
    log_file: str = ""
    notes: list[str] = field(default_factory=list)


def read_submissions(path: Path) -> list[Submission]:
    """Read and check every row. Rows with problems get status INVALID."""
    subs: list[Submission] = []
    with open(path, newline="", encoding="utf-8-sig") as f:  # utf-8-sig drops an Excel BOM
        for line_no, row in enumerate(csv.reader(f), start=1):
            cells = [c.strip() for c in row]
            if not any(cells) or cells[0].startswith("#"):
                continue  # blank line or comment
            if len(cells) != 3:
                sub = Submission(line_no, ",".join(cells), "", "", "")
                sub.status, sub.message = INVALID, f"expected 3 columns, found {len(cells)}"
                subs.append(sub)
                continue

            name, url, sha = cells[0], normalize_url(cells[1]), cells[2].lower()
            sub = Submission(line_no, name, url, sha, slugify(name))
            if not sub.slug:
                sub.status, sub.message = INVALID, "team name has no letters or digits"
            elif len(sub.slug) > 63:
                sub.status, sub.message = INVALID, "team name is too long"
            elif not GITHUB_URL.match(url):
                sub.status, sub.message = INVALID, f"not a GitHub repo URL: {url!r}"
            elif not FULL_SHA.match(sha):
                sub.status, sub.message = INVALID, f"not a full 40-character commit SHA: {sha!r}"
            subs.append(sub)
    return subs


def find_duplicate_slugs(subs: list[Submission]) -> dict[str, list[Submission]]:
    """Teams whose names turn into the same slug (e.g. "Ace High" and "ace-high")."""
    by_slug: dict[str, list[Submission]] = {}
    for sub in subs:
        if sub.slug:
            by_slug.setdefault(sub.slug, []).append(sub)
    return {slug: rows for slug, rows in by_slug.items() if len(rows) > 1}


# ---------------------------------------------------------------------------
# The database
# ---------------------------------------------------------------------------

def connect() -> psycopg.Connection:
    """Open the Postgres connection named by DATABASE_URL."""
    url = os.environ.get("DATABASE_URL")
    if not url:
        sys.exit("DATABASE_URL is not set (see build.env.example)")
    try:
        conn = psycopg.connect(url, autocommit=True)
    except psycopg.OperationalError as exc:
        sys.exit(f"cannot connect to Postgres: {exc}")
    # Make sure schema.sql has been run.
    if conn.execute("SELECT to_regclass('public.agents')").fetchone()[0] is None:
        sys.exit("the 'agents' table does not exist yet; run: psql \"$DATABASE_URL\" -f schema.sql")
    return conn


def current_commits(conn: psycopg.Connection) -> dict[str, tuple[str, str]]:
    """Repository and commit identity for every registered team."""
    return {slug: (url, sha) for slug, url, sha in conn.execute("SELECT team_slug, repo_url, commit_sha FROM agents").fetchall()}


def save_agent(conn: psycopg.Connection, sub: Submission, image_ref: str) -> None:
    """Insert the team's row, or REPLACE it if the team is already there.

    is_active is left alone on a rebuild, so a benched team stays benched.
    """
    conn.execute(
        """
        INSERT INTO agents (team_slug, team_name, repo_url, commit_sha,
                            image_ref, image_digest, added_bytes, built_at)
        VALUES (%s, %s, %s, %s, %s, %s, %s, now())
        ON CONFLICT (team_slug) DO UPDATE SET
            team_name    = EXCLUDED.team_name,
            repo_url     = EXCLUDED.repo_url,
            commit_sha   = EXCLUDED.commit_sha,
            image_ref    = EXCLUDED.image_ref,
            image_digest = EXCLUDED.image_digest,
            added_bytes  = EXCLUDED.added_bytes,
            built_at     = now()
        """,
        (sub.slug, sub.team_name, sub.repo_url, sub.commit_sha,
         image_ref, sub.image_digest, sub.added_bytes),
    )


# ---------------------------------------------------------------------------
# Running build_agent.sh
# ---------------------------------------------------------------------------

def run_build(sub: Submission, log_dir: Path, timeout: float) -> dict:
    """Build one team (runs in a worker thread). Returns the script's result.

    All of the script's output goes to <log_dir>/<slug>.log. The result is
    the JSON on its final "RESULT_JSON " line.
    """
    log_path = log_dir / f"{sub.slug}.log"
    sub.log_file = str(log_path)
    start = time.monotonic()
    with open(log_path, "w", encoding="utf-8") as log:
        # start_new_session puts the script and everything it starts (git,
        # docker) in its own process group, so a timeout can stop all of it.
        proc = subprocess.Popen(
            ["bash", str(BUILD_SCRIPT), sub.team_name, sub.repo_url, sub.commit_sha],
            stdout=log, stderr=subprocess.STDOUT, start_new_session=True,
        )
        try:
            proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            # Ask nicely first (lets the script clean up), then force it.
            os.killpg(proc.pid, signal.SIGTERM)
            try:
                proc.wait(timeout=30)
            except subprocess.TimeoutExpired:
                os.killpg(proc.pid, signal.SIGKILL)
                proc.wait()
            sub.seconds = time.monotonic() - start
            return {"status": "failed", "exit_code": None,
                    "message": f"stopped after the {timeout:g}s time limit"}
    sub.seconds = time.monotonic() - start
    return read_result(log_path, proc.returncode)


def read_result(log_path: Path, returncode: int) -> dict:
    """Find the final RESULT_JSON line in a build log."""
    result = None
    with open(log_path, encoding="utf-8", errors="replace") as f:
        for line in f:
            if line.startswith("RESULT_JSON "):
                try:
                    result = json.loads(line[len("RESULT_JSON "):])
                except ValueError:
                    pass
    if returncode != 0 or not isinstance(result, dict):
        return {"status": "failed", "exit_code": returncode,
                "message": "build_agent.sh stopped without reporting a result (see the log)"}
    return result


def preflight(base_image: str) -> None:
    """Check Docker works and download the base image once, before the
    parallel builds start (otherwise every build would download it at once)."""
    for command in ("docker", "git", "timeout", "python3"):
        if shutil.which(command) is None:
            sys.exit(f"required command not found: {command}")
    if not os.environ.get("GCP_PROJECT"):
        sys.exit("GCP_PROJECT is not set")
    if not re.fullmatch(r"[^\s@]+@sha256:[0-9a-f]{64}", base_image):
        sys.exit("BASE_IMAGE must be pinned to a full sha256 digest")
    if not BUILD_SCRIPT.is_file():
        sys.exit(f"missing {BUILD_SCRIPT}")
    if subprocess.run(["docker", "info"], capture_output=True).returncode != 0:
        sys.exit("Docker is not running, or this user can't use it (try: sudo usermod -aG docker $USER)")
    if not base_image:
        sys.exit("BASE_IMAGE is not set (see build.env.example)")
    print(f"pulling base image {base_image} ...", flush=True)
    if subprocess.run(["docker", "pull", "--platform", "linux/amd64", "--quiet", base_image]).returncode != 0:
        sys.exit("could not pull the base image (check BASE_IMAGE and 'gcloud auth configure-docker')")


# ---------------------------------------------------------------------------
# Reporting
# ---------------------------------------------------------------------------

def mb(n: Optional[int]) -> str:
    """Bytes -> '286' (MB), or '' if unknown."""
    return "" if n is None else str(round(n / 1048576))


def write_summary(path: Path, subs: list[Submission]) -> None:
    """One CSV row per submission: what happened and where the log is."""
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["csv_line", "team_name", "team_slug", "status", "exit_code", "message",
                    "notes", "commit_sha", "image_digest", "added_mb", "seconds", "log_file"])
        for s in subs:
            w.writerow([s.line, s.team_name, s.slug, s.status, s.exit_code if s.exit_code is not None else "",
                        s.message, "; ".join(s.notes), s.commit_sha, s.image_digest,
                        mb(s.added_bytes), round(s.seconds), s.log_file])


def print_table(subs: list[Submission]) -> None:
    """A short readable summary at the end of the run."""
    print()
    print(f"{'STATUS':8} {'TEAM':28} {'MB':>6} {'TIME':>6}  DETAILS")
    for s in sorted(subs, key=lambda x: (x.status, x.slug)):
        parts = ([s.message] if s.status in (FAILED, INVALID) else []) + s.notes
        detail = " | ".join(p for p in parts if p)
        t = f"{s.seconds / 60:.1f}m" if s.seconds else ""
        print(f"{s.status:8} {s.team_name[:28]:28} {mb(s.added_bytes):>6} {t:>6}  {detail}")
    counts = {st: sum(1 for s in subs if s.status == st) for st in (BUILT, SKIPPED, PLANNED, FAILED, INVALID)}
    print()
    print("  ".join(f"{k.lower()}: {v}" for k, v in counts.items() if v))


# ---------------------------------------------------------------------------
# Commands
# ---------------------------------------------------------------------------

def wipe_database(conn: psycopg.Connection, assume_yes: bool) -> bool:
    """--clean: run schema.sql, which DELETES every tournament table
    (agents, runs, matches, results) and creates them again, empty.

    Asks for confirmation first unless --yes was given. Returns False if
    the user said no.
    """
    if not SCHEMA_FILE.is_file():
        sys.exit(f"--clean needs {SCHEMA_FILE}, which is missing")
    teams = conn.execute("SELECT count(*) FROM agents").fetchone()[0]
    matches = conn.execute("SELECT count(*) FROM matches").fetchone()[0]
    print(f"--clean will DELETE all {teams} agent(s) and {matches} match(es) from the database,")
    print("then build every team in the CSV from scratch. (Images in Artifact Registry are kept.)")
    if not assume_yes:
        try:
            answer = input("Type 'yes' to continue: ")
        except EOFError:          # no keyboard attached (e.g. run from a script)
            answer = ""
        if answer.strip().lower() != "yes":
            return False
    # schema.sql runs inside its own BEGIN/COMMIT, so a failure changes nothing.
    conn.execute(SCHEMA_FILE.read_text(encoding="utf-8"))
    print("database wiped and recreated from schema.sql")
    return True


def cmd_build(args: argparse.Namespace) -> int:
    """Build every submission that needs it."""
    subs = read_submissions(Path(args.csv))
    if not subs:
        print("the CSV has no submissions")
        return 1

    # Two different rows that turn into the same team slug are ambiguous
    # (which one is the real team?), so stop before building anything.
    dupes = find_duplicate_slugs(subs)
    if dupes:
        print("STOPPED: these rows have team names that turn into the same slug.")
        print("Keep one row per team (or rename a team) and run again:")
        for slug, rows in dupes.items():
            lines = ", ".join(f"line {r.line} ({r.team_name!r})" for r in rows)
            print(f"  {slug}: {lines}")
        return 1

    # --only: build just the named teams (by team name or slug).
    # --clean wipes EVERY team, so it makes no sense with --only.
    if args.clean and args.only:
        print("--clean rebuilds everyone; it can't be combined with --only")
        return 2

    if args.only:
        wanted = {slugify(name) for name in args.only}
        unknown = wanted - {s.slug for s in subs}
        if unknown:
            print(f"--only: not in the CSV: {', '.join(sorted(unknown))}")
            return 1
        subs = [s for s in subs if s.slug in wanted]

    if not args.dry_run:
        if any(os.environ.get(k) == "1" for k in ("NO_PUSH", "SKIP_SMOKE")):
            sys.exit("batch registration requires pushing and smoke testing; unset NO_PUSH and SKIP_SMOKE")
        preflight(os.environ.get("BASE_IMAGE", ""))
    conn = None if args.dry_run else connect()
    if conn is not None and args.clean:
        if not wipe_database(conn, args.yes):
            print("cancelled; nothing was changed")
            return 1
    existing = current_commits(conn) if conn else {}

    # Decide what to do with each valid row.
    to_build: list[Submission] = []
    for sub in subs:
        if sub.status == INVALID:
            continue
        if existing.get(sub.slug) == (sub.repo_url, sub.commit_sha) and not args.force:
            sub.status, sub.notes = SKIPPED, ["already built at this commit (use --force to rebuild)"]
        elif args.dry_run:
            sub.status = PLANNED
        else:
            to_build.append(sub)

    # Every run gets its own folder of logs: build-logs/2026-11-04_101500/
    run_dir = Path(args.log_dir) / (datetime.now().strftime("%Y-%m-%d_%H%M%S") + "_" + uuid.uuid4().hex[:8])
    run_dir.mkdir(parents=True, exist_ok=True)

    if to_build:
        print(f"building {len(to_build)} team(s), {args.jobs} at a time; logs in {run_dir}/", flush=True)
        done = 0
        with ThreadPoolExecutor(max_workers=args.jobs) as pool:
            futures: dict[Future, Submission] = {
                pool.submit(run_build, sub, run_dir, args.timeout): sub for sub in to_build
            }
            # Results are handled here, in the main thread, one at a time,
            # so only this thread ever talks to the database.
            for future in as_completed(futures):
                sub = futures[future]
                done += 1
                try:
                    result = future.result()
                except Exception as exc:  # a bug here must not stop the other builds
                    result = {"status": "failed", "exit_code": None, "message": f"runner error: {exc}"}
                record_result(conn, sub, result, existing)
                print(f"[{done}/{len(to_build)}] {sub.status:7} {sub.team_name}  {sub.message}", flush=True)

    summary = run_dir / "summary.csv"
    write_summary(summary, subs)
    print_table(subs)
    print(f"\nsummary: {summary}")
    return 1 if any(s.status in (FAILED, INVALID) for s in subs) else 0


def record_result(conn: Optional[psycopg.Connection], sub: Submission, result: dict,
                  existing: dict[str, tuple[str, str]]) -> None:
    """Store one finished build: save it in Postgres if it worked."""
    sub.exit_code = result.get("exit_code")
    sub.message = str(result.get("message", ""))
    sub.added_bytes = result.get("added_bytes")
    digest = result.get("image_digest") or ""

    expected_repo = f"{os.environ.get('AR_LOCATION', 'us-south1')}-docker.pkg.dev/{os.environ.get('GCP_PROJECT', '')}/{os.environ.get('AGENTS_REPO', 'poker-agents')}/{sub.slug}"
    valid = (result.get("exit_code") == 0
             and result.get("team_slug") == sub.slug
             and result.get("commit_sha") == sub.commit_sha
             and result.get("image_ref") == f"{expected_repo}:{sub.commit_sha}"
             and isinstance(digest, str)
             and re.fullmatch(re.escape(expected_repo) + r"@sha256:[0-9a-f]{64}", digest)
             and type(sub.added_bytes) is int and sub.added_bytes >= 0)
    if result.get("status") == "ok" and not valid:
        sub.message = "invalid or mismatched build result"
    if result.get("status") == "ok" and valid and conn is not None:
        sub.image_digest = digest
        if result.get("team_slug") and result["team_slug"] != sub.slug:
            sub.notes.append(f"warning: script slug {result['team_slug']!r} differs from runner slug")
        try:
            save_agent(conn, sub, str(result.get("image_ref", "")))
        except psycopg.Error as exc:
            sub.status, sub.message = FAILED, f"built and pushed, but saving to Postgres failed: {exc}"
            return
        sub.status = BUILT
        if sub.slug in existing:
            sub.notes.append(f"replaced previous build (commit {existing[sub.slug][1][:7]})")
        return

    sub.status = FAILED
    if result.get("status") == "ok" and not digest:
        sub.message = "build succeeded but no image digest was reported (was NO_PUSH=1 set?)"
    if sub.slug in existing:
        sub.notes.append(f"KEPT previous working image (commit {existing[sub.slug][1][:7]})")


def cmd_list(args: argparse.Namespace) -> int:
    """Print the agents table."""
    conn = connect()
    rows = conn.execute(
        "SELECT team_slug, team_name, left(commit_sha, 7), added_bytes, is_active, built_at "
        "FROM agents ORDER BY team_slug").fetchall()
    print(f"{'SLUG':24} {'TEAM':28} {'COMMIT':7} {'MB':>6} {'ACTIVE':6} BUILT AT")
    for slug, name, sha, added, active, built in rows:
        print(f"{slug[:24]:24} {name[:28]:28} {sha:7} {mb(added):>6} {'yes' if active else 'no':6} "
              f"{built:%Y-%m-%d %H:%M}")
    print(f"\n{len(rows)} agent(s)")
    return 0


def cmd_remove(args: argparse.Namespace) -> int:
    """Delete teams' rows (only allowed before they have played matches)."""
    conn = connect()
    status = 0
    for name in args.teams:
        slug = slugify(name)
        try:
            cur = conn.execute("DELETE FROM agents WHERE team_slug = %s", (slug,))
        except psycopg.errors.ForeignKeyViolation:
            print(f"{slug}: has match results, so it can't be deleted. To stop it playing instead:")
            print(f"    UPDATE agents SET is_active = FALSE WHERE team_slug = '{slug}';")
            status = 1
            continue
        if cur.rowcount:
            print(f"{slug}: removed")
        else:
            print(f"{slug}: not found")
            status = 1
    return status


def sql_text(value: object) -> str:
    """A value written as SQL: NULL, a number, TRUE/FALSE, or a quoted string."""
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, int):
        return str(value)
    return "'" + str(value).replace("'", "''") + "'"   # '' is how SQL writes a quote


def cmd_export_sql(args: argparse.Namespace) -> int:
    """Write the agents table as INSERT statements (a backup, like the old seed.sql)."""
    conn = connect()
    cols = ["team_slug", "team_name", "repo_url", "commit_sha", "image_ref",
            "image_digest", "added_bytes", "is_active", "built_at"]
    rows = conn.execute(f"SELECT {', '.join(cols)} FROM agents ORDER BY team_slug").fetchall()
    with open(args.path, "w", encoding="utf-8") as f:
        f.write(f"-- agents exported {datetime.now():%Y-%m-%d %H:%M}. Load with: psql \"$DATABASE_URL\" -f {args.path}\n")
        f.write("BEGIN;\n")
        for row in rows:
            values = [sql_text(v.isoformat() if isinstance(v, datetime) else v) for v in row]
            updates = ", ".join(f"{c} = EXCLUDED.{c}" for c in cols[1:])
            f.write(f"INSERT INTO agents ({', '.join(cols)}) VALUES ({', '.join(values)})\n"
                    f"  ON CONFLICT (team_slug) DO UPDATE SET {updates};\n")
        f.write("COMMIT;\n")
    print(f"wrote {len(rows)} agent(s) to {args.path}")
    return 0


def build_parser() -> argparse.ArgumentParser:
    """The command-line options."""
    p = argparse.ArgumentParser(description="Build poker bot submissions and record them in Postgres.")
    sub = p.add_subparsers(dest="command", required=True)

    b = sub.add_parser("build", help="build submissions from a CSV")
    b.add_argument("csv", help="team name,repo url,commit sha (no header)")
    b.add_argument("--jobs", type=int, default=DEFAULT_JOBS, help=f"builds at once (default {DEFAULT_JOBS})")
    b.add_argument("--only", action="append", metavar="TEAM", help="only this team (repeatable)")
    b.add_argument("--force", action="store_true", help="rebuild even if this commit is already built")
    b.add_argument("--dry-run", action="store_true", help="check the CSV and show the plan; build nothing")
    b.add_argument("--clean", action="store_true",
                   help="WIPE the whole database (runs schema.sql), then build every team fresh")
    b.add_argument("--yes", action="store_true", help="with --clean: don't ask for confirmation")
    b.add_argument("--timeout", type=float, default=DEFAULT_TIMEOUT, help="seconds per team (default 3600)")
    b.add_argument("--log-dir", default="build-logs", help="where logs go (default build-logs/)")
    b.set_defaults(func=cmd_build)

    sub.add_parser("list", help="show the agents table").set_defaults(func=cmd_list)

    r = sub.add_parser("remove", help="delete teams from the agents table")
    r.add_argument("teams", nargs="+", metavar="TEAM")
    r.set_defaults(func=cmd_remove)

    e = sub.add_parser("export-sql", help="save the agents table as an SQL file")
    e.add_argument("path")
    e.set_defaults(func=cmd_export_sql)
    return p


def main(argv: Optional[list[str]] = None) -> int:
    """Entry point."""
    args = build_parser().parse_args(argv)
    if getattr(args, "jobs", 1) < 1:
        print("--jobs must be at least 1")
        return 2
    if hasattr(args, "timeout") and (not math.isfinite(args.timeout) or args.timeout <= 0):
        print("--timeout must be finite and positive")
        return 2
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())
