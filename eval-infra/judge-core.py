"""
judge-core.py - the tournament's INTERNAL judge. It plays one half of a
match exactly like judge_engine.py does, then saves the result in Postgres.

How it fits into the tournament
-------------------------------
The scheduler has already made the database rows (see schema.sql):
    matches        one row per pairing, holding the SECRET match_seed
    half_results   two rows per match (half 1 and half 2)

Each half runs in its own Kubernetes pod. The judge in that pod:
    1. reads the match's seed and number of deals from `matches`
    2. marks its half_results row 'running'
    3. plays the half (judge_engine.play_half, unchanged)
    4. saves HalfResult.to_dict() into half_results.result
    5. decides the match if it can, and writes that into the `matches` row

When an agent fails, it loses
-----------------------------
An agent FAILS a half if it forfeits it: it never started (no answer to
/new-half) or it hit ERROR_LIMIT errors (crashes, illegal actions, ...).
Running out of time bank is NOT a failure; that bot just checks or folds.

    * The half is saved as 'failed' with failed_agent = 'agent1' or 'agent2'.
    * The match becomes 'failed' and the failing agent gets a LOSS (0 points)
      no matter what the chips say. Its opponent gets the win (1 point).
    * If both agents failed (in the same half or one in each half), both
      get a loss and 0 points.

A failure that is nobody's bot (the judge crashed, Postgres was down, or
NEITHER bot answered, which usually means the pod itself is broken) is
saved as 'failed' with no blame. The match is left alone so the
scheduler can retry that half.

Commands
--------
    # One half, the way a tournament pod runs it:
    python judge-core.py --match-id 42 --half 1
    python judge-core.py --match-id 42 --half 2

    # Decide a match again from what is in the database:
    python judge-core.py combine --match-id 42

Settings (each option also falls back to an environment variable):
    DATABASE_URL     Postgres connection, e.g. postgresql://poker@db/poker
    MATCH_ID, HALF   which half to play
    AGENT1_URL, AGENT2_URL, AGENT1_TOKEN, AGENT2_TOKEN   same as judge_engine.py
    JOB_NAME         stored in half_results.k8s_job_name (set by the scheduler)

The seed is read from the database, never from the command line, so it
never shows up in pod specs or logs.

Needs: judge_engine.py, game.py and evaluator.py in the same folder,
plus `pip install "psycopg[binary]"`.
(The file name has a "-" in it, so other Python files can't import it.
That's fine: it is only meant to be run as a script.)
"""

from __future__ import annotations

import argparse
import os
import sys
import traceback
from dataclasses import dataclass
from typing import Any, Optional

import psycopg
from psycopg.types.json import Jsonb  # wraps a dict so it is stored as JSONB

# Reuse the real judge, so play and scoring are exactly the same as judge_engine.py.
import judge_engine as je
from evaluator import warmup
from game import STARTUP_TIMEOUT_SECONDS, AgentConfig

# Exit codes: the first three match judge_engine.py, the last one is new.
EXIT_OK = je.EXIT_OK                  # 0: the half finished (an agent failing still counts)
EXIT_BAD_ARGS = je.EXIT_BAD_ARGS      # 2: bad options, or no such match
EXIT_CANNOT_RUN = je.EXIT_CANNOT_RUN  # 3: the half could not be played
EXIT_DB_ERROR = 4                     # 4: Postgres could not be reached or updated

BOTH = "both"            # failed_agent / forfeited_agent value when both agents failed
BOTH_FORFEIT = "BOTH_FORFEIT"  # printed on the RESULT: line when both agents lose


# ---------------------------------------------------------------------------
# Who failed?
# ---------------------------------------------------------------------------

def blame_for(result: je.HalfResult) -> Optional[str]:
    """Which agent made this half fail: 'agent1', 'agent2', 'both' or None.

    stats.forfeited is True when a bot could not start the half or made
    ERROR_LIMIT errors (see judge_engine.HttpAgentHandle).
    """
    f1, f2 = result.stats_agent1.forfeited, result.stats_agent2.forfeited
    if f1 and f2:
        return BOTH
    if f1:
        return "agent1"
    if f2:
        return "agent2"
    return None


def blame_message(result: je.HalfResult, blamed: str) -> str:
    """A readable reason, e.g. 'agent2 forfeited: choose_action raised ...'."""
    names = ["agent1", "agent2"] if blamed == BOTH else [blamed]
    parts = []
    for name in names:
        stats = result.stats_agent1 if name == "agent1" else result.stats_agent2
        first = stats.error_messages[0] if stats.error_messages else "did not start the half"
        parts.append(f"{name} forfeited ({stats.errors} errors): {first}")
    return "\n".join(parts)


def first_line(text: Optional[str]) -> str:
    """The first line of a (possibly long) error, for one-line reasons."""
    return (text or "").strip().splitlines()[0] if (text or "").strip() else "no details"


# ---------------------------------------------------------------------------
# Talking to Postgres
# ---------------------------------------------------------------------------
# We open a FRESH connection for each short step instead of holding one open
# while the half is played. Playing can take minutes, and an idle connection
# could be dropped by the server or a proxy in the meantime.

def db_connect(url: str) -> psycopg.Connection:
    """Open a connection. autocommit=True means each statement saves at once,
    unless we group statements inside `with conn.transaction():`."""
    return psycopg.connect(url, autocommit=True)


def load_match(conn: psycopg.Connection, match_id: int) -> Optional[dict[str, Any]]:
    """Return the match row's seed, number of deals and status, or None."""
    row = conn.execute(
        "SELECT match_seed, num_deals, status FROM matches WHERE match_id = %s",
        (match_id,),
    ).fetchone()
    if row is None:
        return None
    return {"match_seed": row[0], "num_deals": row[1], "status": row[2]}


def claim_half(conn: psycopg.Connection, match_id: int, half: int,
               job_name: Optional[str], force: bool) -> Optional[str]:
    """Mark this half 'running'. Returns None on success, or a reason why
    there is nothing to do (the half is done, or the match was already
    decided by a forfeit). force=True replays it anyway.

    Everything happens in ONE transaction, and `FOR UPDATE` locks the rows,
    so two pods started for the same half can't both claim it at once.
    """
    with conn.transaction():
        match_status = conn.execute(
            "SELECT status FROM matches WHERE match_id = %s FOR UPDATE", (match_id,)
        ).fetchone()[0]

        # The scheduler normally creates this row; make it if it's missing.
        conn.execute(
            "INSERT INTO half_results (match_id, half) VALUES (%s, %s) "
            "ON CONFLICT (match_id, half) DO NOTHING",
            (match_id, half),
        )
        half_status = conn.execute(
            "SELECT status FROM half_results WHERE match_id = %s AND half = %s FOR UPDATE",
            (match_id, half),
        ).fetchone()[0]

        if not force:
            if half_status == "done":
                return f"match {match_id} half {half} is already done"
            if match_status == "failed":
                return f"match {match_id} was already decided because an agent failed"

        # Clear any old result, count this attempt, and remember which Job runs it.
        conn.execute(
            """
            UPDATE half_results
               SET status = 'running',
                   attempts = attempts + 1,
                   k8s_job_name = COALESCE(%s, k8s_job_name),
                   agent1_chips = NULL, agent2_chips = NULL,
                   result = NULL, error = NULL, failed_agent = NULL,
                   started_at = now(), finished_at = NULL
             WHERE match_id = %s AND half = %s
            """,
            (job_name, match_id, half),
        )
        # The match is in progress again. If it was already decided (only
        # possible with --force), wipe the old verdict: it is recomputed at the end.
        if match_status in ("done", "failed"):
            clear_verdict(conn, match_id)
        conn.execute(
            "UPDATE matches SET status = 'running' WHERE match_id = %s AND status <> 'running'",
            (match_id,),
        )
    return None


def clear_verdict(conn: psycopg.Connection, match_id: int) -> None:
    """Remove a match's verdict, so the standings stop counting it."""
    conn.execute(
        """
        UPDATE matches
           SET verdict = NULL, points_agent1 = NULL, points_agent2 = NULL,
               mean_bb = NULL, std_bb = NULL, stderr_bb = NULL,
               ci_low = NULL, ci_high = NULL, reason = NULL, result = NULL,
               forfeited_agent = NULL, finished_at = NULL
         WHERE match_id = %s
        """,
        (match_id,),
    )


def fail_half(url: str, match_id: int, half: int, error: str) -> None:
    """Mark this half 'failed' with NO blame (it wasn't a bot's fault), so
    the scheduler can retry it. If even that fails, the pod log has the error."""
    try:
        with db_connect(url) as conn:
            conn.execute(
                "UPDATE half_results SET status = 'failed', error = %s, failed_agent = NULL, "
                "finished_at = now() WHERE match_id = %s AND half = %s",
                (error, match_id, half),
            )
    except psycopg.Error as exc:
        print(f"could not record the failure in Postgres: {exc}", file=sys.stderr)


def save_half(conn: psycopg.Connection, match_id: int, half: int,
              result: je.HalfResult, blamed: Optional[str]) -> None:
    """Store a played half. It is 'done', or 'failed' if an agent forfeited
    (the chips and full result are kept either way, for reference).

    Hand logs are left out (include_logs=False), as schema.sql asks, because
    they would make every row very large.
    """
    conn.execute(
        """
        UPDATE half_results
           SET status = %s,
               failed_agent = %s,
               error = %s,
               agent1_chips = %s,
               agent2_chips = %s,
               result = %s,
               finished_at = now()
         WHERE match_id = %s AND half = %s
        """,
        ("failed" if blamed else "done", blamed,
         blame_message(result, blamed) if blamed else None,
         sum(result.nets_agent1), sum(result.nets_agent2),
         Jsonb(result.to_dict(include_logs=False)), match_id, half),
    )


@dataclass
class Decision:
    """What decide_match() wrote into the `matches` row.

    kind is 'played' (both halves done; match_result holds the verdict) or
    'forfeit' (forfeited is 'agent1', 'agent2' or 'both').
    """

    kind: str
    verdict: Optional[str]
    reason: str
    match_result: Optional[je.MatchResult] = None
    forfeited: Optional[str] = None


def decide_match(conn: psycopg.Connection, match_id: int) -> Optional[Decision]:
    """Look at both halves and, if the match can be decided, write the result
    into `matches`. Returns the Decision, or None if it can't be decided yet.

    Rules, checked in this order:
      1. An agent failed a half  -> match 'failed', that agent loses.
         (Both agents failed     -> match 'failed', both lose, 0 points each.)
      2. Both halves are 'done'  -> match 'done', normal verdict (combine_halves).
      3. Otherwise               -> wait for the other half / a retry.

    The match row is locked first (FOR UPDATE). If both pods finish at the
    same moment, the second waits here, then works from the same data, so
    the answer is the same. It's safe to call this as often as you like.
    """
    with conn.transaction():
        if conn.execute("SELECT 1 FROM matches WHERE match_id = %s FOR UPDATE",
                        (match_id,)).fetchone() is None:
            return None

        rows = conn.execute(
            "SELECT half, status, failed_agent, error, result FROM half_results "
            "WHERE match_id = %s ORDER BY half",
            (match_id,),
        ).fetchall()

        # --- Rule 1: someone failed. Collect every agent blamed in either half.
        blamed: set[str] = set()
        reasons: list[str] = []
        for half, status, failed_agent, error, _ in rows:
            if status == "failed" and failed_agent:
                blamed.update(("agent1", "agent2") if failed_agent == BOTH else (failed_agent,))
                reasons.append(f"half {half}: {first_line(error)}")

        if blamed:
            if blamed == {"agent1", "agent2"}:
                forfeited, verdict, points = BOTH, None, (0.0, 0.0)
                headline = "both agents failed, so both lose"
            elif blamed == {"agent1"}:
                forfeited, verdict, points = "agent1", je.AGENT2_WIN, (0.0, 1.0)
                headline = "agent1 failed, so agent1 loses"
            else:
                forfeited, verdict, points = "agent2", je.AGENT1_WIN, (1.0, 0.0)
                headline = "agent2 failed, so agent2 loses"
            reason = f"{headline} ({'; '.join(reasons)})"

            clear_verdict(conn, match_id)  # drop any normal verdict's bb numbers
            conn.execute(
                """
                UPDATE matches
                   SET status = 'failed', forfeited_agent = %s, verdict = %s,
                       points_agent1 = %s, points_agent2 = %s, reason = %s,
                       result = %s, finished_at = now()
                 WHERE match_id = %s
                """,
                (forfeited, verdict, points[0], points[1], reason,
                 Jsonb({"kind": "forfeit_result", "forfeited_agent": forfeited,
                        "verdict": verdict, "reason": reason,
                        "points": {"agent1": points[0], "agent2": points[1]}}),
                 match_id),
            )
            return Decision("forfeit", verdict, reason, forfeited=forfeited)

        # --- Rule 2: both halves were played cleanly.
        done = {half: result for half, status, _, _, result in rows if status == "done"}
        if 1 not in done or 2 not in done:
            return None  # Rule 3: not decidable yet

        # The same functions judge_engine.py uses for `combine h1.json h2.json`.
        match = je.combine_halves(je.HalfResult.from_dict(done[1]),
                                  je.HalfResult.from_dict(done[2]))
        conn.execute(
            """
            UPDATE matches
               SET status = 'done', forfeited_agent = NULL,
                   verdict = %s, points_agent1 = %s, points_agent2 = %s,
                   mean_bb = %s, std_bb = %s, stderr_bb = %s,
                   ci_low = %s, ci_high = %s, reason = %s, result = %s,
                   finished_at = COALESCE(finished_at, now())
             WHERE match_id = %s
            """,
            (match.verdict, match.points["agent1"], match.points["agent2"],
             match.mean_bb, match.std_bb, match.stderr_bb,
             match.ci[0], match.ci[1], match.reason,
             Jsonb(match.to_dict(include_logs=False)), match_id),
        )
        return Decision("played", match.verdict, match.reason, match_result=match)


def format_decision(match_id: int, decision: Decision) -> str:
    """The text printed once a match is decided. The last line is
    'RESULT: AGENT1_WIN', 'RESULT: AGENT2_WIN', 'RESULT: CHOP' or 'RESULT: BOTH_FORFEIT'."""
    if decision.kind == "played":
        return je.format_report(decision.match_result)  # exactly what judge_engine.py prints
    bar = "=" * 60
    result_word = decision.verdict or BOTH_FORFEIT
    return "\n".join([
        f"Match {match_id} decided by forfeit.",
        f"Reason: {decision.reason}",
        "",
        bar,
        f"  VERDICT: {result_word} (forfeited: {decision.forfeited})",
        bar,
        f"RESULT: {result_word}",
    ])


# ---------------------------------------------------------------------------
# Command line
# ---------------------------------------------------------------------------

def env_or_none(name: str) -> Optional[str]:
    """An environment variable, or None if it is unset or empty."""
    return os.environ.get(name) or None


def build_parser() -> argparse.ArgumentParser:
    """Options for playing one half. Each falls back to an environment variable."""
    p = argparse.ArgumentParser(
        description="Play ONE half of a tournament match and save it in Postgres.",
        epilog="To decide a match again: python judge-core.py combine --match-id 42",
    )
    p.add_argument("--match-id", type=int, default=env_or_none("MATCH_ID"),
                   help="matches.match_id to play (env MATCH_ID)")
    p.add_argument("--half", type=int, choices=(1, 2), default=env_or_none("HALF"),
                   help="which half: 1 or 2 (env HALF)")
    p.add_argument("--agent1", default=os.environ.get("AGENT1_URL", str(je.AGENT1_DEFAULT_PORT)),
                   help="agent1's URL or port (env AGENT1_URL)")
    p.add_argument("--agent2", default=os.environ.get("AGENT2_URL", str(je.AGENT2_DEFAULT_PORT)),
                   help="agent2's URL or port (env AGENT2_URL)")
    p.add_argument("--database-url", default=os.environ.get("DATABASE_URL"),
                   help="Postgres connection string (env DATABASE_URL)")
    p.add_argument("--job-name", default=env_or_none("JOB_NAME"),
                   help="stored in half_results.k8s_job_name (env JOB_NAME, set by the scheduler)")
    p.add_argument("--force", action="store_true",
                   help="replay the half even if it is done or the match was already decided")
    p.add_argument("--json", metavar="PATH", help="also write the half result to a JSON file")
    return p


def build_combine_parser() -> argparse.ArgumentParser:
    """Options for `python judge-core.py combine --match-id 42`."""
    p = argparse.ArgumentParser(prog="judge-core.py combine",
                                description="Decide a match from the halves stored in Postgres.")
    p.add_argument("--match-id", type=int, default=env_or_none("MATCH_ID"), help="env MATCH_ID")
    p.add_argument("--database-url", default=os.environ.get("DATABASE_URL"), help="env DATABASE_URL")
    return p


def main_play(argv: list[str]) -> int:
    """Play one half and save it. Mirrors judge_engine.main_play step by step."""
    args = build_parser().parse_args(argv)  # exits with code 2 on bad options
    if args.match_id is None or args.half is None:
        print("--match-id and --half are required (or set MATCH_ID and HALF)", file=sys.stderr)
        return EXIT_BAD_ARGS
    if not args.database_url:
        print("DATABASE_URL is not set (or pass --database-url)", file=sys.stderr)
        return EXIT_BAD_ARGS
    url, match_id, half = args.database_url, args.match_id, args.half

    # --- 1. Read the match and claim this half --------------------------------
    try:
        with db_connect(url) as conn:
            match = load_match(conn, match_id)
            if match is None:
                print(f"no match with match_id {match_id}", file=sys.stderr)
                return EXIT_BAD_ARGS
            skip_reason = claim_half(conn, match_id, half, args.job_name, args.force)
            if skip_reason:
                # e.g. a retried pod after a success: nothing to do (--force replays).
                print(f"{skip_reason}; nothing to do")
                print(f"RESULT: {je.HALF_DONE}")
                return EXIT_OK
    except psycopg.Error as exc:
        print(f"Postgres error before playing: {exc}", file=sys.stderr)
        return EXIT_DB_ERROR

    # --- 2. Connect to both bots (same as judge_engine.py) ------------------
    config = AgentConfig(num_hands=match["num_deals"])
    try:
        bot1 = je.HttpAgentHandle(je.bot_url(args.agent1), config, os.environ.get("AGENT1_TOKEN"))
        bot2 = je.HttpAgentHandle(je.bot_url(args.agent2), config, os.environ.get("AGENT2_TOKEN"))
    except ValueError as exc:
        print(f"bad bot address: {exc}", file=sys.stderr)
        fail_half(url, match_id, half, f"bad bot address: {exc}")
        return EXIT_BAD_ARGS

    # A bot that never comes up still "plays": it forfeits and plays
    # check-or-fold. Because it forfeited, it is blamed after the half (step 4).
    healthy = []
    for name, bot in (("agent1", bot1), ("agent2", bot2)):
        print(f"waiting for {name} at {bot.base_url} ...", flush=True)
        ok = bot.wait_healthy(STARTUP_TIMEOUT_SECONDS)
        if not ok:
            print(f"WARNING: {name} did not answer; it will forfeit.", flush=True)
        healthy.append(ok)
    if not any(healthy):
        # Both down at once almost always means the pod is broken, not two
        # bad bots, so nobody is blamed and the scheduler can retry.
        print("neither bot is reachable; nothing was played", file=sys.stderr)
        fail_half(url, match_id, half, "neither bot is reachable; nothing was played")
        return EXIT_CANNOT_RUN

    # --- 3. Play the half (the exact same function judge_engine.py uses) ----
    warmup()  # build the hand-ranking table before play starts
    try:
        half_result = je.play_half(bot1, bot2, match["match_seed"], half, match["num_deals"])
    except Exception:
        error = traceback.format_exc()
        print(error, file=sys.stderr)
        fail_half(url, match_id, half, f"judge crashed:\n{error}")
        return EXIT_CANNOT_RUN

    je._write_json(args.json, half_result.to_json(indent=2))
    print(je.format_half_report(half_result), flush=True)

    # --- 4. Did an agent fail? Save the half either way ----------------------
    blamed = blame_for(half_result)
    if blamed:
        print(f"\nHALF FAILED: {blame_message(half_result, blamed).splitlines()[0]}", flush=True)
    try:
        with db_connect(url) as conn:
            save_half(conn, match_id, half, half_result, blamed)
    except psycopg.Error as exc:
        # The half was played but not saved. Print it so it can be recovered
        # from the pod log, rather than being lost.
        print(f"Postgres error while saving the half: {exc}", file=sys.stderr)
        print("HALF_RESULT_JSON " + half_result.to_json(include_logs=False), flush=True)
        return EXIT_DB_ERROR

    # --- 5. Decide the match if we can ---------------------------------------
    try:
        with db_connect(url) as conn:
            decision = decide_match(conn, match_id)
    except (psycopg.Error, ValueError) as exc:
        # The half IS saved, so this is not fatal: `combine` can be rerun later.
        print(f"half saved, but deciding the match failed: {exc}", file=sys.stderr)
        print(f"fix it with: python judge-core.py combine --match-id {match_id}", file=sys.stderr)
        return EXIT_DB_ERROR

    if decision is None:
        print(f"saved match {match_id} half {half}; waiting for the other half")
        print(f"RESULT: {je.HALF_DONE}")
    else:
        print("\n" + format_decision(match_id, decision), flush=True)
    return EXIT_OK


def main_combine(argv: list[str]) -> int:
    """Decide a match from the halves in Postgres and write the verdict."""
    args = build_combine_parser().parse_args(argv)
    if args.match_id is None or not args.database_url:
        print("--match-id and DATABASE_URL are required", file=sys.stderr)
        return EXIT_BAD_ARGS
    try:
        with db_connect(args.database_url) as conn:
            decision = decide_match(conn, args.match_id)
    except (psycopg.Error, ValueError) as exc:
        print(f"cannot combine: {exc}", file=sys.stderr)
        return EXIT_DB_ERROR
    if decision is None:
        print(f"match {args.match_id} does not exist or can't be decided yet "
              "(needs both halves done, or a half an agent failed)", file=sys.stderr)
        return EXIT_BAD_ARGS
    print(format_decision(args.match_id, decision), flush=True)
    return EXIT_OK


def main(argv: Optional[list[str]] = None) -> int:
    """Entry point: `combine ...` decides a match again; anything else plays a half."""
    argv = sys.argv[1:] if argv is None else argv
    if argv and argv[0] == "combine":
        return main_combine(argv[1:])
    return main_play(argv)


if __name__ == "__main__":
    sys.exit(main())
