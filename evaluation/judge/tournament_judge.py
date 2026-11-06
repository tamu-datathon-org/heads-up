"""
tournament_judge.py - the judge that runs inside a tournament pod.

A thin wrapper around participant-bundle/judge_engine.py. The game, the
timing rules and the scoring are imported UNCHANGED, so the tournament plays
exactly the game participants test against. This file only adds Postgres:

    python tournament_judge.py play-half
        Play ONE half and save it in half_results (+ every hand in half_logs).
        This is what a judge pod runs.

    python tournament_judge.py combine <match_id>
        Pair a match's two finished halves and save the verdict in matches.
        Run by the scheduler (trusted, on the VM), never by a judge pod.

Settings for play-half (environment variables, set by the scheduler):
    DATABASE_URL                 postgresql://judge:<password>@<host>:5432/poker
    HALF_ID                      which half_results row to play
    AGENT1_URL, AGENT2_URL       http://<bot pod address>:5008
    AGENT1_TOKEN, AGENT2_TOKEN   each bot's secret token
The match seed and number of deals are read from the database, so the seed
never appears in a pod spec where it could leak.

Exit codes: 0 the half was played and saved, 2 bad settings or a half that
can't be played, 3 the half failed (saved as status 'failed' with the reason).
"""

from __future__ import annotations

import argparse
import os
import sys
import traceback

import psycopg
from psycopg.types.json import Jsonb

from evaluator import warmup
from game import STARTUP_TIMEOUT_SECONDS, AgentConfig
from judge_engine import (
    HalfResult,
    HttpAgentHandle,
    combine_halves,
    format_half_report,
    format_report,
    play_half,
)

EXIT_OK = 0
EXIT_BAD_ARGS = 2
EXIT_FAILED = 3


def require_env(name: str) -> str:
    """Read a required environment variable, or stop with a clear message."""
    value = os.environ.get(name)
    if not value:
        print(f"missing environment variable {name}", file=sys.stderr)
        sys.exit(EXIT_BAD_ARGS)
    return value


# ---------------------------------------------------------------------------
# play-half: what a judge pod runs
# ---------------------------------------------------------------------------

def load_half(conn: psycopg.Connection, half_id: int) -> tuple[int, str, int, str]:
    """Return (half, match_seed, num_deals, status) for one half_results row."""
    row = conn.execute(
        """SELECT h.half, m.match_seed, m.num_deals, h.status
             FROM half_results h JOIN matches m USING (match_id)
            WHERE h.half_id = %s""",
        (half_id,),
    ).fetchone()
    if row is None:
        raise LookupError(f"half_results has no row with half_id {half_id}")
    return row


def mark_running(conn: psycopg.Connection, half_id: int) -> None:
    conn.execute(
        """UPDATE half_results
              SET status = 'running', started_at = now(), finished_at = NULL, error = NULL
            WHERE half_id = %s""",
        (half_id,),
    )


def save_half(conn: psycopg.Connection, half_id: int, result: HalfResult) -> None:
    """Store the result (without hands) and, separately, every hand."""
    with conn.transaction():
        conn.execute(
            """UPDATE half_results
                  SET status = 'done', result = %s, agent1_chips = %s, agent2_chips = %s,
                      error = NULL, finished_at = now()
                WHERE half_id = %s""",
            (Jsonb(result.to_dict(include_logs=False)),
             sum(result.nets_agent1), sum(result.nets_agent2), half_id),
        )
        conn.execute(
            """INSERT INTO half_logs (half_id, hands) VALUES (%s, %s)
               ON CONFLICT (half_id) DO UPDATE SET hands = EXCLUDED.hands""",
            (half_id, Jsonb(result.logs or [])),
        )


def save_failure(database_url: str, half_id: int, error: str) -> None:
    """Record why a half failed. Uses a fresh connection, since the old one
    may be the thing that broke."""
    try:
        with psycopg.connect(database_url, autocommit=True) as conn:
            conn.execute(
                """UPDATE half_results SET status = 'failed', error = %s, finished_at = now()
                    WHERE half_id = %s""",
                (error[-4000:], half_id),
            )
    except Exception:
        traceback.print_exc()  # nothing more we can do; the scheduler sees the pod fail


def cmd_play_half() -> int:
    database_url = require_env("DATABASE_URL")
    half_id = int(require_env("HALF_ID"))
    urls = (require_env("AGENT1_URL"), require_env("AGENT2_URL"))
    tokens = (os.environ.get("AGENT1_TOKEN"), os.environ.get("AGENT2_TOKEN"))

    # Read the job and mark it running, then disconnect: a half takes a while
    # and there is no reason to hold a database connection open meanwhile.
    with psycopg.connect(database_url, autocommit=True) as conn:
        half, seed, num_deals, status = load_half(conn, half_id)
        if status == "done":
            print(f"half {half_id} is already done; refusing to play it again", file=sys.stderr)
            return EXIT_BAD_ARGS
        mark_running(conn, half_id)

    try:
        config = AgentConfig(num_hands=num_deals)
        bots = [HttpAgentHandle(url, config, token) for url, token in zip(urls, tokens)]

        # A bot that never comes up forfeits (its seat plays check-or-fold);
        # if NEITHER does, something is wrong with the pod, not the bots.
        healthy = []
        for name, bot in zip(("agent1", "agent2"), bots):
            print(f"waiting for {name} at {bot.base_url} ...", flush=True)
            ok = bot.wait_healthy(STARTUP_TIMEOUT_SECONDS)
            if not ok:
                print(f"WARNING: {name} did not answer; it will forfeit.", flush=True)
            healthy.append(ok)
        if not any(healthy):
            raise RuntimeError("neither bot answered; not playing this half")

        warmup()
        result = play_half(bots[0], bots[1], seed, half, num_deals, keep_logs=True)
        with psycopg.connect(database_url, autocommit=True) as conn:
            save_half(conn, half_id, result)
    except Exception:
        error = traceback.format_exc()
        print(error, file=sys.stderr, flush=True)
        save_failure(database_url, half_id, error)
        return EXIT_FAILED

    print(format_half_report(result), flush=True)
    return EXIT_OK


# ---------------------------------------------------------------------------
# combine: run by the scheduler once both halves of a match are done
# ---------------------------------------------------------------------------

def combine_match(conn: psycopg.Connection, match_id: int) -> str:
    """Score a match from its two saved halves and store the verdict.
    Returns the readable report. Raises ValueError if a half isn't done."""
    rows = conn.execute(
        "SELECT half, status, result FROM half_results WHERE match_id = %s ORDER BY half",
        (match_id,),
    ).fetchall()
    if [(half, status) for half, status, _ in rows] != [(1, "done"), (2, "done")]:
        raise ValueError(f"match {match_id} does not have two finished halves: {rows and [r[:2] for r in rows]}")
    match = combine_halves(HalfResult.from_dict(rows[0][2]), HalfResult.from_dict(rows[1][2]))
    conn.execute(
        """UPDATE matches
              SET status = 'done', verdict = %s, points_agent1 = %s, points_agent2 = %s,
                  mean_bb = %s, std_bb = %s, stderr_bb = %s, ci_low = %s, ci_high = %s,
                  reason = %s, result = %s, finished_at = now()
            WHERE match_id = %s""",
        (match.verdict, match.points["agent1"], match.points["agent2"],
         match.mean_bb, match.std_bb, match.stderr_bb, match.ci[0], match.ci[1],
         match.reason, Jsonb(match.to_dict(include_logs=False)), match_id),
    )
    return format_report(match)


def cmd_combine(match_id: int) -> int:
    with psycopg.connect(require_env("DATABASE_URL"), autocommit=True) as conn:
        try:
            print(combine_match(conn, match_id), flush=True)
        except ValueError as exc:
            print(f"cannot combine: {exc}", file=sys.stderr)
            return EXIT_BAD_ARGS
    return EXIT_OK


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Tournament judge (Postgres-backed).")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("play-half", help="play the half named by $HALF_ID and save it")
    p_combine = sub.add_parser("combine", help="score a match whose halves are both done")
    p_combine.add_argument("match_id", type=int)
    args = parser.parse_args(argv)
    if args.command == "play-half":
        return cmd_play_half()
    return cmd_combine(args.match_id)


if __name__ == "__main__":
    sys.exit(main())
