"""
export_tournament_data.py - export every tournament result from Postgres into
plain files (CSV + JSON) that a visualizer, a spreadsheet or a notebook can
read without a database.

    set -a; source ../build-pipeline/build.env; set +a
    python export_tournament_data.py ../tournament-data

What it writes (see the README.md it also writes for every field):

    tournament.json              everything except per-deal chips, in one file
    csv/agents.csv               one row per bot
    csv/runs.csv                 one row per tournament run
    csv/matches.csv              one row per match (verdict, bb/deal, CI, ...)
    csv/halves.csv               one row per half (chips, timing, errors per bot)
    csv/standings_<run>.csv      final table of each run
    csv/swiss_entrants.csv       the frozen Swiss field
    csv/swiss_byes.csv           who sat out each Swiss round
    csv/head_to_head_<run>.csv   bb/deal matrix for round-robin runs
    per_deal/<run>.jsonl         chips won in EVERY deal of every match

It only reads from the database (read-only transaction) and never prints or
writes the database password.
"""

from __future__ import annotations

import csv
import json
import os
import sys
from datetime import datetime, timezone
from decimal import Decimal
from pathlib import Path

import psycopg

BIG_BLIND = 2   # chips; per-deal chips / BIG_BLIND = big blinds (same as game.py)


def to_plain(value):
    """Turn database values (Decimal, datetime) into JSON/CSV-friendly ones."""
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, datetime):
        return value.isoformat()
    return value


def write_csv(path: Path, header: list[str], rows: list[list]) -> None:
    """Write a CSV file with a header row."""
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(header)
        for row in rows:
            writer.writerow([to_plain(v) for v in row])


def query(conn: psycopg.Connection, sql: str, params: tuple = ()) -> tuple[list[str], list[list]]:
    """Run a query; return (column names, rows as lists)."""
    cur = conn.execute(sql, params)
    return [d.name for d in cur.description], [list(r) for r in cur.fetchall()]


def bot_name(full: str | None) -> str:
    """'Team / bot_name (http://127.0.0.1:1234)' -> 'Team / bot_name' (drop the pod-local URL)."""
    if not full:
        return ""
    return full.rsplit(" (http", 1)[0]


def records(header: list[str], rows: list[list]) -> list[dict]:
    """Rows as a list of {column: value} dicts with plain values."""
    return [{k: to_plain(v) for k, v in zip(header, row)} for row in rows]


def export(out: Path) -> None:
    """Read everything from Postgres and write the files described above."""
    conn = psycopg.connect(os.environ["DATABASE_URL"])
    conn.execute("SET TRANSACTION READ ONLY")
    out.mkdir(parents=True, exist_ok=True)

    # --- agents --------------------------------------------------------------
    agents_h, agents = query(conn, """
        SELECT agent_id, team_slug, team_name, repo_url, commit_sha, image_digest,
               added_bytes, is_active, built_at
          FROM agents ORDER BY agent_id""")
    write_csv(out / "csv/agents.csv", agents_h, agents)
    slug = {r[0]: r[1] for r in agents}

    # --- runs ----------------------------------------------------------------
    runs_h, runs = query(conn, """
        SELECT r.run_id, r.name, CASE WHEN r.swiss_rounds IS NULL THEN 'round_robin' ELSE 'swiss' END AS format,
               r.swiss_rounds, r.num_deals, r.status, r.notes, r.created_at, r.finished_at,
               count(m.match_id) AS matches
          FROM tournament_runs r LEFT JOIN matches m USING (run_id)
         GROUP BY r.run_id ORDER BY r.run_id""")
    write_csv(out / "csv/runs.csv", runs_h, runs)
    run_names = [r[1] for r in runs]
    run_format = {r[1]: r[2] for r in runs}

    # --- halves (read first: matches.csv uses their timing) ------------------
    halves = conn.execute("""
        SELECT h.match_id, r.name, h.half, h.status, h.attempts, h.k8s_job_name,
               h.agent1_chips, h.agent2_chips, h.failed_agent, h.error,
               h.started_at, h.finished_at, h.result
          FROM half_results h JOIN matches m USING (match_id) JOIN tournament_runs r USING (run_id)
         ORDER BY h.match_id, h.half""").fetchall()
    stat_keys = ["calls", "errors", "forfeited", "timed_out", "time_seconds", "wall_seconds", "skipped_calls"]
    halves_h = (["match_id", "run_name", "half", "status", "attempts", "k8s_job_name", "agent1_seat",
                 "agent1_chips", "agent2_chips", "elapsed_seconds", "failed_agent", "error",
                 "started_at", "finished_at", "agent1_bot_name", "agent2_bot_name"]
                + [f"agent1_{k}" for k in stat_keys] + [f"agent2_{k}" for k in stat_keys])
    halves_rows, nets, bot_names, half_secs = [], {}, {}, {}
    for (mid, run, half, status, attempts, job, c1, c2, failed, error, started, finished, res) in halves:
        res = res or {}
        stats = res.get("agent_stats", {})
        s1, s2 = stats.get("agent1", {}), stats.get("agent2", {})
        halves_rows.append([mid, run, half, status, attempts, job, res.get("agent1_seat"), c1, c2,
                            res.get("elapsed_seconds"), failed, error, started, finished,
                            bot_name(res.get("agent1_name")), bot_name(res.get("agent2_name"))]
                           + [s1.get(k) for k in stat_keys] + [s2.get(k) for k in stat_keys])
        nets[(mid, half)] = res.get("nets_agent1")
        bot_names.setdefault(mid, (bot_name(res.get("agent1_name")), bot_name(res.get("agent2_name"))))
        if started and finished:
            half_secs[(mid, half)] = (finished - started).total_seconds()
    write_csv(out / "csv/halves.csv", halves_h, halves_rows)

    # --- matches -------------------------------------------------------------
    matches_h, matches = query(conn, """
        SELECT m.match_id, r.name AS run_name, m.swiss_round, m.agent1_id, m.agent2_id,
               a1.team_slug AS agent1_slug, a2.team_slug AS agent2_slug,
               a1.team_name AS agent1_team, a2.team_name AS agent2_team,
               m.status, m.verdict, m.points_agent1, m.points_agent2, m.forfeited_agent,
               m.mean_bb, m.std_bb, m.stderr_bb, m.ci_low, m.ci_high, m.reason,
               m.num_deals, m.match_seed, m.agent1_image, m.agent2_image,
               (SELECT agent1_chips FROM half_results h WHERE h.match_id = m.match_id AND h.half = 1) AS half1_agent1_chips,
               (SELECT agent1_chips FROM half_results h WHERE h.match_id = m.match_id AND h.half = 2) AS half2_agent1_chips,
               m.created_at, m.finished_at
          FROM matches m
          JOIN tournament_runs r USING (run_id)
          JOIN agents a1 ON a1.agent_id = m.agent1_id
          JOIN agents a2 ON a2.agent_id = m.agent2_id
         ORDER BY m.match_id""")
    write_csv(out / "csv/matches.csv", matches_h, matches)

    # --- standings -----------------------------------------------------------
    standings = {}
    for run in run_names:
        if run_format[run] == "swiss":
            h, rows = query(conn, """
                SELECT row_number() OVER (ORDER BY points DESC, COALESCE(avg_bb_per_deal, 0) DESC,
                                          final_tiebreak NULLS LAST, team_slug) AS rank,
                       agent_id, team_slug, team_name, points, avg_bb_per_deal, matches_played,
                       wins, chops, losses, forfeits, byes, final_tiebreak
                  FROM swiss_standings WHERE run_name = %s
                 ORDER BY 1""", (run,))
        else:
            h, rows = query(conn, """
                SELECT row_number() OVER (ORDER BY s.points DESC, s.avg_bb_per_deal DESC NULLS LAST, s.team_slug) AS rank,
                       a.agent_id, s.team_slug, s.team_name, s.points, s.avg_bb_per_deal, s.matches_played,
                       s.wins, s.chops, s.losses
                  FROM standings s JOIN agents a USING (team_slug)
                 WHERE s.run_name = %s ORDER BY 1""", (run,))
        write_csv(out / f"csv/standings_{run}.csv", h, rows)
        standings[run] = records(h, rows)

    # --- Swiss field and byes ------------------------------------------------
    ent_h, ents = query(conn, """
        SELECT r.name AS run_name, e.agent_id, a.team_slug, e.image_digest, e.final_tiebreak
          FROM swiss_entrants e JOIN tournament_runs r USING (run_id) JOIN agents a USING (agent_id)
         ORDER BY r.run_id, a.team_slug""")
    write_csv(out / "csv/swiss_entrants.csv", ent_h, ents)
    bye_h, byes = query(conn, """
        SELECT r.name AS run_name, b.round, b.agent_id, a.team_slug
          FROM swiss_byes b JOIN tournament_runs r USING (run_id) JOIN agents a USING (agent_id)
         ORDER BY r.run_id, b.round""")
    write_csv(out / "csv/swiss_byes.csv", bye_h, byes)

    # --- head-to-head matrix for round-robin runs ----------------------------
    by_run: dict[str, list[dict]] = {}
    for m in records(matches_h, matches):
        by_run.setdefault(m["run_name"], []).append(m)
    for run in run_names:
        if run_format[run] != "round_robin":
            continue
        teams = [s["team_slug"] for s in standings[run]]          # in standings order
        cell = {}
        for m in by_run.get(run, []):
            bb = m["mean_bb"]
            cell[(m["agent1_slug"], m["agent2_slug"])] = bb
            cell[(m["agent2_slug"], m["agent1_slug"])] = None if bb is None else -bb
        write_csv(out / f"csv/head_to_head_{run}.csv", ["row_team_vs_column_team_bb_per_deal"] + teams,
                  [[t] + [cell.get((t, u), "") if t != u else "" for u in teams] for t in teams])

    # --- per-deal chips (JSON Lines, one match per line) --------------------
    for run in run_names:
        path = out / f"per_deal/{run}.jsonl"
        path.parent.mkdir(parents=True, exist_ok=True)
        with open(path, "w", encoding="utf-8") as f:
            for m in by_run.get(run, []):
                mid = m["match_id"]
                f.write(json.dumps({
                    "match_id": mid, "run_name": run, "swiss_round": m["swiss_round"],
                    "agent1_slug": m["agent1_slug"], "agent2_slug": m["agent2_slug"],
                    "verdict": m["verdict"], "mean_bb": m["mean_bb"],
                    "half1_agent1_chips_per_deal": nets.get((mid, 1)),
                    "half2_agent1_chips_per_deal": nets.get((mid, 2)),
                }, separators=(",", ":")) + "\n")

    # --- one JSON file with everything except per-deal chips -----------------
    match_recs = records(matches_h, matches)
    for m in match_recs:
        b1, b2 = bot_names.get(m["match_id"], ("", ""))
        m["agent1_bot_name"], m["agent2_bot_name"] = b1, b2
        m["half1_seconds"] = half_secs.get((m["match_id"], 1))
        m["half2_seconds"] = half_secs.get((m["match_id"], 2))
    summary = {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "rules": {
            "game": "heads-up poker, 5 hole cards, 5 board cards, 80-chip stacks reset every hand",
            "big_blind_chips": BIG_BLIND,
            "deals_per_half": "see runs[].num_deals; a match is 2 halves on the SAME cards with seats swapped",
            "verdict": "95% interval on agent1's bb/deal (z=1.96): above 0 = AGENT1_WIN, below 0 = AGENT2_WIN, else CHOP",
            "points": {"win": 1, "chop": 0.5, "loss": 0, "swiss_bye": 1},
            "forfeit": "5 errors in a half (or no start) forfeits; a forfeit loses the match",
            "time_bank_seconds_per_half": 8,
        },
        "runs": records(runs_h, runs),
        "agents": records(agents_h, agents),
        "matches": match_recs,
        "standings": standings,
        "swiss": {"entrants": records(ent_h, ents), "byes": records(bye_h, byes)},
    }
    with open(out / "tournament.json", "w", encoding="utf-8") as f:
        json.dump(summary, f, indent=1)

    print(f"exported {len(agents)} agents, {len(runs)} runs, {len(matches)} matches, "
          f"{len(halves_rows)} halves to {out}/")


if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("usage: python export_tournament_data.py OUTPUT_DIR")
        sys.exit(2)
    export(Path(sys.argv[1]))
