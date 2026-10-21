"""
judge_engine.py - plays a duplicate match between two bots running as web
servers, then prints a readable report.

Start two bots, then the judge:
    python agent.py                              # agent1 on port 5008
    python baseline_random.py          # agent2 on port 5009
    python judge_engine.py --deals 200

Duplicate format: a match is two halves on the SAME deals.
    Half 1: agent1 sits in seat 0, agent2 in seat 1.
    Half 2: the agents swap seats; the cards stay with the seats.
Each bot plays exactly the hands its opponent played, which cancels most of
the card luck.

Verdict: the judge computes agent1's average result in big blinds per deal
with a 95% confidence interval. Entirely above 0 -> AGENT1_WIN, entirely
below 0 -> AGENT2_WIN, otherwise CHOP (half a win each).

Time: each bot gets TIME_BANK_SECONDS of thinking time per half. The first
NETWORK_GRACE_SECONDS of every request is free, so network overhead is not
charged. A single request may take at most ACTION_TIMEOUT_SECONDS.

Hand results are not sent one request at a time: the judge attaches them to
the bot's next /act request (and sends any leftovers to /hand-end when a
half ends). That cuts the number of requests by about a third.

Standard library only (the judge does not need FastAPI).
"""

from __future__ import annotations

import argparse
import http.client
import json
import math
import os
import socket
import statistics
import sys
import time
import traceback
from dataclasses import dataclass, field
from typing import Any, Optional
from urllib.parse import urlparse

from evaluator import card_to_str, warmup
from game import (
    ACTION_TIMEOUT_SECONDS,
    AGENT1_DEFAULT_PORT,
    AGENT2_DEFAULT_PORT,
    BIG_BLIND,
    CHOP_Z,
    ERROR_LIMIT,
    NETWORK_GRACE_SECONDS,
    NUM_DEALS,
    STARTUP_TIMEOUT_SECONDS,
    TIME_BANK_SECONDS,
    Action,
    AgentConfig,
    Game,
    HandResult,
    Observation,
    button_for_deal,
    default_action,
    make_deal,
)

MAX_STORED_ERRORS = 10

# Verdict strings (also printed on the final "RESULT:" line).
AGENT1_WIN = "AGENT1_WIN"
AGENT2_WIN = "AGENT2_WIN"
CHOP = "CHOP"


# ---------------------------------------------------------------------------
# Per-bot statistics
# ---------------------------------------------------------------------------

@dataclass
class AgentStats:
    """Bookkeeping for one bot in one half-match.

    time_seconds is the thinking time charged to the bot's time bank: the
    wall-clock time of each request minus NETWORK_GRACE_SECONDS.
    wall_seconds is the full wall-clock time, for information only.
    """

    time_seconds: float = 0.0
    wall_seconds: float = 0.0
    calls: int = 0               # requests actually sent to the bot
    skipped_calls: int = 0       # requests skipped because the time bank was empty
    timed_out: bool = False      # True once the time bank ran out
    errors: int = 0
    forfeited: bool = False      # True once errors reached ERROR_LIMIT (or the half failed to start)
    error_messages: list[str] = field(default_factory=list)  # first 10, with tracebacks

    def to_dict(self, include_timing: bool = True) -> dict[str, Any]:
        """JSON-friendly data. include_timing=False drops the time used,
        the only part that differs between identical runs."""
        data: dict[str, Any] = {
            "calls": self.calls,
            "skipped_calls": self.skipped_calls,
            "timed_out": self.timed_out,
            "errors": self.errors,
            "forfeited": self.forfeited,
            "error_messages": list(self.error_messages),
        }
        if include_timing:
            data["time_seconds"] = round(self.time_seconds, 6)
            data["wall_seconds"] = round(self.wall_seconds, 6)
        return data


def coerce_action(raw: Any) -> Optional[Action]:
    """Turn a bot's answer into an Action, or None if it isn't one.

    Accepts an action name such as "RAISE_POT" or a plain int such as 3.
    Booleans are rejected even though Python treats them as ints.
    """
    if isinstance(raw, bool):
        return None
    if isinstance(raw, str):
        return Action.__members__.get(raw)
    if isinstance(raw, int):
        try:
            return Action(raw)
        except ValueError:
            return None
    return None


# ---------------------------------------------------------------------------
# Talking to one bot
# ---------------------------------------------------------------------------

class HttpAgentHandle:
    """Everything the judge needs to talk to one bot's web server.

    It sends the requests, times them, turns every problem into the default
    action (check if free, otherwise fold), and keeps AgentStats.

    Timing: each half the bot has config.time_bank_seconds of thinking time.
    Every request is timed, and all but the first NETWORK_GRACE_SECONDS is
    charged. One request may take at most ACTION_TIMEOUT_SECONDS. If the bank
    is empty, the bot is skipped and the default action is played.

    Finished hands are queued and sent along with the bot's next /act
    request, or to /hand-end at the end of the half.

    The judge cannot stop a computation already running inside the bot. The
    bot handles one request at a time, so after a timeout later requests may
    queue behind the slow one and time out too.
    """

    def __init__(self, base_url: str, config: AgentConfig, token: Optional[str] = None) -> None:
        """base_url looks like http://localhost:5008."""
        parsed = urlparse(base_url)
        if parsed.scheme != "http" or not parsed.hostname:
            raise ValueError(f"bot URL must look like http://host:port, got {base_url!r}")
        self.base_url = base_url
        self.host = parsed.hostname
        self.port = parsed.port or 80
        self.config = config
        self.token = token
        self.stats = AgentStats()
        self._conn: Optional[http.client.HTTPConnection] = None
        self._info: dict[str, Any] = {}
        self._pending_results: list[dict[str, Any]] = []  # finished hands not yet sent

    # ----- low-level HTTP ---------------------------------------------------

    def _close(self) -> None:
        """Drop the connection (a fresh one is opened on the next request)."""
        if self._conn is not None:
            self._conn.close()
            self._conn = None

    def _request(self, method: str, path: str, body: Optional[dict[str, Any]],
                 timeout: float) -> tuple[int, Any]:
        """Send one request on a reused (keep-alive) connection.

        Returns (status code, parsed JSON). Raises OSError / TimeoutError /
        ValueError on network or format problems.
        """
        if self._conn is None:
            self._conn = http.client.HTTPConnection(self.host, self.port, timeout=timeout)
        else:
            self._conn.timeout = timeout
            if self._conn.sock is not None:
                self._conn.sock.settimeout(timeout)
        headers = {"Content-Type": "application/json"}
        if self.token:
            headers["X-Agent-Token"] = self.token
        payload = None if body is None else json.dumps(body)
        try:
            self._conn.request(method, path, body=payload, headers=headers)
            response = self._conn.getresponse()
            raw = response.read()
        except Exception:
            self._close()  # the connection is in an unknown state now
            raise
        try:
            data = json.loads(raw) if raw else None
        except ValueError as exc:
            raise ValueError(f"response was not JSON: {raw[:200]!r}") from exc
        return response.status, data

    def _record_error(self, message: str) -> None:
        """Count one error and forfeit once the limit is reached."""
        self.stats.errors += 1
        if len(self.stats.error_messages) < MAX_STORED_ERRORS:
            self.stats.error_messages.append(message)
        if self.stats.errors >= ERROR_LIMIT:
            self.stats.forfeited = True

    def _remaining_bank(self) -> float:
        """Seconds left in this half's time bank."""
        return self.config.time_bank_seconds - self.stats.time_seconds

    def _usable(self) -> bool:
        """True if the bot may be called right now."""
        if self.stats.forfeited:
            return False
        if self._remaining_bank() <= 0:
            self.stats.timed_out = True
            self.stats.skipped_calls += 1
            return False
        return True

    def _post(self, label: str, path: str, body: dict[str, Any]) -> Optional[dict[str, Any]]:
        """POST body to path and charge the time. Returns the JSON reply, or
        None after recording an error."""
        # Never wait longer than the per-request limit, or than the bank allows.
        bank_left = self._remaining_bank() + NETWORK_GRACE_SECONDS
        limited_by_bank = bank_left < ACTION_TIMEOUT_SECONDS
        timeout = max(0.001, min(ACTION_TIMEOUT_SECONDS, bank_left))
        start = time.perf_counter()
        try:
            status, data = self._request("POST", path, body, timeout)
        except (socket.timeout, TimeoutError):
            if limited_by_bank:
                # The time bank ran out during this request. That is not an
                # error: the bot just plays check-or-fold from now on.
                self.stats.timed_out = True
            else:
                self._record_error(f"{label} took longer than {ACTION_TIMEOUT_SECONDS:g}s")
            return None
        except (OSError, http.client.HTTPException) as exc:
            self._record_error(f"{label} connection error: {type(exc).__name__}: {exc}")
            return None
        except ValueError as exc:
            self._record_error(f"{label} malformed response: {exc}")
            return None
        finally:
            elapsed = time.perf_counter() - start
            self.stats.wall_seconds += elapsed
            self.stats.time_seconds += max(0.0, elapsed - NETWORK_GRACE_SECONDS)  # network time is free
            self.stats.calls += 1

        # Crashes inside on_hand_end() come back in a list; each one is an error.
        if isinstance(data, dict) and isinstance(data.get("hand_end_errors"), list):
            for info in data["hand_end_errors"]:
                if isinstance(info, dict):
                    self._record_error(f"on_hand_end raised {info.get('error')}\n{info.get('traceback', '')}")

        if status == 200 and isinstance(data, dict):
            return data
        if status == 500 and isinstance(data, dict) and "error" in data:
            # The bot's own code crashed: keep its traceback for the report.
            self._record_error(f"{label} raised {data['error']}\n{data.get('traceback', '')}")
        else:
            self._record_error(f"{label} returned HTTP {status}: {str(data)[:300]}")
        return None

    # ----- what the match loop calls ----------------------------------------

    def wait_healthy(self, timeout: float) -> bool:
        """Poll GET / until it answers 200 or `timeout` seconds pass.
        Remembers the bot's participant / agent_name for the report."""
        deadline = time.monotonic() + timeout
        while True:
            try:
                status, data = self._request("GET", "/", None, timeout=2.0)
                if status == 200:
                    self._info = data if isinstance(data, dict) else {}
                    return True
            except Exception:
                pass
            if time.monotonic() >= deadline:
                return False
            time.sleep(0.25)

    def describe(self) -> str:
        """'Participant / AgentName (url)' once the bot has answered GET /."""
        if self._info:
            return (f"{self._info.get('participant', '?')} / "
                    f"{self._info.get('agent_name', '?')} ({self.base_url})")
        return self.base_url

    def start_half(self, half: int, seat: int) -> None:
        """Reset stats and tell the bot to start fresh. A failure forfeits the half."""
        self.stats = AgentStats()
        self._pending_results = []
        reply = self._post("new_half", "/new-half",
                           {"half": half, "seat": seat, "config": self.config.to_dict()})
        if reply is None:
            self.stats.forfeited = True

    def act(self, obs: Observation) -> Action:
        """Ask the bot for an action. Always returns a LEGAL action."""
        fallback = default_action(obs.to_call)
        if not self._usable():
            return fallback
        # Deliver every finished hand first, so on_hand_end runs before this decision.
        results, self._pending_results = self._pending_results, []
        reply = self._post("choose_action", "/act", {"observation": obs.to_dict(), "hand_results": results})
        if reply is None:
            return fallback
        if "action" not in reply:
            self._record_error(f"act reply has no 'action' field: {str(reply)[:200]}")
            return fallback
        action = coerce_action(reply["action"])
        if action is None:
            self._record_error(f"choose_action returned {reply['action']!r}, which is not an Action")
            return fallback
        if action not in obs.legal_actions:
            legal = ", ".join(a.name for a in obs.legal_actions)
            self._record_error(f"choose_action returned illegal action {action.name} (legal: {legal})")
            return fallback
        return action

    def hand_end(self, result: HandResult) -> None:
        """Queue a finished hand. It is sent with the bot's next /act request."""
        if not self.stats.forfeited:
            self._pending_results.append(result.to_dict())

    def flush_hand_results(self) -> None:
        """Send any queued hands to /hand-end (used at the end of a half).
        Errors count but never change a hand."""
        results, self._pending_results = self._pending_results, []
        if results and self._usable():
            self._post("on_hand_end", "/hand-end", {"results": results})


# ---------------------------------------------------------------------------
# Results
# ---------------------------------------------------------------------------

@dataclass
class HalfResult:
    """One half-match: per-deal nets (chips) for each seat, stats, logs."""

    half: int
    match_seed: Any
    num_deals: int
    nets_seat0: list[int]
    nets_seat1: list[int]
    stats: tuple[AgentStats, AgentStats]
    elapsed_seconds: float = 0.0
    logs: Optional[list[dict[str, Any]]] = None


@dataclass
class MatchResult:
    """A finished duplicate match, scored from agent1's point of view.

    paired_bb[d] is agent1's result on deal d over both halves, in big blinds
    (agent2's is the negative). verdict is AGENT1_WIN, AGENT2_WIN or CHOP.
    """

    match_seed: Any
    num_deals: int
    paired_bb: list[float]
    mean_bb: float
    std_bb: float
    stderr_bb: float
    ci: tuple[float, float]
    verdict: str
    points: dict[str, float]
    reason: str
    half_totals: dict[str, dict[str, int]]
    agent_stats: dict[str, list[AgentStats]]
    elapsed_seconds: float = 0.0
    logs: Optional[dict[str, list[dict[str, Any]]]] = None

    def to_dict(self, include_timing: bool = True, include_logs: bool = True) -> dict[str, Any]:
        """JSON-friendly data. include_timing=False gives identical output
        for identical matches."""
        data: dict[str, Any] = {
            "match_seed": self.match_seed,
            "num_deals": self.num_deals,
            "verdict": self.verdict,
            "points": self.points,
            "reason": self.reason,
            "mean_bb_per_deal": self.mean_bb,
            "std_bb": self.std_bb,
            "stderr_bb": self.stderr_bb,
            "ci": list(self.ci),
            "chop_z": CHOP_Z,
            "half_totals_chips": self.half_totals,
            "agent_stats": {
                name: [s.to_dict(include_timing) for s in halves]
                for name, halves in self.agent_stats.items()
            },
            "paired_bb": self.paired_bb,
        }
        if include_timing:
            data["elapsed_seconds"] = round(self.elapsed_seconds, 3)
        if include_logs and self.logs is not None:
            data["logs"] = self.logs
        return data

    def to_json(self, include_timing: bool = True, include_logs: bool = True,
                indent: Optional[int] = None) -> str:
        """The result as a JSON string."""
        return json.dumps(self.to_dict(include_timing, include_logs), indent=indent)


def _hand_log(half: int, deal_index: int, button: int, game: Game) -> dict[str, Any]:
    """JSON-friendly record of one hand (for replaying it later)."""
    res = game.result()
    return {
        "half": half,
        "deal_index": deal_index,
        "button_seat": button,
        "hole_cards": [[card_to_str(c) for c in hole] for hole in game.deal.hole_cards],
        "board": [card_to_str(c) for c in game.deal.board],
        "board_revealed": [card_to_str(c) for c in res.board_revealed],
        "actions": [r.to_dict() for r in res.history],
        "pot": res.pot,
        "went_to_showdown": res.went_to_showdown,
        "nets": list(res.nets),
    }


# ---------------------------------------------------------------------------
# Playing and scoring
# ---------------------------------------------------------------------------

def play_half(bot_seat0: HttpAgentHandle, bot_seat1: HttpAgentHandle, match_seed: Any,
              num_deals: int = NUM_DEALS, keep_logs: bool = False, half: int = 1) -> HalfResult:
    """Play one half: tell both bots to start fresh, then play num_deals hands."""
    bots = (bot_seat0, bot_seat1)
    for seat, bot in enumerate(bots):
        bot.start_half(half, seat)

    nets0: list[int] = []
    nets1: list[int] = []
    logs: Optional[list[dict[str, Any]]] = [] if keep_logs else None
    start = time.perf_counter()

    for d in range(num_deals):
        button = button_for_deal(d)
        game = Game(make_deal(match_seed, d), button, hand_index=d)
        while not game.is_terminal:
            seat = game.to_act
            game.apply(bots[seat].act(game.observation(seat)))
        res = game.result()
        nets0.append(res.nets[0])
        nets1.append(res.nets[1])
        for seat in (0, 1):
            bots[seat].hand_end(game.hand_result(seat))
        if logs is not None:
            logs.append(_hand_log(half, d, button, game))

    for bot in bots:
        bot.flush_hand_results()  # deliver the last hands of the half

    return HalfResult(half, match_seed, num_deals, nets0, nets1,
                      (bot_seat0.stats, bot_seat1.stats),
                      time.perf_counter() - start, logs)


def decide_verdict(ci_low: float, ci_high: float) -> tuple[str, dict[str, float], str]:
    """Return (verdict, points, reason) for a confidence interval on agent1's
    bb/deal. Strictly above 0: agent1 wins. Strictly below 0: agent2 wins.
    Anything else (including touching 0) is a chop."""
    interval = f"interval [{ci_low:+.3f}, {ci_high:+.3f}]"
    if ci_low > 0:
        return AGENT1_WIN, {"agent1": 1.0, "agent2": 0.0}, f"{interval} is entirely above 0"
    if ci_high < 0:
        return AGENT2_WIN, {"agent1": 0.0, "agent2": 1.0}, f"{interval} is entirely below 0"
    return CHOP, {"agent1": 0.5, "agent2": 0.5}, f"{interval} includes 0"


def combine_halves(half1: HalfResult, half2: HalfResult) -> MatchResult:
    """Pair the halves (agent1 in seat 0, then seat 1) and score agent1."""
    if half1.match_seed != half2.match_seed or half1.num_deals != half2.num_deals:
        raise ValueError("halves must use the same seed and number of deals")
    n = half1.num_deals

    # agent1's chips on deal d = seat 0 in half 1 + seat 1 in half 2.
    paired_chips = [half1.nets_seat0[d] + half2.nets_seat1[d] for d in range(n)]
    paired_bb = [c / BIG_BLIND for c in paired_chips]

    mean = sum(paired_chips) / BIG_BLIND / n if n else 0.0
    std = statistics.stdev(paired_bb) if n > 1 else 0.0
    stderr = std / math.sqrt(n) if n else 0.0
    ci = (mean - CHOP_Z * stderr, mean + CHOP_Z * stderr)
    verdict, points, reason = decide_verdict(*ci)

    logs = None
    if half1.logs is not None and half2.logs is not None:
        logs = {"half1": half1.logs, "half2": half2.logs}

    return MatchResult(
        match_seed=half1.match_seed,
        num_deals=n,
        paired_bb=paired_bb,
        mean_bb=mean,
        std_bb=std,
        stderr_bb=stderr,
        ci=ci,
        verdict=verdict,
        points=points,
        reason=reason,
        half_totals={
            "half1": {"agent1": sum(half1.nets_seat0), "agent2": sum(half1.nets_seat1)},
            "half2": {"agent1": sum(half2.nets_seat1), "agent2": sum(half2.nets_seat0)},
        },
        agent_stats={
            "agent1": [half1.stats[0], half2.stats[1]],
            "agent2": [half1.stats[1], half2.stats[0]],
        },
        elapsed_seconds=half1.elapsed_seconds + half2.elapsed_seconds,
        logs=logs,
    )


def play_match(agent1: HttpAgentHandle, agent2: HttpAgentHandle, match_seed: Any,
               num_deals: int = NUM_DEALS, keep_logs: bool = False) -> MatchResult:
    """Play a full duplicate match. Each bot starts fresh at each half."""
    half1 = play_half(agent1, agent2, match_seed, num_deals, keep_logs, half=1)
    half2 = play_half(agent2, agent1, match_seed, num_deals, keep_logs, half=2)
    return combine_halves(half1, half2)


# ---------------------------------------------------------------------------
# The readable report
# ---------------------------------------------------------------------------

def format_report(result: MatchResult, agent1_name: str = "agent1",
                  agent2_name: str = "agent2") -> str:
    """The text the CLI prints. The last line is always
    'RESULT: AGENT1_WIN', 'RESULT: AGENT2_WIN' or 'RESULT: CHOP'."""
    hands = 2 * result.num_deals
    lines = [
        f"agent1 = {agent1_name}",
        f"agent2 = {agent2_name}",
        "",
        f"Duplicate match: {result.num_deals} deals ({hands} hands), seed {result.match_seed}",
        f"agent1: {result.mean_bb:+.3f} bb/deal  (std {result.std_bb:.2f}, stderr {result.stderr_bb:.3f})",
        f"Confidence interval (z={CHOP_Z}): [{result.ci[0]:+.3f}, {result.ci[1]:+.3f}] bb/deal",
        f"Reason: {result.reason}",
    ]
    for half in ("half1", "half2"):
        t = result.half_totals[half]
        lines.append(f"{half}: agent1 {t['agent1']:+d} chips, agent2 {t['agent2']:+d} chips")

    lines.append("Faults:")
    for name, halves in result.agent_stats.items():
        for i, s in enumerate(halves, start=1):
            flags = []
            if s.forfeited:
                flags.append("FORFEITED")
            if s.timed_out:
                flags.append(f"TIME BANK EMPTY ({s.skipped_calls} calls skipped)")
            extra = ("  " + ", ".join(flags)) if flags else ""
            lines.append(f"  {name} half{i}: thinking {s.time_seconds:.2f}s of "
                         f"{TIME_BANK_SECONDS:g}s (wall {s.wall_seconds:.2f}s), "
                         f"calls {s.calls}, errors {s.errors}{extra}")
    for name, halves in result.agent_stats.items():
        first = next((s.error_messages[0] for s in halves if s.error_messages), None)
        if first:
            lines.append(f"First error from {name}:")
            lines.extend("  " + line for line in first.rstrip().splitlines())
    if result.elapsed_seconds > 0:
        speed = hands / result.elapsed_seconds
        lines.append(f"Speed: {hands} hands in {result.elapsed_seconds:.2f}s ({speed:,.0f} hands/s)")

    headline = {
        AGENT1_WIN: f"AGENT1 WINS  ({agent1_name})",
        AGENT2_WIN: f"AGENT2 WINS  ({agent2_name})",
        CHOP: "CHOP  (too close to call - half a win each)",
    }[result.verdict]
    bar = "=" * 60
    lines += [
        "",
        bar,
        f"  VERDICT: {headline}",
        f"  Points: agent1 {result.points['agent1']:g}, agent2 {result.points['agent2']:g}",
        bar,
        f"RESULT: {result.verdict}",
    ]
    return "\n".join(lines)


# ---------------------------------------------------------------------------
# Command line
# ---------------------------------------------------------------------------

EXIT_OK = 0          # the match finished (whatever the verdict)
EXIT_BAD_ARGS = 2
EXIT_CANNOT_RUN = 3  # e.g. neither bot could be reached


def bot_url(value: str) -> str:
    """Accept a full URL (http://host:port) or just a port number (5008)."""
    return f"http://localhost:{value}" if value.isdigit() else value


def build_parser() -> argparse.ArgumentParser:
    """Command-line options. Each falls back to an environment variable,
    which is how the tournament's Kubernetes Job configures the judge."""
    p = argparse.ArgumentParser(description="Play a duplicate Short Deck PLO5 match between two bot servers.")
    p.add_argument("--agent1", default=os.environ.get("AGENT1_URL", str(AGENT1_DEFAULT_PORT)),
                   help=f"agent1's URL or port (env AGENT1_URL, default {AGENT1_DEFAULT_PORT})")
    p.add_argument("--agent2", default=os.environ.get("AGENT2_URL", str(AGENT2_DEFAULT_PORT)),
                   help=f"agent2's URL or port (env AGENT2_URL, default {AGENT2_DEFAULT_PORT})")
    p.add_argument("--seed", default=os.environ.get("MATCH_SEED", "1"),
                   help="match seed (env MATCH_SEED, default 1); same seed = same cards")
    p.add_argument("--deals", type=int, default=NUM_DEALS, help=f"deals per match (default {NUM_DEALS})")
    p.add_argument("--json", metavar="PATH", help="also write the full result as JSON")
    p.add_argument("--logs", action="store_true", help="include every hand in the JSON")
    return p


def main(argv: Optional[list[str]] = None) -> int:
    """Run one match and return an exit code.

    Tokens (only needed if the bots set AGENT_TOKEN) come from the
    AGENT1_TOKEN and AGENT2_TOKEN environment variables.
    """
    args = build_parser().parse_args(argv)  # exits with code 2 on bad options
    if args.deals < 1:
        print("--deals must be at least 1", file=sys.stderr)
        return EXIT_BAD_ARGS

    config = AgentConfig(num_hands=args.deals)
    try:
        bot1 = HttpAgentHandle(bot_url(args.agent1), config, os.environ.get("AGENT1_TOKEN"))
        bot2 = HttpAgentHandle(bot_url(args.agent2), config, os.environ.get("AGENT2_TOKEN"))
    except ValueError as exc:
        print(f"bad bot address: {exc}", file=sys.stderr)
        return EXIT_BAD_ARGS

    # A bot that never comes up still "plays": it forfeits and its seat
    # plays check-or-fold, so the match can still be scored.
    healthy = []
    for name, bot in (("agent1", bot1), ("agent2", bot2)):
        print(f"waiting for {name} at {bot.base_url} ...", flush=True)
        ok = bot.wait_healthy(STARTUP_TIMEOUT_SECONDS)
        if not ok:
            print(f"WARNING: {name} did not answer; it will forfeit.", flush=True)
        healthy.append(ok)
    if not any(healthy):
        print("neither bot is reachable; no match was played", file=sys.stderr)
        return EXIT_CANNOT_RUN

    warmup()  # build the hand-ranking table before the match starts
    try:
        result = play_match(bot1, bot2, args.seed, args.deals, keep_logs=args.logs)
    except Exception:
        traceback.print_exc()
        return EXIT_CANNOT_RUN

    if args.json:
        with open(args.json, "w", encoding="utf-8") as f:
            f.write(result.to_json(indent=2))
    print(format_report(result, bot1.describe(), bot2.describe()), flush=True)
    return EXIT_OK


if __name__ == "__main__":
    sys.exit(main())
