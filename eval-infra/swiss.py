"""
swiss.py - the rules of the Swiss-system tournament: ranking, byes and pairing.

This file is pure logic: no database, no Kubernetes. scheduler.py reads the
current scores from Postgres, hands them to the functions here, and writes
the pairings they return back to Postgres. Keeping the rules separate makes
them easy to read and to unit-test (see test_swiss.py).

The rules (as announced to participants)
----------------------------------------
1. Entrants: every active agent when round 1 is created (scheduler.py freezes
   this list; later rounds use the same field).
2. Each round, rank the entrants by
       (a) points (win 1, chop 0.5, loss 0, bye 1), highest first, then
       (b) average big blinds per deal over PLAYED matches, highest first
           (forfeit matches and byes don't count; no played matches = 0), then
       (c) a random tiebreak.
   In round 1 everyone has 0 points and 0 bb/deal, so the order is purely
   random, which makes round 1's pairings random.
   Then pair from the top down, so agents with similar scores meet. Two
   agents who already played each other in this Swiss are never paired
   again; if the simple top-down pairing gets stuck, we backtrack.
3. Bye: with an odd number of entrants, the lowest-ranked agent who has not
   had a bye yet sits out (1 point). It is chosen BEFORE pairing the rest.
   Nobody gets two byes.
4. Who is "agent1" and who is "agent2" is a coin flip (the seats swap
   between the two halves of a match anyway).
"""

from __future__ import annotations

import random
from dataclasses import dataclass, field
from typing import Optional


class SwissError(Exception):
    """The rules can't be followed (e.g. no pairing without a rematch)."""


@dataclass
class Entrant:
    """One agent in a Swiss run, with its results so far.

    avg_bb is None when the agent hasn't PLAYED a match yet (only byes or
    forfeits); for ranking that counts as 0.
    """

    agent_id: int
    slug: str
    points: float = 0.0
    avg_bb: Optional[float] = None
    had_bye: bool = False
    opponents: set[int] = field(default_factory=set)   # agent_ids already played (or scheduled)

    @property
    def bb_for_ranking(self) -> float:
        """The bb/deal used for sorting: 0 when nothing was played yet."""
        return self.avg_bb if self.avg_bb is not None else 0.0


@dataclass
class RoundPlan:
    """The pairings for one round, before anything is saved.

    pairs:  (agent1, agent2) for each match, in ranking order (top table first);
            seats are already randomized
    bye:    the entrant sitting out, or None with an even field
    ranked: the full ranking the pairing was made from (best first)
    warnings: anything unusual the operator should see (e.g. bye fallback)
    """

    pairs: list[tuple[Entrant, Entrant]]
    bye: Optional[Entrant]
    ranked: list[Entrant]
    warnings: list[str] = field(default_factory=list)


# ---------------------------------------------------------------------------
# Ranking
# ---------------------------------------------------------------------------

def draw_tiebreaks(entrants: list[Entrant], rng: random.Random) -> dict[int, float]:
    """Give every entrant a random number in [0, 1). Smaller ranks higher.

    It is only looked at when two agents are tied on points AND bb/deal.
    """
    return {e.agent_id: rng.random() for e in entrants}


def rank_entrants(entrants: list[Entrant], tiebreaks: dict[int, float]) -> list[Entrant]:
    """Sort entrants best-first: points, then bb/deal, then the random tiebreak.

    `tiebreaks` maps agent_id -> random number (see draw_tiebreaks); passing
    it in (instead of drawing here) keeps this function predictable, which
    makes it easy to test and lets the final ranking reuse a saved draw.
    """
    return sorted(
        entrants,
        key=lambda e: (-e.points, -e.bb_for_ranking, tiebreaks[e.agent_id]),
    )


def same_score(a: Entrant, b: Entrant) -> bool:
    """True if only the random tiebreak separates a and b."""
    return a.points == b.points and a.bb_for_ranking == b.bb_for_ranking


# ---------------------------------------------------------------------------
# Pairing
# ---------------------------------------------------------------------------

def can_play(a: Entrant, b: Entrant) -> bool:
    """Two different agents that haven't met yet in this Swiss."""
    return a.agent_id != b.agent_id and b.agent_id not in a.opponents and a.agent_id not in b.opponents


def pair_top_down(ranked: list[Entrant], max_steps: int = 2_000_000) -> Optional[list[tuple[Entrant, Entrant]]]:
    """Pair an EVEN list of entrants (best first) with no rematches.

    How it works (a recursive search with backtracking):
      * take the highest-ranked agent still unpaired;
      * try its opponents in ranking order (the closest score first);
      * for each try, pair the rest the same way (recursion);
      * if the rest can't be paired, undo this choice and try the next
        opponent ("backtracking").
    With no backtracking needed this is exactly the greedy top-down pairing.

    Two shortcuts keep it fast:
      * if some unpaired agent has nobody left it may play, give up on this
        branch at once;
      * remember groups of agents already proven impossible to pair, so the
        same dead end is never explored twice.

    Returns the list of pairs, or None if no pairing without a rematch
    exists. Raises SwissError if the search takes absurdly long (it won't
    for a tournament-sized field, but this guarantees it can't hang).
    """
    if len(ranked) % 2:
        raise ValueError("pair_top_down needs an even number of entrants")

    impossible: set[frozenset[int]] = set()   # groups we know can't be paired
    steps = 0

    def solve(remaining: list[Entrant]) -> Optional[list[tuple[Entrant, Entrant]]]:
        """Pair `remaining` (best first); returns the pairs or None if impossible."""
        nonlocal steps
        if not remaining:
            return []                              # everyone is paired
        key = frozenset(e.agent_id for e in remaining)
        if key in impossible:
            return None
        steps += 1
        if steps > max_steps:
            raise SwissError("pairing search took too long; check the field and rounds")

        # Shortcut: someone with no possible opponent left means a dead end.
        for e in remaining:
            if not any(can_play(e, other) for other in remaining if other is not e):
                impossible.add(key)
                return None

        top, rest = remaining[0], remaining[1:]
        for i, opponent in enumerate(rest):        # closest-ranked opponent first
            if not can_play(top, opponent):
                continue
            pairs = solve(rest[:i] + rest[i + 1:])
            if pairs is not None:
                return [(top, opponent)] + pairs
        impossible.add(key)                        # no opponent for `top` works
        return None

    return solve(list(ranked))


def bye_candidates(ranked: list[Entrant]) -> list[Entrant]:
    """Agents who may get the bye, in the order the rules prefer:
    lowest-ranked first, skipping anyone who already had a bye."""
    return [e for e in reversed(ranked) if not e.had_bye]


def plan_round(entrants: list[Entrant], tiebreaks: dict[int, float],
               rng: random.Random) -> RoundPlan:
    """Make one round's pairings: rank, pick the bye, then pair the rest.

    Bye: the lowest-ranked agent without a bye gets it (chosen BEFORE the
    pairing). Only if the remaining agents then can't be paired without a
    rematch do we move the bye to the next-lowest agent without a bye, and
    a warning says so. (With a large field this never happens in practice.)

    Seats (agent1/agent2) are decided by a coin flip from `rng`.
    Raises SwissError if no valid round exists at all.
    """
    if len(entrants) < 2:
        raise SwissError(f"need at least 2 entrants, have {len(entrants)}")
    ranked = rank_entrants(entrants, tiebreaks)
    warnings: list[str] = []

    if len(ranked) % 2 == 0:
        pairs = pair_top_down(ranked)
        if pairs is None:
            raise SwissError("no pairing exists without a rematch (too many rounds for this field?)")
        bye = None
    else:
        candidates = bye_candidates(ranked)
        if not candidates:
            raise SwissError("every entrant already had a bye (more rounds than entrants?)")
        pairs, bye = None, None
        for n, candidate in enumerate(candidates):
            others = [e for e in ranked if e is not candidate]
            pairs = pair_top_down(others)
            if pairs is not None:
                bye = candidate
                if n > 0:
                    warnings.append(
                        f"the bye should go to {candidates[0].slug}, but then the others can't be paired "
                        f"without a rematch; the bye goes to {candidate.slug} instead")
                break
        if pairs is None:
            raise SwissError("no pairing exists without a rematch for any possible bye")

    # Coin flip for seats: who is "agent1" doesn't matter, but don't let the
    # higher-ranked agent always be agent1.
    seated = [(a, b) if rng.random() < 0.5 else (b, a) for a, b in pairs]
    return RoundPlan(pairs=seated, bye=bye, ranked=ranked, warnings=warnings)


def check_round_count(num_entrants: int, rounds: int) -> None:
    """Refuse a number of rounds that can't possibly work.

    Each agent meets a different opponent every round, so it needs at least
    `rounds` opponents (or rounds - 1 if it sits out once). With an odd field
    each round has one bye and nobody gets two, so rounds <= entrants.
    """
    if rounds < 1:
        raise SwissError("need at least 1 round")
    if num_entrants < 2:
        raise SwissError(f"need at least 2 entrants, have {num_entrants}")
    if num_entrants % 2 == 0 and rounds > num_entrants - 1:
        raise SwissError(f"{num_entrants} entrants can play at most {num_entrants - 1} rounds without rematches")
    if num_entrants % 2 == 1 and rounds > num_entrants:
        raise SwissError(f"{num_entrants} entrants can play at most {num_entrants} rounds "
                         "without rematches or double byes")
