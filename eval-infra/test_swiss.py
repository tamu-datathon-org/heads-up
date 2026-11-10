"""
test_swiss.py - unit tests for the Swiss pairing rules in swiss.py.

No database or cluster needed. Run from the eval-infra folder:

    python -m unittest test_swiss -v

The simulation tests play whole fake tournaments (random results, 8 rounds)
and check the rules after every round: everyone is paired exactly once, no
rematches, the bye goes to the lowest-ranked agent without one, nobody gets
two byes.
"""

from __future__ import annotations

import random
import unittest

import swiss
from swiss import Entrant, SwissError


def field(n: int) -> list[Entrant]:
    """n fresh entrants named a0, a1, ... with agent_ids 1..n."""
    return [Entrant(agent_id=i + 1, slug=f"a{i}") for i in range(n)]


def by_slug(entrants: list[Entrant]) -> dict[str, Entrant]:
    """Look entrants up by name in hand-built test cases."""
    return {e.slug: e for e in entrants}


def met(a: Entrant, b: Entrant) -> None:
    """Record that a and b already played each other."""
    a.opponents.add(b.agent_id)
    b.opponents.add(a.agent_id)


def fixed_order(entrants: list[Entrant]) -> dict[int, float]:
    """Tiebreaks that keep the given list order (first = best) when scores tie."""
    return {e.agent_id: i / 1000 for i, e in enumerate(entrants)}


class RankingTests(unittest.TestCase):
    """rank_entrants: points, then bb/deal (None = 0), then the random draw."""

    def test_order(self):
        """Points first, then bb/deal (None counts as 0), then the random tiebreak."""
        a, b, c, d, e = field(5)
        a.points, b.points, c.points, d.points, e.points = 2, 3, 2, 2, 2
        a.avg_bb, c.avg_bb, d.avg_bb = 0.5, None, -0.1    # c has played nothing: counts as 0
        e.avg_bb = 0.0                                     # same score as c: the draw decides
        tiebreaks = {a.agent_id: 0.9, b.agent_id: 0.9, c.agent_id: 0.7, d.agent_id: 0.1, e.agent_id: 0.2}
        ranked = swiss.rank_entrants([a, b, c, d, e], tiebreaks)
        self.assertEqual([x.slug for x in ranked], ["a1", "a0", "a4", "a2", "a3"])
        self.assertTrue(swiss.same_score(c, e))
        self.assertFalse(swiss.same_score(a, c))


class PairingTests(unittest.TestCase):
    """pair_top_down and plan_round on small hand-built cases."""

    def test_greedy_pairs_neighbours(self):
        """With no history, 1st plays 2nd, 3rd plays 4th, ..."""
        players = field(6)
        pairs = swiss.pair_top_down(players)
        self.assertEqual([(a.slug, b.slug) for a, b in pairs], [("a0", "a1"), ("a2", "a3"), ("a4", "a5")])

    def test_backtracking_when_greedy_gets_stuck(self):
        """Greedy would pair a0-a1 and then be left with a2-a3, who already met.
        The search must undo a0-a1 and find a0-a2, a1-a3."""
        players = field(4)
        p = by_slug(players)
        met(p["a2"], p["a3"])
        pairs = swiss.pair_top_down(players)
        self.assertEqual([(a.slug, b.slug) for a, b in pairs], [("a0", "a2"), ("a1", "a3")])

    def test_deep_backtracking(self):
        """a4, a5, a6, a7 have all met each other, so each of them must be
        paired with one of a0-a3. Greedy starts with a0-a1, which leaves only
        two top agents for four bottom agents, so several choices must be undone."""
        players = field(8)
        p = by_slug(players)
        bottom = ["a4", "a5", "a6", "a7"]
        for i, x in enumerate(bottom):
            for y in bottom[i + 1:]:
                met(p[x], p[y])
        pairs = swiss.pair_top_down(players)
        self.assertIsNotNone(pairs)
        self.assert_valid_pairs(players, pairs)
        for a, b in pairs:   # every pair mixes the top half with the bottom half
            self.assertNotEqual(a.slug in bottom, b.slug in bottom)

    def test_search_matches_brute_force(self):
        """On many random histories, pair_top_down finds a pairing exactly when
        one exists (checked by trying every possible pairing), and what it
        finds is valid. This shows "no pairing" really means none exists."""
        rng = random.Random(3)

        def exists(players):
            # Try every way to pair the first player, then the rest.
            """Brute force: True if `players` can be paired with no rematch."""
            if not players:
                return True
            first, rest = players[0], players[1:]
            return any(swiss.can_play(first, o) and exists(rest[:i] + rest[i + 1:])
                       for i, o in enumerate(rest))

        found = not_found = 0
        for _ in range(400):
            players = field(rng.choice((4, 6, 8, 10)))
            for i, a in enumerate(players):         # random "already played" history
                for b in players[i + 1:]:
                    if rng.random() < 0.6:
                        met(a, b)
            pairs = swiss.pair_top_down(players)
            self.assertEqual(pairs is not None, exists(players))
            if pairs is None:
                not_found += 1
            else:
                found += 1
                self.assert_valid_pairs(players, pairs)
        self.assertGreater(found, 20)               # both outcomes were really tested
        self.assertGreater(not_found, 20)

    def test_impossible_returns_none(self):
        """4 agents who have all played each other can't be paired."""
        players = field(4)
        for i, a in enumerate(players):
            for b in players[i + 1:]:
                met(a, b)
        self.assertIsNone(swiss.pair_top_down(players))

    def test_bye_goes_to_lowest_without_bye(self):
        """a4 already had a bye, so the bye goes to a3, the next-lowest."""
        players = field(5)
        p = by_slug(players)
        p["a4"].had_bye = True                     # the last one already sat out once
        plan = swiss.plan_round(players, fixed_order(players), random.Random(1))
        self.assertEqual(plan.bye.slug, "a3")
        self.assertEqual(plan.warnings, [])
        self.assert_valid_pairs([e for e in players if e is not plan.bye], plan.pairs)

    def test_bye_fallback_when_rest_cant_be_paired(self):
        """a2 should get the bye, but a0 and a1 already met, so the bye moves
        up to a1 (next-lowest without a bye) and a warning is given."""
        players = field(3)
        p = by_slug(players)
        met(p["a0"], p["a1"])
        plan = swiss.plan_round(players, fixed_order(players), random.Random(1))
        self.assertEqual(plan.bye.slug, "a1")
        self.assertEqual(len(plan.warnings), 1)
        self.assertEqual({plan.pairs[0][0].slug, plan.pairs[0][1].slug}, {"a0", "a2"})

    def test_no_bye_left_is_an_error(self):
        """If everyone already had a bye, the round can't be made."""
        players = field(3)
        for e in players:
            e.had_bye = True
        with self.assertRaises(SwissError):
            swiss.plan_round(players, fixed_order(players), random.Random(1))

    def test_round_count_limits(self):
        """Too many rounds for the field size are refused up front."""
        swiss.check_round_count(73, 8)
        swiss.check_round_count(5, 5)
        swiss.check_round_count(6, 5)
        with self.assertRaises(SwissError):
            swiss.check_round_count(6, 6)
        with self.assertRaises(SwissError):
            swiss.check_round_count(5, 6)
        with self.assertRaises(SwissError):
            swiss.check_round_count(1, 1)

    def test_seats_are_randomized(self):
        """The higher-ranked agent should not always be agent1."""
        players = field(40)
        plan = swiss.plan_round(players, fixed_order(players), random.Random(7))
        higher_first = sum(1 for a, b in plan.pairs if a.agent_id < b.agent_id)
        self.assertTrue(0 < higher_first < len(plan.pairs))

    def assert_valid_pairs(self, players, pairs):
        """Everyone in `players` appears in exactly one pair, with no rematch."""
        seen = [x.agent_id for pair in pairs for x in pair]
        self.assertEqual(sorted(seen), sorted(p.agent_id for p in players))
        for a, b in pairs:
            self.assertTrue(swiss.can_play(a, b), f"rematch {a.slug} vs {b.slug}")


class SimulationTests(unittest.TestCase):
    """Whole fake tournaments with random results, checking every round."""

    def simulate(self, n: int, rounds: int, seed: int) -> list[Entrant]:
        """Play `rounds` Swiss rounds on n fake entrants; assert the rules each round."""
        rng = random.Random(seed)
        entrants = field(n)
        byes_seen: set[int] = set()
        for rnd in range(1, rounds + 1):
            tiebreaks = swiss.draw_tiebreaks(entrants, rng)
            plan = swiss.plan_round(entrants, tiebreaks, rng)

            # Everyone except the bye plays exactly once; no rematches.
            paired = [x.agent_id for pair in plan.pairs for x in pair]
            expected = [e.agent_id for e in entrants if e is not plan.bye]
            self.assertEqual(sorted(paired), sorted(expected), f"round {rnd}: not everyone paired once")
            for a, b in plan.pairs:
                self.assertTrue(swiss.can_play(a, b), f"round {rnd}: rematch {a.slug}-{b.slug}")

            # Bye: only with an odd field, never twice, lowest-ranked without one.
            if n % 2 == 0:
                self.assertIsNone(plan.bye)
            else:
                self.assertIsNotNone(plan.bye)
                self.assertNotIn(plan.bye.agent_id, byes_seen, f"round {rnd}: double bye")
                byes_seen.add(plan.bye.agent_id)
                if not plan.warnings:
                    self.assertIs(plan.bye, swiss.bye_candidates(plan.ranked)[0])
                plan.bye.had_bye = True
                plan.bye.points += 1

            # Fake results: random winner or chop, random bb/deal; sometimes
            # a forfeit (no bb/deal for that match).
            played_bb: dict[int, list[float]] = {}
            for a, b in plan.pairs:
                met(a, b)
                roll = rng.random()
                if roll < 0.05:                            # a forfeits
                    b.points += 1
                    continue
                if roll < 0.15:
                    a.points += 0.5
                    b.points += 0.5
                else:
                    (a if roll < 0.575 else b).points += 1
                bb = rng.uniform(-1, 1)
                played_bb.setdefault(a.agent_id, []).append(bb)
                played_bb.setdefault(b.agent_id, []).append(-bb)
            for e in entrants:
                if e.agent_id in played_bb:
                    old = [] if e.avg_bb is None else [e.avg_bb]   # (a rough running average is fine here)
                    vals = old + played_bb[e.agent_id]
                    e.avg_bb = sum(vals) / len(vals)
        return entrants

    def test_many_field_sizes_over_8_rounds(self):
        """Fields well above 8 always manage 8 rounds (73 is the real field)."""
        for n, seeds in ((16, 50), (17, 50), (72, 50), (73, 300), (74, 50), (79, 50)):
            for seed in range(seeds):
                with self.subTest(n=n, seed=seed):
                    self.simulate(n, 8, seed)

    def test_small_fields_all_rounds(self):
        """Small fields with as many rounds as possible: lots of backtracking."""
        for n, rounds in ((5, 3), (5, 5), (6, 5), (7, 7), (8, 7), (9, 8), (10, 8)):
            ok = 0
            for seed in range(50):
                try:
                    self.simulate(n, rounds, seed)
                    ok += 1
                except SwissError:
                    # A field this small CAN paint itself into a corner (no
                    # valid round left). That must be reported as SwissError,
                    # never as a rematch or double bye.
                    pass
            self.assertGreater(ok, 0, f"n={n} rounds={rounds} never completed")

    def test_5_agents_3_rounds_always_works(self):
        """The swiss-test setup (5 agents, 3 rounds) must always be pairable."""
        for seed in range(200):
            self.simulate(5, 3, seed)


if __name__ == "__main__":
    unittest.main()
