#!/usr/bin/env python3
"""
Heads-Up Short Deck 5-Card Pot-Limit Omaha
Hand-ranking Frequency Simulator

I want to know if my hand rankings for this style of poker are close enough to the win rate of each hand and its frequency.

Assuming:
  * 36-card deck: 6,7,8,9,T,J,Q,K,A  x  4 suits
  * Each player gets 5 hole cards; 5 community cards (full runout)
  * Omaha rule: best hand uses EXACTLY 2 hole cards + EXACTLY 3 board cards
  * Ace plays high, or low in the "wheel" straight A-6-7-8-9 (lowest straight)

Two measurements are reported for every hand category:
  1. EXACT 5-card frequency  - enumerates all C(36,5) = 376,992 hands
  2. SIMULATED best-hand frequency in actual Omaha play (best of 100 combos)
Plus: how often each category wins at showdown when held.

Usage:
    python short_deck_plo5_sim.py --hands 5000000
"""

import argparse
import itertools
import random
import time
from collections import Counter
from multiprocessing import Pool, cpu_count

RANKING = [
    "Straight Flush",
    "Four of a Kind",
    "Flush",
    "Full House",
    "Three of a Kind",
    "Straight",
    "Two Pair",
    "One Pair",
    "High Card",
]

RANK_CHARS = "6789TJQKA"
NUM_CARDS = 36
DECK = list(range(NUM_CARDS))
BIG = 16 ** 5

PAIRS = list(itertools.combinations(range(5), 2))
TRIPLES = list(itertools.combinations(range(5), 3))

SCORE = {}
NUM_CATS = len(RANKING)

def classify(cards):
    """Return (category_name, tiebreak_int) for a 5-card hand."""
    ranks = [c >> 2 for c in cards]
    flush = len({c & 3 for c in cards}) == 1
    counts = Counter(ranks)
    groups = sorted(counts.items(), key=lambda kv: (kv[1], kv[0]), reverse=True)
    shape = tuple(n for _, n in groups)
    ordered = tuple(r for r, _ in groups)

    distinct = sorted(set(ranks))
    straight, top = False, None
    if len(distinct) == 5:
        if distinct[4] - distinct[0] == 4:
            straight, top = True, distinct[4]
        elif distinct == [0, 1, 2, 3, 8]:      # A-6-7-8-9 wheel (lowest straight)
            straight, top = True, 3

    if straight and flush:
        name, tb = "Straight Flush", (top,)
    elif shape == (4, 1):
        name, tb = "Four of a Kind", ordered
    elif shape == (3, 2):
        name, tb = "Full House", ordered
    elif flush:
        name, tb = "Flush", ordered
    elif straight:
        name, tb = "Straight", (top,)
    elif shape == (3, 1, 1):
        name, tb = "Three of a Kind", ordered
    elif shape == (2, 2, 1):
        name, tb = "Two Pair", ordered
    elif shape == (2, 1, 1, 1):
        name, tb = "One Pair", ordered
    else:
        name, tb = "High Card", ordered

    val = 0
    for t in tb:
        val = val * 16 + t
    return name, val


def build_table():
    """Score every possible 5-card hand. Also returns exact category counts."""
    # cat id: 0 = weakest ... NUM_CATS-1 = strongest, per RANKING above
    cat_id = {name: NUM_CATS - 1 - i for i, name in enumerate(RANKING)}
    table = {}
    exact = Counter()
    for combo in itertools.combinations(DECK, 5):
        name, tb = classify(combo)
        mask = 0
        for c in combo:
            mask |= 1 << c
        table[mask] = cat_id[name] * BIG + tb
        exact[cat_id[name]] += 1
    return table, exact


def init_worker():
    global SCORE
    SCORE, _ = build_table()

def best_score(hole, board_masks):
    hm = [1 << c for c in hole]
    pair_masks = [hm[a] | hm[b] for a, b in PAIRS]
    return max(SCORE[p | b] for p in pair_masks for b in board_masks)


def run_chunk(args):
    n_hands, seed = args
    rnd = random.Random(seed)
    best_cat = Counter()      # best-hand category for each player (2 per deal)
    wins = Counter()          # category -> showdown wins
    ties = Counter()          # category -> chopped pots
    win_cat = Counter()       # category of the winning hand
    n_ties = 0

    for _ in range(n_hands):
        s = rnd.sample(DECK, 15)
        h1, h2, board = s[:5], s[5:10], s[10:]
        bm = [1 << c for c in board]
        board_masks = [bm[a] | bm[b] | bm[c] for a, b, c in TRIPLES]

        s1 = best_score(h1, board_masks)
        s2 = best_score(h2, board_masks)
        c1, c2 = s1 // BIG, s2 // BIG
        best_cat[c1] += 1
        best_cat[c2] += 1

        if s1 > s2:
            wins[c1] += 1
            win_cat[c1] += 1
        elif s2 > s1:
            wins[c2] += 1
            win_cat[c2] += 1
        else:
            n_ties += 1
            ties[c1] += 1
            ties[c2] += 1

    return best_cat, wins, ties, win_cat, n_ties


def check_monotonic(freqs_strong_first):
    """Return list of (stronger, weaker) pairs where stronger is NOT rarer."""
    bad = []
    for i in range(len(RANKING) - 1):
        # stronger = RANKING[i], weaker = RANKING[i+1]; stronger must be rarer
        if freqs_strong_first[i] >= freqs_strong_first[i + 1]:
            bad.append((RANKING[i], RANKING[i + 1]))
    return bad


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--hands", type=int, default=1_000_000, help="number of heads-up deals")
    ap.add_argument("--workers", type=int, default=max(1, cpu_count() - 1))
    ap.add_argument("--seed", type=int, default=None)
    ap.add_argument("--chunk", type=int, default=20_000)
    args = ap.parse_args()

    seed = args.seed if args.seed is not None else random.randrange(2**32)
    print(f"Deck: {NUM_CARDS} cards | deals: {args.hands:,} | workers: {args.workers} | seed: {seed}")

    # Exact 5-card enumeration (also warms the main-process table)
    t0 = time.time()
    _, exact = build_table()
    total_exact = sum(exact.values())
    print(f"Enumerated all {total_exact:,} five-card hands in {time.time() - t0:.1f}s")

    # Split work
    n_chunks = max(1, args.hands // args.chunk)
    sizes = [args.chunk] * n_chunks
    sizes[-1] += args.hands - sum(sizes)
    jobs = [(sz, seed + i) for i, sz in enumerate(sizes)]

    best_cat, wins, ties, win_cat = Counter(), Counter(), Counter(), Counter()
    n_ties = 0
    done = 0
    t0 = time.time()
    with Pool(args.workers, initializer=init_worker) as pool:
        for bc, w, t, wc, nt in pool.imap_unordered(run_chunk, jobs):
            best_cat.update(bc); wins.update(w); ties.update(t); win_cat.update(wc)
            n_ties += nt
            done += 1
            if done % max(1, n_chunks // 10) == 0 or done == n_chunks:
                print(f"  {done}/{n_chunks} chunks  ({time.time() - t0:.0f}s)", flush=True)

    total_players = 2 * args.hands
    cid = lambda i: NUM_CATS - 1 - i      # RANKING index -> category id

    exact_freq = [exact[cid(i)] / total_exact for i in range(NUM_CATS)]
    sim_freq = [best_cat[cid(i)] / total_players for i in range(NUM_CATS)]

    print("\n" + "=" * 100)
    print(f"{'#':<3}{'Hand':<17}{'Exact 5-card':>14}{'%':>9}{'1 in':>10}"
          f"{'Omaha best %':>15}{'1 in':>9}{'Win% held':>11}{'Share of wins':>15}")
    print("-" * 100)
    decisive = args.hands - n_ties
    for i, name in enumerate(RANKING):
        c = cid(i)
        held = best_cat[c]
        win_rate = (wins[c] + 0.5 * ties[c]) / held if held else None
        share = win_cat[c] / decisive if decisive else 0.0
        win_str = f"{win_rate * 100:.1f}%" if win_rate is not None else "-"
        e1 = f"{1 / exact_freq[i]:,.0f}" if exact_freq[i] else "-"
        s1 = f"{1 / sim_freq[i]:,.1f}" if sim_freq[i] else "-"
        print(f"{i + 1:<3}{name:<17}{exact[c]:>14,}{exact_freq[i] * 100:>8.3f}%{e1:>10}"
              f"{sim_freq[i] * 100:>14.3f}%{s1:>9}{win_str:>11}{share * 100:>14.2f}%")
    print("=" * 100)
    print(f"Chopped pots: {n_ties:,} ({n_ties / args.hands * 100:.3f}% of deals)")

    # Monotonicity checks
    print("\nIs each hand rarer than the hand ranked directly below it?")
    for label, freqs in (("Exact 5-card frequency", exact_freq),
                         ("Simulated Omaha best-hand frequency", sim_freq)):
        bad = check_monotonic(freqs)
        if not bad:
            print(f"  [PASS] {label}: strictly decreasing as rank increases")
        else:
            print(f"  [FAIL] {label}:")
            for strong, weak in bad:
                print(f"         '{strong}' is NOT rarer than '{weak}'")


if __name__ == "__main__":
    main()
