"""Exhaustive oracle for the v1 multi-group cut witness (Python 3)."""
from itertools import combinations, permutations, product


def explore():
    certified = rejected = 0
    # A and B have causal protocol transitions; private writes p/q can fall
    # anywhere. Sample s/t at either side of the send and receive. The outer
    # observations bracket both samples. No leader or proposal clock enters.
    for order in permutations('ABpqst'):
        pos = order.index
        if pos('A') > pos('B'):
            continue
        for low, high in product(range(min(pos('s'), pos('t')) + 1),
                                 range(max(pos('s'), pos('t')) + 1, 7)):
            interval = order[low:high]
            a = any(c in interval for c in 'Ap')
            b = any(c in interval for c in 'Bq')
            certified_cut = not (a and b) or not any(c in interval for c in 'AB')
            if certified_cut:
                certified += 1
                assert pos('A') < pos('s') or pos('B') > pos('t'), order
            else:
                rejected += 1
    assert certified and rejected
    return certified, rejected


def transactions():
    # Two independent transactions cross in opposite directions. A decision
    # follows both prepares; a finish follows its coordinator's decision.
    traces = 0
    for first in combinations(range(8), 4):
        ranks = [0, 0]
        events = []
        for i in range(8):
            tx = int(i not in first)
            rank = ranks[tx]
            group = tx ^ (rank % 2)
            events.append((i, group, tx, rank))
            ranks[tx] += 1
        for east, west in product(range(9), repeat=2):
            lo, hi = sorted((east, west))
            inside = lambda e: e[0] < (east, west)[e[1]]
            # Only events inside the observation bracket can straddle the cut.
            bracket = events[lo:hi]
            conflict = any(not inside(s) and inside(r) and s[1] != r[1]
                           and s[2] == r[2] and s[3] < r[3]
                           for s in bracket for r in bracket)
            if not conflict:
                for r in events:
                    if inside(r):
                        assert all(inside(s) for s in events
                                   if s[2] == r[2] and s[3] < r[3])
                traces += 1
    return traces


if __name__ == '__main__':
    print('certified=%d deferred=%d' % explore())
    print('certified concurrent transaction schedules=%d' % transactions())
