#!/usr/bin/env python3
"""Deterministic coverage log for the verify baseline: join chains planted at
controlled timestamp distances so every interval shape (0_b, a_b, 0_inf,
a_inf; past and future) yields nonzero, non-trivial oracle verdicts.

Layout (tps 0..=199, ts = tp with a tie every 10th tp):
  - background A(7,8) at EVERY tp (makes SINCE/UNTIL lhs continuity real)
  - background A(9,10) only on tps 50..150 (gives NOT-A phase changes)
  - chains every 15 tps, i-th chain with distances D[i%6], D[(i+1)%6]:
      past:   B(8,100+i) @ t+d1,  C(100+i,200+i) @ t+d1+d2
      future: B(8,500+i) @ t,     C(500+i,600+i) @ t+d2
  - a duplicate B fact per 4th chain (multiset paths)
  - >WATERMARK tp< after every tp block
"""
D = [0, 1, 3, 5, 8, 12]
N = 200

facts = {}  # tp -> list[(pred, x0, x1)]
def put(tp, pred, x0, x1):
    if 0 <= tp < N:
        facts.setdefault(tp, []).append((pred, x0, x1))

for tp in range(N):
    put(tp, "A", 7, 8)
    if 50 <= tp <= 150:
        put(tp, "A", 9, 10)

# Dense periodic runs (period 20): B(8,42) on tps 0..4 mod 20, C(42,77) on
# tps 8..16 mod 20. Every window shape cuts these runs at distances 3..16 in
# BOTH directions (C-runs precede and follow B-runs cyclically), which makes
# each skeleton (ONCE/EVENTUALLY/SINCE/UNTIL, nested, a>0, unbounded)
# non-vacuous while keeping the oracle non-trivial.
for tp in range(N):
    if tp % 20 < 5:
        put(tp, "B", 8, 42)
    if 8 <= tp % 20 < 17:
        put(tp, "C", 42, 77)

# one-off chains at controlled distances on separate values (join variety)
for i, t in enumerate(range(5, N - 20, 15)):
    d1, d2 = D[i % 6], D[(i + 1) % 6]
    put(t + d1, "B", 8, 100 + i)
    put(max(0, t + d1 - d2), "C", 100 + i, 200 + i)   # C BEFORE the past anchor
    put(t, "B", 8, 500 + i)
    put(t + d2, "C", 500 + i, 600 + i)                # C after, future family
    if i % 4 == 0:
        put(t + d1, "B", 8, 100 + i)  # duplicate fact

with open("data/Coverage/coverage.csv", "w") as f:
    ts = 0
    for tp in range(N):
        if tp % 10 != 9:
            ts = tp
        for (pred, x0, x1) in facts.get(tp, []):
            f.write(f"{pred}, tp={tp}, ts={ts}, x0={x0}, x1={x1}\n")
        f.write(f">WATERMARK {tp}<\n")
print("wrote data/Coverage/coverage.csv:", sum(len(v) for v in facts.values()), "facts over", N, "tps")
