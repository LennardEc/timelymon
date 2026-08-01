#!/usr/bin/env python3
"""Repeated-run determinism check: the same input must give the same verdicts.

Every other check in the battery runs a configuration ONCE. That is blind to a
race, and on 2026-07-31 it was: an aggregation operator converted to the
owed-set discipline dropped verdicts at end of stream when its capability set
emptied before the EOS flush, and the drop is SILENT in release builds. It
showed up in roughly a quarter of runs at 4 workers and never at 1 worker, so a
single differential run passed, and so did a ten-run spot check. The counts were
1445 / 1446 / 1450 across ten runs of one formula.

What makes a configuration a candidate for this:
  - more than one worker, so activation order varies between runs;
  - a STREAMED gapped trace, so capabilities are downgraded against a frontier
    that has islands and drains in a different order each run;
  - an operator that parks state and flushes it at end of stream.

Verdicts are compared as SETS of (valuation, time-point), with `a-b` ranges
expanded, so a difference in batching or line order is not reported as a flake.
Only genuinely missing or extra verdicts are.

NOTE: the fixture must be fed over STDIN. `>ELAPSED tp @ ts<` is stream-only and
is warned about and ignored in batch mode, so reading it as a file argument
silently tests a dense trace instead of a gapped one.

Usage: python3 tools/flake_check.py [runs] [--quiet]
Exits nonzero if any configuration disagrees with itself across runs.
"""
import re
import subprocess
import sys

BIN = "./target/release/timelymon"
TRACE = "data/Regression/pf_straggler.csv"
SIG = "data/Regression/pf_straggler.sig"
LINE = re.compile(r"\((.*?)\): Time point\(s\) (.*)$")

# Shapes that exercise a parked-state flush over a gapped, streamed trace. The
# aggregations are the ones that caught the bug; the anti-join rows cover the
# settled-set release path, and the plain temporal row is the control.
CONFIGS = [
    ("z <- CNT x; y (ONCE [0,4] A(x,y))", 4),
    ("z <- SUM x; y (ONCE [2,6] A(x,y))", 4),
    ("z <- SUM x; y (B(x,y) SINCE [0,6] A(x,y))", 4),
    ("z <- AVG x; y (B(x,y) SINCE [0,*) A(x,y))", 4),
    ("A(x0,x1) AND NOT (ONCE [0,3] B(x0,x1))", 4),
    ("A(x0,x1) AND NOT (B(x0,x1) SINCE[1,3] C(x0,x1))", 4),
    ("C(x0,x1) AND NOT ((NOT A(x0,x1)) SINCE [0,4] B(x0,x1))", 4),
    ("z <- CNT x; y (ONCE [0,4] A(x,y))", 1),
    # FUTURE family: eager emission + a trailing capability advanced by per-tp
    # notifications that DO deliver above a live island (the types.rs hazard
    # note); the clamps that keep that sound under gapped frontiers are argued
    # in comments, not tested anywhere else. The mid-straggler fixture is the
    # one that exercises notifications above the island.
    ("A(x0,x1) AND NOT (EVENTUALLY [0,3] B(x0,x1))", 4),
    ("A(x0,x1) AND NOT (B(x0,x1) UNTIL [2,6] C(x0,x1))", 4),
    ("C(x0,x1) AND NOT ((NOT A(x0,x1)) UNTIL [0,4] B(x0,x1))", 4),
    ("z <- CNT x; y (EVENTUALLY [0,4] A(x,y))", 4),
]

# A second trace for the future rows: the straggler in the MIDDLE, where
# notifications above the island fire for half the trace.
EXTRA_TRACE = "data/Regression/pf_straggler_mid.csv"
EXTRA_CONFIGS = [
    ("A(x0,x1) AND NOT (EVENTUALLY [0,3] B(x0,x1))", 4),
    ("A(x0,x1) AND NOT (B(x0,x1) UNTIL [2,6] C(x0,x1))", 4),
]

# A third trace for the future 0-shape (`[0,b]` / `[0,*)`) UNTIL. What these
# rows need is not a gapped frontier but DENSE, INTERLEAVED alpha and beta on
# the same key: that is what merges several betas into one FutureSat0 group,
# which then carries an emitted output top above its own `tp` (2026-08-01 --
# GC expired such a group on `tp`, so a later beta re-derived and re-emitted
# positions it had already emitted). pf_straggler is too sparse to build one.
#
# Two caveats on what this row can and cannot see:
#  - a duplicate is INVISIBLE to the plain operator here, because the verdict
#    SET is unchanged; it takes an aggregation to turn the extra contribution
#    into an observable (CNT reported z=2 for a group whose only x is 3), so
#    the CNT row is the load-bearing one;
#  - this file only detects runs DISAGREEING with each other. The underlying
#    defect is deterministic and fires at 1 worker too; multiple workers only
#    vary how many positions it hits. Correctness itself is pinned by
#    variant_0_inf::test::clean_up_keeps_a_group_that_already_emitted_above_the_gap.
#
# The rows below cover TWO distinct defects that both need this trace.
# frontier that ends up with no OPEN element -- every remaining time-point its
# own bounded island -- because that is when `future_owed_hulls` publishes only
# bounded island claims and no `open(floor)` alongside them. A claim whose
# downward reach is unboundable then carries `lo = 0`, and before the clip in
# `types::clip_to_held` that claim was DROPPED as unparentable, taking the whole
# capability set with it: the operator kept computing and every later verdict
# was discarded for want of a capability to mint from. Losses were a TAIL
# SUFFIX, per worker, from one time-point up to thirty (matched 400-run samples
# at 4 workers, 2026-08-01: 13/400 before, 0/2300 after; 0 at 1 worker either
# way, and identical verdict sets at w1/2/3/4/8/16 after).
#
# These rows carry a REPEAT MULTIPLIER (the third field) because the shared run
# count is far too small for them. The rate is a few percent per run at 4
# workers, so the battery's default 12 runs would miss a regression about one
# time in six; the trace is tiny (37ms a run), so paying 5x here is free. More
# workers cut the frontier into more islands and make the no-open-tail moment
# likelier, which is why the w16 row is the load-bearing one -- matched 200-run
# samples on the unfixed binary: 6.5% at w8 and 14.5% at w16, against 3.25% at
# w4. The w4 row is kept because it is the configuration the defect was
# reported in.
DENSE_TRACE = "data/OpenBugs/t11_rand.csv"
DENSE_SIG = "data/Linear/sig.sig"
# (formula, workers, repeat multiplier)
DENSE_CONFIGS = [
    # FutureSat0 GC duplicate-emission rows. The CNT rows are load-bearing:
    # a duplicate is invisible to the plain operator, whose verdict SET is
    # unchanged by it.
    ("z <- CNT x; y (B(x,y) UNTIL [0,*) A(x,y))", 4, 1),
    ("z <- CNT x; y (B(x,y) UNTIL [0,6] A(x,y))", 4, 1),
    ("B(x,y) UNTIL [0,*) A(x,y)", 4, 1),
    # clip_to_held rows. This is the row the FutureSat0 session deliberately
    # left DISABLED as a separate open flake (a lost tail suffix, reported as
    # losing the last time point); the clip is what fixed it, so it is enabled
    # here. w16 is the load-bearing one: more workers cut the frontier into
    # more islands, making the no-open-tail moment likelier.
    ("B(x,y) UNTIL [0,6] A(x,y)", 4, 5),
    ("B(x,y) UNTIL [0,6] A(x,y)", 16, 5),
]


def verdict_set(text):
    """(valuation, time-point) pairs, order- and batching-independent."""
    out = set()
    for line in text.splitlines():
        m = LINE.match(line)
        if not m:
            continue
        val = m.group(1)
        for part in m.group(2).split(","):
            part = part.strip()
            if "-" in part:
                lo, hi = part.split("-")
                out.update((val, t) for t in range(int(lo), int(hi) + 1))
            elif part:
                out.add((val, int(part)))
    return frozenset(out)


def once(formula, workers, trace_bytes, sig):
    p = subprocess.run(
        [BIN, formula, "-s", sig, "-m", "1", "-S", "1", "-w", str(workers)],
        input=trace_bytes, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
    )
    if p.returncode != 0:
        # A dying process is its own finding, not an empty verdict set: print
        # the evidence immediately so a crash cannot masquerade as agreement
        # between empty runs (or as a flake of the surviving runs).
        tail = p.stderr.decode(errors="replace").strip().splitlines()[-3:]
        print(f"CRASH exit={p.returncode}: {' | '.join(tail)}")
    return verdict_set(p.stdout.decode())


def main():
    argv = sys.argv[1:]
    quiet = "--quiet" in argv
    positional = [a for a in argv if not a.startswith("--")]
    runs = int(positional[0]) if positional else 12

    with open(TRACE, "rb") as f:
        trace_bytes = f.read()
    with open(EXTRA_TRACE, "rb") as f:
        extra_bytes = f.read()
    with open(DENSE_TRACE, "rb") as f:
        dense_bytes = f.read()

    rc = 0
    jobs = (
        [(f, w, trace_bytes, TRACE, SIG, 1) for f, w in CONFIGS]
        + [(f, w, extra_bytes, EXTRA_TRACE, SIG, 1) for f, w in EXTRA_CONFIGS]
        + [(f, w, dense_bytes, DENSE_TRACE, DENSE_SIG, r) for f, w, r in DENSE_CONFIGS]
    )
    for formula, workers, tb, tname, sig, reps in jobs:
        tally = {}
        n_runs = runs * reps
        for _ in range(n_runs):
            key = once(formula, workers, tb, sig)
            tally[key] = tally.get(key, 0) + 1

        label = f"{formula!r} w{workers} [{tname.rsplit('/', 1)[-1]}]"
        if len(tally) == 1:
            size = len(next(iter(tally)))
            if size == 0:
                print(f"FAIL  flake-check :: {label} produced NO verdicts -- vacuous")
                rc = 1
            elif not quiet:
                print(f"ok    flake-check {label}: {n_runs} runs agree ({size} pairs)")
        else:
            union = frozenset().union(*tally)
            sizes = sorted((len(k), n) for k, n in tally.items())
            shape = ", ".join(f"{s} pairs x{n}" for s, n in sizes)
            print(f"FAIL  flake-check :: {label} DISAGREES across {n_runs} runs: {shape}")
            for key, n in sorted(tally.items(), key=lambda kv: -kv[1]):
                missing = sorted(union - key)[:3]
                if missing:
                    print(f"        a run (x{n}) was missing e.g. {missing}")
            rc = 1
    return rc


if __name__ == "__main__":
    sys.exit(main())
