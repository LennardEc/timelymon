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


def once(formula, workers, trace_bytes):
    p = subprocess.run(
        [BIN, formula, "-s", SIG, "-m", "1", "-S", "1", "-w", str(workers)],
        input=trace_bytes, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
    )
    return verdict_set(p.stdout.decode())


def main():
    argv = sys.argv[1:]
    quiet = "--quiet" in argv
    positional = [a for a in argv if not a.startswith("--")]
    runs = int(positional[0]) if positional else 12

    with open(TRACE, "rb") as f:
        trace_bytes = f.read()

    rc = 0
    for formula, workers in CONFIGS:
        tally = {}
        for _ in range(runs):
            key = once(formula, workers, trace_bytes)
            tally[key] = tally.get(key, 0) + 1

        label = f"{formula!r} w{workers}"
        if len(tally) == 1:
            size = len(next(iter(tally)))
            if size == 0:
                print(f"FAIL  flake-check :: {label} produced NO verdicts -- vacuous")
                rc = 1
            elif not quiet:
                print(f"ok    flake-check {label}: {runs} runs agree ({size} pairs)")
        else:
            union = frozenset().union(*tally)
            sizes = sorted((len(k), n) for k, n in tally.items())
            shape = ", ".join(f"{s} pairs x{n}" for s, n in sizes)
            print(f"FAIL  flake-check :: {label} DISAGREES across {runs} runs: {shape}")
            for key, n in sorted(tally.items(), key=lambda kv: -kv[1]):
                missing = sorted(union - key)[:3]
                if missing:
                    print(f"        a run (x{n}) was missing e.g. {missing}")
            rc = 1
    return rc


if __name__ == "__main__":
    sys.exit(main())
