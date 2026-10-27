#!/usr/bin/env python3
"""Fused-vs-unfused self-oracle smoke gate for the merged TemporalConnective operators.

Phase-2 enablement gate of the merged-operator revival (2026-07). Every
(formula x trace x workers) cell is run TWICE through the same timelymon
binary: once with --merged-connectives (plans route eligible AND / OR /
AND-NOT shapes to the fused TemporalConnective{Join,Union,AntiJoin}
operators) and once without (today's unfused plans). The two runs must
produce the same verdicts.

Comparison method -- canonical (tp, tuple) MULTISET, never `diff`:
    -m 0 output renders one line per time point,
        (time point N): (tup) (tup) ...
    (an older binary printed `@ts ` in front, which is read too),
    and the intra-line tuple order is nondeterministic (HashMap iteration
    inside the monitor), so a raw file diff yields false positives. Each
    line is parsed and (tp, tuple) pairs are counted; the fused and unfused
    runs must agree exactly as multisets. Tuples are comma-joined without
    spaces (format_record_ref), so whitespace splitting is a correct lexer.

Default formula pool: the six candidate connective shapes plus the
unbounded-EVENTUALLY twin. All seven parse and pass the `-c`
monitorability gate on the current binary (verified 2026-07-16, rc=0
each). Expected routing once --merged-connectives is enabled (matches the
route_merged productions in evaluation_plan_generator.rs):

    once_join       B(x0,x1) AND (ONCE [0,7] A(x0,x1))
                    -> TemporalConnectiveJoin(BaseOp, PastOp[0,7])
    event_join      B(x0,x1) AND (EVENTUALLY [1,7] A(x0,x1))
                    -> TemporalConnectiveJoin(BaseOp, FutureOp[1,7])
    tct_join        (ONCE [0,4] A(x0,x1)) AND (EVENTUALLY [0,4] B(x0,x1))
                    -> TemporalConnectiveJoin(PastOp, FutureOp); identical
                       attrs on both sides -> exercises the
                       merged_join_operator_eq_attrs variant
    anti_shape      B(x0,x1) AND (NOT ONCE [0,7] A(x0,x1))
                    -> TemporalConnectiveAntiJoin(BaseOp, PastOp) (R9 site)
    union_shape     (ONCE [0,4] A(x0,x1)) OR (EVENTUALLY [0,4] B(x0,x1))
                    -> TemporalConnectiveUnion(PastOp, FutureOp)
    once_inf_join   B(x0,x1) AND (ONCE [0,*) A(x0,x1))
                    -> TemporalConnectiveJoin(BaseOp, PastOp[0,*)) -- the
                       A2/Nokia shape; VeriMon can oracle this one too
    event_inf_join  B(x0,x1) AND (EVENTUALLY [0,*) A(x0,x1))
                    -> TemporalConnectiveJoin(BaseOp, FutureOp[0,*)) --
                       SELF-ORACLE ONLY (VeriMon cannot monitor unbounded
                       future); exercises the infinite-future downgrade and
                       relevant-range repairs

Default traces: every data/Regression/*.csv (A/B/C binary facts with
gap / tie / starvation patterns) plus data/Aggregation/agg_ab_small.csv.

Determinism choices: -S 1 (per-tuple stepping, so incomplete-knowledge
states arise on small traces) and -t 0 (disables the RANDOM tp->ts warm-up
sampling, so the two compared runs see identical inputs).

Exit status: 0 = all cells agree, 1 = at least one multiset diff,
2 = usage or infrastructure error.
"""

from __future__ import annotations

import argparse
import collections
import glob
import os
import re
import subprocess
import sys
import tempfile

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DEFAULT_BINARY = os.path.join(REPO, "target", "release", "timelymon")

DEFAULT_FORMULAS = [
    ("once_join", "B(x0,x1) AND (ONCE [0,7] A(x0,x1))"),
    ("event_join", "B(x0,x1) AND (EVENTUALLY [1,7] A(x0,x1))"),
    ("tct_join", "(ONCE [0,4] A(x0,x1)) AND (EVENTUALLY [0,4] B(x0,x1))"),
    ("anti_shape", "B(x0,x1) AND (NOT ONCE [0,7] A(x0,x1))"),
    ("union_shape", "(ONCE [0,4] A(x0,x1)) OR (EVENTUALLY [0,4] B(x0,x1))"),
    ("once_inf_join", "B(x0,x1) AND (ONCE [0,*) A(x0,x1))"),
    ("event_inf_join", "B(x0,x1) AND (EVENTUALLY [0,*) A(x0,x1))"),
]

VERDICT_RE = re.compile(r"^(?:@(\S+) )?\(time point (\d+)\):\s*(.*)$")


def die(msg: str) -> None:
    print(f"error: {msg}", file=sys.stderr)
    sys.exit(2)


def default_traces() -> list[str]:
    traces = sorted(glob.glob(os.path.join(REPO, "data", "Regression", "*.csv")))
    agg = os.path.join(REPO, "data", "Aggregation", "agg_ab_small.csv")
    if os.path.exists(agg):
        traces.append(agg)
    if not traces:
        die("no default traces found under data/Regression + data/Aggregation")
    return traces


def canonical_multiset(path: str) -> collections.Counter:
    """(tp, tuple)-multiset of a -m 0 verdict file.

    A MISSING file is an EMPTY verdict set: main.rs returns before creating
    the -o file when the run produced no verdicts at all.
    """
    counts: collections.Counter = collections.Counter()
    if not os.path.exists(path):
        return counts
    with open(path) as fh:
        for raw in fh:
            line = raw.rstrip("\n")
            if not line.strip():
                continue
            m = VERDICT_RE.match(line)
            if m is None:
                die(f"unparseable verdict line in {path}: {line!r}")
            tp = int(m.group(2))
            rest = m.group(3).strip()
            if not rest:
                # a tp whose valuations are all empty still asserts a verdict
                counts[(tp, "()")] += 1
                continue
            for tok in rest.split():
                counts[(tp, tok)] += 1
    return counts


def run_monitor(binary, formula, trace, out_path, workers, step, fused):
    cmd = [
        binary,
        formula,
        trace,
        "-m", "0",
        "-o", out_path,
        "-w", str(workers),
        "-S", str(step),
        "-t", "0",
    ]
    if fused:
        cmd.append("--merged-connectives")
    proc = subprocess.run(cmd, capture_output=True, text=True)
    if proc.returncode != 0:
        die(
            f"monitor run failed (rc={proc.returncode}): {' '.join(cmd)}\n"
            f"stderr:\n{proc.stderr}"
        )


def routed_plan(binary: str, formula: str) -> str | None:
    """Attribution: the 'Routed plan:' line of `-c --merged-connectives`."""
    proc = subprocess.run(
        [binary, formula, "-c", "--merged-connectives"],
        capture_output=True,
        text=True,
    )
    if proc.returncode != 0:
        return None
    for line in proc.stdout.splitlines():
        if line.startswith("Routed plan:"):
            return line[len("Routed plan:"):].strip()
    return None


def main() -> None:
    ap = argparse.ArgumentParser(
        description="fused-vs-unfused self-oracle smoke for --merged-connectives"
    )
    ap.add_argument("--binary", default=DEFAULT_BINARY, help="timelymon binary")
    ap.add_argument(
        "--formula",
        action="append",
        metavar="NAME=MFOTL",
        help="replace the default pool (repeatable)",
    )
    ap.add_argument(
        "--trace",
        action="append",
        metavar="CSV",
        help="replace the default traces (repeatable)",
    )
    ap.add_argument(
        "--workers", default="1,4", help="comma list of worker counts (default 1,4)"
    )
    ap.add_argument(
        "--step", type=int, default=1, help="-S step size (default 1: per-tuple)"
    )
    ap.add_argument(
        "--max-diffs", type=int, default=10, help="diff samples shown per failing cell"
    )
    args = ap.parse_args()

    if not os.path.exists(args.binary):
        die(f"binary {args.binary} not found (build with: cargo build --release)")

    if args.formula:
        formulas = []
        for spec in args.formula:
            name, sep, f = spec.partition("=")
            if not sep:
                die(f"--formula wants NAME=MFOTL, got {spec!r}")
            formulas.append((name, f))
    else:
        formulas = DEFAULT_FORMULAS

    traces = args.trace if args.trace else default_traces()
    for t in traces:
        if not os.path.exists(t):
            die(f"trace {t} not found")
    workers = [int(w) for w in args.workers.split(",") if w.strip()]

    failures = 0
    cells = 0
    for name, formula in formulas:
        plan = routed_plan(args.binary, formula)
        if plan is None:
            die(f"[{name}] `-c --merged-connectives` failed; is the flag built in?")
        if "TemporalConnective" in plan:
            print(f"[{name}] routes: {plan}")
        else:
            # Not a failure: the cell is then trivially fused == unfused, but
            # it proves nothing about the merged operators -- flag it loudly.
            print(f"[{name}] WARNING: does NOT route under the flag: {plan}")

        for trace in traces:
            for w in workers:
                cells += 1
                with tempfile.TemporaryDirectory() as td:
                    out_off = os.path.join(td, "off.txt")
                    out_on = os.path.join(td, "on.txt")
                    run_monitor(args.binary, formula, trace, out_off, w, args.step, fused=False)
                    run_monitor(args.binary, formula, trace, out_on, w, args.step, fused=True)
                    unfused = canonical_multiset(out_off)
                    fused = canonical_multiset(out_on)
                label = f"{name} x {os.path.relpath(trace, REPO)} x w{w}"
                if fused == unfused:
                    print(f"  PASS {label} ({sum(unfused.values())} verdicts)")
                    continue
                failures += 1
                missing = unfused - fused  # in the unfused run, absent from fused
                spurious = fused - unfused  # fabricated by the fused plan
                print(
                    f"  DIFF {label}: {sum(missing.values())} missing / "
                    f"{sum(spurious.values())} spurious in the fused run"
                )
                for tag, bag in (("missing", missing), ("spurious", spurious)):
                    for (tp, tup), n in sorted(bag.items())[: args.max_diffs]:
                        print(f"    {tag}: tp={tp} {tup} x{n}")

    print(f"\n{cells} cells, {failures} with diffs")
    sys.exit(1 if failures else 0)


if __name__ == "__main__":
    main()
