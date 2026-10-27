#!/usr/bin/env python3
"""Independent MFOTL reference oracle for the prefix-free composed shapes.

Purpose: verify composed pf formulas when the VeriMon binary is unreachable
(macOS TCC can deny access to its install path). This is an INDEPENDENT
implementation of the MFOTL semantics from the trace, not a re-derivation of
anything TimelyMon computes, so it is a genuine differential oracle.

Its own credibility is established by first running it on shapes that VeriMon
already verified (`--self-check`): if it agrees with TimelyMon there, its
verdict on the new shapes is meaningful.

Supported shapes (the ones the pf composition tracks added):
  z <- AGG t[; g] (ONCE[a,b] P(x0,x1))
  z <- AGG t[; g] (ONCE[a,b] (P(x0,x1) AND (NOT Q(x0,x1))))
  ONCE[a,b] P(x0,x1)
  P(x0,x1) AND (NOT (ONCE[a,b] Q(x0,x1)))
  P(x0,x1) AND (NOT (EVENTUALLY[a,b] Q(x0,x1)))

Semantics notes (calibrated against the classical operators):
  * a temporal operator denotes a SET of valuations per timepoint, so
    duplicates of the same tuple across the window collapse;
  * aggregation runs over that set: SUM adds each valuation's term, CNT counts
    valuations; grouped aggregates emit only nonempty groups, ungrouped
    CNT/SUM emit 0 on an empty window;
  * output tuple layout is [result, group...].
"""
import argparse
import re
import subprocess
import sys
from collections import defaultdict

FACT = re.compile(r"^\s*(\w+)\s*,\s*tp\s*=\s*(\d+)\s*,\s*ts\s*=\s*(\d+)\s*,\s*(.*)$")
ARG = re.compile(r"x(\d+)\s*=\s*(-?\w+)")


def read_trace(path):
    """-> (tp -> ts, tp -> pred -> set of tuples)"""
    ts_of = {}
    facts = defaultdict(lambda: defaultdict(set))
    with open(path) as f:
        for line in f:
            m = FACT.match(line)
            if not m:
                continue  # markers / watermarks: irrelevant to the semantics
            pred, tp, ts, rest = m.group(1), int(m.group(2)), int(m.group(3)), m.group(4)
            args = [v for _, v in sorted(ARG.findall(rest), key=lambda p: int(p[0]))]
            ts_of.setdefault(tp, ts)
            facts[tp][pred].add(tuple(args))
    return ts_of, facts


def once_set(ts_of, per_tp, tp, a, b):
    """Union of per_tp[j] for j <= tp with ts(tp)-ts(j) in [a,b] (a SET)."""
    out = set()
    t_i = ts_of[tp]
    for j, t_j in ts_of.items():
        if j <= tp and a <= t_i - t_j <= b:
            out |= per_tp.get(j, set())
    return out


def eventually_set(ts_of, per_tp, tp, a, b):
    out = set()
    t_i = ts_of[tp]
    for j, t_j in ts_of.items():
        if j >= tp and a <= t_j - t_i <= b:
            out |= per_tp.get(j, set())
    return out


def aggregate(valuations, agg, term_ix, group_ixs, ungrouped):
    """-> set of output tuples [result, group...]"""
    groups = defaultdict(list)
    for v in valuations:
        key = tuple(v[i] for i in group_ixs)
        groups[key].append(int(v[term_ix]))
    if not groups:
        return {(0,)} if ungrouped and agg in ("SUM", "CNT") else set()
    res = set()
    for key, vals in groups.items():
        if agg == "SUM":
            r = sum(vals)
        elif agg == "CNT":
            r = len(vals)
        elif agg == "MIN":
            r = min(vals)
        elif agg == "MAX":
            r = max(vals)
        else:
            raise SystemExit(f"unsupported aggregate {agg}")
        res.add((r,) + key)
    return res


def evaluate(shape, ts_of, facts):
    """-> tp -> set of output tuples (as tuples of str/int)"""
    kind = shape["kind"]
    out = {}
    all_tps = sorted(ts_of)
    for tp in all_tps:
        if kind == "agg_once":
            per_tp = {}
            for j in all_tps:
                base = facts[j].get(shape["pred"], set())
                if shape.get("neg_pred"):
                    base = base - facts[j].get(shape["neg_pred"], set())
                per_tp[j] = base
            vals = once_set(ts_of, per_tp, tp, shape["a"], shape["b"])
            out[tp] = aggregate(
                vals, shape["agg"], shape["term_ix"], shape["group_ixs"], shape["ungrouped"]
            )
        elif kind == "antijoin_temporal":
            per_tp = {j: facts[j].get(shape["neg_pred"], set()) for j in all_tps}
            killed = (
                once_set(ts_of, per_tp, tp, shape["a"], shape["b"])
                if shape["past"]
                else eventually_set(ts_of, per_tp, tp, shape["a"], shape["b"])
            )
            out[tp] = facts[tp].get(shape["pred"], set()) - killed
        elif kind == "bare_once":
            per_tp = {j: facts[j].get(shape["pred"], set()) for j in all_tps}
            out[tp] = once_set(ts_of, per_tp, tp, shape["a"], shape["b"])
        else:
            raise SystemExit(f"unsupported shape {kind}")
    return out


OUT = re.compile(r"^(?:@\S+ )?\(time point (\d+)\):\s*(.*)$")
TUP = re.compile(r"\(([^)]*)\)")


def run_timelymon(formula, log, sig, workers, pf):
    args = [
        "./target/release/timelymon", formula, log, "-s", sig,
        "-w", str(workers), "-m", "0",
    ]
    if pf:
        args.append("--prefix-free")
    r = subprocess.run(args, capture_output=True, text=True, timeout=300,
                       cwd="/Users/krq770/CLionProjects/timelymon")
    got = {}
    for line in r.stdout.splitlines():
        m = OUT.match(line)
        if not m:
            continue
        tp = int(m.group(1))
        tuples = set()
        for t in TUP.findall(m.group(2)):
            parts = [p.strip() for p in t.split(",") if p.strip() != ""]
            tuples.add(tuple(parts))
        got[tp] = tuples
    return got, r.returncode


def norm(s):
    """compare as strings (TimelyMon prints ints without quotes)"""
    return {tuple(str(x) for x in t) for t in s}


def compare(name, expected, got):
    tps = set(expected) | set(got)
    bad = []
    for tp in sorted(tps):
        e, g = norm(expected.get(tp, set())), norm(got.get(tp, set()))
        if e != g:
            bad.append((tp, sorted(e - g), sorted(g - e)))
    if bad:
        print(f"  [FAIL] {name}: {len(bad)} mismatching tp(s)")
        for tp, missing, spurious in bad[:3]:
            print(f"     tp {tp}: missing {missing[:4]} spurious {spurious[:4]}")
        return False
    print(f"  [PASS] {name} ({len(tps)} tps)")
    return True


SHAPES = {
    # self-check shapes (VeriMon-verified earlier in the campaign)
    "sum_once_base": dict(
        formula="z <- SUM x0; x1 (ONCE[0,4] A(x0,x1))",
        shape=dict(kind="agg_once", pred="A", neg_pred=None, a=0, b=4, agg="SUM",
                   term_ix=0, group_ixs=[1], ungrouped=False),
    ),
    "cnt_once_base_ungrouped": dict(
        formula="z <- CNT x0 (ONCE[1,5] A(x0,x1))",
        shape=dict(kind="agg_once", pred="A", neg_pred=None, a=1, b=5, agg="CNT",
                   term_ix=0, group_ixs=[], ungrouped=True),
    ),
    "antijoin_once": dict(
        formula="A(x0,x1) AND (NOT (ONCE[0,3] B(x0,x1)))",
        shape=dict(kind="antijoin_temporal", pred="A", neg_pred="B", a=0, b=3, past=True),
    ),
    "antijoin_eventually": dict(
        formula="A(x0,x1) AND (NOT (EVENTUALLY[0,3] B(x0,x1)))",
        shape=dict(kind="antijoin_temporal", pred="A", neg_pred="B", a=0, b=3, past=False),
    ),
    # the DEFERRED composed-aggregation shapes (no cached VeriMon oracle)
    "sum_once_antijoin": dict(
        formula="z <- SUM x0; x1 (ONCE[0,4] (B(x0,x1) AND (NOT C(x0,x1))))",
        shape=dict(kind="agg_once", pred="B", neg_pred="C", a=0, b=4, agg="SUM",
                   term_ix=0, group_ixs=[1], ungrouped=False),
    ),
    "cnt_once_antijoin_ungrouped": dict(
        formula="z <- CNT x0 (ONCE[1,5] (B(x0,x1) AND (NOT C(x0,x1))))",
        shape=dict(kind="agg_once", pred="B", neg_pred="C", a=1, b=5, agg="CNT",
                   term_ix=0, group_ixs=[], ungrouped=True),
    ),
}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--log", required=True)
    ap.add_argument("--sig", required=True)
    ap.add_argument("--shapes", default="all")
    ap.add_argument("--workers", default="1,4")
    args = ap.parse_args()

    ts_of, facts = read_trace(args.log)
    names = list(SHAPES) if args.shapes == "all" else args.shapes.split(",")
    ok = True
    for name in names:
        spec = SHAPES[name]
        expected = evaluate(spec["shape"], ts_of, facts)
        for w in [int(x) for x in args.workers.split(",")]:
            for pf in (False, True):
                got, rc = run_timelymon(spec["formula"], args.log, args.sig, w, pf)
                if rc != 0:
                    print(f"  [ERROR] {name} w{w} pf={pf}: rc={rc}")
                    ok = False
                    continue
                label = f"{name} w{w} {'pf' if pf else 'default'}"
                ok &= compare(label, expected, got)
    print("ALL PASS" if ok else "FAILURES PRESENT")
    sys.exit(0 if ok else 1)


main()
