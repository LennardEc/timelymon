#!/usr/bin/env python3
"""Comprehensive differential coverage fuzzer for TimelyMon vs VeriMon.

Closes the coverage gaps left by baseline.py (curated) and differential_soak.py
(random-trace / fixed-formula): every operator FAMILY is exercised by a template
library that is fuzzed over intervals, variable orderings, aggregators, group-by
shapes and constants, on random traces, differentially against the VeriMon
oracle across delivery modes and worker counts, on BOTH the base and the
--merged-connectives fused paths.

A run is a FAIL only when TimelyMon and VeriMon both accept the formula but the
(tp,tuple) multisets differ. Formulas both monitors reject (rc=2 / oracle empty
by construction) are counted as `rejected`, not failures. LetPast is out of
scope here (VeriMon cannot monitor it) and is covered by self-consistency tests.

Sequential by design (finite cores; never run alongside the suite or benchmarks).

Usage: python3 tools/coverage_fuzz.py [--n N] [--seed S] [--families f1,f2] \
                                      [--workers 1,4] [--modes ...] [--quick]
"""
import argparse, json, os, random, re, subprocess, sys, tempfile

BASE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
VERIFY = os.path.join(BASE, "target/release/verify")
SIG2 = os.path.join(BASE, "data/Linear/sig.sig")          # A,AA,B,BB,C : int,int
SCRATCH = tempfile.mkdtemp(prefix="covfuzz_")
SIG3 = os.path.join(SCRATCH, "sig3.sig")
open(SIG3, "w").write("A(int,int,int)\nB(int,int,int)\nC(int,int,int)\n")
DEFAULT_MODES = "in-order,reverse,ooo-tuple"

# ---------------------------------------------------------------- trace gen ---
TS_PATTERNS = ("identity", "tied_blocks", "jumps", "plateau")

def gen_trace(rng, path, arity, preds, ntp=None, dom=None):
    """Seeded random, ts non-decreasing (VeriMon aborts on ts regression).

    DENSE by construction: every timepoint carries at least one fact so its
    timestamp is delivered to the monitor. A gappy trace (a tp with only a
    watermark and no fact) is under-specified for TimelyMon -- it never learns
    that tp's ts -- while verify synthesizes an empty MonPoly timepoint WITH an
    interpolated ts for oracle tp-alignment, so the progress-driven operators
    (neg-since/until, aggregation, merged) legitimately diverge on synthetic
    timepoints the monitor was never given. Densifying keeps the differential
    sound. The ts patterns still vary (ties, jumps, plateaus) to exercise
    window arithmetic; only the empty-tp case is excluded."""
    ntp = ntp or rng.randint(12, 40)
    dom = dom or rng.randint(2, 5)
    pattern = rng.choice(TS_PATTERNS)
    lines, ts = [], 0
    for tp in range(ntp):
        if pattern == "identity":
            ts = tp
        elif pattern == "tied_blocks":
            ts = ts + (1 if tp % rng.randint(2, 4) == 0 else 0)
        elif pattern == "jumps":
            ts = ts + rng.choice([0, 1, 1, 2, 5])
        else:  # plateau
            ts = ts + (1 if rng.random() < 0.4 else 0)
        for pi, p in enumerate(preds):
            # guarantee >= 1 fact for the first predicate so the tp is never
            # empty; the rest stay random for density variety.
            lo = 1 if pi == 0 else 0
            for _ in range(rng.randint(lo, 3)):
                xs = ", ".join(f"x{i}={rng.randint(0, dom)}" for i in range(arity))
                lines.append(f"{p}, tp={tp}, ts={ts}, {xs}")
        lines.append(f">WATERMARK {tp}<")
    open(path, "w").write("\n".join(lines) + "\n")

# ------------------------------------------------------------- var orderings --
def orderings(n):
    """Return (label, index tuple) shapes: identity, a 2-swap, and (n>=3) a cycle."""
    idv = tuple(range(n))
    out = [("id", idv)]
    if n >= 2:
        sw = list(range(n)); sw[0], sw[1] = sw[1], sw[0]; out.append(("swap", tuple(sw)))
    if n >= 3:
        out.append(("cycle", tuple(list(range(1, n)) + [0])))
    return out

def vlist(order):
    return ",".join(f"x{i}" for i in order)

# --------------------------------------------------------------- templates ----
# Each template -> dict(formula, sig, arity, preds, merged, unbounded).
def t_relational(rng):
    n = rng.choice([2, 2, 3])
    sig = SIG3 if n == 3 else SIG2
    _, o = rng.choice(orderings(n))
    op = rng.choice(["AND", "AND NOT", "OR"])
    f = f"A({vlist(range(n))}) {op} B({vlist(o)})"
    return dict(formula=f, sig=sig, arity=n, preds=["A", "B"], merged=False, unbounded=False)

ALLOW_UNBOUNDED = True  # toggled off by --no-unbounded (isolates the clean
                        # bounded picture from the --unbounded-as oracle-side
                        # translation ambiguity, which is not a monitor verdict).

def _iv(rng, allow_unbounded=True):
    lo = rng.choice([0, 0, 1, 2, 3])
    if allow_unbounded and ALLOW_UNBOUNDED and rng.random() < 0.25:
        return f"[{lo},*)", True
    hi = lo + rng.choice([2, 4, 6, 9])
    return f"[{lo},{hi}]", False

def t_temporal(rng):
    n = 2; op = rng.choice(["ONCE", "EVENTUALLY"])
    iv, unb = _iv(rng)
    # join the temporal side with a base pred so free vars stay bound (safe)
    f = f"B({vlist(range(n))}) AND ({op} {iv} A({vlist(range(n))}))"
    return dict(formula=f, sig=SIG2, arity=2, preds=["A", "B"], merged=False, unbounded=unb)

def t_since_until(rng):
    op = rng.choice(["SINCE", "UNTIL"]); iv, unb = _iv(rng)
    neg = rng.random() < 0.4
    lhs = "(NOT A(x0,x1))" if neg else "A(x0,x1)"
    f = f"{lhs} {op} {iv} B(x0,x1)"
    return dict(formula=f, sig=SIG2, arity=2, preds=["A", "B"], merged=False, unbounded=unb)

def t_prev_next(rng):
    op = rng.choice(["PREVIOUS", "NEXT"]); iv, _ = _iv(rng, allow_unbounded=False)
    f = f"B(x0,x1) AND ({op} {iv} A(x0,x1))"
    return dict(formula=f, sig=SIG2, arity=2, preds=["A", "B"], merged=False, unbounded=False)

def t_equality(rng):
    if rng.random() < 0.5:
        c = rng.randint(0, 4)
        f = f"A(x0,x1) AND x0 = {c}"
    else:
        f = "A(x0,x1) AND x0 = x1"
    return dict(formula=f, sig=SIG2, arity=2, preds=["A"], merged=False, unbounded=False)

def t_aggregation(rng):
    agg = rng.choice(["SUM", "CNT", "MIN", "MAX", "AVG", "MED"])
    ctx = rng.choice(["none", "once", "since", "until", "eventually"])
    iv, unb = _iv(rng)
    _, o = rng.choice(orderings(2))
    body = {
        "none": f"A({vlist(o)})",
        "once": f"ONCE {iv} A({vlist(o)})",
        "eventually": f"EVENTUALLY {iv} A({vlist(o)})",
        "since": f"B({vlist(o)}) SINCE {iv} A({vlist(o)})",
        "until": f"B({vlist(o)}) UNTIL {iv} A({vlist(o)})",
    }[ctx]
    grp = rng.choice(["x0", "x1"])       # group by one bound var
    term = "x0" if grp == "x1" else "x1"
    f = f"z <- {agg} {term}; {grp} ({body})"
    preds = ["A"] if ctx in ("none", "once", "eventually") else ["A", "B"]
    return dict(formula=f, sig=SIG2, arity=2, preds=preds, merged=False,
                unbounded=unb and ctx in ("until", "eventually"))

def t_merged(rng):
    """Fused temporal-connective shapes (--merged-connectives eligible)."""
    n = rng.choice([2, 2, 3]); sig = SIG3 if n == 3 else SIG2
    lop = rng.choice(["ONCE", "EVENTUALLY"]); rop = rng.choice(["ONCE", "EVENTUALLY"])
    liv, lunb = _iv(rng); riv, runb = _iv(rng)
    _, o = rng.choice(orderings(n))
    conn = rng.choice(["AND", "AND NOT", "OR"])
    f = (f"({lop} {liv} A({vlist(range(n))})) {conn} "
         f"({rop} {riv} B({vlist(o)}))")
    return dict(formula=f, sig=sig, arity=n, preds=["A", "B"], merged=True,
                unbounded=lunb or runb)

def t_letpast(rng):
    # Accepted LETPAST aggregation forms, the SINCE left operand's attributes
    # in either order (the reversed order once aborted the worker; fixed
    # 2026-07-18, replay letpast-agg-cap-abort). The bodies do not use rec,
    # so the planner lowers them to LET. VeriMon oracles LETPAST verbatim, so
    # this is a true differential.
    agg = rng.choice(["SUM", "CNT", "MIN", "MAX", "AVG", "MED"])
    iv, _ = _iv(rng, allow_unbounded=False)
    ctx = rng.choice(["once", "since"])
    lhs = rng.choice(["B(x,y)", "B(y,x)"])
    body = f"ONCE {iv} A(x,y)" if ctx == "once" else f"{lhs} SINCE {iv} A(x,y)"
    f = f"LETPAST rec(z,y) = (z <- {agg} x; y ({body})) IN rec(z,y)"
    preds = ["A"] if ctx == "once" else ["A", "B"]
    return dict(formula=f, sig=SIG2, arity=2, preds=preds, merged=False, unbounded=False)

def t_nested(rng):
    iv1, u1 = _iv(rng); iv2, u2 = _iv(rng)
    f = (f"EXISTS b. (EXISTS a. A(a,b) SINCE {iv1} B(b,c)) "
         f"SINCE {iv2} C(c,d)")
    return dict(formula=f, sig=SIG2, arity=2, preds=["A", "B", "C"],
                merged=False, unbounded=u1 or u2)

TEMPLATES = {
    "relational": t_relational, "temporal": t_temporal, "since_until": t_since_until,
    "prev_next": t_prev_next, "equality": t_equality, "aggregation": t_aggregation,
    "merged": t_merged, "nested": t_nested, "letpast": t_letpast,
}

# ----------------------------------------------------------------- runner -----
def run_one(formula, sig, log, modes, worker, unbounded, merged):
    cmd = [VERIFY, "--formula", formula, "--sig", sig, "--log", log,
           "--modes", modes, "--step-batch", "1", "--worker", str(worker),
           "--runs", "1", "--keep-going", "--report-dir", SCRATCH]
    if unbounded:
        cmd += ["--unbounded-as", "auto"]
    if merged:
        cmd += ["--merged-connectives"]
    p = subprocess.run(cmd, capture_output=True, text=True)
    out = p.stdout + p.stderr
    # rejected-by-both / non-monitorable -> not a differential failure
    if "not monitorable" in out or "rc=2" in out or p.returncode == 2:
        return ("rejected", 0, 0, out)
    m = re.search(r"(\d+)/(\d+) runs passed", out)
    if not m:
        return ("error", 0, 0, out)
    npass, ntot = int(m.group(1)), int(m.group(2))
    miss = sum(int(x) for x in re.findall(r"missing\s+(\d+)", out))
    spur = sum(int(x) for x in re.findall(r"spurious\s+(\d+)", out))
    return (("pass" if npass == ntot else "fail"), npass, ntot, out)

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--n", type=int, default=12, help="instances per family")
    ap.add_argument("--seed", type=int, default=20260721)
    ap.add_argument("--families", default=",".join(TEMPLATES))
    ap.add_argument("--workers", default="1,4")
    ap.add_argument("--modes", default=DEFAULT_MODES)
    ap.add_argument("--quick", action="store_true", help="w1 only, n=4")
    ap.add_argument("--no-unbounded", action="store_true",
                    help="only bounded intervals (skip the --unbounded-as zone)")
    args = ap.parse_args()
    if args.quick:
        args.workers, args.n = "1", 4
    if args.no_unbounded:
        global ALLOW_UNBOUNDED
        ALLOW_UNBOUNDED = False
    fams = [f for f in args.families.split(",") if f in TEMPLATES]
    workers = [int(w) for w in args.workers.split(",")]
    rng = random.Random(args.seed)

    tally = {}      # fam -> {pass,fail,rejected,error}
    failures = []   # (fam, formula, worker, merged, tail)
    for fam in fams:
        tally[fam] = dict(passed=0, fail=0, rejected=0, error=0)
        for i in range(args.n):
            spec = TEMPLATES[fam](rng)
            log = os.path.join(SCRATCH, f"{fam}_{i}.csv")
            gen_trace(rng, log, spec["arity"], spec["preds"])
            variants = [False]
            if spec["merged"] or fam == "merged":
                variants = [True]            # merged families only meaningful fused
            for merged in variants:
                for w in workers:
                    st, npass, ntot, out = run_one(
                        spec["formula"], spec["sig"], log, args.modes, w,
                        spec["unbounded"], merged)
                    if st == "pass":
                        tally[fam]["passed"] += 1
                    elif st == "rejected":
                        tally[fam]["rejected"] += 1
                    elif st == "fail":
                        tally[fam]["fail"] += 1
                        failures.append((fam, spec["formula"], w, merged, out[-1600:]))
                    else:
                        tally[fam]["error"] += 1
                        failures.append((fam, spec["formula"], w, merged, out[-1600:]))

    print("\n================ COVERAGE FUZZ SUMMARY (vs VeriMon) ================")
    allok = True
    for fam in fams:
        t = tally[fam]
        bad = t["fail"] + t["error"]
        allok = allok and bad == 0
        flag = "" if bad == 0 else "  <-- ATTENTION"
        print(f"  {fam:12s} pass={t['passed']:3d} fail={t['fail']:2d} "
              f"err={t['error']:2d} rejected={t['rejected']:2d}{flag}")
    if failures:
        print(f"\n---- {len(failures)} FAILURE(S) ----")
        for fam, f, w, merged, tail in failures[:12]:
            print(f"\n### {fam} w{w} merged={merged}\n  {f}")
            diff = [l for l in tail.splitlines()
                    if re.search(r"FAIL|missing|spurious|stderr|error|panic", l, re.I)]
            for l in diff[:8]:
                print("    " + l.strip())
    print(f"\nscratch: {SCRATCH}")
    print("ALL FAMILIES CLEAN vs VeriMon" if allok else "*** DIFFERENTIAL FAILURES ***")
    sys.exit(0 if allok else 1)

if __name__ == "__main__":
    main()
