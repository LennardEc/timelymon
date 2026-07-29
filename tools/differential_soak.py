#!/usr/bin/env python3
"""Randomized differential soak for TimelyMon vs the VeriMon oracle.

Generates seeded random traces (timestamp ties, jumps, plateaus, gaps,
multiple keys, duplicate facts) and sweeps a formula pool covering every
operator family across all five delivery modes with per-tuple stepping
(--step-batch 1, without which OOO incomplete-knowledge states never arise
on small traces). Every disagreement is preserved with a ready-to-replay
command line. Strictly sequential — one verify invocation at a time.

Usage: python3 tools/differential_soak.py [--traces N] [--runs N] [--seed S]
Output: verify_reports/soak_<stamp>/ (summary.json, failures/, traces/)
"""
import argparse
import json
import os
import random
import shutil
import subprocess
import time
import re


# The oracle summary line is "oracle:   <N> timepoints, <M> tuples". Vacuity is
# M == 0, NOT N == 0: a failed verdict-line parse leaves the tp key bound to an
# empty list, so counting timepoints reports a fully degraded oracle as healthy
# (that is exactly how the float-blind parser hid a 100% oracle loss). The older
# "N timepoints with verdicts" wording is still accepted so this keeps working
# against an older verify binary.
_ORACLE_TUPLES = re.compile(r"oracle:\s+(\d+) timepoints, (\d+) tuples")
_ORACLE_LEGACY = re.compile(r"oracle:\s+(\d+) timepoints with verdicts")


def oracle_is_vacuous(out: str) -> bool:
    m = _ORACLE_TUPLES.search(out)
    if m:
        return int(m.group(2)) == 0
    m = _ORACLE_LEGACY.search(out)
    if m:
        return int(m.group(1)) == 0
    return False

BASE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
VERIFY = os.path.join(BASE, "target/release/verify")
SIG = "data/Linear/sig.sig"
MODES = "in-order,reverse,ooo-epoch,ooo-tuple,delay"

# (name, formula) — over A/B/C int-pair predicates.
FORMULAS = []
for l, u in [(0, "4"), (0, "7"), (1, "7"), (2, "7"), (0, "*"), (2, "*")]:
    iv = f"[{l},{u}]" if u != "*" else f"[{l},*)"
    FORMULAS += [
        (f"since_{l}_{u}", f"A(x0,x1) SINCE {iv} B(x0,x1)"),
        (f"until_{l}_{u}", f"A(x0,x1) UNTIL {iv} B(x0,x1)"),
        (f"negsince_{l}_{u}", f"(NOT A(x0,x1)) SINCE {iv} B(x0,x1)"),
        (f"neguntil_{l}_{u}", f"(NOT A(x0,x1)) UNTIL {iv} B(x0,x1)"),
    ]
FORMULAS += [
    ("once_join", "B(x0,x1) AND (ONCE [1,7] A(x0,x1))"),
    ("event_join", "B(x0,x1) AND (EVENTUALLY [1,7] A(x0,x1))"),
    ("join", "A(a,b) AND B(b,c)"),
    ("antijoin", "A(x0,x1) AND (NOT B(x0,x1))"),
    ("exists_nest",
     "EXISTS b. (EXISTS a. A(a,b) SINCE [0,9] B(b,c)) SINCE [0,9] C(c,d)"),
    ("agg_once", "z <- SUM x; y (ONCE [2,6] A(x,y))"),
    ("agg_since", "z <- SUM x; y (B(x,y) SINCE [2,6] A(x,y))"),
    ("agg_until", "z <- SUM x; y (B(x,y) UNTIL [2,6] A(x,y))"),
]

TS_PATTERNS = ("identity", "tied_blocks", "jumps", "plateau", "random")


def gen_trace(rng, path):
    """Seeded random trace; returns a human description."""
    n_tps = rng.randint(30, 110)
    pattern = rng.choice(TS_PATTERNS)
    keys = [(7, 8)] + [(rng.randint(1, 5), rng.randint(1, 5))
                       for _ in range(rng.randint(0, 2))]
    dens_a = rng.uniform(0.4, 0.85)
    dens_b = rng.uniform(0.1, 0.45)
    dup = rng.random() < 0.3
    ts = 0
    lines = []
    for tp in range(n_tps):
        if pattern == "identity":
            ts = tp
        elif pattern == "tied_blocks":
            # max(): keep ts non-decreasing so the trace is a valid MFOTL
            # trace (VeriMon aborts on the first ts regression, truncating
            # the oracle). The per-tp divisor draw is kept so the RNG stream,
            # and therefore every other pattern's trace for a given seed,
            # is byte-identical to earlier runs.
            ts = max(ts, tp // rng.choice((2, 3)))
        elif pattern == "jumps":
            if tp:
                ts += rng.choice((0, 1, 1, 5, 12))
        elif pattern == "plateau":
            ts = min(tp, n_tps // 3) if tp < 2 * n_tps // 3 else ts + 1
        else:
            if tp:
                ts += rng.choice((0, 0, 1, 1, 2, 4))
        for (ka, kb) in keys:
            if rng.random() < dens_a:
                lines.append(f"A, tp={tp}, ts={ts}, x0={ka}, x1={kb}")
                if dup and rng.random() < 0.15:
                    lines.append(f"A, tp={tp}, ts={ts}, x0={ka}, x1={kb}")
            if rng.random() < dens_b:
                lines.append(f"B, tp={tp}, ts={ts}, x0={ka}, x1={kb}")
        lines.append(f"C, tp={tp}, ts={ts}, x0=0, x1=0")
        lines.append(f">WATERMARK {tp}<")
    with open(path, "w") as f:
        f.write("\n".join(lines) + "\n")
    return f"{n_tps}tps/{pattern}/{len(keys)}keys/a{dens_a:.2f}/b{dens_b:.2f}"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--traces", type=int, default=4, help="traces per formula")
    ap.add_argument("--runs", type=int, default=4, help="verify runs per mode")
    ap.add_argument("--seed", type=int, default=20260716)
    ap.add_argument("--timeout", type=int, default=240)
    args = ap.parse_args()

    stamp = time.strftime("%Y%m%d_%H%M%S")
    out = os.path.join(BASE, f"verify_reports/soak_{stamp}")
    tdir = os.path.join(out, "traces")
    fdir = os.path.join(out, "failures")
    os.makedirs(tdir)
    os.makedirs(fdir)

    rng = random.Random(args.seed)
    results = []
    n_runs_total = 0
    t0 = time.monotonic()

    for fname, formula in FORMULAS:
        for ti in range(args.traces):
            trace_seed = rng.randint(0, 2**31)
            trng = random.Random(trace_seed)
            tpath = os.path.join(tdir, f"{fname}_t{ti}.csv")
            desc = gen_trace(trng, tpath)
            vseed = rng.randint(0, 2**31)
            cmd = [VERIFY, "--formula", formula, "--sig", SIG, "--log", tpath,
                   "--modes", MODES, "--runs", str(args.runs),
                   "--seed", str(vseed), "--worker", "1", "--step-batch", "1",
                   "--keep-going"]
            if "*" in formula:
                cmd += ["--unbounded-as", "auto"]
            try:
                p = subprocess.run(cmd, capture_output=True, text=True,
                                   timeout=args.timeout, cwd=BASE)
                outp = p.stdout + p.stderr
                status = "TIMEOUT" if False else None
            except subprocess.TimeoutExpired as e:
                outp = ((e.stdout or b"").decode(errors="replace")
                        if isinstance(e.stdout, bytes) else (e.stdout or ""))
                status = "TIMEOUT"
            n_pass = outp.count("[PASS]")
            n_fail = outp.count("[FAIL]")
            n_panic = outp.count("panicked")
            vacuous = oracle_is_vacuous(outp)
            if status != "TIMEOUT":
                if n_panic:
                    status = "PANIC"
                elif n_fail:
                    status = "FAIL"
                elif p.returncode not in (0, 1):
                    # verify die()d (exit 2), e.g. invalid trace or oracle
                    # generation failure: surface it, never count it as PASS
                    status = "ERROR"
                elif vacuous:
                    status = "VACUOUS"
                else:
                    status = "PASS"
            n_runs_total += n_pass + n_fail
            row = {"formula_name": fname, "formula": formula,
                   "trace": os.path.basename(tpath), "trace_desc": desc,
                   "trace_seed": trace_seed, "verify_seed": vseed,
                   "status": status, "pass": n_pass, "fail": n_fail,
                   "panics": n_panic}
            results.append(row)
            marker = {"PASS": ".", "VACUOUS": "v", "FAIL": "F",
                      "PANIC": "P", "TIMEOUT": "T", "ERROR": "E"}[status]
            print(f"{marker}", end="", flush=True)
            if status in ("FAIL", "PANIC", "TIMEOUT", "ERROR"):
                print(f"\n  {status}: {fname} trace {ti} "
                      f"(trace_seed {trace_seed}, verify_seed {vseed})")
                shutil.copy(tpath, fdir)
                with open(os.path.join(fdir, f"{fname}_t{ti}.log"), "w") as lf:
                    lf.write(" ".join(cmd) + "\n\n" + outp)

    elapsed = time.monotonic() - t0
    summary = {
        "seed": args.seed, "formulas": len(FORMULAS),
        "traces_per_formula": args.traces,
        "invocations": len(results), "verify_runs": n_runs_total,
        "elapsed_s": round(elapsed, 1),
        "by_status": {s: sum(1 for r in results if r["status"] == s)
                      for s in ("PASS", "VACUOUS", "FAIL", "PANIC", "TIMEOUT",
                                "ERROR")},
        "results": results,
    }
    with open(os.path.join(out, "summary.json"), "w") as f:
        json.dump(summary, f, indent=1)
    print(f"\n\nsoak: {summary['by_status']} over {len(results)} invocations "
          f"({n_runs_total} verify runs) in {elapsed:.0f}s")
    print(f"output: {out}")
    return 1 if (summary["by_status"]["FAIL"] or summary["by_status"]["PANIC"]
                 or summary["by_status"]["TIMEOUT"]
                 or summary["by_status"]["ERROR"]) else 0


if __name__ == "__main__":
    raise SystemExit(main())
