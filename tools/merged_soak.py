#!/usr/bin/env python3
"""Phase 3 self-oracle + differential campaign for the merged connectives.

Two lanes over seeded random traces (reusing the differential soak's
generator: ties, jumps, plateaus, multi-key, duplicates):

  A. VeriMon differential: every routable fused shape through
     ./target/release/verify --merged-connectives across all five delivery
     modes with per-tuple stepping. Bounded shapes use the oracle directly;
     ONCE[0,*) uses --unbounded-as auto.
  B. Fused-vs-unfused file-mode self-oracle: timelymon flag on vs off,
     w1 and w4, -S 1 per-event stepping, canonical (tp, tuple)-multiset
     comparison (works where VeriMon cannot follow).

Exit nonzero on any disagreement; artifacts preserved under the output dir.
Strictly sequential (one process at a time).

Usage: python3 tools/merged_soak.py [--traces N] [--runs N] [--seed S]
"""
import argparse
import hashlib
import json
import os
import random
import re
import shutil
import subprocess
import sys
import time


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
sys.path.insert(0, os.path.join(BASE, "tools"))
from differential_soak import gen_trace  # noqa: E402

VERIFY = os.path.join(BASE, "target/release/verify")
MONITOR = os.path.join(BASE, "target/release/timelymon")
SIG = "data/Linear/sig.sig"
MODES = "in-order,reverse,ooo-epoch,ooo-tuple,delay"

# Routable fused shapes (see route_merged_connectives): joins, unions,
# anti-joins over ONCE/EVENTUALLY legs, incl. zero-width [0,0] windows and
# the infinite-past Nokia shape. EVENTUALLY[*,∞) legs are unroutable by
# contract and appear only as NOROUTE canaries in the self-oracle tool.
SHAPES = [
    ("once_join", "B(x0,x1) AND (ONCE [0,7] A(x0,x1))", False),
    ("once_a_join", "B(x0,x1) AND (ONCE [1,5] A(x0,x1))", False),
    ("once_00_join", "B(x0,x1) AND (ONCE [0,0] A(x0,x1))", False),
    ("once_inf_join", "B(x0,x1) AND (ONCE [0,*) A(x0,x1))", True),
    ("event_join", "B(x0,x1) AND (EVENTUALLY [1,7] A(x0,x1))", False),
    ("event_0b_join", "B(x0,x1) AND (EVENTUALLY [0,4] A(x0,x1))", False),
    ("event_00_join", "B(x0,x1) AND (EVENTUALLY [0,0] A(x0,x1))", False),
    ("tt_join", "(ONCE [0,7] A(x0,x1)) AND (EVENTUALLY [1,7] B(x0,x1))", False),
    ("union", "(ONCE [0,7] A(x0,x1)) OR (EVENTUALLY [0,7] B(x0,x1))", False),
    ("anti_once", "B(x0,x1) AND (NOT (ONCE [1,7] A(x0,x1)))", False),
    ("anti_event", "B(x0,x1) AND (NOT (EVENTUALLY [1,7] A(x0,x1)))", False),
    ("anti_event_0b", "B(x0,x1) AND (NOT (EVENTUALLY [0,4] A(x0,x1)))", False),
    ("tt_anti", "(ONCE [0,5] B(x0,x1)) AND (NOT (EVENTUALLY [1,7] A(x0,x1)))", False),
]


def canon(path):
    pairs = []
    for line in open(path):
        m = re.match(r"(?:@(\d+) )?\(time point (\d+)\): (.*)", line.strip())
        if not m:
            continue
        tp = int(m.group(2))
        for tup in re.findall(r"\(([^)]*)\)", m.group(3)):
            pairs.append((tp, tup))
    pairs.sort()
    return hashlib.md5(repr(pairs).encode()).hexdigest(), len(pairs)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--traces", type=int, default=4, help="traces per shape")
    ap.add_argument("--runs", type=int, default=4, help="verify runs per mode")
    ap.add_argument("--seed", type=int, default=20260717)
    ap.add_argument("--timeout", type=int, default=300)
    args = ap.parse_args()

    stamp = time.strftime("%Y%m%d_%H%M%S")
    out = os.path.join(BASE, f"verify_reports/merged_soak_{stamp}")
    tdir = os.path.join(out, "traces")
    fdir = os.path.join(out, "failures")
    os.makedirs(tdir)
    os.makedirs(fdir)

    rng = random.Random(args.seed)
    results = []
    n_runs = 0
    n_cells = 0
    t0 = time.monotonic()

    for name, formula, unbounded in SHAPES:
        for ti in range(args.traces):
            tseed = rng.randint(0, 2**31)
            tpath = os.path.join(tdir, f"{name}_t{ti}.csv")
            desc = gen_trace(random.Random(tseed), tpath)
            vseed = rng.randint(0, 2**31)

            # Lane A: VeriMon differential, fused.
            cmd = [VERIFY, "--formula", formula, "--merged-connectives",
                   "--sig", SIG, "--log", tpath, "--modes", MODES,
                   "--runs", str(args.runs), "--seed", str(vseed),
                   "--worker", "1", "--step-batch", "1", "--keep-going"]
            if unbounded:
                cmd += ["--unbounded-as", "auto"]
            try:
                p = subprocess.run(cmd, capture_output=True, text=True,
                                   timeout=args.timeout, cwd=BASE)
                outp = p.stdout + p.stderr
                status = None
            except subprocess.TimeoutExpired:
                outp, status = "", "TIMEOUT"
            n_pass, n_fail = outp.count("[PASS]"), outp.count("[FAIL]")
            n_panic = outp.count("panicked")
            if status is None:
                status = ("PANIC" if n_panic else "FAIL" if n_fail
                          else "ERROR" if p.returncode not in (0, 1)
                          else "VACUOUS" if oracle_is_vacuous(outp)
                          else "PASS")
            n_runs += n_pass + n_fail

            # Lane B: fused-vs-unfused self-oracle, file mode, w1/w4, -S 1.
            sb_diffs = []
            for w in (1, 4):
                sigs = {}
                for flag, tag in ((True, "on"), (False, "off")):
                    ov = os.path.join(out, f"tmp_{tag}.txt")
                    mc = [MONITOR, formula, tpath, "-s", SIG, "-m", "0",
                          "-o", ov, "-w", str(w), "-S", "1", "-t", "0"]
                    if flag:
                        mc.insert(2, "--merged-connectives")
                    try:
                        r = subprocess.run(mc, capture_output=True, text=True,
                                           timeout=args.timeout, cwd=BASE)
                        sigs[tag] = (canon(ov) if r.returncode == 0
                                     else ("rc%d" % r.returncode, -1))
                    except subprocess.TimeoutExpired:
                        # A hang IS a failure (Bug 8 was found exactly here);
                        # record it as a self-oracle diff and keep the
                        # campaign going instead of crashing the tool.
                        sigs[tag] = ("TIMEOUT", -1)
                n_cells += 1
                if sigs["on"] != sigs["off"]:
                    sb_diffs.append((w, sigs["on"], sigs["off"]))

            row = {"shape": name, "formula": formula, "trace": f"{name}_t{ti}.csv",
                   "trace_desc": desc, "trace_seed": tseed, "verify_seed": vseed,
                   "verify_status": status, "pass": n_pass, "fail": n_fail,
                   "panics": n_panic, "selforacle_diffs": len(sb_diffs)}
            results.append(row)
            bad = status in ("FAIL", "PANIC", "TIMEOUT", "ERROR") or sb_diffs
            marker = ("F" if status == "FAIL" else "P" if status == "PANIC"
                      else "T" if status == "TIMEOUT" else "E" if status == "ERROR"
                      else "d" if sb_diffs else
                      "v" if status == "VACUOUS" else ".")
            print(marker, end="", flush=True)
            if bad:
                print(f"\n  {status}{'+SELFDIFF' if sb_diffs else ''}: "
                      f"{name} t{ti} (trace_seed {tseed}, verify_seed {vseed})")
                shutil.copy(tpath, fdir)
                with open(os.path.join(fdir, f"{name}_t{ti}.log"), "w") as lf:
                    lf.write(" ".join(cmd) + "\n\n" + outp +
                             f"\n\nself-oracle diffs: {sb_diffs}\n")

    for tag in ("on", "off"):
        try:
            os.remove(os.path.join(out, f"tmp_{tag}.txt"))
        except OSError:
            pass
    elapsed = time.monotonic() - t0
    by = {s: sum(1 for r in results if r["verify_status"] == s)
          for s in ("PASS", "VACUOUS", "FAIL", "PANIC", "TIMEOUT", "ERROR")}
    sd = sum(r["selforacle_diffs"] for r in results)
    summary = {"seed": args.seed, "shapes": len(SHAPES),
               "traces_per_shape": args.traces, "invocations": len(results),
               "verify_runs": n_runs, "selforacle_cells": n_cells,
               "selforacle_diffs": sd, "by_status": by,
               "elapsed_s": round(elapsed, 1), "results": results}
    with open(os.path.join(out, "summary.json"), "w") as f:
        json.dump(summary, f, indent=1)
    print(f"\n\nmerged soak: {by}, self-oracle {n_cells} cells / {sd} diffs, "
          f"{n_runs} verify runs in {elapsed:.0f}s")
    print(f"output: {out}")
    return 1 if (by["FAIL"] or by["PANIC"] or by["TIMEOUT"] or by["ERROR"] or sd) else 0


if __name__ == "__main__":
    raise SystemExit(main())
