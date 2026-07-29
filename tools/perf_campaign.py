#!/usr/bin/env python3
"""Large-scale performance campaign for TimelyMon.

Measures wall-clock, user time, and peak RSS (via /usr/bin/time -l) for the
release binary across dataset scales, operator families, join shapes,
aggregations, worker counts, and the real-world Nokia log. Strictly
sequential; run on an idle machine (never concurrently with the test suite,
the differential soak, or another campaign).

Usage: python3 tools/perf_campaign.py [--runs N] [--quick] [--skip GROUP,..]
Groups: dsp, families, joins, agg, workers, large, nokia
Output: verify_reports/perf_campaign_<stamp>.json + .md
"""
import argparse
import json
import re
import statistics
import subprocess
import time
import os

BASE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BIN = os.path.join(BASE, "target/release/timelymon")

NESTED_EVENTUALLY = ("EVENTUALLY [0,7] (EVENTUALLY [0,7] (EVENTUALLY [0,7] "
                     "(EVENTUALLY [0,7] (EVENTUALLY [0,7]  B(x,y)))))")

FAMILY_FORMULAS = [
    ("once_chain", "((ONCE [0,10) A(a,b)) AND B(b,c)) AND (ONCE [0,10) C(c,d))"),
    ("event_chain", "((EVENTUALLY [0,10) A(a,b)) AND B(b,c)) AND (EVENTUALLY [0,10) C(c,d))"),
    ("since_nest", "EXISTS b. (EXISTS a. A(a,b) SINCE [0,20) B(b,c)) SINCE [0,20) C(c,d)"),
    ("until_nest", "EXISTS b. (EXISTS a. A(a,b) UNTIL [0,20) B(b,c)) UNTIL [0,20) C(c,d)"),
    ("negsince", "(NOT (EXISTS a. A(a,b))) SINCE [0,20) B(b,c)"),
    ("neguntil", "(NOT (EXISTS a. A(a,b))) UNTIL [0,20) B(b,c)"),
]

JOIN_FORMULAS = [
    ("triangle", "Triangle", "A(a,b) AND B(b,c) AND C(c,a)"),
    ("star", "Star", "A(a,b) AND B(a,c) AND C(a,d)"),
    ("neg_triangle", "Negated_Triangle", "(A(a,b) AND B(b,c)) AND (NOT C(c,a))"),
]

AGG_FORMULAS = [
    ("agg_plain", "z <- SUM x; y (P(x,y))"),
    ("agg_once", "z <- SUM x; y (ONCE [0,100] P(x,y))"),
]

NOKIA_FORMULAS = [
    ("nokia_select", "data/Nokia/formula_select.mfotl"),
    ("nokia_delete", "data/Nokia/formula_delete.mfotl"),
]


def run_one(name, formula_or_path, log, workers, timeout, sig=None):
    cmd = ["/usr/bin/time", "-l", BIN, formula_or_path, log,
           "-w", str(workers), "-m", "3"]
    if sig:
        cmd.extend(["-s", sig])
    t0 = time.monotonic()
    try:
        p = subprocess.run(cmd, capture_output=True, text=True,
                           timeout=timeout, cwd=BASE)
    except subprocess.TimeoutExpired:
        return {"status": "TIMEOUT", "timeout_s": timeout}
    wall = time.monotonic() - t0
    err = p.stderr
    m_real = re.search(r"([\d.]+) real", err)
    m_user = re.search(r"([\d.]+) user", err)
    m_rss = re.search(r"(\d+)\s+maximum resident set size", err)
    if p.returncode != 0 or not m_real:
        return {"status": "ERROR", "rc": p.returncode, "wall_s": round(wall, 2),
                "stderr_tail": err[-400:]}
    return {"status": "OK",
            "real_s": float(m_real.group(1)),
            "user_s": float(m_user.group(1)) if m_user else None,
            "rss_mb": round(int(m_rss.group(1)) / (1024 * 1024), 1) if m_rss else None}


def bench(rows, group, name, formula, log, workers, runs, timeout, sig=None):
    print(f"  {group}/{name} w{workers} on {os.path.basename(log)} ...", flush=True)
    samples = []
    for _ in range(runs):
        r = run_one(name, formula, log, workers, timeout, sig)
        if r["status"] != "OK":
            print(f"    -> {r['status']}")
            rows.append({"group": group, "name": name, "log": log,
                         "workers": workers, **r})
            return
        samples.append(r)
    med_real = statistics.median(s["real_s"] for s in samples)
    med_rss = statistics.median(s["rss_mb"] for s in samples if s["rss_mb"] is not None)
    print(f"    -> median {med_real:.2f}s  rss {med_rss:.0f}MB  ({runs} runs)")
    rows.append({"group": group, "name": name, "log": log, "workers": workers,
                 "status": "OK", "runs": runs,
                 "median_real_s": round(med_real, 3),
                 "median_rss_mb": round(med_rss, 1),
                 "all_real_s": [s["real_s"] for s in samples]})


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--runs", type=int, default=3)
    ap.add_argument("--quick", action="store_true",
                    help="skip the slow groups (large, nokia) and halve DSP sizes")
    ap.add_argument("--skip", default="", help="comma-separated group names to skip")
    args = ap.parse_args()
    skip = set(filter(None, args.skip.split(",")))
    if args.quick:
        skip |= {"large", "nokia"}

    rows = []
    lin_sig = "data/Linear/sig.sig"

    if "dsp" not in skip:
        print("== group dsp: scaling series (nested EVENTUALLY, w1)")
        sizes = range(100, 1100, 100) if not args.quick else range(100, 1100, 200)
        for k in sizes:
            log = f"data/DSP/{k}K.csv"
            if os.path.exists(os.path.join(BASE, log)):
                bench(rows, "dsp", f"dsp_{k}K", NESTED_EVENTUALLY, log, 1,
                      args.runs, 300, lin_sig)

    if "families" not in skip:
        print("== group families: operator families on Linear (in-order + OOO)")
        for tag, log in [("inorder", "data/Linear/100K100TS.csv"),
                         ("ooo", "data/Linear/100K2md5sd_out_of_order.csv")]:
            for name, f in FAMILY_FORMULAS:
                bench(rows, "families", f"{name}_{tag}", f, log, 1,
                      args.runs, 300, lin_sig)

    if "joins" not in skip:
        print("== group joins: Triangle / Star / Negated_Triangle")
        for name, d, f in JOIN_FORMULAS:
            for tag, fn in [("inorder", "100K100TS.csv"),
                            ("ooo", "100K2md5sd_out_of_order.csv")]:
                bench(rows, "joins", f"{name}_{tag}", f, f"data/{d}/{fn}", 1,
                      args.runs, 300, f"data/{d}/sig.sig")

    if "agg" not in skip:
        print("== group agg: aggregation scaling")
        for k in (250, 500, 1000):
            for name, f in AGG_FORMULAS:
                bench(rows, "agg", f"{name}_{k}", f,
                      f"data/Aggregation/aggreg_{k}.csv", 1, args.runs, 300,
                      "data/Aggregation/aggreg.sig")

    if "workers" not in skip:
        print("== group workers: worker scaling on three shapes")
        for w in (1, 2, 4, 8):
            bench(rows, "workers", f"since_nest_w{w}", FAMILY_FORMULAS[2][1],
                  "data/Linear/100K100TS.csv", w, args.runs, 300, lin_sig)
            bench(rows, "workers", f"triangle_w{w}", JOIN_FORMULAS[0][2],
                  "data/Triangle/100K100TS.csv", w, args.runs, 300,
                  "data/Triangle/sig.sig")
            bench(rows, "workers", f"dsp500K_w{w}", NESTED_EVENTUALLY,
                  "data/DSP/500K.csv", w, args.runs, 300, lin_sig)

    if "large" not in skip:
        print("== group large: 1M-event logs")
        for fn in ("1000K1000TS.txt", "1000K5000TS.txt"):
            for name, f in (FAMILY_FORMULAS[2], FAMILY_FORMULAS[3]):
                for w in (1, 4):
                    bench(rows, "large", f"{name}_{fn.split('.')[0]}_w{w}", f,
                          f"data/Large/{fn}", w, max(2, args.runs - 1), 900,
                          lin_sig)

    if "nokia" not in skip:
        print("== group nokia: real-world ldcc sample (822M)")
        for name, fpath in NOKIA_FORMULAS:
            for w in (1, 4):
                bench(rows, "nokia", f"{name}_w{w}", fpath,
                      "data/Nokia/ldcc_sample.csv", w, 2, 1800)

    stamp = time.strftime("%Y%m%d_%H%M%S")
    os.makedirs(os.path.join(BASE, "verify_reports"), exist_ok=True)
    jpath = os.path.join(BASE, f"verify_reports/perf_campaign_{stamp}.json")
    with open(jpath, "w") as f:
        json.dump(rows, f, indent=1)

    mpath = os.path.join(BASE, f"verify_reports/perf_campaign_{stamp}.md")
    with open(mpath, "w") as f:
        f.write(f"# TimelyMon performance campaign {stamp}\n\n")
        f.write("Median of N runs, /usr/bin/time -l, output mode 3 "
                "(monitoring only), idle machine, strictly sequential.\n")
        for group in ("dsp", "families", "joins", "agg", "workers", "large", "nokia"):
            grows = [r for r in rows if r["group"] == group]
            if not grows:
                continue
            f.write(f"\n## {group}\n\n")
            f.write("| config | workers | log | median real (s) | peak RSS (MB) |\n")
            f.write("|---|---|---|---|---|\n")
            for r in grows:
                if r["status"] == "OK":
                    f.write(f"| {r['name']} | {r['workers']} | "
                            f"{os.path.basename(r['log'])} | "
                            f"{r['median_real_s']} | {r['median_rss_mb']} |\n")
                else:
                    f.write(f"| {r['name']} | {r['workers']} | "
                            f"{os.path.basename(r['log'])} | {r['status']} | - |\n")
    print(f"\nreports: {jpath}\n         {mpath}")
    bad = [r for r in rows if r["status"] not in ("OK",)]
    print(f"configs: {len(rows)} total, {len(bad)} not-OK")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
