#!/usr/bin/env python3
"""Phase 5: fused-vs-unfused performance A/B for the merged connectives.

Headline: the Nokia select shape (A2) — 'select AND ONCE[0,*) insert' — whose
unfused plan is quadratic (once_infinite sweeps 5.2M keys per tp; ~4-8h full
file). Measures a prefix ladder fused vs unfused, the full file fused-only,
worker scaling of the fused plan, plus neutral-guard configs on Linear data
where fusion should be roughly a wash. Both sides run with the SAME -S so the
comparison isolates fusion from progress-tracking granularity (A1).

Verdict integrity: one canonical-multiset identity check per data family
(Phase 3 covered the int-pair traces broadly; this adds the Nokia named-column
data). Strictly sequential; idle machine.

Usage: python3 tools/merged_perf_ab.py [--runs N] [--skip-full]
Output: verify_reports/merged_perf_ab_<stamp>.{json,md}
"""
import argparse
import hashlib
import json
import os
import re
import statistics
import subprocess
import time

BASE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BIN = os.path.join(BASE, "target/release/timelymon")
NOKIA_LOG = "data/Nokia/ldcc_sample.csv"
NOKIA_FORMULA = "data/Nokia/formula_select.mfotl"
LIN_SIG = "data/Linear/sig.sig"


def run_one(formula, log, fused, workers, timeout, step="100000", sig=None,
            out_file=None):
    cmd = ["/usr/bin/time", "-l", BIN, formula, log, "-w", str(workers),
           "-S", step]
    cmd += ["-m", "0", "-o", out_file] if out_file else ["-m", "3"]
    if sig:
        cmd += ["-s", sig]
    if fused:
        cmd.append("--merged-connectives")
    t0 = time.monotonic()
    try:
        p = subprocess.run(cmd, capture_output=True, text=True,
                           timeout=timeout, cwd=BASE)
    except subprocess.TimeoutExpired:
        return {"status": "TIMEOUT", "limit_s": timeout}
    if p.returncode != 0:
        return {"status": "ERROR", "rc": p.returncode,
                "stderr_tail": p.stderr[-300:]}
    m_real = re.search(r"([\d.]+) real", p.stderr)
    m_rss = re.search(r"(\d+)\s+maximum resident set size", p.stderr)
    return {"status": "OK",
            "real_s": float(m_real.group(1)) if m_real else round(time.monotonic() - t0, 2),
            "rss_mb": round(int(m_rss.group(1)) / 2**20, 1) if m_rss else None}


def bench(rows, group, name, formula, log, fused, workers, runs, timeout,
          sig=None):
    tag = "fused" if fused else "unfused"
    print(f"  {group}/{name} [{tag}] w{workers} ...", flush=True)
    samples = []
    for _ in range(runs):
        r = run_one(formula, log, fused, workers, timeout, sig=sig)
        if r["status"] != "OK":
            print(f"    -> {r['status']}")
            rows.append({"group": group, "name": name, "fused": fused,
                         "workers": workers, "log": log, **r})
            return None
        samples.append(r)
    med = statistics.median(s["real_s"] for s in samples)
    rss = statistics.median(s["rss_mb"] for s in samples if s["rss_mb"])
    print(f"    -> median {med:.2f}s rss {rss:.0f}MB ({runs} runs)")
    rows.append({"group": group, "name": name, "fused": fused,
                 "workers": workers, "log": log, "status": "OK", "runs": runs,
                 "median_real_s": round(med, 3), "median_rss_mb": round(rss, 1),
                 "all_real_s": [s["real_s"] for s in samples]})
    return med


def canon(path):
    pairs = []
    if not os.path.exists(path):
        return ("empty", 0)
    for line in open(path):
        m = re.match(r"(?:@(\d+) )?\(time point (\d+)\): (.*)", line.strip())
        if not m:
            continue
        for tup in re.findall(r"\(([^)]*)\)", m.group(3)):
            pairs.append((int(m.group(2)), tup))
    pairs.sort()
    return hashlib.md5(repr(pairs).encode()).hexdigest(), len(pairs)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--runs", type=int, default=3)
    ap.add_argument("--skip-full", action="store_true")
    args = ap.parse_args()

    stamp = time.strftime("%Y%m%d_%H%M%S")
    tmp = os.path.join(BASE, f"verify_reports/merged_ab_tmp_{stamp}")
    os.makedirs(tmp, exist_ok=True)
    rows = []
    notes = []

    # ---- verdict identity on the Nokia data family ----
    # formula_select joins on `data`, but every select carries d=[unknown]
    # and no insert ever does: that formula is verdict-free on the WHOLE
    # file, so it cannot serve as an identity gate. Gate on a db-keyed
    # variant instead (same routed shape: And(atom, ONCE[0,*)(...))), over
    # a slice of ALL select lines + the first 300K insert lines, original
    # order preserved -- verdict-bearing and fast on both sides.
    slice_path = os.path.join(tmp, "nokia_identity_slice.csv")
    subprocess.run(
        "awk '/^select/ {print; next} /^insert/ {if (n++ < 300000) print; next}"
        " {print}' " + NOKIA_LOG + " > " + slice_path,
        shell=True, cwd=BASE, check=True)
    db_formula = os.path.join(tmp, "formula_select_db.mfotl")
    with open(db_formula, "w") as f:
        f.write("EXISTS u1,p1,d1. (select(u1,db,p1,d1) AND "
                "(ONCE[0,*) EXISTS u2,p2,d2. insert(u2,db,p2,d2)))\n")
    ident = True
    tuples = 0
    for w in (1, 4):
        sigs = {}
        for fused, tag in ((False, "off"), (True, "on")):
            ov = os.path.join(tmp, f"verdicts_{tag}.txt")
            if os.path.exists(ov):
                os.remove(ov)
            r = run_one(db_formula, slice_path, fused, w, 900, out_file=ov)
            sigs[tag] = canon(ov) if r["status"] == "OK" else (f"{r['status']}", -1)
        ident = ident and sigs["on"] == sigs["off"]
        tuples = sigs["on"][1]
        notes.append(f"Nokia verdict identity (db-join, slice, w{w}): "
                     f"{'IDENTICAL' if sigs['on'] == sigs['off'] else 'DIFFERS -- BLOCK'} "
                     f"({tuples} tuples)")
        print(notes[-1])
    if not ident:
        print("verdict mismatch on Nokia data; aborting perf run")
        return 1
    if tuples == 0:
        notes.append("identity check VACUOUS; relying on Phase 3 coverage")

    # ---- Nokia select prefix ladder ----
    print("== nokia_ladder: select AND ONCE[0,*) insert, w1, -S 100000")
    for k in (100_000, 250_000, 500_000, 1_000_000, 2_000_000, 4_000_000):
        pf = os.path.join(tmp, f"nokia_{k}.csv")
        if not os.path.exists(pf):
            subprocess.run(f"head -{k} {NOKIA_LOG} > {pf}", shell=True,
                           cwd=BASE, check=True)
        runs = args.runs if k <= 1_000_000 else 2
        bench(rows, "nokia_ladder", f"{k // 1000}K", NOKIA_FORMULA, pf, True,
              1, runs, 900)
        med = bench(rows, "nokia_ladder", f"{k // 1000}K", NOKIA_FORMULA, pf,
                    False, 1, runs, 900)
        if med is None:
            notes.append(f"unfused ladder stops at {k // 1000}K (timeout); "
                         "larger unfused points skipped")
            break

    # ---- Nokia full file, fused only (unfused known ~4-8h) ----
    if not args.skip_full:
        print("== nokia_full: 822MB / 10.42M lines, fused only")
        for w in (1, 4):
            bench(rows, "nokia_full", "full", NOKIA_FORMULA, NOKIA_LOG, True,
                  w, 2, 1800)

    # ---- Linear guards: fusion should be roughly neutral here ----
    print("== linear_guards (fused must be within noise of unfused)")
    guards = [
        ("once_inf_join", "B(x0,x1) AND (ONCE [0,*) A(x0,x1))"),
        ("once_bounded_join", "B(x0,x1) AND (ONCE [0,10] A(x0,x1))"),
        ("anti_event", "B(x0,x1) AND (NOT (EVENTUALLY [1,7] A(x0,x1)))"),
    ]
    for name, f in guards:
        for log in ("data/Linear/100K100TS.csv",
                    "data/Linear/100K2md5sd_out_of_order.csv"):
            tag = "ooo" if "out_of_order" in log else "inorder"
            for fused in (True, False):
                bench(rows, "linear_guards", f"{name}_{tag}", f, log, fused,
                      1, args.runs, 300, sig=LIN_SIG)

    # ---- report ----
    jpath = os.path.join(BASE, f"verify_reports/merged_perf_ab_{stamp}.json")
    with open(jpath, "w") as fjson:
        json.dump({"rows": rows, "notes": notes}, fjson, indent=1)
    mpath = os.path.join(BASE, f"verify_reports/merged_perf_ab_{stamp}.md")
    with open(mpath, "w") as f:
        f.write(f"# Merged connectives: fused vs unfused A/B ({stamp})\n\n")
        for n in notes:
            f.write(f"- {n}\n")
        f.write("\n| group | config | side | workers | median real (s) "
                "| peak RSS (MB) |\n|---|---|---|---|---|---|\n")
        for r in rows:
            side = "fused" if r["fused"] else "unfused"
            if r["status"] == "OK":
                f.write(f"| {r['group']} | {r['name']} | {side} | "
                        f"{r['workers']} | {r['median_real_s']} | "
                        f"{r['median_rss_mb']} |\n")
            else:
                f.write(f"| {r['group']} | {r['name']} | {side} | "
                        f"{r['workers']} | {r['status']} | - |\n")
        f.write("\n## Speedups (same config, unfused/fused)\n\n")
        ok = [r for r in rows if r["status"] == "OK"]
        for r in ok:
            if r["fused"]:
                twin = [u for u in ok if not u["fused"]
                        and (u["group"], u["name"], u["workers"]) ==
                        (r["group"], r["name"], r["workers"])]
                if twin:
                    sp = twin[0]["median_real_s"] / r["median_real_s"]
                    f.write(f"- {r['group']}/{r['name']} w{r['workers']}: "
                            f"{sp:.2f}x\n")
    shutil.rmtree(tmp)
    print(f"\nreports: {jpath}\n         {mpath}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
