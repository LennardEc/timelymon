#!/usr/bin/env python3
"""First baseline capture: differential correctness + perf for every operator
family touched by the 2026-07 passes, driven through ./target/release/verify.

Correctness rows run the full input-mode matrix (in-order, reverse, ooo-epoch,
ooo-tuple, synthesized delay) x N seeded runs against a VeriMon oracle.
Perf rows run --perf-only (no oracle; covers unbounded-future formulas VeriMon
cannot monitor). Everything is sequential — never run concurrently with
benchmarks or the test suite.

Usage: python3 baseline.py [--runs N] [--seed S] [--workers W]
"""
import argparse
import json
import re
import subprocess
import sys

VERIFY = "./target/release/verify"
SIG = "data/Linear/sig.sig"
LOG = "data/Linear/100K100TS.csv"
COV = "data/Coverage/coverage.csv"

# (id, touched code, formula, correctness?)  — all over A/B/C int-pair preds
CASES = [
    ("once_0b",    "past_once 0_b + chunked obs_seq",
     "((ONCE [0,10) A(a,b)) AND B(b,c)) AND (ONCE [0,10) C(c,d))", True),
    ("once_ab",    "past_once a_b (range_generic binsearch, once merge generics)",
     "((ONCE [3,10) A(a,b)) AND B(b,c)) AND (ONCE [3,10) C(c,d))", True),
    ("once_0inf",  "past_once 0_inf",
     "((ONCE [0,*) A(a,b)) AND B(b,c)) AND (ONCE [0,*) C(c,d))", True),
    ("once_ainf",  "past_once a_inf",
     "((ONCE [5,*) A(a,b)) AND B(b,c)) AND (ONCE [5,*) C(c,d))", True),
    ("event_0b",   "future_eventually 0_b (merge-loop .rev fix)",
     "((EVENTUALLY [0,10) A(a,b)) AND B(b,c)) AND (EVENTUALLY [0,10) C(c,d))", True),
    ("event_ab",   "future_eventually a_b (seed-loop rewrite, range_generic)",
     "((EVENTUALLY [3,10) A(a,b)) AND B(b,c)) AND (EVENTUALLY [3,10) C(c,d))", True),
    ("since_0b",   "past_since 0_b (lattice, stats bracket, chunked callers)",
     "EXISTS b. (EXISTS a. A(a,b) SINCE [0,20) B(b,c)) SINCE [0,20) C(c,d)", True),
    ("since_ab",   "past_since a_b (skeleton consolidation, relevant_* scans)",
     "EXISTS b. (EXISTS a. A(a,b) SINCE [3,20) B(b,c)) SINCE [3,20) C(c,d)", True),
    ("since_ainf", "past_since a_inf (parked-interval asymmetry)",
     "EXISTS b. (EXISTS a. A(a,b) SINCE [5,*) B(b,c)) SINCE [5,*) C(c,d)", True),
    ("until_0b",   "future_until 0_b (tp min clamp, merge loops, binsearch)",
     "EXISTS b. (EXISTS a. A(a,b) UNTIL [0,20) B(b,c)) UNTIL [0,20) C(c,d)", True),
    ("until_ab",   "future_until a_b (lower_op improve-only, insert_beta API)",
     "EXISTS b. (EXISTS a. A(a,b) UNTIL [3,20) B(b,c)) UNTIL [3,20) C(c,d)", True),
    ("negsince_0b", "past_neg_since 0_b (stats bracket, compute_beta consolidation)",
     "(NOT (EXISTS a. A(a,b))) SINCE [0,20) B(b,c)", True),
    ("negsince_ab", "past_neg_since a_b (seq:tp unification, continue->break)",
     "(NOT (EXISTS a. A(a,b))) SINCE [3,20) B(b,c)", True),
    ("neguntil_0b", "future_neg_until 0_b (update_loop_neg .rev fix)",
     "(NOT (EXISTS a. A(a,b))) UNTIL [0,20) B(b,c)", True),
    ("neguntil_ab", "future_neg_until a_b (seq:tp, insert_beta_neg_a)",
     "(NOT (EXISTS a. A(a,b))) UNTIL [3,20) B(b,c)", True),
    # Unbounded future: sound on a finite trace via --unbounded-as auto
    # (oracle-side [a,*) -> [a,B) with B exceeding the trace's ts span)
    ("until_ainf",  "future_until a_inf (gap release, until watermark)",
     "EXISTS b. (EXISTS a. A(a,b) UNTIL [2,*) B(b,c)) UNTIL [2,*) C(c,d)", True),
    ("event_ainf",  "future_eventually a_inf",
     "((EVENTUALLY [2,*) A(a,b)) AND B(b,c)) AND (EVENTUALLY [2,*) C(c,d))", True),
    # Regression traces (data/Regression/): beta on an alpha gap merged
    # adjacently into the predecessor run must keep its seq (2026-07-15
    # insert_handle_* fix) — pre-fix tp5 AND tp6 verdicts were lost forever.
    ("reg_since_gapmerge_0b", "insert_handle_* seq fold (beta-on-alpha-gap merge)",
     "A(x0,x1) SINCE [0,7] B(x0,x1)", True),
    ("reg_since_gapmerge_0inf", "insert_handle_* seq fold, 0_inf twin",
     "A(x0,x1) SINCE [0,*) B(x0,x1)", True),
    # Aggregation-over-temporal fusions (OnceAgg/SinceAgg plan nodes) on the
    # purpose-built hand-checkable trace. Per-tuple stepping (EXTRA_ARGS) is
    # essential: with default batching the whole 24-fact trace is fed before
    # the first step and the incomplete-knowledge OOO states never arise.
    ("once_agg_ab", "once_agg a>0 selector (once_relevant_range_a_b_special, T11 3rd copy)",
     "z <- SUM x; y (ONCE [2,6] A(x,y))", True),
    ("since_agg_ab", "since_agg tail flush (NotificatorWithMemory registration)",
     "z <- SUM x; y (B(x,y) SINCE [2,6] A(x,y))", True),
    # Wave 3 / PO-3 coverage. Both SUM rows above take the agg agenda's
    # FILTERED-FULL arm (reorder_safe is false for Sum/Avg, because float
    # accumulation is order-dependent), so without a commuting-aggregator row
    # the HOT indexed arm would have zero end-to-end coverage. CNT and MIN are
    # exactly the aggregators reorder_safe admits.
    ("once_agg_cnt", "once_agg agenda hot arm (commuting aggregator, reorder_safe)",
     "z <- CNT x; y (ONCE [2,6] A(x,y))", True),
    ("since_agg_min", "since_agg agenda hot arm (commuting aggregator, reorder_safe)",
     "z <- MIN x; y (B(x,y) SINCE [2,6] A(x,y))", True),
    # The alpha-fold column bug: term_index is computed against rhs_attrs but
    # was applied to the LHS tuple, so a formula whose attribute lists DIFFER
    # aggregated the wrong column (or panicked when the LHS tuple was shorter).
    # Every other fixture has lhs_attrs == rhs_attrs, which hid it.
    ("since_agg_perm_lhs", "since_agg alpha fold reads tup not tuple (lhs_attrs != rhs_attrs)",
     "z <- SUM x; y (B(y,x) SINCE [2,6] A(x,y))", True),
    # Grouped START==0 aggregation: the summary/off_set gate in since_agg is
    # `get_start()==0 && group_by.is_empty()`, so a GROUPED [0,b] agg takes the
    # off_set=1 branch. No prior fixture exercised this (all agg rows are
    # [2,6]); verified oracle-correct. (since_agg_let_past gates on get_start
    # alone and diverges here — filed for the LETPAST work, see OpenBugs.)
    ("since_agg_0b_grouped", "since_agg grouped start==0 off_set gate",
     "z <- CNT x; y (B(x,y) SINCE [0,6] A(x,y))", True),
    # Multi-worker routing: the group-by variable x is NOT free in the LHS, so
    # distribute_agg cannot project it on that side. It used to hash a
    # truncated (empty) key, pinning every alpha to one worker while betas
    # spread by group value -- they never met and the operator emitted nothing
    # at peers > 1, silently. baseline runs --workers 6, so this row is the
    # guard. (Single-worker testing cannot see this class of bug.)
    ("since_agg_short_lhs", "distribute_agg broadcasts a side that cannot project the group key",
     "z <- SUM y; x ((EXISTS w. B(w,y)) SINCE [2,6] A(x,y))", True),
    # Prev/Next/Equality: previously covered only by the on-demand fuzzer;
    # pinned here as permanent VeriMon differentials. prev_tstie exercises the
    # ts-tie path fixed 2026-07-21 (verify feeder ts warm-up); its trace has
    # tied timestamps by construction.
    ("prev_tstie", "PREVIOUS across ts-ties (verify ts warm-up fix)",
     "B(x0,x1) AND (PREVIOUS [0,3] A(x0,x1))", True),
    ("next_join", "NEXT operator",
     "B(x0,x1) AND (NEXT [0,3] A(x0,x1))", True),
    ("equality_const", "equality filter x = const",
     "A(x0,x1) AND x0 = 2", True),
    ("equality_var", "equality x = y over two bound vars",
     "A(x0,x1) AND x0 = x1", True),
]

MODES = "in-order,reverse,ooo-epoch,ooo-tuple,delay"

# a>0 windows are vacuous on the Linear data (its join chains only match at
# ts-distance 0); these run on the purpose-built coverage log instead.
COV_CASES = {"once_ab", "once_ainf", "event_ab", "since_ab", "since_ainf",
             "until_ab", "until_ainf", "event_ainf"}

# Cases pinned to a specific checked-in regression trace.
LOG_OVERRIDES = {
    "reg_since_gapmerge_0b": "data/Regression/since_0b_gap_perm_starvation.csv",
    "reg_since_gapmerge_0inf": "data/Regression/since_0b_gap_perm_starvation.csv",
    "once_agg_ab": "data/Aggregation/agg_ab_small.csv",
    "since_agg_ab": "data/Aggregation/agg_ab_small.csv",
    "once_agg_cnt": "data/Aggregation/agg_ab_small.csv",
    "since_agg_min": "data/Aggregation/agg_ab_small.csv",
    "since_agg_perm_lhs": "data/Regression/since_agg_perm_lhs.csv",
    "since_agg_short_lhs": "data/Regression/since_agg_short_lhs.csv",
    "since_agg_0b_grouped": "data/Aggregation/agg_ab_small.csv",
    "prev_tstie": "data/Regression/prevnext_eq_cov.csv",
    "next_join": "data/Regression/prevnext_eq_cov.csv",
    "equality_const": "data/Regression/prevnext_eq_cov.csv",
    "equality_var": "data/Regression/prevnext_eq_cov.csv",
}

# Per-case extra verify flags (e.g. per-tuple stepping for tiny traces whose
# OOO states are otherwise swallowed by the default feed batching).
EXTRA_ARGS = {
    "once_agg_ab": ["--step-batch", "1"],
    "since_agg_ab": ["--step-batch", "1"],
    "once_agg_cnt": ["--step-batch", "1"],
    "since_agg_min": ["--step-batch", "1"],
    "since_agg_perm_lhs": ["--step-batch", "1"],
    "since_agg_short_lhs": ["--step-batch", "1"],
    "since_agg_0b_grouped": ["--step-batch", "1"],
    "prev_tstie": ["--step-batch", "1"],
    "next_join": ["--step-batch", "1"],
}


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--runs", type=int, default=3)
    ap.add_argument("--seed", type=int, default=1000)
    ap.add_argument("--workers", type=int, default=6)
    args = ap.parse_args()

    rows = []
    failed = []
    for cid, touched, formula, correctness in CASES:
        log = LOG_OVERRIDES.get(cid, COV if cid in COV_CASES else LOG)
        cmd = [
            VERIFY, "--formula", formula, "--sig", SIG, "--log", log,
            "--modes", MODES, "--runs", str(args.runs),
            "--seed", str(args.seed), "--worker", str(args.workers),
            "--keep-going",
        ]
        cmd.extend(EXTRA_ARGS.get(cid, []))
        if not correctness:
            cmd.append("--perf-only")
        if correctness and "*" in formula:
            cmd.extend(["--unbounded-as", "auto"])
        print(f"=== {cid}  [{'diff' if correctness else 'perf'}]  {formula}")
        p = subprocess.run(cmd, capture_output=True, text=True)
        out = p.stdout
        with open(f"verify_reports/baseline_{cid}.log", "w") as lf:
            lf.write(out + p.stderr)
        m = re.search(r"report: (\S+\.json)", out)
        report = m.group(1) if m else None
        passed = spurious = missing = vacuous = None
        median = {}
        if report:
            d = json.load(open(report))
            runs = d["runs"]
            passed = sum(1 for r in runs if r["pass"])
            vacuous = correctness and all(r["expected_timepoints"] == 0 for r in runs)
            missing = sum(dd["missing_total"] for r in runs for dd in r["diffs"])
            spurious = sum(dd["spurious_total"] for r in runs for dd in r["diffs"])
            for r in runs:
                median.setdefault(r["mode"], []).append(r["elapsed_s"])
            median = {k: sorted(v)[len(v) // 2] for k, v in median.items()}
            total = len(runs)
        else:
            total = 0
        ok = p.returncode == 0 and (not correctness or not vacuous)
        status = ("VACUOUS" if vacuous else ("PASS" if p.returncode == 0 else "FAIL"))
        if not ok:
            failed.append((cid, status, report, out[-1500:]))
        rows.append({
            "id": cid, "touched": touched, "kind": "diff" if correctness else "perf",
            "status": status, "passed": passed, "total": total,
            "missing": missing, "spurious": spurious,
            "median_s": median, "report": report,
        })
        med = " ".join(f"{k}={v:.2f}s" for k, v in median.items())
        print(f"    -> {status} ({passed}/{total})  {med}\n")

    with open("verify_reports/baseline_summary.json", "w") as f:
        json.dump(rows, f, indent=1)

    print("\n================ BASELINE SUMMARY ================")
    for r in rows:
        def fmt(k):
            v = r["median_s"].get(k)
            return f"{v:.2f}s" if v is not None else "-"
        print(f"  {r['status']:7} {r['id']:18} {r['passed']}/{r['total']:2}  "
              f"in-order {fmt('in-order')} ooo-tuple {fmt('ooo-tuple')}   [{r['touched']}]")
    print(f"\nfull summary: verify_reports/baseline_summary.json")
    if failed:
        print(f"\n{len(failed)} case(s) need attention:")
        for cid, status, report, tail in failed:
            print(f"  {cid}: {status}  report={report}")
        sys.exit(1)


if __name__ == "__main__":
    main()
