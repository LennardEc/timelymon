#!/usr/bin/env python3
"""pf-vs-classical identity soak for the prefix-free operator slice.

Random traces (ts ties, jumps, plateaus, out-of-order arrival, permanent
stragglers, UNDATED tps) x the pf-eligible formula shapes. The classical path is
the VeriMon-validated reference, so a (tp, tuple) mismatch is a pf defect.

Comparison is on the (tp, tuple) SET, since the "@ts" prefix only records when a
timestamp became known, not the verdict itself; ts-annotation-only differences
are counted separately.

Found (2026-07-25), all three previously invisible to the fixture-based checks
because pf_straggler.csv dates and populates every tp:
  * neg_until dropped a witness whose window reached below the lowest DATED tp
    (an ELAPSED for a far tp arriving first is enough to trigger it)
  * both neg ops enumerated candidates over ts_map, so UNDATED tps -- which
    exist and whose ts is bounded by monotonicity -- were never candidates
  * the GC live set was built from a 64-tp-capped pending list, so live alpha
    state was pruned and absence certified over it (spurious verdicts)

Usage: python3 tools/pf_identity_soak.py [cases] [seed]
Sequential by construction: one monitor invocation at a time.
"""
import os, random, subprocess, sys, tempfile

SIG = "data/Regression/pf_straggler.sig"
# Every pf-eligible shape: both neg operators (finite windows, a=0 and a>0,
# point windows, unbounded), the anti-join family (plain, nested, over a
# temporal subtree, temporal-under-temporal) and the fused grouped
# aggregations. Ungrouped aggregations never reach pf (the planner only fuses
# when group_by is non-empty), so they are deliberately absent.
FORMULAS = [
    "(NOT A(x0,x1)) SINCE [0,4] B(x0,x1)",
    "(NOT A(x0,x1)) SINCE [1,6] B(x0,x1)",
    "(NOT A(x0,x1)) SINCE [2,2] B(x0,x1)",
    "(NOT A(x0,x1)) SINCE [0,*) B(x0,x1)",
    "(NOT A(x0,x1)) SINCE [2,*) B(x0,x1)",
    "(NOT A(x0,x1)) UNTIL [0,4] B(x0,x1)",
    "(NOT A(x0,x1)) UNTIL [1,6] B(x0,x1)",
    "(NOT A(x0,x1)) UNTIL [3,9] B(x0,x1)",
    "(NOT A(x0,x1)) UNTIL [0,*) B(x0,x1)",
    "(NOT A(x0,x1)) UNTIL [2,*) B(x0,x1)",
    "A(x0,x1) AND (NOT B(x0,x1))",
    "A(x0,x1) AND (NOT (B(x0,x1) AND (NOT C(x0,x1))))",
    "A(x0,x1) AND (NOT (ONCE [0,3] B(x0,x1)))",
    "A(x0,x1) AND (NOT (ONCE [2,7] B(x0,x1)))",
    "A(x0,x1) AND (NOT (EVENTUALLY [0,3] B(x0,x1)))",
    "A(x0,x1) AND (NOT (EVENTUALLY [2,7] B(x0,x1)))",
    "A(x0,x1) AND (NOT (ONCE [0,2] (ONCE [0,3] B(x0,x1))))",
    "A(x0,x1) AND (NOT (EVENTUALLY [0,2] (ONCE [1,4] B(x0,x1))))",
    "z <- SUM x0; x1 (ONCE [0,4] (B(x0,x1) AND (NOT C(x0,x1))))",
    "z <- CNT x0; x1 (ONCE [1,5] B(x0,x1))",
    "z <- SUM x0; x1 (EVENTUALLY [0,4] (B(x0,x1) AND (NOT C(x0,x1))))",
    "z <- MIN x0; x1 (ONCE [0,3] B(x0,x1))",
    "z <- SUM x0; x1 (A(x0,x1) SINCE [0,4] B(x0,x1))",
    "z <- CNT x0; x1 (A(x0,x1) SINCE [1,5] B(x0,x1))",
    "z <- SUM x0; x1 (A(x0,x1) UNTIL [0,4] B(x0,x1))",
    "z <- MAX x0; x1 (A(x0,x1) UNTIL [1,5] B(x0,x1))",
]

def gen(rng, path):
    n = rng.randint(25, 90)
    ts, t = [], 0
    for _ in range(n):                       # ties, jumps, plateaus
        ts.append(t)
        t += rng.choice([0, 0, 1, 1, 1, 2, 5])
    lines, straggle = [], set()
    # straggler pattern: a few tps never elapse
    for tp in range(n):
        if rng.random() < 0.08:
            straggle.add(tp)
    order = list(range(n))
    rng.shuffle(order)                       # out-of-order arrival
    for tp in order:
        for _ in range(rng.randint(0, 3)):
            lines.append(f"A, tp={tp}, ts={ts[tp]}, x0={rng.randint(0,4)}, x1={rng.randint(0,2)}")
        for _ in range(rng.randint(0, 3)):
            lines.append(f"B, tp={tp}, ts={ts[tp]}, x0={rng.randint(0,4)}, x1={rng.randint(0,2)}")
        for _ in range(rng.randint(0, 2)):
            lines.append(f"C, tp={tp}, ts={ts[tp]}, x0={rng.randint(0,4)}, x1={rng.randint(0,2)}")
        if tp not in straggle:
            lines.append(f">ELAPSED {tp} @ {ts[tp]}<")
    open(path, "w").write("\n".join(lines) + "\n")
    return n, len(straggle)

def run(f, log, w, pf):
    cmd = ["./target/release/timelymon", f, log, "-s", SIG, "-w", str(w), "-m", "0"]
    if pf:
        cmd.append("--prefix-free")
    r = subprocess.run(cmd, capture_output=True, text=True, timeout=180)
    # A worker panic is PRINTED but not always propagated to the exit code, which
    # truncates stdout and would otherwise be misread as a verdict difference.
    # Treat it as the crash it is, regardless of rc.
    if "panicked at" in r.stderr:
        return None, 101, "UNPROPAGATED PANIC: " + r.stderr[-600:]
    if r.returncode != 0:
        return None, r.returncode, r.stderr[-400:]
    # An MFOTL verdict is a set of (tp, tuple); the "@ts" prefix only records
    # WHEN the ts became known, so compare the (tp, tuple) set proper and the
    # ts annotation separately.
    tps, ann = {}, {}
    for l in r.stdout.splitlines():
        if not l.startswith("@"):
            continue
        h, _, t = l.partition("): ")
        tp = h.split("time point ")[1]
        ts = h.split(" (")[0]
        tps.setdefault(tp, set()).update(t.split())
        ann.setdefault(tp, set()).add(ts)
    return (tps, ann), 0, ""

# SOAK_DETERMINISM=k runs each configuration k times and compares it to ITSELF.
# Any disagreement is a nondeterminism defect regardless of which path is right,
# and it attributes the defect to classical or pf without needing an oracle.
DETERMINISM = int(os.environ.get("SOAK_DETERMINISM", "0"))
cases = int(sys.argv[1]) if len(sys.argv) > 1 else 200
rng = random.Random(int(sys.argv[2]) if len(sys.argv) > 2 else 20260725)
bad = 0
tsonly = 0
with tempfile.TemporaryDirectory() as d:
    for i in range(cases):
        p = os.path.join(d, f"t{i}.csv")
        n, st = gen(rng, p)
        f = FORMULAS[i % len(FORMULAS)]
        w = rng.choice([1, 1, 4])
        a, rc_a, ea = run(f, p, w, False)
        b, rc_b, eb = run(f, p, w, True)
        if DETERMINISM and not (rc_a or rc_b):
            for rep in range(DETERMINISM - 1):
                a2, rc2, e2 = run(f, p, w, False)
                b2, rc3, e3 = run(f, p, w, True)
                if rc2 or rc3:
                    print(f"[CRASH-REPEAT {i}.{rep}] rc={rc2}/{rc3} {f}\n  {e2 or e3}")
                    bad += 1
                    break
                if a2[0] != a[0]:
                    print(f"[NONDET-CLASSICAL {i}.{rep}] w={w} {f}")
                    open(f"verify_reports/pf_soak_nondet_{i}.csv", "w").write(open(p).read())
                    bad += 1
                    break
                if b2[0] != b[0]:
                    print(f"[NONDET-PF {i}.{rep}] w={w} {f}")
                    open(f"verify_reports/pf_soak_nondet_{i}.csv", "w").write(open(p).read())
                    bad += 1
                    break
        if rc_a or rc_b:
            print(f"[CRASH {i}] rc={rc_a}/{rc_b} w={w} {f}\n  {ea or eb}")
            open(f"verify_reports/pf_soak_crash_{i}.csv", "w").write(open(p).read())
            bad += 1
        elif a[0] != b[0]:
            print(f"[SETDIFF {i}] w={w} tps={n} straggle={st} {f}")
            for tp in sorted(set(a[0]) | set(b[0]), key=lambda x: int(x)):
                ca, cb = a[0].get(tp, set()), b[0].get(tp, set())
                if ca != cb:
                    print(f"  tp {tp}: classical-only={sorted(ca-cb)} pf-only={sorted(cb-ca)}")
            open(f"verify_reports/pf_soak_diff_{i}.csv", "w").write(open(p).read())
            with open(f"verify_reports/pf_soak_diff_{i}.txt", "w") as fh:
                fh.write(f"formula: {f}\nworkers: {w}\ntps: {n}\nstragglers: {st}\n\n")
                for tp in sorted(set(a[0]) | set(b[0]), key=lambda x: int(x)):
                    ca, cb = a[0].get(tp, set()), b[0].get(tp, set())
                    if ca != cb:
                        fh.write(f"tp {tp}: classical-only={sorted(ca-cb)} "
                                 f"pf-only={sorted(cb-ca)}\n")
                tot_c = sum(len(v) for v in a[0].values())
                tot_p = sum(len(v) for v in b[0].values())
                fh.write(f"\ntotal verdicts: classical={tot_c} pf={tot_p}\n")
                # a strict subset on one side is the signature of TRUNCATION
                # (an unpropagated panic), not of a semantic disagreement
                sub_c = all(t in b[0].get(k, set()) for k, v in a[0].items() for t in v)
                sub_p = all(t in a[0].get(k, set()) for k, v in b[0].items() for t in v)
                fh.write(f"classical subset of pf: {sub_c}\npf subset of classical: {sub_p}\n")
            bad += 1
        elif a[1] != b[1]:
            tsonly += 1
        if (i + 1) % 40 == 0:
            print(f"  {i+1}/{cases} done, {bad} bad", flush=True)
print(f"{cases - bad}/{cases} (tp,tuple)-identical; {tsonly} differ only in ts-resolution timing")
sys.exit(1 if bad else 0)
