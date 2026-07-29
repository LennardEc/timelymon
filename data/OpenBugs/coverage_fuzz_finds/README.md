# coverage_fuzz.py findings — investigated 2026-07-21

## 1. PREVIOUS ts-tie  ->  RESOLVED (was a verify-HARNESS soundness bug, not a monitor bug)
`B(x0,x1) AND (PREVIOUS [0,2] A(x0,x1))` diverged from VeriMon on traces with
ts-ties. ROOT CAUSE: the REAL monitor (main.rs, file mode) pre-feeds ALL
timestamps in a warm-up loop before streaming facts, so an operator that decides
a verdict at an emit tp from the full tp->ts map -- PREVIOUS across a ts-tie,
where the immediate-predecessor TIMEPOINT shares the current ts -- always has the
map. verify's feeder dribbled each ts in with its facts, so PREVIOUS mis-decided.
PROOF it was the harness: the real ./target/release/timelymon binary matched
VeriMon EXACTLY on all 6 verdicts of previous_tstie_divergence.csv; only the
in-process verify feeder missed (3,3)@tp7. FIX: verify.rs feeder now warm-ups all
timestamps first (mirrors main.rs). previous_tstie_divergence.csv now passes
10/10 across all delivery modes; baseline 26/26 and the full fuzzer stay green.

## 2. neg_until OOO  ->  FIXED 2026-07-21 (was a real MONITOR bug)
`(NOT A(x0,x1)) UNTIL [3,7] B(x0,x1)` emits a SPURIOUS verdict under out-of-order
delivery (reverse / ooo-tuple / ooo-epoch fail; in-order and delay pass). Survives
the warm-up fix, so it is NOT the harness issue above. Minimal DENSE repro
(neguntil_ooo_MINIMAL.csv, no A facts so NOT A always holds):
    B(2,2)@tp0 ts7 ; B(3,2)@tp1 ts8 ; B(2,3)@tp2 ts10 ; B(2,3)@tp3 ts16
Ground truth for tuple (2,3) at tp1 (ts8): future B(2,3) is at ts10 (distance 2,
BELOW lower bound 3) and ts16 (distance 8, ABOVE upper bound 7) -- neither in
[3,7] -- so tp1 must be EMPTY. Under reverse, TimelyMon spuriously emits (2,3)@tp1.
MECHANISM (pinpointed): the spurious verdict requires BOTH B(2,3) facts -- one
just below the window's lower bound AND one just above its upper bound. Removing
either makes it pass. So two betas straddling the window [ts11,ts15] make
neg_until, under OOO arrival, treat the gap between them as covered. Delivery-order
non-invariance = a real neg_until beta-window/finality OOO bug (future_operators.rs
neg_until). Needs a focused fix (root cause is the straddling-betas window
coverage under out-of-order arrival). Repro: `verify --formula
'(NOT A(x0,x1)) UNTIL [3,7] B(x0,x1)' --sig data/Linear/sig.sig --log
data/OpenBugs/coverage_fuzz_finds/neguntil_ooo_MINIMAL.csv --modes reverse
--step-batch 1 --worker 1 --runs 3`.


### FIX (2026-07-21)
Root cause: `find_neighbours_sat_a` / `find_neighbours_sat_0` (future_ AND past_
shared_functions.rs) had a `len == 1` shortcut that ordered the single existing
satisfaction entry by its OUTPUT-space `lowest_out` compared against `tp` (a beta
current_tp) -- two different coordinate spaces. Their own `len > 1` binary search
orders by the entry's beta-tp range via compare_sat_a/_0. When two betas straddle
the window (output tp0 and tp2, gap at tp1), the second insert's current_tp landed
inside the existing entry's range; the cross-space test returned a PHANTOM
PREDECESSOR, so insert_into_satisfactions_a took the pred-merge branch and fused
[tp0] and [tp2] into [tp0..tp2], emitting the gap tp1. FIX: the len==1 shortcut now
uses compare_sat_a/_0 (the same key as the binary search) in all four sites
(neg_until 0_b + a_b, neg_since 0_b + a_b). VERIFIED: minimal repro 15/15 all modes;
neg differential soak 12 formulas x 14 traces x 5 modes x w1/w4 x 2 runs = 280/280
each; full fuzzer all families clean; suite 513/0; baseline 26/26. Locked by replay
neguntil-straddle-ooo + fixture data/Regression/neguntil_straddle_ooo.csv.
