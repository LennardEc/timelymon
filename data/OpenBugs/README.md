# Future-UNTIL domain-confusion repros (FIXED 2026-07-15)

Both bugs below are FIXED; these traces + replay orders are kept as
deterministic regression repros. Run them all with:

    ./tools/regression_replays.sh        # exits nonzero on any FAIL or panic

Signature for all: data/Linear/sig.sig. Run verify from the repo root.
Do NOT fold these into baseline.py (they need --replay-order / fixed seeds).

## Bug 1 (FIXED): missing verdicts under delay --step-batch 1
Root cause: `safe_cut_off` (src/operators/future_temporal/
future_shared_functionalities.rs) confused timepoints with timestamps twice
(fed the frontier TIMEPOINT into the ts-indexed query and read the returned
TIMEPOINT back as a timestamp). Under partially resolved timestamp ties the
cleanup frontier landed far beyond the true input frontier and the future
clean_up paths destroyed live parked betas + alpha-run evidence.
Fix: resolve ts via `associated_interval_tp` + clamp `.min(tp)`; unit tests
in safe_cut_off_tests.

- verify --formula 'A(x0,x1) UNTIL [1,7] B(x0,x1)' --sig data/Linear/sig.sig \
    --log data/OpenBugs/t3_ties.csv --modes delay --step-batch 1 --worker 1 \
    --replay-order data/OpenBugs/fail1_t3ties_delay.order
  (pre-fix: FAIL tps 2/10, missing 6-13; diff archived in fail1_diff.txt)
- verify --formula 'A(x0,x1) UNTIL [1,*) B(x0,x1)' --unbounded-as auto ... \
    --log data/OpenBugs/q0.csv --replay-order data/OpenBugs/fail2_q0_delay.order
  (pre-fix: FAIL 24/30); fail3/fail4 orders hit q4.csv.

## Bug 2 (FIXED): capability-downgrade panic in bounded future operators
Root cause: the SAME tp-vs-ts confusion inlined in the notificator
capability-downgrade blocks of until_finite, until_agg (downgrade + finite
aggregate-release bound), eventually_agg (release bound + unguarded
downgrade), and neg_until's finite branch (src/operators/future_temporal/
future_operators.rs). The capability was downgraded to a timepoint far beyond
tps still owed verdicts; once Bug 1's fix preserved that state, the late
emission panicked ("Attempted to delay Capability ...").
Fix: all five sites now derive the tp-domain bound via the repaired
`safe_cut_off` and downgrade forward-only.

- verify --formula 'A(x0,x1) UNTIL [2,5] B(x0,x1)' --sig data/Linear/sig.sig \
    --log data/OpenBugs/t3_ties.csv --modes ooo-epoch --worker 1 --runs 5 \
    --keep-going --seed 4208   (pre-fix: panic at ooo-epoch#2)
- The Bug 1 fail1 replay above (post-Bug-1-fix, pre-Bug-2-fix: panic
  "delay Capability TimePoint(14) to TimePoint(6)").

## Follow-ups noted by review (all resolved, checked 2026-10-29)
- until_infinite / neg_until infinite branches still gate their (sound,
  forward-guarded) downgrades on the confused query — watermark lag only,
  no panic possible; re-gate via associated_interval_tp.
  RESOLVED: the gates are gone. UNTIL with an unbounded window reads the
  keys' gaps with no timestamp looked up (8ea3a1e1, 2026-10-22); NOT UNTIL
  with one holds its capability while a beta can still come and reads no
  time point as a timestamp (382cb708, 2026-10-23).
- eventually_finite's downgrade is unguarded (routes through safe_cut_off,
  believed monotone) — add the forward-only guard for consistency.
  RESOLVED: fd80a7aa added the guard; since 440019ba (2026-07-31) bounded
  EVENTUALLY publishes what it owes through its owed set (now `OwedSet`) and
  has no downgrade of its own.
- temporal_state_cleaner.rs notified_until memoizes safe_tp vs new_high
  (domain mix) — GC-frequency inefficiency only.
  RESOLVED: notified_until stores the frontier (new_high), the value its
  guard compares against (ec86e20a, 2026-07-24; comment in
  temporal_state_cleaner.rs).

# Open bugs (2026-07-15 evening) — discovered during the T11/T12 batch

## Bug 3 (FIXED 2026-07-15): SINCE [a,*) a>0 OOO verdict loss/fabrication in variant_a_inf
TWO defects: (1) ObservationSequence::associated_lower_bound_ts stopped its
retreat at gap intervals even when the gap's low_ts pinned everything >= the
query (parked betas never revived — missing); (2) variant_a_inf::unpark_sats
used an AND skip-guard (a_b uses OR incl. seq>upper), letting stale intervals
below the beta trigger unparks with inverted highest_out < lowest_out that
time_update then 'extended' into fabricated verdicts. Regression checks in
tools/regression_replays.sh (bug3-*, NOTE --step-batch 1 is load-bearing).
The T11 fallback consolidation did NOT fix these (re-confirmed post-fix).
Discriminator: 'A(x0,x1) SINCE [2,10000]' (variant_a_b) PASSES the exact same
replay orders that fail for 'A(x0,x1) SINCE [2,*)' (variant_a_inf).
- verify --formula 'A(x0,x1) SINCE [2,*) B(x0,x1)' --sig data/Linear/sig.sig \
    --log data/OpenBugs/t11_rand.csv --modes ooo-tuple --worker 1 --step-batch 1 \
    --unbounded-as auto --replay-order data/OpenBugs/since_ainf_missing.order
  -> FAIL 85/87 (missing tp14,15)
- same with since_ainf_spurious.order -> FAIL 99/87 (spurious runs)
- matrix: --modes reverse,ooo-epoch,ooo-tuple,delay --runs 10 --seed 99 -> 32/40

## Bug 4 (FIXED 2026-07-15): neg_since misses verdicts under frontier jumps
Root cause: deferred-rescan design — update_loop_neg_0/_a merges swallowed a
run together with its still-pending extension, relying on a rescan on a later
invocation that never came (capability released + GC drained the
under-extended run in the same invocation). Fix: compute_beta_neg_0/_a now
rescan to a FIXPOINT within the invocation (update loops report dropped
updates). Regression checks in tools/regression_replays.sh (bug4-*).
All diffs MISSING (never spurious). Minimal 9-tp repro:
- verify --formula '(NOT A(x0,x1)) SINCE [0,7] B(x0,x1)' --sig data/Linear/sig.sig \
    --log data/OpenBugs/t12_min.csv --modes reverse --worker 1
  -> FAIL missing tp4,5,6 (in-order passes)
- larger: t11_rand.csv reverse -> missing {4,5,6,64,171}
Suspect: compute_beta_neg_0 / neg clean_up interplay on multi-tp frontier jumps.

## Also open (same batch, low priority) -- RESOLVED
- once_relevant_range_a_b_special (past_shared_functionalities.rs) is a THIRD
  copy of the T11 pair with the old tp..tp fallback, feeding once_agg/
  once_agg_let_past/merged_operators — same bug class; consolidate after the
  harness gains an aggregation-formula case (agg paths have no differential
  coverage today).
  RESOLVED (see "Verdict-correctness reconciliation (2026-07-21)" below):
  it only derives the bounds and delegates to once_relevant_range_a_b
  (src/operators/past_temporal/past_shared_functionalities.rs).

## New follow-up from the Bug 3 review (open, design pass needed)
- A parked beta whose window opens purely via time-resolution at a tp OUTSIDE
  every alpha interval is only re-examined when an alpha scan touches it —
  shared shape with variant_a_b; no repro known, flagged during review.

# Open agg bugs (2026-07-16, first differential coverage of the agg family)

## Bug 5 (FIXED 2026-07-16): agg verdict-content bugs -- TWO defects,
and the original "re-emission/accumulation design mismatch" hypothesis was
WRONG for both (lldb proved the sequence layer already delivers exactly-once
deltas):
(a) merge_one displaced-old endpoint: the strictly-inside insert arm emitted
Point(end, old) instead of Point(b, old) when the uncovered suffix was one tp
-- stale aggregate written over the updated entry, dropped from b. One line;
all 7 sibling arms + the no-group twin were correct. Unit test pins it.
(b) since_agg cap-drop race: the cap=None guard omitted rhs_frontier while
the flush waits on all three frontiers -- a scheduling race silently dropped
the whole unreleased tail (12/20 reverse runs: ZERO output, nondeterministic
on identical input). Guards aligned in since_agg + both *_let_past twins.
Plus defense-in-depth: released_up_to watermark in GroupAggregationSeqs
(released tps are final; late inserts clamped). Sweeps: once_agg 100/100,
since_agg 77->100/100. Regression checks bug5* in tools/regression_replays.sh;
baseline rows once_agg_ab/since_agg_ab now LIVE (w6 checked).

## Bug 6 (FIXED 2026-07-16): until_agg capability panic
Root cause: release gate and downgrade gate used two DIFFERENT safe_cut_off
queries that desynchronize (resolvability is not monotone in tp): the release
block skips when ts(high)-b has no carrier (verdicts stay PARKED in aggreg),
while the per-tp notificator downgrade resolves and moves the capability past
them -- the later EOS release_all emission panics in delayed(). until_agg
parks verdicts (unlike until_finite, which emits where it computes), so the
copied "everything below the bound is emitted" invariant was violated. Fix:
clamp the downgrade by the lowest parked aggregate position
(lowest_pending_tp accessor; scan hoisted out of the closure). Sweep 100/100,
zero panics, all runs terminate. Regression check bug6* in replay pack.

## FIXED 2026-07-16 (this batch)
- since_agg/since_agg_let_past/once_agg_let_past/until_agg never called
  notifier.register_time_point -> EOS flush released nothing above tp 0
  (since_agg reverse: ZERO verdicts, 20/20 deterministic). All four now
  register, mirroring once_agg/eventually_agg. since_agg sweep 31->77/100
  (residual = Bug 5b).

## Follow-up from the 2026-07-16 soak batch (open, low priority)
- main.rs SourceGuard does not validate TIMESTAMP monotonicity across tps
  (only watermark/tp monotonicity). MFOTL requires monotone ts; a malformed
  producer can still drive operators into ts-arithmetic panics (the soak's
  9 generator-bug panics show the failure shape). verify.rs now rejects such
  logs (first_ts_regression guard); consider the same warn-and-clamp or
  reject treatment in the monitor's source loop, mirroring C1.

# 2026-07-16 soak batch resolution (all FIXED)
- has_gap OOO overclaim (runs above the queried bound): clamp landed in
  partial_sequence.rs -- fixed the until [2,*) capability panic AND the 3
  delay-mode since misses (unit test has_gap_run_above_bound_clamps_to_bound).
- NegUntil/Eventually 0_b zero-width escape hatch: resolved-ts window collapse
  (ts=0 under saturating_sub, or [0,0] at any ts) no longer defers forever --
  the last lattice-drift instance (positive twin had the hatch since Jul 15).
  Inline test mods in both variant files.
- Soak generator: tied_blocks now monotone (per-tp divisor redraw made ts
  regress -- caused 9 panics + 22 truncated-oracle FAILs, both sides broken
  by malformed input). verify.rs now REJECTS non-monotone logs, checks the
  oracle's exit status, keys the oracle cache on log CONTENT, and dedupes
  verdict multisets. Soak classifies harness errors as ERROR (never PASS).
- Final soak state (seed 20260716): 114 PASS / 14 VACUOUS / 0 FAIL / 0 PANIC
  / 0 ERROR over 2,560 differential runs.

# Merged connectives (2026-07-16 revival, Phase 1+2)

## FIXED in the revival batch
- R9 (anti-join skew/time_frontier), the T1 infinity-window copy, missing
  forward-only downgrade guards, EOS flush-before-downgrade ordering, EOS
  parked-state flush (join/union), min-coupled GC (joint_clean_up_cut), and
  the probe-domain bug: the cross-probe prefilter used the beta-tp watermark
  (min_tp) as a coverage floor, but GC/merges advance it above the stored
  satisfaction intervals -> late base-side probes silently filtered
  (deterministic delay-mode misses; unfused control passed). All four
  join_wrapper impls now prefilter on exact stored coverage bounds.
  Gates: 4 recorded failing replays PASS, 20-run delay sweeps 20/20 (were
  14/20, 17/20), 7-shape matrix 15/15 all modes, self-oracle 70/70.

## Bug 7 (FIXED): fused anti-join with an EVENTUALLY leg
'B AND NOT (EVENTUALLY [1,7] A)' FUSED emitted spurious verdicts even
in-order (30 verdict tps vs oracle 9; unfused passed; ONCE-based anti-joins
clean). Root cause: merged_anti_join parked/unparked alpha emissions against
the RAW rhs tp frontier; for a FUTURE rhs that frontier does not certify
absence at tp i (the witness A@j, j > i, ts(j)-ts(i) in [a,b], can still be
in flight; for a >= 1 it always is, in-order). Fix: park against the rhs
DECIDABILITY frontier (safe_cut_off window closure over the min of the rhs
and ts frontiers, the fused twin of the standalone EVENTUALLY's output
frontier), joint GC cut capped below the parking floor, EOS unpark moved
AFTER the beta-side completion. Future legs are ROUTABLE again (finite
intervals; merged_antijoin_future_leg_routable mirrors the join gate). Repro
(now expected to PASS with tps 9/9):
  verify --formula 'B(x0,x1) AND (NOT (EVENTUALLY [1,7] A(x0,x1)))' \
    --merged-connectives --sig data/Linear/sig.sig --log data/OpenBugs/t11_rand.csv \
    --modes in-order --worker 1 --step-batch 1
  (gate open for finite future legs since the fix)

## Bug 8 (FIXED 2026-07-17): fused anti-join w>1 capability race -> panic-wedge
'B AND NOT (EVENTUALLY [1,7] A)' FUSED at -w 4 -S 1 hung ~5-26% of runs
(trace-dependent) at 0% CPU forever: one worker panicked inside timely's
Capability::delayed ("Attempted to delay TimePoint(70)... to TimePoint(69)")
and died holding its capability; the surviving workers parked waiting for
progress that never came. Root cause: the downgrade bound (SafeCleanUp over
the notificator's frontier min) is computed from the worker's OWN sharded
obs_seq/highest_tp and can OUTRUN the rhs finality frontier that parked
alphas are released against -- the module comment's "parked state can never
be stranded below the capability" claim was false under multi-worker
interleavings (w1 unaffected: both bounds see the same knowledge). Fix
(merged_anti_join.rs): parked-floor clamp on the downgrade target --
AllElapsed -> unclamped, ElapsedUpTo(k) -> min(bound, k+1), NoneElapsed ->
skip; held-back progress is released at the EOS flush. merged_join/union are
immune by design (nothing parks; results drain before the downgrade) and
survived a 180-run w4 hammer. Defense in depth: timelymon/verify mains now
escalate any timely-worker panic to process abort, so a future race crashes
the harness instead of wedging it (found because merged_soak's Lane B
crashed on a 300s TimeoutExpired; the tool now records lane timeouts as
self-oracle failures instead of dying).
Repro (5-line minimized trace, zero A events -- one parked B@69, three
time-driver C facts closing the [1,7] window across a tp hole, one trailing
watermark; pre-fix ~5%/run, post-fix 0/200):
  for i in $(seq 60); do timeout 15 ./target/release/timelymon \
    'B(x0,x1) AND (NOT (EVENTUALLY [1,7] A(x0,x1)))' --merged-connectives \
    data/Regression/anti_event_cap_race_w4.csv -s data/Linear/sig.sig \
    -m 3 -w 4 -S 1 -t 0 >/dev/null || echo BAD; done
  (also checked in as the bug8 hammer in tools/regression_replays.sh)
Note (2026-10-22): the fixture and the hammer are removed. The WATERMARK settles time points 0
to 68 and 71 to 73, which have no facts and no timestamp, so the trace is outside the timestamp
contract: every time point gets a timestamp, and none is settled before it has one.

## Bug 9 (FIXED 2026-07-18): oracle harness was float-blind — AVG/MED verified vacuously
`z <- AVG x; y (ONCE [2,6] A(x,y))` FAILED differential verification while
SUM/CNT/MIN/MAX passed. TimelyMon was CORRECT; the harness was wrong, in four
compounding ways. Decisive experiment: feeding TimelyMon's OWN output back in
as the oracle still failed 16/16 — no TimelyMon computation is involved.
  D1 csv_parser.rs `number` had no float branch, so "1.5" fell through to
     `no_quotes`, which ate the separator comma. Negative integers ("-3") were
     dropped by the same cascade.
  D2 `tuples_cst` did a bare `break` on the first failed tuple and returned Ok
     with the partial vector, so ONE float tuple deleted every tuple behind it.
  D3 `counts`/`diff_results` compared Constants structurally, but MonPoly's
     printer is LOSSY on floats: it renders 7.0 as the bare token `7`. One
     oracle line carries both renderings in the same column
     ("@8 (time point 5): (4,2) (4.5,1)"), proving the column is float-typed.
     Int(7) != Flt(7.0) under derived Eq, so no parser change alone can fix it.
  D4 `warn_if_vacuous` tested `expected.is_empty()` on the TP-KEYED map. A
     failed parse leaves the tp key bound to an EMPTY vec, so a 100%-degraded
     oracle still reported "8 timepoints with verdicts" and looked healthy.
     This is the guard that should have caught it years ago.
Fixes: pure_float + signed pure_number (csv_parser.rs); norm_cst numeric
comparison keyed on normalized values, originals kept for diff samples
(verify.rs); vacuity guard counts TUPLES not tp keys and the summary prints
both. MED failed identically to AVG (it also returns Flt) — the failure tracked
the aggregate's OUTPUT TYPE, not its arithmetic, exactly as a float-blind
oracle predicts. Post-fix: AVG 1/1, MED 1/1, SUM/CNT/MIN/MAX unchanged.
Deferred (own ticket): make `tuples_cst` ERROR instead of silently truncating —
land it last, behind a sweep, since other callers may rely on the leniency.
Coverage note: after numeric normalization the harness can no longer attest an
Int-vs-Flt typing bug in TimelyMon's own output. That information is
unrecoverable from MonPoly text; the stronger form (derive expected column
types from the formula AST) is a later refinement.

## Bug 10 (FIXED 2026-07-18): since_agg alpha fold indexed the wrong tuple
`term_index = get_term_index(&rhs_attrs, term)` indexes an RHS-shaped tuple,
but the alpha (LHS) handler applied it to `tuple`, the raw LHS valuation used
as the alphas key. Whenever lhs_attrs != rhs_attrs that is a DIFFERENT shape:
it aggregated the wrong column, or panicked with index-out-of-bounds when the
LHS tuple was shorter. The group key on the adjacent line already came from
`tup` (the subscriber valuation, RHS-shaped in all four interval variants), so
key and value were being read from different tuples. Invisible on every
pre-existing fixture because they all have lhs_attrs == rhs_attrs, where `tup`
and `tuple` coincide pointwise — which is also why the fix is byte-identical
for them, not merely equivalent.
Site sweep: 17 fold sites across 6 agg operators; exactly 2 were wrong
(since_agg and since_agg_let_past alpha handlers). The insert_beta folds
correctly use `tuple` (there it IS the RHS tuple); until_agg's alpha fold
already used `tup` and is the reference.
Repros (both now green, fixtures in data/Regression/):
  since_agg_perm_lhs.csv  "z <- SUM x; y (B(y,x) SINCE [2,6] A(x,y))"
      pre-fix 10/15 on the mode matrix, post-fix 15/15; baseline row added
  since_agg_short_lhs.csv "z <- SUM y; x ((EXISTS w. B(w,y)) SINCE [2,6] A(x,y))"
      pre-fix PANIC at past_operators.rs:1093 (and :1548 for the LETPAST twin),
      post-fix emits (5,1) at tp 2/3/4
Verified across all four interval variants ([0,b], [a,b], [0,*), [a,*)).

## Bug 11 (FIXED 2026-07-18): aggregation loses ALL verdicts at --worker > 1
Found while validating Bug 10; more severe than either (total silent loss, no
panic, invisible to single-worker testing). `distribute_agg`
(support_operators.rs:103) hashes the group-by projection with each side's OWN
attribute list, and `get_group_by_indices` (aggregation.rs:166) SILENTLY SKIPS
group-by variables absent from `attrs`. When a group-by variable is free in the
RHS but not the LHS (legal: monitorability only requires fv(lhs) ⊆ fv(rhs)),
the LHS hashes an empty key and routes every alpha to one worker while betas
route by hash(group value) — they never meet. Pre-existing (reproduces on the
pre-agenda snapshot). Fixture: data/Regression/since_agg_short_lhs.csv.
FIX (support_operators.rs distribute_agg): detect a PARTIAL projection
explicitly (`group_by.iter().all(|g| side_attrs.contains(g))`) and BROADCAST
that side instead of hashing a truncated key. Rationale: a tuple that lacks a
group-by variable can legitimately join partners in MANY groups at once, so no
single destination is correct. Broadcasting stays sound because the OTHER side
is still routed by group value, so each group lives on exactly one worker and
every verdict is produced exactly once (no duplication, no loss). The rejected
alternative -- projecting the LHS through rhs_index_location -- cannot work:
the LHS does not HAVE the missing variable to project.
Verified: all worker counts (1/2/4/6) emit identical verdicts; the w6
differential went 3-missing -> 1/1 PASS; 16 consecutive w6 hammer runs clean.
Regression row `since_agg_short_lhs` added to baseline.py, which runs
--workers 6 (single-worker testing is structurally blind to this class).
Note: get_group_by_indices still silently skips unknown variables; the caller
now detects that rather than the helper erroring, since other callers may rely
on the leniency.

### UPDATE (2026-07-18, with LETPAST now runnable):
The LETPAST capability abort below was FIXED, which unblocked testing Bug 13 in
context. Result: the off_set divergence is VERDICT-NEUTRAL. Grouped start==0
SINCE inside LETPAST (since_agg_let_past, off_set=0) produces BYTE-IDENTICAL
verdicts to the standalone since_agg (off_set=1, verified-correct) across
CNT/SUM/MIN x w1/w4 on a 30-tp watermarked trace (46 tuples each) and the tiny
trace. off_set/summary affect only internal capability/progress timing, not the
emitted verdict set (keyed by the range tp). Moreover since_agg_let_past's
off_set=0 for grouped start==0 is ARGUABLY BETTER: off_set=1 is what feeds the
abort class below (retained cap at tp+1 vs a verdict at tp). Decision: do NOT
change the working recursion-sensitive code -- there is no verdict bug to fix,
and aligning it to since_agg's gate would move it toward the abort-prone config
for zero benefit. Locked by baseline row since_agg_0b_grouped (standalone) and
the LETPAST equivalence is exercised by the letpast-agg-cap-abort replay. The
`&& group_by.is_empty()` gate difference is documented as intentional per
context, not a bug. (The two twins staying in sync is still good hygiene; if
ever unified, the shared-helper extraction keeps the gate one place.)

## LETPAST agg capability abort (FIXED 2026-07-18)
`LETPAST rec(z,y) = (z <- SUM x; y (C(y,x) SINCE [2,6] A(x,y))) IN rec(z,y)`
aborted the worker (exit 134) with "Attempted to delay Capability TimePoint(4)
to TimePoint(3), which is not beyond the capability's time" -- a backward
capability delay in the let_past agg EMISSION. Root cause: the retained
capability sits at tp+off_set (off_set=1 for start>0), but a released aggregate
range can start at tp itself, so `emit_cap.delayed(lowest_tp)` goes one below
the capability. Reproduces only inside LETPAST (the feedback frontier advances
the cap) with a reversed-attr shape (C(y,x), lhs!=rhs); standalone since_agg is
immune; both once_agg_let_past AND since_agg_let_past hit it. FIX: forward-only
clamp `emit_cap.delayed(TimePoint(lowest_tp.max(floor)))` where floor = the
capability's own time (past_operators.rs, applied to all 5 identical emission
blocks incl. once_finite/since_finite where it is a proven no-op -- lowest_tp
>= floor there, else they would already abort). The verdict tp lives in the
range data, not the session capability, and accepted LETPAST forms emit
terminally (genuinely-recursive bodies are monitorability-rejected, rc=2), so
clamping the session up preserves every verdict. VERIFIED: abort gone at w1/w4;
LETPAST output BYTE-IDENTICAL to the standalone reference (the body is not
self-recursive here, so it must match). Fixture data/Regression/
letpast_agg_cap_abort.csv; replay letpast-agg-cap-abort (4 runs x 2 shapes).

## R3 anti_join 3-cycle reorder (FIXED 2026-07-21)
Base relational `anti_join` (relational_operators.rs, the at!=at1 path) built its
beta lookup key with `reorder_attributes(k, &rhs_key_indices)` -- a forward GATHER
(`out[m]=k[indices[m]]`). The RHS side is stashed in raw RHS-native tuple order, so
the LHS key must be SCATTERED back into that order (`out[indices[m]]=k[m]`, i.e.
gather by the inverse permutation). Gather == scatter only when rhs_key_indices is
an involution (identity or disjoint 2-swaps), so a 2-swap `A(x,y) AND NOT B(y,x)`
happened to work while any shared-variable permutation with a cycle of length >= 3
silently mismatched: the beta lookup missed, the negation was treated as empty, and
the killed alpha was WRONGLY EMITTED as satisfied. Always active for `AND NOT` with
a 3+-cycle (needs arity >= 3 predicates, which is why the binary-predicate test
suite never hit it). REPRO (hand-derived truth, no oracle needed):
`A(x0,x1,x2) AND NOT B(x1,x2,x0)` on {A(10,20,30),A(40,50,60),B(20,30,10)} must emit
ONLY (40,50,60); pre-fix it also emitted the killed (10,20,30). FIX = new panic-safe
`scatter_attributes` helper (bounds-checked so a non-permutation degrades to a miss,
not a worker abort); anti_join splitter now scatters. The positive JOIN and
merged_join were checked and are CORRECT (different construction, no reorder).
VERIFIED: minimal repro w1+w4 correct; a 6-tp mixed trace matches the Python MFOTL
oracle exactly at w1/2/4/6 (21 verdicts, 0 missing/0 spurious); 2-swap + identity
control unchanged. Locked: replay `antijoin-3cycle-reorder` (w1+w4, spurious AND
missing checks) + fixtures data/Regression/anti_join_3cycle.csv, sig3_cycle.sig.
RESOLVED (same class, now ported 2026-07-21): merged_anti_join (R2) and
merged_union (R4) under --merged-connectives -- see their sections below.

## S1 merge_left duplicate-verdict emission (FIXED 2026-07-21)
satisfaction_sequence/shared_functions.rs `merge_left`: in the predecessor-OVERLAP
branch (`pred.maximum_of() >= new.minimum_of()`) it emitted the delta
`new.minimum_of()..succ.minimum_of()`, but `[new.min, pred.max]` is already covered
by `pred`, so those timepoints were RE-EMITTED as new -> the same (tp,tuple) verdict
twice. `Intervals` bounds are inclusive; the returned delta flows straight to output
(relational `union` gives it verbatim with no downstream (tp,tuple) dedup; merged
union only coalesces within a batch, so cross-batch duplicates survive). Reachable
whenever a `new` range spans the gap between two existing intervals and overlaps the
predecessor (needs >= 3 intervals so the binary search lands on a middle interval);
the existing property tests only ever built <= 2 intervals before the spanning
insert, missing it. FIX = clamp the delta's low bound: `new.min.max(pred.max+1)`
(a no-op in the pure-adjacency case; collapses to empty and is dropped if pred/succ
are already adjacent). VERIFIED red->green by unit test
`merge_left_overlap_no_duplicate_delta` (inserting Multiple(1,7) into
[0,2],[6,8],[20,22] must yield delta {3,4,5}=Multiple(3,5), not {1..5}); state
still merges to [0,8],[20,22]. Full suite 513 passed, baseline 26/26, replays green.

## R2 merged_anti_join reorder + R4 merged_union reorder (FIXED 2026-07-21)
The merged (--merged-connectives) twins of R3/S1, only active for fused temporal
connective shapes (sides are ONCE/EVENTUALLY). Both reproduced RED against VeriMon
(swapped-var repro: base path passes, merged path diverges) and fixed then
re-confirmed GREEN against VeriMon at w1/w4.
- R2 (merged_anti_join.rs): the operator only computed lhs_key_indices (line 88,
  `.1`) and stashed the rhs under its RAW key (~:219) while the alpha side looked
  it up with split_keys(key,&lhs_key_indices) = shared vars in canonical LHS order.
  For a swapped NOT side (e.g. (ONCE A(x0,x1)) AND NOT (ONCE B(x1,x0))) the keys
  mismatched -> the negation missed -> the killed alpha was wrongly emitted. FIX:
  compute rhs_key_indices too, and key the rhs stash by split_keys(key,
  &rhs_key_indices).0 (canonical LHS order), symmetric with the alpha lookup.
- R4 (merged_union.rs): the rhs DATA path reorders the tuple to canonical order
  before stashing (:199 reorder_attributes(key,&rhs_key_indices)) and the EOS path
  does too (:291), but the rhs TIME-UPDATE path (:149-154) stashed/emitted under
  the RAW rhs key. Consequence for a swapped OR side: the same logical tuple lands
  under two stash keys (broken dedup -> DUPLICATE verdicts) and rhs columns are
  emitted TRANSPOSED under the lhs schema. FIX: reorder the key in the time-update
  path exactly as the data/EOS paths do.
VERIFIED: swapped 2-var + 3-cycle + future/past-mix differentials vs VeriMon,
6 formulas x w1/w4 x 6 traces x 3 modes x2 = 36/36 each; same-order controls and
the base (no-flag) path unchanged; full suite 513 passed. Positive merged_join
AUDITED and CLEAN (projects each side independently; swapped 2-var+3-cycle pass vs
VeriMon). Locked: replays `merged-antijoin-reorder-r2` + `merged-union-reorder-r4`
(VeriMon differentials on data/Regression/merged_swap.csv). The whole reorder
class (base anti_join R3, merged R2/R4, both positive joins) is now closed.

## LETPAST "post-emit abort" (FALSE POSITIVE) + multi-worker DEADLOCK (FIXED 2026-07-21)
The 2026-07-21 open-issues sweep flagged a "post-emit capability downgrade abort
(TimePoint(5)->TimePoint(4))" at past_operators.rs:1721 / :2877 by code-reading the
bare downgrades. INVESTIGATION (repro-driven): NOT AN ABORT.
  * Both post-emit downgrades are driven by the MONOTONIC time-frontier notifier
    (since_agg_let_past :1718 `capas.downgrade(TimePoint(tp))`; once_agg_let_past
    :2874 `capa.downgrade(TimePoint(tp + off_set))`), so the target is provably
    forward-only. A backward downgrade would PANIC; none does.
  * 0 aborts across 75+ hammer runs (SUM/CNT/MIN/MAX/AVG/MED x C(y,x) SINCE, w1/w4/w6).
  So no clamp is needed and none was added (a guard there would be dead code).
REAL REPRODUCIBLE ISSUE: a MULTI-WORKER TEARDOWN DEADLOCK in the LetPast feedback
loop. thread sample of a wedged process: ALL worker threads parked in
Worker::step_or_park -> thread::park, main thread blocked in WorkerGuards::drop ->
Thread::join. Rate: ~52% at w4, ~20% at w6, 0/40 at w1 (single-worker LetPast is
fully robust; every w1 differential passes). ROOT: LetPast is lowered as
`scope.feedback(TimePoint(0))` + connect_loop (dataflow_constructor.rs:251,284) --
a ZERO-time-summary feedback loop; timely's progress protocol for a 0-summary loop
cannot converge across workers at teardown, so the loop never drains and all workers
park. Same CLASS as Bug 12 (neg_until teardown wedge) but far more frequent and
specific to the LetPast feedback edge. FIXED: the deadlock was NOT the feedback summary. The genuinely-recursive form
(ONCE [1,5] p, which USES the loop) never deadlocked; only the aggregation forms
(since_agg_let_past/once_agg_let_past) did -- they retained the minimal_beta_cap
emission capability past EOS, and inside the feedback loop that held capability
pins the loop edge so the loop frontier never reaches Top. FIX = minimal_beta_cap
.reset() in the EOS (cap=None) block of both operators; the EOS flush already
emitted everything so no verdict is lost. VERIFIED: 105+ hammer runs w4/w6 0 hangs
(was ~52%/~20%); VeriMon differential all 6 aggregators x w1/w4 x all modes 6/6;
suite 513, baseline 30, replays incl new letpast-agg-multiworker-deadrock hammer. Repro:
`timelymon 'LETPAST rec(z,y) = (z <- SUM x; y (C(y,x) SINCE [2,6] A(x,y))) IN rec(z,y)'
<A/C trace> -s data/Linear/sig.sig -m 3 -w 4 -S 1` (hangs ~50%).

## Also observed (own tickets) -- FIXED
- LETPAST capability downgrade abort: `LETPAST rec(z,y) = z <- SUM x; y (...)
  IN rec(z,y)` aborts AFTER emitting with "Attempted to delay Capability
  TimePoint(5) to TimePoint(4)". Reproduces on the pre-agenda snapshot.
  FIXED: this is the abort of "LETPAST agg capability abort (FIXED
  2026-07-18)" above (the reversed-attribute shape, replay
  letpast-agg-cap-abort), and the "post-emit abort" of the section above is
  a false positive. The code both named is gone: since e5c32d93
  (2026-07-30) the two LETPAST aggregations hold what they owe in a
  capability set, and the retained emission capability was deleted.

## Bug 12 (OPEN, mitigated): neg_until multi-worker wedge
CORRECTION 2026-07-21: a STANDALONE full-sweep hunt (3x 518,400 inst @2 workers, 0
wedges) suggested the wedge was gone, and property3 was briefly un-pinned to
NUM_WORKERS -- but the DEFAULT (parallel) `cargo test` then DEADLOCKED for 40+ min
(pid at 0%% CPU, main in WorkerGuards::drop join). Root: property3's ~2025-inst
2-worker sweep, run concurrently with the other tests' timely::execute instances,
races at teardown; `--test-threads=1` passes clean (513/0). So the wedge SURVIVES
under parallel/contended execution -- the standalone hunt just never exercised that
contention. RE-PINNED to 1 worker (mitigation restored; parallel suite stable
513/0 x2). Bug 12 is NOT fixed, only mitigated. Lesson: reproduce multi-worker
teardown wedges under the SAME contention they occur in (parallel test run), not
standalone. Original investigation notes retained below.
`test_neg_until_property3` (#[ignore]d) hangs non-deterministically. Root cause
NOT yet fixed, but the hypothesis space is now cut down substantially:
  * NOT input-order dependent. With TIMELYMON_NUPROG=1 (+ --nocapture) the
    sweep index is logged; 7 wedges landed at 2409/4220/6783/48513/91361/
    112942/224601 and one run completed all 518,400. It is an INTERLEAVING
    race, not a bad permutation.
  * ASYMMETRIC WORKER SHUTDOWN. A caught wedge has THREE threads: main in the
    libtest harness, the test thread in WorkerGuards::drop -> join, and ONE
    timely worker (work-0) parked in step_or_park. work-1 has EXITED. One
    worker completes and leaves; the other never completes and waits forever
    on a departed peer. NO panic (so it is NOT Bug 8's panic-wedge class, and
    the worker-panic abort hook cannot convert it into a crash).
  * INTERVAL TYPE MODULATES THE RATE. Controlled comparison: sibling
    test_neg_until_property runs the SAME 518,400-instantiation sweep on
    near-identical data with a FINITE interval and never wedged (3/3);
    property3 with [0,*) wedged 7/8 at a mean of ~70k. Flipping ONLY
    property3's interval to [0,5] (data and sweep unchanged) moved the wedge
    out to ~404k -- ~6x rarer but NOT immune. So the infinite arm's has_gap
    no_gap veto (any key reporting no gap suppresses the capability
    downgrade entirely) is a strong AGGRAVATOR, not the sole cause.
  * Leading hypothesis: a worker exits while a peer still holds an
    un-downgraded capability; the survivor parks on progress that can never
    arrive. Anything lengthening capability retention raises the odds.
  * Next experiment: per-activation log of cap time + the three input
    frontiers per worker; confirm work-0 holds a capability at wedge time,
    then decide whether the fix belongs in the operator (bound the veto) or
    in shutdown ordering.
Production relevance: unclear but non-zero -- the same asymmetry could in
principle strand a real multi-worker run at EOS. Not observed outside this
test.

## C1 extension (2026-07-18): SourceGuard now CHECKS ts-monotonicity
The expiry-agenda GC lemmas (frozen-window emission-neutrality PO-11/PO-S10,
once/since clean_up_ts safety) assume ts is non-decreasing in tp. That was a
SILENT unchecked precondition. SourceGuard now detects violations:
  * State: open_ts BTreeMap<tp,ts> for the live region (tp >= watermark),
    pruned below the watermark into a committed_max_ts lower bound so it stays
    bounded on long/stdin streams (mirrors obs_seq GC).
  * check_ts(tp, ts): OOO-AWARE — compares against the nearest committed tp on
    each side (predecessor ts as lower bound incl. committed_max_ts; successor
    ts as upper bound). A legitimately reordered feed of a monotone relation
    (tp 5 before tp 3) is NOT flagged; only a genuine tp/ts inversion is.
    Idempotent per tp; no-op below the watermark. Driven by the ordered
    guarded loop so it also covers file-mode warm-up-fed tps.
  * Action: WARN + count only (capped at 20 like the other guard warnings),
    NEVER drop/clamp. Rationale: a non-monotone ts cannot panic (unlike a
    regressing watermark), and dropping/clamping would fabricate a
    missing/wrong verdict on input the monitor may handle fine. The check
    exists to SURFACE the malformed producer and flag when the agenda lemmas
    are at risk, not to alter verdicts. report() prints the count.
Verified: warns on a hand-built non-monotone trace; SILENT + verdict-identical
on well-formed data (0 warnings across 250K Nokia facts, 2,664,842 tuples
unchanged); 9 SourceGuard unit tests incl. the OOO-legitimate and
watermark-pruning cases. Closes the last unchecked precondition under the
Tier-2 agenda campaign. NOTE it is a DETECTOR, not an enforcer — turning it
into a hard drop/clamp is a small change if a deployment wants it, deliberately
off by default.

## Test-speed + let_past investigation (2026-07-18)

### Test suite sped up ~43x (test-only, no product code)
Root cause: ~23 permutation-sweep tests iterate `permutations(vecs)` (720 orders
for a 6-elem vec) and many NEST two such loops = 720x720 = 518,400 fresh
`timely::execute(Config::process(2))` runtime spin-ups per test, each for a
microsecond feed. Measured: 308us/instantiation @2w, 251us @1w; the NON-sweep
floor of the whole suite is 4.76s, i.e. essentially all ~430s was those sweeps.
Fix: `sampled_perms(v)` in test_infrastructure.rs returns id + full-reverse
anchors + a fixed-seed LCG sample capped at 45 perms/factor (~2000 order PAIRS
per double-loop sweep). Detection of a bug failing on fraction f of orders is
1-(1-f)^2000 ~= 1 for f>=1% (all historical order-bugs were non-rare). Env
TIMELYMON_FULL_SWEEP=1 restores the exhaustive product for nightly re-validation.
Result: full suite ~430s -> ~10s, 512 tests still pass (incl. the un-ignored
neg_until_property3, now sampled at 1 worker).

### let_past operators: KEEP-SEPARATE (do NOT merge behind an is_let_past flag)
Investigated once_agg/once_agg_let_past and since_agg/since_agg_let_past. The
frontier TEMPLATE differs load-bearingly: the non-let twin uses timely
`binary_frontier`; the let_past twin uses `past_binary_frontier(.., summary, ..)`
whose `new_input_connection` summary IS the feedback-cycle path timely needs to
prove progress around the LETPAST fixpoint. This forces a SWAPPED closure input
order (data,time vs time,data) and a genuinely different capability discipline
(MinimalCapabilityRetainer + FrontierNotificator + reset_if + downgrade only on
the time frontier). These are intrinsic to the recursion, not plumbing.
Recommended dedup path instead: EXTRACT the byte-identical business-logic blocks
(beta-update/aggregate loop, GC block, EOS teardown) into shared free functions
so the cross-cutting bug class (e.g. the term_index fix that had to land in both
twins) is fixed once, while the recursion wiring stays separate and explicit.

### Bug 13 (RESOLVED 2026-07-18): since_agg_let_past off_set divergence is VERDICT-NEUTRAL
since_agg gates summary+off_set on `interval.get_start()==0 && group_by.is_empty()`
(past_operators.rs:866,871) but since_agg_let_past gates on `get_start()==0`
ALONE (:1330 region). For a GROUPED start==0 aggregation the twins pick
off_set 1 vs 0 and summary TimePoint(1) vs TimePoint(0). STANDALONE since_agg
(the conjunct-inclusive gate) is VERIFIED oracle-correct on grouped [0,b]
(SUM/CNT/MIN 15/15, previously UNTESTED — no agg fixture used start==0; now
locked by baseline row since_agg_0b_grouped). The let_past twin is therefore the
suspect, but its path is only reachable inside a LETPAST recursion, which has a
separate capability-downgrade abort (see below) and no isolated test — so it is
NOT fixed blind. Fix in the LETPAST work: align since_agg_let_past to the
validated `&& group_by.is_empty()` gate and test in-context. Also carry over the
`#[cfg(debug_assertions)]` I1 index-consistency asserts since_agg has
(:1268-1277) that the let_past twin lacks.
Cleanup done: removed dead `old_u` in once_agg_let_past (:2776, revert residue
from Wave 3 — computed agenda_edge() per tuple, never read).

# 2026-07-21: crash-robustness sweep (malformed input) + Bug 12 hand-off

## Malformed-input worker abort (FIXED 2026-07-21)
`apply_signature_to_fact` (csv_parser.rs) PANICKED on a record whose arity or a
column value was incompatible with the signature, and it runs on the STREAMING
path inside the timely worker -- so one bad line aborted the whole monitor
(rc=134 via the Bug-8 worker-panic->abort hook). Three concrete triggers,
confirmed against the release binary:
  - wrong arity: `A, tp=0, ts=0, x0=3` with sig `A(int,int)` (csv_parser.rs:129)
  - non-numeric in an int column: `x0=notanumber` (csv_parser.rs:150)
  - magnitude-overflow int: `x0=-9223372036854775808` -- the value parser can't
    fit the magnitude, falls back to Str, which the INT column then rejects (:150)
FIX: `apply_signature_to_fact` returns `Result<(), String>` instead of
panicking; the two streaming source loops (main.rs) and the batch
`apply_signature_to_segments` DROP the offending record with a capped warning +
end-of-source summary, mirroring the SourceGuard warn-and-drop contract
(regressing watermark / late fact / non-monotone ts). The per-tp TIMESTAMP is
now fed BEFORE the signature check so a dropped record never strands its tp's ts.
A new `SourceGuard.malformed_facts` counter + `warn_malformed` reports it.
VERIFIED: all three triggers now rc=0 with a warning; a mixed good+bad trace
keeps the valid tuples (`ONCE[0,5] A` emits A(1,2)@0 and A(5,6),(7,8) later, bad
records excluded); modes 0/1/2/3 and w1/w4 all clean; full suite 513/0, baseline
30/30, replays 30/30. Regression: `malformed-input-no-crash` in
regression_replays.sh (w1+w4, asserts rc=0 AND valid verdicts kept) +
fixtures data/Regression/malformed_input.{sig,csv}. Two `#[should_panic]` parser
tests were converted to assert `Err` (signature_mismatch/arity_mismatch).
Note (minor, deferred): a legitimate i64::MIN in the data is dropped rather than
parsed -- a value-parser magnitude limitation, not a crash; MonPoly likely has
the same limit. Fix in the number parser if it ever matters.

## Crash-robustness sweep results (2026-07-21) -- everything else CLEAN
Adversarial FORMULAS (IMPLIES, =>, <=>, ALWAYS, FORALL, bare NOT, zero-arg LET,
neg/empty intervals, truncated/garbage formulas, self-recursive LETPAST, nested
temporals): all cleanly REJECT (rc=2) or parse-error (rc=1), NO panics -- the P6
`Expr::Not` catch-all panic class is closed (check_monitorable + preflight guard).
Adversarial TRACES (ts/tp/watermark regression, garbage lines, empty trace):
handled by SourceGuard, no crash. The two live `todo!()` (init_truncation_function_past,
AggrDefault::add_cst) are DEAD CODE (zero callers / never produced by the AggFunc
dispatch) -- latent traps, not input-reachable. G11 (integer aggregation
overflow), as of 2026-10-29: SUM and AVG add their integers in i128, so the
running sum does not wrap. A SUM whose result leaves the i64 range stops the
run with exit code 2 and `error: SUM overflow: the sum <sum> lies outside the
64-bit integer range [..]` on stderr, as the user decided on 2026-10-29:
VeriMon's integers have no bound, so no i64 is the right verdict. No number is
printed for it, and there is no panic and no abort; what was printed before
stays printed (`core::stop::stop_run`, also taken by a refused input line;
pinned by tests/sum_overflow.rs). AVG divides the i128 sum as a float, so it
has no overflow. MED of an even count takes its two middle values as floats
before it adds them, as VeriMon does, so it no longer wraps.

## Verdict-correctness reconciliation (2026-07-21)
- `once_relevant_range_a_b_special` (the "third T11 copy") is ALREADY CONSOLIDATED
  (past_shared_functionalities.rs:109 delegates to once_relevant_range_a_b ->
  relevant_range_since_a_b, the sound full-rescan; unit tests
  special_unresolved_window_falls_back_to_full_rescan). The older ledger note
  calling it open is STALE.
- until_infinite/neg_until infinite-arm tp-vs-ts downgrade gate: watermark-LAG
  only, no wrong verdict -- unbounded until/neg_until are differentially verified
  correct (neg_until grid 96/96 incl. [0,*)/[3,*); until via bug1/bug3/baseline).
  Progress-efficiency refinement, not a correctness bug.

## Bug 12 (still OPEN, mitigated): neg_until multi-worker teardown wedge
NOT fixed in-session: the repro is probabilistic and needs full parallel-suite
contention (40+ min to wedge), so a speculative change to the correctness-
critical `no_gap` veto (future_operators.rs ~2609) could not be verified without
risking a silent verdict regression. The EOS cap-drop (`cap = None` at ~2645)
already exists but is never REACHED on the survivor -- timely stops re-scheduling
the operator after the peer worker exits. Full hand-off (repro recipe, ordered
diagnostics keyed to the TIMELYMON_NUCAP/NUPROG probes, candidate fixes F1-F3
with F1 = EOS-aware veto relaxation preferred, and a verification protocol) is in
data/OpenBugs/BUG12_INVESTIGATION.md.

# 2026-07-22: verified reconciliation + S2 fix + R6 disposition

## Ledger reconciliation (code-verified)
A 129-candidate sweep cross-checked every claimed-open item from CODE_REVIEW_REPORT.md
and this ledger against the CURRENT source. Result: 90 already-fixed (ledger/review
had drifted), 19 still-open, 16 partial, 4 deferred-by-design. Notable stale notes
now corrected: once_relevant_range_a_b_special ALREADY consolidated; the T-series,
reorder class (R2/R3/R4/S1), Bugs 1-13, ST2/ST3 mostly closed; P6 unmonitorable-formula
panic closed; C1 ts-monotonicity live. The genuine remaining verdict-correctness items
were S2 (fixed below), R6 (dispositioned below), and the Bug 9 tuples_cst harness
follow-up (own ticket, harness-side not monitor verdicts).

## S2 (FIXED 2026-07-22): search_lowest_past k==0 arm missing the upper-bound guard
`search_lowest_past` / `search_lowest_past_g` (observation_sequence.rs) k==0 Literal
arm checked ONLY the lower bound: `compare_ts(&tmp[0], lower_ts) <= 0` which (given
compare_ts's sign convention) means `tmp[0].ts >= lower_ts`, never `ts <= upper_ts`.
So at the stream start a sole literal ABOVE the query window's upper bound was returned
as a FALSE satisfaction Some(0). The k>0 arm and the future dual (search_lowest_future)
both guard `ts <= upper_ts`; the future dual has `if tp == 0 && upper_ts < ts { return
None }` and the past dual lacked it (original review finding #9 / S2). FIX: added the
identical guard to both past functions. Strictly turns a false Some(0) into None at the
true stream start (tp 0) with ts > upper; can never drop a real satisfaction (a literal
with ts <= upper is unaffected). REPRO (unit, confirmed RED without the guard ->
Some(0), GREEN with it -> None): search_lowest_past_k0_rejects_literal_above_upper_bound
and the _g twin in observation_sequence.rs empty_input_search_tests. VERIFIED: full
suite 515/0 (+2 tests), past-operator differential (SINCE/ONCE/neg_since x finite+
unbounded x 4 orderings) verdict-identical, baseline 30/30, replays 30/30.

## R6 (INVESTIGATED, NOT REPRODUCED 2026-07-22): base anti_join pre-drain release
Note (2026-10-29): closed; the code named here is gone. The anti-join is now
`AntiJoin` (src/operators/relational/anti_join.rs): it parks an alpha until
the negated side has settled its time point (`ParkedAlphas`) and only then
anti-joins it against the stored betas, so no alpha is released against a
beta stash the negated side can still add to. The original record follows.
The reconciliation flagged relational anti_join (relational_operators.rs ~467) as
releasing at/below-frontier alphas against a pre-drain beta stash, by analogy to the
merged-twin bug (Bug 7/8). But the BASE relational anti_join is INSTANTANEOUS (A AND
NOT B, both operands materialized at the same tp) -- it has no FUTURE-leg decidability
gap, which is the exact condition that made the merged/EVENTUALLY twin wrong. A killing
beta arriving after the alpha's frontier release would be a late fact (below watermark),
which SourceGuard now drops. Differential vs VeriMon (A AND NOT B, all OOO modes,
step-batch 1, 4 traces x 4 runs) is verdict-identical. No repro found; the real
(future-leg) case was already fixed as Bug 7/8. Left as-is; if a composition-level
repro ever surfaces, port the merged parked-floor/persisted-frontier fix.

## Bug 9 residual (FIXED 2026-07-22): tuples_cst silent truncation now loud
The deferred Bug 9 follow-up (tuples_cst bare-break returns Ok with a partial
vector, silently truncating a verdict line) is closed. This is HARNESS-side
(parse_result_cst/parse_timely_result -> parse_verimon_results/parse_timelymon_results
in csv_parser.rs, used only by verify.rs), not the monitor's live input. Risk: a
truncated ORACLE line silently drops its tail -> a degraded oracle can mask a real
divergence as a false PASS. FIX (behind the caller sweep the ledger asked for --
only two callers, both harness): (1) tuples_cst now CONSUMES the "true" token (was
left as remainder, which would have broken the new eof check for propositional
verdicts); (2) parse_result_cst + parse_timely_result now require full consumption
(multispace0 + eof) after tuples_cst, so a truncated/trailing-garbage line fails to
parse instead of returning a partial; (3) parse_verimon_results + parse_timelymon_results
now match on the parse result and WARN (capped at ORACLE_WARN_CAP=20 + summary) when a
line starting with '@' fails to parse, dropping it WHOLE rather than partially --
non-'@' lines (MonPoly headers/blanks) are still skipped quietly. Net: truncation is
now loud and whole-line, never a silent partial. Tests (csv_parser): 
parse_result_cst_rejects_truncated_verdict_line, parse_result_cst_accepts_wellformed_and_true
(incl. "true"), parse_verimon_results_drops_truncated_line_whole (end-to-end reader).
VERIFIED regression-clean: real oracle output fully consumes (0 truncation warnings
across baseline 30/30, neg_until grid 96/96, AVG/MED float family 6/6 -- Bug 9's
original trigger); full suite 518/0, replays 30/30. Whole of Bug 9 now closed.

## Bug 14 (FIXED 2026-07-24): unresolved-ts abort in the PAST-ONCE clean-up
Found while validating the prefix-free work: an independent reference oracle
flagged `A(x0,x1) AND (NOT (ONCE[2,7] B(x0,x1)))` as losing 56 timepoints of
verdicts at w4/w6 -- but the "missing verdicts" were TRUNCATED OUTPUT from a
worker abort (rc=134), reproducing ~4-12% of runs at w>1 (0% at w1).
ROOT CAUSE: `clean_up_0_b`/`clean_up_a_b` (past_once/overlap_free_sequence.rs
:491,:554,:562,:564) did `extract_ts(obs_seq.interval_at_capped(beta_tp,
frontier_tp)).unwrap()`. `extract_ts` returns None when that tp's timestamp is
not yet RESOLVED on this worker (a gap/Interval segment rather than a
Literal), which at w>1 happens routinely because clean-up can run before the
broadcast ts record has been folded in. The same function ALREADY guards the
frontier ts conservatively (`frontier_ts_opt.is_none() => return Keep`); the
per-beta lookups did not. Two more instances of the identical shape existed in
past_since/variant_0_b.rs:299 and past_neg_since/variant_0_b.rs:113 (predicate
context).
FIX (6 sites, conservative): an unresolved ts means we cannot PROVE the entry
is out of window, so defer -- `break` out of the prune scan in the loop
contexts, report not-expired in the predicate contexts -- instead of
unwrapping. GC-only: deferring collection can never drop live state, so
verdicts are unchanged (baseline 30/30 at w1 AND w6, suite 527/0, reference
oracle PASS for both the classical and pf paths).
VERIFIED: 0/200 aborts post-fix (pre-fix 4-12%). Locked as replay
`once-unresolved-ts-abort` (80 hammer runs at w4+w6) with fixture
data/Regression/once_unresolved_ts_abort.{sig,csv} -- DENSE ts ties (every 3rd
tp shares a ts) and a>0 are both load-bearing for the repro.
NOTE: the interval must have a>0 (clean_up_a_b) or hit the 0_b twin; the bug
predates the pf work entirely (reproduces on marker-free, watermark-only
traces) and was simply never exercised, since the differential harness had no
`AND NOT ONCE[a>0,b]` shape at w>1 on a tie-dense trace.

## Finding 15 (FIXED 2026-07-24): classical neg_until emitted DUPLICATE verdicts
Found by the pf differential: `(NOT A(x0,x1)) UNTIL[0,*) B(x0,x1)` on a
ts-tie-dense trace (data/Regression/once_unresolved_ts_abort.csv shape, h3
style) makes the CLASSICAL operator print the same (tp, tuple) verdict TWICE
on 3 of 120 timepoints; the prefix-free operator prints it once. Confirmed
which side is right by comparing DEDUPLICATED verdict sets: pf == classical as
a SET on 24/24 configs (4 neg shapes x 3 traces x w1/w4), so pf is correct and
the classical path is over-emitting.
This is the S1 bug class (already fixed once in
satisfaction_sequence/shared_functions.rs `merge_left`) at a different site:
MFOTL verdicts are a SET per timepoint, and relational `union` / joins have no
downstream (tp,tuple) dedup, so a duplicate can be double-counted by a parent
operator or aggregate. Only observed for the UNBOUNDED interval so far
(`[0,*)`); finite windows were duplicate-free in the same sweep.
ROOT CAUSE (located via delta-debugging to a 6-line trace, now
data/Regression/neg_until_dup_verdicts.csv): the operator emits absence ranges
per beta witness, and for an UNBOUNDED interval a LATER witness re-derives
positions an EARLIER witness already certified. `-m 1` shows it directly: the
same tuple got ranges `32-33` (witness at tp 34), `34` and then `32-50`
(witness at tp 51) -- overlapping, hence duplicates at 32, 33 and 34. Each
emission is individually correct; nothing filtered what had already been sent,
and `results` is drained per activation so the overlap crosses activations.
FIX: a per-tuple emitted-range filter at BOTH neg_until emission sites (the
insert_beta site and the sweep site), via the new `ElapsedSet::take_new(lo,hi)`
which records a range and returns only its not-yet-emitted sub-ranges. On the
repro `32-50` becomes `35-50`. Applied for all intervals (a no-op where no
re-derivation happens), so the emitted verdict SET is unchanged: classical ==
prefix-free as a set on h1/h3, baseline 30/30 at w1 AND w6, suite 527/0,
reference oracle PASS.
LOCKED: replay `neg-until-duplicate-verdicts` (asserts zero timepoints with a
repeated tuple) + fixture data/Regression/neg_until_dup_verdicts.{sig,csv}.
NOTE: the same re-derivation shape could exist in the classical neg_since
(past twin) -- not observed in these sweeps, worth a targeted check.
Note (2026-10-22): the fixture and the replay are removed. Its time points 0 to 29, 32, 33 and
35 to 50 have no facts and no timestamp, and the WATERMARK settles those below 40, so the trace
is outside the timestamp contract: every time point gets a timestamp, and none is settled before
it has one.

Note (2026-10-17), for the repros of Findings 16, 18, 19 and 19b below: they give time points
their timestamps with `>ELAPSED tp @ ts<` claims at tps that no fact line names. A claim carries
no timestamp any more and the monitor stops at that spelling with an error; written as
`>ELAPSED tp<` those tps have no timestamp, so the repros are kept as recorded and no longer
reproduce as stated. Under the timestamp contract (2026-10-21) every time point, data-empty ones
included, gets its timestamp before it is settled, so these repros are outside it; the source
counts such time points and warns at the end of the input.

## Findings 16-18 (FIXED 2026-07-25): three prefix-free neg-operator defects
Found by the new randomized identity soak `tools/pf_identity_soak.py`, which
compares pf against the classical (VeriMon-validated) path on random traces
with ts ties, plateaus, out-of-order arrival, permanent stragglers and UNDATED
tps. 32 of 240 cases diverged; all three defects were invisible to the
fixture-based `prefix-free-slice` replay because `pf_straggler.csv` gives every
tp both facts and an ELAPSED marker.
Comparison is on the (tp, tuple) SET: the `@ts` prefix records only WHEN a
timestamp became known, so a `@?` vs `@141` difference is not a verdict
difference. (0 of the 240 differed in the annotation alone.)

### Finding 16 -- neg_until dropped a witness whose window reached below the
lowest DATED tp (missing verdicts). 3-line repro:
    B, tp=1, ts=1, x0=3, x1=2
    >ELAPSED 20 @ 23<
    >ELAPSED 0 @ 0<
with `(NOT A(x0,x1)) UNTIL[1,6] B(x0,x1)`: classical gives `(3,2)` at tp 0, pf
gave nothing. ELAPSED 20 dates tp 20 BEFORE tp 0 is dated; the witness at tp 1
then looks fully resolved (`ts_map.first_key_value()` is tp 1, whose ts is
within the window), so it is dropped before tp 0 exists. Order matters: swap
the two ELAPSED lines and the bug disappears. This is the prefix assumption
re-entering through the back door -- "not in ts_map" was read as "does not
exist", which is exactly what prefix-free progress denies.

### Finding 17 -- both neg ops enumerated candidates over `ts_map`, so UNDATED
tps were never candidates (missing verdicts). 3-line repro:
    B, tp=21, ts=41, x0=0, x1=0
    A, tp=17, ts=38, x0=1, x1=2
    B, tp=24, ts=42, x0=4, x1=2
with `(NOT A(x0,x1)) UNTIL[1,6] B(x0,x1)`: classical gives `(4,2)` at tps 18,
19 and 20, pf gave nothing. Those tps have no facts and no ELAPSED, so no ts --
but they EXIST (positions are consecutive naturals) and monotone ts bounds each
one between its dated neighbours: ts(18..20) in [38, 41], so
ts(24) - ts(18..20) in [1, 4], wholly inside [1,6]. The verdict is decidable
without knowing the exact ts, which is what the classical operator does.
FIX: both candidate walks now iterate tp INDICES with a ts BAND per tp
(`[ts of nearest dated below, ts of nearest dated above]`); a band wholly inside
the window decides, a band straddling an endpoint is undecided. Bands only
tighten as dating arrives, so a decision taken here is stable. The until walk
descends to 0 or until the band is provably below the window; the since walk
ascends only to the highest DATED tp (tps above it are not known to exist and
stay with the existing `future_possible` rule).

### Finding 18 -- the neg GC live set was built from a CAPPED pending list, so
live alpha state was pruned and absence certified over it (SPURIOUS verdicts).
4-line repro:
    >ELAPSED 85 @ 141<
    A, tp=78, ts=131, x0=0, x1=1
    >ELAPSED 72 @ 118<
    B, tp=79, ts=132, x0=0, x1=1
with `(NOT A(x0,x1)) UNTIL[1,6] B(x0,x1)`: pf emitted `(0,1)` at tp 78 although
A(0,1) holds AT tp 78, so `NOT A` fails there and no verdict is due.
`EdgeElapse::pending_below` returns at most 64 un-elapsed tps ("caller only
needs the smallest few"). The GC live set is the union of the candidate ranges
of the un-elapsed beta positions, so truncating that list UNDER-approximates
live, hence OVER-approximates dead: tp 78 fell outside the truncated live set,
its alpha was pruned, and the witness at tp 79 then saw an empty absence range.
FIX: new `EdgeElapse::pending_ranges(upto)` returns the un-elapsed tps as
INTERVALS and is never truncated (the complement of prefix-union-explicit is a
handful of intervals whatever the trace length). Because `lc`/`uc` are monotone,
the union of the candidate ranges of every y in an interval [p,q] is exactly
[lc(ts_p), q] (until) / [p, uc(ts_q)] (since) -- one range per interval, so the
uncapped version is also CHEAPER than the per-tp enumeration it replaces.
`pending_below` is kept for the bounded candidate-iteration callers, where an
under-approximation is safe.
NOTE: a GC that under-approximates its live set produces WRONG OUTPUT, not just
extra memory. Any future live-set computation must be an over-approximation by
construction; caps and sampling belong on the dead side.

LOCKED: `prefix-free-identity-soak` (60 random traces) in
tools/regression_replays.sh, plus `prefix-free-bounded-state` which pins the
memory property the GC exists for. Post-fix: 640/640 random cases identical
across two seeds, suite 527/0, baseline 30/30 at w1 and w6, replays 35 ok / 0
FAIL, reference oracle ALL PASS.

## Finding 19 (PARTLY FIXED 2026-07-25): verdicts at UNDATED time-points
Widening `tools/pf_identity_soak.py` to every pf-eligible shape (both neg
operators incl. unbounded windows, the anti-join family, and all four fused
grouped aggregations) surfaced a class the fixture never had: an UNDATED tp, one
with no facts AND no elapse announcement, hence no timestamp. Such a tp still
EXISTS (positions are consecutive naturals) and is still a verdict POSITION.
2-line repro, `z <- SUM x0; x1 (ONCE[0,4] (B(x0,x1) AND (NOT C(x0,x1))))`:
    >ELAPSED 2 @ 1<
    B, tp=0, ts=0, x0=2, x1=1
classical gives `(2,1)` at tps 0, 1 and 2; pf gave it only at 0 and 2. tp 1 is
undated, but monotone ts bounds ts(1) in [0, 1], so the window content is
`{B(2,1)}` for either bound and the verdict is determined without knowing ts(1).

THE RULE (both paths agree on it where they implement it): a monitor with
incomplete knowledge must emit exactly what is determined under EVERY admissible
completion. For an undated tp that means every ts in its band.

FIXED: all six pf temporal/aggregation operators now enumerate verdict positions
over tp INDICES via the new `verdict_positions` helper, offering undated
positions at EOS with a stand-in ts, accepted when the window DESCRIPTOR agrees
at both ends of the band. The descriptor went through three versions, each
correcting a real over-strictness found by the soak:
  1. window BOUNDARIES -- too strict: a band can move a boundary across tps that
     carry no data at all.
  2. the window's data-carrying TPS -- still too strict: different tps can carry
     the SAME tuples (a MIN over `{2}` vs `{2, 2}` is the same verdict).
  3. the window's DISTINCT TUPLE SET -- what the verdict is actually a function
     of. This is the shipped version.
Also guarded: `w_lo > x` is reachable once x can be undated (its stand-in ts
comes from a dated tp ABOVE it), which panicked in `BTreeMap::range`. A dated x
always satisfies `w_lo <= x`, which is why it never fired before.
Result: 240/240 and 399/400 identical at two seeds, from 32/240 before this
session's fixes.

### 19a (MOOT on settled) -- pf temporal/agg ops are all-or-nothing per position
Note (2026-10-29): the prefix-free operators (`src/operators/prefix_free`,
`--prefix-free`) exist only on branch `prefix_free` (bedf7487); settled has
neither the module nor the flag, so 19a, Finding 20 and Finding 21 do not
apply to it.
When the band spans a window boundary the determined set can be a nonempty
PROPER SUBSET, and the classical agg emits it while pf skips the position.
3-line repro, `z <- SUM x0; x1 (ONCE[0,4] (B(x0,x1) AND (NOT C(x0,x1))))`:
    A, tp=23, ts=36, x0=0, x1=2
    B, tp=19, ts=32, x0=3, x1=2
    B, tp=18, ts=31, x0=0, x1=1
classical gives `(3,2)` at tps 20, 21, 22; pf gives nothing. Band for those tps
is [32, 36]; at ts=32 the window is tps 18-19 (groups x1=1 -> 0, x1=2 -> 3), at
ts=36 it is tp 19 alone (x1=2 -> 3). The intersection is `(3,2)`, determined
either way. FIX DESIGN: evaluate the body at BOTH band ends and emit the
intersection, instead of requiring the descriptors to be equal. Note the ts
intersection window (`[hi-b, lo-a]` for a past window) is a cheap SOUND
under-approximation but is not complete, because a tuple can be inside every
band window while sitting outside the intersection range. Affects the 6 ops in
`src/operators/prefix_free/mod.rs` reached via `verdict_positions`. Frequency:
~1% of random traces; needs a tp with neither facts nor elapse.

### OPEN 19b -- the CLASSICAL neg operator is incomplete at an undated tp below
the lowest dated tp. 2-line repro, `(NOT A(x0,x1)) UNTIL[1,6] B(x0,x1)`:
    B, tp=2, ts=2, x0=2, x1=2
    B, tp=1, ts=1, x0=3, x1=1
pf gives `(2,2)` at tp 0, classical gives nothing there. tp 0 is undated with
band [0, 1] (no dated tp below it, so 0 is the lower bound); the witness at tp 2
has ts 2, and ts(2) - ts(0) is in [1, 2] for EVERY admissible ts(0), so the
verdict is determined and pf is right. Confirmation: date tp 0 with
`>ELAPSED 0 @ 0<` and both paths agree, emitting `(2,2)` and `(3,1)`. This is a
defect in the SHIPPED DEFAULT path, not in pf. It is the mirror of 19a: pf's neg
walk implements the determined-set rule per candidate and so is MORE complete
than classical here, while pf's agg ops are LESS complete.

## Finding 20 (OPEN 2026-07-25, MOOT on settled): neg_since_pf emits an intermittent SPURIOUS verdict at w>1
Note (2026-10-29): `neg_since_pf` is a prefix-free operator, which exists only on
branch `prefix_free` (see the note at 19a).
Found by settling a soak flake rather than dismissing it. A `pf_identity_soak.py` run had
reported one divergence that did not recur on the next two runs, and 30 hammer runs of that
trace were deterministic, so it looked environmental. It is not.

REPRO (5% at w4, preserved as data/OpenBugs/neg_since_pf_w4_spurious.{csv,txt}):
    ./target/release/timelymon '(NOT A(x0,x1)) SINCE [1,6] B(x0,x1)' \
      data/OpenBugs/neg_since_pf_w4_spurious.csv \
      -s data/Regression/pf_straggler.sig -w 4 -m 0 --prefix-free
Run it in a loop and compare the verdict SET across runs. Measured, 60 runs per configuration:
  * w4: 57 runs agree, 3 runs additionally emit `(3,0)` at tp 52
  * w6: 57 agree, 2 emit `(3,0)` at tp 52, 1 emits `(2,0)` at tp 50 instead
  * w8: 60/60 agree (not triggered in this sample)
  * w1: deterministic in 15+ runs
The classical path NEVER emits the extra verdict (40/40 at w4), and the pf path's own modal
answer agrees with classical, so the extra verdict is spurious and the defect is in the pf path.
It is always ADDITIVE: no run was ever missing a verdict, and the spurious tuple is not fixed
(two different ones observed), so this is not a stuck constant.

WHY IT LOOKED ENVIRONMENTAL, AND HOW IT WAS PINNED. Three instruments, in order:
 1. The unpropagated-panic hypothesis is REFUTED, not merely unconfirmed: `main()` aborts on any
    panic from a `timely:work*` thread (src/bin/main.rs:193-202) and timely names every worker
    thread `timely:work-{index}` (timely_communication-0.29.0/src/initialize.rs:384), with
    `Config::process` running ALL workers on such threads. A worker panic therefore always
    yields a nonzero exit code and can never present as rc 0 with truncated output.
 2. SELF-DETERMINISM, which needs no oracle: `SOAK_DETERMINISM=k` runs each configuration k
    times and compares it to itself, attributing any disagreement to classical or to pf. This
    is what caught it; the differential alone cannot, because a 5%-rate divergence looks like a
    flake and its trace re-runs clean far more often than not.
 3. Self-describing artifacts: a divergence now writes `pf_soak_diff_<i>.txt` with the per-tp
    symmetric difference, both verdict totals, and the SUBSET relation. A strict subset on one
    side is the signature of truncation; a two-sided difference is a semantic disagreement.
    All six divergences in a 1200-case sweep were strictly one-sided, which is what allowed
    four of them to be classified as known Finding 19a and two as the Finding 19b direction.

LEADING HYPOTHESIS, NOT VERIFIED. The absence gate certifies over `alpha_edge.split_range(...)`,
and a tp confirms on `received == sum` (exact equality) in `EdgeElapse::poll`
(src/operators/prefix_free/mod.rs:89-104). If an announced per-target `sum` can ever UNDERCOUNT
what that worker will actually receive, the tp confirms while alpha data for it is still in
flight, and absence is then certified over an incomplete alpha set, which produces exactly an
additive spurious verdict. Note this is the same FAMILY as Finding 18 (absence certified over
alpha state that was not there) but a different trigger: timing rather than a capped live set.
Worth checking first: the annotator increments `per_target` per DEDUPED tuple
(mod.rs:235-255) while `expected`/`raw_count` are RAW fact counts, and the data and marker
outputs travel different paths (`strip_tags` vs `route_markers`).

NEXT STEP. Instrument the emission site in `neg_since_pf` to log `(witness y, position x, key)`
plus the alpha edge's `prefix`/`explicit`/`received`/`pending` at the moment of a spurious
emission, run the w4 loop until it fires, and compare against a clean run. The 5% rate makes
this practical. Do NOT gate a replay on this until the rate is understood; use the hammer above.

## Finding 21 (OPEN 2026-07-29, MOOT on settled): ONE EMPTY time-point permanently disables GC in the contig_ts operators
Note (2026-10-29): `contig_ts` lives in the prefix-free operators, which exist
only on branch `prefix_free` (see the note at 19a).
Found while detailing the "step 0" undated-time-point decision. This is not a future concern for
the interval-order port; it is a live defect in the shipped prefix-free path, reachable on an
ORDINARY watermark trace with no ELAPSED marker anywhere.

MECHANISM. `contig_ts` is a CONTIGUOUS DATED prefix: `while ts_map.contains_key(&contig_ts) {
contig_ts += 1 }` (prefix_free/mod.rs:2129 and five twins). `ts_map` is fed only from timestamps
the monitor has actually seen: a fact carries its own ts, and an ELAPSED marker dates only its two
ENDPOINTS (src/bin/main.rs, the ParserReturn::Elapsed arm; since 2026-10-17 a marker gives no
timestamp at all). A time-point with NO FACTS is therefore
never dated, so `contig_ts` stops at it and never advances again. It then gates, forever:
  * verdict emission  -- `let limit = if eos { usize::MAX } else { contig_ts }` (mod.rs:2141)
  * the capability floor -- `beta_edge.prefix.min(min_open).min(contig_ts)` (mod.rs:2284)
  * BOTH GC predicates -- `dead_past_tps` (mod.rs:444) and `dead_future_tps` (mod.rs:477)
Empty time-points are legal MFOTL: a trace is a sequence of (tau, D) and D may be empty.

MEASURED, peak retained tps on a watermark-only trace where exactly ONE time-point (tp 2) has no
facts, versus the same trace with facts everywhere:

| shape | all tps dated | one empty tp |
|---|---|---|
| `SUM .. ONCE[0,4] B` (once_agg) | 5 | 1499 |
| `SUM .. EVENTUALLY[0,4] B` (eventually_agg) | 5 | 1499 |
| `A AND NOT ONCE[0,3] B` (once_pf) | 4 | 1499 |
| `A AND NOT EVENTUALLY[0,3] B` (eventually_pf) | 4 | 1499 |
| `A AND NOT B` (anti_join) | 2 | 2 |
| `(NOT A) SINCE[0,4] B` (neg_since) | 10 | 10 |

Flat becomes exactly linear in trace length. The anti-join and the negative operators are immune
because they do not consult `contig_ts`. `since_agg_pf` and `until_agg_pf` were not measured but
use the same gate (mod.rs:2760, 3163), so assume they are affected until checked.

NOT A CORRECTNESS BUG, which is why nothing caught it: the emitted verdict SET is identical to the
classical path (120 = 120 on the repro), because EOS releases everything. It is a memory and
latency defect. The identity soak compares final verdict sets and is structurally blind to it, and
`prefix-free-bounded-state` uses fixtures in which every time-point carries facts.

BEARING ON THE PORT. This is the same root cause as the step-0 decision: settledness and DATING are
independent, and the code treats "absent from ts_map" as a blocking unknown. Under the interval
order the same gate becomes a permanently held capability island, so the port makes the symptom
worse, not better. Fixing it needs the same choice: either decide undated positions by their ts
BAND (tau is monotone in tp, so an undated tp is bounded by its dated neighbours), or make the
input protocol date every settled tp.

CHEAP MITIGATION WORTH DOING FIRST, independent of that choice: `contig_ts` is used as a proxy for
"dating is complete below here", but the operators only ever need to know whether a SPECIFIC
position is dated. Replacing the contiguous scalar with a per-position query, or advancing
`contig_ts` past tps that are known SETTLED-and-empty, restores GC without touching semantics.
Add a regression check on the bounded-state harness with an empty time-point in the fixture.

Note (2026-10-21): the timestamp contract is the second fix option above. Every time point,
empty ones included, gets its timestamp before it is settled (a timestamp line `tp=x, ts=y`
gives an empty one its timestamp); a time point that never gets one is input outside the
contract, which the source counts and warns about at the end of the input.
