#!/bin/zsh
# Deterministic regression replays for the 2026-07-15 future-UNTIL
# domain-confusion fixes (see data/OpenBugs/README.md).
# Run from the repo root. Exits nonzero on any FAIL, panic, or hang.
set -u
cd "$(dirname "$0")/.."
V=./target/release/verify
OB=data/OpenBugs
S="data/Linear/sig.sig"
rc=0

check() { # name, expected_pass_count, cmd...
  local name=$1 expect=$2; shift 2
  local out; out=$(timeout 120 "$@" 2>&1)
  local pass fail panic
  pass=$(print -r -- "$out" | grep -c '\[PASS\]')
  fail=$(print -r -- "$out" | grep -c '\[FAIL\]')
  panic=$(print -r -- "$out" | grep -c 'panicked')
  if (( fail > 0 || panic > 0 || pass < expect )); then
    print "FAIL  $name :: PASS=$pass FAIL=$fail panics=$panic (expected PASS>=$expect)"
    rc=1
  else
    print "ok    $name"
  fi
}

check "bug1-fail1-replay" 1 $V --formula 'A(x0,x1) UNTIL [1,7] B(x0,x1)' --sig $S \
  --log $OB/t3_ties.csv --modes delay --step-batch 1 --worker 1 \
  --replay-order $OB/fail1_t3ties_delay.order
check "bug1-fail2-replay" 1 $V --formula 'A(x0,x1) UNTIL [1,*) B(x0,x1)' --unbounded-as auto \
  --sig $S --log $OB/q0.csv --modes delay --step-batch 1 --worker 1 \
  --replay-order $OB/fail2_q0_delay.order
check "bug1-fail3-replay" 1 $V --formula 'A(x0,x1) UNTIL [1,*) B(x0,x1)' --unbounded-as auto \
  --sig $S --log $OB/q4.csv --modes delay --step-batch 1 --worker 1 \
  --replay-order $OB/fail3_q4_delay.order
check "bug1-fail4-replay" 1 $V --formula 'A(x0,x1) UNTIL [1,*) B(x0,x1)' --unbounded-as auto \
  --sig $S --log $OB/q4.csv --modes delay --step-batch 1 --worker 1 \
  --replay-order $OB/fail4_q4_delay.order
check "bug2-oooepoch-4208" 5 $V --formula 'A(x0,x1) UNTIL [2,5] B(x0,x1)' --sig $S \
  --log $OB/t3_ties.csv --modes ooo-epoch --worker 1 --runs 5 --keep-going --seed 4208
check "bug2-delay-sb1-5150" 5 $V --formula 'A(x0,x1) UNTIL [1,7] B(x0,x1)' --sig $S \
  --log $OB/t3_ties.csv --modes delay --step-batch 1 --runs 5 --seed 5150 --worker 1 --keep-going
check "bug2-delay-sb2-5150" 5 $V --formula 'A(x0,x1) UNTIL [1,7] B(x0,x1)' --sig $S \
  --log $OB/t3_ties.csv --modes delay --step-batch 2 --runs 5 --seed 5150 --worker 1 --keep-going


# Bug 3 (2026-07-15 evening): variant_a_inf OOO — fixed
# (associated_lower_bound_ts pinned-gap retreat + unpark_sats guard inversion).
# --step-batch 1 is REQUIRED: default batching coalesces frontier advances and
# the tiny repros go green regardless of the fix.
check "bug3-ainf-missing" 1 $V --formula 'A(x0,x1) SINCE [2,*) B(x0,x1)' --unbounded-as auto \
  --sig $S --log $OB/t11_rand.csv --modes ooo-tuple --worker 1 --step-batch 1 \
  --replay-order $OB/since_ainf_missing.order
check "bug3-ainf-spurious" 1 $V --formula 'A(x0,x1) SINCE [2,*) B(x0,x1)' --unbounded-as auto \
  --sig $S --log $OB/t11_rand.csv --modes ooo-tuple --worker 1 --step-batch 1 \
  --replay-order $OB/since_ainf_spurious.order
check "bug3-min-missing" 1 $V --formula 'A(x0,x1) SINCE [2,*) B(x0,x1)' --unbounded-as auto \
  --sig $S --log $OB/m_a12_15.csv --modes ooo-tuple --worker 1 --step-batch 1 \
  --replay-order $OB/m_a12_15.order
check "bug3-min-spurious" 1 $V --formula 'A(x0,x1) SINCE [2,*) B(x0,x1)' --unbounded-as auto \
  --sig $S --log $OB/sp_m2.csv --modes ooo-tuple --worker 1 --step-batch 1 \
  --replay-order $OB/sp_m2.order

# Bug 4 (2026-07-15 evening): neg_since frontier jumps — fixed
# (fixpoint rescan in compute_beta_neg_0/_a when merges swallow pending updates).
check "bug4-t12min-reverse" 1 $V --formula '(NOT A(x0,x1)) SINCE [0,7] B(x0,x1)' \
  --sig $S --log $OB/t12_min.csv --modes reverse --worker 1
check "bug4-noA3-reverse" 6 $V --formula '(NOT A(x0,x1)) SINCE [0,7] B(x0,x1)' \
  --sig $S --log $OB/t12_noA3.csv --modes reverse --runs 6 --worker 1 --keep-going
check "bug4-t11rand-reverse" 3 $V --formula '(NOT A(x0,x1)) SINCE [0,7] B(x0,x1)' \
  --sig $S --log $OB/t11_rand.csv --modes reverse --runs 3 --worker 1 --keep-going


# Bugs 5a/5b/6 (2026-07-16): agg family — fixed
# (merge_one displaced-old endpoint; cap-drop guards missing frontiers;
# until_agg downgrade past parked aggregates). --step-batch 1 load-bearing.
check "bug5a-once-agg-replay" 1 $V --formula 'z <- SUM x; y (ONCE [2,6] A(x,y))' \
  --sig $S --log data/Aggregation/agg_ab_small.csv --modes ooo-tuple --step-batch 1 \
  --worker 1 --replay-order data/Aggregation/once_agg_ab_oootuple.order
check "bug5b-since-agg-reverse" 5 $V --formula 'z <- SUM x; y (B(x,y) SINCE [2,6] A(x,y))' \
  --sig $S --log data/Aggregation/agg_ab_small.csv --modes reverse --runs 5 \
  --worker 1 --step-batch 1 --keep-going
check "bug6-until-agg-reverse" 5 $V --formula 'z <- SUM x; y (B(x,y) UNTIL [2,6] A(x,y))' \
  --sig $S --log data/Aggregation/agg_ab_small.csv --modes reverse --runs 5 \
  --worker 1 --step-batch 1 --keep-going

# Bug 8 (2026-07-17): fused anti-join w4 capability-vs-parking race — fixed
# (parked-floor clamp on the downgrade in merged_anti_join.rs). Pre-fix a
# worker panicked in delayed() and the survivors wedged into a permanent
# 0-CPU hang (~5% of runs on this 5-line minimal trace, timing-dependent, so
# hammer it). The worker-panic abort hook turns a regressed run into a fast
# crash; any nonzero exit here is a failure.
bug8_bad=0
for _i in {1..60}; do
  timeout 15 ./target/release/timelymon \
    'B(x0,x1) AND (NOT (EVENTUALLY [1,7] A(x0,x1)))' --merged-connectives \
    data/Regression/anti_event_cap_race_w4.csv -s $S -m 3 -w 4 -S 1 -t 0 \
    >/dev/null 2>&1 || (( bug8_bad++ ))
done
if (( bug8_bad > 0 )); then
  print "FAIL  bug8-antijoin-cap-race-w4 :: $bug8_bad/60 runs crashed or hung"
  rc=1
else
  print "ok    bug8-antijoin-cap-race-w4 (60 hammer runs)"
fi

# Bug: LETPAST agg emission aborted the worker with a backward capability
# delay (TimePoint(4)->TimePoint(3)) for a reversed-attr SINCE aggregate --
# the retained cap sits at tp+off_set but a released aggregate range starts at
# tp. Forward-only clamp on the emission session (past_operators.rs, 5 sites).
# These run the release binary directly (a panicking worker aborts => nonzero).
b12_lp=0
for shape in "z <- SUM x; y (C(y,x) SINCE [2,6] A(x,y))" "z <- SUM x; y (ONCE [2,6] C(y,x))"; do
  for w in 1 4; do
    timeout 60 ./target/release/timelymon "LETPAST rec(z,y) = ($shape) IN rec(z,y)" \
      data/Regression/letpast_agg_cap_abort.csv -s $S -m 3 -w $w -S 1 >/dev/null 2>&1 || (( b12_lp++ ))
  done
done
if (( b12_lp > 0 )); then
  print "FAIL  letpast-agg-cap-abort :: $b12_lp/4 runs aborted"
  rc=1
else
  print "ok    letpast-agg-cap-abort"
fi

# R3 (2026-07-21): base anti_join reorder used a forward gather where the
# inverse (scatter) is required, so shared-variable permutations with a cycle of
# length >= 3 (e.g. A(x0,x1,x2) AND NOT B(x1,x2,x0), rhs order [2,0,1]) mismatched
# the beta lookup key -> negation silently missed -> a killed alpha was wrongly
# emitted. Two checks: (a) a VeriMon differential on a richer 6-tp trace across
# delivery modes, and (b) a standalone hand-derived grep that needs no oracle.
check "antijoin-3cycle-diff" 6 $V --formula 'A(x0,x1,x2) AND NOT B(x1,x2,x0)' \
  --sig data/Regression/sig3_cycle.sig --log data/Regression/anti_join_3cycle_rich.csv \
  --modes in-order,reverse,ooo-tuple --step-batch 1 --worker 1 --runs 2 --keep-going
# R2/R4 (2026-07-21): the merged (--merged-connectives) twins carried the same
# reorder class. merged_anti_join stashed the rhs under its raw key while the
# alpha side looked it up in canonical (LHS-shared-var) order -> a swapped-order
# NOT side (B(x1,x0)) mismatched and the negation missed. merged_union's rhs
# TIME-UPDATE path stashed/emitted under the raw rhs key (its data path already
# reordered) -> the same tuple under two stash keys (duplicate verdicts) and
# columns emitted transposed. VeriMon differentials on a swapped-var repro:
check "merged-antijoin-reorder-r2" 3 $V --merged-connectives \
  --formula '(ONCE[0,3] A(x0,x1)) AND NOT (ONCE[0,3] B(x1,x0))' \
  --sig $S --log data/Regression/merged_swap.csv \
  --modes in-order,reverse,ooo-tuple --step-batch 1 --worker 1
check "merged-union-reorder-r4" 3 $V --merged-connectives \
  --formula '(ONCE[0,3] A(x0,x1)) OR (ONCE[0,3] B(x1,x0))' \
  --sig $S --log data/Regression/merged_swap.csv \
  --modes in-order,reverse,ooo-tuple --step-batch 1 --worker 1

# neg_until straddling-betas OOO (2026-07-21, found by coverage_fuzz.py): the
# find_neighbours_sat_a/_0 len==1 shortcut ordered the lone entry by output-space
# lowest_out instead of its beta-tp range (as its own binary search does), so two
# betas straddling the window -- one just below the lower bound, one just above the
# upper -- had their output ranges merged ACROSS the real gap, emitting a spurious
# verdict in the timepoint between them. Only surfaced once both straddling betas
# were parked (delivery-order dependent). Fixed in future_ + past_shared_functions
# (dual for neg_since). VeriMon differential across every delivery mode; the OOO
# modes (reverse/ooo-tuple/ooo-epoch) are the ones that failed pre-fix.
check "neguntil-straddle-ooo" 5 $V --formula '(NOT A(x0,x1)) UNTIL [3,7] B(x0,x1)' \
  --sig $S --log data/Regression/neguntil_straddle_ooo.csv \
  --modes in-order,reverse,ooo-tuple,ooo-epoch,delay --step-batch 1 --worker 1

# LETPAST differential coverage (2026-07-21): VeriMon oracles LETPAST verbatim
# (verify passes the formula through), so these are TRUE differentials, not just
# self-consistency. Non-aborting matching-attr forms across aggregators/windows,
# all delivery modes at w1 plus one multi-worker check. The reversed-attr abort
# shape is covered separately by letpast-agg-cap-abort.
check "letpast-sum-since-diff" 5 $V \
  --formula 'LETPAST rec(z,y) = (z <- SUM x; y (B(x,y) SINCE [2,6] A(x,y))) IN rec(z,y)' \
  --sig $S --log data/Regression/letpast_cov.csv \
  --modes in-order,reverse,ooo-epoch,ooo-tuple,delay --step-batch 1 --worker 1
check "letpast-cnt-once-diff" 5 $V \
  --formula 'LETPAST rec(z,y) = (z <- CNT x; y (ONCE [2,6] A(x,y))) IN rec(z,y)' \
  --sig $S --log data/Regression/letpast_cov.csv \
  --modes in-order,reverse,ooo-epoch,ooo-tuple,delay --step-batch 1 --worker 1
check "letpast-med-since-diff" 5 $V \
  --formula 'LETPAST rec(z,y) = (z <- MED x; y (B(x,y) SINCE [2,6] A(x,y))) IN rec(z,y)' \
  --sig $S --log data/Regression/letpast_cov.csv \
  --modes in-order,reverse,ooo-epoch,ooo-tuple,delay --step-batch 1 --worker 1
check "letpast-cnt-once-w4" 3 $V \
  --formula 'LETPAST rec(z,y) = (z <- CNT x; y (ONCE [2,6] A(x,y))) IN rec(z,y)' \
  --sig $S --log data/Regression/letpast_cov.csv \
  --modes in-order,reverse,ooo-tuple --step-batch 1 --worker 4

# LETPAST cycles through the RELATIONAL operators (2026-08-25). Each of these
# ratcheted to a timeout before the operators took a time input: an operator on
# the cycle reads its own published capability, reflected back through
# `connect_loop` and raised by the guard's `By(1)`, so its owed tail chased
# itself one time-point per activation for ever (millions of SETTLED lines on a
# 24-time-point trace). The time stream is the only non-circular authority on
# which time-points exist, and a claim above the last of them is vacuous.
check "letpast-antijoin-loop-on-alpha" 5 $V \
  --formula 'LETPAST rec(x,y) = (ONCE[1,5] ((rec(x,y) OR A(x,y)) AND (NOT B(x,y)))) IN rec(x,y)' \
  --sig $S --log data/Regression/letpast_cov.csv \
  --modes in-order,reverse,ooo-epoch,ooo-tuple,delay --step-batch 1 --worker 1
check "letpast-antijoin-loop-on-negated" 5 $V \
  --formula 'LETPAST rec(x,y) = (ONCE[1,5] (A(x,y) AND (NOT rec(x,y)))) IN rec(x,y)' \
  --sig $S --log data/Regression/letpast_cov.csv \
  --modes in-order,reverse,ooo-epoch,ooo-tuple,delay --step-batch 1 --worker 1
check "letpast-crossproduct-on-cycle" 5 $V \
  --formula 'LETPAST rec(x,y) = (ONCE[1,5] (EXISTS u. (EXISTS v. ((rec(x,y) OR A(x,y)) AND B(u,v))))) IN rec(x,y)' \
  --sig $S --log data/Regression/letpast_cov.csv \
  --modes in-order,reverse,ooo-epoch,ooo-tuple,delay --step-batch 1 --worker 1

# With BOTH anti-join operands on the cycle there is no off-cycle input to
# conclude from, so the quiescent teardown can never fire and the time-domain
# bound is the sole thing that ends the ratchet.
check "letpast-antijoin-both-on-cycle" 5 $V \
  --formula 'LETPAST rec(x,y) = (ONCE[1,5] ((rec(x,y) OR A(x,y)) AND (NOT (rec(x,y) OR B(x,y))))) IN rec(x,y)' \
  --sig $S --log data/Regression/letpast_cov.csv \
  --modes in-order,reverse,ooo-epoch,ooo-tuple,delay --step-batch 1 --worker 1

# merge_left dropping everything below the predecessor (2026-08-25). A `new`
# range starting BELOW the interval it merges with lost [new.min, pred.min-1]
# from the sequence STATE as well as from the returned delta, so a union
# dedup-relaying two producers silently swallowed time-points and the anti-join
# downstream read the gap as "the negated side does not hold here". The trigger
# is arrival ORDER, not the formula: `NOT (rec OR B)` passed at one worker and
# failed at six, while the operand swap `NOT (B OR rec)` failed at one. Pin
# both orders at both worker counts. The exhaustive reference tests
# `insert_matches_set_union_exhaustively` and
# `multi_range_insert_matches_set_union_exhaustively` cover the data structure
# itself; these cover the path that surfaced it.
# FUSED AGGREGATION on the cycle with a negation under it (2026-08-25). The
# cycle twins published `safe_floor.or(parked_after)`, so the parked position was
# consulted only once the time side had drained. Release on a cycle is deferred
# to quiescence, so almost everything is unreleased for almost the whole run, and
# the published floor walked straight past it. `cover_target` then found no
# element covering the emission and fell back to its clamp -- a waiver whose
# soundness condition is that "the stream's consumers are terminal", which on a
# LETPAST cycle they are not. The relabelled batch (a tp-2 verdict stamped tp 23)
# reached a `prev` declaring `By(1)`, which derived a time below its own
# capability and aborted the worker inside timely. First shape hung, second
# aborted; both at 1 and 4 workers.
for w in 1 4; do
  check "letpast-agg-over-antijoin-neg-rec-w$w" 4 $V \
    --formula 'LETPAST rec(z,y) = (z <- CNT x; y (ONCE [1,5] (A(x,y) AND (NOT rec(x,y))))) IN rec(z,y)' \
    --sig $S --log data/Regression/letpast_cov.csv \
    --modes in-order,reverse,ooo-epoch,ooo-tuple --step-batch 1 --worker $w --run-timeout 40
  # The wrong-VALUES half of the same defect: the fused OnceAgg emitted
  # systematically incorrect aggregates rather than hanging. Needs the
  # 300-timepoint log; the 24-timepoint one masks it at 1 worker.
  check "letpast-agg-union-neg-values-w$w" 3 $V \
    --formula 'LETPAST rec(z,y) = (z <- CNT x; y (ONCE [1,5] ((A(x,y) OR rec(x,y)) AND (NOT C(x,y))))) IN rec(z,y)' \
    --sig $S --log $OB/t11_rand.csv \
    --modes in-order --runs 3 --step-batch 1 --worker $w --run-timeout 60
  check "letpast-agg-neg-prev-rec-w$w" 4 $V \
    --formula 'LETPAST rec(z,y) = (z <- CNT x; y (ONCE [1,5] (A(x,y) AND (NOT (PREVIOUS [1,5] rec(x,y)))))) IN rec(z,y)' \
    --sig $S --log data/Regression/letpast_cov.csv \
    --modes in-order,reverse,ooo-epoch,ooo-tuple --step-batch 1 --worker $w --run-timeout 40
done

# NEGATED SINCE on the cycle (2026-08-25). neg_since folded ALL THREE inputs
# into the owed open tail, with no branch that kept a feedback port out of it
# and no mint-at-arrival, unlike the since pair it is otherwise a copy of. On a LETPAST
# cycle the rhs IS the feedback edge, so the owed floor became
# min(time, lhs, our-own-output-raised-by-By(1)) and could never advance: a
# deadlock, not a ratchet. Every shape below aborted at exit 134 with no verdicts
# at 1 and 4 workers against a healthy 198-tuple oracle. The last one is an
# aggregation that INHERITED the deadlock, because the planner never fuses a
# negated SINCE and the plain Aggregation arm just sits on top of neg_since.
for w in 1 4; do
  check "letpast-negsince-rec-in-beta-w$w" 4 $V \
    --formula 'LETPAST rec(x,y) = ((B(x,y)) OR ((NOT A(x,y)) SINCE [1,5] rec(x,y))) IN rec(x,y)' \
    --sig $S --log data/Regression/letpast_cov.csv \
    --modes in-order,reverse,ooo-epoch,ooo-tuple --step-batch 1 --worker $w --run-timeout 40
  check "letpast-negsince-rec-via-union-w$w" 4 $V \
    --formula 'LETPAST rec(x,y) = ((NOT A(x,y)) SINCE [1,5] ((B(x,y)) OR (rec(x,y)))) IN rec(x,y)' \
    --sig $S --log data/Regression/letpast_cov.csv \
    --modes in-order,reverse,ooo-epoch,ooo-tuple --step-batch 1 --worker $w --run-timeout 40
  check "letpast-negsince-unbounded-w$w" 4 $V \
    --formula 'LETPAST rec(x,y) = ((B(x,y)) OR ((NOT A(x,y)) SINCE [1,*) rec(x,y))) IN rec(x,y)' \
    --sig $S --log data/Regression/letpast_cov.csv \
    --modes in-order,reverse,ooo-epoch,ooo-tuple --step-batch 1 --worker $w --run-timeout 40
  check "letpast-agg-over-negsince-w$w" 2 $V \
    --formula 'LETPAST rec(z,y) = (z <- CNT x; y ((NOT B(x,y)) SINCE [1,5] (A(x,y) OR rec(x,y)))) IN rec(z,y)' \
    --sig $S --log data/Regression/letpast_cov.csv \
    --modes in-order,reverse --step-batch 1 --worker $w --run-timeout 40
done

# LET-ALIASED feedback (2026-08-25). The router classified an operand by its
# base predicates, so binding the recursion to a plain LET name and using
# the alias hides the cycle from the router: the off-cycle anti-join or cross
# product is installed on the feedback edge, where it has neither the quiescent
# teardown nor the domain ceiling, and its owed tail chases its own reflected
# capability for ever. Before the fix each of these aborted at exit 134 with
# "not making progress", at BOTH worker counts, while the alias-free twin
# finished in 3ms against an identical oracle. The alias is semantically inert,
# which is exactly what makes it a good regression: any routing change that
# stops propagating cycle taint through LET brings the hang straight back.
# `OR (BB(x,y))` only gives the LET alpha an inferable signature; BB has no
# facts in this log.
for w in 1 4; do
  check "letpast-alias-loop-on-alpha-w$w" 4 $V \
    --formula 'LETPAST rec(x,y) = (B(x,y)) OR (LET q(x,y) = ((PREVIOUS [1,5] rec(x,y)) OR (BB(x,y))) IN ((q(x,y)) AND (NOT A(x,y)))) IN rec(x,y)' \
    --sig $S --log data/Regression/letpast_cov.csv \
    --modes in-order,reverse,ooo-epoch,ooo-tuple --step-batch 1 --worker $w --run-timeout 45
  check "letpast-alias-loop-on-negated-w$w" 4 $V \
    --formula 'LETPAST rec(x,y) = (B(x,y)) OR (LET q(x,y) = ((PREVIOUS [1,5] rec(x,y)) OR (BB(x,y))) IN ((A(x,y)) AND (NOT q(x,y)))) IN rec(x,y)' \
    --sig $S --log data/Regression/letpast_cov.csv \
    --modes in-order,reverse,ooo-epoch,ooo-tuple --step-batch 1 --worker $w --run-timeout 45
  check "letpast-alias-crossproduct-w$w" 4 $V \
    --formula 'LETPAST rec(x,y) = (B(x,y)) OR (LET q(x,y) = ((PREVIOUS [1,5] rec(x,y)) OR (BB(x,y))) IN (EXISTS u. (EXISTS v. ((q(x,y)) AND (A(u,v)))))) IN rec(x,y)' \
    --sig $S --log data/Regression/letpast_cov.csv \
    --modes in-order,reverse,ooo-epoch,ooo-tuple --step-batch 1 --worker $w --run-timeout 45
done

# The SAME defect with no LETPAST anywhere: an ordinary union relaying two
# producers under out-of-order arrival. `ONCE` emits spanning ranges that can
# start below time-points the base predicate already left in the union's dedup
# stash, which is exactly the straddle `merge_left` mishandled. Both directions
# of the damage are pinned, because they look nothing alike downstream: the
# union path LOSES verdicts (the swallowed time-points never leave the union),
# while the anti-join path GAINS them (the hole reads as "the negated side does
# not hold here"). At c2d930e1 these seeds produced 5, 5 and 5 failing runs out
# of 10; a sweep of 8 shapes x 24 runs failed on 6 shapes at both 1 and 4
# workers, so this was not a corner.
check "union-ooo-relay-w4" 10 $V \
  --formula '(ONCE[0,5] A(x0,x1)) OR B(x0,x1)' \
  --sig $S --log $OB/t11_rand.csv \
  --modes ooo-tuple,delay --runs 5 --seed 4208 --step-batch 1 --worker 4 --keep-going
check "antijoin-over-ooo-union-w4" 10 $V \
  --formula 'A(x0,x1) AND (NOT (B(x0,x1) OR (ONCE[0,5] A(x0,x1))))' \
  --sig $S --log $OB/t11_rand.csv \
  --modes ooo-tuple,delay --runs 5 --seed 4208 --step-batch 1 --worker 4 --keep-going
check "join-over-ooo-union-w4" 10 $V \
  --formula '((ONCE[0,5] A(x0,x1)) OR B(x0,x1)) AND A(x0,x1)' \
  --sig $S --log $OB/t11_rand.csv \
  --modes ooo-tuple,delay --runs 5 --seed 4208 --step-batch 1 --worker 4 --keep-going

for w in 1 4; do
  check "union-feedback-beta-rec-first-w$w" 5 $V \
    --formula 'LETPAST rec(x,y) = (ONCE[1,5] (A(x,y) AND (NOT (rec(x,y) OR B(x,y))))) IN rec(x,y)' \
    --sig $S --log data/Regression/letpast_cov.csv \
    --modes in-order,reverse,ooo-epoch,ooo-tuple,delay --step-batch 1 --worker $w
  check "union-feedback-beta-rec-second-w$w" 5 $V \
    --formula 'LETPAST rec(x,y) = (ONCE[1,5] (A(x,y) AND (NOT (B(x,y) OR rec(x,y))))) IN rec(x,y)' \
    --sig $S --log data/Regression/letpast_cov.csv \
    --modes in-order,reverse,ooo-epoch,ooo-tuple,delay --step-batch 1 --worker $w
done

# MULTI-WORKER VeriMon rows (2026-08-01). Every w4-only failure class this
# campaign hit -- the until_agg duplicate, the tail-suffix loss, the prev
# fallback's verdict loss -- was invisible to single-worker differentials. The
# prev-over-aggregation composition is the canonical reproducer: it crashed,
# then lost a verdict at w4 only, and now gates the producer/consumer
# capability contract end to end.
check "prev-over-agg-w4" 3 $V \
  --formula 'PREVIOUS [0,5] (z <- CNT x; y (EVENTUALLY [2,6] A(x,y)))' \
  --sig $S --log data/OpenBugs/t11_rand.csv \
  --modes in-order,reverse,ooo-epoch --step-batch 1 --worker 4
check "until-agg-rulefloor-w4" 3 $V \
  --formula 'z <- CNT x; y (B(x,y) UNTIL [0,6] A(x,y))' \
  --sig $S --log data/OpenBugs/t11_rand.csv \
  --modes in-order,reverse,ooo-epoch --step-batch 1 --worker 4
check "eventually-agg-rulefloor-w4" 3 $V \
  --formula 'z <- SUM x; y (EVENTUALLY [2,6] A(x,y))' \
  --sig $S --log data/OpenBugs/t11_rand.csv \
  --modes in-order,reverse,ooo-epoch --step-batch 1 --worker 4

# PLANE-DIVERGENCE rows (2026-08-02). A nested formula puts a LAGGING subformula
# under a three-plane operator, so the islands of one input plane sit above the
# tail of another -- the shape that exposed the settled_regions over-claim, and
# the shape no other row in this file builds (measured: 29 clamp events at w1,
# 1423 at w4, against 0 for every pre-existing configuration).
check "plane-divergence-until-w1" 3 $V \
  --formula '(EVENTUALLY [0,3] C(x0,x1)) UNTIL [0,4] A(x0,x1)' \
  --sig $S --log data/OpenBugs/t11_rand.csv \
  --modes in-order,reverse,ooo-epoch --step-batch 1 --worker 1
check "plane-divergence-until-w4" 3 $V \
  --formula '(EVENTUALLY [0,3] C(x0,x1)) UNTIL [0,4] A(x0,x1)' \
  --sig $S --log data/OpenBugs/t11_rand.csv \
  --modes in-order,reverse,ooo-epoch --step-batch 1 --worker 4
check "plane-divergence-neg-w4" 3 $V \
  --formula '(NOT (EVENTUALLY [0,3] C(x0,x1))) UNTIL [0,4] A(x0,x1)' \
  --sig $S --log data/OpenBugs/t11_rand.csv \
  --modes in-order,reverse,ooo-epoch --step-batch 1 --worker 4

# RELATIONAL GAPPED PUBLICATION (2026-08-02). The anti-joins and cross_product
# now publish the complement of the settled INTERSECTION instead of a scalar
# floor, and emit cover-partitioned. Measured gapped publications where there
# were none: anti_join_equal_attrs 858 (w1) / 2072 (w4), cross_product 860/809.
check "relational-antijoin-gapped-w4" 3 $V \
  --formula 'A(x0,x1) AND NOT (EVENTUALLY [0,3] B(x0,x1))' \
  --sig $S --log data/OpenBugs/t11_rand.csv \
  --modes in-order,reverse,ooo-epoch --step-batch 1 --worker 4
check "relational-crossproduct-gapped-w4" 3 $V \
  --formula 'A(x0,x1) AND (EVENTUALLY [0,3] B(x2,x3))' \
  --sig $S --log data/OpenBugs/t11_rand.csv \
  --modes in-order,reverse,ooo-epoch --step-batch 1 --worker 4

# (b) standalone: A(10,20,30) is killed by B(20,30,10); only A(40,50,60) survives.
r3_bad=0
for w in 1 4; do
  out=$(timeout 30 ./target/release/timelymon 'A(x0,x1,x2) AND NOT B(x1,x2,x0)' \
    data/Regression/anti_join_3cycle.csv -s data/Regression/sig3_cycle.sig \
    -m 1 -w $w -S 1 2>&1)
  if ! print -r -- "$out" | grep -q '(40,50,60)'; then r3_bad=$((r3_bad+1)); fi   # missing survivor
  if print -r -- "$out" | grep -q '(10,20,30)'; then r3_bad=$((r3_bad+1)); fi      # spurious killed alpha
done
if (( r3_bad > 0 )); then
  print "FAIL  antijoin-3cycle-reorder :: $r3_bad/4 checks wrong (spurious or missing verdict)"
  rc=1
else
  print "ok    antijoin-3cycle-reorder"
fi

# LETPAST agg multi-worker feedback-loop deadlock (2026-07-21): since_agg_let_past
# / once_agg_let_past held the minimal_beta_cap emission capability past EOS. Inside
# the LETPAST scope.feedback loop that pins the loop edge open, so the loop frontier
# never reaches Top and multi-worker teardown DEADLOCKS (~52% at w4 / ~20% at w6 --
# all workers park in step_or_park, main blocks in WorkerGuards::drop join). Fixed
# by minimal_beta_cap.reset() at EOS. The deadlock has no panic, so a HANG is the
# failure signal (timeout => nonzero exit). Single-worker was always robust.
lp_dl=0
for shape in "z <- SUM x; y (C(y,x) SINCE [2,6] A(x,y))" "z <- CNT x; y (ONCE [2,6] C(y,x))"; do
  for w in 4 6; do
    for _i in {1..15}; do
      timeout 20 ./target/release/timelymon "LETPAST rec(z,y) = ($shape) IN rec(z,y)" \
        data/Regression/letpast_deadlock.csv -s $S -m 3 -w $w -S 1 >/dev/null 2>&1 || (( lp_dl++ ))
    done
  done
done
if (( lp_dl > 0 )); then
  print "FAIL  letpast-agg-multiworker-deadlock :: $lp_dl/60 runs hung or crashed"
  rc=1
else
  print "ok    letpast-agg-multiworker-deadlock (60 hammer runs, w4+w6)"
fi

# Malformed-input crash-robustness (2026-07-21): a record whose arity or column
# type is incompatible with the signature used to PANIC apply_signature_to_fact
# inside the timely worker (rc=134 abort via the worker-panic hook) -- one bad
# line killed the whole monitor. Now the record is dropped with a warning
# (SourceGuard warn-and-drop contract). Gate: the monitor must exit 0 on a trace
# with wrong-arity / non-numeric / magnitude-overflow records AND still emit the
# valid tuples (bad records excluded). Checked at w1 and w4.
mi_bad=0
for w in 1 4; do
  out=$(timeout 20 ./target/release/timelymon 'A(x0,x1)' \
    data/Regression/malformed_input.csv -s data/Regression/malformed_input.sig \
    -m 1 -w $w -S 1 2>/dev/null) || (( mi_bad++ ))            # nonzero exit = abort
  print -r -- "$out" | grep -q '(1,2)' || (( mi_bad++ ))       # valid record kept
  print -r -- "$out" | grep -q '(7,8)' || (( mi_bad++ ))       # valid record after two bad ones kept
done
if (( mi_bad > 0 )); then
  print "FAIL  malformed-input-no-crash :: $mi_bad checks failed (abort or lost valid verdict)"
  rc=1
else
  print "ok    malformed-input-no-crash (arity/type/overflow dropped, valid kept, w1+w4)"
fi


# Prefix-free progress slice (2026-07-24, TIMEPOINT_COMPLETENESS_DESIGN.md):
# ELAPSED markers + count-matched transport + anti_join_pf per-tp release +
# compositional output-elapse (nested anti-joins). The straggler fixture never
# elapses tp 0 (frontier pinned at 0), so any release before EOS exercises the
# pf plane. Gates: (1) --prefix-free output identical to default for the
# single and nested shapes at w1+w4; (2) the pf plane actually fires (trace
# lines present, guarding against a silent fall-back to prefix).
# The prefix-free checks below exercise an implementation of set-shaped progress.
# On a branch that has none, they are SKIPPED rather than failed: a permanently
# red check trains people to ignore the suite. They light up automatically once
# the binary advertises --prefix-free.
if ./target/release/timelymon --help 2>&1 | grep -q 'prefix-free'; then
  PF_IMPL=1
else
  PF_IMPL=0
  print "skip  prefix-free-slice          (no --prefix-free implementation on this branch)"
  print "skip  prefix-free-bounded-state  (no --prefix-free implementation on this branch)"
  print "skip  prefix-free-identity-soak  (no --prefix-free implementation on this branch)"
fi

pf_bad=0
pf_norm() { grep '^@' | sort; }
if (( PF_IMPL == 1 )); then
for F in 'A(x0,x1) AND (NOT B(x0,x1))' 'A(x0,x1) AND (NOT (B(x0,x1) AND (NOT C(x0,x1))))'; do
  for w in 1 4; do
    d=$(timeout 60 ./target/release/timelymon "$F" data/Regression/pf_straggler.csv \
      -s data/Regression/pf_straggler.sig -w $w -m 0 2>/dev/null | pf_norm | python3 -c "
import sys
for l in sys.stdin:
    h,_,t=l.partition('): ')
    print(h+'): '+' '.join(sorted(t.split())))" | md5)
    p=$(timeout 60 ./target/release/timelymon "$F" data/Regression/pf_straggler.csv \
      -s data/Regression/pf_straggler.sig -w $w -m 0 --prefix-free 2>/dev/null | pf_norm | python3 -c "
import sys
for l in sys.stdin:
    h,_,t=l.partition('): ')
    print(h+'): '+' '.join(sorted(t.split())))" | md5)
    [ "$d" = "$p" ] || { pf_bad=$((pf_bad+1)); print "  pf mismatch: $F w$w"; }
  done
done
pf_conf=$(TIMELYMON_PF_TRACE=1 timeout 60 ./target/release/timelymon \
  'A(x0,x1) AND (NOT (B(x0,x1) AND (NOT C(x0,x1))))' data/Regression/pf_straggler.csv \
  -s data/Regression/pf_straggler.sig -w 1 -m 3 --prefix-free 2>&1 | grep -c 'output-elapse announced')
if (( pf_conf < 299 )); then
  pf_bad=$((pf_bad+1)); print "  pf plane silent: only $pf_conf/299 announcements"
fi
# pf NegUntil fork (Phase 3b): per-witness absence windows against the alpha
# elapse set, no scalar frontier bound. Identity to the classical operator on
# the straggler fixture across finite + unbounded windows.
# Track 1: temporal output-elapse composition — the ONCE operator announces
# its output-elapse so an anti-join can consume a TEMPORAL subtree as an
# elapse-tracked edge (previously only base predicates were eligible).
for F in 'A(x0,x1) AND (NOT (ONCE[0,3] B(x0,x1)))' 'A(x0,x1) AND (NOT (ONCE[2,7] B(x0,x1)))' 'A(x0,x1) AND (NOT (EVENTUALLY[0,3] B(x0,x1)))' 'A(x0,x1) AND (NOT (EVENTUALLY[2,7] B(x0,x1)))' 'A(x0,x1) AND (NOT (ONCE[0,2] (ONCE[0,3] B(x0,x1))))' 'A(x0,x1) AND (NOT (EVENTUALLY[0,2] (ONCE[1,4] B(x0,x1))))' 'z <- SUM x0; x1 (ONCE[0,4] (B(x0,x1) AND (NOT C(x0,x1))))'; do
  for w in 1 4; do
    d=$(timeout 60 ./target/release/timelymon "$F" data/Regression/pf_straggler.csv \
      -s data/Regression/pf_straggler.sig -w $w -m 0 2>/dev/null | pf_norm | python3 -c "
import sys
for l in sys.stdin:
    h,_,t=l.partition('): ')
    print(h+'): '+' '.join(sorted(t.split())))" | md5)
    p=$(timeout 60 ./target/release/timelymon "$F" data/Regression/pf_straggler.csv \
      -s data/Regression/pf_straggler.sig -w $w -m 0 --prefix-free 2>/dev/null | pf_norm | python3 -c "
import sys
for l in sys.stdin:
    h,_,t=l.partition('): ')
    print(h+'): '+' '.join(sorted(t.split())))" | md5)
    [ "$d" = "$p" ] || { pf_bad=$((pf_bad+1)); print "  pf composed-once mismatch: $F w$w"; }
  done
done
once_conf=$(TIMELYMON_PF_TRACE=1 timeout 60 ./target/release/timelymon \
  'A(x0,x1) AND (NOT (ONCE[0,3] B(x0,x1)))' data/Regression/pf_straggler.csv \
  -s data/Regression/pf_straggler.sig -w 1 -m 3 --prefix-free 2>&1 | grep -c 'once output-elapse')
if (( once_conf < 299 )); then
  pf_bad=$((pf_bad+1)); print "  pf once-announce plane silent: $once_conf/299"
fi
for F in '(NOT A(x0,x1)) UNTIL[1,5] B(x0,x1)' '(NOT A(x0,x1)) UNTIL[0,*) B(x0,x1)' '(NOT A(x0,x1)) SINCE[1,5] B(x0,x1)' '(NOT A(x0,x1)) SINCE[0,*) B(x0,x1)'; do
  for w in 1 4; do
    d=$(timeout 60 ./target/release/timelymon "$F" data/Regression/pf_straggler.csv \
      -s data/Regression/pf_straggler.sig -w $w -m 0 2>/dev/null | pf_norm | python3 -c "
import sys
for l in sys.stdin:
    h,_,t=l.partition('): ')
    print(h+'): '+' '.join(sorted(t.split())))" | md5)
    p=$(timeout 60 ./target/release/timelymon "$F" data/Regression/pf_straggler.csv \
      -s data/Regression/pf_straggler.sig -w $w -m 0 --prefix-free 2>/dev/null | pf_norm | python3 -c "
import sys
for l in sys.stdin:
    h,_,t=l.partition('): ')
    print(h+'): '+' '.join(sorted(t.split())))" | md5)
    [ "$d" = "$p" ] || { pf_bad=$((pf_bad+1)); print "  pf neg_until mismatch: $F w$w"; }
  done
done
# pf aggregation forks (Phase 3c): once/eventually agg release on window
# containment; identity to the classical operators on the straggler fixture.
for F in 'z <- SUM x0; x1 (ONCE[0,4] A(x0,x1))' 'z <- CNT x0 (ONCE[1,5] A(x0,x1))' 'z <- SUM x0; x1 (EVENTUALLY[0,4] A(x0,x1))' 'z <- CNT x0 (EVENTUALLY[1,5] A(x0,x1))'; do
  for w in 1 4; do
    d=$(timeout 60 ./target/release/timelymon "$F" data/Regression/pf_straggler.csv \
      -s data/Regression/pf_straggler.sig -w $w -m 0 2>/dev/null | pf_norm | python3 -c "
import sys
for l in sys.stdin:
    h,_,t=l.partition('): ')
    print(h+'): '+' '.join(sorted(t.split())))" | md5)
    p=$(timeout 60 ./target/release/timelymon "$F" data/Regression/pf_straggler.csv \
      -s data/Regression/pf_straggler.sig -w $w -m 0 --prefix-free 2>/dev/null | pf_norm | python3 -c "
import sys
for l in sys.stdin:
    h,_,t=l.partition('): ')
    print(h+'): '+' '.join(sorted(t.split())))" | md5)
    [ "$d" = "$p" ] || { pf_bad=$((pf_bad+1)); print "  pf agg mismatch: $F w$w"; }
  done
done
nu_conf=$(TIMELYMON_PF_TRACE=1 timeout 60 ./target/release/timelymon \
  '(NOT A(x0,x1)) UNTIL[0,3] B(x0,x1)' data/Regression/pf_straggler.csv \
  -s data/Regression/pf_straggler.sig -w 1 -m 3 --prefix-free 2>&1 | grep -c 'alpha elapsed')
if (( nu_conf < 299 )); then
  pf_bad=$((pf_bad+1)); print "  pf neg_until plane silent: $nu_conf/299"
fi
# Finding 15 (2026-07-24): classical neg_until emitted DUPLICATE verdicts.
# For an unbounded interval a later beta witness re-derives absence positions an
# earlier witness already certified, so the operator emitted overlapping ranges
# (32-33 then 32-50 on this 6-line minimised trace) and the same (tp,tuple)
# verdict twice. MFOTL verdicts are a SET per timepoint and union/joins have no
# downstream dedup. Fixed with a per-tuple emitted-range filter at both
# neg_until emission sites (ElapsedSet::take_new). Gate: zero duplicated tuples.
dupes=$(./target/release/timelymon '(NOT A(x0,x1)) UNTIL[0,*) B(x0,x1)' \
  data/Regression/neg_until_dup_verdicts.csv \
  -s data/Regression/neg_until_dup_verdicts.sig -w 1 -m 0 2>/dev/null | python3 -c "
import sys,re
n=0
for l in sys.stdin:
    if not l.startswith('@'): continue
    t=re.findall(r'\([^)]*\)', l.partition('): ')[2])
    if len(t)!=len(set(t)): n+=1
print(n)")
if [[ "$dupes" != "0" ]]; then
  print "FAIL  neg-until-duplicate-verdicts :: $dupes timepoint(s) with a repeated tuple"
  rc=1
else
  print "ok    neg-until-duplicate-verdicts (6-line minimised repro, 0 duplicates)"
fi

# Unresolved-ts abort in the PAST-ONCE clean-up (found 2026-07-24 while
# validating the pf work): clean_up_0_b / clean_up_a_b unwrap()ed
# extract_ts(interval_at_capped(..)) for a beta whose endpoint ts was not yet
# resolved on that worker, aborting it (SIGABRT, ~4-12% of runs at w>1 on a
# ts-tie-heavy trace with a>0). The same shape existed in past_since and
# past_neg_since variant_0_b. Fixed conservatively: unresolved ts defers GC
# (break / not-expired) instead of unwrapping, mirroring the frontier-ts guard
# already at the top of clean_up_a_b. GC-only, so verdicts cannot change.
once_abort=0
for w in 4 6; do
  for _i in {1..40}; do
    timeout 30 ./target/release/timelymon 'A(x0,x1) AND (NOT (ONCE[2,7] B(x0,x1)))' \
      data/Regression/once_unresolved_ts_abort.csv \
      -s data/Regression/once_unresolved_ts_abort.sig -w $w -m 3 >/dev/null 2>&1 || (( once_abort++ ))
  done
done
if (( once_abort > 0 )); then
  print "FAIL  once-unresolved-ts-abort :: $once_abort/80 runs aborted"
  rc=1
else
  print "ok    once-unresolved-ts-abort (80 hammer runs, w4+w6)"
fi

# Independent reference oracle (tools/pf_reference_oracle.py): an
# implementation of the MFOTL semantics straight from the trace, used to
# verify the COMPOSED pf shapes without VeriMon (whose install path can be
# denied by macOS TCC). It self-validates on VeriMon-blessed shapes first, so
# a pass here is a genuine differential, not a self-oracle.
if ! python3 tools/pf_reference_oracle.py --log data/Regression/pf_composed.csv \
     --sig data/Regression/pf_composed.sig --workers 1,4 >/dev/null 2>&1; then
  pf_bad=$((pf_bad+1)); print "  pf reference-oracle differential failed"
fi
if (( PF_IMPL == 0 )); then
  :
elif (( pf_bad > 0 )); then
  print "FAIL  prefix-free-slice :: $pf_bad check(s) failed"
  rc=1
else
  print "ok    prefix-free-slice (anti-join/neg/agg/composed identity w1+w4, planes active, reference-oracle differential)"
fi

# Bounded-state property of the prefix-free slice: with a permanent straggler
# at tp 0 the classical floor never advances, so a floor-driven GC retains
# O(trace). Every pf operator collects off the elapsed SET instead, so peak
# retained state must stay flat as the trace grows. Regression guard for the
# track-3 set GC (all 6 fused temporal ops) and the anti-join's per-key beta
# presence: a silent revert to floor GC shows up here as linear growth.
fi   # end PF_IMPL guard for the slice checks
pf_mem_bad=0
pf_mem_out=$(TIMELYMON_PF_STATS=1 python3 - <<'PY' 2>&1
import os, re, subprocess, sys, tempfile
SIG = "data/Regression/pf_straggler.sig"
def gen(n, path):
    L = []
    for tp in range(n):
        for k in range(3):
            L.append(f"A, tp={tp}, ts={tp}, x0={(tp + k) % 7}, x1={k}")
        for k in range(2):
            L.append(f"B, tp={tp}, ts={tp}, x0={(tp + k) % 7}, x1={k}")
        for k in range(2):
            L.append(f"C, tp={tp}, ts={tp}, x0={(tp + k) % 5}, x1={k}")
        if tp > 0:                      # tp 0 never elapses: permanent straggler
            L.append(f">ELAPSED {tp} @ {tp}<")
    open(path, "w").write("\n".join(L) + "\n")
SHAPES = [
    ("antijoin",        "A(x0,x1) AND (NOT B(x0,x1))"),
    ("antijoin-nested", "A(x0,x1) AND (NOT (B(x0,x1) AND (NOT C(x0,x1))))"),
    ("antijoin-once",   "A(x0,x1) AND (NOT (ONCE [0,4] B(x0,x1)))"),
    ("neg-since",       "(NOT A(x0,x1)) SINCE [0,4] B(x0,x1)"),
    ("neg-until",       "(NOT A(x0,x1)) UNTIL [0,4] B(x0,x1)"),
]
env = dict(os.environ, TIMELYMON_PF_STATS="1")
bad = 0
with tempfile.TemporaryDirectory() as d:
    paths = {}
    for n in (250, 1500):
        paths[n] = os.path.join(d, f"t{n}.csv")
        gen(n, paths[n])
    for name, f in SHAPES:
        peaks = {}
        for n in (250, 1500):
            r = subprocess.run(
                ["./target/release/timelymon", f, paths[n], "-s", SIG,
                 "-w", "1", "-m", "0", "--prefix-free"],
                capture_output=True, text=True, env=env, timeout=300)
            vals = [int(m.group(1)) for m in
                    re.finditer(r"retained_tps=(\d+)", r.stderr)]
            peaks[n] = max(vals, default=None)
        if peaks[250] is None or peaks[1500] is None:
            print(f"  {name}: no pf stats emitted"); bad += 1; continue
        # 6x the trace length must not multiply retained state; allow 3x slack
        if peaks[1500] > max(3 * peaks[250], peaks[250] + 24):
            print(f"  {name}: retained grew {peaks[250]} -> {peaks[1500]}")
            bad += 1
sys.exit(1 if bad else 0)
PY
)
if (( $? != 0 )); then
  pf_mem_bad=1
  print -r -- "$pf_mem_out"
fi
if (( PF_IMPL == 0 )); then
  :
elif (( pf_mem_bad > 0 )); then
  print "FAIL  prefix-free-bounded-state"
  rc=1
else
  print "ok    prefix-free-bounded-state (5 shapes, retained state flat over 250->1500 tps)"
fi

# Randomized pf-vs-classical identity soak (tools/pf_identity_soak.py). The
# fixture above dates and populates every tp, which hid three defects found on
# 2026-07-25 (witness dropped below the lowest dated tp; undated tps never
# enumerated as candidates; GC live set built from a capped pending list, so
# live alpha state was pruned and absence wrongly certified). Kept small here;
# run the tool directly with more cases when touching the pf operators.
if (( PF_IMPL == 0 )); then
  :
elif ! python3 tools/pf_identity_soak.py 60 20260725 >/dev/null 2>&1; then
  print "FAIL  prefix-free-identity-soak :: see python3 tools/pf_identity_soak.py 60 20260725"
  rc=1
else
  print "ok    prefix-free-identity-soak (60 random traces: stragglers, undated tps, ts ties)"
fi

# Repeated-run determinism (tools/flake_check.py). Every check above runs its
# configuration ONCE, which is blind to a race. On 2026-07-31 an aggregation
# operator converted to the owed-set discipline dropped verdicts at end of
# stream when its capability set emptied before the EOS flush; the drop is
# SILENT in release builds, showed up in roughly a quarter of runs at 4 workers
# and never at 1 worker, so a single differential run passed and so did a
# ten-run spot check. Verified to catch that commit (missing pairs all at the
# last tp). Verdicts are compared as SETS with ranges expanded, so batching and
# line order are not reported as flakes.
if ! python3 tools/flake_check.py 12 --quiet; then
  print "FAIL  flake-check :: see python3 tools/flake_check.py 12"
  rc=1
else
  print "ok    flake-check (8 shapes x 12 runs, gapped stream, w4 + a w1 control)"
fi

exit $rc
