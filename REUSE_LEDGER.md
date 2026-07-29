# Reuse ledger: settled-time-point sets on proven foundations

Branch `settled-tp-sets`, cut from `development` on 2026-07-29. This branch reimplements
set-shaped progress (a SET of completed time-points rather than a scalar watermark) on the
codebase's existing structures, replacing the `prefix_free` branch.

Why it exists: the `prefix_free` implementation rebuilt from scratch machinery the tree already
had. Grepping its 4101 lines for the codebase's own building blocks returns three hits, all
comments saying "mirrors X". It references `ObservationSequence`, `SatisfactionSequence`,
`AntiSatisfactionSequence`, `PartialSequence`, `DedupSequence`, `RelationalStateCleaner` and
`safe_cut_off` **zero** times. Four of the defects found on that branch trace directly to a
hand-rolled substitute for something that already existed.

## Rule for this branch

Before writing a data structure or an algorithm, search the tree for it. If a construct exists,
extend it; do not build a parallel one. Record every exception here with its justification.

## A. Discard, with the replacement

| prefix_free construct | replaced by | note |
|---|---|---|
| `ts_map: BTreeMap<tp, ts>` | `ObservationSequence` / `TimeSeq` | see section D, it is not a drop-in |
| `ts_first` reverse index | `associated_lower_bound_ts` | obs_seq answers it in O(log n) |
| `lc` / `uc` closures | `associated_lower_bound_ts` / `associated_upper_bound_ts` | observation_sequence.rs:1192, :1256 |
| inline `w_lo` / `w_hi` window walks | `once_relevant_range_*`, `eventually_relevant_range_*` | past/future_shared_functionalities.rs |
| `contig_ts` | nothing: an artefact of `ts_map` having no answer for an undated tp | obs_seq returns a band instead |
| `ElapsedSet::take_new` | `DedupSequence::dedup` | DONE on this branch, commit 89946e77 |
| `ElapsedSet::split_range().0` | `SatisfactionSequenceData::join` | satisfaction_sequence.rs:274 |
| `ElapsedSet::split_range().1` | `AntiSatisfactionSequenceBetaData::anti_join` | anti_satisfaction_sequence.rs:255 |
| `parked` + release loop | `insert_alpha` + `unpark_stashed_alphas` | anti_satisfaction_sequence.rs:50, :86 |
| `beta_present: HashMap<Valuation, ElapsedSet>` | `AntiSatisfactionSequenceBetaData` | the classical anti-join already parks, unparks and set-differences |
| `alphas: HashMap<Valuation, BTreeSet<usize>>` | `AntiPartialSequence` | an interval set with an evidence watermark for the "state was GC'd, do not fabricate absence" hazard |
| `verdict_positions` + its band descriptor | obs_seq bands | the descriptor went through three revisions; obs_seq has the concept natively |
| `PfMarker` / `ElapseCtl` / count-matching | see section C | only if progress moves onto the frontier |

The load-bearing observation: `BetaFrontierInfo { AllElapsed, NoneElapsed, ElapsedUpTo(usize) }`
(satisfaction_sequence/types.rs:26) is the pre-existing progress argument to the anti-join. The
genuine contribution of set-shaped progress is a FOURTH VARIANT of that enum, carrying a set
instead of a scalar. It is not a new operator. Start there.

## B. Keep as code (genuinely new)

Three things had no prior art, because the classical path represents completeness as a scalar and
therefore never needed them:

1. `floor()`, the mex of the settled set, as the capability-downgrade target.
2. `remove_range`, arbitrary-position reclamation. Every classical `clean_up*` is prefix
   truncation only.
3. A non-mutating split returning BOTH the settled and pending halves of a range.

These belong as methods on the existing interval ADT (`Intervals`, types.rs:622), not as a fifth
interval structure. The tree already carries four encodings (`Intervals`, `TransmissionRange`,
`InfinityIntervals`, `AntiIntervals`); prefix_free added bare `(usize, usize)` tuples as a fifth.

Note the symmetry that makes this the right shape: `remove_range` is exactly the capability
`ObservationSequence` lacks (section D), so the one genuinely new piece of the old branch is the
extension the proven structure needs.

## C. Keep as design, not code

Hard-won rules, correct and expensive to rederive. Carry them as specifications; the code that
implemented them is superseded.

- **A GC live set must be an OVER-approximation by construction.** Under-approximating it produces
  wrong output, not merely extra memory. Caps, sampling and truncation belong on the dead side.
  (Finding 18: a 64-element cap on the live set pruned live alpha state and certified absence over
  the hole.)
- **Emit exactly what is determined under EVERY admissible completion.** With timestamps monotone
  in time-point, an undated tp is bounded by a band, and a verdict identical across the band is
  determined. (Findings 17, 19.)
- **The verdict at a time-point is a SET**, and union/joins have no downstream dedup, so a filter
  must live at the emission site. (Finding 15.)
- **Anti-join negation is point-wise**: a verdict at tp x consults the negated side at tp x only,
  which is what makes set-based reclamation possible there.
- **Settledness combinators**: `E_out = E(lhs) ∩ E(rhs)` for anti-join, window containment for the
  temporal operators. Table in TIMEPOINT_COMPLETENESS_DESIGN.md section 4.
- **Decide versus close**: an operator may DECIDE a position from one input's settledness while its
  own output settledness needs all inputs. Only closure propagates.
- **Past/future asymmetry in GC**: a past operator may prune its dating index, a future operator
  may not, because its release needs a closing time-point above the window.

## D. `ObservationSequence` is the vocabulary, not a free foundation

Adopt its representation: `InfinityIntervals::Interval(tp_lo, tp_hi, ts_lo, ts_hi)` makes the ts
band first-class, and `associated_interval_tp` returns `Literal(ts)` or `Interval(ts_lo, ts_hi)`,
so there is no "absent from the map" state at all. That single property removes `contig_ts`,
Finding 21, and most of Finding 19's machinery.

But its cleanup contract presupposes the prefix progress this branch abolishes. Verified:

1. `associated_lower_bound_ts` / `associated_upper_bound_ts` query a `GlobalView` of the SURVIVING
   chunks and never consult `cleaned_below` / `cleaned_up`. After `clean_up_tp(k)` a bound query
   below the cut returns a too-high time-point. The classical path is safe only because
   `safe_cut_off` guarantees no live query reaches below the cut, and that guarantee is derived
   from a SCALAR frontier.
2. `clean_up_tp` is prefix-only (`chunks.drain(..ci)`, :1392). There is no middle-removal API,
   though set-shaped progress needs exactly that when a straggler is present.
3. `insert` silently drops a time-point below `cleaned_below` (:1025). Under set-shaped progress a
   time-point can arrive arbitrarily late by design, so its timestamp would be lost with no signal.
4. Every read method takes `&mut self` although none mutates, which conflicts with code holding a
   reference while reading again inside a closure.

**These are limitations OF CLEANUP, and they are deferrable.** Items 1 and 3 only bite once
`clean_up_tp` has run and `cleaned_below` has advanced; an implementation that does not clean up
does not have them. Items 1 and 2 are the same gap seen from two sides, and section B item 2 is
its shape. Design the extension when cleanup is actually needed, not before -- see section F.

## E. Keep regardless: the gates

Already on this branch (commit 575e04df): `tools/regression_replays.sh`, `pf_identity_soak.py`,
`pf_reference_oracle.py`, `baseline.py`, `data/Regression`, `data/OpenBugs` and the small fixtures.
The three prefix-free checks now SKIP with a reason until the binary advertises `--prefix-free`,
so the suite is green rather than permanently red.

Day-one regression cases the new implementation must pass, all with preserved repros in
`data/OpenBugs/README.md`:

| finding | what it pins |
|---|---|
| 14 | no unwrap of an unresolved timestamp (fixed here, commit 6700216a) |
| 15 | no duplicate (tp, tuple) verdicts (fixed here via DedupSequence, commit 89946e77) |
| 16 | a witness whose window reaches below the lowest dated tp is not dropped |
| 17 | undated time-points are enumerated as candidates |
| 18 | the GC live set is an over-approximation |
| 19a/19b | verdicts at undated tps follow the determined-under-every-completion rule |
| 20 | no intermittent spurious verdict at w>1 (OPEN on the old branch, repro preserved) |
| 21 | one empty time-point does not disable GC |

## F. Order of work

Ordered by what each step PROVES, not by what it optimises. Performance is secondary; the payoff
is in the operators, so the first step is the one that can refute the design.

**1. Prove an operator can decide from a SET. Nothing else. DONE (32386240).**

Result: same 795 verdicts, sets identical; median arrival step 301 -> 155, first 301 -> 2.
The floor control emits nothing until end of stream because the straggler pins it at 0.
Run: `settled_poc --floor` vs `--islands`.


Add a fourth variant to `BetaFrontierInfo` (satisfaction_sequence/types.rs:26) and re-gate the
existing anti-join on it. Scope: this experiment does not touch the dating plane at all
(`relational_operators.rs` contains zero references to `ObservationSequence`; the anti-join is
relational and has no window), and it does not clean up.

    // types.rs:26
    pub enum BetaFrontierInfo {
        AllElapsed,
        NoneElapsed,
        ElapsedUpTo(usize),   // the prefix case
        Elapsed(SettledSet),  // NEW: an arbitrary settled set
    }

The whole change lands in one function. `unpark_stashed_alphas`
(anti_satisfaction_sequence.rs:86) currently dispatches:

    AllElapsed      => self.stash.drain(..).collect(),
    ElapsedUpTo(tp) => split_stash_at(&mut self.stash, tp),

`split_stash_at` (:417) is a prefix cut: `partition_point` for whole elements at or below the
cut, then split the one straddling element. The new arm is the same operation against a set
instead of a bound -- for each stashed interval, the part that is settled comes off, the rest
stays -- which is `ElapsedSet::split_range` generalised to a list, and the classical path already
has the primitive (`AntiSatisfactionSequenceBetaData::anti_join`, :255).

GO/NO-GO, in this order:
  (a) verdict identity with the classical anti-join on data/Regression/pf_straggler.csv at w1 and
      w4. If this fails the design is wrong.
  (b) decisions land EARLIER under a straggler. This is the payoff and the only genuinely
      unproven claim. Measure WHEN verdicts appear, not what they are: a straggler at tp 0 with
      the rest of the trace elapsed should release everything above it, where the scalar gate
      releases nothing.
If (a) passes and (b) shows no gain, stop: the set adds nothing over the prefix for this operator
and the design does not deserve a second operator.

NOT in this step: cleanup, the dating plane, per-predicate progress, the interval-order timestamp,
and any other operator.

**2. An operator that consults the dating plane. DONE (24e6b597).**

ONCE[0,4] on obs_seq. Zero spurious in every arm including 43 settled-but-undated
time-points, so intersecting the band's ENDPOINTS agrees with exhausting it. Missing is
exactly the straggler's own 2 verdicts. Floor control emits 0 of 2470.
BAND RULE ANSWERED: a verdict at an undated tp is emitted iff it holds for every timestamp
the band admits; this became self-contained because under the interval order the TIME input
also holds per-island capabilities, so dating-finality is a gap in the dating frontier.
Run: `settled_poc --once --islands [--log <fixture>]`.

**3. Composition through a chain. DONE (a580dd9b).**

`A AND NOT (ONCE[0,b] B)`, operator 1's OUTPUT frontier feeding operator 2's settledness.
Exact in every arm (0 missing, 0 spurious). The `--collapse` control is the finding: with the
source producing gaps but operator 1 holding a SINGLE capability, operator 2 sees nothing until
the end. Composition depends on the capability SET, not on the source having gaps -- which is
why the old design, where 6 of 9 operators never announced, could measure a payoff at one
operator that vanished in a chain.

**4. Island bounds. DONE, and the answer is favourable.**

The open risk was that nothing bounds how many islands an operator can owe, with timely's
Vec-backed antichain degrading 96x at 16k islands. Measured on the chain:

| lateness window | 0 | 5 | 20 | 100 | 1000 |
|---|---|---|---|---|---|
| peak islands | 2 | 4 | 9 | 26 | 179 |

and at a FIXED lateness of 100, over 2000 / 5000 / 10000 time-points, peak islands is 27, 27,
27. **Island count tracks OUT-OF-ORDERNESS, not trace length**, at roughly lateness/3. So the
catastrophic antichain regime is unreachable in practice: 1024 islands needs a lateness window
of ~3300 time-points, 16k islands needs ~52000. A source that late has worse problems. The
island cap with hull-coalescing that section D contemplated is therefore NOT needed up front;
keep it as a backstop, not a prerequisite.

CAVEAT from the same run: the PoC's own wall time is quadratic (0.42s / 1.64s / 5.72s over that
5x growth) because each operator does `for x in 0..=max_tp` on every activation. That is an
artefact of the PoC, not of the design -- but it independently re-confirms the census's third
risk: sweeps must be DELTA-DRIVEN, gated on which islands changed, or the port reintroduces the
quadratic that section 7d of the design doc removed from the old branch.

**2b. NEXT: a temporal operator inside a real dataflow.** Step 1 tested the capability and
emission path with a real timely dataflow; step 2 tested the band and dating logic as a
simulation over the elapse markers. Combining them is the next increment, and the first
place the two planes are exercised together under scheduling.

**(superseded framing below)**

A temporal operator (ONCE is the smallest) brings obs_seq into scope, and with it the band
question. That question is SEMANTIC, not a cleanup question: what does a verdict at an undated
time-point mean? See step 0 in PLAN_PER_PREDICATE_SETTLEDNESS.md. Answer it before writing the
operator, because the answer decides the operator's structure.

**3. Only when a trace gets big enough to care: cleanup.**

Start prefix-only, cut at the minimum window reach over owed positions (the `safe_cut_off`
computation, which takes a scalar even when progress is a set). No obs_seq change, and the safety
argument is the existing one: no live query reaches below the cut. Its ceiling is the straggler
case, where the dating plane retains O(dated tps above the cut) at roughly two words each.
Coarsening (section D) is the answer if and when that ceiling actually binds, and it needs band
finality first.

Rationale for this ordering, recorded because the first draft of this section had it backwards:
cleanup's only product is a memory bound, and three of the four obs_seq limitations in section D
are limitations OF CLEANUP -- the bound queries are inexact only after `clean_up_tp`, and `insert`
drops late arrivals only once `cleaned_below` has advanced. A proof of concept that never cleans
up does not have those problems. Optimising them first would be solving a scaling problem before
knowing whether there is anything worth scaling.
