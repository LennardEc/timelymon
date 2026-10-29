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
(Note 2026-10-21: under the timestamp contract no time point is settled before its timestamp,
so the time points this measurement settles without a timestamp are input outside it. The band
rule still gives verdicts early at live time points whose timestamp has not arrived yet.)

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

## G. The timestamp swap (branch `tp-interval-timestamp`)

`TDataTime` gained `Interval(lo, hi)` and lost `TotalOrder`. The order is reverse containment:
`x <= y` iff `y`'s range is contained in `x`'s. So `Interval(0, MAX)` is the unique bottom,
`Top` is the top, and two distinct `TimePoint`s are INCOMPARABLE. That last fact is the whole
mechanism: an antichain can now hold several live islands at once, and the settled set is its
complement.

Dropping `TotalOrder` is a deliberate tripwire. It turns every scalar read of a frontier into a
compile error, because those reads are exactly the places that assumed a single watermark. There
were 114 of them, all resolved rather than suppressed.

### The one rule that decides every capability site

A capability is either HELD for future work or used to STAMP one message, and the swap gives
them different times:

* **Held** (`downgrade`, `register_capability`, an operator's initial capability, anything kept
  in a variable) means "this time-point and everything after it may still be produced", which is
  the OPEN island `TDataTime::open(tp)` = `Interval(tp, MAX)`. Writing a bare `TimePoint(tp)`
  here is unsound: it tells downstream that every LATER time-point is already settled.
* **Stamp** (`session(&cap.delayed(&t))`, `notify_at`) is an exact `TimePoint(tp)` and is
  unchanged. Stamping stays legal because `open(k).less_equal(&TimePoint(tp))` holds exactly
  when `k <= tp`, the same condition as before.

Sites converted: 35 `downgrade`, 19 held-capability time reads, the capability retainer, and the
6 initial `delayed(&TimePoint(1))` capabilities in the past operators. The 76 `session` stamps and
all `notify_at` requests were left alone.

Notifications become gap-aware for free. `notify_at(TimePoint(tp))` fires when no frontier element
is `<= TimePoint(tp)`, and under this order a frontier of `{TimePoint(3), Interval(7, MAX)}`
holds back neither tp 5 nor anything else in the gap. No notificator rewrite was needed.

### The two silent-breakage shapes to grep for

1. `if let TimePoint(x) = cap.time()` on a HELD capability. The variant no longer matches, the
   guarded block never runs, and the operator quietly stops advancing its output frontier. Every
   one now goes through `bounds()`, usually as `cap.time().unwrap()`, which returns the floor.
2. A frontier walked element-wise while matching only `TimePoint`. `settled_set_of` did this and
   would have reported EVERYTHING settled for an interval-only frontier. It is now a real
   complement over `bounds()`.

`Ord` and `Hash` were both derived and both had to become manual: derived `Ord` orders by variant
index, which contradicts the new `partial_cmp` (lo ascending, hi descending, a linear extension),
and derived `Hash` would have given `TimePoint(3)` and `Interval(3, 3)` different hashes while
`PartialEq` calls them equal. `PathSummary::results_in` had to route through `bounds()` too: its
old variant match sent anything that was not a `TimePoint` to `Top`, which would have collapsed
every island's progress to nothing.

### Timely's `InputHandle` is total-order only

`new_input` is gated on `T: TotalOrder`, so it is gone. Production never used it (`main.rs`,
`verify.rs` and the constructor were already on `new_unordered_input`); only 18 test call sites
did. `operators/test_infrastructure.rs` rebuilds the same shape on `new_unordered_input`:
`advance_to(TimePoint(n))` holds `open(n)` and stamps at `TimePoint(cur)`.

The scalar idiom `worker.step_while(|| probe.less_than(input.time()))` cannot be repaired by
substitution, and both obvious repairs are wrong in opposite directions: against the held island
it spins forever (the island IS strictly below the point, being wider), and against the exact
point it returns false immediately (they are incomparable) so the test reads output too early.
Replaced by `probe_live_below(&probe, tp)`, which asks the question the tests actually mean.

### What the swap actually broke, found by a five-lens audit

The compile errors were the easy half. A read-only audit over the swapped tree (capability
lifecycle, frontier reads, Ord-versus-order, bottom sentinel, dating plane), with every finding
put to an adversarial verifier, produced 19 candidates of which 10 survived. Two classes mattered.

**Class 1: a capability cannot be widened.** `time.retain(0)` and `time.delayed(&t, port)` on an
INPUT-message capability give an EXACT `TimePoint`, and nothing above an exact point is wider than
it. So `emit_cap.delayed(&TimePoint(lowest_tp))` off a retained message capability is legal only
when `lowest_tp` happens to equal the message time; otherwise timely aborts the worker. Two
operators did this:

* `cross_product` retained `time.retain(0)` and had no capability of its own. It now takes the
  one `binary_frontier` already offers, downgrades it alongside the existing GC bound, and
  releases it at EOS.
* `prev` emitted off its DATA input, which carries a `+1` path summary, so the mint demanded
  exactly `t + 1`. It now emits off its own capability, like its sibling emission already did.

The other ~29 `capas.delayed(&TimePoint(lowest_tp))` sites are UNCHANGED, and deliberately not
clamped: `open(k) <= TimePoint(lowest_tp)` iff `k <= lowest_tp`, which is exactly the old
condition. Clamping them would convert a genuine "emitted below my own capability" bug into a
silently shifted timestamp.

**Class 2: a notified time is not a prefix boundary.** This is the subtle one and it is a genuine
semantic regression, not a compile artefact. A notification at `tp` fires when no frontier element
is `<= TimePoint(tp)`. Under a total order that implied everything below `tp` was settled too.
Under the interval order it is a claim about `tp` ALONE: a frontier of
`{TimePoint(3), TimePoint(7)}` delivers a notification at 5 while 3 is still live.

That frontier is reachable today, at EOS: an operator drops its capability while several messages
at distinct time-points are still in flight, and their exact stamps are mutually incomparable. So
every consumer that read a notified time as a prefix boundary could act on a settled prefix that
was not settled:

* `aggregation` released groups up to the HIGHEST delivered notification (both binary variants),
  emitting aggregates over time-points whose data had not arrived. Wrong verdicts.
* `projection`'s dedup sweep GC'd history up to the notified time, letting duplicates through for
  a still-live time-point below it. Duplicate verdicts are wrong: MFOTL verdicts are a set per
  time-point and there is no downstream dedup.
* `next` cut the observation sequence at the notified time, discarding the DATING of time-points
  whose data had not arrived.
* `anti_join` (both variants) and `prev` advanced their output capability off it.

All six now clamp with `min(notified, settled_floor(frontiers))`. On gapless input the notified
time is always at or below the floor, so the clamp is a no-op and the correction binds only once a
frontier really has gaps. The four other `obs_seq.clean_up_tp` sites were already safe: their cut
comes from the state cleaner fed with `frontier().scalar()`, which is the floor.

Two helpers hold the invariants in one place: `advance_held` / `advance_held_tp` (forward-only,
`Top`-aware; never call `downgrade(&open(t.unwrap()))` directly, since `unwrap()` reads `Top` back
as `0` and timely panics on a backward downgrade rather than ignoring it), and `settled_floor`.

### A path summary is an offset, not a time

The swap made `LETPAST` non-terminating. `let_past_understand{,2,3}` spun at 700% CPU inside
timely's `reachability::propagate_all`, sorting an ever-growing `ChangeBatch<(Location, TDataTime)>`.

`Timestamp::Summary` was `TDataTime` itself. That conflation was invisible while times were
totally ordered. Timely keeps the summaries between two locations as an ANTICHAIN and discards
dominated ones, and around a cycle it composes repeatedly. The failing formula is

    LETPAST rec(x) = a(x) OR PREVIOUS [0,*) rec(x) IN rec(x)

so a `+1` summary sits INSIDE the feedback cycle and composing it generates offsets 1, 2, 3, ...
Under a total order `TimePoint(1)` dominates every later one and the antichain converges after a
single step. Under the interval order distinct time-points are incomparable, nothing is ever
dominated, and both the summary antichain and the runtime worklist grow without bound.

Offsets now have their own type, `TpOffset::{By(usize), Never}`, with a TOTAL order. Two rules
make it work:

* `By(0)` is the IDENTITY, so an exact stamp stays exact along an ordinary edge. Widening here
  would turn every downstream message time into an island and break every `if let TimePoint(tp)`.
* `By(k)` for `k > 0` widens to the OPEN island at `floor + k`. This is honest -- an operator that
  shifts by `k` may emit at `tp + k` OR LATER and cannot promise otherwise -- and it is what
  terminates cyclic progress. Propagating `TimePoint(t)` around a `+1` cycle gives
  `TimePoint(t+1)`, `TimePoint(t+2)`, ..., none dominated. Propagating `open(t+1)` gives
  `open(t+2)`, which IS dominated by `open(t+1)`, so the closure stops after one step exactly as
  it did before.

A consequence worth noting: with the offset semantics restored, `prev`'s original emission off its
data input is legal again, because the check becomes `open(t+1) <= TimePoint(lowest_tp)`, i.e.
`t + 1 <= lowest_tp`, verbatim the old condition. That change was reverted so the output
timestamps are bit-identical to before. `cross_product` is NOT in that category: its summary is
the default `By(0)`, so the identity leaves the exact-capability problem in place, and its fix
stands.

The general lesson for the rest of the migration: anything timely COLLAPSES BY DOMINATION is a
place where losing the total order costs termination, not just precision. Summaries were the first
such place; they are unlikely to be the last.

### The advance and the emission are two halves of one invariant

Fixing the capability ADVANCE surfaced its mirror image. Three shapes, in the order they appeared:

**Advance too far -> panic.** Under a set-shaped frontier a notification at `tp` says only that
`tp` is settled, so notifications genuinely arrive out of ascending order and a later one is a
BACKWARD downgrade. Reachable today, no gap-minting operator required: a test that holds its input
capabilities and stamps permuted time-points leaves the frontier, at the moment those caps drop,
equal to the set of in-flight message times, which are mutually incomparable.

**Advance clamped inside the callback -> stall.** The clamp is then re-evaluated only when another
notification arrives, so once the frontier drains the capability sits below it for ever and the
dataflow never finishes. So `HeldCapabilityAdvance` remembers how far the notifications have got
and re-applies `min(notified, settled_floor)` on EVERY activation. Twelve sites use it.

**Emission below the capability -> dropped verdicts.** Once the advance is honest, an operator can
still legitimately owe output below its own capability: a beta arriving at tp 6 retroactively
determines an alpha at tp 1. The old code covered this by retaining a capability minted from the
INPUT MESSAGE, which is independent of how far the operator's own capability has moved.
`register_at` destroyed that by clamping the retained time up to the operator's floor, so the
`get_capability()` fallback returned `None`, the emission was skipped, and in release builds the
`debug_assert` guarding it is compiled out. Verdicts vanished silently and intermittently. The
audit called this exactly (`register_at is a silent no-op when the operator's own cap is None`) and
it was talked out of on a reachability argument that was wrong.

The fallback is now a real one: post-EOS the retainer keeps an EXACT capability minted from the
input message, and `emit_at(tp)` prefers `tp` but drops back to the capability's own time when
exact points cannot reach each other. That time is at or below `tp`, so the batch is announced no
later than its contents. Returning `None` there is never acceptable.

One trap worth its own line: pass that fallback LAZILY. `time.retain(0)` is
`delayed(self.time())`, and under a non-zero path summary `By(1).results_in(TimePoint(t))` is
`open(t+1)`, which is not `<= TimePoint(t)`. Evaluating it eagerly as an argument panics on every
message through any operator with a shifted input, which took the suite from 3 failures to 26. The
legal exact mint there is `time.delayed(&TimePoint(tp + off_set), 0)`, the original expression,
whose offset matches the summary by construction.

### State

`cargo test --release`: 525 passed, 0 failed, 0 hangs, three consecutive runs.
`tools/regression_replays.sh`: 30 ok, 0 FAIL (3 skips are prefix-free replays absent on this branch).

## H. Why the anti-join set gate is blocked: min-stamping

The proposed next step (switch the two anti-join gates from `beta_frontier_to_info(...scalar())` to
`settled_set_of` wrapped in `BetaFrontierInfo::Elapsed`) is UNSOUND on the current representation.
An adversarial audit found it and the mechanism was verified directly.

**A batch is stamped at the MINIMUM time-point of its payload, not at a cover.** Every operator
computes `lowest_tp = results.iter().map(|(_, vec)| vec[0].start()).min()` and emits under
`delayed(&TimePoint(lowest_tp))`, while the payload is `Vec<TransmissionRange>` whose
`Multiple(a, b)` spans many time-points. The invariant the codebase states for itself is
`payload >= stamp` (relational_operators.rs, the cross_product GC comment), never `payload
subset-of up-set(stamp)`.

Under the total order that distinction did not exist: the up-set of `TimePoint(m)` was
`{m, m+1, ...}`, so a min-stamp DID cover its payload and the prefix reading was sound. Under the
interval order the up-set of `TimePoint(m)` is `{m}` alone. So:

* **The floor-only reads are still sound**, which is why the committed swap is safe. `scalar()`,
  `beta_frontier_to_info` and `settled_floor` all claim only `[0, floor-1]`, and every in-flight
  stamp `t` satisfies `floor <= t <= min payload`, so no payload can land below the floor.
* **`settled_set_of` is NOT a valid settledness oracle.** For a frontier
  `{TimePoint(3), TimePoint(7)}` it reports `[4, 6]` settled, but the message stamped at 3 may
  carry payload at 5. Releasing an alpha there is a SPURIOUS verdict. Its unit tests pass because
  they only check the frontier-to-complement arithmetic, never the stamp-covers-payload premise.

**And the gain is where the unsoundness is.** While any upstream operator still holds a capability
the rhs antichain is a single open island, and `settled_set_of` then degenerates to exactly
`ElapsedUpTo(floor-1)` -- this is already asserted by the existing test
`an_open_island_settles_exactly_its_prefix`. Gaps appear only once held capabilities are retired,
which is precisely the regime where min-stamping makes them wrong. So the swap as proposed is "no
gain where it is safe, unsound where it gains", not "strictly increases progress".

### The actual prerequisite

Stamp batches with a COVERING time, `Interval(min_payload_tp, max_payload_tp)`. Then the
antichain's up-set really does cover every in-flight payload and `settled_set_of` becomes correct
by construction: the up-set of `Interval(4, 9)` is every time whose range fits inside [4, 9], i.e.
exactly the payload, where `TimePoint(4)` covers only tp 4 and a total order had to read it as the
infinite "4 and everything after".

COST, corrected (an earlier draft of this section said "~40 sites" and undercounted). It is 40
emission sites, but 60 sites read a message time as a SCALAR tp via
`if let TimePoint(tp) = time.time()`, 54 of them in the temporal operators. Against an `Interval`
stamp those stop matching and the handler silently skips, the same shape as section G's class 1.
The consumer side is the bigger half.

UNSOLVED PIECE, to settle before starting: a covering stamp can only be minted from an OPEN
capability, because `TimePoint(m) <= Interval(m, n)` is FALSE. The post-EOS retainer fallback
(section G) holds an EXACT message capability by construction, so it cannot emit one. And if any
producer on a stream can still min-stamp, `settled_set_of` is unsound again -- the change is
all-or-nothing per stream. The likely resolution is to stop an operator from dropping its own
capability while it can still produce results, which removes that fallback path entirely.

One worry raised against this was checked and is unfounded: a covering stamp does NOT weaken
domination. `open(k) <= Interval(a, b)` iff `k <= a && b <= MAX`, which holds, so an open held
capability still swallows message stamps and the frontier antichain does not grow. Note the dual,
though: `TimePoint(m) <= Interval(m, n)` is FALSE, so a covering stamp cannot be minted from an
exact capability -- only from an open one. That is the same rule as section G.

### The narrow pilot that IS sound today

When the negated side is a BASE PREDICATE the source emits `vec![Single(*tp)]` under a capability at
`TimePoint(tp)` (source.rs), so payload equals the stamp's up-set exactly. For `p AND NOT q(...)`
with `q` a fact, the set gate is sound as-is. That is the right first consumer of `Elapsed`: it
exercises the whole set-shaped release path against a producer that already satisfies the premise,
without waiting on the covering-stamp change.

Also recorded, benign: the alpha STASH is invisible to `RangeStats` (`insert_into_alpha_stashed`
passes `&mut 0, &mut 0`, and `min_max_len` reports only `satisfactions`), so GC sweeps
over-trigger. That costs work, not correctness -- safety comes from the cut, not the trigger.

## I. The base-predicate pilot: done, sound, and it buys almost nothing yet

Wired the set-shaped release into both anti-join operators, restricted to the case section H
proved sound, behind `--settled-set-antijoin` (default OFF, so the shipping path is unchanged).

`OperatorOptions::get_settled_set_release()` is the conjunction of two things, and both are
required: the CLI flag, and a per-operator `rhs_is_base_predicate` that the constructor sets with
`matches!(*e2, Fact(_, _))` in the `Antijoin` arm. The flag alone must not enable it, because every
derived stream is stamped at its MINIMUM payload time-point.

Both premises were verified rather than assumed:
* the source emits `vec![Single(tp)]` under the fact's own capability at `TimePoint(tp)`
  (source.rs:142, `tp_opt` comes from `time.time()`), so payload equals the stamp's up-set;
* `distribute` is `flat_map` -> `exchange` -> `map` (support_operators.rs:46), all of which preserve
  the message time and clone ranges without splitting, so it cannot break that.

All THREE release paths per operator were converted, not just the obvious one: the arriving-alpha
gate, the frontier-advance unpark, and the EOS flush. The middle one needed a replacement for
`new_frontier`'s scalar monotonicity check, since a settled set is not totally ordered: "did it
advance" becomes "did it change", against a per-operator `prev_settled`.

### What it measures

Verdict sets are IDENTICAL flag-on vs flag-off across 4 formulas x 4 worker counts (16/16), so the
pilot is verdict-neutral as required. The path is genuinely live, not inert: with the flag on, some
batches split (`374-375` becomes `374` then `375`) because the two time-points are released
separately.

But the progress gain is essentially nil. On a trace with severe lateness on the negated side
(B facts up to 120 tps late, sparse watermarks), output batch counts are:

    w=1  542 vs 542      w=2  542 vs 542      w=4  542 vs 542      w=8  542 vs 543

This is the prediction from section H, confirmed: while any upstream operator still HOLDS a
capability the rhs antichain is the single open island `Interval(k, MAX)`, and `settled_set_of` then
degenerates to exactly `ElapsedUpTo(k-1)`. The source downgrades its capability with
`advance_held_tp`, which keeps it an open island, so gaps never appear mid-stream at all -- only in
the narrow window at EOS where held capabilities are released and several exact message stamps are
still in flight. That is where the single extra batch at w=8 comes from.

So the gate is now correct and ready, and the thing that actually unlocks it is unchanged from
section H: COVERING STAMPS (`Interval(min_payload, max_payload)`), plus operators that deliberately
mint more than one capability. Until then this flag is a correctness-preserving no-op with a
measurable-but-tiny effect at EOS.

### Independent check on the committed swap

While the pre-swap binary was built for comparison, `fb4032c2` and the swapped tree were diffed on
verdict sets over 6 formulas x 2 worker counts: 12/12 IDENTICAL, including formula families the
unit suite exercises only indirectly (SINCE, ONCE-over-anti-join). Good evidence the timestamp swap
is verdict-preserving and not merely test-passing.

### Pre-existing defect found in passing, NOT caused by this work

`(ONCE [0,3] A(x0,x1)) AND NOT B(x0,x1)` yields 1366 verdict (tuple, tp) pairs at 1 worker and 1360
at 6 workers, reproducibly, e.g. `('1,3', 86..88)` missing at w=6. Verdicts must not depend on
worker count. Confirmed present at `fb4032c2` with the same 1366/1360 split, and flag-independent,
so it predates both the swap and the pilot. Distinct from Bug 12 (a teardown wedge, no lost
verdicts). Not investigated further.

Gates: `cargo test --release` 527 passed / 0 failed / 0 hangs; `tools/regression_replays.sh` 30 ok
/ 0 FAIL.
