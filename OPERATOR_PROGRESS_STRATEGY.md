# Which operator follows which progress strategy

Built 2026-07-30 against `3d97b0e7` (branch `tp-interval-timestamp`) by reading the code. Every
row is backed by a file:line that was actually read; cells marked **?** were not established and
must not be relied on.

## STATUS: what ships, what is inert, what is only a prototype

(Updated 2026-07-30, final. The sections below retain their original claims as history.)
**Bottom line: THE DEMONSTRATION IS ACHIEVED IN THE REAL MONITOR.** On the straggler fixture,
streamed over stdin with the input's per-time-point elapses, the prefix gate withholds every one
of its 719 verdict lines until the input closes, while `--settled-set-antijoin` streams 789 lines
out with the straggler still live (6 residual at close) -- verdict SETS identical at 795 pairs.
Gaps originate at the input (`>ELAPSED tp<` lines held as an island-list complement over
both input handles), travel timely's native progress plane through the transparent source into
the anti-join, and are released through by `settled_set_of`. No shadow plane, no side channel.
Watermark-only traces are bit-identical to before (6/6 differential): the island list degrades to
the single open tail. Widening step 1 is DONE: the guard is the recursive `subtree_is_covering` check (LETPAST and
let-bound subtrees excluded; the pilot's syntactic match also had a hole, since a let-bound Fact
is not a base predicate). Measured on the straggler fixture: a UNION negated side streams 727
verdict lines through the gap (prefix gate: 0), sets identical. Widening step 2, the
operator-internal hulls, is DONE for the once pair AND the since pair (see the
"Operator-internal hulls" and "Since-family hulls" sections): a TEMPORAL negated side now
streams through the gap, `ONCE [0,3] B` at 592 lines and `B SINCE[0,3] C` at 767 lines (prefix
gate: 0 for both), sets identical flag on/off, because the operators publish per-island bounded
claims instead of collapsing the gap at their tail. The claim calculus is operator-generic: the
since transfer cost one new inequality (the witness chain riding ts monotonicity) plus the
guaranteed/best-effort claim split that is the general LETPAST composition rule for hulls. The
collapse point demonstrated by step 1 is removed for bounded past windows; unbounded windows
(`ONCE [0,inf)`, `SINCE [0,inf)`) still collapse, which is semantics, not a limitation (a
straggler can affect every later time-point). Remaining in the family: neg_since (subscriber
release machinery) and the aggregation ops (scalar release plane), both scoped in the
since-hulls section.

The earlier status, kept for history: **the monitor's soundness half is FINISHED and its
behaviour is still prefix-only, by design.** Gaps are expressible (the interval swap), readable (`bounds()`
consumers, `settled_set_of`), and as of the covering-stamp flip MEANINGFUL: every stamp in the
monitor covers its payload, so the settled set is a correct oracle for every stream modulo the
documented clamp-cover waivers. The owed-set discipline holds monitor-wide and the retainer is
deleted. All of it is verdict-identical, which was the design: the one remaining step, PERSISTENT
multi-island publication (per-key bounded hulls, prototype-only today), is the step that changes
behaviour, reawakens OPEN ISSUE 2, and carries the demonstration. Original status below.

### 1. In the monitor, ON by default (commit `0908cd9d`)

Every user gets this. Verdict-identical to pre-swap: 12/12 verdict sets matched `fb4032c2` over
6 formulas x 2 worker counts, 525 tests, 30 replays.

- `TDataTime::Interval` and the reverse-containment order; `TotalOrder` removed
- `TpOffset` path summaries (`By(0)` / `By(1)`), which is what fixed LetPast non-termination
- capabilities are OPEN islands, advanced through `advance_held` / `advance_held_tp` /
  `HeldCapabilityAdvance` (12 sites)
- `settled_floor` clamps on every notification-driven cut: aggregation (both variants), projection,
  next, prev, both anti-joins
- `cross_product` holds its own capability instead of retaining an exact input one
- `MinimalCapabilityRetainer::register_at` / `emit_at`, with a LAZY fallback
- `FrontierScalar::scalar()` / `floor_tp()`, and `settled_set_of` (defined and unit-tested, but not
  called on the default path)

### 2. In the monitor, OFF by default (commit `3d97b0e7`)

`--settled-set-antijoin`. Compiled in; never executes unless the flag is passed AND the negated side
is a base predicate (`settled_set_antijoin: false` at types.rs:530; the gate is the conjunction).
Measured with the flag ON: verdicts identical, progress gain ~nil (542 vs 542 output batches at
w=1/2/4, 542 vs 543 at w=8).

### 3. Prototype only, never in the monitor

`src/bin/settled_poc.rs`. A SEPARATE binary with its OWN timestamp type `Rng` (self-contained -- it
does not appear anywhere in `src/` outside that file), and the ONLY use of `CapabilitySet` in the
whole tree. Every payoff number quoted below (median step 155 vs 301) comes from here, on a
synthetic straggler fixture.

### 4. Design only, no code at all

Covering stamps, capability sets, the composition rule, and the recommended ordering. These exist as
prose in this file and in sections G/H/I of REUSE_LEDGER.md. Nothing is implemented.

**Two issues block or bound covering stamps, and neither shows up as a compile error or a test
failure.** (1) The three post-EOS fallback sites hold an EXACT capability and so cannot emit a
covering stamp at all, and one min-stamping producer left on a stream re-breaks every settled-set
reader downstream. (2) A `+1` path summary discards the covering upper bound, so gaps do not
propagate through the ten `By(1)` operators. See the two OPEN ISSUE headings near the end of this
file before starting.

## The three declarations

A total order let an operator collapse all of these into one scalar, because `TimePoint(k)` meant
"k and everything after". The interval order separates them, and each one broke differently during
the swap (sections G, H of REUSE_LEDGER.md).

| declaration | question | type today | where it lives |
|---|---|---|---|
| **summary** | how does a time at my input map to a time at my output? | `TpOffset::{By(k), Never}` | the `summary_data` argument at construction |
| **capability** | what may I still produce? | open island `Interval(tp, MAX)` | `advance_held_tp` / `HeldCapabilityAdvance` |
| **stamp** | what does *this batch* cover? | exact `TimePoint(min_payload)` | `session(&cap.delayed(&...))` |
| *(read side)* | how do I read my inputs' progress? | scalar floor, or settled set | `scalar()` / `settled_set_of` |

## The stamping strategies, which is what covering stamps turn on

Three strategies, and only one of them needs changing.

### 1. COVERING — payload equals the stamp's up-set

| operator | file:line | evidence |
|---|---|---|
| source (fact emission) | [source.rs:169](src/operators/source/source.rs:169), :177, :216, :227 | emits `vec![Single(*tp)]` under `&time`, where `tp` comes from `time.time()` ([:142](src/operators/source/source.rs:142)). Payload is the single time-point that *is* the stamp. |

This is the only true producer, and it is already correct. Everything downstream inherits from here.

### 2. TRANSPARENT-PRESERVING — re-emits under the INCOMING stamp, payload a subset of what arrived

These neither fix nor break the property: output payload ⊆ input payload, under the input's own
stamp. So if the input satisfies payload ⊆ up-set(stamp), the output does too.

| operator | file:line | why the payload cannot widen |
|---|---|---|
| join, join_equal_attrs | [relational_operators.rs:139](src/operators/relational/relational_operators.rs:139), :180, :239, :265 | `join_with_stash` INTERSECTS the arriving positions with the stash, so `join_res ⊆ sats` |
| union, union_equal_attrs | [:314](src/operators/relational/relational_operators.rs:314), :330, :380, :395 | `insert_into_shallow_stash` returns only the newly-added positions, so `res ⊆ sats` |
| projection | [quantifier_operator.rs:61](src/operators/quantifiers/quantifier_operator.rs:61) | `DedupSequence::dedup` filters the arriving payload, so `raw_out ⊆ sats` |
| let_stream | [let_stream.rs:50](src/operators/let_stream/let_stream.rs:50) | forwards the buffer under `&time` |
| distribute | [support_operators.rs:199](src/operators/support/support_operators.rs:199), and the `flat_map`/`exchange`/`map` at [:46](src/operators/support/support_operators.rs:46) | routes and clones ranges; changes neither the time nor the range set |
| filter, equality, extend | [filters.rs:62](src/operators/filter/filters.rs:62), :70, :92, :100, :121, :137 | pure `Stream::filter` / `Stream::map` on `(valuation, ranges)`. Both preserve the message time, `filter` drops whole tuples without touching ranges, and `map` (equality/extend) reshapes the VALUATION only. No `session(` call and no capability of its own. |

### 3. MIN-STAMPING — mints a fresh stamp at the batch's minimum, so payload can exceed it

Every one of these computes `lowest_tp = results.iter().map(|(_, vec)| vec[0].start()).min()` and
emits under `delayed(&TimePoint(lowest_tp))`, while the payload is `Vec<TransmissionRange>` whose
`Multiple(a, b)` spans many time-points. **These are the operators covering stamps must change.**

| family | file | operators |
|---|---|---|
| relational | [relational_operators.rs](src/operators/relational/relational_operators.rs) | anti_join, anti_join_equal_attrs, cross_product |
| past temporal | [past_operators.rs](src/operators/past_temporal/past_operators.rs) | once (finite/infinite), since, neg_since, prev, and the agg variants |
| future temporal | [future_operators.rs](src/operators/future_temporal/future_operators.rs) | eventually, until, neg_until, next, and the agg variants |
| merged (flag-off) | merged_join, merged_union, merged_anti_join, multi_temporal_operator | behind `--merged-connectives`, default off |

### 3b. A sub-case: the post-EOS fallback stamps at a retained capability's own time

| site | file:line | note |
|---|---|---|
| cross_product fallback | [relational_operators.rs:994](src/operators/relational/relational_operators.rs:994) | `session(&emit_cap)` with no `delayed` |
| neg_since / once fallbacks | [past_operators.rs:2537](src/operators/past_temporal/past_operators.rs:2537), [:3253](src/operators/past_temporal/past_operators.rs:3253) | via `MinimalCapabilityRetainer::emit_at` |

These hold an EXACT message capability by construction, and `TimePoint(m) <= Interval(m, n)` is
FALSE, so they **cannot** emit a covering stamp. This is the unsolved piece from section H: one
remaining min-stamping producer on a stream makes a settled-set reader unsound again. The likely fix
is to stop an operator dropping its own capability while it can still produce results, which deletes
this path.

## Summaries actually declared

Only the past operators declare a non-zero summary. Nine sites, all the same conditional shape
`if interval.get_start() == 0 { By(0) } else { By(1) }`:
[186](src/operators/past_temporal/past_operators.rs:186), 652, 912, 1381, 1855 (Prev, unconditional
`By(1)`), 2007, 2440, 2811, 3049.

Everything else is `TpOffset::default()` = `By(0)`, the identity. `scope.feedback` for LETPAST is
explicitly `By(0)` ([dataflow_constructor.rs:251](src/dataflow_constructor/dataflow_constructor.rs:251)).

This matters because a non-zero summary inside a cycle is what broke LETPAST termination, and
because `By(k>0)` widens to an open island, which is what lets the cyclic closure collapse again.

## Read-side strategies

| strategy | who | note |
|---|---|---|
| scalar floor via `scalar()` / `floor_tp()` | almost everything | conservative: claims only `[0, floor-1]` settled, which is sound under min-stamping |
| state cleaner fed with `scalar()` | the temporal GC cuts | derived from the floor, so equally sound |
| notificator time, CLAMPED to `settled_floor` | the 12 `HeldCapabilityAdvance` sites | a notified time is NOT a prefix boundary; see section G |
| settled SET via `settled_set_of` | anti_join, anti_join_equal_attrs only | behind `--settled-set-antijoin` AND `rhs_is_base_predicate`; see sections H, I |

## What this table says about the plan

1. The source is already covering, and category 2 preserves. So **a pipeline built only from
   transparent operators over base predicates is already covering end to end.** That suggests the
   pilot's `rhs_is_base_predicate` guard is narrower than necessary -- `A AND NOT (B AND C)`,
   `A AND NOT (B OR C)` and `A AND NOT (EXISTS x. B)` should be sound too. NOT YET VERIFIED as a
   change; the transparency of every operator on the negated side would have to be established, and
   the recursive check on the negated subtree written and tested.
2. Covering stamps are confined to category 3, plus deleting the 3b fallback path. Category 2 needs
   no change at all, which is a smaller blast radius on the *producer* side than the raw
   40-emission-site count suggests.
3. The consumer side remains the bigger half: 60 sites read a message time as a scalar tp via
   `if let TimePoint(tp) = time.time()`, 54 of them in the temporal operators, and an `Interval`
   stamp makes those silently stop matching.

## How settledness composes through an operator

The rule is not "the minimum of the input floors", which is what a single held capability forces
today. Nor is it plain intersection everywhere: each operator transforms its inputs' settled sets by
its own TEMPORAL REACH.

| operator class | reach | rule |
|---|---|---|
| join, union, anti-join, cross_product | 0 | `settled(out) = settled(lhs) INTERSECT settled(rhs)` |
| ONCE / EVENTUALLY / SINCE / UNTIL `[a,b]` | the window | `t in settled(out)` iff the WHOLE window `W(t)` is inside the input's settled set -- an EROSION, not an intersection |
| PREV / NEXT | 1 | erosion by one position |

Equivalently on the live side, which is what a capability actually holds:
`live(out) = live(lhs) UNION live(rhs)`, dilated by the reach.

Two consequences.

**The erosion is in the TIMESTAMP domain, not the time-point domain.** A window `[a,b]` is over
timestamps, and time-points map to timestamps non-uniformly (ties, and undated positions). So
eroding a settled SET means translating each island boundary through `ObservationSequence`, which is
exactly what `safe_cut_off`
([future_shared_functionalities.rs:111](src/operators/future_temporal/future_shared_functionalities.rs:111))
already does for the single scalar case: resolve the frontier tp to its ts, shift by the interval
bound in the ts domain, map back to a tp. The set version is the same translation applied per island.

**Gaps are AMPLIFIED by temporal depth.** One missing time-point inside an upstream window does not
cost one downstream position, it costs a run of roughly the window width, because every output
position whose window covers the hole becomes undecidable. So the payoff from carrying gaps is
largest close to the source and decays with each temporal operator above it. That argues for
measuring the win at the shallowest anti-join, not at the top of a deep formula.

## Why today's answer is the minimum, and what would change it

A single held capability can express exactly ONE island, so an operator physically cannot publish a
gapped output frontier. `Interval(min_floor, MAX)` is the coarsest over-approximation of
`live(lhs) UNION live(rhs)`: it contains the true union, so it is SOUND, but it collapses every gap
into a prefix. Verified: 26 sites hold `Option<Capability<TDataTime>>` and `CapabilitySet` occurs
only in the throwaway `src/bin/settled_poc.rs:932`, never in an operator.

So two independent things must change, and they fix different halves:

| declaration | fixed by | without it |
|---|---|---|
| what a BATCH contains | covering stamps | a settled-set reader over-claims (section H) |
| what an OPERATOR still owes | capability SETS | gaps cannot be published at all |

Ordering argument, with one part corrected by measurement:

* Capability sets WITHOUT covering stamps would be unsound. An operator holding `[3,5]` and
  `[9,MAX]` publishes a frontier whose complement claims `[6,8]` settled, while an in-flight batch
  stamped `TimePoint(4)` can carry payload at 7.
* Covering stamps WITHOUT capability sets are sound but nearly inert. While a capability is HELD,
  `open(k)` dominates every message stamp with `a >= k`, so the antichain collapses to one island.
  CORRECTION to an earlier claim that "no gap ever forms": gaps DO form transiently once the
  capability is RELEASED at EOS and several incomparable exact stamps are still in flight. That is
  measured, not hypothetical -- it is the single extra output batch at w=8 in section I of
  REUSE_LEDGER.md. So the honest statement is "fires only in the EOS window", not "never".

That still puts covering stamps first: they are a no-behaviour-change prerequisite, and capability
sets are what turns a transient EOS effect into the general case. NOTE: this ordering has NOT been
independently checked -- two attempts to audit it lost every agent to API 529s.

## What capability sets would cost

Machinery that assumes a single held capability, from most to least invasive:

- every emission site: `session(&cap.delayed(&TimePoint(lowest_tp)))` picks ONE capability to stamp
  under. With a set, a batch spanning several islands must either be split per island or stamped
  under a covering interval that spans them (which re-raises the covering-stamp question).
- `HeldCapabilityAdvance` and `advance_held_tp` / `advance_held` (src/types.rs) plus their 12 call
  sites: all are "move the single capability forward".
- `MinimalCapabilityRetainer`: retains ONE capability, and `compare_and_get_lower` picks a single
  minimum.
- the EOS paths that set `cap = None`.

`settled_poc.rs:932` (`CapabilitySet::from_elem`, then `downgrade`/`delayed`/`insert`) is a worked
reference for the intended shape; the PoC's step 3 already ran a chain this way.

## The effect, measured in the prototype

`src/bin/settled_poc.rs` already carries both gates and records the first emission step per
(tp, tuple). On its fixture, verdict counts are IDENTICAL and release timing is not:

| mode | first verdict | median | last |
|---|---|---|---|
| `--islands` (gap-aware) | step 2 | **step 155** | 301 |
| `--floor` (prefix-only) | step 301 | **step 301** | 301 |

795 verdicts either way. The prefix gate withholds EVERY verdict to the end of the trace; the set
gate streams them out continuously.

CAVEAT, stated because it bounds what this proves: the fixture is
`data/Regression/pf_straggler.csv`, built so that "tp 0 never elapses and tps 1..299 do". It is a
deliberately adversarial single-straggler trace, so this is the mechanism's CEILING, not an expected
average. What it establishes is that the payoff is real and large WHEN a straggler pins the prefix,
which is the pathology the whole design targets. What it does not establish is how often real traces
look like that.

## Recommended order, with the reason

Ordered by what each step PROVES, matching the rule already set in REUSE_LEDGER.md section F.
This is research: the deliverable is a working demonstration that an out-of-order MFOTL monitor can
carry per-time-point settledness on timely's native progress plane. A net performance cost is
acceptable and is not a reason to stop.

1. **Covering stamps** (section H). The SOUNDNESS prerequisite: it makes the frontier's gaps mean
   what a settled-set reader assumes. Changes no behaviour on its own, so it can land and be
   verified independently. The 3b post-EOS fallback must be solved INSIDE this work, not before it.
2. **Capability sets**, so an operator can publish more than one island. This is the step that makes
   gaps exist in the real monitor rather than only in the prototype.
3. **Demonstrate end to end**: reproduce the prototype's release-latency result
   (`--islands` vs `--floor`) in the actual monitor. That is the research claim -- the mechanism, and
   what it enables on out-of-order input -- not a speedup number.

CORRECTION to an earlier note in this file: closing the 3b hole by "not dropping the capability
while results are still derivable" is NOT the small fix it was made to sound like. The EOS branch of
neg_since carries a comment from a previous session recording that exact attempt --
"downgrading on time+lhs alone lets `cap` race past outstanding betas and the emit path then panics
... or unwraps an empty MinimalCapabilityRetainer after `cap = None`" -- which is why the condition
requires ALL THREE frontiers today. The fallback path is live and known-live, not dead code.

## What the bundled traces look like

"Calibrate" means one measurement: **how far does the settled PREFIX lag the settled SET on real
traces?** That difference is the entire payoff. Today's gate can use the prefix; a gap-aware gate
could use the set; if the two are never far apart, gaps buy nothing regardless of how elegant the
mechanism is.

A trace's out-of-orderness bounds that difference, because a low time-point can only be unsettled
while higher ones are settled if its data arrived late. Measured as `max(running_max_tp - tp)` over
the first 1M lines:

| trace | late facts | max lag | mean lag |
|---|---|---|---|
| `Nokia/select_debug.csv` (the real-world one) | 0.00% | **0** | 0 |
| `Linear/100K100TS.csv`, `Star/100K100TS.csv` | 0.00% | **0** | 0 |
| `Linear/100K2md*sd_out_of_order.csv` | ~24% | **1** | 1.0 |
| `Linear/100K5md*sd_out_of_order.csv` | ~68% | **4** | 2.3 |
| `Regression/pf_straggler.csv` (the PoC fixture) | by construction | **~300** | -- |

So on the bundled data the prefix can lag the set by at most about FOUR time-points, against ~300 in
the fixture every payoff number in this document comes from. Two orders of magnitude.

**What this establishes:** the gap WIDTH is small on this data, and gap width is a necessary
condition for payoff. That is a solid negative signal, and the strongest part of it is that
`Nokia/select_debug.csv`, the production-derived trace, is perfectly ordered.

**What it does NOT establish**, and would be dishonest to claim:
- It bounds gap width, not withheld TIME. A narrow gap can still withhold a wide region, because a
  temporal operator erodes by its window: one late time-point stalls a run of roughly the window
  width at each temporal level above it (see the composition rule above). A 4-wide gap under a
  60-wide window is not a 4-position effect.
- Watermark cadence was not measured. Settledness advances when watermarks pass, so if watermarks
  are emitted in blocks the gap structure follows them rather than fact arrival.
- Four traces sampled out of ~180.

**What it is FOR.** Not a go/no-go -- this is research, and the mechanism is the contribution
whether or not it pays on any particular workload. It is experimental design input: it says the
bundled traces will not EXHIBIT the phenomenon, so a demonstration run on
`Linear/100K5md*_out_of_order.csv` would show almost nothing, and the straggler fixture (or a
generator parameterised to a real lateness distribution) is the right workload to demonstrate on.
Read it as "here is which trace makes the effect visible", not as "here is whether to proceed".

## Covering stamps, per operator: what changes and what to rule out

> **THE TWO OPEN ISSUES.** Everything else about covering stamps is mechanical. These two are not,
> and neither is discovered by the compiler or by the existing suite:
>
> **(1) The three post-EOS fallback sites cannot emit a covering stamp AT ALL.** They hold an EXACT
> message capability, and `TimePoint(m) <= Interval(lo, hi)` holds only when `lo == hi == m`. Leaving
> them min-stamped re-breaks soundness, because ONE min-stamping producer on a stream is enough to
> make every settled-set reader downstream over-claim. There is no local fix: the operator must stop
> dropping its own capability while results are still derivable, and section H records a previous
> session already trying that and backing off.
>
> **(2) A `+1` path summary DISCARDS the covering upper bound**, so gaps do not propagate through
> those operators. This is in code written during the swap, and it cannot simply be made
> width-preserving without reintroducing the LETPAST non-termination. It is a BOUNDARY rather than a
> blocker -- the anti-join is `By(0)` and unaffected -- but it must be stated in any writeup, because
> it decides which operators the demonstration can claim to cover.
>
> Details below. The mintability and multiple-emission questions are cleared; the
> consumer rewrite is plain work with a sequencing constraint.

### The producer change is uniform

Every min-stamping site uses the same idiom, 25 of them character-identical:

```rust
// today
let lowest_tp = results.iter().map(|(_, vec)| vec[0].start()).min().unwrap();
output.session(&cap.delayed(&TimePoint(lowest_tp))).give_container(&mut send_result);

// covering
let lowest_tp = results.iter().map(|(_, vec)| vec[0].start()).min().unwrap();
let highest_tp = results.iter().flat_map(|(_, v)| v.iter()).map(|r| r.end()).max().unwrap();
output.session(&cap.delayed(&TDataTime::Interval(lowest_tp, highest_tp)))
      .give_container(&mut send_result);
```

`results` is in scope at every site, so the upper bound costs one extra fold. Use
`.map(|r| r.end()).max()` rather than `v.last()`: the ranges are sorted today by
`merge_new_ranges`, but the fold does not depend on it. `Interval(t, t)` needs no normalising --
it is `==` to `TimePoint(t)` and hashes the same -- though a `TDataTime::covering(lo, hi)` helper
that returns `TimePoint` when `lo == hi` keeps `Debug` output readable.

### Cleared: mintability introduces no new failures

`cap.delayed(&Interval(lo, hi))` is legal iff `cap.time() <= Interval(lo, hi)`. For a held OPEN
island `open(k)` that is `k <= lo && hi <= MAX`, i.e. `k <= lo` -- character for character the
condition that `TimePoint(lo)` already had. So the ~35 sites emitting off an operator's own
capability need no guard they do not already satisfy.

### RESOLVED for the three pilot operators: OPEN ISSUE 1 (see below for the residue)

`cross_product`, `once_infinite` and `neg_since` now hold an owed-islands `CapabilitySet`
(tail-only form: the open tail at the settled floor over ALL their inputs, downgraded as the last
statement of every activation, emptied when no input has a floor left). The retainer, the
`register_at` mints, the `held_advance` bookkeeping, the vestigial advance-only
`FrontierNotificator`s and the post-EOS fallback emissions are DELETED in those three; emission
mints from the set via `emit_from_set` (types.rs). Verified: 535 tests x3, 30 replays, and 8/8
verdict sets identical against a pre-conversion binary, including the `+1`-summary paths
(`ONCE [2,*)`, `NOT-SINCE`).

Residue, stated so it is not mistaken for done: (a) tail-only means NO bounded islands yet -- the
set publishes a single open tail, so mid-stream gaps still cannot appear; the full owed-islands
form (per-key hulls as bounded `Interval` elements) is the next increment. (b) `emit_from_set`
clamps to the set floor when the batch's lowest tp sits below it, mirroring cross_product's old
clamp; by the floors argument that branch is unreachable, but it is a clamp, not a proof. (c) The
once_finite / since / agg family still runs the retainer (`compare_and_get_lower` +
`get_capability` fallbacks) and is the follow-on conversion.

### The follow-on: converting the once_finite / since family off the retainer

Five operators ran the retainer, in two shapes. PLAIN (`since_finite`, `since_infinite`,
`once_finite`): DONE. One claim in the original version of this paragraph was WRONG and cost a
deadlock to discover: the narrow advance lists (since: time+lhs; once: time only) were not missing
inputs to be widened -- they were the LETPAST deadlock avoidance. A `SINCE`/`ONCE` whose interval
start is >= 1 is a strict-past guard, so its rhs/data input may carry the feedback edge
(`LETPAST rec(x) = (a(x) OR ONCE [1,10) rec(x)) IN ...` is an accepted form), and a tail waiting
on that input waits on the loop's own output: `let_past_prev_almost_same_1` spun the moment the
tail spanned all inputs. The correct owed-set form is the idiomatic 1b strategy, forced early:
tail over the NON-feedback-capable inputs only, plus a mint-at-arrival exact island
(`caps.insert(time.delayed(&TimePoint(tp + off_set), 0))`) per message on the excluded input,
dropped by the end-of-activation downgrade -- exactly the envelope the per-activation retainer
provided, expressed as set elements. `once_infinite` was retro-fitted to the same form (its
f1c656f4 tail spanned time+data and carried the same latent deadlock). Verified: 535 tests x3,
30 replays, 16/16 pre-vs-post verdict sets identical including every off_set=1 path.

LETPAST (`since_agg_let_past`, `once_agg_let_past`, chosen under `get_is_in_let_past()`): the real
work, for three reasons. (1) They sit INSIDE the feedback cycle, so a tail that waits on the
feedback-carrying frontier waits on itself -- deadlock; this is why their advance lists are so
narrow today. The tail must span only the non-feedback inputs. (2) `reset_if(tp)` is a hand-rolled
SECOND island: a capability held across activations at an exact point below the tail. The honest
conversion inserts the arrival-minted capability into the set and lets `downgrade` carry it while
owed -- the first genuine multi-element capability set in the monitor, and the first published
frontier with a real island antichain (where OPEN ISSUE 2 becomes live rather than theoretical).
(3) The `lowest_tp.max(floor)` clamp is LOAD-BEARING there: a feedback round can re-surface an
aggregate one tp below the retained capability, and the clamp stamps it up, justified in-code by
the accepted LetPast forms emitting terminally. That is the one knowing waiver of the
stamp-covers-payload invariant; it must stay documented.

Failure mode of getting the cyclic tail wrong: a SPIN or deadlock, not a test failure. Gates: the
letpast-agg-multiworker-deadlock replay (60 hammer runs) exists because this machinery deadlocked
before; add timeout guards and include LETPAST formulas in the pre/post binary differential, which
the recorded table does not cover.

Order: plain group first, one operator per commit with the full battery; then the LetPast pair one
at a time. Payoff at the end: `MinimalCapabilityRetainer` reaches zero users and the module is
deleted; issue 1 closes monitor-wide; and the multi-island set the LetPast pair forces into
existence is the precondition for per-key bounded hulls, which is what lets mid-stream gaps appear.

### The LetPast pair: two conversion designs attempted, both REFUTED, reverted

The pair (`since_agg_let_past`, `once_agg_let_past`) remains ON the retainer. Two designs were
tried in one sitting and the gates refuted both; the tree is reverted to the trio state and
verified green (30/30 replays twice, both hammers included). What each attempt established:

**Design 1, persistent exact islands** (faithful `reset_if` as set elements): two real failures.
(a) The mint was illegal on the binary template's TIME input: `past_binary_frontier` attaches the
`summary_data` connection to the DATA input only, leaving time at `By(0)`, so
`time.delayed(&TimePoint(tp + off_set))` panics for off_set = 1 -- the old code never evaluated
this expression because `register_at`'s message-mint was LAZY. (The ternary template attaches the
summary to ALL inputs, which is why the since-flavoured replays passed.) (b) After fixing (a): a
SELF-DEADLOCK, 30/60 hammer runs hung. A persistent below-tail island pins the loop edge, the
pinned edge pins the release floor, and the release floor is the only thing that retires islands.
The old retainer never held below-tail exacts in its main path -- `register_at` minted from the
OWN capability, open at the floor -- so "faithful reset_if persistence" was MORE retentive than
the original and deadlocked where it did not.

**Design 2, per-activation islands + aggressive empty** (set emptied once the safe inputs drain,
loop progress riding in-flight messages): refuted by the ORACLE, not by teardown -- the
letpast-*-diff replays diverged from VeriMon (missing verdicts). Emptying the set while the loop
is live drops emission rights that later feedback rounds still need across activations.

So the pair genuinely needs the retainer's exact envelope, which neither pure form provides: MORE
than per-activation, LESS than until-released persistence. The most promising third design,
worked out but NOT attempted: the old joint frontier effect of (own cap, retained cap) is a
SINGLE open island at `min(advance_target, lowest_unreleased_registration)` -- two open islands
always collapse to the lower one, so the retainer was never really a second island, it was a LAG
on the tail. That is one tracked `retained_floor: Option<usize>` (set at registration to
`max(tp + off_set, set_floor)`, kept as a running min; cleared when the release floor passes it,
and at EOS) feeding `downgrade_owed(caps, min(tail, retained_floor))`. The unresolved question is
the EOS condition inside the cycle: the old all-frontiers-empty test interacts with the loop's own
frontier in a way this session did not pin down, and the ~50% historical teardown flake lives
exactly there.

**Harness gotcha recorded the hard way:** `tools/regression_replays.sh` runs prebuilt
`./target/release/{timelymon,verify}` and never rebuilds. A `cargo check` or a `--bin verify`
build leaves `timelymon` STALE, producing phantom FAILs (or phantom passes) against the wrong
source. Rebuild ALL release binaries before trusting a replay run. This also retroactively
weakens design 2's hang readings (stale binary from design 1), though its oracle divergence alone
refutes it.

### FIXED AND RE-LANDED: the drop was same-activation span-vs-exact-islands, not a release lag

The traced failing run corrected the mechanism recorded below: arrival and emission are in the
SAME activation, there is no cross-activation lag. After the time input drains, the set holds only
exact arrival islands, and a batch whose span is covered by the UNION of islands but by no single
element (`EMIT lo=1 hi=2 set=[TimePoint(1), TimePoint(2)] -> DROPPED`) is honestly uncoverable.
Pre-flip, the exact min-stamp lie masked exactly this.

The fix: through a `By(k >= 1)` connection a message legally mints an OPEN island
(`results_in(TimePoint(t)) = open(t+k) <= open(t+k)`), which is also the honest reach declaration
-- the message may cause output at t+k and BEYOND. Open islands collapse to their minimum and
cover any span; same per-activation lifetime, so teardown is unaffected. `off_set = 0` keeps the
exact mint (open is unmintable through `By(0)`, and a strict-past guard means off_set >= 1 inside
every LETPAST cycle, so the By(0) case never faces the drained-tail state mid-run).

With the fix, the producer flip is RE-LANDED. Gates: six consecutive full suites (the
load-dependent sentinel included), 30/30 replays, the deadlock hammer 60/60 twice, 16/16
pre-vs-post verdict sets identical (including the LETPAST-agg formulas), pilot flag on/off
identical. Every stamp in the monitor now covers its payload; `settled_set_of` is a correct
oracle for every stream except the clamp-cover waiver cases recorded in the flip decisions.

### The sweep: ATTEMPTED AND REVERTED -- three mechanisms established, one latent bug exposed

The full sweep was executed (phase A: the eight owed-set emissions, committed and REVERTED; phase
B: the 34 direct mints, never committed) and the gates refused it. What the attempt established,
each the hard way:

1. **The sentinel is load-dependent and single-run greens are FALSE greens for it.**
   `let_past_prev_almost_same_1` (once_finite inside a two-hop LETPAST cycle) passes solo 6/6 and
   fails ~2/3 under parallel suite load. Phase A's single-suite gate passed once and was wrong.
   Any gate involving this sentinel must run the full suite at least three times.

2. **The drop mechanism, precisely:** after the safe input drains, the trio's `downgrade_owed`
   empties the set; a feedback round's RELEASE fires one activation after its arrival (the release
   gate reads frontier scalars, which advance only after the message is consumed), so the
   per-activation island is gone and the emission finds an empty set. Post-flip that returns
   `None` honestly and the compiled-out assert drops the verdict. The state is LATENT PRE-FLIP
   (this sentinel was in the pilot-era flaky list at low rate); the flip makes it frequent,
   plausibly because covers fragment the time buckets (messages that shared `TimePoint(lo)` now
   carry distinct `Interval(lo, h)` stamps), shifting activation scheduling onto the lag.

3. **Freeze wedges multi-hop cycles.** Keeping a frozen tail after external inputs close pins the
   loop frontier THROUGH intermediate operators (union + once), and the dataflow never completes:
   0% CPU teardown wedge. Single-operator cycles are exempt (their own-cap projection does not
   reach their own input), which is why the LetPast agg pair's traced teardown showed empty
   frontiers with the capability held, and why the freeze discipline is CORRECT for the pair and
   WRONG for the trio. Cycle shape matters; "the LetPast discipline" is not one thing.

4. **Covering arrival islands do not fix the drop** (attempted: islands spanning the incoming
   message's cover). Span width was never the issue; island LIFETIME is -- the island dies at the
   downgrade one activation before the release needs it.

Directions for the next sitting, in preference order: fix the RELEASE LAG so feedback-round
verdicts emit in their arrival activation (the state that needs a cross-activation capability then
never arises); or reproduce the old retainer's reset_if envelope for the trio with per-cycle-shape
pin analysis. And the flip's gates must include the multi-run sentinel discipline from (1).

### The producer flip: unblocked, with two design points left inside it

With the consumers on `bounds()` (flip-invariant by construction) and the retainer gone, the flip
is the mechanical sweep it was designed to become: the 25 min-stamping sites gain a `highest_tp`
fold and stamp `Interval(lowest_tp, highest_tp)`. Mint legality is unchanged (`open(k) <=
Interval(lo, hi)` iff `k <= lo`, the exact old condition). Two design points remain:

1. LetPast arrival islands are EXACT capabilities, and `TimePoint(t) <= Interval(lo, hi)` only
   when `lo == hi == t`, so island-minted emissions can cover only single-tp batches.
   DECIDED (pros/cons weighed 2026-07-30): the covering `emit_from_set` clamp-covers
   `[max(lo, floor), hi]`, generalising the terminal-emission waiver -- strictly less wrong than
   today's exact clamp (misses payload only below, not on both sides), verdict-identical, no batch
   fragmentation. Batch-splitting per island (which would restore the invariant where an island
   reaches) is the upgrade path if a LETPAST stream ever needs to feed a settled-set reader; it
   cannot fully replace the clamp (islands are per-activation) so it was not worth its cost now.
   **STANDING CONSTRAINT this creates: LETPAST-agg emissions may be clamp-covered, so when the
   anti-join settledness guard is widened beyond base predicates, subtrees containing LETPAST must
   stay EXCLUDED -- one non-covering producer taints the stream.**
2. DECIDED: `TDataTime::covering(lo, hi)` NORMALISES `Interval(t, t)` to `TimePoint(t)`.
   Semantically free (PartialEq/Hash are by bounds), keeps Debug/traces and serde bytes stable for
   single-tp messages, and preserves the diagnostic invariant that an `Interval` stamp in a trace
   implies a genuinely multi-tp payload. Discipline required: every cover mint goes through the
   constructor. Reversible in an afternoon, unlike decision 1's constraint.

Observable change: none on its own -- floors are unchanged and gaps still cannot appear
mid-stream. The flip is the SOUNDNESS key that makes `settled_set_of` correct for every stream
(letting the anti-join pilot's base-predicate guard widen), not the demonstration. Gate with the
standard battery plus the pilot's flag-on/off differential, the one live settled-set reader.

### ATTEMPT 3 SUCCEEDED -- the retainer is deleted, issue 1 is closed monitor-wide

Executed per the plan below, and phase 0 changed the design before a line of operator code was
written, which was the point. The traced teardown (TM_LP_TRACE on the deadlock fixture, both
shapes, w4) showed: the retained capability is ALWAYS an open island at or above the cap's floor,
so `retained_floor` would have been a no-op and was dropped from the design entirely; and the
feedback input's frontier goes EMPTY while the capability is still held, so the all-inputs EOS is
reachable and the circular-pinning theory behind both earlier failures was simply wrong. The
trace also pinned design 2's divergence mechanism: it EMPTIED where the old code FROZE.

What landed (`downgrade_owed_letpast`, three arms, each pinned by a trace and a refuted
alternative): all-inputs EOS empties the set; live safe inputs give the ordinary forward-only
tail; safe-drained-but-loop-live FREEZES the tail. Per-activation islands on the
feedback-capable input only, minted from the message. The pair's retainer machinery, the
vestigial notificators, `held_advance` and the EOS drops are deleted, and
`MinimalCapabilityRetainer` has zero users: the module is gone.

Verified: 535 tests x3; 30/30 replays; the deadlock hammer 60/60 TWICE (120 runs); LETPAST-agg
pre-vs-post verdict sets identical (6/6, the one line-level diff resolving to batch grouping,
stable across 3 repeated runs per side). Mutation checks prove the gates see the mechanism:
freeze->empty reproduces design 2's oracle divergence line for line; never-EOS hangs 8/8.

### The plan for attempt 3 (retained_floor lag), written BEFORE attempting it

Phase 0, OBSERVE FIRST -- both refutations came from guessing the retainer's envelope from its
code. Rebuild ALL release bins, pin the green baseline, then instrument the two operators AT HEAD
(throwaway logging: all input frontiers, own cap time, retained cap time, registrations, reset_if
fires, EOS fires, per activation) and read the teardown tail of a PASSING deadlock-hammer run at
w1 and w4. The one real unknown is the EOS condition inside the cycle; it is empirical. Record
the observed envelope here before writing design code.

Phase 1, the implementation: `retained_floor: Option<usize>`; at each old registration site
`at = (tp + off_set).max(set_floor)` kept as a running min, with NO capability minted at
registration (kills the design-1 summary trap by construction); cleared at the flush when the
release floor passes it; downgrade target = min(tail, retained_floor) over those present; EOS
empties; both-absent-but-not-EOS FREEZES, never empties (design 2's refuted move, and an emptied
set can never legally re-lower). No per-activation islands: the lag IS the old joint floor, and
attempt 3 is deliberately verdict-identical.

Phase 2, gates by cost-to-catch: build all bins; LetPast unit cluster (spins, 0.02s); the four
oracle-diff replays (verdict divergence, seconds); cap-abort; the deadlock hammer LAST,
backgrounded, 2-3 repetitions (it costs ~40 min exactly when it fails). Then suite x3, full
replays, and a pre/post differential that INCLUDES LETPAST-agg formulas. Finally mutation-check
the mechanism itself: never-clear must hang the hammer, eager-clear must diverge from the oracle;
a pass that survives both mutations means the gates cannot see the mechanism.

Phase 3: revert criterion committed in advance -- any red gate after a bounded fix loop means
revert and record, as attempts 1 and 2 did. On success the retainer module deletes for good and
issue 1 closes monitor-wide.

### The original statement of OPEN ISSUE 1, kept for the record

`TimePoint(m) <= Interval(lo, hi)` iff `m <= lo && hi <= m`, i.e. only when `lo == hi == m`. So the
three post-EOS fallbacks (section 3b) can emit a covering stamp only for a single-time-point batch.
Leaving them min-stamped re-breaks soundness, because one min-stamping producer on a stream is
enough. Must be solved inside the work: keep the operator's own capability alive while results are
still derivable, which deletes the fallback. Section H records why that is not a small fix.

### OPEN ISSUE 2 -- a non-zero summary discards the upper bound

`TpOffset::By(k>0).results_in(Interval(a, b))` drops `b` and returns `open(a + k)` (types.rs). So a
covering stamp's width does not survive an operator whose input carries a `+1` summary, and gaps do
not propagate through it.

It cannot simply be made width-preserving. `Interval(a,b) <= Interval(a+k, b+k)` is FALSE for
`k > 0`, so a cycle carrying bounded stamps would never collapse -- exactly the failure that made
LETPAST non-terminating. Open islands are unaffected (`open(a) <= open(a+k)` holds), which is why
the current widening is correct for capabilities.

So the boundary, which is worth stating in the writeup rather than discovering later:

| summary | operators | do gaps survive? |
|---|---|---|
| `By(0)` | all relational (join, union, ANTI-JOIN, cross_product), all future operators, past operators with `interval.get_start() == 0` | YES |
| `By(1)` | past operators with `interval.get_start() != 0`, and PREV unconditionally (10 sites) | NO -- widened to an open island |

The anti-join, which is the operator the whole exercise is aimed at, is `By(0)`. So this boundary does
not block the demonstration; it bounds what the demonstration covers. Lifting it means special-casing
feedback edges so only those widen, which is a separate piece of work.

### Idiomatic resolutions for the two open issues

**Issue 1 reframed: the capability is minted too LATE.** Every timely idiom for this is the same
statement: never separate parked state from a capability that can emit it.

* **1a. Flush-then-drop (deletes the fallback).** Gate `cap = None` on STATE DRAINED as well as
  all-frontiers-empty, and order the EOS branch flush -> emit -> drop inside one activation. The
  invariant becomes `debug_assert!(cap.is_some() || stashes_empty)`, which tests exercise, unlike
  the current fallback assert that release builds compile out. Distinct from the attempt the
  neg_since EOS comment records as FAILED: that one downgraded on a SUBSET of frontiers (time+lhs)
  and raced past outstanding betas; this gate only DELAYS the drop, and never deadlocks by the same
  betas-complete-at-EOS argument already in that comment.
* **1b. Mint at arrival, hold in the notificator.** When parking work for tp t, mint
  `time.delayed(&TimePoint(t))` THEN, while the incoming stamp still reaches t, and keep it with the
  parked entry (`notify_at` exists for exactly this; it retains capabilities alongside pending
  work). At EOS each capability arrives with its work. Precondition: the input stamp must COVER the
  payload, so this works today only for base-predicate inputs and generally only AFTER the producer
  flip -- which yields the sequencing for free: consumers, producers, then this replaces the
  fallback. Cost: one capability per owed island (refcounted counters, cheap).
* **1c. The owed-islands CapabilitySet** (the PoC pattern, settled_poc.rs:932): a set downgraded to
  the owed islands, each dropped as its state drains. Subsumes 1a and 1b when capability sets land;
  the three fallback operators are the natural capability-set pilots rather than a special case.

Recommended: 1a inside the covering-stamp change, 1b as the steady state, 1c subsumes both.

**Issue 2 rescoped, correcting an overstatement above: it is a CAPABILITY-SETS-era issue.**
Summaries rewrite the PROGRESS PROJECTION, not message stamps. A batch a `+1` operator emits
carries whatever cover the operator mints from its own open capability; the summary coarsens only
(i) messages still queued at its INPUT, transient, and (ii) its HELD capabilities projected
downstream. Held capabilities today are open islands, and `open(a) -> open(a+k)` loses nothing. The
width loss becomes real only once capability sets hold BOUNDED islands.

* **2a. Per-edge summary choice: widen only inside cycles.** Add a width-preserving variant
  (`Interval(a,b) -> Interval(a+k, b+k)`, MAX-saturating) beside the widening one; the constructor
  picks via the EXISTING `is_in_let_past` plumbing (types.rs:625, set at
  dataflow_constructor.rs:271 for exactly the recursive subtree). Termination: LETPAST is the only
  cycle-maker, so every cycle keeps widening edges and the closure still collapses; acyclic
  composition is finite. Monotone (wider in, wider out). Mirrors timely's own rule that every cycle
  carries a strictly advancing summary. CAVEAT: the termination argument is an argument, not
  machine-checked, and the LETPAST tests SPIN rather than fail when it is wrong -- they are the
  empirical gate.
* **2b. Accept it; keep `+1` capabilities open.** Zero code: the ten `By(1)` operators never hold
  bounded islands, so nothing width-bearing crosses their summaries except transient in-flight
  input, and gaps still propagate via their output covers. The honest default for the
  demonstration, since the anti-join path is `By(0)` regardless.
* **2c. REJECTED, recorded so it is not rediscovered:** unconditional width preservation
  reintroduces the LETPAST divergence, and the textbook `Product<tp, counter>` rescue does not
  apply -- LETPAST recurses over tp ITSELF, so the increment cannot move to a separate coordinate
  and the interval axes stay incomparable around the cycle.

### The CANONICAL resolution (supersedes the menu above when choosing what to build)

The options above are ranked by cost; ranked by idiom, both issues have one answer, and it is one
construct seen from two sides.

**Issue 1, canonically: the owed-islands `CapabilitySet`, with the set as a FUNCTION of the state.**
A capability is the permission to emit; the set an operator holds IS its declaration of what it
still owes. Mint at arrival (`caps.insert(time.delayed(&TimePoint(t)))` while the incoming cover
still reaches t); end EVERY activation with `caps.downgrade(&owed_antichain)` derived from the
stashes -- the set is never managed, it is recomputed. EOS stops being a case: stashes drain, the
antichain empties, `downgrade(&[])` closes the frontier, and "results derivable but no capability"
becomes UNREPRESENTABLE rather than guarded against. `Option<Capability>`,
`MinimalCapabilityRetainer`, `emit_at` and the fallback emissions are deleted, not patched.
Precedent: differential dataflow's arrange (CapabilitySet downgraded to a frontier per activation),
`FrontierNotificator::notify_at` in miniature, and the PoC (`owed.downgrade(&ivs)`,
settled_poc.rs:988-998). Verified: timely 0.29's `CapabilitySet::{insert, try_delayed, downgrade}`
takes whole antichains.

**Issue 2, canonically: honest per-edge summaries, widening declared at the CYCLE-CLOSING edge.**
The Naiad/timely canon: a summary describes what an edge actually does, as precisely as termination
allows, and the feedback edge declares the cycle's advancement (`scope.feedback(summary)` exists to
say exactly this). So `By(k)` becomes width-preserving (`Interval(a,b) -> Interval(a+k, b+k)`,
MAX-saturating), and a new `Widen(0)` variant goes on the ONE feedback edge
(dataflow_constructor.rs:251). This supersedes the `is_in_let_past` marking idea above, which
smeared a property of the cycle across every operator in the body.

Ordering facts, worked by hand and worth keeping: `Widen(j) <= By(k)` iff `j <= k`; `By(k) <=
Widen(j)` never; cycle compositions collapse to `Widen(K)` in the summary antichain; on the times
worklist one trip through feedback opens every interval and domination then terminates it exactly
as today. CAVEATS: hand argument, not machine-checked; the two halves must land ATOMICALLY
(width-preserving `By(k)` with an identity feedback summary re-diverges LETPAST); the failure mode
is a SPIN, not a test failure, so gate with a timeout on the LETPAST tests and a constructor
assertion that every feedback edge carries a widening summary.

**Why one work package:** the capability set is what CREATES bounded held islands, and bounded held
islands are what make summary honesty MATTER (only they lose width through a widening `By(k)`). The
covering-stamp producer flip rides on top, and the three fallback operators become the pilot rather
than the obstacle.

### Cleared: several emissions per activation

Each `session` gets its own cover and they do not interact. Several overlapping covers in the
frontier is the intended shape, not a problem.

### DONE: the consumer sites are converted (this section kept for the rationale)

| site shape | count | under a covering stamp |
|---|---|---|
| `time.time().unwrap()` / `.bounds()` / `.clone().unwrap()` | 26 | SURVIVE untouched -- `unwrap()` is `bounds().map(\|(lo,_)\| lo)`, so `Interval(lo,hi)` returns exactly the old `lo` |
| `if let TimePoint(tp) = time.time()` | 60 | BREAK -- the arm stops matching and the handler silently skips |

The 60 are the bulk of the work and the main risk, and they break ALL AT ONCE the moment producers
flip, because today every stamp is an exact `TimePoint`.

**Status: converted.** All 60 direct sites read `time.time().bounds()` now, plus THREE INDIRECT
consumers the site count missed: the `register_time` bodies of both state cleaners variant-matched
on the message time passed in by 69 call sites, and would have silently stopped tracking min/max
the moment producers flipped (stalling the GC trigger and staling the EOS cut). They now track
`lo` into the low watermark and `hi` into the high one, which is the old behaviour for exact
stamps and the correct one for covers. Every variant match that remains in non-test code sits
behind `scalar()`, which normalises to a floor `TimePoint` by construction -- that is the
boundary: MESSAGE stamps flow through `bounds()`, FRONTIER reads flow through `scalar()`.
Verified as a no-op: 535 tests, 30 replays, and the six-formula verdict table unchanged
(372/356/354/1366/2329/198, constant across 1/4/6 workers). The producer flip is now a small,
reversible change.

So convert CONSUMERS FIRST, producers second. `bounds()` handles both shapes, so rewriting the 60
while producers still min-stamp is a behaviour-preserving no-op that the existing suite and the
verdict differential can verify on their own. Flipping the producers afterwards is then a small,
reversible change with the consumer risk already retired. Doing it the other way round means one
commit where 60 handlers change behaviour simultaneously.

## Operator-internal hulls: the once pair publishes gapped output frontiers (widening step 2)

Done 2026-07-30. `once_finite` and `once_infinite` no longer collapse an input gap at their own
tail: the owed set they downgrade to is a set of per-island bounded CLAIMS plus the time tail,
computed by `once_owed_hulls` (past_operators.rs), and emission is partitioned per claim by
`emit_cover_partitioned` (types.rs). On the straggler fixture the boundary formula
`A AND NOT (ONCE [0,3] B)` streams 592 of its verdicts with the straggler live (prefix gate: 0),
verdict sets identical at 605 pairs, flag on and off.

### The claim calculus (the part worth reusing for since and the future ops)

One bounded claim per pending input island `[a, b]`, from BOTH input frontiers. The island's
emissions land at tps `t >= a` with `ts(t) <= ts(record) + window_end`, and the record's own ts
is unknown (for a pending timestamp it is precisely the thing that has not arrived), but ts
monotonicity pins it below `ts(u)` where `u` is the first RESOLVED time point above the island.
The claim therefore ends just before the first resolved time point whose ts exceeds
`ts(u) + window_end` (`ObservationSequence::first_resolved_beyond`).
Three properties carry the design:

- **Sound**: the bound only uses ts monotonicity of the trace, never a guess at the pending ts.
- **Monotone**: both `u` and the cut are computed over the resolved set, which only grows, so
  claims SHRINK activation over activation and every claim has a covering parent in the
  capability set. This is the same over-approximation-by-construction rule as GC live sets.
- **Grounded**: "resolved" means the tp's timestamp was delivered, read off the delivered
  timestamps (`ObservationSequence::first_resolved_tp`), not off the time frontier. When this
  was written the time frontier's geometry stood in for them (not inside a live time stretch,
  below the tail), but a fact line carries its time point's timestamp, so a time point can have
  it while it is still live on the time input, at or above the time input's open element too;
  under the timestamp contract a settled time point has it. Neither `first_resolved_tp` nor
  `first_resolved_beyond` depends on where a search lands in a run of equal timestamps.
  Pendency is a TIME-side notion; a tp with a pending beta but a delivered timestamp is
  resolved.

Islands whose reach cannot be bounded yet (no resolved time point above them, none beyond the
bound, or an infinite window) fold into the open floor, which is exactly the pre-hull tail.
`once_infinite` therefore keeps the old single-tail behaviour by construction: unbounded windows
genuinely reach forever.

### The three defects the first attempt shipped, for the record

1. **Frontier-minimum tail.** The tail was `settled_floor` over the whole time frontier, whose
   minimum on a gapped input IS the straggler island, so every bounded hull was swallowed by an
   open(0) tail and the owed set collapsed to exactly what it was meant to replace.
2. **Claims below the output floor.** A `ONCE [k>=1, _]` starts its capability at open(1) and can
   never emit at tp 0; an owed tail of open(0) is honest about the INPUT but unparentable in the
   capability set, and `downgrade_owed_hulls` filtering it EMPTIED the set, silently dropping
   every later time-driven emission (release builds masked this; the loud debug_assert in
   `downgrade_owed_hulls` now names the lost claim).
3. **Unsound dilation.** The first dilation asked obs_seq for the ts OF THE PENDING tp; the
   tp-indexed queries fall back to the last segment for unknown tps and return another tp's ts,
   so the reach bound was garbage that happened to work on the demo. The rewrite bounds through
   the first resolved date instead, and probes exact resolvedness with `range_query(tp, tp)`
   (`resolved_ts`), never the fallback-prone tp queries.

### Verification

Full debug suite 547/0 with two soundness asserts armed (unmintable emission bucket, unparented
owed claim), release suite x6 green (LetPast sentinel discipline), 22/22 replays, verdict-set
identity flag on/off for base, union and temporal negated sides, and the gap demo streaming on
all three. The residual after close on the demo (9 lines) is the sound holdback: verdicts inside
a live claim's reach wait for the claim to shrink, which is the design speaking, not a leak.

### What this opens

- The same calculus extends to `since_finite` (two data inputs, same time geometry) and, dualised
  through `associated_lower_bound_ts`, to the bounded future operators; nothing was built there.
- OPEN ISSUE 2 (a non-zero summary discards the upper bound) is now LIVE for `By(k>=1)` edges
  feeding hull-publishing operators; the canonical resolution (per-edge summaries with widening
  on the feedback edge) is unchanged and unbuilt.

## Since-family hulls: the claim calculus is operator-generic (widening step 2, part 2)

Done 2026-07-31. `since_finite` and `since_infinite` publish per-island bounded claims through
the generalised `owed_hulls` (the once helper, now taking the time frontier plus two classes of
data frontiers) and emit via `emit_cover_partitioned`. On the straggler fixture
`A AND NOT (B SINCE[0,3] C)` streams 767 of its verdicts with the straggler live (prefix gate:
0), verdict sets identical at 781 pairs flag on and off; the strict-past `SINCE[1,3]` variant is
identical at 849 pairs. The once formulas are unchanged (592/727/789), so the generalisation is
a strict extension.

### What transfers, and the one new argument

The reach bound transfers to all three since triggers (date, alpha, beta arrival) through the
witness chain: a satisfaction at `t` has a beta witness `j <= t` with
`ts(t) <= ts(j) + window_end` and alphas on all of `(j, t]`, so a trigger at island tp `k`
implies `j <= k` and the same `ts(u) + window_end` bound, `u` the first resolved date above the
island. Alpha gaps only KILL satisfactions, which claims may over-approximate. The tail keeps
the current topology: open floor over time+lhs (the lhs was already in the pre-hull floor), rhs
opens excluded (the LETPAST deadlock), rhs bounded islands claimed.

### The two defects the once design was still hiding, found by the parent assert

1. **Merged claims lose single-parenthood.** Two separately parentable claims fused by the
   adjacency merge into a span no single capability parents (observed: owed=[Interval(1,4)]
   against caps={Interval(1,2), open(3)}). Same failure through the floor-truncation: a claim
   stored as bounded-part + tail re-materialises WIDER than any element once the tail advances
   (observed: owed=[Interval(1,4)] against caps={Interval(1,3), open(4)}). Claims are now
   published one element per island, unmerged and untruncated; per island a full claim only
   shrinks, so it stays parentable.
2. **Feedback islands can regress the tail.** An island materialising out of a deliberately
   ignored rhs open element can sit BELOW the capability floor; folding its unboundable reach
   into the open floor regressed the tail (observed: owed=[open(1)] against caps={open(2)} in
   the LetPast sentinel). Resolution: claims are split into GUARANTEED (time + tail-joining
   inputs, whose islands only emerge inside the floor; a dropped claim is a bug and the
   debug_assert stays) and BEST-EFFORT (feedback-capable inputs: bounded claims are pure
   refinements over the pre-hull mint-at-arrival coverage, silently dropped when unparentable,
   never folded into the floor). This is the general LETPAST composition rule for hulls: the
   feedback plane may only ever REFINE the owed set, never widen it.

### Verification

Full debug suite 547/0 with both asserts armed (the LetPast sentinel and the worker-count
equivalence tests were the two that caught the defects above under load), release suite x6,
22/22 replays, verdict-set identity on five formulas (base, union, once, since, strict-past
since), gap demo streaming on all four negated-side shapes.

### What remains in the family

- `neg_since`: different release machinery (frontier-driven compute_sats sweep, no mints, tail
  over all three inputs). The witness-chain bound applies, but the claim geometry must be
  restated over subscriber resolution; its sweep's scalar fallback (`max_tp.unwrap_or(0) + 1`)
  needs auditing against claims first.
- `since_agg` / `once_agg` / the letpast agg pair: their release plane is scalar
  (`notifier.highest_tp` over `frontier.scalar()` collapses a gapped frontier to its minimum),
  so hulls buy nothing until the aggregation release plane is islands-aware; that step should
  also consult `GroupAggregationSeqs::lowest_pending_tp` as the output floor and needs a
  hulls-aware `downgrade_owed_letpast`.

## neg_since: the sweep goes islands-aware, the hulls are REFUTED (widening step 2, part 3)

Done 2026-07-31. This operator splits into two halves and only one of them landed.

### LANDED: the islands-aware sweep

`neg_since` emits mostly from a per-activation sweep, `betas.compute_sats(bound)`, which was
bounded by the lhs frontier's global `scalar()` FLOOR. On a gapped frontier that floor collapses
to the straggler, so the sweep stopped dead and no amount of capability publishing would have
helped: for this operator the RELEASE plane had to be fixed before the progress plane, the same
shape of blocker the aggregation operators still have.

The bound is now computed PER KEY as `first_live_from(min_tp)`: the first live tp at or above
the key's own earliest beta anchor. Soundness rests on three facts established by reading the
data structure, not by naming: `compute_sats(f)` claims up to `f - 1` and reads alpha evidence
only strictly inside `(anchor, f)`; every subscriber's anchor is at or above `min_tp`; and every
tp in `(min_tp, first_live_from(min_tp))` is settled by construction. Alpha completeness is
load-bearing here in a way it is not elsewhere: an unreported alpha is INDISTINGUISHABLE from a
false one (the anti-sequence's default is absence), so a bound not backed by real settledness
forges evidence and emits spurious verdicts silently, with no retraction channel.

Measured on pf_straggler, verdict sets identical to `6967861d` in all 40 configurations
(4 window shapes x gapped/watermark traces x w1/w4, plus the bug4 fixtures):

| formula | before close, old | before close, new |
|---|---|---|
| `(NOT A) SINCE [0,4] B` | 586 | 1826 |
| `(NOT A) SINCE [2,7] B` | 0 | 1518 |

The a-shape went from streaming NOTHING to streaming everything but the straggler-anchored keys.
This is flag-independent: it is the default path, not `--settled-set-antijoin`.

Two review findings were fixed with it. The agenda `key_index` (now the store's `KeyAgenda`) was never rebuilt after GC, alone
among the five agenda-bearing operators; a stale entry used to be unreachable because the pinned
floor skipped the sweep, and the islands-aware hot set would have dereferenced it and aborted the
worker. And the bound now reads the key's LIVE `min_tp` rather than the agenda snapshot, so it no
longer depends on the (real but unenforced) fact that stale slots are always low.

### RESOLVED 2026-07-31: the refutation below was acted on, per-record bounds landed

The refuted design and its evidence are kept as written. The fix is `SettledCut` (types.rs), the
per-RECORD generalisation of the scalar frontier: `compute_sats` now takes the cut instead of a
scalar and asks it for a bound per satisfaction entry, relative to that entry's own evidence
window. Deferral granularity now matches claim granularity, so the hulls are back on and
`neg_since` publishes gapped output frontiers. See "Per-record resolution bounds" below.

### REFUTED (as of the per-KEY bound): publishing bounded claims from this operator

Hulls were implemented here and REVERTED. The claim geometry is unsound for `neg_since` because
its sweep bound is per KEY: a key anchored inside a live island defers ALL of its subscribers,
including betas anchored far above the island, and when the island clears those emit across the
whole trace. No island's window reach bounds them. Observed on pf_straggler with the hulls wired:

```
partitioned emission with no mintable cover for [6,291]: caps=[Interval(0, 5)]
```

`Interval(0,5)` is the correct dilation of the tp-0 island under `[0,4]`; the batch is that key's
later betas resolving at EOS. 114 verdicts were dropped, silently in release. The pre-hull tail
covered them only because it is an OPEN element at the straggler, which is exactly the collapse
hulls are meant to remove.

Sound hulls here need PER-SUBSCRIBER resolution bounds, so that only betas anchored inside the
island are deferred and their reach is genuinely window-bounded. That is a `compute_sats`
signature change across the four interval variants (its scan is a single `< alpha_frontier` cut
per entry, so a closure `anchor -> bound` would thread through), not a parameter change. Until
then `neg_since` keeps the tail-only downgrade and the single covering emission.

### The general rule this establishes

An operator may publish a bounded claim for an input island only if EVERY emission it defers on
account of that island is bounded by the island's own reach. Deferral granularity must match
claim granularity. The once and since pairs satisfy this because they defer per record; a
per-key or per-batch deferral does not, and neither would a per-operator one.

### Standing residual risk (recorded, not resolved)

The sweep now trusts the frontier's ISLAND STRUCTURE, not just its floor. `cover_target`'s
clamp-cover waiver lets a producer emit a payload below its stamp when nothing in its owed set
reaches it; such a tp sits below the producer's open floor and therefore inside the newly swept
window. Under the old floor bound it was only exposed if it was also below the floor. No
executable trace was found (the reviewer tried), and the waiver is a documented pre-existing
exception, but "settled on the lhs" is now load-bearing at island granularity and is only as
strong as every upstream's claim geometry.

### Correction to the since/once record

The equivalence claim "no bounded islands = the watermark-only case" is FALSE and was corrected
in the code comments. A watermark-only run still presents `{TimePoint(t), open(t+1)}`, because
the input mints exact stamps while holding the open tail and `TimePoint(t)` is not dominated by
`open(t+1)` under reverse containment. Measured: 26% of hot-key visits on a pure-watermark trace
sit on such a frontier. Those sweeps emit nothing because the island abuts the tail, which is why
the verdict stream is unchanged, but that is a property of how the source stamps, not a guarantee
of the code. The guarantee is only: identical whenever the antichain has no bounded element.

## Per-record resolution bounds: `SettledCut`, and neg_since hulls land

Done 2026-07-31. This closes the refutation recorded in the neg_since section above.

### The type

`SettledCut` (types.rs) is the per-record generalisation of the scalar frontier: the settled set
of an input, as the complement of its live antichain, with three queries.

- `bound_from(from)` is the EXCLUSIVE resolution bound for evidence read upwards from `from`: the
  first live time-point at or above it, so `[from, bound)` is settled. A reader resolving one
  record at a time asks with that record's own window start, so a gap blocks exactly the records
  whose window crosses it.
- `ceiling()` is the open tail: records are visited in ascending order, so a scan may STOP there.
- `floor()` is the lowest live time-point. It is the ONLY value a permanent skip cursor may use,
  because a record capped at an island resumes once that island clears.

`SettledCut::scalar(f)` reproduces the pre-gap behaviour exactly: with no islands `bound_from` is
`f` everywhere below `f`, and both `ceiling` and `floor` are `f`. The equivalence is now
STRUCTURAL rather than measured, which is what the earlier equivalence refutation asked for (a
watermark-only trace does carry bounded islands, so "no ELAPSED" was never the right hypothesis).
Six unit tests pin all of this.

### The change

`compute_sats(alpha_frontier: usize, ..)` becomes `compute_sats(cut: &SettledCut, ..)` across the
four `past_neg_since` interval variants and both shared sweep functions. The three scan loops now
read `past_from_to(lower + 1, cut.bound_from(lower + 1))` and break at `cut.ceiling()`; the
0_inf scan cursor advances by `cut.floor()`, not by the bound, since it is permanent. The
operator builds one cut per activation from the lhs frontier and hands the same cut to every hot
key; the per-key bound is gone. The `future_neg_until` family has its own copy of these functions
and is untouched.

The empty-window case needs no guard: when `bound_from(lower + 1) == lower + 1` (the window start
is itself live) `past_from_to` returns None and the record is skipped, which is how the old
`lower >= frontier` test already handled its own boundary.

### Why this makes the hulls sound

An emission held back by island `[p, q]` now comes from a record whose anchor is at or below `q`
(a record anchored above `q` is not deferred at all). Its satisfaction at `t` has a beta witness
`j <= q`, so `ts(t) <= ts(j) + window_end <= ts(u) + window_end` with `u` the first resolved date
above `q`, and the record had already resolved below `p`, so `t >= p`. That is exactly the
dilation of `[p, q]`, so the island's claim covers every deferral it causes. Under the per-key
bound this failed because one low anchor deferred the whole key.

### Verification

Debug suite 553/0 with both soundness asserts armed, and specifically ZERO assert hits when
streaming the gapped fixture through all four window shapes plus the anti-join composition, which
is the precise failure that killed the per-key design. Release suite x6, 24/24 replays, and
verdict sets identical to `6967861d` in all 40 differential configurations.

Payoff on pf_straggler, `C AND NOT ((NOT A) SINCE [0,4] B)`: 422 verdict lines stream through the
gap where the prefix gate emits 0.

### What this does NOT fix: OPEN ISSUE 2, now measured

A negated side with interval start `>= 1` still gains nothing: `(NOT A) SINCE [2,7] B` streams 2
lines under both gates. This is not a neg_since limitation, and the since pair shows the same
thing (`B SINCE[1,3] C`: 3 lines under both gates). The cause is the documented OPEN ISSUE 2: an
interval start `>= 1` gives the operator a `By(1)` path summary, which discards the covering
upper bound, so the island widens to an open tail crossing that edge and the gap collapses
downstream. Gaps therefore pass through `[0, b]` operators and not through `[a >= 1, b]` ones.
Per-edge summaries with widening confined to the feedback edge remain the canonical resolution,
and this is now the largest remaining limitation on the producer side.

## Per-edge summaries: OPEN ISSUE 2 closed for the once and since pairs

Done 2026-07-31. Gaps now pass through `[a >= 1, b]` operators, which was the last producer-side
limitation.

### The recorded plan was wrong, and why

The plan was "per-edge summaries with widening on the feedback edge". Two facts kill that form:

1. **The feedback edge is already `By(0)`** (dataflow_constructor.rs:251). It is an identity wire,
   and timely's feedback operator APPLIES its summary to message timestamps, so putting `By(1)`
   there would re-time the recursion, changing semantics. The `+1` a LETPAST cycle needs for
   termination comes from the operators inside it, and it has to stay there.
2. **`By(1)` is already the tightest SOUND static summary** for `[a >= 1, b]`. An input at tp `t`
   can cause output at `t+1` and, for a wide enough window, arbitrarily far above it, so the meet
   of all reachable outputs is exactly `open(t+1)`. No bound-preserving shift is sound, and there
   is no better static choice to switch to.

So the fix is not a better summary. It is **no summary**.

### What actually works: drop the summary where it is redundant

Outside a cycle the summary contributes nothing the capability set does not already say. A
message can only arrive on a time that was LIVE at the previous downgrade, and the owed set is
computed from the input frontier, so the owed hulls already cover every message that can still
arrive. The capability set alone is a complete declaration. `TpOffset::Never` resolves to `Top`,
which constrains no frontier, and hands the whole job to the owed-set discipline this branch
already built.

Inside a LETPAST cycle the summary is NOT redundant: the tail there excludes the feedback-capable
input, so that input's pending region is not covered by the owed set, the arrival mints have to
carry it, and minting an open island needs a `By(k >= 1)` path. The cycle also needs a strictly
advancing summary to terminate. So the choice is per EDGE, keyed on `is_in_let_past`:

| operator, interval | in a LETPAST cycle | outside one |
|---|---|---|
| `[0, b]` | `By(0)`, mints exact points | `By(0)`, unchanged |
| `[a >= 1, b]` | `By(1)`, feedback input islands-only, arrival mints | `Never`, ALL inputs join the tail, no mints |

Applied to `once_finite`, `once_infinite`, `since_finite`, `since_infinite`, and (once the
options bug below was fixed) `neg_since`. The whole PAST family is now gap-transparent.

### A latent soundness bug this exposed

`owed_hulls` clamped the ISLAND to the operator's output floor before dilating, so a `[a >= 1, b]`
operator dropped the claim for an island lying entirely below its floor. But such an island still
has REACH above the floor: the operator cannot emit at tp 0, yet a record pending at tp 0 causes
emissions at tps 1..dilate(0). The `By(1)` summary was covering that same span with `open(1)`, so
the missing claim was invisible.

Removing the summary made it live, and it showed up as an UNSOUND frontier advance rather than a
lost verdict: with a straggler at tp 0, `SINCE[1,3]` published a bare `open(tail)` and declared
tps 1..3 settled while they still depended on tp 0. The tell was the PREFIX gate suddenly
streaming 846 lines where it had streamed 3. The clamp now applies to the CLAIM, after dilation,
and an empty result means the island's whole reach really is below the floor. Both gates are back
to their correct numbers.

This is worth keeping as a pattern: a coarse declaration masking a missing finer one, where the
symptom of removing the coarse one is not a crash but a frontier that advances too far.

### Measured

On pf_straggler, verdict lines streamed before the input closes (settled-set gate vs prefix gate),
verdict sets identical in every row:

| negated side | before | after |
|---|---|---|
| `ONCE [1,3] B` | 0 vs 0 | **635** vs 0 |
| `ONCE [1,*) B` | 0 vs 0 | **35** vs 0 |
| `B SINCE[1,3] C` | 3 vs 3 | **836** vs 3 |
| `B SINCE[2,7] C` | 3 vs 3 | **835** vs 3 |
| `ONCE [0,3] B` | 592 vs 0 | 592 vs 0 (unchanged) |
| `B SINCE[0,3] C` | 767 vs 0 | 767 vs 0 (unchanged) |

Debug suite 553/0 with both soundness asserts armed and zero hits, release suite x6, 24/24
replays including the LETPAST deadlock hammers (the termination gate for a summary change), and
verdict sets identical to `ef347724` in all 39 differential configurations.

### What remains

- `neg_since`, blocked on the `default_options()` bug above.
- The aggregation operators, still blocked on their scalar release plane.
- The future family (until/eventually/neg_until), untouched by this campaign.

## neg_since joins the per-edge summaries; the `default_options()` bug is fixed

Done 2026-07-31. The past family is now uniformly gap-transparent.

### The options bug

The `NegSince` arm passed `default_options()` instead of the caller's options: the only such call
site in dataflow_constructor.rs, where every sibling arm (including `NegUntil`) passes
`options.clone()`. Two consequences, one benign and one blocking:

- The GC knobs (`past_temporal_clean_up`, `clean_up_step`, `clean_up_threshold`) never reached
  this operator, so it was flat against those flags. Verdict-neutral, but it means every prior
  measurement of neg_since GC behaviour was taken at the defaults regardless of what was passed.
- `is_in_let_past` was pinned FALSE, so the operator could not tell a LETPAST cycle from a
  straight line. That is what blocked the per-edge summary: without a trustworthy cycle flag it
  had to keep the widening unconditionally.

### The summary

With the flag trustworthy, `neg_since` takes the same per-edge rule as the once and since pairs,
and needs no other change for it. Unlike the since pair it parks NO arrival mints and every input
already joins the open tail, which is exactly the precondition that makes dropping the summary
safe: the owed set is the operator's complete declaration, so `Never` costs nothing.

Measured on pf_straggler, verdict lines streamed before close (settled-set vs prefix), sets
identical:

| formula | before | after |
|---|---|---|
| `C AND NOT ((NOT A) SINCE [2,7] B)` | 2 vs 2 | **456** vs 2 |
| `C AND NOT ((NOT A) SINCE [1,5] B)` | 2 vs 2 | **452** vs 2 |
| `C AND NOT ((NOT A) SINCE [0,4] B)` | 422 vs 0 | 422 vs 0 (unchanged) |

### Verification

The GC-flag change is the risk here, not the summary: it alters GC tuning on a path whose replays
were all measured against the defaults. Verdict sets identical to `f622d5f2` in all 42
differential configurations, including the GC-sensitive bug4 fixtures (`t12_min`, `t12_noA3`,
`t11_rand`) at both worker counts. Debug suite 553/0 with both soundness asserts armed and zero
hits, release suite x6, 24/24 replays.

### Where gaps still die

Only the aggregation operators, and for the same reason on both sides: their release gate is
`notifier.highest_tp` over `frontier.scalar()`, which collapses a gapped frontier to its minimum,
so they can neither release per settled region nor benefit from publishing claims. Making that
release islands-aware, floored by the already-present but never-consulted
`GroupAggregationSeqs::lowest_pending_tp`, fixes producer and consumer at once. The future family
(until/eventually/neg_until) is untouched by this campaign and is the other open direction.

## The aggregation release plane, step 2: once_agg releases per settled region

Done 2026-07-31. The aggregation operators were the last place a gap died. Step 1 (`7cafc3d0`)
added the drain primitive; this wires it into `once_agg`.

### The erosion

`release`'s bound is the frontier FLOOR, so a straggler pins it and nothing is released. The fix
is not a different scalar: an aggregate parked at position `p` is final when its whole WINDOW is
settled, not when `p` is. That is the EROSION dual of the dilation the hulls use, and it makes the
releasable set a union of RANGES, which is exactly what `release_range` exists for.

Over a settled region `[s, e]` the releasable positions are `[p0, e]`, where `p0` is the first
position whose window starts above `s`, i.e. the first `p` with `ts(p) > ts(s) + window_end`. The
strict `+1` is load-bearing rather than an off-by-one: with equal timestamps
`associated_lower_bound_ts(ts(s))` can land BELOW `s`, pulling a live time-point into the window.
One ts unit of conservatism buys the guarantee.

The pass is purely ADDITIVE. It releases only what the scalar pass cannot reach, and leaves
`released_up_to` to that pass, since `release_range` advances it only on a prefix release. An
infinite window reaches back forever, so nothing above a live time-point is ever final and the
whole pass is skipped, for the same reason `once_infinite` publishes no bounded claims.

Two supporting queries were added to `SettledCut`: `from_frontiers` (the settled set of several
inputs is their INTERSECTION, so the live set is the UNION: islands accumulate, the tail is the
lowest, and a drained input constrains nothing) and `settled_regions` (the settled regions below
the tail, empty once drained so callers need no end-of-stream special case).

### Measured

On pf_straggler, verdict lines streamed before the input closes:

| formula | before | after |
|---|---|---|
| `z <- CNT x; y (ONCE [0,4] A(x,y))` | 0 | **1421** of 1450 |
| `z <- SUM x; y (ONCE [2,6] A(x,y))` | 0 | **1411** of 1440 |

Larger than predicted: I expected step 2 to be release-side only with the gain waiting on step 3,
but a TOP-LEVEL aggregation emits straight to the sink, so no downstream gate has to cooperate.
The prediction holds for an aggregation feeding an anti-join, which still needs step 3.

Verdict sets identical to `e31ee70a` in all 14 differential configurations (five aggregation
shapes plus the infinite window at 1 and 4 workers, plus a watermark trace), never vacuous;
`[0,*)` correctly gains nothing; debug suite 564/0; 30/30 replays.

### What remains

- Step 3: convert `once_agg` off its single scalar capability (`cap` + `advance_held_tp` +
  `delayed(&TimePoint(lowest_tp))`, i.e. min-stamping) to a `CapabilitySet` with owed hulls and
  partitioned emission. That is what lets the gap LEAVE the operator, so an aggregation feeding an
  anti-join benefits.
- The other three agg operators (`since_agg` and the LetPast pair) need the same two steps.
- The future family remains untouched by this campaign.

## Aggregation plane, step 3: once_agg publishes gapped frontiers

Done 2026-07-31. The gap now LEAVES the operator, so a consumer above an aggregation benefits.

`once_agg` held a single `cap: Option<Capability>` advanced by `advance_held_tp` to a scalar, and
stamped every batch at its MINIMUM. However much its release side had learned (step 2), its output
frontier could not carry a gap. It now holds a `CapabilitySet` downgraded to the owed hulls, and
emits through `emit_cover_partitioned`.

Removing `advance_held_tp` also removed the ordering constraint that forced TWO emission sites
(the scalar pass had to emit before its own advance, the islands pass after it); one covering
emission now serves both passes. The explicit end-of-stream `cap = None` is gone too: with every
input drained the hulls are empty and the set empties itself.

### The parked-aggregate floor, asserted rather than assumed

`lowest_pending_tp` documents "aggregation operators must never downgrade their capability past
this position", and it had never been consulted. It still is not needed as a separate floor, and
the reason is worth stating: an aggregate is parked exactly because its window overlaps a live
time-point, so it sits either above the tail or inside the dilation of the island blocking it,
which is what the hull claims already cover. That is an argument, not a guarantee, and the
island-clamp bug found in `owed_hulls` during the per-edge summaries was precisely this kind of
silently-missing claim, so it is now a debug assertion: every activation checks that the lowest
parked position is covered by the owed set.

### Measured

| formula | before | after |
|---|---|---|
| `C(z,x1) AND NOT (z <- CNT x0; x1 (ONCE [0,4] A(x0,x1)))` | 0 | **478** of 489 |
| `z <- CNT x; y (ONCE [0,4] A(x,y))` (direct) | 1421 | 1421 (step 2 already) |

The first row is what step 3 buys: an aggregation feeding an anti-join, where step 2 alone gave
nothing because the gap could not leave the operator.

Verdict sets identical to `b49b2e3b` in all 12 differential configurations, never vacuous; debug
suite 564/0 with THREE asserts armed (parked-aggregate coverage, unmintable emission, unparented
claim) and zero hits, including on the gapped stream directly; release suite x3; 30/30 replays.

### What remains

`since_agg` and the LetPast agg pair need the same steps 2 and 3. The LetPast pair additionally
needs a hulls-aware `downgrade_owed_letpast`, since its tail excludes the feedback input. The
future family (until/eventually/neg_until) is untouched by this campaign.

## The straggler-plus-drained-tail hole, diagnosed and fixed

Step 3 (`5f34fc98`) was reverted for an intermittent verdict loss, then rediagnosed and reapplied
(`2f82edaa` + this fix). Recorded because both my first theory and my first fix were wrong.

### What it was NOT

I called it an end-of-stream capability hole: the frontiers drain, the hulls go empty, the set
empties, and the EOS flush has nothing to mint from. That was wrong, and the fix built on it (add
an open floor WHEN THE HULLS ARE EMPTY) addressed a case that never occurs, which is why it made
things worse rather than better.

### What it is

Tracing the drop path in a RELEASE build (debug timing masks the race) gives it directly:

```
[drop] range=[299,299] caps=[Interval(0, 5)]
```

The set is not empty. It holds one bounded claim, and `Interval(0, 5)` is the CORRECT dilation of
the tp-0 straggler under a `[0,4]` window. In this fixture tp 0 never elapses, so once everything
else has, the input frontier is `{TimePoint(0)}`: an island with NO open tail. The hulls then say
"I owe only tps 0..5", while aggregates for tps 6..299 are still parked and will be flushed later.
The downgrade that dropped the open tail dropped their capability with it.

The general statement, which is the reusable part: **the hulls describe what PENDING INPUT can
cause, not what PARKED STATE will emit.** Those coincide while an input is live and diverge the
moment the tail goes. This is exactly the invariant `lowest_pending_tp` documents, and step 3
asserted it instead of enforcing it.

### The two fixes

1. `settled_regions` returned empty when there was no tail, documented as "a drained input is
   already released by every other path". False whenever an island persists: a straggler pins the
   scalar release at its own position, so nothing above it is released and it all piles up for
   the flush. A drained input now reports everything outside its islands as settled, up to `eos`.
2. The parked-state floor is now ENFORCED, not asserted: if the lowest parked position is not
   covered by the owed set, an open element is added at it. With fix 1 in place the release
   normally drains everything releasable first, so whatever stays parked is blocked by an island
   and already inside its claim; the floor is the guard for when it is not. It costs downstream
   progress in that case and never costs a verdict.

### Verification

The repeated-run flake check (`tools/flake_check.py`, added after the revert and validated against
the buggy commit) is the test that detects this class; it passes 12/12 on all eight shapes. Plus
debug suite 564/0, verdict sets identical to `b49b2e3b` in all 12 differential configurations,
31/31 replays, and the step 3 payoff unchanged: `C AND NOT (z <- CNT ... ONCE [0,4] ...)` streams
478 of 489 through the gap where the prefix gate streams 0.

## since_agg: steps 2 and 3, with one payoff NOT achieved

Done 2026-07-31. `since_agg` takes the same two steps as `once_agg`, with the parked-state floor
built in from the start rather than learned the hard way.

Measured on pf_straggler, verdict lines streamed before close:

| formula | before | after |
|---|---|---|
| `z <- SUM x; y (B(x,y) SINCE [0,6] A(x,y))` (direct) | 0 | **737** of 761 |
| `C(z,x1) AND NOT (z <- CNT x0; x1 (B SINCE [0,6] A))` | 0 | **0** (unchanged) |

The second row is an honest negative and is NOT explained. The analogous `once_agg` composition
streams 478 of 489, so the release side works and the guard is not the obstacle (`SinceAgg` is in
`subtree_is_covering`'s recursive list, and both gates behave identically here, which is what a
guard rejection would look like -- but the once case proves aggregations pass it). Things ruled
out by measurement rather than argument:

- NOT the parked-state floor collapsing the frontier: instrumented, it never fires on this
  formula, so the hulls cover the parked state throughout.
- NOT OPEN ISSUE 2: `[0,6]` gives this operator a `By(0)` summary, so nothing widens.
- NOT the data shape: switching SUM to CNT (so `z` lands in `C`'s domain) changes nothing.

So something between `since_agg`'s output and the anti-join's settled-set read is still scalar,
and finding it is the next question rather than a guess to act on.

**Narrowed 2026-07-31 by measurement.** Tracing the owed set this operator actually publishes
shows it IS correctly gapped: from activation 55 to the end of a 1791-activation run it is
`[Interval(0, 7), Interval(k, MAX)]` with `k` advancing to 300, i.e. tps 8..k-1 settled. The only
collapsed activations are the first 54, which is warm-up before enough dates resolve for the
dilation to bound the straggler's claim. So the gap DOES leave the operator and the blocker is
strictly downstream of it.

That also rules out the remaining operator-local explanations, and sharpens the puzzle: the
downstream path is IDENTICAL for the `once_agg` composition that works (same
`C(z,x1) AND NOT (z <- CNT x0; x1 ...)` shape, same output attributes, same distribute, same
`subtree_is_covering` acceptance, same `By(0)` summary). Two operators publishing gapped frontiers
into the same consumer shape, one releasing and one not, means the next measurement to take is at
the ANTI-JOIN: what `settled_set_of` sees on its rhs input in each case. Re-add the probe with an
env-gated `eprintln!` of `owed` at the `downgrade_owed_hulls` call to reproduce the trace above. The direct gain is real and
the conversion is verdict-correct; the composition simply does not benefit yet.

Verification: the repeated-run flake check passes 12/12 on all eight shapes (this is the check
that catches the class of bug step 3 originally shipped), debug suite 564/0, verdict sets
identical in all 12 differential configurations including a watermark trace, 31/31 replays.

## FOUND: the since_agg composition is blocked by a stuck open capability at 1

Diagnosed 2026-07-31 by instrumenting the anti-join's `settled_set_of` read and comparing the two
compositions directly. Both use the same shape, `C(z,x1) AND NOT (z <- CNT x0; x1 ...)`.

| | ONCE (works) | SINCE (does not) |
|---|---|---|
| `set_release` gate | on | on |
| frontier reads | 1494 | 1494 |
| EMPTY settled set | 33 | **1491** |
| dominant rhs frontier | `[Interval(0,5), Interval(k, MAX)]`, k advancing 97, 98, 99 | `[Interval(0,7), Interval(1, MAX)]` x1448 |

The gate is on in both cases and the bounded claim arrives intact: `Interval(0,7)` is exactly what
`since_agg` publishes. What does NOT arrive is the advancing tail. The anti-join sees
`Interval(1, MAX)` on 1448 of 1494 reads while the operator is publishing `open(k)` with `k`
climbing to 300. Live set `[0,7] union [1, inf)` is `[0, inf)`, so nothing is settled and
`settled_set_of` returns empty, which is precisely the 1491 empty reads.

So this is NOT a gap-propagation problem and never was. Some operator on the path between
`since_agg` and the anti-join holds an OPEN capability at time-point 1 and never downgrades it: a
stuck capability, which pins the tail regardless of what any upstream operator learns. `open(1)`
is the shape a minimum capability takes through a `By(1)` summary, or the initial
`capability.delayed(&open(1))` that the `interval.get_start() != 0` operators use -- but this
formula's interval starts at 0, so the holder is something else on that path, and the ONCE
composition does not have it.

Next step is to find the holder, not to change any gap logic: walk the operators the SINCE
aggregation's plan introduces that the ONCE one does not (it has a second data input, so an extra
distribute and its feeding subtree) and look for one whose capability is never advanced. The
verdict-level effect is progress only; verdict SETS are identical either way, which is why every
correctness check passed throughout.

Reproduce: env-gated `eprintln!` of `rhs_frontier.frontier()` and `settled_set_of(..)` at the
`set_release` branch in `relational_operators.rs` (two sites), then run both formulas above with
`--settled-set-antijoin`.

### The holder, found: it is the SUMMARY, not a capability

```rust
// since_agg
let summary = if interval.get_start() == 0 && group_by.is_empty() { By(0) } else { By(1) };
// once_agg
let summary = if interval.get_start() == 0 { By(0) } else { By(1) };
```

`z <- CNT x0; x1 (...)` groups by `x1`, so `group_by.is_empty()` is FALSE and `since_agg` takes
the `By(1)` branch even though the interval starts at 0. `results_in(By(1), TimePoint(0))` is
`open(1)`, and the straggler at tp 0 never clears, so the tail is pinned at 1 for the whole run.
The frontier is then exactly `{Interval(0,7), open(1)}`: the observed shape, live set `[0, inf)`,
nothing settled. `once_agg` has no `group_by` conjunct, gets `By(0)`, and its gap passes.

Nothing holds a stuck capability. The tail never advances because a path summary widens a
permanently-live time-point, which is OPEN ISSUE 2 in a form the interval alone does not reveal.
This corrects the claim recorded above that "[0,6] gives a By(0) summary so OPEN ISSUE 2 is not
involved": the interval was checked and the second conjunct was not.

The fix is the per-edge treatment already applied to the once and since pairs (`Never` outside a
LETPAST cycle, since the owed set is then the complete declaration), but it is NOT a drop-in here:
`since_agg` parks `notificator.notify_at(time.delayed(&TimePoint(tp + off_set), 0))` at three
sites, and minting through a `Never` summary is illegal. So either `off_set` and the notificator
move onto a path that does not need the summary, or the grouped case needs a different
declaration. Worth checking first WHY `group_by.is_empty()` forces the offset at all: if a grouped
aggregation genuinely emits at `tp + 1`, `By(1)` is honest and only the per-edge route helps; if
it does not, the conjunct is simply wrong and removing it fixes this outright.

### Answered: `group_by` did NOT need the offset, and dropping it closes the composition

The prior question was whether a grouped aggregation genuinely emits at `tp + 1`. It does not.
The conjunct had no comment, no counterpart in the window geometry (`relevant_range` keys on the
interval alone), and no behavioural effect: dropping it is verdict-identical over five aggregators
(CNT/SUM/AVG/MIN/MAX) and five interval shapes -- grouped, ungrouped, `[a>=1,b]`, `[0,*)` -- at 1
and 4 workers, on both a gapped and a watermark trace, plus 31/31 replays and a clean flake check.

With it gone the composition works: `C(z,x1) AND NOT (z <- CNT x0; x1 (B SINCE [0,6] A))` streams
**515** of 532 through the gap where the prefix gate streams 0, matching the `once_agg` case.

So the aggregation plane is complete for both non-LETPAST operators, and this was never a hulls
problem. The chain of wrong turns is worth keeping: "EOS capability hole" (wrong), "stuck
capability holder" (wrong), "OPEN ISSUE 2 not involved because the interval starts at 0" (wrong --
the interval was read, the second conjunct was not). Each was corrected only by measuring one
level closer to the symptom: the drop path, then the operator's published owed set, then the
frontier arriving at the consumer, then the summary that produced it.

## The LetPast agg pair: step 2 applied, and measured INERT

Done 2026-07-31. `once_agg_let_past` and `since_agg_let_past` take the same erosion release as
their non-LETPAST siblings. It is verdict-neutral and it buys NOTHING, which is the finding.

| formula | before | after |
|---|---|---|
| `LETPAST rec(z,y) = (z <- CNT x; y (ONCE [0,4] A(x,y))) IN rec(z,y)` | 0 | 0 |
| `LETPAST rec(z,y) = (z <- SUM x; y (B SINCE [0,6] A)) IN rec(z,y)` | 0 | 0 |

Compare the non-LETPAST siblings, where the same step gave 0 -> 1421 and 0 -> 737.

The reason is structural rather than a defect. Inside a LETPAST cycle the operator's own inputs
include the feedback stream, whose frontier derives from its own output. The settled cut is the
INTERSECTION over all inputs, so the loop's frontier binds and there are no settled stretches above
the late fact to release into. Excluding the feedback input from the cut would not be a fix but a
soundness bug: the recursion does constrain what is settled. How far the loop's frontier holds back
is what the fixed summaries force, though, not what the semantics force (corrected 2026-10-18; see
clause 3 of the answer below).

**Step 3 is therefore not the next move here, and would not help.** The blocker is the cycle's own
frontier, not this operator's release path or its capability handling, so converting the capability
side (which needs a hulls-aware `downgrade_owed_letpast` reproducing the freeze-not-empty
semantics, in the family with two already-refuted designs and a traced ~50% w4 teardown deadlock)
would buy the same zero. The prior question is whether a gap can enter a LETPAST cycle at all
under the current feedback wiring, and that is a progress-plane question about the loop, not about
the aggregation.

The step is kept rather than reverted for consistency: all four aggregation operators now compute
releasability the same way, and an erosion present in three of four is its own hazard. Verified
verdict-identical at 1 and 4 workers on three LETPAST shapes, debug suite 564/0, flake check
12/12, 31/31 replays including `letpast-agg-multiworker-deadlock` (60 hammer runs at w4+w6) and
the four `letpast-*-diff` VeriMon differentials.

## ANSWERED: a gap ENTERS a LETPAST cycle, and the fixed summaries close it in one trip around it

Measured 2026-07-31 by tracing the frontier an anti-join reads from a genuinely recursive
subtree, `C(x,y) AND NOT (LETPAST rec(x,y) = (B(x,y) OR (ONCE [1,3] rec(x,y))) IN rec(x,y))`,
on the late-fact fixture (pf_straggler). The published frontier is

```
[TimePoint(0), Interval(1, MAX)]     (1512 of 1527 reads)
```

Three layers to the answer, one per clause:

1. **The gap enters.** `TimePoint(0)` is the late fact's live stretch, visible inside and past
   the cycle as a LIVE STRETCH, not collapsed into an `open(0)` prefix. The input protocol and the
   hull publishing work through the loop boundary.
2. **The loop's summaries close it.** The tail is pinned at `open(1)` forever. Any in-cycle operator
   holding a bounded claim at the late fact (which it must, to cover its owed output there) has
   that claim propagated around the loop, and the path passes through the strict-past guard's
   `By(1)` summary, which widens `covering(0, e)` to `open(1)`. The loop edge re-injects that open
   element into every in-cycle frontier, so the live set is `[0,0] union [1, inf) = [0, inf)` and
   nothing above the late fact ever settles, inside the cycle or in what it publishes.
3. **For genuine recursion this prefix is what the fixed summaries force, not what the semantics
   force** (corrected 2026-10-18; the clause first said that no sound tracker could settle
   anything above an unresolved time point). With path summaries that know nothing of
   timestamps, every bounded element that passes a guard's `By(1)` comes back as `open(lo+1)`, so
   the loop frontier is prefix-shaped, and that prefix is the best a frontier-shaped release can
   do. The semantics allow more. `rec` at t depends on `rec` in a past window, but a
   bounded-window chain breaks at any timestamp gap wider than the window's end, and per key at
   a breaker such as `NOT A`; above such a break a time point can be settled while a live
   stretch below it is not. Releasing there needs a timestamp-aware release rule inside the
   operators, not a different frontier. The summary widening that pins the tail is the same
   widening that terminates cyclic progress computation; a bound-preserving static summary is
   either unsound (window reach exceeds any static bound, OPEN ISSUE 2's original statement) or
   non-terminating (the antichain closure grows). The progress plane reports what a
   timestamp-free summary can know.

Two footnotes that keep the result honest:

- POSITIVE verdicts stream regardless: the recursive formula itself streams 7243 of 7243 before
  close under BOTH gates, because the in-cycle union/once emit satisfactions eagerly under
  message capabilities. Only settledness-GATED consumers (anti-join negation, aggregation
  release) are pinned: they wait for the loop's prefix, which on a trace with no break in the
  dependency chain is exactly what the semantics force (see clause 3 for where it is not).
- The LETPAST formulas used throughout this campaign's aggregation work are DEGENERATE: their
  bodies never reference `rec` (verified in the routed plan), yet the planner wires the feedback
  loop anyway, so they inherit the pin vacuously. That is the one fixable artifact here, and the
  fix is at the PLANNER (lower a non-recursive LETPAST to LetSimple), not in the progress plane.

With this, the campaign's map is complete: every remaining "gap dies here" is either the future
family (untouched) or forced by the LETPAST loop's fixed summaries (clause 3 above; corrected
2026-10-18, the line first said "semantically necessary").

## Planner lowering: non-recursive LETPAST becomes LET

Done 2026-07-31, in `build_let_past`: if VeriMon's own safety calculus (`safe_letpast`, the `slp`
walk) reports the binding `Unused` in alpha, the node is built as `LetSimple`. That is the
principled test, not a syntactic scan: shadowing by inner Lets is already handled by the walk
(pinned by a test where alpha's only `rec` occurrences sit under an inner `LET rec`, which must
still lower). A genuinely recursive binding keeps the loop, the `is_in_let_past` variants, and
the widening summaries, all of which the cycle answer above shows are load-bearing there.

Payoff on the late-fact fixture: `LETPAST rec(z,y) = (z <- CNT x; y (ONCE [0,4] A(x,y))) IN
rec(z,y)` streams **1421** of 1450 before close (was 0), identical to the plain aggregation,
because the vacuous loop and its `open(lo+1)` pin are simply gone.

Two honest notes:

- An anti-join whose negated side is a lowered binding STILL streams 0: `subtree_is_covering`
  returns false for `LetSimple` as well, a separate pre-existing conservatism ("binding
  visibility"). Widening the guard to look through `LetSimple` by resolving the binding is its
  own step, with its own audit; the lowering removes the loop pin, not that gate.
- Coverage shift: the `letpast-*-diff` replays and the deadlock hammer use degenerate formulas,
  so they now exercise the LOWERED path (and thereby oracle the lowering against VeriMon, which
  is the right check for this change). Direct coverage of the `*_let_past` operators and the
  feedback machinery narrows to the genuinely recursive tests (the sentinel among them); the
  operators remain reachable by genuinely recursive aggregations.

Verified: verdict sets identical to the pre-lowering binary in all 12 configurations (three
degenerate agg shapes, the genuine recursion, a degenerate binding under an anti-join, a
watermark trace; 1 and 4 workers), never vacuous; release suite x3 at 565/0; flake check 12/12;
31/31 replays including all six letpast rows.

## `subtree_is_covering` resolves Let bindings (widening step 3)

Done 2026-07-31. The guard's two conservative-false arms for bindings are replaced by resolution:

- A `LET` name inherits its alpha's covering status, because `let_stream` is
  transparent-preserving: the bound stream IS alpha's stream. Alpha is judged in the OUTER scope,
  matching both non-recursive Let semantics and the constructor's build order.
- A `LETPAST` name is never covering (the clamp-cover waiver stands), but the NODE's output is
  the body's stream, so the walk recurses with the binding mapped false instead of blanket-false:
  a body that never consumes the binding is as covering as it ever was.
- Bindings introduced inside the checked subtree are tracked by the walk itself, innermost-first
  (shadowing); ENCLOSING bindings are resolved by the caller through a new `covering_map` on the
  constructor, which mirrors `let_map`'s install/shadow/restore exactly. The resolver returns
  `Option<bool>`: `None` means unbound, i.e. a base predicate.

Measured on the late-fact fixture, verdict lines streamed before close (was 0 in every row):

| formula | streams |
|---|---|
| `LETPAST rec(x,y) = (A(x,y)) IN (C(x,y) AND NOT rec(x,y))` (lowered, then resolved) | **518** of 522 |
| `LET r(x,y) = (B(x,y) OR C(x,y)) IN (A(x,y) AND NOT r(x,y))` | **727** of 733 |
| genuine recursion under the anti-join (control) | 0, correctly: still excluded |

This composes the two previous steps: the planner lowering turns a vacuous LETPAST into a LET,
and the guard now sees through the LET to the covering subtree beneath it.

Pinned by four unit tests (composites, LETPAST-excludes-exactly-its-consumers, bindings resolve
to their alpha both locally and through the resolver, innermost shadowing wins) and verified:
verdict sets identical in all 12 differential configurations including a twice-shadowed LET and
a watermark trace, never vacuous; release suite x3 at 566/0; flake check 12/12; 31/31 replays.

## Genuine recursion under the anti-join: on the mid fixture the exclusion forfeits nothing (measured)

The last 0 in the widening tables had two possible explanations the tp-0 fixture cannot separate:
the guard's LETPAST exclusion, or semantic necessity. Recursion chains DOWNWARD, so the
discriminating experiment is a late fact in the MIDDLE of the trace
(`data/Regression/pf_straggler_mid.csv`: identical to pf_straggler, but tp 0 elapses and tp 150
never does), where everything below the late fact is semantically settleable.

| rhs on the mid fixture | prefix gate | settled gate |
|---|---|---|
| genuine recursion (`LETPAST rec = B OR ONCE[1,3] rec`) | **20** of 20 before close | 20 of 20 |
| non-recursive control (`ONCE [0,3] B`) | 310 | **595** of 605 |

The control proves the fixture exposes a real, exploitable gap. The recursion row shows that
every verdict in the set lives below the late fact, and ALL of them stream under the PREFIX gate
already: on this fixture the settled machinery has nothing to add. Corrected 2026-10-18: that
is a fact of this fixture, which offers no verdict above the late fact; it does not show that no
trace does. A bounded-window chain breaks at a timestamp gap wider than the window's end, and
per key at a breaker such as `NOT A`, and above such a break the semantics settle time points
that the loop's prefix-shaped frontier leaves live. The pinned `open(late fact + 1)` tail the
cycle publishes is what the fixed summaries force, the best a frontier-shaped release can do,
not the semantic optimum.

One boundary case worth recording for the other research track: a recursion with a data-implied
bound, e.g. `rec = B AND (...)`, has `rec(t) <= B(t)`, so `NOT rec` at a B-absent tp is knowable
above the late fact WITHOUT the chain. No frontier can express that (it is per-VALUATION,
data-dependent settledness, not control-flow progress); within the frontier paradigm the pin
stays optimal, and that case is exactly where the per-predicate settledness track (branch
`prefix_free`) begins.

## The future family, mapped: mostly already transparent, two dead spots, one open anomaly

Surveyed and measured 2026-07-31 (four structure readers over until/eventually/neg_until/the agg
pair, plus gap-demo baselines on both fixtures).

### What already works, and why (no code was needed)

Every plain until/eventually shape streams through the gap TODAY: `EVENTUALLY [0,3]` 606/620,
`UNTIL [0,3]` 764/781, `EVENTUALLY [1,3]` 647/662, `UNTIL [2,6]` 829/856, and on the
mid-straggler fixture 605 and 765. The reason is structural, and it is worth stating because it
is the mirror image of why the past family needed a campaign:

- The future templates pass NO summary; every edge carries the default `By(0)`. For a future
  operator that over-claims nothing: outputs land at or BELOW their triggering input, so an input
  island propagated unchanged into the output frontier is a sound claim. There is no OPEN ISSUE 2
  analogue because there are no widening summaries, and no LETPAST arm because the Rec_safety
  gate maps every future operator to AnyRec.
- Emission is EAGER (drained every activation, min-stamped from the single trailing capability),
  so the published frontier is just the capability plus the pass-through islands, and the
  capability's window-trailing advance (`safe_cut_off`) does not collapse the gap.

### The two dead spots (measured 0, mechanism confirmed by the survey)

1. `neg_until` under an anti-join: 0 of 421 streams. Its own copy of the scalar-bounded sweep
   (`compute_beta_neg_0` in future_shared_functions.rs:926-1040 with a scalar `alpha_frontier`
   and a frontier-finality scan cursor) plus min-stamped single-capability emission
   (future_operators.rs:2539-2550). This is the neg_since disease, dualised: the fix is the
   `SettledCut` per-record bound (`bound_from` is direction-agnostic), the ceiling stop, and the
   floor-only cursor rule, threaded through the four future_neg_until variants. The
   drain-before-guard hazard at :2542 (a drained batch is discarded if the cap died first) should
   be fixed in the same pass.
2. `until_agg` / `eventually_agg`: 0 both direct and composed. The scalar release plane
   (`notifier.highest_tp` over `.scalar()`, until 1170-1174 / eventually 2257-2260) plus
   min-stamping, PLUS a coupling the past aggs did not have: the capability must trail
   `parked_min` (lowest parked position), so the release pin and the capability pin reinforce
   each other. The fix is the DUAL erosion (a position is releasable when its window
   `[ts(p)+a, ts(p)+b]` lies inside settled regions, i.e. regions erode from the TOP via the
   `safe_cut_off` inversion) wired through `release_range`, which likely unpins `parked_min` and
   the capability together. Whether a CapabilitySet (step 3) is needed at all is open: the
   By(0) island pass-through may already carry the input islands, leaving only the trailing tail
   to the capability. `eventually_agg [0,*)` has NO mid-stream release path at all (gate at
   2261) and is 100% EOS-released, the furthest point from the discipline in either family.

### The anomaly, DIAGNOSED AND FIXED (see the section below); original record kept

Adding future-family rows to `tools/flake_check.py` immediately produced one failing pass:
`A AND NOT (EVENTUALLY [0,3] B)` at w4 yielded ZERO verdicts in 2 of 12 runs, whole-process
output loss, not an EOS trim. It did not recur: two full checker passes and a 60-run focused
soak (roughly 400 runs total) were clean. Two candidate mechanisms from the survey, unconfirmed:
the drain-before-guard silent discard, or a worker abort from the capability racing past an owed
time-point (per-tp notifications DO deliver above a live island, the types.rs:953-959 hazard,
and the clamps that keep the advance sound under gapped frontiers are argued in comments, not
tested). The checker now captures exit codes and stderr tails, so the next occurrence
self-classifies instead of masquerading as agreement between empty runs. The observation stands
as the reason the future conversions should not be rushed: this family has a live race under
gapped multi-worker streams that predates the campaign.

### Order for the remaining work

neg_until first (well-precedented, the neg_since playbook applies nearly verbatim), then the agg
dual erosion, each with the full battery including the extended flake check. The eager pair needs
no conversion, only the anomaly watched.

## The zero-output anomaly: diagnosed, reproduced, fixed

Resolved 2026-07-31. The anomaly was Bug 8's capability race alive on the NON-merged future
path (the OpenBugs record says it was fixed only on the merged path).

### Reproduction

Amplified load is the trigger: 3 concurrent instances x 100 rounds of the exact failing config
reproduced it 20 of 300 runs, and the stderr names the mechanism outright:

```
Attempted to delay Capability { time: Interval(239, MAX) } to TimePoint(238),
which is not beyond the capability's time.
```

SIGABRT (-6). The overshoot deltas varied (1 to 24 time-points).

### The full chain, each link verified

1. The future family advances its single held capability from FRONTIER NOTIFICATIONS
   (safe_cut_off in the notificator drain), and notifications deliver ABOVE a live straggler
   island under the interval order (the documented types.rs hazard). No clamp ties the advance
   to owed emissions: safe_cut_off clamps to the notified tp only, the forward-only guard
   prevents only backward moves, and `HeldCapabilityAdvance::apply`'s floor clamp is not used
   on this path.
2. Under multi-worker exchange, a batch computed from in-flight data can produce results BELOW
   a floor advanced in an earlier activation; the min-stamp `delayed(&TimePoint(lowest_tp))`
   then panics. w1 is immune (single-threaded drain order), matching every observation.
3. The panic hook aborts the process. On THIS formula shape the anti-join's scalar release is
   pinned at 0 by the straggler, so every verdict prints in one EOS burst: any pre-EOS abort
   yields exactly ZERO stdout lines, not a truncated set.
4. The old checker (stderr=DEVNULL, no returncode check; Python's communicate swallows the
   BrokenPipe) tallied the aborted run as an EMPTY VERDICT SET: "0 pairs x2, 620 pairs x10".

An honest note on method: an adversarial reader REFUTED mechanism 1 from source-level timely
causality arguments while the soak was busy reproducing it 20 times. Its structural findings all
stand (the missing clamp, the overshoot, the ordering); its causality chain has a false step
somewhere in the exchange/progress interplay. Empirics outrank derivation, again.

### The fix, and what it deliberately does not fix

All 14 future-family min-stamp sites now go through `min_stamp_clamped` (types.rs): the stamp is
clamped UP to the capability's own floor when a batch reaches below it, the same
terminal-emission clamp waiver the past family documents. The reproducer went from 20/300 aborts
to 0/300; verdict sets are identical in all 14 differential configurations; full battery green.

NOT fixed, recorded: the OVERSHOOT itself. A floor that advanced past an owed time-point is a
progress over-claim, and a settled-SET reader on the flag path could act on it in the race
window (spurious release). The scalar path is immune (the straggler pins its floor). The real
repair is the future family's owed-set conversion, where the capability is downgraded to claims
computed from pending state rather than notification cuts; that is the same work item as the
family's two dead spots and now has one more reason on it.

Two side findings from the refutation pass, recorded for the file: eventually_finite,
eventually_infinite and next have NO EOS flush (their EOS branch only clears the cap; parked
betas are abandoned), unlike the until family and the aggs; and the drain-before-guard pattern
(results.drain() outside the cap guard) exists at 11 sites but is unreachable as a loss on the
current run paths.

## The future owed-set conversion: first attempt REFUTED by the OOO differential

Attempted 2026-07-31 on `eventually_finite` (the dual hull: claims dilated DOWNWARD through the
last resolved date below an island, the trailing open tail derived from the frontier instead of
notifications, CapabilitySet + partitioned emission replacing the notificator-advanced single
capability) and REVERTED the same session. The straggler fixtures passed -- 620 pairs identical,
the Bug 8 reproducer 300/300 clean, suite 566/0 -- and the differential then failed exactly where
the hand-rolled geometry was weakest:

- `t11_rand` (out-of-order WATERMARK trace, ts ties): 149 -> 303 pairs at BOTH worker counts.
  MORE pairs than baseline means SPURIOUS verdicts: the published frontier under-claimed
  somewhere, the classic anti-join released absences early, and the late positives arrived after
  the fact.
- `pf_straggler_mid` at w4: nondeterministic across runs (711/712/734/735 pairs), same signature.

The requirement for attempt two, learned rather than assumed: the downward ts-inversion
(`first-carrier(ts - window_end)`) has exactly the tie-and-partial-resolution hazards that
`safe_cut_off` accumulated guards for over its bug history (the R1 first-carrier fix). A fresh
implementation of that inversion inside the hulls relearns those bugs one differential at a time;
attempt two must REUSE `safe_cut_off` (or extract its guarded core) for the downward reach, and
must run the OOO watermark differential (`t11_rand`) from the FIRST build rather than as the
final gate -- both straggler fixtures are ts=tp and tie-free, so they cannot see this class at
all.

Meanwhile the clamp fix (`2cd4e8dd`) stands: the crash is gone, the overshoot residue is
documented, and the family's streaming numbers are unchanged.

## The future owed-set conversion, attempt two: eventually_finite LANDS

Done 2026-07-31, after the user rejected the "rare-window" framing of the overshoot residue --
correctly: rarity was an unmeasured assumption doing load-bearing work. The strategy that
followed: (0) measure what HEAD actually does when the race fires, at the verdict-SET level;
(1) reconvert with `safe_cut_off` as the inversion and the OOO gates FIRST; (2) full battery.

Phase 0, stated precisely: 0 of 300 loaded w4 runs diverge from the w1 reference set on either
straggler fixture. That is a statement about the fixtures (the straggler pins the scalar release
and the flag is off), not about safety; the published frontier still lies in the race window.

Attempt two then failed its FIRST gate too, and the debug assert named the defect within
minutes, at w1, deterministically:

```
owed element Interval(0, MAX) has no covering parent in caps [Interval(3, MAX)]
```

The owed TAIL had regressed. `safe_cut_off`'s first-carrier answer moves BACKWARDS under
partially resolved timestamp ties -- its own comment says so -- and the old notification path
swallowed exactly that with `advance_held_tp`'s forward-only guard. Publishing the raw answer
regressed the tail; in release the filtered unparentable tail EMPTIED the capability set, the
frontier closed early, and the anti-join released every absence: the 149 -> 300+ spurious pairs
that refuted attempt one. Attempt one's failure was therefore never the hand-rolled inversion's
tie handling per se, but the missing forward-only discipline; the swap to `safe_cut_off` was
necessary (its guards are real) but not sufficient.

The fix is a forward-only floor HIGH-WATER MARK in `future_owed_hulls`, and it is sound rather
than a patch: every candidate is derived from a frontier it was valid against, the set of
still-possible emissions only shrinks, so the max of past candidates remains a floor. Claims are
clamped to it and stay parentable via the previous tail.

With it, every gate passes: t11_rand exactly 149 pairs at w1 and six w4 runs, zero debug assert
hits; the Bug 8 reproducer 300/300 clean (the race is structurally gone for this operator, not
clamped around); streaming preserved (606/620 straggler, 605/620 mid); verdict sets identical to
HEAD in all 22 differential configurations; suite 566/0; flake 12/12; 31/31 replays.

Remaining: until_finite/until_infinite, eventually_infinite, neg_until and the future aggs are
still on the notification path with the emission clamp. The playbook is now complete and tested:
future_owed_hulls + forward-only hwm + partitioned emission, OOO gates first.

## until_finite joins the owed-set discipline

Done 2026-07-31, the playbook's first repeat application: ternary future_owed_hulls over all
three frontiers, forward-only hwm, partitioned emission at BOTH the main site and the EOS
flush_parked site (the flush runs before the downgrade, so parked emissions below the previous
tail ride the waiver bucket: clamped stamp, payload intact). The FrontierNotificator and its
three notify_at registrations are gone with the advance they served.

Gates and battery: t11_rand exactly 319 pairs at w1 and w4, matching the HEAD baseline, zero
debug assert hits; 200-run loaded w4 soak, 0 divergent or crashed at the SET level; streaming
preserved (764 of 781 through the gap); suite 566/0; flake 12/12; 31/31 replays.

### The remaining future-family ledger, precisely

- `until_infinite` / `eventually_infinite`: their floors are DATA-dependent (per-key `has_gap`
  minima; eventually_infinite has no mid-stream release at all), not window-arithmetic, so
  `future_owed_hulls` does not apply as-is. The race-safety conversion for them is to keep their
  gap-derived floor but compute it at end-of-activation from frontier-consistent state with the
  hwm, instead of from notifications. Until then they carry the emission clamp.
- `neg_until`: needs the neg_since playbook (SettledCut per-record sweep bounds through its own
  compute_beta_neg_0 copy and four variants) PLUS this capability conversion.
- `until_agg` / `eventually_agg`: the dual erosion (windows erode settled regions from the top
  via safe_cut_off) through release_range, then the capability conversion; the parked_min
  coupling means the release fix likely unpins both, per the past-agg experience.
- `next`: still min-stamped with the clamp; smallest and lowest-risk, untouched.

Every unconverted operator retains min_stamp_clamped, so the crash class is closed family-wide;
what the unconverted ones lack is the structural removal of the overshoot.

## next and the future aggregations: the finite future path is converted

Done 2026-07-31. Scope per the standing decision: the INFINITE variants are deliberately out.
`eventually_infinite` in particular has no mid-stream release path at all, and a formula using an
unbounded future window is a choice to forgo progress threading -- the operator cannot know when
an unbounded future obligation is discharged, so the user assumes that risk.

### `next`

Structurally unlike the rest and treated as such. Its advance already clamped by
`settled_floor` (the sanctioned clamp), so it never had the Bug 8 overshoot: the conversion is
for gap PUBLICATION only. Its notificator is KEPT, because it also drives `obs_seq.clean_up_tp`;
only the capability moves. The owed hulls are one-step, not window arithmetic: an output at `t`
reads input at `t+1`, so a pending island `[p, q]` owes `[p-1, q]` and the tail shifts down by
one. `future_owed_hulls`' ts inversion does not apply here and would only import its failure
modes. The forward-only hwm is kept: the input floor can still regress under island retirement.

### `until_agg` / `eventually_agg`: the DUAL EROSION

The existing gate takes the scalar frontier floor and releases below `safe_cut_off(top, b)` --
which is exactly the erosion rule with the settled set ASSUMED to be one prefix. The
generalisation writes itself: over a settled region `[s, e]`, a parked position is final when its
whole window lies at or below `e`, i.e. strictly below `safe_cut_off(e, b)`. `e` is settled, so
its date is resolved and the inversion is the same guarded one the scalar path already trusts.
Additive, reaching only regions ABOVE the straggler that the scalar floor can never see, and
skipped for infinite windows (no window top to erode against). `release_range` (aggregation plane
step 1) is the drain.

Measured: `z <- CNT x; y (EVENTUALLY [0,4] A(x,y))` goes 0 -> **1420** of 1451 streamed before
close. The past-agg experience repeated exactly: the release fix alone carries a top-level
aggregation, because it emits straight to the sink.

### Battery

t11_rand verdict-identical to HEAD for every converted shape at both worker counts with zero
debug assert hits (the OOO-gate-first protocol); verdict sets identical in all 32 differential
configurations across three fixtures; suite 566/0; flake 12/12; 31/31 replays.

### What is left, and why each is where it is

- `neg_until`: the only remaining finite-path operator. Needs the neg_since sweep playbook
  (SettledCut per-record bounds through its own `compute_beta_neg_0` copy and four variants)
  before its capability conversion is worth anything -- its release side is scalar-bounded, so
  converting capabilities alone would publish gaps nothing can use.
- The future aggs' CAPABILITY side: still a single min-stamped cap (with the clamp). Their
  release now sees regions, so publishing claims is the next increment; `parked_min` couples the
  two pins, so it should be done as one step, as it was for the past aggs.
- Infinite variants: out of scope by decision, carrying the emission clamp.

## neg_until: the islands-aware sweep. The finite future path is complete.

Done 2026-07-31. `neg_until` was the last finite-path future operator, and it took the neg_since
treatment rather than the hull treatment, because its RELEASE plane was the binding constraint:
its sweep bound was the lhs frontier's global `scalar()` floor, which a straggler collapses to
the straggler, stopping the sweep dead.

The soundness argument transfers with one check that had to be made, not assumed: every variant
admits an entry on its POSITION (`b.tp < f`, `lower < f`), while the evidence read
`future_from_to(x)` takes NO upper bound and is clipped by the window through obs_seq. The gate
is therefore about entry positions, not evidence extent, so the per-key bound is the first LIVE
tp at or above the key's earliest anchor -- every position in between is settled. The bound is
read from the key's live `min_tp` rather than the agenda snapshot, since it is now the sweep's
soundness input rather than a selection hint, and stale agenda entries are dropped rather than
dereferenced (the same two corrections neg_since needed).

Measured: `(NOT A) UNTIL [0,4] B` goes 586 -> **1001** verdict lines streamed before close. The
anti-join composition above it still streams 0, and that is the DS boundary, not a bug: the
per-record `SettledCut` threading through the four `future_neg_until` variants and their own
`compute_beta_neg_0` copy is what would let the operator publish a gapped frontier, and that plus
the capability conversion is the remaining increment for this operator.

### The finite future path, as it now stands

| operator | release | capability | gap published |
|---|---|---|---|
| `eventually_finite` | eager | owed hulls + hwm | yes |
| `until_finite` | eager | owed hulls + hwm | yes |
| `next` | eager | one-step hulls + hwm | yes |
| `until_agg` / `eventually_agg` | DUAL EROSION per region | min-stamped + clamp | not yet |
| `neg_until` | per-key islands sweep | min-stamped + clamp | not yet |
| infinite variants | unchanged | min-stamped + clamp | out of scope by decision |

Every operator in the family retains `min_stamp_clamped`, so the Bug 8 crash class is closed
family-wide; the three converted ones have it removed structurally rather than clamped.

Battery for this change: t11_rand verdict-identical to HEAD at both worker counts with zero
debug assert hits; 16 differential configurations across three fixtures identical, never vacuous;
suite 566/0; flake 12/12; 31/31 replays including the four bug1 UNTIL repros and bug4.

## The future aggregations' capability side: TWO ATTEMPTS, both HANG. Blocked, not deferred.

Attempted twice 2026-07-31 and reverted both times. The conversion is the same transplant that
worked for `eventually_finite`, `until_finite` and `next`: `CapabilitySet` + `future_owed_hulls`
+ forward-only hwm + partitioned emission + the parked-state floor. On the aggregations it makes
the operator NON-TERMINATING: `z <- CNT x; y (EVENTUALLY [0,4] A(x,y))` at w4 on t11_rand runs
past a 60s cap where HEAD finishes in under a second.

What was ruled out: attempt one inferred the EOS close from empty hulls (as the eager operators
do); attempt two kept an explicit EOS latch calling `caps.downgrade(&[])` on the same condition
the old `cap = None` used. BOTH hang, so the close condition is not the cause.

The leading unverified hypothesis, for whoever resumes: the PARKED-STATE FLOOR pins the set.
`aggreg` is drained by `release_all` only INSIDE the EOS branch, and the floor publishes
`open(lowest_pending_tp)` while anything is parked, so the operator's own output frontier can
never advance past its backlog -- and in until_agg the release gate itself is downstream of that
progress, which closes a cycle the eager operators do not have (their emission is eager and their
state is not parked behind a release gate). If that is right, the fix is not a floor at all but
the erosion-derived bound: the parked positions that are already releasable should be released
BEFORE the downgrade, and only genuinely blocked ones should hold the capability.

Diagnosis protocol for the next attempt, in this order: (1) instrument the owed set per
activation and confirm whether `open(pending)` is present forever; (2) if so, try the conversion
WITHOUT the parked floor to isolate (unsound to ship, diagnostic only) and see if it terminates;
(3) if it does, the floor is the cause and the erosion-first ordering above is the fix.

This is a BLOCKER on a known mechanism, not a scoping decision. Until it is resolved the two
aggregations keep their min-stamped capability with `min_stamp_clamped` -- correct and
crash-free, publishing no gaps.

## neg_until's capability side: attempted, REFUTED by verdict LOSS. Blocked with a diagnosis.

Attempted 2026-07-31 and reverted. `neg_until` emits eagerly, so it does NOT hit the aggregations'
hang, and it converted cleanly on every structural gate: it terminates, the OOO trace is
verdict-identical to HEAD at both worker counts (222 / 300 pairs) with zero debug assert hits, and
the anti-join composition finally streams (0 -> 421 of 431).

Then the straggler differential failed in the direction the OOO gate cannot see:

| formula | HEAD | converted |
|---|---|---|
| `(NOT A) UNTIL [0,4] B` (pf_straggler) | 1967 | 1837 |
| `(NOT A) UNTIL [0,4] B` (mid-straggler) | 1967 | 1656 |
| `(NOT A) UNTIL [2,6] B` (mid-straggler) | 1521 | 762 |

Verdict LOSS, plus `test_neg_until_property` and the worker-count equivalence test failing. The
owed hulls UNDER-claim for this operator, so emissions it still owes fall outside the published
set and are dropped at the covering emission.

The mechanism, and why it differs from the operators where the transplant worked: `neg_until`'s
sweep is still SCALAR-bounded per key, so it DEFERS emissions the way neg_since did -- and the
deferral granularity does not match the claim granularity, which is the rule this campaign
already learned once, on neg_since, in exactly this form. `future_owed_hulls` bounds a claim by
the island's own window reach, but a key blocked at an island defers subscribers anchored far
from it, whose emissions land outside that reach. The composition gain (0 -> 421) is real but was
being bought with dropped verdicts elsewhere.

So the ORDER is forced, and it is the neg_since order: the per-record `SettledCut` threading
through the four `future_neg_until` variants and their `compute_beta_neg_0` copy must land FIRST,
making deferral per-record; only then is the capability conversion sound. The operator-level
per-key sweep (`67ff88a3`) stands and is the first half of exactly that sequence.

Note for the next attempt: the straggler fixtures caught this and the OOO trace did not, the
mirror image of the eventually_finite case where OOO caught what the stragglers missed. Both
gates are load-bearing; run both from the first build.

## neg_until's per-record sweep: LANDED. Its capability side is blocked on a reach disagreement.

The forced prerequisite from the previous section is done. `compute_beta_neg_0` and all four
`future_neg_until` variants now take a `&SettledCut` instead of a scalar `alpha_frontier`, so a
beta entry is admitted when ITS OWN position is settled rather than when a whole key is:

```rust
if b.tp >= cut.ceiling() { break; }
if cut.bound_from(b.tp) > b.tp { /* admit this record */ }
```

with the permanent skip cursor advanced only to `cut.floor()`, the one value a cursor may use.
Deferral granularity now matches claim granularity, and the change is green on every gate: suite
566/0, all 20 differential configurations verdict-identical to HEAD and none vacuous (1967 /
1521 / 421 / 222 / 56 / 300 / 8 pairs across pf_straggler, pf_straggler_mid, t11_rand and t12_min
at 1 and 4 workers), flake check 12x clean, replays 31 ok / 0 fail. Streaming under the anti-join
improved 1001 -> 1045 without the capability change, purely from finer-grained admission.

The capability conversion on top of it then failed in a NEW way, and the failure is informative
enough to record rather than retry blindly. It builds, terminates, and keeps the OOO trace, but
two unit tests abort at the partitioned emission:

```
partitioned emission with no mintable cover for [0,0]:
  caps=[Interval(1, 5), Interval(1, 5), Interval(1, 5)] bucket_tps=[[(0, 0)]]
```

Every claim floors at tp 1 while the operator emits at tp 0. This is NOT the under-claim of the
previous attempt. `future_owed_hulls` derives its downward reach from the window arithmetic via
`safe_cut_off`: an output at `t` needs `ts(t) >= ts(witness) - b`, so the lowest reachable `t` is
the first carrier of `ts(witness) - b`. The operator emitted BELOW that bound. So the operator's
own emission and the reach model disagree about how far down this operator can write, and one of
the two is wrong.

That disagreement was previously invisible: `min_stamp_clamped` clamps such an emission up to the
capability floor, which is why the min-stamped path is crash-free and verdict-correct while the
tightened path aborts. The partitioned emission is the first thing that ever asked the question.

Resolving it is a semantics question, not a plumbing one, and it must be answered before the
capability is tightened: either `neg_until` over-emits at the bottom of a trace (and the clamp has
been silently repairing it), or the reach bound is off by one carrier at the trace floor and
`future_owed_hulls` must extend its open floor down to `SettledCut::floor()` for this operator.
The way to tell them apart is to dump, for the failing fixture, the witness tp and its ts against
`ts(0)` and `b`: if `ts(0) >= ts(witness) - b` the model is wrong, otherwise the emission is.

Until then `neg_until` keeps its min-stamped capability. The per-record sweep is the durable gain
and stands on its own.

## neg_until's capability side: LANDED. Both of my diagnoses above were wrong; here is the real one.

The section above blamed a reach disagreement ("the operator writes below the window reach"). That
was WRONG, and so was the guess that preceded it. Two separate defects were hiding behind one
assert, and only the second is interesting.

### Defect 1: infinite windows have no reach, by construction

The two failing tests were `[1,*)` and `[0,*)`. Every FINITE-interval test passed. `safe_cut_off`
returns `None` whenever `upper_bound > current_ts`, so for `b = INFINITY` it returns None for every
time-point and `low_reach` degrades to 0: there is no bounded downward reach to publish. That is
not a bug to fix, it is the semantics. An unbounded future window can be discharged by a witness
arbitrarily far ahead, so the owed set is genuinely everything and NO progress is threadable.

`neg_until` is the only future operator serving both interval shapes in one operator body
(`eventually_finite` and `until_finite` are dispatched away from their infinite counterparts by the
planner), which is why it alone hit this. The conversion is therefore gated on
`!interval.is_infinite()`: finite windows publish hulls, infinite ones keep the pre-existing
min-stamped capability. This matches the standing directive that a user choosing an infinite future
operator accepts that no progress is threaded through it.

### Defect 2: the forward-only floor was a TAIL argument applied to ISLAND claims

With the gate in place the unit tests passed, but `pf_straggler_mid` lost exactly four verdicts:
`(4,4)@146`, `(4,4)@147`, `(3,3)@148`, `(3,3)@149`. The four time-points immediately below the
never-elapsing straggler at tp 150. No extras, pure loss. Under debug asserts:

```
partitioned emission with no mintable cover for [146,149]: caps=[]
```

The capability set was EMPTY while those points were still owed. The probe (`TIMELYMON_NUPROBE`,
kept in the operator alongside the existing `TIMELYMON_NUCAP` probe) showed why:

```
[DOWN] caps=[Interval(294, MAX)] lf=[TimePoint(150), Interval(299, MAX)]   <- island live, claim absent
[DOWN] caps=[]                   lf=[TimePoint(150)]                       <- time plane drained first
[EMIT] lowest=146 caps=[]                                                  <- flush, nothing to mint
```

In `future_owed_hulls` the tail branch runs first and sets `floor_hwm` from the tail's reach (294
here). The island loop then computed `lo = low_reach(prev_resolved(150)).min(150).max(floor_hwm)`,
which is `145.min(150).max(294) = 294`, and the very next line discards the claim as "fully under
the tail" because `lo >= open_floor`. So the claim covering `[145,151]` was thrown away on EVERY
activation, the capability protecting tp 146-149 was released, and the end-of-stream flush had
nothing to mint from. In release that is a silent four-verdict loss.

The high-water mark exists to stop the TRAILING floor regressing (t11_rand: `owed=[open(0)]`
against `caps=[open(3)]`, which emptied the set and released 149 -> 300+ spurious pairs). That
argument is about an unbounded tail. A BOUNDED island claim cannot hold the frontier open the way
a regressing tail can, and clamping it to the tail floor erases precisely the claims for
time-points below a live island, which is the entire point of gapped progress. The fix is to apply
`floor_hwm` to the tail only. It is a fix to `future_owed_hulls`, so it benefits every future
operator on the owed-set discipline, not just this one.

Residual risk, recorded honestly: for a fixed island `p`, `prev_resolved(p)` only moves up as dates
resolve, so `lo` is monotone EXCEPT where `safe_cut_off`'s own first-carrier answer regresses under
a timestamp tie (a later-arriving tp with a smaller index carrying the same ts). If that ever makes
an island claim unparentable, `downgrade_owed_hulls` asserts on it in debug rather than dropping it
silently. It did not fire anywhere in the battery.

### Result

Verdict-identical to HEAD on every configuration: the full future family (eventually, until, next,
the CNT aggregation, neg_until finite AND infinite) and a past-family control, across pf_straggler,
pf_straggler_mid, t11_rand and t12_min at 1 and 4 workers. Suite 566/0, flake check 12x, replays
31 ok / 0 fail.

Verdicts released BEFORE end of stream (stdin held open, so EOS never arrives):

| configuration | HEAD | now | total |
|---|---|---|---|
| `(NOT A) UNTIL [0,4] B` (pf_straggler) | 1835 | 1965 | 1967 |
| `(NOT A) UNTIL [2,6] B` (pf_straggler) | 1375 | 1520 | 1521 |
| `(NOT A) UNTIL [0,4] B` (mid-straggler) | 1654 | 1961 | 1967 |

The operator now releases essentially everything a live straggler does not actually block, instead
of parking it until end of stream. The anti-join COMPOSITION does not move yet (0 -> 0 on
pf_straggler, 205 -> 203 on mid, the latter within the noise of a timed measurement): on
pf_straggler the straggler is tp 0, so the owed tail is legitimately pinned at 0 and nothing above
it can settle downstream. Threading that through the composition is the anti-join's own release
gate, the next link, not this operator's.

Note on the earlier refutation: the previous attempt DID make the composition stream 0 -> 421, and
I recorded that as the gain being real. It was not. It streamed because it closed the frontier too
early, which is the same defect that lost the verdicts. A streaming gain measured while verdicts
are being dropped is not a gain.

## The future aggregation pair: LANDED. The hang was the island-claim bug all along.

`eventually_agg` and `until_agg` were the last two future operators on the min-stamped path, and
the recorded blocker was that converting them HANGS (twice, even with an explicit EOS latch). The
diagnosis protocol filed for the next attempt was: instrument the owed set, try it without the
parked floor, and if that terminates the floor is the cause.

The protocol was not needed. Once `floor_hwm` stopped erasing island claims (previous section), the
conversion TERMINATES on the first try, with no parked floor at all. The hang was never really
about the aggregations: an owed set that keeps discarding the bounded claim for a live island can
leave the operator holding a capability it can never legitimately downgrade, and the aggregations
are simply where that surfaced as non-termination rather than as a dropped verdict. One bug, three
symptoms (a hang, a verdict loss, and an abort), which is why chasing them separately kept failing.

Three further things were needed, each found by running the debug asserts rather than by reasoning:

1. **The infinite gate.** Both operators serve finite and infinite windows in one body, like
   `neg_until`. Gated on `!interval.is_infinite()`.

2. **A parked-state claim.** The frontier hulls describe pending INPUT. An aggregation additionally
   owes a verdict at every position still parked in its sequences, released later at its OWN
   time-point. Near the top of a trace nothing is far enough above to erode against, so those
   positions survive to the end-of-stream `release_all` flush, by which point the frontiers have
   drained and the input-derived hulls are empty. Observed exactly:
   `no mintable cover for [295,299]: caps=[Interval(0,1)]`, the claim being the input island at the
   BOTTOM of the trace while the flush was at the TOP.

3. **Re-publish the previous tail, do not synthesise a new one.** Two intermediate attempts failed
   in instructive ways. `covering(pk, tail-1)` gave
   `owed element Interval(0,2) has no covering parent in caps [Interval(0,1), Interval(2,MAX)]`:
   the two held capabilities covered it jointly and neither covered it alone, and a claim must sit
   inside a SINGLE parent. `open(pk)` gave
   `owed element Interval(0,MAX) has no covering parent in caps [Interval(0,1), Interval(295,MAX)]`
   for the same reason: on pf_straggler the aggregate at tp 0 never releases (the straggler never
   elapses) while 295-299 park at the top, so the parked floor is 0 and a single open claim from 0
   is both too coarse and unparentable. What works is to remember the last open tail actually
   published and re-publish it while any parked state remains: it is still a held capability, so it
   is parentable by identity, and the positions below it are covered by the island claims the
   frontier still produces. `release_all` empties `sats`, so `lowest_pending_tp` goes None for every
   group after the flush, the claim disappears, and the set empties itself. Computing the floor from
   live parked POSITIONS rather than from the presence of map entries is what keeps it from pinning
   the frontier open forever, which is the shape the earlier hang would have taken.

Verdict-identical to HEAD on 54 configurations (CNT/SUM/AVG/MIN, eventually and until, finite and
infinite windows, over pf_straggler, pf_straggler_mid and t11_rand at 1 and 4 workers). Suite
566/0, flake check 12x, replays 31 ok / 0 fail, debug asserts silent.

Streaming is UNCHANGED for these two (1420 -> 1420, 748 -> 748 pre-EOS). That is expected and worth
being explicit about: the dual erosion that landed earlier already did the gap-aware release, so
the conversion changes what these operators PUBLISH on the progress plane, not what they emit. The
value is downstream: a consumer now receives a gapped owed set instead of a single min-stamped
scalar. Claiming a streaming win here would be the same mistake as the retracted 0 -> 421 claim.

### Status of the future family

Converted to the owed-set discipline: `eventually_finite`, `until_finite`, `next`, `neg_until`
(finite), `eventually_agg` (finite), `until_agg` (finite). Every future operator except the
infinite variants, which are deliberately out of scope: an unbounded future window can be
discharged by a witness arbitrarily far ahead, so no progress is threadable through it and a user
choosing one accepts that.

### Separate finding, RESOLVED 2026-08-01: until_agg nondeterministic on an infinite window

Not caused by the owed-set work, and on an untouched code path. `z <- CNT x; y (B(x,y) UNTIL [0,*)
A(x,y))` on t11_rand at 4 workers gave four to six distinct verdict sets in six runs OF THE HEAD
BINARY, all of cardinality 357.

The equal cardinality was misleading, and so was reading it as a release-ordering problem in
`until_agg`. t11_rand contains exactly TWO tuples, `(3,4)` and `(7,8)`, so `CNT x` grouped by `y`
can only ever be 1. Every diff was `(1,4)` turning into `(2,4)` at the same time point: not a
substitution of which positions were released, but a wrong aggregate VALUE. The plain operator
`B(x,y) UNTIL [0,*) A(x,y)` on the same trace emits the identical 357-element verdict SET in every
run while emitting 357 to 361 PAIRS -- it was double-emitting time points, invisibly, because a set
absorbs a duplicate and an aggregate does not. That also settles the worker question: 1 worker
duplicated tp 36 too, deterministically. Multiple workers only varied HOW MANY positions got hit,
which is what made it look like a race.

Root cause is in the future 0-shape sequence (`FutureSat0`), not in `until_agg`. A single beta at
`tp` outputs `[seq, tp]`, so `tp == highest_out` on arrival, but merging is asymmetric:
`insert_handle_pred` / `insert_handle_succ` / `perform_alpha_merge_updates_0` MIN-fold `tp` to the
group's lowest beta while max-folding `highest_out`. GC then expired groups on `beta.tp < gap_tp`,
dropping entries that had already emitted output at or above the gap. With the record gone, the
next beta to reach those positions re-derived them from an absent subscriber and emitted them a
second time. Concretely: the group reached `tp=34, highest_out=36`, was expired at alpha gap 35,
and the beta at 38 -- reaching back to 36 over the alpha run `[36,37]` -- re-emitted 36.

The fix is to expire on the OUTPUT top: `beta.highest_out < gap_tp`. `highest_out >= tp` always, so
it is strictly more conservative, and GC still converges as the frontier lifts the gap past the top.
This is not a new invention: the a-shape already keeps both ends explicitly (`prev_tp` /
`current_tp`, max-folded) and the past 0-shape max-folds its `tp`. The future 0-shape is the only
place that collapsed the two ends into one min-folded field and then used it as the top. The
invariant is now written down on `FutureSat0` itself.

Applied at all three sites over that type: `future_until/variant_0_inf.rs`,
`future_until/variant_0_b.rs`, and `future_shared_functions.rs::clean_up_neg_future_0` (neg_until's
0-shape, which merges through the same `insert_into_satisfactions`).

The `[0,b]` sibling was carrying the SAME defect with a different symptom, found by sweeping for
duplicates rather than reasoning: plain `B(x,y) UNTIL [0,6] A(x,y)` at 4 workers disagreed across
runs on the head binary, there as a MISSING verdict (356 vs 357) because a re-derivation over an
already-cleaned alpha sequence computes a narrower range. Same one-line fix clears it.

Battery: `flake_check.py` grew a third fixture group on t11_rand, because what these rows need is
not a gapped frontier but DENSE INTERLEAVED alpha and beta on one key -- that is what merges
several betas into one group whose emitted top outruns its `tp`, and pf_straggler is too sparse to
build one. Two limits of that row are worth keeping in mind: a duplicate is invisible on the plain
operator (the set is unchanged), so the CNT row is the load-bearing one; and `flake_check.py` only
detects runs disagreeing with EACH OTHER, so it would never have caught the deterministic 1-worker
duplicate. Correctness is pinned instead by
`variant_0_inf::test::clean_up_keeps_a_group_that_already_emitted_above_the_gap`, which fails on the
old predicate.

### Resolved (64b216fa, 2026-08-01): `UNTIL [0,b]` occasionally loses the LAST time point at 4 workers

Resolved by `clip_to_held` (64b216fa); see "This also RESOLVES two items recorded above as open"
below. The record as it was found:

Found while sweeping for the duplicate above, and NOT the same bug. Plain `B(x,y) UNTIL [0,6]
A(x,y)` on t11_rand at 4 workers drops `('3,4', 299)` -- the top time point of the trace -- in
roughly 1-2% of runs. Matched 100-run samples on 2026-08-01: 2/100 with the `FutureSat0` GC fix in
place, 1/100 on the binary without it, and 0/40 at 1 worker. So it is pre-existing, the fix neither
caused nor cures it, and the shape is different: a position LOST at end of stream, not a position
emitted twice mid-stream. The aggregating form of the same formula did not reproduce it in 40 runs.

Deliberately left OUT of `flake_check.py` (the line is present but commented, with the measurement)
so the battery does not go intermittently red for an open item. Re-enable it when fixing this: it is
the cheapest reproducer available.

### Resolved (64b216fa, 2026-08-01): the battery itself has an intermittent row

Resolved by the same `clip_to_held` commit (64b216fa); see below. The record as it was found:

Worth knowing before reading a red run as a regression. `A(x0,x1) AND NOT (EVENTUALLY [0,3]
B(x0,x1))` w4 on pf_straggler -- an ORIGINAL `flake_check.py` row, not one added on 2026-08-01 --
occasionally emits an EXTRA verdict at `('0,1', 296)`. Measured 1/100 runs on the unmodified binary
unloaded, and it also appeared 1/12 on the fixed binary while `regression_replays.sh` was running
(the harness's own load makes it likelier). Pre-existing; the `FutureSat0` GC fix neither causes nor
cures it. Two clean full-battery runs on either side of it are the practical way to tell this apart
from a real regression, and the pristine binary is always available for a matched sample.

### Resolved (64b216fa, b72935df): neg_until drops a verdict in ooo-tuple mode

Confirmed resolved by measurement; see "The neg_until ooo-tuple drop is RESOLVED" below. The
record as it was found:

A THIRD pre-existing item, found while verifying the `FutureSat0` GC fix and measured against a
matched control (the same HEAD built with the three predicates reverted, so the only difference is
the fix). `(NOT A(x0,x1)) UNTIL [0,4] B(x0,x1)` on t11_rand, `--modes ooo-tuple --worker 1`, loses
exactly one verdict, `[Int(3), Int(4)]` at tp 170, with no spurious additions:

| binary | ooo-tuple failures |
|---|---|
| control, fix REVERTED | 7 / 12 |
| with the fix | 3 / 8 |

So it is emphatically not a regression: the failure already occurs at ~58% without the fix, and the
fix cannot introduce something that frequent. If anything it is less frequent with the fix, though
these samples are far too small to claim that. The other three delivery modes (in-order, reverse,
ooo-epoch) pass every time, so it is specific to TUPLE-granular out-of-order delivery, which is the
mode that produces partially resolved timestamp ties, the same condition `safe_cut_off`'s comment
warns about. That is the place to start.

It is invisible to `regression_replays.sh` because the neg_until rows there do not run ooo-tuple on
t11_rand at this window.

## Why the future family can never sit on a cycle: the LETPAST guard, checked against VeriMon

Asked directly (2026-08-01) whether the increment that makes `By(k>0)` sound around the LETPAST
cycle survives when the guard is a future operator. It does not, and the gate already enforces
that. The experiment: build a genuinely recursive LETPAST with a past guard, confirm it against
VeriMon, then swap the guard for its future dual. Trace is five time-points, `A` at tp 1 and tp 3;
formula shape `LETPAST rec(x0,x1) = A(x0,x1) OR (<guard> rec(x0,x1)) IN rec(x0,x1)`, which computes
"A has held" when the guard is past.

| guard | VeriMon | TimelyMon | agree |
|---|---|---|---|
| `PREVIOUS [0,4]` | accepted, verdicts at tp 1-4 | accepted, IDENTICAL verdicts | yes |
| `PREVIOUS [0,*)` | accepted | accepted, identical | yes |
| `ONCE [1,4]` | accepted, identical verdicts | accepted, identical | yes |
| `B SINCE [1,4]` | accepted | accepted | yes |
| `ONCE [0,4]` | NOT monitorable | rejected, `Rec_safety` | yes |
| `B SINCE [0,4]` | NOT monitorable | rejected, `Rec_safety` | yes |
| `NEXT [0,4]` | NOT monitorable | rejected | yes |
| `NEXT [1,4]` | NOT monitorable | rejected | yes |
| `EVENTUALLY [0,4]` | NOT monitorable | rejected | yes |
| `EVENTUALLY [1,4]` | NOT monitorable | rejected | yes |
| `B UNTIL [0,4]` | NOT monitorable | rejected | yes |
| `B UNTIL [1,4]` | NOT monitorable | rejected | yes |

Twelve for twelve. `evaluation_plan_generator.rs:746` is a faithful port of VeriMon's `Rec_safety`
and rejects before the dataflow is built.

Two things this pins down that "LETPAST is past-only" states too loosely:

**The operative property is STRICTLY past-guarded, not past.** `ONCE [0,4]` and `SINCE [0,4]` are
PAST operators and are rejected, because a reflexive window lets `rec` at tp `t` depend on `rec` at
tp `t`: offset 0, no increment, no fixpoint. Raising the lower bound to 1 makes the same operators
legal. `PREVIOUS` is legal at any interval because it is inherently one time-point back. So the
admissibility line is exactly the line between `By(0)` and `By(k>0)`, which is the same line
timely's progress tracker draws, and it runs THROUGH the past operators rather than around them.

**A strict offset does not rescue a future operator.** `EVENTUALLY [1,4]` and `NEXT [1,4]` have a
strictly positive offset and are still rejected, under a SEPARATE error branch (`RecSafety::A`,
line 749: "occurs under a future operator ... may only refer to the strict past"). Direction is
checked before magnitude, and correctly: the fixpoint is computed by induction over the stream
PREFIX, so a dependency on `t+k` is not merely slow to converge, it is not well-founded at all.

Consequence for the future family just converted: none of `eventually_finite`, `until_finite`,
`next`, `neg_until`, `eventually_agg`, `until_agg` can be constructed inside a feedback cycle,
because no formula that would place one there survives plan generation. That matters because
`future_owed_hulls` publishes claims that SHRINK monotonically toward a frontier rather than adding
a fixed positive offset, which is the right discipline on an acyclic edge and precisely the wrong
one on a back-edge, where timely needs a strictly increasing summary. The owed-set work is safe
here by exclusion, not by construction, and that distinction is worth keeping: if the LETPAST guard
rule were ever relaxed to admit a future operator, every one of these operators would need a real
path summary first, and none of them has one.

## RESOLVED: dropping an unparentable owed element emptied the capability set

`downgrade_owed_hulls` used to DROP any owed element with no covering parent. When every element
was dropped the set EMPTIED, and an empty capability set is a promise the operator is finished. It
is not: it keeps computing, and `emit_cover_partitioned` then has nothing to mint from and silently
discards every later verdict. Losses were a TAIL SUFFIX, per worker.

The trigger is in `future_owed_hulls`, so this is a defect in the owed-set work itself:
`low_reach` falls back to `lo = 0` whenever an island's downward reach is unboundable. Maximally
conservative as a claim, and maximally destructive as a dropped one. It needs no gap in the trace,
only an input frontier that ends with no OPEN element, so no `open(floor)` is published alongside
to catch the emission.

The fix (`types::clip_to_held`) CLIPS rather than drops: the live content of `[lo, hi]` against a
floor `f` is `[max(lo, f), hi]`. Everything under the floor was given up in an earlier activation
and cannot be emitted whatever the claim says, so clipping loses nothing that was recoverable,
while dropping loses everything that follows. Among the capabilities covering the element's TOP the
one with the lowest floor is chosen, keeping as much of the claim as any single parent can host; an
element no capability can host at all is still dropped, and the debug assert now fires on that
case instead of on unparentability.

Matched samples, `B(x,y) UNTIL [0,6] A(x,y)` on t11_rand, 60 runs each (full set is 357):

| binary | w4 | w16 |
|---|---|---|
| before the clip | 11/60 runs short (335-356) | 20/60 runs short (320-356) |
| with the clip | 60/60 at 357 | 60/60 at 357 |

More workers cut the frontier into more islands and make the no-open-tail moment likelier, which is
why w16 is the load-bearing row. This also RESOLVES two items recorded above as open:

* "`UNTIL [0,b]` occasionally loses the LAST time point at 4 workers" was this, seen from its
  cheapest end: the tail suffix is often just the top position.
* "the battery itself has an intermittent row" was this too, one composition further out.
  `A AND NOT (EVENTUALLY [0,3] B)` w4 on pf_straggler, matched 120-run samples: 2/120 spurious
  before, 0/120 after. The causal chain is worth stating because it inverts the symptom: a verdict
  LOST inside the EVENTUALLY leaves more of `A` surviving the anti-join, so an inner loss surfaces
  as an outer SPURIOUS verdict. A flake row reporting extra verdicts was really a missing-verdict
  bug one operator down.

## RESOLVED: a converted future aggregation under `prev` aborted the worker

Found by an audit of the LETPAST claim, not by the battery. Bisected against matched binaries, so
the attribution is not a guess:

```
cat data/Regression/pf_straggler.csv | ./target/release/timelymon \
  'PREVIOUS [0,5] (z <- CNT x; y (EVENTUALLY [2,6] A(x,y)))' \
  -s data/Regression/pf_straggler.sig -m 1 -S 1 -w 1
```

| binary | result |
|---|---|
| pre-future-work (`67ff88a3`) | exit 0 |
| HEAD minus the FutureSat0 GC fix | exit 134 |
| HEAD | exit 134 |

```
Attempted to delay to a time (TimePoint(3)) not greater or equal to the operators
input-output summary (Antichain { elements: [By(1)] }) applied to the capabilities time (TimePoint(3))
```

So `562600c2` (the future aggregation conversion) introduced it. It needs a CONVERTED future
aggregation with a FINITE window feeding `prev`: `eventually_finite` under `prev` is fine, a past
aggregation is fine, the still-min-stamped infinite aggregation is fine, `next`/`once` above it are
fine, and the aggregation alone is fine. `until_agg` reproduces it as well as `eventually_agg`.

Mechanism, from the backtrace (`InputCapability::delayed`, not the operator's own capability):
`past_operators.rs:2389` emits the data path with `time.delayed(&TimePoint(lowest_tp), 0)`, where
`time` is the DATA input capability, and the data port is the one carrying the `By(1)` summary
declared at :2306. `prev`'s output at position p derives from data at p-1, so a batch arriving at
tp completes positions belonging to EARLIER inputs; dating those with the triggering batch's
capability is both a misattribution and a summary violation. While the aggregations min-stamped,
data reached `prev` under a capability well below its own tp and the derived time stayed legal by
accident. Tightening them removed that cover.

TWO FIXES ATTEMPTED AND BOTH REVERTED, recorded so they are not retried:

1. `held_advance.notified(lo + 1)` -> `notified(lo)` at :2410 alone. Does NOT fix the abort: the
   abort is on the INPUT capability path, not on the operator's own held capability.
2. Emitting the data path under `cap` with `min_stamp_clamped`, as the time-input path at :2347
   already does. Fixes the abort, but MISDATES verdicts: `let_past_prev` and
   `let_past_tainted_inspired` fail, and `PREVIOUS [0,5] (z <- CNT x; y (ONCE [2,6] A(x,y)))` goes
   0/1 against VeriMon. The operator's capability has advanced past positions it still owes, so the
   clamp moves verdicts up.
3. Both together. WORSE: `notified(lo)` breaks LETPAST outright (`let_past_understand` 1/2/3,
   `let_past_prev_almost_same_more_data2`), because `prev` is the operator whose `By(1)` carries the
   increment around the LETPAST cycle. Its capability advance is load-bearing there and cannot be
   loosened independently.

That third result is the real constraint and the reason a quick fix is not available: `prev`'s
capability discipline is simultaneously (a) the LETPAST cycle's progress guarantee and (b) the thing
that must lag far enough to date late-completing outputs. Any fix has to satisfy both. The likely
shape is to retain a per-position output capability minted from the input capability at a LEGAL time
when the data arrives, and emit each completed position under its own retained capability, rather
than reusing whichever batch triggered the flush. That is a real change to `prev`, not a one-liner.

Until then the composition aborts. It is a crash on valid, gate-accepted input, so it should be
fixed or `562600c2` reverted; it is NOT covered by any battery row, which is its own finding: the
battery has no formula placing a future aggregation directly under `prev`.


### How the `prev` abort was actually resolved

The three attempts recorded above all failed because I was diagnosing the wrong operator. Probing
what `prev` actually receives settled it in one run:

```
[PREV-IN] batch_cap=TimePoint(1) incoming_sat_positions=[1]   <- consistent
[PREV-IN] batch_cap=TimePoint(3) incoming_sat_positions=[2]   <- position BELOW the batch time
```

The producer emitted a satisfaction at position 2 under a capability at TimePoint(3). `prev` was
behaving correctly and timely was right to reject the derived time; the batch was mislabelled
before it arrived.

That relabelling is DELIBERATE and lives in two places: `min_stamp_clamped`, and the WAIVER BUCKET
of `emit_cover_partitioned`, which routes positions no capability covers through `cover_target` and
mints them under the capability floor. Both exist so that an operator computing an output below its
own floor does not crash: the position is genuinely unmintable, and relabelling upward is the least
destructive thing available. The cost, unnoticed until now, is that the batch time becomes an UPPER
BOUND with no relation to the positions inside it, and any consumer declaring a non-zero path
summary derives an illegal time from it. `prev` is the only operator declaring `By(1)` on a data
port, which is why it is the only place this surfaced.

The fix keeps the normal path exactly as it was and adds a fallback for the mislabelled case alone:

```rust
if lowest_tp > batch_tp {          // derived time is legal under By(1)
    output.session(&time.delayed(&TimePoint(lowest_tp), 0))...
} else if let Some(capas) = cap.as_mut() {
    output.session(&min_stamp_clamped(capas, lowest_tp))...
}
```

This is why the earlier attempts failed and this does not. Using `cap` for EVERYTHING misdates
verdicts, because `cap` has advanced past positions still owed. Lowering the notified advance to
`lo` breaks LETPAST outright, because `prev`'s `By(1)` advance is what carries the increment around
the cycle. The mislabelled case is disjoint from both: it previously aborted, so nothing depended
on it, and the LETPAST path never enters the fallback.

Verified: the crashing composition and its `until_agg` twin now exit 0; suite 573/0 three times;
seven `prev` formulas pass 4/4 against VeriMon including `PREVIOUS [0,5] (z <- CNT x; y (EVENTUALLY
[2,6] A(x,y)))` and a recursive `LETPAST ... PREVIOUS ... IN rec`; flake 12x; replays 31/0.

STILL OPEN, and worth stating plainly: the relabelling itself is not fixed, only survived. A
position emitted below its producer's floor is still a verdict at a time the producer had already
promised was finished. `clip_to_held` narrowed how often the floor runs ahead of the claim, and the
fallback stops the consumer aborting, but the honest fix is for an operator's owed set to cover
everything it will emit, so the waiver bucket is never reached. Any future operator that declares a
non-zero summary on a data port will hit this same wall.


## Integrating the second, independent report of the dropped-claim defect

Two sessions found the same defect and wrote equivalent-looking fixes. They are NOT duplicates, and
checking that before discarding one was worth it: neither rule subsumes the other.

* `clip_to_held` (landed first) raises a claim's floor into a capability that covers the claim's
  TOP, bounded or open. It is the only one that can host a claim under a BOUNDED island.
* `cover_target` (the second report) rescues only through an OPEN element, but it handles a claim
  lying ENTIRELY below the held floor, where there is no overlap to clip into and `clip_to_held`
  returns None.

That second case is precisely the one that empties the set, and the second report's diagnosis names
the mechanism the first did not: at the end-of-stream transition the island claim is derived from
the DATA tail while the time tail has already emptied, which can put its `lo` under the forward-only
floor already published. Observed as `EVENTUALLY [0,3] B` owing `[295,300]` against caps
`[.., Interval(296,MAX)]`.

`clip_to_held` now tries its own rule first and falls back to `cover_target`. The fallback
OVER-claims, since the result is not a subset of the original, but it costs nothing (the floor it
moves to is a position the set already holds) and it is the difference between a live capability set
and an empty one. Three tests pin the complementary cases, including a precondition assertion that
`cover_target` alone drops the bounded-island case, so the test cannot silently stop proving
anything.

Target symptom, `B(x,y) UNTIL [0,6] A(x,y)` on t11_rand, full set 357: 80/80 runs at w4 and 80/80 at
w16. The neg-EVENTUALLY row: 120/120 at 620. Suite 575/0 three times, flake 12x, replays 31/0, and
`B UNTIL [0,6] A`, `A AND NOT (EVENTUALLY [0,3] B)` and `z <- CNT x; y (EVENTUALLY [0,4] A)` each
4/4 against VeriMon at FOUR workers.

### CORRECTION to the `prev` fix above: it is incomplete at w > 1

The fallback added in `1d996896` stops the abort, and `prev` passes 4/4 against VeriMon at ONE
worker. At FOUR it LOSES verdicts: `PREVIOUS [0,5] (z <- CNT x; y (EVENTUALLY [2,6] A(x,y)))` on
t11_rand reports 290 time-points against 291 expected, missing e.g. `(1,4)` and `(1,8)` at tp 64.
Attributed by matched build: the loss is present WITHOUT the `clip_to_held` integration and absent
at w1, so it comes from the `prev` fallback itself, not from the clip work.

The cause is the fallback's `min_stamp_clamped`: when `prev`'s own capability floor has advanced
past `lowest_tp` the clamp raises the emission, which at one worker never happens on this input and
at four does. So the abort became a verdict loss -- better, and still wrong. The proper fix is the
one already named at the end of the `prev` section: stop the producer relabelling in the first
place, by making an owed set cover everything its operator will emit, so the waiver bucket is never
reached and `prev` never sees a batch whose time is unrelated to its contents.

## The parked-below-floor state is itself the bug, not something to clamp around

My proposed fix (bound the published floor by `lowest_pending_tp`) was wrong IN KIND, and the
argument that kills it is short: if a parked position `p` is below the window-reach floor, then
`[p, p+b]` is entirely settled, so `p` is FINAL and the release must already have fired. Data cannot
arrive below an elapsed input frontier, and the output floor is that frontier reached back by the
window, so there is no branch in which a legitimately-parked position sits below the floor. Either
the release failed, or the floor over-promised. Clamping the floor to accommodate it would hold the
frontier back to accommodate a broken release -- the same category of mistake as the waiver bucket
and `min_stamp_clamped`.

Tested rather than argued (`TIMELYMON_PARKPROBE`, asserting `parked_min >= published_floor` at every
activation of `eventually_agg`):

| trace | formula | w1 | w4 |
|---|---|---|---|
| pf_straggler | `CNT (EVENTUALLY [2,6] A)` | 0 | 0 |
| t11_rand | `CNT (EVENTUALLY [2,6] A)` | 110 | 134 |
| t11_rand | `CNT (EVENTUALLY [0,4] A)` | 106 | 167 |
| pf_straggler_mid | `CNT (EVENTUALLY [0,4] A)` | 145 | 1305 |

The invariant is violated systematically, and at ONE worker, so it is not a race. The shape is a
steady off-by-one or two:

```
[PARK-VIOLATION] parked_min=0   < published_floor=4   owed=[Interval(4,MAX)]   hwm=4
[PARK-VIOLATION] parked_min=285 < published_floor=286 owed=[Interval(286,MAX)] hwm=286
```

`release` DRAINS what it emits (`drain(..ind+1)`, splitting the interval in the straddling case), so
`lowest_pending_tp` is the lowest NOT-YET-EMITTED position and the probe is measuring the right
thing. So the release really is lagging the floor.

The cause is that the two are derived from DIFFERENT computations of the same boundary. The floor is
`low_reach(prev_resolved(tail))`, off the minimum open element across the frontiers. The scalar
release is `safe_cut_off(notifier.highest_tp([time.scalar(), data.scalar()]), b)`. Those agree only
when the notifier's highest notified tp coincides with the last resolved date below the tail, and
they routinely differ by one. The floor is published from the more advanced of the two.

So the fix is to derive the published floor and the release bound from ONE quantity, and the natural
choice is the release bound: never claim completion beyond what has actually been drained. That is a
real fix rather than a mitigation, and it should dissolve the chain underneath it -- no position
emitted below its producer's floor means no waiver bucket, no relabelled batch, and no `prev`
fallback. The probe stays in, env-gated, as the regression check for it.

## The release-rule floor: implemented, REFUTED by verdict loss, and the reason is exact

Implemented the proposal (one predicate, evaluated on the same `SettledCut` the dual erosion uses,
`floor_hwm` and the tail anchor deleted) and reverted it. Recorded because the failure is precise
and rules out a whole shape of fix, not because it was close.

`owed_from_release_rule(cut, obs_seq, b, has_tail)` computed, per settled region `[lo, hi]`,
`a = safe_cut_off(hi, b)` and treated `[lo, a-1]` as RELEASED, publishing the complement as owed.

It did what it was built to do. The parked-below-floor invariant went to ZERO everywhere it had
been violated: t11_rand 110 -> 0 at w1, pf_straggler_mid ~1300 -> 0 at w4, at both worker counts and
on all three traces. Suite 575/0.

And it LOST VERDICTS on every finite window:

| configuration | HEAD | release-rule floor |
|---|---|---|
| `CNT (EVENTUALLY [0,4])` pf_straggler w1 | 1451 | 1425 |
| `CNT (EVENTUALLY [0,4])` pf_straggler_mid w1 | 1451 | 1400 |
| `SUM (EVENTUALLY [2,6])` t11_rand w1 | 530 | 514 |
| `CNT (EVENTUALLY [0,*))` t11_rand | 599 | 599 (infinite path, untouched) |

THE ERROR, stated so it is not repeated: the release rule says which time-points MAY be released.
The owed set must describe what the operator will still EMIT. Those are equal only if the operator
actually drains everything the rule entitles it to, in the activation the rule first says so.
`release_range(lo, a-1, ...)` does not: it returns per group and drains only what each group has
complete, so entitlement runs ahead of the drain. Publishing the complement of the ENTITLEMENT is
therefore the same over-promise as before, relocated from `floor_hwm` to the release rule and
tightened, which is why the verdict loss is larger and deterministic rather than intermittent.

The invariant going clean while verdicts vanish is the diagnostic: `parked_min >= floor` was
satisfied by moving the floor above positions that were still going to be emitted, exactly the
failure it was meant to detect. A probe that measures the floor against PARKED STATE cannot see a
floor that outran the EMISSION, so it is necessary and not sufficient.

What survives, and what the next attempt needs:
* the rule itself is right, and the erosion already implements it correctly on the release side;
* the floor must be derived from what has been DRAINED, not from what is releasable -- i.e. from
  `release_range`'s actual return, which means that function has to report the highest position it
  really emptied per activation, which it currently does not;
* so the prerequisite is a drain-reporting `release_range`, and until that exists any floor computed
  from the release rule will over-promise by exactly the entitlement-minus-drain gap;
* the second probe worth having is floor-versus-EMISSION (assert every emitted position is covered
  by the set published in the same activation), which would have failed immediately here.

## Step 1 of the fix strategy: the two detectors, landed

Both env-gated, both inert by default, neither fixes anything. They exist because the previous
attempt passed its own gate while losing 51 verdicts.

**`TIMELYMON_COVERPROBE`** prints every span that reaches the WAIVER BUCKET of
`emit_cover_partitioned` -- a position no held capability covers, which `cover_target` then mints
under the floor, relabelling it upward. That path keeps the verdict but detaches the batch time from
the positions inside it, which is what makes a downstream `By(1)` consumer derive an illegal time,
and nothing else can see it: the existing assert fires only when even the relabelling fails. Under a
correct owed set nothing reaches here, so silence is the acceptance criterion for the real fix. It
is a print rather than a `debug_assert` precisely because HEAD depends on this path today.

**`TIMELYMON_PARKPROBE` in `until_agg`**, so its zeros stop meaning "not probed".

Measured on HEAD (`3fe6e012`):

| trace | formula | w1 waiver / park | w4 waiver / park |
|---|---|---|---|
| t11_rand | `CNT (EVENTUALLY [2,6])` | 110 / 110 | 153 / 191 |
| pf_straggler_mid | `CNT (EVENTUALLY [0,4])` | 288 / 145 | 973 / 1303 |
| t11_rand | `SUM (B UNTIL [0,6] A)` | 104 / 104 | 128 / 160 |
| t11_rand | `CNT (B UNTIL [2,6] A)` | 29 / 29 | 20 / 31 |

Two results worth recording.

**`until_agg` has the same defect.** Its zeros in the earlier sweep were "no probe", exactly as
flagged; instrumented, it violates the invariant on every configuration tested. So the fix in step 2
must land in both aggregations, and neither can be used as the other's control.

**The two detectors are genuinely independent.** They agree at w1 on t11_rand (110/110, 104/104,
29/29) and diverge sharply elsewhere (288 waiver against 145 park; 973 against 1303). So neither
subsumes the other: the parked probe measures the floor against STATE, the waiver probe measures it
against EMISSION, and a floor can outrun one without outrunning the other. That is the concrete form
of why the last attempt looked clean -- it drove the parked count to zero while the emission was
still escaping, and only a verdict differential caught it. Both must be silent, and the verdict
differential remains the real gate.

## Step 2: the published floor is capped by what was actually DRAINED. Landed.

`future_owed_hulls` takes a `drain_floor: Option<usize>`, and the two aggregations pass the lowest
position still parked AFTER every release pass of the activation. It is applied as a CAP on the open
floor, on `floor_hwm` itself, and on the island claims, so it can only ever LOWER the floor. That
direction is the whole safety argument: lowering cannot lose a verdict, only hold the frontier back.
Operators that emit immediately pass `None` and are unchanged.

This is deliberately NOT the previous attempt. That one replaced the floor with the complement of
what the release rule said was RELEASABLE, which is an entitlement and ran ahead of the drain; it
zeroed the parked probe while losing 51 verdicts. This caps the existing computation by the drain,
a quantity the operator already tracks, and changes nothing else.

Both detectors from step 1 go silent, on every configuration where they fired:

| trace | formula | before (w1 / w4) | after |
|---|---|---|---|
| t11_rand | `CNT (EVENTUALLY [2,6])` | 110/110, 153/191 | 0 / 0 |
| pf_straggler_mid | `CNT (EVENTUALLY [0,4])` | 288/145, 973/1303 | 0 / 0 |
| t11_rand | `SUM (B UNTIL [0,6] A)` | 104/104, 128/160 | 0 / 0 |

And the gate the last attempt failed: verdicts IDENTICAL to HEAD on twelve configurations at 1 and
4 workers, none vacuous. Suite 575/0 three times, flake 12x, replays 31/0. VeriMon 4/4 at FOUR
workers on four formulas.

Two consequences beyond the aggregations themselves.

**The `prev` abort is fixed at its source.** `PREVIOUS [0,5] (z <- CNT x; y (EVENTUALLY [2,6]
A(x,y)))` now exits 0 AND passes 4/4 against VeriMon at four workers -- the configuration where the
`prev` fallback still lost a verdict (290 against 291 time-points). With the producer no longer
emitting below its floor, no batch is relabelled, so `prev` never enters the fallback at all. The
fallback is now dead code on these paths but is NOT yet removed; that is step 4, and it needs its
own battery.

**No measurable progress cost.** Pre-EOS release is unchanged: 1420 -> 1420 on pf_straggler and
1395 -> 1395 on pf_straggler_mid. The floor lowering was the risk I flagged and it did not
materialise on these traces.

Still open: the parked-below-floor gap itself. Capping the floor by the drain makes the promise
honest, but it does not answer whether a position parked below the window reach SHOULD have been
released already. If it should, there is a separate lag in the erosion costing progress (not
correctness) and worth finding; the probe now measures exactly that gap.

## RECLASSIFICATION: step 2 is a mitigation, and the reverted step masked a real algorithm defect

Corrected on the governing principle, which is worth stating plainly because two of my attempts
violated it:

  COMPLETENESS IS DECIDED BY TIMESTAMP AND COMPLETENESS INFORMATION ALONE. Parked elements do not
  enter that computation. If the completeness information renders a time-point complete, it IS
  complete, whether elements are parked there or not. Parked elements are GARBAGE, held temporarily
  and cleaned up in a batch. If a parked element would ever fire at a COMPLETE time-point, the
  operator's algorithm is incorrect.

Two consequences.

**Step 2 (`d29e8e05`) is a mitigation, not a fix.** Capping the published floor by
`lowest_pending_tp` makes the promise honest and is verdict-identical to HEAD, but it derives the
floor partly from parked state, which has no standing in it. It holds the frontier hostage to
garbage. The zero measured progress cost is a property of the fixtures, not of the design. It is
kept for now because it removes a crash and a verdict loss, but it must not be built on, and the
floor's inputs should return to timestamps + completeness once the defect below is fixed.

**The reverted release-rule attempt (`3fe6e012`) was not a failure -- it was a DETECTOR, and I
misread it.** That version computed the floor from timestamps and completeness alone, which is the
correct rule, and lost verdicts: 1451 -> 1425 and 1451 -> 1400 on the straggler traces, 530 -> 514
on t11_rand. I recorded that as evidence against the floor computation. Under the principle above it
is the opposite: those verdicts were emitted at time-points the completeness information had already
declared complete, so by definition the OPERATOR is incorrect. The floor was right and the emission
was late.

So the open defect is not in the owed set at all. It is: the future aggregations emit satisfactions
at time-points already complete. That is an algorithm bug in the resolution path, and the decidability
condition it violates is a pure TIMESTAMP-DISTANCE condition on the entry's own position -- identical
in shape for past and future, indifferent to whether an alpha or a beta occupies the time-points,
differing only in direction. So the fault is either a distance check stricter than the reach
computation (two expressions of one distance, again), or a resolution pass that fails to re-visit
entries whose decidability a newly arrived timestamp has just unlocked. The closure drains the
timestamp channel first precisely so a new timestamp can mutate existing entries; if that pass does
not reach every entry the new timestamp decides, those entries resolve late, which is exactly what
the lost verdicts are.

NEXT DIAGNOSTIC, and it needs no new theory: re-apply `3fe6e012`, capture the (tuple, position) pairs
it loses, and trace each one back to the activation where it was emitted and the activation where the
completeness information had already made it complete. The gap between those two is the bug. The
`TIMELYMON_COVERPROBE` detector already fires on exactly these emissions.

## DIAGNOSTIC RESULT: confirmed against VeriMon. The operator emits real verdicts at complete time-points.

Ran with the step-2 drain cap DISABLED, so the floor is computed without reference to parked state,
on `z <- SUM x; y (EVENTUALLY [2,6] A(x,y))` over t11_rand at 1 worker:

* `TIMELYMON_COVERPROBE` reports **110 distinct spans** reaching the WAIVER BUCKET -- positions
  emitted with NO covering capability, which `cover_target` then relabels upward. They are spread
  across the whole trace, including `[0,3]` at the very bottom.
* VeriMon on the identical configuration: **4/4 runs passed.**

Those two facts together settle it. The output is EXACTLY correct against the oracle, so every one
of those waiver-bucket emissions is a REAL verdict that VeriMon expects. And each was emitted at a
time-point the operator's own floor had already declared complete. By the governing criterion --
a parked element firing at a complete time-point means the algorithm is incorrect -- the future
aggregation's resolution path is incorrect, and this is ground truth rather than inference.

It also closes the question about the reverted release-rule attempt (`3fe6e012`). That floor was
correct by construction, computed from timestamps and completeness alone. It lost 51 verdicts
because the waiver relabelling could no longer cover the late emissions. Those 51 were real. The
floor was right; the emission is late. My record of that attempt as "refuted" was wrong, and the
correction stands: it was a detector.

What is now established, and what is not:
* ESTABLISHED: real, oracle-confirmed verdicts are emitted after their time-points are complete;
  today only the waiver bucket's relabelling keeps them, and the step-2 drain cap keeps them by
  holding the floor down instead. Both are mitigations of the same defect.
* NOT ESTABLISHED: which of the two candidate causes it is -- a decidability distance check stricter
  than the reach computation, or a resolution pass that fails to re-visit entries a newly arrived
  timestamp has just decided. The waiver spans are the exact work-list for answering that: each span
  is a (position, activation) pair where the emission happened, and the completeness information for
  that position was established in some earlier activation. The distance between the two is the bug.

The `[0,3]` span is the cheapest place to start: positions at the very bottom of the trace,
emitted late, on a 1-worker deterministic run.

## ATTRIBUTION RESULT: every late emission comes from the EROSION, and the floor consults one plane

`TIMELYMON_RELPROBE` tags each release path's positions (results-delta around the erosion, the
scalar release and the EOS flush). Run with the drain cap disabled, w1, deterministic:

| configuration | released per path | waiver positions | attribution |
|---|---|---|---|
| `SUM (EVENTUALLY [2,6])` t11_rand | erosion 514, scalar 0, EOS 16 | 283 | EROSION 283, others 0 |
| `CNT (EVENTUALLY [0,4])` pf_straggler_mid | erosion 1400, scalar 30, EOS 21 | 288 | EROSION 288, others 0 |

No position attributes to the scalar release or the EOS flush, and none is unattributed.

This settles the late-emission question in the OPPOSITE direction from the reclassification at
`7ebd3fc1`, and with measurement rather than inference. The erosion runs every activation,
uniformly, over regions computed from BOTH frontiers, and it releases a position in the first
activation where its own cut says the position is decidable. The emission is NOT late. The FLOOR's
promise was early, because the two sides consult different completeness information:

* the EROSION's cut is `SettledCut::from_frontiers([time, data])` -- both planes;
* the FLOOR's open-tail walk (`prev_resolved`) skips only the TIME frontier's islands
  (`date_pending` is built from `time_frontier` alone), so the anchor it lands on is time-complete
  but possibly data-PENDING below.

Whenever the time plane runs ahead of the data plane -- the normal streaming case, since ELAPSED
events are cheap and data batches are not -- the floor promises completion of positions whose
windows can still receive pending data. When those contributions arrive, the erosion correctly
decides the positions, below the hwm-pinned floor, and the waiver bucket absorbs the emission.
This also explains the fixture asymmetry with no residue: pf_straggler's straggler at tp 0 pins
the tail itself, so the time plane can never run ahead, and that trace measures zero everywhere.

By the governing criterion, completeness is decided by timestamps AND the completeness information
of ALL channels. The one-plane walk is therefore the incorrect computation; the operator's release
algorithm is not. The reclassification at `7ebd3fc1` ("the operator is incorrect, the floor was
right") is corrected: the erosion is right, and the floor is wrong in exactly the way the original
anchor critique said, plus one more plane than I had understood.

Consequence for the single-resolve design: unchanged in shape, sharpened in content. The one cut
must be the BOTH-planes cut, the floor must be the complement of what resolve decides over that
cut, and the reverted release-rule attempt (`3fe6e012`) had exactly this structure -- so its 51
lost verdicts CANNOT have come from the rule or the cut, and must have come from the complement
construction around it (the `top`/`has_tail`/`drained` handling) or from the scalar/EOS paths
emitting outside the accounted set. The attribution machinery is now in the tree, env-gated: the
next diagnostic is to re-apply the release-rule floor WITH the probes and attribute the 51 losses
the same way the 571 waivers were attributed here.

## The 51 losses attributed: the entitlement-vs-drain gap is real, and it is exactly two populations

Re-ran the release-rule floor behind `TIMELYMON_RULEFLOOR` with the path probes and a new
`[DROPPED]` detector at the silent loss site in `emit_cover_partitioned` (the branch whose only
witness was a compiled-out debug_assert). `CNT (EVENTUALLY [0,4])` on pf_straggler w1, deterministic:

* base 1451, rule floor 1425, lost 26 pairs, extra 0;
* lost time-points are EXACTLY {0} ∪ [295,299];
* tp 0 was drained by the SCALAR release (notifier-lagged, one activation after decidability);
  295-299 were drained only by the EOS flush; the erosion drained NEITHER population
  (erosion 294 positions vs the rule's cursor at 300);
* both drops happened under `caps=[Interval(300,MAX)]`, i.e. the complement had already counted
  those positions as released.

So the reverted attempt's loss is fully explained and the rule itself is untouched: the rule's
entitlement is correct, but two drain paths lag it. The trailing window-width suffix of a settled
region is entitled by the region probe yet sits parked until `release_all`, and an island position
cleared late is drained by the notifier-lagged scalar path one activation after its decidability.
The erosion, which IS activation-synchronous, covers everything else, which is why the losses are
26 pairs and not hundreds.

Design consequence, and it is the agreed single-resolve design with one sharpening: the resolve
must DRAIN in the same activation everything the rule entitles (fold the EOS and scalar populations
into the uniform resolve), and only then may the floor be the complement. Equivalently: the
complement's cursor may advance only over spans actually drained this activation. Either phrasing
kills both loss populations by construction; the first is the cleaner one because it also deletes
the two lagging paths instead of compensating for them.

### Addendum: the dropped caps identify the geometry bug, and neg_until already has the fix

The drop lines show `caps=[Interval(300, 18446744073709551614)]`, i.e. `covering(300, usize::MAX-1)`.
My complement can only mint that shape through its `tail = None` branch with `eos = usize::MAX`:
`settled_regions()` then fabricates a phantom region reaching `usize::MAX - 1`, and the `top`
computation walks off the end of the trace. That state is the EOS TRANSITION, where the frontiers
briefly hold only covering `TimePoint` stamps (no open element) before draining, and pf_straggler's
tp 0 clears exactly in that zone, which is why both loss populations sit there.

`neg_until` already handles this correctly: it tracks `max_tp` from its inputs and builds its cut
with `eos_bound = max_tp.unwrap_or(0) + 1`, never `usize::MAX`. The erosion in the aggregations
passes `usize::MAX` too and survives only because an undated phantom probe returns `None` and skips,
which is conservative for a RELEASE but wrong for a FLOOR.

So step 2's implementation constraints, now all measured rather than designed:
1. the cut needs a real `eos` (track `max_tp` as neg_until does);
2. the resolve must drain the rule's full entitlement in the same activation (the erosion already
   does for interior spans; the EOS-transition and notifier-lag populations exist only because of
   the phantom-region geometry, so constraint 1 may subsume them -- verify, do not assume);
3. the floor is the complement of the entitlement over that corrected cut, and the parked probe
   plus COVERPROBE plus the verdict differential are the gates, in that order.

### Step 2 in progress: the eos geometry fix landed, necessary but NOT sufficient

`eventually_agg` now tracks `agg_max_tp` and both cut constructions (erosion + rule floor) use
`max_tp + 1` instead of `usize::MAX`, eliminating the phantom region. The DEFAULT path is
verdict-neutral under it (1451 / 1451 / 530 unchanged, suite 575/0). But the gated rule floor still
loses pairs: 23 on pf_straggler, 48 on pf_straggler_mid, 16 on t11_rand, now clustered at island
boundaries (tp 146 sits directly below the mid fixture's permanent straggler at 150; tp 290 near
the tail on t11_rand). So the drain-lag population at region boundaries is real independently of
the EOS-transition geometry, and constraint 2 (same-activation drain of the full entitlement)
stands. My hand-trace of the mid fixture says the complement SHOULD cover [145,150] at the
pre-final downgrade, and the measurement says it does not, so the next probe is mechanical, not
theoretical: print the owed set at every downgrade under TIMELYMON_RULEFLOOR on pf_straggler_mid
w1 and find the downgrade that dropped coverage of tp 146. Everything needed is env-gated and in
the tree.

### The remaining loss is at the COVERING-STAMP transition, and the trace pins the downgrade

Full trace (env-gated `[DOWN]` print now in the tree; log preserved at the session scratchpad as
`down.txt`): the last healthy downgrade published `owed=[Interval(145,150), Interval(295,299)]`,
exactly the parked populations. The drop then occurred with `caps=[TimePoint(299), TimePoint(300)]`.
`covering(a,a)` collapses to `TimePoint(a)`, so a LATER downgrade received a rule complement
consisting of single-point claims at 299/300 and nothing else, meaning: at the covering-stamp EOS
transition the frontier's `TimePoint` stamps become the only islands of the cut, the permanent
straggler island at 150 VANISHES from the frontier, the rule's released spans jump to cover
[0,~298] as ENTITLEMENT, and the complement stops claiming [145,150]/[295,299] while their entries
are still parked (the erosion did not drain them in that same activation; the subsequent EOS
`release_all` emitted them under the already-narrowed caps and they were dropped).

So the failing invariant is precisely constraint 2, localized: at the transition activation the
entitlement moves (island disappears from the frontier) but the drain does not happen in the same
activation. Candidate mechanisms for the next session, in order of likelihood: (a) the erosion in
the transition activation runs BEFORE the frontier movement is visible in the borrowed frontier
handles, so it still sees the island while the downgrade (later in the same closure) sees the
covering stamps -- a within-activation ordering skew between two reads of the same frontiers;
(b) the erosion's release_range in that activation is gated off (probe or region shape) while the
rule's complement is not. Distinguish by printing the erosion's cut AND the rule's cut in the same
activation; if they differ, it is (a) and the fix is to build the cut ONCE per activation and hand
the same value to both, which is the single-resolve design's core statement arriving bottom-up.

### ROOT CAUSE OF THE RULE-FLOOR LOSS: the per-activation complement is not monotone

The cut comparison disproved the skew hypothesis: erosion and rule see the SAME regions in each
activation. The chain is instead visible end to end in the trace:

* healthy downgrades publish `owed=[Interval(145,150), Interval(295,299)]` (correct);
* but the caps at emission are `[TimePoint(299), TimePoint(300)]`, which are `cover_target`
  RESCUES: `covering(145,150)` clamped up to an open tail at 299/300 collapses to a point;
* that happens only when the claim is UNPARENTABLE, i.e. some EARLIER downgrade published a
  complement that omitted `[145,150]`, the capability was released, and every later activation
  that correctly re-claimed it could no longer be parented.

So the defect is that the rule complement, recomputed from scratch each activation, is not
MONOTONE: a transient over-entitlement (one probe answer fluctuating up under partially resolved
timestamps, exactly the `safe_cut_off` regression the codebase already documents) releases a
capability that can never be re-minted. One transient wrong answer is permanent. HEAD's
`floor_hwm` was enforcing precisely this monotonicity, just anchored on the wrong plane.

THE FIX DESIGN, now fully determined by measurements: accumulate the released spans across
activations (`released_acc`, a merged span union, monotone by construction because drains are
irreversible), union in each activation's entitlement ONLY when the same activation's resolve has
drained it, and publish the complement of the ACCUMULATED union. Monotone promise, synchronous
drain, both planes, real eos: every one of the four measured failure modes is closed by
construction. This is the single-resolve design plus the one rule the campaign keeps re-learning:
a promise may only ever shrink.

### Monotone accumulation implemented, losses UNCHANGED: the parenthood break is earlier

The accumulated-union floor (monotone by construction, same three configs) loses the identical
23/48/16 pairs. So the chain-break is not a transient over-claim in later activations: the caps are
already degenerate (TimePoint rescues) before the traced window, and the first unparentable event
lies further back. Next session's first command: add an env-gated print inside
`downgrade_owed_hulls` at the clip/rescue branch (element, prior caps), run pf_straggler_mid w1
under TIMELYMON_RULEFLOOR, and find the FIRST rescue -- that activation is the actual break. All
machinery is env-gated in the tree; default path verdict-neutral, suite 575/0.

### THE CORRECT FLOOR EXISTS: gap-plus-tail complement of the accumulated entitlement. Verdict-identical, all probes silent.

The final piece was the antichain SHAPE, found by the rescue probe: the very first downgrade
publishes `[TimePoint(0), open(1)]`, and any later ceiling-bounded complement piece
(`covering(0, ceil-1)`) MERGES across that partition boundary -- jointly covered by two parents,
singly by neither, so the single-parent rule rejects it, the rescue clamps it to a point at the
tail, and every subsequent claim inherits degenerate caps. 1724 rescues on pf_straggler_mid, the
first one at activation one.

The correct shape has no ceiling piece at all: bounded gaps BETWEEN the accumulated released spans,
then ONE open tail at the release's end (`open(cursor)`). Gaps shrink inside their parents and the
tail floor only rises, so every element is single-parented by construction, and no rescue can fire.

Under `TIMELYMON_RULEFLOOR` on eventually_agg, measured:
* verdicts IDENTICAL to HEAD on all three loss configs (1451 / 1451 / 530), w1 and w4;
* parked probe 0, waiver 0, dropped 0, at both worker counts;
* suite 575/0.

This floor consumes NOTHING but timestamps and completeness information: no parked state, no
`floor_hwm`, no drain cap, no plane asymmetry. The four ingredients, each forced by a measured
failure: (1) entitlement from `safe_cut_off` over settled regions of the BOTH-planes cut; (2) a
real eos (`max_tp + 1`), never `usize::MAX`; (3) monotone ACCUMULATION of the entitlement across
activations; (4) the gap-plus-tail antichain shape. Remaining to promote it from env gate to
default: flip the gate, delete the drain cap and the one-plane walk for this operator, replicate in
until_agg, then the step-4 mitigation teardown behind the full battery.

### The rule floor is now eventually_agg's DEFAULT

Flipped after the gate-verified measurements; the superseded computation (one-plane walk + drain
cap) is left in place and overwritten, to be deleted in the teardown step. Gates on the flip:
verdicts identical to the pre-flip binary on ten configurations (five formulas including the
infinite window and the anti-join composition, w1 and w4, none vacuous), suite 575/0, flake 12x,
replays 31/0. Remaining: replicate in until_agg, then the teardown (delete the dead computation,
drain cap to hard assert, waiver probe to assert, prev fallback, clip rescue), each behind the
battery.

### until_agg on the rule floor too. Both aggregations now promise from timestamps and completeness alone.

Same four ingredients over the three-plane cut (time, lhs, rhs). Gates: verdicts identical to the
pre-flip binary on eight configurations (finite and infinite windows, three fixtures, w1 and w4),
park and waiver probes silent at w4, suite 575/0, flake 12x, replays 31/0. Remaining: the teardown
(step 4) -- delete the overwritten one-plane walk + drain cap in both aggregations, demote the
drain cap to a hard assert, flip the waiver probe to an assert, remove the prev fallback and the
clip rescue branch -- one commit each behind the full battery; then step 3 (next's island-claim
bug) and the queued items.

### Teardown, first increment: the superseded computation is deleted from both aggregations

The one-plane walk (`future_owed_hulls` call), the drain cap, `floor_hwm`, `last_tail` and the
parked-state claim are gone from `eventually_agg` and `until_agg`; the rule floor is the only floor
computation left in them. The parked-invariant probe survives in eventually_agg, now measuring the
rule floor (until_agg's probe went with the excised block; re-add if wanted). Gates: verdicts
identical on eight configurations at w1/w4, suite 575/0, flake 12x, replays clean.

Teardown items still blocked, correctly: the `prev` fallback and `clip_to_held`'s rescue branch
CANNOT be removed yet, because the non-aggregation future operators (eventually_finite,
until_finite, next, neg_until) still publish via `future_owed_hulls` with `floor_hwm`, so they can
still relabel emissions. The teardown completes only after the whole family migrates to the rule
floor. Remaining queue: migrate the four non-agg future operators; step 3 (next's island-claim
clamp bug -- note the migration SUBSUMES it, since the rule floor has no island clamp); the
multi-worker VeriMon battery rows; neg_until's ooo-tuple drop; the ungated create_dataflow path.

### Step 3 done: next's island clamp removed; the whole future family now emits without relabels

The 7bc8ec2b defect's second copy, fixed the same way: no hwm clamp on bounded island claims. The
23 w4 relabels go to 0; verdicts identical on six NEXT configurations at w1/w4; suite 575/0, flake
12x, replays clean. A COVERPROBE sweep across the plain future family (eventually_finite,
until_finite, next, neg_until) is now ZERO everywhere measured at both worker counts, and the two
aggregations are on the rule floor. The producers no longer relabel on these fixtures, which
unblocks the remaining teardown (prev fallback, waiver-to-assert) -- gated next on a broader sweep,
since "zero on three fixtures" is not "zero".

### Teardown complete for prev: the fallback is gone, and its w4 verdict loss with it

With the producers fixed (rule floor in both aggregations, island clamp removed in next), a wide
COVERPROBE sweep including the PREVIOUS-over-aggregation compositions measures ZERO relabels at
both worker counts. The prev fallback is therefore removed: the data-path emission derives from the
input capability again, unconditionally, and timely's own delayed() check is the tripwire if a
relabelled batch ever reappears. Gates: the formerly-crashing composition exits 0, VeriMon 4/4 at
w1 AND w4 (the fallback had lost a verdict at w4: 290 vs 291), suite 575/0, flake 12x, replays
clean. Remaining queue: multi-worker VeriMon rows in the battery, neg_until's ooo-tuple drop, the
ungated create_dataflow path, and flipping the waiver print to an assert once a broader fixture
population confirms zero relabels.

### The library API is gated: create_dataflow now enforces monitorability

The two commented-out stubs in `create_dataflow` (present since the file's creation) are filled in:
the plan-level `monitorable` check runs on the unoptimized plan and PANICS with the gate's own
message on rejection. The audit's demonstrated failure -- a future operator on the LETPAST cycle
building an all-By(0) loop, printing "Cycle detected without timestamp increment" and hanging --
now dies immediately with the Rec_safety explanation (measured: rc 101 in under a second where the
audit measured a hang, past-guarded control unaffected). The binaries still gate earlier with exit
2 and never reach the panic. Suite 575/0, flake 12x, replays 34/0.

Remaining from the queue: neg_until's ooo-tuple drop (pre-existing, ~58% on the matched control,
one verdict at tp 170, the only still-open correctness item) and flipping the waiver print to an
assert once a broader fixture population confirms zero relabels.

### The neg_until ooo-tuple drop is RESOLVED, by clip_to_held, confirmed by measurement

The last open correctness item. On the matched control it failed 7/12 ooo-tuple runs (one verdict,
`(3,4)@170`); on current HEAD it passes 25/25 plus 3x all-five-modes. At the control's rate, 25
consecutive passes has probability about 1e-5, so the bug is gone, not hiding. Attribution by
timeline: the 3/8 measurement predates `clip_to_held` (64b216fa/b72935df), and the symptom -- a
single verdict lost when a claim fell below the floor -- is exactly the dropped-claim class that
fix closed. neg_until publishes through `downgrade_owed_hulls` like the rest of the family, so it
was cured collaterally.

### Campaign status after the /goal run

All five goals complete: losses attributed; the rule floor implemented, gated and made DEFAULT in
both aggregations with the superseded computation deleted; next's island clamp fixed (zero relabels
family-wide); prev's fallback removed with its w4 loss; three multi-worker VeriMon rows in the
battery; create_dataflow gated at the library boundary; the ooo-tuple item confirmed resolved.
Still recorded as future work, deliberately: flipping the waiver print to an assert (needs a
broader fixture population than three traces), and migrating eventually_finite / until_finite /
neg_until off future_owed_hulls onto the rule floor (they measure zero relabels today, so this is
hygiene, not a defect).

### neg_until migrated to the rule floor; the shadow-agenda harness removed

`neg_until` (finite windows) now publishes the gap-plus-tail complement of accumulated entitlement
over its three-plane cut with the real eos it already tracked, replacing `future_owed_hulls` +
`floor_hwm` for this operator. The drain-synchronous argument is structural here: the per-record
sweep admits a record when its position is alpha-settled, and a position inside a three-plane
settled region is a fortiori alpha-settled, so everything the entitlement releases was admitted
and emitted no later than the same activation. Gates: verdicts identical to the pre-migration
binary on eight configurations (incl. the infinite window and the anti-join composition) at w1/w4,
zero waivers, ooo-tuple 10/10, suite 575/0, flake 12x, replays 34/0.

Also removed: the shadow-agenda validation harness (32 cfg blocks + the Cargo feature), landing
scaffolding for the July expiry-agenda work whose behavior the battery gates directly.

Deferred-emitter migration is now COMPLETE (both aggregations + neg_until). Remaining on the old
construction: eventually_finite and until_finite, immediate emitters, zero relabels measured --
hygiene. On the GC width question: the scalar `.scalar()` reads in the GC gates are NOT necessary,
only conservative. A gap-aware GC bound is the same erosion rule pointed at state: evidence is
droppable when it lies more than a window above every unreleased gap. It is a memory improvement
(state currently accumulates above a straggler), not a correctness one, and cleanup paths have
historically carried deterministic-missing-verdict risk, so it should be its own gated change.

### FAMILY MIGRATION COMPLETE: every finite future operator is on the rule floor, and future_owed_hulls is DELETED

`eventually_finite` and `until_finite` migrated (immediate emitters, so drain-synchrony is trivial;
until_finite's EOS flush of parked betas runs before the downgrade under the previous promise, the
aggregations' argument). With them, `future_owed_hulls` lost its last caller and is deleted, along
with `owed_from_release_rule` (the env-gated prototype) and the per-operator `floor_hwm` state. One
construction remains for every finite future operator: accumulated safe_cut_off entitlement over
the all-planes cut with real eos, published as bounded gaps plus one open tail. `next` keeps its
bespoke one-step floor (no timestamp arithmetic to invert); infinite variants stay min-stamped by
the standing decision.

Gates: verdicts identical to the pre-migration binary on ten configurations at w1/w4 (plain and
anti-join compositions, three fixtures), zero waivers, suite 575/0, flake 12x, replays 34/0.

## SOUNDNESS BUG in `settled_regions`: a region could reach past the tail. Found by formal comparison.

`SettledCut::from_frontiers` UNIONS the islands of all frontiers but takes the MIN of their tails,
so an island contributed by one frontier routinely sits ABOVE the tail contributed by another. The
island loop in `settled_regions` pushed `(cur, lo - 1)` with no clamp against `tail`, so the gap
below such an island was reported settled all the way up to it.

Minimal case, now a unit test (`a_region_never_reaches_past_the_tail`): frontier A =
`[covering(150,150), open(300)]`, frontier B = `[open(100)]`. Islands `[(150,150)]`, tail
`min(300,100) = 100`, and the region reported is `(0,149)` -- claiming settledness for 100..149,
every position of which can still receive input on B.

This is an OVER-claim, the unsafe direction, and both consumers read it: the erosion released
positions that were not settled, and the published floor promised their completion. The fix clamps
each gap to `tail - 1` and stops at the first island at or above the tail.

Verdicts are unchanged on the battery (same counts at w1/w4 across four configurations, suite
576/0, flake 12x, replays 34/0), which locates the exposure precisely: it needs two input planes
whose live sets DISAGREE across the tail boundary, and the current fixtures never build that shape.
A three-plane operator (until, neg_until) on a trace with a straggler on one side and an advanced
tail on another is the missing fixture, and it is the first thing to add.

Found by comparing the implementation against `RefinedProgress.thy` / the range track, not by the
battery: the formal side derives settledness of a compound from an INTERSECTION of the children's
settled sets, which cannot over-claim by construction, and asking why the Rust reader could gave the
counterexample directly.

### CORRECTION to the settled_regions commit: latent, not demonstrated, and masked by a known conservatism

The previous entry called the over-claim "an over-claim in the unsafe direction, read by both the
erosion and the published floor". The first half is proven (unit test); the second half was NOT
measured, and measuring it changes the finding.

Built the shape that triggers it. A LAGGING subformula under a three-plane operator makes one input
plane's islands sit above another's tail; `TIMELYMON_CLAMPHIT` (env-gated, counts only clamps that
do real work) measures:

| configuration | w1 | w4 |
|---|---|---|
| `(EVENTUALLY [0,3] C) UNTIL [0,4] A` on pf_straggler_mid | 29 | 1423 |
| `(NOT (EVENTUALLY [0,3] C)) UNTIL [0,4] A` | 29 | 1494 |
| `B UNTIL [0,4] (EVENTUALLY [0,3] A)` | 26 | 1915 |
| `(EVENTUALLY [0,3] C) UNTIL [0,4] A` on t11_rand | 0 | 700 |
| EVERY pre-existing battery configuration | 0 | 0 |

Then a MATCHED CONTROL with the clamp disabled, same binary otherwise: verdicts IDENTICAL to the
clamped build at w1 and w4 (1379 both), and VeriMon passes 3/3 at both worker counts WITHOUT the
clamp. So the over-claim is a contract violation of `settled_regions`, not a demonstrated verdict
defect.

The masking mechanism, and this is the part worth keeping: an over-claimed region has
`region_hi` ABOVE the tail, so `region_hi` is unsettled and typically undated, so
`safe_cut_off(region_hi, b)` returns None and BOTH consumers skip the region entirely via the
`else { continue; }`. Conservatism source (1) -- the undated probe that forfeits a whole region --
is what currently absorbs the over-claim.

Two consequences. First, the clamp stays: it makes the function meet its contract, costs nothing
measurable, and defence in depth is right for a set two consumers read. Second, and more important:
ORDERED WORK ITEM 3 IS DANGEROUS WITHOUT IT. That item proposes adding a fallback probe so an
undated `region_hi` retreats to a lower dated position instead of forfeiting the region -- which
would remove exactly the mechanism masking this. Doing it before the clamp would have converted a
latent contract violation into live verdict loss. The two must land in this order, and the
CLAMPHIT probe is the regression check for it.

Battery: three PLANE-DIVERGENCE rows added (the shape had zero coverage), replays 37 ok / 0 fail.

## The undated-probe fallback: REFUTED by measurement. The real conservatism was a third branch.

Instrumented all three `None` branches of `safe_cut_off` (`TIMELYMON_SKIPWHY`) before writing the
fallback, and the planned item turned out to be dead:

| branch | meaning | t11_rand w1 / w4 | pf_straggler_mid w1 / w4 |
|---|---|---|---|
| `SKIP-WINDOW` | dated, but `ts(tp) < b` | 55 / 116 | 37 / 147 |
| `SKIP-UNDATED` | probe has no timestamp | **0 / 0** | **0 / 0** |
| `SKIP-NOCARRIER` | no tp carries exactly `ts(tp) - b` | **1015 / 3367** | 0 / 0 |

`SKIP-UNDATED` never fires. The clamp is why: after it, `region_hi <= tail - 1`, so the probe is
always below the tail, hence settled, hence dated. The conservatism I had queued as item 3 was
eliminated as a side effect of the soundness fix that had to precede it, which is a tidier outcome
than the ordering warning I recorded. And `SKIP-WINDOW` is not conservatism at all: with
`ts(tp) < b` no position at or below `tp` can have a closed window, so forfeiting is the correct
answer.

The live conservatism is the third branch, which I had not listed. `safe_cut_off` asks
`associated_interval_ts_exact(cut_off, cut_off, Future)` for a time-point carrying EXACTLY the
window edge, and forfeits the whole region when the edge falls between two observed timestamps --
which is the normal case on an out-of-order trace with ties, and never happens on a dense one
(hence 1015 vs 0). Every position whose timestamp is strictly below the edge is decidable whether
or not the edge itself is carried.

FIX: `safe_cut_off_succ`, which falls back to `associated_lower_bound_ts(cut_off)` -- the smallest
RESOLVED tp with `ts >= cut_off`, the query the past family already uses for this
(past_operators.rs:3193). Positions below it have `ts(p) + b < ts(tp)`, so their window closes
strictly below the probe.

Deliberately a SEPARATE function rather than a change to `safe_cut_off`: that function also drives
GC bounds, where `None` means "clean nothing" and returning a bound instead would drop state
earlier -- the direction that has historically produced missing verdicts. Only the seven
release/promise call sites use the new one, and they use it on BOTH sides, so the identity that
makes the floor sound is preserved.

Measured effect: the fallback rescues 598 / 2236 probes (SUM EVENTUALLY [2,6], w1 / w4) and
335 / 1470 (neg-UNTIL [0,4]); zero on the dense fixtures, as predicted. Pre-EOS release 514 -> 518
on the first; unchanged elsewhere, so the gain is real but small -- the rescued probes mostly
re-derive positions a later activation would have reached anyway. Verdicts identical on eight
configurations at w1/w4, VeriMon 3/3 on four formulas at BOTH worker counts, suite 576/0, flake
12x, replays 37/0.

## Relational operators: gapped publication. The anti-joins converted; join/union needed nothing.

Item 6 of the ordered work, and the survey shrank it before any code was written:

| operator | holds a capability? | publication | action |
|---|---|---|---|
| `join`, `join_equal_attrs`, `union`, `union_equal_attrs` | NO | emits under the INPUT capability (`output.session(&time)`) | NONE NEEDED |
| `anti_join`, `anti_join_equal_attrs` | single `cap` | min-stamped emission + `held_advance` over `settled_floor` | converted |
| `cross_product` | `CapabilitySet` | `downgrade_owed` over `settled_floor` (scalar) | still scalar |

The four join/union variants are already gap-transparent and always were: holding no capability,
their output frontier is derived by timely as the meet of the input frontiers, which for a By(0)
two-input operator is exactly `compl_set a INTER compl_set b`. The prerequisite recorded for this
item ("relational emission must first be cover-partitioned because a derived stream is stamped at
its MINIMUM payload time-point") applies only to the anti-joins, and is discharged by the same
change: their emissions now go through `emit_cover_partitioned`.

The owed set is simpler than the temporal one: a relational operator has no window, so there is no
`safe_cut_off` inversion and no accumulator. Both input frontiers are monotone, so the complement of
`SettledCut::from_frontiers(&[lhs, rhs]).settled_regions()` only shrinks by construction. Owed =
gaps between the settled regions plus one open tail, published as the last statement, and it empties
itself when both inputs drain (replacing the `cap = None` latch).

MEASUREMENT NOTE worth keeping, because it nearly produced a wrong conclusion. `anti_join` converted
first measured ZERO gapped publications, and so did the input frontiers, on every formula tried --
which looked like "gaps never reach relational operators". They do: `A(x0,x1) AND NOT phi(x0,x1)`
has MATCHING attributes and therefore routes to `anti_join_equal_attrs`, the variant that had not
been converted and where the probe was not installed. Converted, it publishes gapped owed sets in
858 activations at w1 and 2072 at w4 on pf_straggler_mid. The lesson is the one this campaign keeps
paying for: a zero from a probe is only evidence once you have shown the probe is on the code path.

Gates: verdicts identical to the pre-conversion binary on ten configurations at w1/w4 across three
fixtures and five formula shapes (once, eventually, until, neg-until, since under the anti-join);
VeriMon 3/3 on three formulas at BOTH worker counts; suite 576/0; flake 12x; replays 37/0.

Remaining in this area: `cross_product` still publishes `settled_floor` (it is on the owed-set
machinery already, so it is a small change), and the streaming payoff of the gapped anti-join is not
yet visible on the current fixtures -- the pre-EOS counts are unchanged, so what has been bought so
far is the correct SHAPE downstream, not yet more throughput.

### cross_product on the gapped publication too: the relational family is complete

`cross_product` already held a `CapabilitySet` and emitted through `emit_cover_from_set`, so only
two things changed. The publication moves from `downgrade_owed(settled_floor(...))` to the
complement of the settled intersection, the same rule as the anti-joins (a cross product is a join
on no shared variables, so `compl_set (Join a b) = compl_set a INTER compl_set b` applies verbatim).
And the emission moves from a SINGLE cover to `emit_cover_partitioned`, which had to change with it:
once the owed set has gaps, a batch spanning `[lowest, highest]` can straddle one, and
`emit_cover_from_set` would then clamp it under the tail -- relabelling the batch and detaching its
time from its contents, which is exactly the defect that broke `prev`.

Measured: 860 gapped publications at w1 and 809 at w4 on pf_straggler_mid, where there were none.
Verdicts identical to the pre-conversion binary on eight configurations at w1/w4 (bare cross
product, and with a past and a future operator on either side), VeriMon 3/3 on three formulas at
BOTH worker counts, suite 576/0, flake 12x, replays 37/0 plus two new relational rows.

STATUS: every operator that holds a capability now publishes a gapped owed set -- the whole finite
future family, both anti-joins, and cross_product -- and join/union never needed one. The remaining
scalar publications are the four INFINITE future variants, which is the standing deliberate
exclusion, and the past family's `owed_hulls`, which is a different (already island-shaped)
construction.

Still not bought: throughput. Pre-EOS release counts are unchanged by both relational commits. The
gapped shape is now correct end to end, but on these fixtures nothing downstream converts it into
earlier output, and that is the next thing to measure rather than assume.

## Why throughput did not move: it does, and the lever is a flag that is off by default

Measured rather than reasoned, and the answer inverts the conclusion recorded with the relational
commits. Pre-EOS release on pf_straggler_mid at one worker:

| formula | total | default | `--settled-set-antijoin` |
|---|---|---|---|
| `A AND NOT (EVENTUALLY [0,3] B)` | 620 | 297 (48%) | **598 (96%)** |
| `A AND NOT (ONCE [0,3] B)` | 605 | 310 | **595** |
| `A AND NOT B` | 795 | 389 | **789** |

So the gapped publication work is the PRODUCER half, and it is complete. The CONSUMER half -- the
anti-join actually releasing its parked alphas against the gapped set instead of a prefix -- sits
behind `--settled-set-antijoin`, which defaults off. Every throughput measurement in this campaign
that reported "unchanged" was taken on the default path, where the anti-join reads
`BetaFrontierInfo::ElapsedUpTo(scalar)` and the gaps it is handed are discarded at the reader. That
is the same class of mistake as the `anti_join` / `anti_join_equal_attrs` probe: a measurement on a
code path that the configuration does not reach.

Two corrections that follow.

FIRST, the flag's help text was stale and is now fixed. It claimed the release is "restricted to
base predicates because only there is the payload covered by the message stamp". The implementation
has not been restricted to base predicates for some time: `subtree_is_covering`
(evaluation_plan_generator.rs:109) is a full recursive walk that returns true for a base predicate
AND for every operator whose children are covering; only a LETPAST binding and an error node are
non-covering. So the flag already applies to `NOT (EVENTUALLY [0,3] B)`, which is exactly why that
row above moves.

SECOND, the soundness case for turning it on by default is now measured, not assumed. Twelve
VeriMon configurations pass 3/3 WITH the flag: six formula shapes (bare negation, once, eventually,
neg-until, since, until under the anti-join) at ONE and FOUR workers, on t11_rand. Combined with the
producer-side work in this session -- both anti-joins and cross_product now emit cover-partitioned
rather than min-stamped, so the "derived stream is stamped at its MINIMUM payload time-point"
hazard that originally forced the restriction is gone from the relational family -- the original
reason for the flag's caution no longer applies in the same form.

NOT DONE, deliberately: flipping the default. That is a user-facing behaviour change to a research
tool, the evidence is twelve configurations on one oracle-checkable fixture, and the straggler
fixtures where the gain is largest are stream-only and therefore not VeriMon-checkable. The
measurement is here; the decision is not mine to take unilaterally.

## The settled-set anti-join release is now STANDARD; the flag is removed

`--settled-set-antijoin` is gone from both binaries, its `OperatorOptions` field, its setter, and
the differential harness. The decision it encoded is deleted. What REMAINS is the soundness gate,
which was never the flag: `get_settled_set_release()` was `settled_set_antijoin && rhs_is_covering`
and is now just `rhs_is_covering`. So a covering negated side releases against the settled set
automatically, and a non-covering one (a LETPAST binding, an error node) falls back to the prefix
automatically -- both without a user choice. `rhs_is_covering` is still computed per operator by
`subtree_is_covering` in the constructor, so the fallback is real, not nominal.

This is the one change in the campaign that moves DEFAULT throughput rather than a flagged path.
pf_straggler_mid, one worker, verdicts released before end of stream, DEFAULT binary:
`A AND NOT (EVENTUALLY [0,3] B)` 297 -> 598 of 620; `A AND NOT (ONCE [0,3] B)` 310 -> 595 of 605;
`A AND NOT B` 389 -> 789 of 795. The gap demonstration (`tools/gap_demo.py`, rewritten -- it can no
longer produce the prefix baseline, so it self-verifies streamed-subset-of-full instead of
prefix-vs-settled) streams 789/795 and 598/620.

Soundness for making it default is measured, not assumed: twelve VeriMon configurations pass at
BOTH worker counts on the DEFAULT path (bare negation, once, eventually, neg-until, since, until
under the anti-join, each w1/w4), and a LETPAST-bound negated side -- the non-covering case that
must fall back -- passes too. Suite 575/0 (one fewer than 576: the two flag-gate unit tests merged
into one covering-gate test), flake 12x, replays 39/0.

The producer-side work earlier in the session is what made this safe to default: both anti-joins
and cross_product now emit cover-partitioned rather than min-stamped, so the "derived stream is
stamped at its MINIMUM payload time-point" hazard that originally justified the flag's caution no
longer exists in the relational family, and the covering gate handles the only remaining
non-coverable case (LETPAST).

## prev: dual-path publication (scalar in-cycle, gapped out-of-cycle). Correct, and the payoff is NIL.

prev now branches on `is_in_let_past` (the only cycle in the monitor is LETPAST, so false == acyclic):

* IN a LETPAST cycle: the EXACT original scalar mechanism, verbatim -- a single held capability
  advanced by `held_advance`, output emitted under the INPUT capability. This is mandatory: the
  CapabilitySet / owed-set machinery diverges the cycle's progress worklist even publishing a
  single OPEN-TAIL capability (measured: LETPAST on a 70-tp trace hangs > 60s with the gapped path,
  runs in 1s with scalar). So the divergence is the MECHANISM, not the island shape -- publishing
  no islands at all still diverges. That refuted my first diagnosis.
* OUT of a cycle: the gapped path every other operator uses -- CapabilitySet, emit_cover_partitioned,
  the complement of the input settled regions shifted up by one (output t is final once input t-1
  is).

Correct: suite 575/0, VeriMon 3/3 at BOTH worker counts on plain prev, prev under an anti-join, and
a nested `ONCE [0,3] (PREVIOUS [0,3] A)`; flake 12x; replays 39/0. LETPAST stays fast.

THE PAYOFF IS ZERO, and the reason is structural, not a defect. prev is a +1 shift, so a straggler
at one time-point blocks exactly ONE output position (the one directly above it), and the scalar
path already handles that by advancing its floor to straggler+1. There is essentially no gap for
prev to propagate. Measured pre-EOS release, scalar vs gapped, identical every time: 818/818 and
855/855 for `PREVIOUS [0,3] A` on the two straggler fixtures, 2659/2659 for the nested ONCE case
(whose 130 held-to-EOS verdicts are blocked by the ONCE, not by prev).

So this closes the operator-coverage question -- prev DOES now propagate gapped progress when
acyclic, the last capability-holder that did not -- while demonstrating that for prev specifically
the gaps are one position wide and buy no throughput. The value is the coverage statement and the
in-cycle scalar preservation (which is what keeps LETPAST tractable), not performance. Kept because
the capability was asked for and is sound; a maintainer who judges the ~50 lines of dual-path
branching not worth a one-position gap can revert to pure scalar without losing correctness.

## Elapse/watermark now RELEASE immediately, without needing a higher point

A completeness signal (`>ELAPSED tp<` or a watermark) settles a time-point, but the release of
the verdicts it unblocks was deferred: interactively, elapsing the highest point produced no output
until a LATER point was completed or the stream ended. Root cause was NOT the gap machinery -- the
source frontier is correct after an elapse (`live_islands` gives `{covering(0,2), open(4)}` for a
lone elapse at 3, and `settled_set_of` correctly returns `{3}`) and the anti-join's release fires on
`settled_set != prev_settled`. The cause was PROPAGATION: the interactive stdin loop did a single
`worker.step()` per line, which advances the frontier one hop, not far enough to reach the consuming
operator and bring its released output back out in the same activation. The next input line (another
step) or EOF (the drain) is what used to flush it -- hence "needs a higher point".

Fix: in `execute_from_stdin`, after an elapse or watermark, step the dataflow to QUIESCENCE instead
of once. Bounded and early-breaking:

```rust
for _ in 0..64 {
    if !worker.step() { break; }
}
```

`while worker.step() {}` is unsafe -- a LETPAST cycle or a self-activating operator keeps returning
`true` and it spins (verified: it hung after a second elapse). The cap makes it impossible to spin;
the early break makes it free once the wave settles. 64 is a responsiveness heuristic, not a
correctness bound -- a formula deeper than 64 operators simply releases at the next event as before,
never wrong, just later.

Changes only WHEN a verdict appears, never WHICH: batch runs end-of-stream identically, VeriMon 3/3
at w1 and w4 on the anti-join / neg-until / aggregation shapes, suite 575/0, flake 12x, replays
39/0. Measured: `A AND NOT B` with `A@3` then `>ELAPSED 3<` now prints `(7,8): Time point(s) 3`
immediately, and a following `>ELAPSED 5<` prints `(9,9): Time point(s) 5`, each on its own
elapse. LETPAST still terminates (0s on the 70-tp trace), i.e. the bound holds.

## The bare (non-temporal) Aggregation converted to gap-aware release

The last aggregation not participating in gapped progress. `z <- CNT x; y (A(x,y))` and friends build
the bare `Aggregation` operator (`src/operators/aggregation/aggregation.rs`), which released against
the SCALAR PREFIX FLOOR: it took the highest delivered notification, clamped to `floor_tp() - 1`, and
released a prefix. So a verdict at a settled time-point sitting above a live gap (predecessors still
pending) was dropped -- permanently, since the floor never advances past the gap, and not even at EOF
(the source still holds the live gap islands there). Demonstrated: `A@3` + `>ELAPSED 3<` with
0-2 pending produced NOTHING; the anti-join and every temporal aggregation release such an island.

TWO fixes tried. The first was a planner rewrite of bare `Aggregation` to `OnceAgg` with interval
`[0,0]`, on the assumption `ONCE [0,0] phi == phi`. REFUTED by VeriMon: `ONCE [0,0]` is a TIMESTAMP
window, not a tp window, so on a trace with ts ties it aggregates over A from every EARLIER tp
sharing the current timestamp -- it over-counts (376 vs the correct 319 on t11_rand, dense). The
bare aggregation is per-TIME-POINT; ONCE[0,0] is per-ts-class. Not equivalent. (This also corrects
an earlier misread: the 319-vs-376 gap was ONCE[0,0] over-counting, NOT the bare operator dropping
57 islands.)

The landed fix is an operator change with no planner or CapabilitySet rewrite. A
`FrontierNotificator` already delivers a notification exactly when the frontier passes a time, so
every delivered `tp` is settled, ISLANDS INCLUDED. The bug was purely the scalar-floor clamp on top.
Replace it with a per-delivered-tp release:

```rust
while let Some((cap, _)) = notificator.next() {
    if let TDataTime::TimePoint(tp) = cap.time().clone() {
        aggreg.retain(|tup, agg| Keep == agg.release_range(tp, tp, tup.clone(), &mut res));
        if !res.is_empty() { output.session(&cap).give_container(&mut send_result); }
    }
}
```

The clamp existed to stop a PREFIX release from sweeping a live intermediate tp (interval-order
incomparability: a notification at 5 can arrive while 3 is live). `release_range(tp, tp)` touches
only the one settled point, never a range, so that hazard is gone at the source and per-tp semantics
are exact.

Gates: `A@3`+elapse-3 now emits `(1,8)@3`; a multi-island trace (data at 1,3,5, elapse 1,3,5, 0/2/4
pending) emits `(1,9)@1 (2,9)@3 (1,8)@5` and nothing at the gaps; VeriMon 4/4 on ALL FOUR delivery
modes for CNT/SUM/MAX/MIN with group-by and empty group-by (the check the planner rewrite failed);
suite 575/0, flake 12x, replays 39/0. Every capability- or notify-holding operator now propagates
gapped progress.

## The sink emits ADVANCEMENTS: `SETTLED: Time point(s) lo-hi`, default in the streaming modes

The monitor now surfaces the progress the formalisation makes explicit. Every capability-holding
operator already publishes its owed set on timely's progress plane; the terminal sink discarded its
input frontier (`_data_frontier`) and the capture path dropped `Event::Progress`. So the advancement
was computed end to end and never emitted -- the one gap between the monitor's output and the
formalisation's `rtrace = (rГ, rsettled)`, which carries the settled set alongside the facts.

`sink_costume_with_progress` (support_operators.rs) is a BINARY sink (verdicts + time via
`binary_sink`), so it holds an `ObservationSequence` dating every time-point (requested; the
time-point-only line format does not consume the ts yet, but the sink now has it). Each activation:
absorb timestamps into obs_seq; print verdicts (unchanged); then compute `settled_set_of(output
frontier)` -- the complement of the root formula's owed set, in time-points -- and print the newly
settled RANGES as `SETTLED: Time point(s) lo-hi`, released like valuations. The diff is against a
cumulative announced-union so nothing is announced twice (monotone), and the `Interval(_, MAX)` that
`settled_set_of` returns for a tail-less frontier is capped at the highest real tp.

DEFAULT in the streaming modes (1/2); mode 0 (capture/batch) is untouched, which is what the unit
tests and the VeriMon differential use, so the output contract they parse is unchanged.
`SETTLED:` has no leading `(`, so every verdict parser (`\((.*?)\): Time point`) ignores it, leaving
verdict-set comparisons unaffected -- confirmed: suite 575/0, flake 12x, replays 39/0.

Demonstrated (`A AND NOT B`, interactive):
```
A, tp=3, ts=3, x0=7, x1=8
>ELAPSED 3<         ->  (7,8): Time point(s) 3   and   SETTLED: Time point(s) 3
A, tp=5 ; >ELAPSED 5<      ->  (9,9): Time point(s) 5   and   SETTLED: Time point(s) 5
>ELAPSED 4<        ->  SETTLED: Time point(s) 4          (the gap fills)
<EOF>              ->  SETTLED: Time point(s) 0-2        (the trailing prefix, as a RANGE)
```
(Recorded with claims that still carried a timestamp, `>ELAPSED tp @ ts<`, which also gave tps 4
and 5 theirs. Since 2026-10-17 a claim carries none and tps 4 and 5 stay without one; rerun with
the claims above, the output is the same line for line: `A AND NOT B` reads no timestamp. Under
the timestamp contract of 2026-10-21 that input is outside it: every time point, 4 and 5
included, gets its timestamp before it is settled.)

Scope, stated honestly: this is the ROOT formula's advancement -- the observable one the output
stream carries -- not the formalisation's per-subformula `S`, which would need a probe per operator
and cannot ride a single output stream. Polarity matches: `settled_set_of` converts the internal
owed (complement) set back to the settled set the formalisation publishes.

## The progress sink is UNARY off the frontier (obs_seq and the time stream removed)

The advancement is the OUTPUT frontier's settled set, and the frontier is pure time-points, so the
sink needs only the frontier `unary_sink` already hands it -- no `obs_seq`, no time stream. An
earlier binary version carried an `ObservationSequence` (requested, for a possible `@ts` line) but
it was NEVER READ (the frontier is already tp-indexed), and it took the time stream only to learn
the highest real tp. Both are gone. `progress_lines` reads the frontier, `settled_set_of` gives the
settled ranges, the newly-settled ones print as `SETTLED: Time point(s) lo-hi`.

The subtlety the frontier forces, and the bug the first cut caused: `settled_set_of` returns
`Interval(_, usize::MAX)` when the frontier drains at end of stream, which must be capped at the
last real tp. The first attempt took the cap from the frontier's open-tail `lo` -- but `open(k)`
means live FROM k, so k is a FUTURE point, not settled, and it announced a spurious `SETTLED: k`
one past the data (observed `SETTLED: 6` after data ending at 5). Corrected: the cap is the max
BOUNDED settled endpoint seen (`Literal(k)` / `Interval(_, b<MAX)`) plus verdict tops, applied ONLY
to the unbounded tail; bounded pieces keep their own top. Sound now -- never a point past the data.

Measured identical to the time-stream version on every elapsed/watermarked input. The one residual
gap is DEGENERATE: a tp that carries data but is never elapsed and yields no verdict settles only at
EOS and the frontier never revealed it, so it is not announced. Sound (never over-claims); it is the
inherent limit of reading off the frontier. Suite 575/0, flake 12x, replays 39/0, 0 new warnings.
