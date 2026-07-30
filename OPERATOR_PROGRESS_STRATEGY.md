# Which operator follows which progress strategy

Built 2026-07-30 against `3d97b0e7` (branch `tp-interval-timestamp`) by reading the code. Every
row is backed by a file:line that was actually read; cells marked **?** were not established and
must not be relied on.

## STATUS: what ships, what is inert, what is only a prototype

**Bottom line: the monitor's BEHAVIOUR today is prefix-only. Everything gap-carrying is either
flag-off-and-inert, or lives in a throwaway binary.** The swap changed the REPRESENTATION so gaps
are expressible, and proved that costs nothing; it did not change what the monitor does.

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

## The payoff, measured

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

1. **Calibrate on real traces first** (hours, not days). Measure how often a straggler actually pins
   the settled prefix on the bundled Nokia / Wikimedia / Linear data. That bounds the expected gain
   before committing to a ~100-site migration. Skip only if the target workload is already known to
   be straggler-heavy.
2. **Covering stamps** (section H), which is the SOUNDNESS prerequisite and changes no behaviour on
   its own. The 3b post-EOS fallback must be solved INSIDE this work, not before it.
3. **Capability sets**, which is where the measured gain actually comes from, since a single held
   capability can publish only one island.

CORRECTION to an earlier note in this file: closing the 3b hole by "not dropping the capability
while results are still derivable" is NOT the small fix it was made to sound like. The EOS branch of
neg_since carries a comment from a previous session recording that exact attempt --
"downgrading on time+lhs alone lets `cap` race past outstanding betas and the emit path then panics
... or unwraps an empty MinimalCapabilityRetainer after `cap = None`" -- which is why the condition
requires ALL THREE frontiers today. The fallback path is live and known-live, not dead code.
