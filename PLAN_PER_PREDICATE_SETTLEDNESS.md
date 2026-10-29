# Plan: settledness as a subset of (predicate x time-point)

Status 2026-07-25. Successor to `TIMEPOINT_COMPLETENESS_DESIGN.md`, which covers the
time-point axis only. Everything below is line-anchored against branch `prefix_free`.

## 0. Verdict

**Reuse, do not restart.** The per-predicate axis is ~60-70% already built. The wire type
is already keyed by predicate name (`ElapseCtl`, prefix_free/mod.rs:48) and its only
consumer already projects out its own key (mod.rs:295-299,
`counts.iter().find(|(n, _)| *n == pred_name)`). `EdgeElapse` is per-input-edge and a base
predicate's edge is already exactly one predicate's data, so a per-predicate elapsed SET
lands in the right place with no structural change. Zero of the nine pf operators mention
`ElapseCtl`. Restarting would discard the nine set-GC'd operators, the bounded-state proof,
the reference oracle and the identity soak to rebuild the same two planes.

**Both planes are needed. An earlier claim in this work that the frontier half is redundant
was wrong.** The reason is capability shape, and it is verified:

- Every pf operator derives its OUTPUT capability from `EdgeElapse::prefix`, i.e. from the
  input FRONTIER, never from the elapse set: `let floor = alpha_edge.prefix.min(...)` at
  mod.rs:1369, 1804, 2212, 2545, 2918, 3317, 3678, 3958, and `anti_join_pf` downgrades
  directly to the input frontier time (mod.rs:873-879).
- A capability downgrade takes a scalar in a totally ordered timestamp. The elapse plane is
  DATA. No control record can move a capability.

So the two planes do different jobs and neither subsumes the other:

| plane | carries | refines |
|---|---|---|
| elapse (control data) | sparse per-predicate sets | DECISIONS inside an operator |
| capability (frontier) | one scalar floor per edge | PROGRESS propagated downstream |

Per-predicate has to happen on both to be end-to-end. That is what makes the user's
"best of both worlds" the correct target rather than a redundancy.

## 1. What binds harder than per-predicate (do these first)

Three findings from this audit reorder the work. Two are cheap and one is a prerequisite
for per-predicate elapse to matter at all.

### 1a. Only 3 of 9 pf operators announce output elapse

Verified by extracting return types: `anti_join_pf`, `once_pf` and `eventually_pf` return a
`Stream<_, Vec<PfMarker>>`. The other six (`neg_until_pf`, `neg_since_pf`, `once_agg_pf`,
`eventually_agg_pf`, `since_agg_pf`, `until_agg_pf`) do not. For anything nested above those
six the consumer's `explicit` set is permanently empty and `EdgeElapse::contains`
(mod.rs:118-120) degenerates to `tp < self.prefix`, i.e. pure frontier. **Until those six
announce, a per-predicate elapse set cannot compose past them.** This is independent of the
per-predicate axis and is probably the highest-value item on the page.

### 1b. `contig_ts` gates 6 of 9 operators, and per-predicate elapse does not move it

`contig_ts` is the contiguous DATED prefix (`while ts_map.contains_key(&contig_ts)` at
mod.rs:2057, 2396, 2760, 3163, 3522, 3809). It appears in the capability floor of four
operators (`beta_edge.prefix.min(min_open).min(contig_ts)`), gates verdict emission
(`let limit = if eos { usize::MAX } else { contig_ts }`) and gates both GC predicates
(`dead_past_tps` mod.rs:432, `dead_future_tps` mod.rs:465). Per-predicate elapse creates no
timestamps, so for the four aggregations and the two plain temporal operators it delivers
zero verdict progress and zero retention benefit. The change that unblocks them is 1c.

### 1c. The grammar conflates dating with completeness

(Settled 2026-10-17 by dropping the timestamp half: a claim is `>ELAPSED tp<` and gives no
timestamp; `>ELAPSED tp @ ts<` stops the run with an error, and timestamps come only from fact
lines. The analysis below describes the grammar before that.)

`>ELAPSED lo[..hi] [@ ts[..ts]]<` (csv_parser.rs:510) says both "these tps are complete" and
"these endpoint tps have these timestamps". Under a per-predicate design the two statements
have different arities: a timestamp belongs to a time-point, completeness belongs to a
(predicate, time-point). That forces the split, and the split is also the right attack on
Findings 19a/19b, which exist precisely because an UNDATED tp is ambiguous:

    >TS 5 @ 7<        dating, per time-point, global
    >ELAPSED A 5<     completeness, per predicate

`check_ts` (main.rs:1148-1192) and the time stream stay global under this split, unchanged.

## 1d. The dating plane should be `ObservationSequence`, not a bare `BTreeMap`

The prefix-free operators each carry `ts_map: BTreeMap<usize, usize>` as their tp -> ts store. The
rest of the codebase does not: `ObservationSequence` (implementing the `TimeSeq` trait,
src/operators/data_structures/observation_sequence.rs) is used by 57 files, including every
classical temporal and merged operator, the temporal state cleaner, the parser and main.rs. The pf
module references it ZERO times. That is an oversight in the pf work, not a decision, and most of
the dating-plane defects found in this branch follow directly from it.

What obs_seq already provides that `ts_map` does not:

- `InfinityIntervals::Interval(tp_lo, tp_hi, ts_lo, ts_hi)` represents a RANGE of time-points whose
  timestamps are known only to lie within a ts range. That is the ts BAND as a first-class value.
- `associated_interval_tp(tp)` returns `Literal(ts)` for a dated tp and `Interval(ts_lo, ts_hi)` for
  an undated one (:1126-1129). There is no "absent from the map" state, so the blocking-unknown
  branch that the pf operators take does not arise.
- `associated_lower_bound_ts` / `associated_upper_bound_ts` / `associated_interval_ts_exact` are
  exactly `lc` / `uc`, answered over a chunked store with a two-level binary search (MAX_CHUNK 256)
  rather than a linear scan.
- `range_query(low, up)`, and `clean_up_tp` / `clean_up_ts` for the GC story.
- It is the structure the Isabelle development was rebuilt on, so using it keeps the runtime
  aligned with the proofs instead of diverging from them.

Trace the branch's dating defects back and they are all the same root cause:

| defect | what `ts_map` lacked | obs_seq equivalent |
|---|---|---|
| Finding 17 (undated tps never enumerated as candidates) | a band for an undated tp | `Interval` variant |
| Finding 19 / 19a / 19b (verdicts at undated tps, hand-rolled bands at EOS only) | band arithmetic | `associated_interval_tp` |
| Finding 21 (one EMPTY tp permanently stalls GC via `contig_ts`) | any answer at all for an undated tp | no absent state exists |
| the 2026-07-25 quadratic (section 7d) | ts-ordered lookup | two-level binary search |

CONSEQUENCE FOR STEP 0. The step-0 options were framed as (A) adopt the band rule live, (B) date
interiors in the grammar, (C) require settled-implies-dated. Option (A) is largely "use the
structure that already implements bands", which makes it markedly cheaper than it looked and
removes the argument that (A) means writing new band machinery. The `verdict_positions` helper,
`ts_first`, and the hand-rolled band tests in the neg operators become adapters over obs_seq or
disappear.

CORRECTION (2026-07-29, verified): obs_seq is the right VOCABULARY but NOT a free foundation. Its
cleanup contract presupposes exactly the prefix progress this branch abolishes. Four limitations,
all read in code:

- `associated_lower_bound_ts` / `associated_upper_bound_ts` (observation_sequence.rs:1192, :1256)
  query a `GlobalView` of the SURVIVING chunks and never consult `cleaned_below` / `cleaned_up`.
  After `clean_up_tp(k)` a lower-bound query for a ts below the cut returns the first surviving tp,
  i.e. TOO HIGH. That is verbatim the hazard the pf neg operators cite as their reason for never
  pruning ts_map (mod.rs:1521-1527). The classical path is safe only because `safe_cut_off`
  guarantees no live query reaches below the cut, and that guarantee is derived from a SCALAR
  frontier.
- `clean_up_tp` is prefix-only (`chunks.drain(..ci)`, :1392) with no middle-removal API, while the
  pf operators already remove interior tps (`ts_map.remove(&j)` at mod.rs:2308, :3018, :3776),
  which is non-prefix precisely when a straggler is present.
- `insert` silently DROPS a tp below `cleaned_below` (:1025). Under prefix-free a tp can arrive
  arbitrarily late by design, so its timestamp is lost with no signal.
- Every read method takes `&mut self` although none mutate, which conflicts with pf-shaped code
  that holds a reference while reading again inside a closure.

So the sequence is: adopt obs_seq's VOCABULARY (bands as first-class, `InfinityIntervals`), and
design the cleanup extension BEFORE the first operator is written. Note the pleasing symmetry: the
three things that are genuinely new in `ElapsedSet` are `floor()` (the mex, as capability target),
`remove_range` (arbitrary-position reclamation) and the both-halves split query -- and
`remove_range` is exactly the capability obs_seq lacks. The right shape is those three as methods
on the existing interval ADT, not a fifth interval structure. The tree already carries FOUR
(`Intervals`, `TransmissionRange`, `InfinityIntervals`, `AntiIntervals`) plus pf's bare tuples.

SIZE. `ts_map` is read at roughly 46 sites
## 2. Phase 0: hygiene and verified defects

**0a. Duplicate-marker wedge. DONE 2026-07-25.** `EdgeElapse::on_marker` incremented `heard`
unconditionally while `poll` tested `*heard == self.producers` exactly, so a second marker for
an UNCONFIRMED tp drove `heard` past `producers` and left that tp permanently unconfirmable on
the explicit plane. Reachable today: two identical `>ELAPSED 5<` lines in ONE batch
(`--latency-marker`, delimiter `#`) both take `pf_pred_stream`'s `expected == 0` branch, and
the consumer calls `on_marker` twice before `poll()`. Confirmed by running it: two
`heard 2 > producers 1` events. It self-heals today only because the same markers advance the
global floor past the tp so `contains` falls back to `tp < prefix`; **per-predicate elapse with
a stalled global min deletes that fallback and it becomes silent incompleteness.**
Fixed three ways: `on_marker` ignores tps the edge already knows are elapsed, `poll` uses `>=`
so an unattributable over-count delays rather than stalls, and the source suppresses the
control give when the range is already fully elapsed (`SourceGuard::already_elapsed`, all
three source loops). Locked by `edge_elapse_probe` (2 unit tests). Suite 529/0.

**0b. The invariant asserts the design doc lists as day-one items do not exist.** There is not
a single `assert`/`debug_assert` in prefix_free/mod.rs, nothing compares `EdgeElapse::prefix`
against a frontier, and "announced elapse implies emitted" is unchecked. Given three of the
four defects fixed on 2026-07-25 were in this layer, this is the cheapest risk reduction
available. Add: `floor(E) <= frontier min` at each `advance_prefix` site, and an
announced-implies-emitted check in the three announcing operators.

**0c. `FloorTp` / `ElapsedTp` newtypes (design doc risk 1) were never created.** The floor and
the elapse set are both bare `usize`, which is exactly the domain confusion that produced the
earlier tp/ts bug class.

## 3. Phase 1: make the elapse plane compose (prerequisite)

Give the six non-announcing operators an output marker stream, using the existing
`AnnounceCfg` pattern from `anti_join_pf`/`once_pf`. Per operator the combinator is already
known and stated in the design doc's table; the work is emission plumbing plus a per-target
count, roughly 40 lines each.

Gate per operator: the `prefix-free-slice` identity check extended with a nested shape that
puts the operator UNDER an anti-join, plus `pf_identity_soak.py` and
`prefix-free-bounded-state`.

## 4. Phase 2: split dating from completeness

1. `ParserReturn::Elapsed` gains `pred: Option<String>` (None preserves today's
   all-predicates marker); add a `Ts { tp, ts }` variant. Ripples: the `Segment` conversion
   at csv_parser.rs:77-85 and the test helper at csv_parser.rs:1280. The parser is
   EOF-anchored and shape-validated (lines 532, 545-547, 560-562), so every rejection path
   needs re-checking.
2. Feed `>TS<` into the existing time stream, which already carries `(tp, ts)`.
3. Re-examine Findings 19a/19b with dating decoupled: an undated tp becomes a tp for which no
   `>TS<` has arrived, which is now an explicit input-side fact rather than an inference.

Gate: `pf_reference_oracle.py` plus the 19a/19b repros in `data/OpenBugs/README.md`.

## 5. Phase 3: per-predicate elapse on the control plane

The cheap half of the target. Eight edit sites, three of which are silently unsound if
botched, all local and all testable.

1. **Grammar**: optional predicate name in `parse_elapsed_extended` (csv_parser.rs:510-567).
2. **`ElapseCtl` gains an addressee.** MANDATORY companion edit: `pf_pred_stream`'s control
   handler currently does `.unwrap_or_default()` (mod.rs:299), which conflates "not addressed
   by this record" with "zero facts in this range". Today that conflation is correct because
   the elapse event is global. Under per-predicate elapse an UNADDRESSED annotator would take
   the `expected == 0` branch (mod.rs:313-318) and falsely announce its own predicate elapsed
   over the whole range. Needs an early `continue` when unaddressed.
3. **`SourceGuard::elapsed`** (main.rs:986) becomes per-predicate. `floor()` (main.rs:1066)
   becomes `floor(pred)` plus `floor_global() = min over predicates`, which is the
   capability-downgrade target.
4. **`admit_elapsed(pred, lo, hi, ts)`** must return the new GLOBAL floor, not the addressed
   predicate's. Returning the per-predicate floor would downgrade capabilities past a
   predicate that is still open. Most delicate single edit.
5. **`admit_fact(name, tp)`**: today it drops a fact when the single global `elapsed` contains
   `tp` (main.rs:1214-1215). Left global, per-predicate elapse of P at tp would silently drop
   a legitimate Q fact at the same tp, a completeness bug. The two existing warning branches
   (main.rs:1219-1228) already distinguish the contract guard from the `delayed()` panic guard.
6. **`prune_open_below_floor`** (main.rs:1128-1142) prunes against `floor_global()`, not any
   single predicate's, for both `open_ts` and `fact_counts`.
7. `check_ts` and the time stream stay global. `count_fact` / `fact_counts` are already keyed
   by (tp, predicate) and need no change.
8. `EdgeElapse.explicit` already IS the per-predicate set. No structural change, no operator
   signature changes.

**Soundness argument, one line:** `floor_global <= floor_P` for every P, so every admitted
fact satisfies `tp >= floor_global` and its `cap.delayed(&TimePoint(tp))` (main.rs:459, 643,
909) is legal. No site takes a max.

**Honest cost:** `floor_global` is `<=` today's single floor for the same trace, with equality
only when every ELAPSED names every predicate. So this is a TRADE, not a free win: every
frontier consumer sees a floor that is at most today's, including the 14 `advance_prefix`
sites, the 9 capability downgrades, the prune sweeps, and the classical `as_option()` sites.
The set plane has to pay that back, which is why Phase 1 comes first.

**Payoff, stated precisely:** decision latency at operators that read base-predicate edges
directly (the anti-join's rhs release, the neg operators' absence gate, the aggregations'
window-final test), bounded by the per-predicate skew. Nothing downstream, because downstream
progress rides capabilities.

## 6. Phase 4: per-predicate progress propagation (decide, do not default)

Two mutually exclusive routes. Do not start either before Phases 0-3.

**4a. Per-predicate capabilities.** N raw fact inputs with independently downgraded
capabilities. Requirements, all verified as real: the fact drop test must be split in exact
lockstep with the capabilities, or an out-of-order fact below its predicate's cap passes the
global drop test and aborts the worker in `Capability::delayed` (the repo already documents a
near-miss at past_operators.rs:505-517). `pf_pred_stream` builds both outputs with bare
`builder.new_output()` (mod.rs:220-224), so its data-output frontier is
`min(raw_P, ctl)` and the control capability at the global floor pins it regardless; this
needs `new_output_connection`, without which N per-predicate inputs buy literally nothing.
Plus EOS/Top across N inputs, and O(N) per activation at consumers. Measured progress cost:
about 0.66 us per edge frontier advance, so 5 predicates is 3.3x and 50 predicates is 40x when
stepping per time-point, falling to about 3.6x with 128-time-point batching.
Buys: per-predicate FLOORS on capabilities, propagating along anti-join chains and nowhere
else, since `once_pf`/`eventually_pf` take the global time stream as input 0.

**4b. Interval-order timestamp.** Timestamps are closed tp intervals ordered by reverse
containment, `Rng(a,b) <= Rng(c,d)` iff `a<=c && d<=b`. `Rng(t,t)` is an exact hold, `Rng(f,TOP)` a
floor, `Rng(lo,hi)` a whole island in one element, `Rng(0,TOP)` the unique minimum. The
time-points become pairwise-incomparable MAXIMAL elements, and a down-set's restriction to an
antichain of maximal elements is unconstrained, which is why downward-closure stops forcing a
prefix. Under this route the capability carries the SET, so the control plane DISAPPEARS instead
of being doubled.

DEMONSTRATED (probe at scratchpad/frontierprobe): with the SOURCE holding one capability per
island, timely reported the frontier `["[2,4]","[9]","[15,TOP]"]` two operator hops downstream
past an exchange, i.e. settled `{0,1,5..8,10..14}` with real gaps. Sparse EMISSION rights also
work: holding `Rng(3,3)` permits emitting at tp 3 only, `Rng(6,TOP)` permits tp >= 6, and a
`CapabilitySet {[3,3],[6,TOP]}` permits `{3,6,7,8,9}`, a genuine gap at 4 and 5.

DEMONSTRATED, the load-bearing half included: an OPERATOR (not the source) holding a
`CapabilitySet` of islands produces a gapped OUTPUT frontier that a downstream operator reads.
Probe `scratchpad/frontierprobe/src/bin/gapproto.rs`, 2 workers, operator 1 mints
`{[2,4],[9,9],[15,TOP]}` from its initial minimum and releases the minimum; the observer two hops
down reports:

    frontier ["[2,4]", "[9,9]", "[15,TOP]"]   settled [0,1,5,6,7,8,10,11,12,13,14]

So all three mechanisms hold: sparse frontier from the source, sparse frontier from an operator,
and sparse EMISSION rights (`CapabilitySet {[3,3],[6,TOP]}` permits `{3,6,7,8,9}`). The route is
mechanically viable; what remains is migration cost, not feasibility.

ONE CONSTRAINT WORTH MORE THAN THE DEMOS: **an operator's output frontier is bounded by the
implications of its INPUT frontier as well as by its held capabilities, and `Rng(0,TOP)` sits
BELOW every island in this order, so any non-gapped input pins a gapped output flat.** Found by
accident when a retained source capability made the observer report `["[0,TOP]"]` regardless of
what operator 1 held. Consequence: sparsity has to be preserved along the WHOLE path. One
prefix-shaped edge anywhere upstream collapses every gap below it, which is the same
"least-sparse-input wins" property the elapse plane has today.

BLOCKERS, all verified in timely 0.29 source, none of them a design boundary:
1. **Every operator must hold a CapabilitySet, one element per owed island.** A single
   `Capability` names ONE interval, and downgrading it NARROWS that interval, thereby announcing
   retirement of everything outside it. That failure is SILENT (lost verdicts), not a panic.
   Today `grep -c CapabilitySet src` is 0 and 22 operators hold a single `Option<Capability>`;
   `minimal_capability_retainer.rs` is single-valued and compares with `Ord`, which returns a
   non-lower-bound for incomparable times.
2. **`Notificator` is unusable as-is.** It sorts pending times by `Ord`
   (notificator.rs:311, `sort_unstable_by(|x,y| x.0.time().cmp(y.0.time()))`), which is a linear
   EXTENSION of the partial order, and operators then downgrade ONE capability along that
   sequence. `Capability::downgrade` panics when the target is not `less_equal` the current
   (capability.rs:131). Two notified times are incomparable exactly when they lie in different
   islands, which is the state this design exists to create.
3. **The scalar-frontier reads fail SILENTLY in release.** `TotalOrder` is an unchecked empty
   marker (order.rs:32) and `as_option`'s guard is `debug_assert!(self.len() <= 1)`
   (frontier.rs:316), compiled out in release. A careless port returns an arbitrary island as
   "the frontier" and then does arithmetic on it, e.g. `beta_frontier_to_info`'s
   `ElapsedUpTo(*tp - 1)`. Do NOT impl `TotalOrder` for the interval type: leaving it off turns
   these into compile errors instead.

IMPACT CENSUS (2026-07-25, verified where noted). How the gapped frontier lands on the tree:

- STRUCTURE: the ~128 scalar-frontier reads funnel through FIVE shared helpers
  (beta_frontier_to_info, new_frontier, RelationalStateCleaner::highest_tp_to_clean_up,
  get_new_highest_special, FrontieredNotificatorWithState::highest_tp), so rewriting five
  functions covers ~40 sites and the rest are compile-gated: VERIFIED both `as_option` impls sit
  inside `impl<T: TotalOrder>` blocks (frontier.rs:308, :770), so omitting TotalOrder makes every
  scalar read a compile error. The bins and the constructor read no frontiers at all.
- WHAT REPLACES MIN: point release = covers(tp); range release = no live interval intersects;
  cross-input merge = intersection of settled sets = union of live antichains (timely has no
  cross-port union helper; ElapsedSet complement algebra supplies it); GC horizons keep MIN as
  floor extraction; EOS = empty frontier (34-37 sites, one of the two failure classes the
  compile net does NOT catch).
- SURVIVING COMPILE HOLES, both verified: (a) `Ord` comparisons keep compiling for incomparable
  times; MinimalCapabilityRetainer::register_capability uses `.ge()` and DROPS the losing
  capability (minimal_capability_retainer.rs:15-25), a silently lost emission right; sweep every
  PartialOrd/Ord use on timestamps by hand. (b) `== top_chain` equality checks.
- ERRATUM TRAP: `as_option` returns `.last()`, which under the (lo asc, hi desc) Ord is the
  MAXIMAL lo, not the floor. Any transition adapter that "preserves as_option semantics" is
  maximally unsound, not conservative. The floor is min over interval los.

THREE RISKS THE DEMOS DO NOT COVER (adversary pass, the first two need design answers):

1. NOTHING BOUNDS ISLAND COUNT, and timely's progress plane is super-linear in it: every
   island retirement lands ON the frontier, forcing a MutableAntichain::rebuild that walks all
   outstanding times against the whole frontier, per port, per worker. On a straggler-rain trace
   (tps elapsing individually out of order) the source's elapsed-complement holds O(n) islands
   and a monitor that is linear today goes effectively cubic in the progress plane. The earlier
   query-cost table (3.1x @64 .. 503x @131k) measured QUERIES only; rebuild cost is additional.
   MITIGATION MUST BE DESIGNED IN: an island-count cap with hull-coalescing degradation to floor
   fidelity (coalescing adjacent live intervals loses precision but never soundness).
2. SETTLED-BUT-UNDATED BECOMES THE NORMAL STATE. (Superseded 2026-10-21 by the timestamp
   contract: every time point gets its timestamp before it is settled, so a settled time point
   has its timestamp; only a live one can lack it.) Verified: the source feeds ts only for a
   fact's own tp and for an ELAPSED range's two ENDPOINTS (since 2026-10-17 only for a fact's
   own tp: a claim gives no timestamp); interior tps of every elapsed range
   are settled undated by construction. The neg ops pin on an unknown witness ts
   (min_open = 0, mod.rs); under the port that pin becomes a held island reaching tp 0, held
   until the ts arrives, and for interior tps it never does: one undated witness pins the whole
   downstream forever. The alternative (resolve at undated tps) is exactly open Findings
   19a/19b. DECISION REQUIRED BEFORE CODE: adopt the determined-under-every-admissible-completion
   rule (ts bands) as the live semantics, or extend the grammar so ranges carry interior dating.
   This elevates the TS/ELAPSED grammar split from "payoff prerequisite for 6/9 ops" to
   "correctness prerequisite for the port's core operators".
3. THE NOTIFICATOR-FREE PATTERN MUST BE DELTA-DRIVEN. The pf template re-runs full sweeps per
   activation; with O(n) island-retirement activations that is quadratic, the same class as the
   three scans removed in section 7d of the design doc. Sweeps must be gated on which islands
   changed, not re-run over all pending state.

CONTESTED, SETTLE BY PROBE (~20 lines): the Prev/Next summary. One analysis says
Rng(a+1,b+1) violates the summary law and only a floor-shift summary Rng(a+1,b) is lawful, with
all emission through a retained shifted CapabilitySet; the trait doc (timestamp.rs:23-42) instead
permits non-advancing summaries in acyclic paths and requires only the two monotonicity laws,
which Rng(a+1,b+1) satisfies. Declare the summary on a connection, delay a point capability by
+1, run. Do not assert either way until then.

PORTING SURFACE vs DELETED: port the 9 pf bodies behind a thin adapter (their decision logic is
already set-based and they already materialize their owed islands: parked, min_open, emitted);
DELETE the shadow transport (PfMarker, ElapseCtl, pf_pred_stream's marker half, route_markers,
count-matching, announce machinery, control_cap plumbing) and the classical duplicates. Defer
the merged operators: island-wise safe_cut_off (the ts-window image of a settled set under
partially unknown dating) is the only genuinely new algebra in the port.

PROTOTYPE SPEC (pure time-point completeness, no per-predicate axis, one operator chain):
 (a) anti-join over two base predicates only, its own binary, `Rng` timestamp, no `Notificator`,
     no `TotalOrder` impl;
 (b) source holds one `ActivateCapability` per pending island (already shown to work);
 (c) the operator holds a `CapabilitySet` and must produce a gapped output frontier that a
     downstream observer reads: this is the go/no-go gate;
 (d) settledness query is `frontier().iter().any(|iv| iv.covers(tp))`, replacing
     `EdgeElapse::contains`;
 (e) differential against the classical operator on `pf_straggler.csv`, then on a trace with
     several islands;
 (f) measure island count on the real traces to see whether the Vec-backed antichain cost
     (3.1x at 64 islands, 503x at 131072) is anywhere near binding.
If (c) fails, the route degenerates to "gaps in, prefix out", which is exactly the current
shadow-plane contract and not worth a migration.


## 7. Claims in this plan that are NOT verified

Listed so they are checked before being acted on, not inherited as fact.

- **`pf_pred_stream::tp_state` leak.** `TpState` holds a `HashSet<Valuation>` (mod.rs:201-203)
  removed on count-match or by the raw-frontier sweep (mod.rs:336-343). The claim is that a
  never-addressed predicate never count-matches, leaving only the global frontier as a bound,
  which per-predicate elapse stalls. Cheap check: a `TIMELYMON_PF_STATS` counter for
  `tp_state.len()` on the straggler traces.
- **`anti_join_pf` announce-plane quadratic.** The claim is that with a straggling lhs,
  `min_prefix` freezes, `announced_below` freezes, `rhs_edge.explicit` grows into one island of
  length O(T), and the candidate enumeration (mod.rs:778-817) scans O(T) per activation.
  Cheap check: instrument the candidate count against trace length, same harness as
  `prefix-free-bounded-state`.
- **SETTLED, and it was a real bug: see Finding 20 in `data/OpenBugs/README.md`.** The soak
  flake was not environmental. `neg_since_pf` intermittently emits a SPURIOUS extra verdict at
  w>1: 3 of 60 runs at w4, 3 of 60 at w6 (two different spurious tuples), never at w1, always
  additive. Repro preserved at `data/OpenBugs/neg_since_pf_w4_spurious.{csv,txt}`. The
  unpropagated-panic hypothesis is refuted (the abort hook covers every `timely:work*` thread),
  and the instrument that caught it was SELF-DETERMINISM (`SOAK_DETERMINISM=k`, comparing a
  configuration to itself, which needs no oracle) plus self-describing diff artifacts recording
  the subset relation. Bearing on this plan: it is the same family as Finding 18, absence
  certified over alpha state that was not fully there, and Phase 3 makes that family MORE
  dangerous, because per-predicate elapse removes the global-floor fallback that currently masks
  several of these. Finding 20 should be fixed before Phase 3, not after.
