# Time-Point Completeness: replacing the prefix frontier with an elapsed set

Design study, 2026-07-23. Grounded in a full audit of every frontier-consumption
site (219 sites across 7 subsystems, line-anchored below) plus adversarial checks
of the three architectural claims (C1 timely-nativeness, C2 emission safety,
C3 window contiguity). Companion to the Isabelle side: RefinedProgress.thy
(settled SET progress), AdequacyRefined.thy (`rstate_adequate`), and
EndToEndRefined.thy (`monitor_correct_r`).

## 0. Verdict

**Possible, and the formalisation is the spec for it.** The architecture that
works is NOT changing timely's timestamp order; it is:

- an **elapse plane**: the set of completed time-points travels as broadcast
  control DATA (punctuations), and every operator computes its own
  **output-elapsed set** from its inputs' elapsed sets using exactly the
  settled-set combinators proven in AdequacyRefined;
- a **floor plane**: the timely frontier degrades to the conservative
  prefix floor of the elapsed set, and keeps serving what it is good at:
  capability legality, GC bounds, EOS detection.

Decisions and emissions go per-time-point; GC stays prefix (initially). A
watermark-only stream behaves bit-for-bit as today (the watermark is the
prefix-closed special case of the elapsed set, exactly as in
RefinedProgress.thy), which gives an incremental, operator-by-operator
migration path with the guiding example (AntiJoin) first.

## 1. Correspondence with the formalisation

| Isabelle notion | Runtime artifact |
|---|---|
| settled set `SS` (RefinedProgress) | per-operator `elapsed_out: IntervalSet<usize>` |
| watermark = prefix-closed special case | `>WATERMARK t<` = `ELAPSED 0..=t` |
| compositional settled combinators (16 constructors) | per-operator elapse-out rules (section 4) |
| `rstate_adequate`: announced = semantic settled sets | the elapse-out rules below are the maximal correct announcements |
| `monitor_correct_r` | soundness/completeness transfers to any monitor announcing these sets |
| presence /= settledness | an elapse marker is the ONLY finality evidence; data arrival never implies completeness |
| closure in time-point, not valuation | elapse markers are tp-level; valuation-space closure (Exists pre-image) stays inside operators |

One deliberate coarsening: the formalisation's maximal progress notion is
per-(valuation, tp) PAIR sets. The runtime protocol here is its tp-level
projection: strictly finer than the prefix, coarser than pair-level. Pair-level
(per-key elapse) is a possible later refinement for keyed operators (the
merged_anti_join per-key gap certificates and the neg-operator `min_tp`
agendas already compute per-key finality internally); its transport cost is
much higher, so tp-level is the right first target.

## 2. Why the timely frontier cannot carry the set (claim C1, decisive)

Timely 0.29 (Cargo.toml:18) mints exactly ONE capability per unordered input,
at `T::minimum()` (timely unordered_input.rs:85); user code cannot forge
capabilities (capability.rs:78), and `delayed` requires
`self.time.less_equal(new_time)` (capability.rs:96-124). A frontier is
definitionally downward-closed in the timestamp order, so with the totally
ordered `TDataTime` (types.rs:283 `TotalOrder`) it can never say "5 done, 3
pending".

Switching `TDataTime` to a discrete order (distinct tps incomparable) fails
structurally: `Timestamp::minimum()` forces a bottom element below every tp,
the unbounded out-of-order source must RETAIN that bottom capability forever
(it cannot know the set of future tps), and a retained bottom makes the
consolidated frontier `{Bottom}`, so `frontier.less_equal(tp)` holds for every
tp and NOTHING is ever complete downstream until EOS. A
`Product<generation, discrete-tp>` encoding evades this (drop `cap(x)` on
elapse, certify one generation tick later) but was rejected on cost, not
possibility: the frontier grows to one element per pending tp (every
`less_equal` check O(|pending|) at every edge), every tp birth/retirement
becomes progress-protocol broadcast traffic, and it invalidates the repo-wide
total-order reliance: ~90 `frontier().as_option()` sites (legal only under
`TotalOrder`, timely frontier.rs:769), the four min-reduce helpers, the
`BinaryHeap`-ordered notificators, `MinimalCapabilityRetainer`, the additive
`PathSummary` (+1 summary for `a>0` Since, past_operators_template.rs:115),
and every `as_option()==None => input closed` branch, which would become
silently unsound. Conclusion: elapse rides as data; the frontier is the floor.

## 3. The input protocol (claims C3 + source audit)

### 3.1 Grammar and semantics

Add `>ELAPSED x<` and `>ELAPSED a..b<` log lines (parser: `ParserReturn::Elapsed`,
`Segment::ElapsedTp/ElapsedRange`, next to csv_parser.rs:464's watermark rule).
Semantics of `ELAPSED x`:

1. `D_x` is final: no fact for tp x will ever arrive (SourceGuard drops + warns,
   like today's below-watermark facts, main.rs:939).
2. The marker carries no timestamp (decided 2026-10-17; the earlier spelling
   `>ELAPSED x @ ts<` stops the run with an error). `tau_x` comes from a line
   of x: a fact line that carries `ts=`, or a timestamp line `tp=x, ts=y`,
   which names a data-empty tp. The timestamp contract (2026-10-21): every
   time point gets its timestamp before a marker, a WATERMARK or the end of
   the input settles it, data-empty ones included; its facts may come first
   without `ts=`. So a settled time point has its timestamp. Settledness of i
   finalizes D_i; while i is live and tau_i unknown, tau_i stays bounded by
   the timestamps of its neighbours (monotonicity). Facts after the marker
   are late and dropped. The source counts a time point settled without a
   timestamp, input outside the contract, and warns at the end of the input;
   it does not refuse it.
3. A range marker `ELAPSED a..b` would finalize every index in [a,b] (empty
   relations). It gives no timestamps either: under the contract each time
   point of the range has its timestamp from a line before the marker
   (§3.2). The monitor reads only the one-index form `>ELAPSED x<`.

### 3.2 The gap problem (C3, the one real protocol blocker)

tp indices are NOT required to be consecutive today (no adjacency check in the
source layer; verify.rs:465-527 gap-fills only for MonPoly alignment). An
unseen tp is treated as permanently PENDING, never nonexistent: obs_seq
materializes an unresolved `Interval` segment (observation_sequence.rs:1051),
`clean_up_ts` stalls at the first gap (:1414-1439), `safe_cut_off` returns None
on unresolved ts (future_shared_functionalities.rs:124). Today's watermark
implicitly closes gaps for CAPABILITY purposes but never resolves their ts, so
sparse logs already under-progress (the fuzzers densify traces for exactly this
reason). The elapse protocol must therefore cover EVERY index inside any window
it wants to close, including data-empty ones. Settling an index does not give
it a timestamp; under the timestamp contract a line gives a gap tp its
timestamp before it settles (a timestamp line, when it has no facts). Until
then it is live and bounded by its neighbours' timestamps (rule 2): it lies
inside the windows that can reach it and never closes one; a window closes on
a timestamp beyond it.

### 3.3 SourceGuard and capabilities

- SourceGuard: scalar `watermark` becomes an elapsed `IntervalSet` with a
  derived floor (largest downward-closed prefix, the "mex"); `admit_fact`
  becomes `tp in elapsed => drop`; `check_ts` is already out-of-order-aware and
  carries over; `committed_max_ts` (sound only for a downward-closed region)
  becomes per-island (min_ts, max_ts) summaries (main.rs:829-995).
- Source capabilities: `cap.downgrade(&TimePoint(floor))` whenever the FLOOR
  advances (main.rs:449/590/725 unchanged in kind). Sparse elapse above the
  floor does NOT downgrade; it is forwarded as control data. Facts for open tps
  keep flowing via `cap.delayed(&TimePoint(tp))` exactly as today.

## 4. Per-operator settledness rules (the combinator table)

`E_in(ch)` is the elapsed set of input channel ch; `E_out` is what the operator
announces downstream. These are the runtime images of the proven combinators.

| Operator | decide tp x when | E_out |
|---|---|---|
| Pred / source | x elapsed at source | E_in |
| Filter / Project / ExtendEq / ExtendVal / Equality | pointwise | E_in |
| Exists (dedup) | pointwise in tp (pre-image closure is valuation-space, inside the op) | E_in |
| Join / Union | x in E(lhs) and x in E(rhs) (emission itself streams freely, today already frontier-free) | E(lhs) intersect E(rhs) |
| **AntiJoin** | alpha tuple at x releasable iff **x in E(rhs)** (absence certain at x alone); full verdict set at x needs x in E(lhs) too | E(lhs) intersect E(rhs) |
| Since[a,b] at x | x in E(time) and window(x) = {y : ts(y) in [ts(x)-b, ts(x)-a]} plus continuity range contained in E(alpha); positive verdicts stream eagerly (already frontier-free), only SETTLEDNESS needs the window | { x : window(x) subset E(alpha), x in E(time), endpoints resolved } |
| Once | unary Since: same with no alpha continuity | window containment |
| Until / Eventually [a,b] at x | future window {y : ts(y) in [ts(x)+a, ts(x)+b]} contained in E(rhs)/E(data), PLUS window closure: some resolved ts > ts(x)+b (an elapse gives no timestamp, and the window's last index elapsing does not close it: closure needs a timestamp beyond the window) | window containment |
| NegSince / NegUntil | same windows as the positive twins (the Isabelle settled sets reuse since/until_settled verbatim); absence at x needs alpha-side window containment where today the raw lhs frontier gates compute_sats (past_operators.rs:3108, future_operators.rs:2505) | window containment |
| Prev / Next | {x-1} / {x+1} elapsed + ts resolved | shift of E_in |
| Aggregations | window containment per group; release gate becomes per-x membership instead of `min(frontiers)-1` (NotificatorWithMemory::highest_tp) | window containment |
| LetPast | KEEP PREFIX inside the feedback loop initially (0-summary loop, dataflow_constructor.rs:251; set progress through feedback is open theory + Bug-12-adjacent engineering) | floor only |

Window contiguity (C3): every ts-window maps to a CONTIGUOUS tp interval with
resolved-Literal endpoints by construction (observation_sequence.rs:1142-1191,
future_shared_functionalities.rs:19-60), and rests on ts monotone in tp
(SourceGuard checks, warn-only, main.rs:818-828; under set progress this check
should harden). So "window containment" is an interval-containment query
against an IntervalSet: cheap.

## 5. Emission and capabilities (claim C2)

Emission above the retained floor is ALREADY the routine pattern: every
emission site does `session(&cap.delayed(&TimePoint(lowest_tp)))` with
lowest_tp generally above the floor, and payload TransmissionRanges reach far
above the session time (past_operators.rs:494-518; ~20 verified sites). The
fixed capability-bug class (Bug 2/6/8: forward-only clamps, parked-floor clamp,
lowest_pending clamp) is exclusively about DOWNGRADING past owed verdicts,
never about emitting above the floor. Two load-bearing rules carry over:

1. **Floor maintenance stays sacred**: the retained capability tracks
   `min(non-output-elapsed tps)` and is downgraded exactly when output-elapse
   crosses it, never past an owed verdict. All existing forward-only clamps
   keep their shape; the bound COMPUTATION changes from frontier-derived to
   elapsed-floor-derived.
2. **Min-payload session convention**: intermediate consumers' GC relies on a
   message's timely time under-approximating every payload tp
   (relational_operators.rs:887-892). Out-of-prefix emission at sparse x must
   open its session at `delayed(x)` (or below); do not batch a sparse verdict
   under a higher-stamped session bound for a non-sink consumer. (The existing
   `lowest_tp.max(floor)` LetPast exemption leans on terminal emission into the
   time-blind sink and does NOT generalize.)

## 6. Transport and multi-worker

- **Carrier**: a control payload alongside data. Options, in order of
  preference: (a) revive the dead in-band enum `TimeFlowValues{Timestamp, EOS}`
  (types.rs:381, zero references, leftover of exactly this design) as
  punctuation variants in the streams' payload type; (b) extend the broadcast
  time_stream's payload (dataflow_constructor.rs:143) with elapse records,
  noting it is fed at FIRST-FACT time today, not completion time, and that
  purely relational operators take NO time input (relational_operators.rs:102
  onward), so they would need the ternary-template mold
  (past/future_*_frontier templates exist) or option (a).
- **Multi-worker counting**: data is exchanged by KEY, never by time
  (support_operators.rs:97/160/184), so a tp's tuples are sharded across
  workers. An operator instance announces "shard w of tp x output-elapsed" as a
  broadcast token; a consumer counts W tokens for x before adding x to
  E_in. This is the punctuation-counting protocol; it duplicates a slice of
  what timely's progress plane does, which is the known and accepted price of
  carrying a non-prefix progress signal as data (C1).
- **Consistency invariant**: `floor(E) <= timely frontier min` always; the
  timely frontier is exactly the prefix-closure announcement and may lag the
  sparse set arbitrarily. `effective_elapsed = prefix(frontier) union
  explicit_set` makes watermark-only inputs behave identically to today, which
  is the compatibility and migration story.

## 7a. Set-based GC: DONE for the pf temporal operators (2026-07-24)

All six fused pf temporal operators (once/eventually, and the once/eventually/
since/until aggregations) now prune DEMAND-DRIVEN instead of at the floor:
tp `j`'s state dies once its band is closed and every verdict position that
could read `j` has been emitted (`emitted` is an `ElapsedSet`, so the test is
one `contains_range`). The capability floor stays prefix-shaped, because it
must never pass a still-owed verdict; only collection went set-based.

**Past/future asymmetry (load-bearing):** a PAST operator may also prune
`ts_map`, since any tp inside an un-emitted verdict's window is itself a
reader of that tp and therefore not dead. A FUTURE operator must NOT: its
release needs a *closing* tp above the window, and that tp is not a reader of
the data below it, so pruning the index could strand a pending verdict
forever. Future ops prune data only and keep the two-word-per-tp index.
`emitted` is never pruned (islands, so O(islands); pruning could only make the
predicate conservatively false).

Measured with `TIMELYMON_PF_STATS=1` on pinned-straggler traces: retained
per-tp data is O(window) and flat as the trace grows 300 -> 2000 timepoints
(once_pf 7->8, once_agg_pf 8->10, eventually_pf 5->6). Previously it was
O(everything above the floor). A straggler now pins neither verdicts nor
memory, which was the last prefix residue in the pf path.

The two NEGATIVE operators needed a different predicate and now use an
INTERVAL-UNION prune: a future verdict needs a witness, and a witness can only
appear at a beta position that has not elapsed, so the live state is the union
of the candidate ranges of (live parked witnesses + un-elapsed beta positions),
plus what witnesses above the known top can reach; `dead_gaps` takes the
complement and everything in it is pruned. A scalar bound provably cannot
express this ("keep the bottom band and the top, drop the middle"), which an
earlier scalar attempt demonstrated by collecting nothing. Measured: retained
alpha entries 2965 -> 19-21 on the 2000-timepoint straggler trace, flat as the
trace grows. All eight fused pf temporal operators are therefore set-GC'd.

## 7b. Set-based GC: complete, and what the measurement taught (2026-07-25)

`anti_join_pf` was the last floor-driven operator. Converted by giving it its
OWN per-key beta presence (`HashMap<Valuation, ElapsedSet>`) in place of the
shared `AntiSatisfactionSequenceBeta` stash. The shared structure only supports
`clean_up_to`, i.e. prefix truncation, which is precisely what a straggler
pins; and the anti-join does not need it, because its negation is POINT-WISE (a
verdict at tp x consults the negated side at tp x only). Prune rule: beta
presence at tp j dies once the LHS edge has ELAPSED j (no further alpha can
arrive there) and no parked alpha still covers j. `ElapsedSet::remove_range`
was added for this, the set being reclaimable STATE here rather than monotone
progress.

**That immediately exposed a gap in the design, not in the code.** The
top-level anti-join built by the constructor gave its LHS `no_markers(...)`:
only the negated RHS ever had an elapse plane, since only the RHS is needed for
the release rule. But the GC's death test asks a question about the LHS ("can
another alpha still arrive at j?"), so with no LHS plane it fell back to the
classical floor and retained O(trace) with a straggler present -- the operator
was set-GC'd and still grew linearly. Fixed by building the LHS through
`build_pf_edge` when it is a plain base predicate, which costs nothing: the
classical handle it replaces is a clone of the pre-built base stream
(`expr_to_base`). Reading rule for the rest of the migration: an elapse plane
is needed wherever a DECISION or a COLLECTION consults an edge, not only where
the release rule does.

Measured with `TIMELYMON_PF_STATS=1`, peak retained tps over a 12x trace
growth with a permanent straggler at tp 0 (250 / 750 / 1500 / 3000 tps):

| shape | 250 | 750 | 1500 | 3000 |
|---|---|---|---|---|
| `A AND NOT B` | 2 | 2 | 2 | 2 |
| `A AND NOT (B AND NOT C)` | 2 | 2 | 2 | 2 |
| `A AND NOT ONCE[0,4] B` | 10 | 10 | 10 | 10 |
| `(NOT A) SINCE[0,4] B` | 30 | 30 | 30 | 30 |
| `(NOT A) UNTIL[0,4] B` | 30 | 30 | 30 | 30 |
| `SUM ... ONCE[0,4] (B AND NOT C)` | 6 | 6 | 6 | 6 |

Flat, so the whole pf slice is O(window) rather than O(trace). Pinned by the
`prefix-free-bounded-state` replay, which fails on linear growth; the earlier
"flat 7->8" numbers were real but measured on a trace where the neg ops'
GC never actually fired (see below), so treat any retention figure as
provisional until a growth series is in a regression check.

**The neg-op GC was firing almost never.** Its guard declared the state
unanalysable ("prune nothing") whenever any un-elapsed beta position had no
known ts. On a live stream the positions just ahead of the seen trace are
always un-dated, so the guard held for the whole run and only released at EOS.
Fixed by bounding instead of giving up: ts is monotone in tp, so an un-dated
position's candidate range is over-approximated by substituting the ts of its
nearest DATED neighbour (below for `until`, above for `since`), which is sound
for GC. `ts_map` is NOT pruned by either neg op: `lc`/`uc` locate a tp by
scanning it for a ts bound, so dropping an entry shifts those answers and can
SHRINK a live witness's absence range, which produces spurious verdicts. It is
one usize per tp against per-key alpha sets, so the dominant term is still
bounded by the window.

**And it was pruning live state.** See Findings 16-18 in
`data/OpenBugs/README.md`: building the live set from a 64-tp-CAPPED pending
list under-approximates live, hence over-approximates dead, so alpha data was
collected while a witness still needed it and absence was then certified over
the hole. Standing rule for this codebase: **a live set must be an
over-approximation by construction; caps, sampling and truncation belong on the
dead side only.** The uncapped replacement (`pending_ranges`, intervals) is also
cheaper than the per-tp list it replaced, because `lc`/`uc` are monotone and the
union of the candidate ranges of every y in [p,q] is one range.

The same soak found two completeness defects in the neg operators (Findings 16
and 17), both instances of the SAME mistake as the original watermark design:
reading "absent from `ts_map`" as "does not exist". Candidate enumeration now
walks tp INDICES with a ts BAND per tp instead of walking the dated entries.
Undated tps are decidable whenever their band lies wholly inside the window,
which is what the classical operator already did.

**Coverage note (corrects an earlier claim):** UNGROUPED aggregations never
reach the pf operators at all. `evaluation_plan_generator.rs:1938` only fuses
an aggregation into `OnceAgg`/`EventuallyAgg`/`SinceAgg`/`UntilAgg` when the
group-by list is non-empty; ungrouped forms plan as a generic
`Expr::Aggregation` over a separate temporal node and fall back to the
classical path. The `ungrouped` empty-window handling inside the pf
aggregations is therefore currently unreachable.

## 7c. Ablation: what the GAP axis is actually worth (measured 2026-07-25)

Asked whether the sparse axis could be dropped in favour of per-predicate PREFIXES alone, the
question was settled by ablation rather than argument. The cut is two lines: make
`EdgeElapse::poll` skip `self.explicit.insert_point(tp)`. Then `explicit` stays empty, `contains`
degenerates to `tp < prefix`, and every derived query (`split_range`, `pending_ranges`, the GC
live sets) becomes prefix-only. That is exactly the design a per-predicate-prefix-only monitor
would have, because a straggling time-point is a property of the TIME-POINT: tp 0 being
incomplete pins EVERY predicate's floor at 0, so per-predicate prefixes recover none of this.

**Correctness is unaffected.** With gaps ablated the emitted verdict SET is byte-identical to the
classical path on the straggler fixture for anti-join, neg-since and agg-over-anti-join shapes.
Sparsity is purely a latency and memory property, never a correctness one. Useful to know: it
means the gap axis can be turned off to bisect a suspected sparsity bug without changing the
expected output.

**Memory is affected unboundedly.** Peak retained tps, permanent straggler at tp 0:

| shape | mode | 250 | 750 | 1500 | 3000 |
|---|---|---|---|---|---|
| `A AND NOT B` | gaps | 2 | 2 | 2 | 2 |
| `A AND NOT B` | prefix-only | 500 | 1500 | 3000 | 6000 |
| `(NOT A) SINCE[0,4] B` | gaps | 30 | 30 | 30 | 30 |
| `(NOT A) SINCE[0,4] B` | prefix-only | 750 | 2250 | 4500 | 9000 |
| `(NOT A) UNTIL[0,4] B` | gaps | 30 | 30 | 30 | 30 |
| `(NOT A) UNTIL[0,4] B` | prefix-only | 750 | 2250 | 4500 | 9000 |
| `SUM .. ONCE[0,4](B AND NOT C)` | gaps | 6 | 6 | 6 | 6 |
| `SUM .. ONCE[0,4](B AND NOT C)` | prefix-only | 500 | 1500 | 3000 | 6000 |

Prefix-only is exactly linear in trace length (2n and 3n respectively) against flat for the sparse
plane, a 200x to 300x gap at 3000 time-points and unbounded thereafter. So the gap axis is the
axis that pays, and it pays in the property the `prefix-free-bounded-state` replay exists to
protect. The per-predicate axis is a refinement ON TOP of it, worth only the per-predicate floor
SKEW, and worth exactly nothing in the straggler scenario above.

Conclusion for anyone re-litigating this: the two axes are not alternatives, and the sparse one is
not the optional one. The legitimate complaint about the sparse axis is that it rides a hand-built
side channel; the answer to that is section 7d, not deletion.

## 7d. The pf path was QUADRATIC on gapless traces, and that was mistaken for the cost of sparsity (fixed 2026-07-25)

Two facts about the realistic workload, both verified:

1. **No real trace in this repo supplies sparse completeness.** `data/Debug` (gdpr, debug.csv)
   and `data/Linear` (the 100K/250K traces) contain ZERO `ELAPSED` markers; some carry
   `WATERMARK`, which is a prefix. So on every realistic input the elapse plane is EMPTY and
   every pf operator degenerates to `tp < prefix`. The sparse axis is currently a capability
   with no producer, and `pf_straggler.csv` exercises it at rank 1 (one hole, at tp 0).
2. **On that gapless shape the pf path was an order of magnitude SLOWER and bought nothing.**
   On a 20,000-tp watermark-only trace, `(NOT A) SINCE[1,6] B` took 1.06s by default and 10.27s
   with `--prefix-free`.

The second fact looked like the price of the design. It was not: the ratio grew 1.7x, 3.1x,
5.9x, 9.7x as the trace doubled while the default path stayed exactly linear, i.e. the pf path
was QUADRATIC. Three linear scans, all removed without touching semantics:

- **Dead-gap pruning walked the integer range.** `for tp in lo..=hi { st.remove(&tp) }` over a
  dead gap that spans most of the trace and STAYS dead, so every activation re-walked O(trace)
  time-points per alpha key. Now it iterates the set's elements inside the gap, which is empty
  after the first pass.
- **`lc` / `uc` scanned `ts_map` linearly.** These answer "first/last dated tp whose ts crosses a
  bound", and `ts_map` is keyed by tp, so the answer cost a full scan. Because the neg operators
  deliberately never prune `ts_map` (section 7b), that scan is O(trace) per witness per
  activation. Fixed with a `ts_first: BTreeMap<ts, first_tp>` index, exploiting ts monotone in tp,
  giving the same answers in O(log n).
- **The witness-drop test scanned `ts_map` a third time** for the window floor, computing exactly
  what `lc` computes. Replaced by the index lookup; its `..=y` bound was redundant, since tp y
  carries ts_y itself.

Measured after, on the same gapless traces (5000 / 10000 / 20000 tps, ratio pf over default):

| shape | 5k | 10k | 20k |
|---|---|---|---|
| `(NOT A) SINCE[1,6] B` | 0.9x | 0.8x | **0.7x** |
| `(NOT A) UNTIL[1,6] B` | 0.9x | 0.9x | 1.4x |
| `A AND NOT B` | 1.3x | 1.5x | 1.6x |

So neg_since is now FASTER than the classical operator on a trace where the sparse plane is
empty, and the quadratic is gone. What remains is a constant-factor overhead, largest on the
anti-join, and a mild residual slope on neg_until worth a follow-up.

**Two lessons worth keeping.** First, a performance argument against a design should be checked
for asymptotic shape before it is accepted: the headline 9.7x was one order of growth, not one
design decision. Second, section 7b's decision to stop pruning `ts_map` for a correctness reason
silently created the quadratic, because two closures answered a ts-ordered question from a
tp-ordered map. When a structure stops being pruned, every linear scan over it becomes a
scalability bug.

Validation: suite 529/0, replays 35 ok, identity soak 640/640 across two seeds, baseline 30/30 at
w1 and w6, reference oracle ALL PASS, bounded-state replay still flat.

## 7. GC policy: floor now, set-GC later

Verdict from the GC audit: nothing blocks set-based DECISIONS provided GC
stays a conservative prefix floor. Two components structurally block set-based
GC and should keep the floor indefinitely:

- **ObservationSequence**: tp-contiguous monotone chunk invariants, derived
  received-tp membership, single `cleaned_up` boundary
  (observation_sequence.rs:529-546, :1155). It serves resolution queries for
  ALL pending tps, so per-point GC there is semantically wrong anyway. Keep
  prefix; drive it from the elapsed FLOOR.
- **has_gap contracts**: PartialSequence::has_gap (partial_sequence.rs:264) and
  the anti twin (anti_partial_sequence.rs:559) manufacture gap evidence at
  their `cleaned_up_to` watermark under the documented contract "every caller
  passes a frontier-passed tp" (2026-07-16 soak regressions). This is the
  single hardest contract in the codebase; never feed sparse decided tps into
  it.

Corruption hazards if decisions leak into GC bounds (from the audit, keep as a
review checklist): obs_seq.insert's `cleaned_below` guard silently dropping
late resolutions (:1025); `get_new_highest_special` mapping Top to 0 via
`TDataTime::unwrap` (temporal_state_cleaner.rs:198-216, types.rs:209), which
disables GC once an input parks at Top (pre-existing wart, fix while touching);
the 12 `drain_expired_sats_prefix` sites (prefix-only by design, under-collect
harmlessly with a floor).

Set-based GC later: the past family's demand-driven `clean_up(min_tps - 1)`
(min over surviving subscriber anchors) is already robust to out-of-order
subscriber retirement and is the pattern to generalize; the expiry agendas
(once_agg/since_agg/neg operators) are per-key finality indices pointing the
same way.

## 8. Change inventory (line-anchored)

The four scalar choke points, where prefix-ness is CONSUMED (rewrite these and
most operators follow):

1. `NotificatorWithMemory::highest_tp` (frontiered_notificator_with_state.rs:55):
   `min(frontiers)-1` becomes "newly elapsed tps" delivery. Callers: all agg
   release gates (past_operators.rs:1192/1656/2632/2851, future 1176/2263),
   merged join/anti-join downgrades.
2. `get_new_highest_special` / TemporalStateCleaner (temporal_state_cleaner.rs:198,
   :119): keep, but feed the elapsed FLOOR instead of the frontier min.
3. `RelationalStateCleaner::highest_tp_to_clean_up` (relational_state_cleaner.rs:105):
   same floor treatment (join/union GC gates, relational_operators.rs:141-397).
4. `beta_frontier_to_info` (relational_operators.rs:1126) and the
   `BetaFrontierInfo{NoneElapsed, ElapsedUpTo(k), AllElapsed}` codec: THE
   prefix encoding of the guiding example. Becomes an elapsed-set handle;
   `insert_into_alpha_stash` (:472) / `insert_alpha` (:662) release on
   `x in E(rhs)` instead of `x <= k`; unpark on set growth (:524/:704) instead
   of prefix growth.

The injection point, where prefix-ness is PRODUCED:

5. Source loops + SourceGuard (main.rs:395-450/533-591/670-726, :829-995):
   section 3. Parser: csv_parser.rs:464 + Segment (:20).

Per-operator decision gates that read raw frontiers (moderate each, after 1-4):

6. neg_since absence gate `max_relevant_tp` (past_operators.rs:3108) and
   neg_until sweep gate (future_operators.rs:2505): per-subscriber containment
   `(trigger..x] subset E(alpha)` instead of the scalar frontier point.
7. Future downgrades via safe_cut_off (until_finite :488, until_agg :1340,
   next :1524, eventually_finite :1836, eventually_agg :2301, neg_until :2584)
   and the [a,inf) gap sweeps with the no_gap veto (until_infinite :748,
   until_agg :1189, neg_until :2609): the per-key gap certificates are ALREADY
   point-completeness evidence; the min-over-keys + veto collapse is the prefix
   step to remove. (Bug-12 note: an EOS-aware veto relaxation falls out of this
   naturally, F1 in BUG12_INVESTIGATION.md.)
8. Past downgrades (since_finite :566 excluding rhs by design, since_agg :1256,
   once_finite :2288, neg_since :3224 with its all-three-inputs bug-fix
   comment): become "hold cap(x) until x output-elapsed", which makes the
   documented neg_since race structurally impossible.

Templates and plumbing (one-time, hard):

9. The four frontier templates (future_operators_template.rs:80/:132,
   past_operators_template.rs:82/:137) grow an elapsed-set handle per input
   next to the MutableAntichain; `set_notify_for(0, IfCapability)` scheduling
   gains "schedule on elapse-token arrival" (tokens are data, so this is free).
   The past templates' `+1` PathSummary (the a>0 capability shift,
   past_operators.rs:211-215) is floor-plane only and survives unchanged.
10. Prior art to generalize: merged_anti_join's `beta_finality_frontier`
    (merged_anti_join.rs:521-555, Bug 7) already derives a finer,
    operator-computed decidability signal from raw frontiers, and its Bug-8
    parked-floor clamp (:428) exists precisely because ONE scalar had to both
    under-approximate (safety) and advance (progress). An explicit set
    dissolves that tension; the three patch layers become one rule.

What stays untouched: key-based Exchange routing, TransmissionRange payloads,
sinks/capture (time-blind, main.rs:486-498 reads tps from payload), the EOS
top_chain idiom (all 8 future sites, e.g. future_operators.rs:505), stateless
pass-through operators (FrontierInterest::Never family), obs_seq internals.

## 9. Migration plan

- **Phase 0** (protocol): ELAPSED grammar, SourceGuard set, floor-derived
  downgrades. Watermark-only streams: behavior identical (floor = watermark).
  **DONE 2026-07-24 on branch `prefix_free`.** Delivered: `ElapsedSet`
  (building_blocks/progress_data_structures/elapsed_set.rs, islands + floor,
  7 unit tests); `>ELAPSED x[@ts]<` / `>ELAPSED a..b[@tsa..tsb]<` grammar
  (since 2026-10-17 only `>ELAPSED x<`: a marker carries no timestamp, see §3.1)
  (csv_parser.rs, `ParserReturn::Elapsed` + `Segment::Elapsed`, EOF-anchored,
  malformed shapes reject); SourceGuard on the elapsed set (floor() replaces
  the scalar; watermark = prefix insert; `admit_elapsed` with endpoint-ts
  monotonicity checks; per-tp fact drops with protocol-violation wording);
  all three main.rs source loops + the verify.rs feeder handle markers
  (endpoint-ts feed BEFORE downgrade, downgrade to the possibly-coalesced
  floor). Validated: suite 526/0; watermark-equivalence (WATERMARK t vs
  ELAPSED 0..t-1 vs mixed sparse markers: byte-identical verdicts, 7 formulas
  x w1/w4); gap-closure demo (ELAPSED range with endpoint ts MATERIALIZES
  empty gap tps: verdicts at those tps appear, strict superset, hand-checked
  semantics); baseline 30/30; replays 30/30.
- **Phase 1** (transport): elapse control records + per-operator
  `effective_elapsed = prefix(frontier) union explicit`; no operator logic
  changes yet. Differential gate: full VeriMon matrix must stay identical.
- **Phase 2** (guiding example): AntiJoin per-tp release on `x in E(rhs)`;
  output-elapse tokens; w1..w6 differential + a straggler benchmark (one
  delayed early tp, thousands of later decided tps: today verdict latency is
  O(straggler), after: O(1) for every x independent of the straggler).
  **Phases 1+2 DONE 2026-07-24 (branch `prefix_free`, flag `--prefix-free`).**
  Transport = punctuation-with-cardinality: SourceGuard counts raw admitted
  facts per (pred, tp); ELAPSED markers ride a third unordered control input
  as `(lo, hi, per-pred sparse counts)`; a worker-0 annotator
  (`pf_pred_stream`, src/operators/prefix_free/mod.rs) taps the RAW stream
  (all data enters at worker 0), mirrors the source fan-out's per-tp dedup,
  count-matches raw counts, and emits `(target, tp, expected)` markers plus
  key-routed data, both exchanged by target; `anti_join_pf` confirms a tp
  when its own received count matches, so cross-channel ordering is
  irrelevant (no FIFO assumption). Release rule: alpha at x parks and is
  released once `x in prefix(rhs frontier) UNION confirmed` (marker-free
  streams therefore behave exactly like the classical operator). Constructor
  routes `Antijoin` to the pf pair when the flag is on and the negated side
  is a base all-variable predicate (both the general and equal-attrs shapes).
  VALIDATED: straggler demo (NO watermark ever, frontier pinned at tp 0,
  per-tp ELAPSED markers): 19/19 count-matched confirmations fire and
  verdicts are byte-identical to the default path; identity sweep over 5
  logs x w1/w4 all identical; suite 527/0; baseline 30/30; replays 30/30.
  Notable finding for later phases: `source_base` EXCHANGES facts across
  workers by full-fact hash with per-worker dedup (source.rs:37), so
  post-fan-out streams are sharded; per-operator output-elapse (Phase 3+)
  needs the W-producer token counting from section 6, while base-predicate
  edges get the single worker-0 annotator used here.
  **Straggler latency benchmark (2026-07-24):** 2000-tp trace, tp 0 a
  permanent straggler (never elapses, frontier pinned at 0), per-tp ELAPSED
  markers for tps 1..1999, fed over stdin with the pipe held open 3s after
  the last line. Verdicts available BEFORE EOS: default 0 of 5048 emissions
  (0%), prefix-free 5510 of 5513 (99.9%; only tp 0's own verdicts wait).
  Verdict SETS byte-identical at w1 and w4 (emission-event counts differ
  because pf releases per-tp while the EOS flush coalesces ranges). This is
  the design's payoff quantified: one straggler no longer blocks any other
  time-point's verdict. Benchmark script: scratchpad pf_latency_bench.py.
  **Harness support (2026-07-24):** `verify --prefix-free` feeds the control
  stream through the differential harness (per-(tp,pred) counts precomputed
  over all segments; count-matching makes every shuffle mode safe, a marker
  fed before its facts simply confirms late). VeriMon differential on the
  marker trace: 24/24 runs PASS (4 orderings x 2 runs x w1/w4/w6). The pf
  path is differentially testable first-class, not only identity-to-default.
- **Phase 3**: agg release gates + neg absence gates via window containment.
  **PHASE 3 COMPLETE 2026-07-24.** 3b: `neg_until_pf` + `neg_since_pf`
  (per-witness absence windows against the alpha elapse set, gap-aware
  candidate iteration, min_open capability clamp; hardening campaign 48/48
  configs = 384 VeriMon runs; latency: 0% -> 100%/99.3% verdicts pre-EOS).
  3c: `once_agg_pf`, `eventually_agg_pf`, `since_agg_pf`, `until_agg_pf`
  (window containment release; MFOTL aggregation is over the SET of
  satisfying valuations, dedup full tuples across the window; empty-window
  guard for a > ts(x); GC prunes of ts_map/window_data/emitted must align at
  a single cut; since continuity (y, x] vs until [x, y)). All identity- and
  VeriMon-gated at w1/w4(/w6); locked in tools/regression_replays.sh.
  Excluded by eligibility (classical fallback): LETPAST twins, unbounded
  aggs, ungrouped MED/AVG/MIN/MAX empty windows, non-base-pred children.
  **Phase 3a DONE 2026-07-24: compositional output-elapse.** New reusable
  `EdgeElapse` (count-matched view of one input edge, W producers: confirm on
  all-heard + sum-match; effective set = prefix union explicit).
  `anti_join_pf` generalized: optional lhs-elapse edge + announce mode, in
  which every worker shard tags verdicts with the downstream exchange target
  and, once tp x is complete on BOTH edges (`E_out = E(lhs) intersect
  E(rhs)`, the settledness combinator as transport), announces
  `(target, x, emitted-count)` markers from its own output capability.
  Constructor routes `A AND NOT (B AND NOT C)`: inner anti-join consumes two
  annotator edges and announces; outer consumes the inner's output edge with
  `producers = W`. VALIDATED: single-level regression identical; nested
  identity default-vs-pf at w1/w4; straggler run shows 299/299 inner
  announcements driving outer confirmations with tp 0 pinned; VeriMon
  differential 24/24 (4 orderings x 2 x w1/w4/w6); suite 527/0, baseline
  30/30, replays 30/30. Remaining Phase 3: temporal window-containment gates
  (agg releases, neg absence sweeps) built on the same EdgeElapse component,
  using `contains_range(window(x))` instead of point containment.
- **Track 1 (temporal output-elapse composition): COMPLETE 2026-07-24.**
  `once_pf` and `eventually_pf` announce their own settled sets (the
  `once_settled` / `eventually_settled` combinators as transport), and the
  edge builder's eligibility RECURSES, so the pf plane now covers: base
  predicates, anti-join chains, ONCE/EVENTUALLY over any eligible child
  (including temporal-under-temporal and mixed past/future nesting), and
  aggregations over any eligible child (`build_pf_edge_keyed` routes a child
  edge by the consumer's group projection). Shapes newly prefix-free include
  `A AND NOT (ONCE[a,b] B)`, `A AND NOT (EVENTUALLY[a,b] B)` (the Bug-7
  shape, whose classical fused operator had to approximate this finality with
  a derived "decidability frontier"), `A AND NOT (ONCE (ONCE B))`, and
  `z <- SUM x; g (ONCE[a,b] (B AND NOT C))` (three composed pf layers).
  Announcement counts scale exactly one announcement per layer per settled
  tp, which is the check that no dead or duplicated subgraph is running.
  All identity-gated at w1/w4 and locked in tools/regression_replays.sh.
- **Phase 4**: capability floors driven by output-elapse; remove the scalar
  choke points; per-key elapse and set-based GC as separate, later tracks.
- Each phase gates on: suite, baseline.py, regression_replays, and the
  VeriMon differential grid (all input orderings, w1+w4), plus the new
  straggler benchmark for the perf claim.

## 10. Risks

1. **has_gap / cleaned_below contracts** (section 7): the two places a sparse
   tp fed as a bound corrupts state. Mitigation: type-distinguish
   `FloorTp(usize)` from `ElapsedTp(usize)` so the compiler refuses mixing.
2. **Protocol trust**: an ELAPSED marker is a promise; a later fact for an
   elapsed tp must be dropped loudly (SourceGuard) or verdicts diverge.
   Producers that cannot promise per-tp finality keep emitting watermarks only.
3. **Dual bookkeeping drift**: elapse plane vs floor plane. Invariant checks
   (`floor(E) <= frontier min`; announced elapse implies emitted) should be
   debug_asserts from day one, mirroring the agenda desync asserts.
4. **Worker counting**: the W-token protocol re-implements a progress-plane
   slice; wrong counts deadlock (too few) or lie (too many). Keep it in one
   audited module, not per-operator.
5. **Memory**: CLOSED (2026-07-25, section 7b). Every pf operator collects off
   the elapsed set, so a straggler pins neither verdicts nor memory; retention
   is flat over a 12x trace growth and pinned by the
   `prefix-free-bounded-state` replay. New standing rule from that work: a GC
   live set must be an OVER-approximation by construction, since
   under-approximating it produces wrong output, not just extra memory.
6. **LetPast**: feedback + set progress is open; keep the loop prefix-gated
   (Bug-12 adjacency).

## 11. Expected payoff

- Straggler independence: one delayed/lost tp no longer blocks every later
  verdict (today it blocks ALL of them through the min-frontier); with range
  elapse it does not even block GC's floor for long.
- The neg operators' absence gates and the agg release gates, today the most
  frontier-coupled decisions, become window-local.
- The merged_anti_join Bug-7/8 patch tower collapses into one set rule.
- The runtime progress protocol becomes the literal image of the verified
  settled-set combinators: `rstate_adequate` says these announcements are the
  maximal correct ones, and `monitor_correct_r` gives end-to-end
  soundness/completeness for a monitor that announces them.
