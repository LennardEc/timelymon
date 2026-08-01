# TimelyMon Code Review Report

**Date:** 2026-07-09 · **Base:** branch `development` @ `3ff38d25` plus the 9 uncommitted working-tree files · **Scope:** all non-test sources under `src/` (~35k LOC reviewed in full by 10 parallel module reviews, cross-checked with `cargo clippy` and ~30 manual source verifications of the highest-severity claims; 3 findings were additionally confirmed by writing and running throwaway repro tests, since reverted).

**Verification tags used below:**
- **[V]** — verified directly against the source (or empirically via a repro test) during this review.
- **[A]** — traced by a module reviewer with the stated confidence; not independently re-derived.

Severity: **HIGH** = wrong/missing/duplicate verdicts, panic, or unbounded memory in realistic use · **MED** = edge-case bug or significant perf cost · **LOW** = smell/latent trap.

---

## 1. Executive summary

The codebase is a working research monitor, but it is carrying a large amount of **correctness debt concentrated in exactly the places benchmarks don't look**: out-of-order arrivals, non-trivial variable orderings, ≥2-element merges, interval shapes other than `[0,b]`, and garbage-collection paths gated by heuristics. The dominant bug source, by a wide margin, is **copy-paste divergence between near-duplicate implementations** — the 4 interval-shape variants (`0_inf/0_b/a_inf/a_b`), the past/future duals, `relational` vs `merged_*` operators, and grouped vs non-grouped aggregation have all drifted, and nearly every high-severity finding is a missed edit in one copy.

A second systemic problem: **failures are absorbed silently**. Parsers default instead of erroring, filters vacuously pass when a column is missing, unmonitorable formulas either panic deep in plan construction or silently monitor a *different* formula. For a tool whose output is compared against other monitors, "silently computes something else" is the worst failure mode available.

Ten most consequential findings (details in §3–§5):

1. **`IMPLIES` is compiled as its converse** (`b → a`) — and formulas containing it may instead panic in plan generation because `Expr::Not` is unhandled. [V]
2. **`get_raw_end()` returns 0 for ∞**, silently inverting every `[a,∞)` window computation in `since_infinite`, `until_infinite`, and the infinite-capable aggregation operators — the out-of-order time-repair path becomes a no-op. [V]
3. **Comparison formulas are mis-compiled twice**: `5 < x` is normalized to `x < 5` (operator not mirrored) [V], and standalone `x < c` is monitored as `x = c` (bin_op discarded in the dataflow constructor). [A-high]
4. **All 16 `clean_up` copies of the Since/Until partial-sequence state share two bugs**: fully-stale subscribers are never actually drained (state is immortal), and subscribers holding only *parked* betas are deleted wholesale (verdicts lost). [V]
5. **The future-side update machinery was dualized incorrectly from the past side**: pending-update counters double-advance (every other update silently skipped), merge loops iterate in the past order (duplicate + inverted output ranges), and one write-back double-subtracts its offset (state corruption). [V]
6. **The merged relational operators diverge from their reference implementations** on key reordering: `merged_join` passes the wrong key-index vector on one of four paths [V], `merged_anti_join` never got the rhs-reorder fix that `relational::anti_join` has [A-high], and the fix in `anti_join` itself applies the permutation in the wrong direction for 3+-cycles [V].
7. **Relational state is GC'd at the raw frontier timepoint (inclusive)** — one step past the watermark — and a single closed input escalates to "clean everything ever seen" while the other input is still live. The temporal cleaner does both correctly. [V]
8. **Grouped aggregation's interval-merge logic has ≥5 independent errors** (dropped coverage, inverted/underflowing gap guards, stale aggregates leaking onto fresh timepoints, double `add_cst`, an `old.eq(&old)` typo), plus `AggrAvg::eq_dyn` compares `self.count == self.count` [V] and MED uses a set where a multiset is required [A-high].
9. **Verdict-affecting bugs verified by repro test**: `merge_left` re-emits already-covered satisfaction points (duplicate verdicts downstream of joins), and `search_lowest_past` lacks the upper-bound guard its future dual has (false satisfactions at stream start). [V-test]
10. **The verification tooling itself is broken**: `verify.rs`'s `--since` flag is dead (always tests the future family) [V], `ts_vec_eq` compares every element with itself [V], `count_ahead`'s statistics wrap negative diffs into `usize` [A-high], and mode-2 output (`-m 2`) never prints anything because its batch counter is never incremented [V].

**Current test suite status:** all 39 existing data-structure tests pass at HEAD — every bug above lives in space the tests don't reach (misaligned inserts, ≥2-element merges, `Literal`-headed sequences, non-involution permutations, parked-state GC).

---

## 2. Systemic themes

### T1 — Copy-paste lattice divergence (the #1 bug source)
The same ~300-line skeleton is stamped out per interval shape × operator × past/future, then edited independently. Verified examples of one copy diverging from its siblings:
- `future_next` clean_up tests `get(0)` instead of `get(running_index)`; its dual `past_prev` is correct → one stale head element wipes the whole vector. [V] (`future_next/variant_general.rs:198`)
- `future_next` pred-merge writes `pred.lowest = tp` where the dual writes the high field → corrupted elements, merging disabled. [V] (`future_next/variant_general.rs:131`)
- `future_eventually` GC trims the window of **fully-live** elements (`!lower_out` where the past dual has `lower_out`). [V] (`future_eventually/overlap_free_sequence.rs:552`)
- `past_since/variant_0_b` time updates lack the `min(sat.seq)` alpha-continuity cap that `variant_a_b` has → satisfactions bridged across alpha gaps. [A-high] (`past_since/variant_0_b.rs:360`)
- `remove_loop_past_generic` returns counter-advance 0 on the empty case; `remove_loop_future_generic` returns 1 — but future callers kept the past-style extra `+= 1`. [V] (`shared_functionalities.rs:30,42,60`)
- 17 hand-written non-canonical `PartialOrd`-on-`Ord` impls and multiple `derive(Hash)` + manual `PartialEq` pairs (clippy deny-level) across the sat types. [V]

**Recommendation:** collapse the duplicated helper modules into single generic implementations (`SatBoundsCommon` already exists and would carry most of it), and add multi-update/misaligned-insert batch tests before refactoring.

### T2 — Silent failure instead of rejection
- Parser: trailing input discarded (`p(x) AND` monitors `p(x)`); keyword-prefix names split (`NOTIFY(x)` → `NOT IFY(x)`); failed interval parses default to `[0,∞)`; `take(1)` accepts any bracket character; signature parser drops malformed predicates via `filter(is_ok)`. [A-high]
- Dataflow: unbound-variable equalities become a vacuously-true filter (`.all()` over empty indices) [V mechanics]; unmonitorable negations (`->`, `<->`, `ALWAYS`, `FORALL`) reach a catch-all `Error(...)` and panic at construction with an internal message [A-high]; the `monitorable()`/`slp()` safety layer exists but is dead code. [A-high]
- Sentinels: `get_raw_end()` ∞→0 and `TDataTime::unwrap()` Top→0 turn "unbounded" into "zero-width" at every call site that forgets a guard — two such sites are the §1.2 bug. [V]

### T3 — Watermark/frontier off-by-one inconsistency
Three different conventions coexist for "what may still arrive at frontier F":
- temporal cleaner: `min − 1`, closed inputs filtered [V correct];
- relational cleaner: raw `min`, inclusive cleanup, and fallback-to-highest-seen when *any* input closes [V wrong twice];
- aggregation release / `NotificatorWithMemory::highest_tp`: raw `min`, inclusive [A-high wrong];
- anti-join gates alphas on a frontier read *before* the same batch's betas are drained (author's own TODO at `relational_operators.rs:467` flags this). [A-med]
A dead helper `preprocess_frontier` (`temporal_shared_functions.rs:48`) implements exactly the correct adjustment and is called nowhere.

### T4 — GC/state lifecycle defects (both directions)
Over-collection (wrong verdicts): general future cleaner returns the raw frontier instead of its computed interval-safe cutoff [V]; `neg_until` (a future operator) uses the **past** cleaner with no `+b` margin [A-high]; relational cleanup at raw frontier [V]; quantifier dedup retain polarity inverted — deletes live state, re-emits duplicates [V].
Under-collection (leaks): `verdict_general`'s integer division means per-key GC fires only when *all* keys are stale [V]; the 16-copy "fully-stale ⇒ only bump a stats counter" bug [V]; `state_aggregators` / `received_tps` / `ts_stack` / `top_level_results` / dedup shells / drained groups never pruned [V/A]; GC entirely commented out in `anti_join_equal_attrs` and `cross_product` [V]; the six `*_agg` operators have **no GC at all** [A-high].

### T5 — Release-mode arithmetic hazards
The project is benchmarked with `cargo build -r`, where unsigned underflow wraps silently instead of panicking: interval parsing `end − 1` on `[a,0)` → effectively-infinite window [V]; `count_ahead` negative diffs → ~1.8e19 [A-high]; multiple `(len − 1) as i64` empty-vec idioms that only work in release by accident [V-test for one]; unchecked `i64` SUM/AVG overflow [A-high]. Debug and release builds have different behavior on all of these.

---

## 3. Critical correctness bugs (wrong / missing / duplicate verdicts)

### 3.1 Parser & policy compilation
| # | Sev | Where | Finding |
|---|-----|-------|---------|
| P1 | HIGH [V] | `src/parser/formula_syntax_tree.rs:928` | `build_implication` = `¬(¬a ∧ b)` = `a ∨ ¬b` = **`b → a`**. Truth table check: a=T,b=F yields T, should be F. `EQUIV` survives only because both directions are conjoined. The only test uses identical operands. Fix: `build_not(build_conj(lhs, build_not(rhs)))`. Note: depending on the Not-elimination path, IMPLIES formulas may instead hit finding P6 and panic. |
| P2 | HIGH [V] | `src/parser/formula_parser.rs:836,841,846` | `end.parse().unwrap() − 1` for `)` bounds: `[a,0)` underflows → `usize::MAX` in release (unbounded window + GC never truncates). Also `take(1usize)` accepts *any* bracket char (`{0,5|` parses as `(0,5]`), and `(5,5)` builds `TimeInterval::new(6,4)`. |
| P3 | HIGH [V] | `src/parser/formula_parser.rs:371-377` | Comparison normalization swaps operands without mirroring the operator: `5 < x` becomes `Equals(x, 5, "<")`, i.e. `x < 5`. Every constant-on-the-left comparison is inverted. |
| P4 | HIGH [A-high] | `src/dataflow_constructor/dataflow_constructor.rs:204` | Standalone `Equals(var, arg, bin_op)` → `create_value_stream` **ignores `bin_op`**: `x < 0` is monitored as `x = 0`; `x = y` (var rhs) emits the literal string `"y"`. |
| P5 | HIGH [A-high, V mechanics] | `src/dataflow_constructor/evaluation_plan_generator.rs:1156` + `src/operators/filter/filters.rs:130-146` | `P(y) AND x = y` with `x` unbound builds `Filter("x", Var(y), …)`; the filter's `get_var_indices` returns `[]` and `.all()` over an empty iterator is **vacuously true** — constraint silently dropped, column `x` missing, parent joins degrade to cross products. Missing-RHS variables panic instead (`val[0]`). |
| P6 | HIGH [A-high] | `src/dataflow_constructor/evaluation_plan_generator.rs:968,1141` | `Expr::Not` outside the recognized rewrite shapes falls into the catch-all → `Error("Unhandled Case in optimize cases")` → runtime panic. Reachable from every parser desugaring that emits `build_not`: `->`, `<->`, `ALWAYS`, `HISTORICALLY`, `FORALL`. The `monitorable()`/`slp()` checks that should reject these are dead code. |
| P7 | HIGH [A-high] | `src/parser/formula_parser.rs:104-151` | AND binds **looser** than OR (descent order iff→imp→conj→disj): `a OR b AND c OR d` parses as `(a OR b) AND (c OR d)`. Locked in by a test, so possibly deliberate — but it contradicts MonPoly/MFOTL convention and silently misparses ported policies. At minimum document loudly. |
| P8 | MED [A-high] | `src/parser/csv_parser.rs:365,459-476` | CSV values are type-inferred **per record** (`alt((number, string, unknown))`); the parsed signature is never consulted. A string-typed column containing digit-only values yields `Int`s that never equal the formula's `Str` constants — silently empty joins; also feeds the panicking mixed-type `Constant::Ord`. |
| P9 | MED [A-high] | `src/parser/csv_parser.rs:361` | Argument keys are `alphanumeric0`: a `snake_case` key stops argument parsing at `_`, the unconsumed rest is discarded, and the event becomes `Fact(name, [])` — wrong arity, silently never matches. |
| P10 | MED [A-med] | `src/parser/csv_parser.rs:396,420` | Quote handling: the single-quote scanner also terminates on `')` (a value like `'a') b'` truncates and kills the rest of the record's args); the double-quote path strips leading whitespace (`multispace0` after the opening quote) while the single-quote path preserves it; unterminated quotes fall through with the quote char kept. |
| P11 | MED [A-med] | `src/parser/formula_syntax_tree.rs:754` | `free_variables` for `Equals(var,val,_)` inserts the RHS *value* and ignores the variable (`x = 5` → `{Cst(5)}`); the `CstFact` arm inserts the fact name. Live via `evaluation_plan_generator.rs:1144/1180`. |
| P12 | MED [A-high] | `src/parser/signature_parser.rs:63,38` | Malformed/unknown-typed predicates are silently `filter(is_ok)`-dropped (arity shrinks, events never match); type tags match by prefix (`int` accepts `integer`). |
| P13 | MED [A-high] | `src/parser/formula_syntax_tree.rs:574,585` | `Display` for `LET p() = …` computes `0..(args.len()−1)` → underflow/panic on zero-arg LETs (explicitly supported); len≥1 drops the last arg. |

### 3.2 Let bindings & typing
| # | Sev | Where | Finding |
|---|-----|-------|---------|
| L1 | HIGH [A-high] | `src/dataflow_constructor/dataflow_constructor.rs:265-272,197,946` | `let_map` entries are never removed/restored after a Let's beta is built → a later same-named base predicate or shadowed outer binding is wired to the wrong stream. Independently, `stream_map` memoizes subplans keyed by `Expr` alone → identical subexpressions under *different* Let bindings collapse to the first stream. LetSimple keys by `alpha_attrs.len()` but is looked up by use-site arity. |
| L2 | MED [A-high] | `src/dataflow_constructor/type_system.rs:361` | `get_reordered_signature` applies the scatter indices as a gather (inverse permutation): any non-involution reordering of a Let head mistypes every column (wrong defaults, or the "SUM undefined on Strings" panic on legal formulas). Data path (`let_stream::reorder_attributes`) scatters correctly — sig and data disagree. |
| L3 | MED [A-med] | `src/dataflow_constructor/type_system.rs:88,289-300` | LetPast recursion detection is exact-`Expr` match (misses `P(x,z)` under renaming; the computed base filter is dead) → recursive occurrences typed from a phantom base entry or startup panic. Join arm of `infer_type` returns lhs-only attrs/sig → `[0]`-index panic when rhs adds columns. |
| L4 | LOW [A-high] | `src/dataflow_constructor/dataflow_constructor.rs:689` | Aggregation result column keeps the aggregated term's type: `CNT` over strings is typed STRING → nested aggregations panic or mis-default. |

### 3.3 Relational & merged operators
| # | Sev | Where | Finding |
|---|-----|-------|---------|
| R1 | HIGH [V] | `src/operators/merged_operators/merged_relational_operators/merged_join.rs:121` | The lhs **time-update** path passes `rhs_key_indices` to `join_with_ohs`; the identical-direction lhs **data** path (line 192) and both rhs paths pass `lhs_key_indices`. One of the two lhs paths is necessarily wrong → scrambled output columns (or `Vec::insert` panic) whenever key positions differ between sides. |
| R2 | HIGH [A-high] | `merged_anti_join.rs:114,158,310` | Beta lookups key by `split_keys(.., lhs_key_indices)` with **no rhs reordering** — the fix that exists in `relational::anti_join` was never ported. Any `A(x,y) AND NOT B(y,x)` shape: lookups miss, negation treated as empty, alphas wrongly emitted. |
| R3 | HIGH [V-math] | `src/operators/relational/relational_operators.rs:456-459` | The `anti_join` splitter itself reorders with the **forward** permutation where the inverse is required (`reorder_attributes` gathers, the key needs a scatter). Correct only for involutions (identity/swaps) — wrong for any 3-cycle of shared variables, e.g. lhs `[x,y,z]` vs rhs `[y,z,x]`. |
| R4 | HIGH [A-high] | `merged_union.rs:129-134` | The rhs **time-update** path skips the `reorder_attributes` call its own data path performs → same logical tuple under two stash keys (dedup broken → duplicates) and rhs-ordered columns emitted under an lhs-ordered schema. |
| R5 | HIGH [V] | `multi_temporal_operator.rs:79` vs `:188` | Stack pushed as `(ts, tp)`, destructured as `(tp, ts)` — **arguments swapped** for every sub-operator whenever ts ≠ tp. Also [V]: `ts_stack`/`top_level_results` are never drained and the whole history is cloned + replayed through the pipeline on every activation (O(T²), duplicate emissions), no GC, capability never downgraded (downstream frontier pinned at 0 until EOS), `println!` debug output at EOS. This operator is wired in at `dataflow_constructor.rs:840`. |
| R6 | HIGH [A-med] | `relational_operators.rs:463-518,647; merged_anti_join.rs:84-169` | Anti-joins snapshot the rhs frontier **before draining the same batch's rhs data**, then release alphas against the stale beta stash — a matching beta in the same scheduling quantum is ignored and the alpha wrongly emitted (no retraction). The author's TODO at `:467` flags exactly this. |
| R7 | HIGH [V] | `relational_operators.rs:716-730,863-873` | GC is **commented out** in `anti_join_equal_attrs` (the common `α ∧ ¬β` equal-attr shape) and `cross_product` → unbounded state. |
| R8 | HIGH [V] | `src/building_blocks/state_cleaner_data_structures/relational_state_cleaner.rs:119-132` | Cleaner returns raw `min(frontier)` (no `−1`; `clean_up_to` is inclusive) → state at a tp that can still receive data is deleted; and when *any* input closes it falls back to `highest_time_point` (cleans everything seen) while the other input is live. The temporal cleaner (`get_new_highest_special`) does both correctly. |
| R9 | MED [A-high] | `merged_anti_join.rs:211-249` | When `lhs_tp < rhs_tp` neither side is cleaned at all (sibling uses `min`); `time_frontier` omitted from the cleanup basis (siblings include it). |
| R10 | MED [A-med] | `relational_operators.rs:710,751` vs `537-541` | `anti_join_equal_attrs` emits unparked verdicts at the capability's current time instead of `delayed(TimePoint(minimal))` like `anti_join`. |
| R11 | MED [A-med] | `merged_join.rs:516` vs `:308` etc. | Capability downgrade `tp + 1` in eq-attrs merged join vs `tp` in the three sibling operators — one convention panics in `delayed`, the other holds frontiers one step too long. |
| R12 | LOW [A-high] | `relational_operators.rs:192,274` | rhs cleanup blocks call `lhs_state_cleaner.dynamic_adapting()` — rhs cleaner never adapts. |

### 3.4 Temporal operators
| # | Sev | Where | Finding |
|---|-----|-------|---------|
| T1 | HIGH [V] | `src/timeunits.rs:55` + `past_operators.rs:440-441,659,881` + `future_operators.rs:366-370,597` | `get_raw_end()` ∞→0 inverts the window: since_infinite computes `upper = ts − 0 = ts` (window `[ts, ts−a]`), until_infinite computes `[ts+a, ts]` — both always empty on the `a ≠ 0` path → the out-of-order **time-repair (`insert_time`) never fires** for `[a,∞)` Since/Until → permanently missed verdicts on out-of-order input. |
| T2 | HIGH [A-high] | `future_operators.rs:706,1306,1335` | `until_agg`/`eventually_agg` with infinite intervals: `cut_off = current_ts − 0` releases aggregates at the frontier as if final (unbounded operators never finalize mid-stream) → wrong + duplicate aggregates; `eventually_agg` then downgrades past them → late contributions **panic** in `cap.delayed`. |
| T3 | HIGH [A-high] | `past_operators.rs:508` | `since_infinite` records β-insert stats under the full rhs tuple instead of the key projection (`get_mut` auto-inserts) → GC verdicts computed from stale stats (clean too early → lost verdicts) + phantom `state_aggregators` growth. Same class: neg_since/neg_until re-project already-projected keys with rhs indices (`past_operators.rs:1972`, `future_operators.rs:1502`) → stats under collapsed/empty keys. |
| T4 | HIGH [A-high] | `past_operators.rs:758,980,1596,1758` | Aggregation release uses the **raw frontier tp inclusively** (`highest_tp` has no `−1`, `release` is `<=`) — the aggregate at F is emitted while data at F can still arrive → two conflicting aggregate verdicts for the same tp. The dead `preprocess_frontier` helper implements the fix. |
| T5 | HIGH [A-med] | `future_operators.rs:506-513,1581` | until_infinite/neg_until downgrade the capability to the **max** α-gap across keys (must be min) → later legitimate emissions for smaller-gap keys panic in `delayed` or are lost; no downgrade at all when `alphas` is empty (frontier pinned). |
| T6 | HIGH [A-high] | `future_operators.rs:1526-1531` | `neg_until` — a future operator — cleans state with `highest_tp_to_clean_up_past` (no `+b` window margin): when the heuristic fires, β entries with open windows are dropped → permanently lost NegUntil verdicts. |
| T7 | MED [A-med] | `future_operators.rs:248-272,454` | until_finite cleans at `frontier−1` unadjusted because the **General** cleaner returns `new_high` instead of its computed `safe_tp` (see B1) → subscriber entries with open `[ts, ts+b]` windows dropped when the heuristic fires. |
| T8 | MED [A-med] | `future_operators.rs:1062-1071` vs `:290` | Eventually downgrades to `cut_off + 1` where Until uses `cut_off`: under timestamp ties a late β at the boundary tp panics in `delayed` or is lost. |
| T9 | MED [A-high] | `future_operators.rs:916-930` | `next()` with infinite interval **never downgrades its capability** (the downgrade is gated on `!interval.is_infinite()`, though Next's horizon is always one step) → downstream frontiers pinned at 0 for the entire run; `prev()` downgrades unconditionally. |
| T10 | MED [A-med] | `past_operators.rs:775-788` (since_agg), `:1020` (since_agg_let_past), `:1604-1617` (once_agg) | Capability handling divergences: since_agg lacks the `MinimalCapabilityRetainer` guard its siblings have (rhs lag → `delayed` panic); since_agg_let_past adds `off_set` twice on downgrade; once_agg only downgrades when a release produced results while consuming the frontier value either way (can pin the frontier forever on sparse streams). |
| T11 | MED [A-high] | `past_shared_functionalities.rs:11-55` | `relevant_range_since_a_b` (fallback `0..tp`, full rescan) vs `once_relevant_range_a_b` (fallback `tp..tp`, no-op) — two copies differing only in fallback; since_finite uses one, since_infinite/agg the other, masking T1 on some paths and rescanning on others. |
| T12 | LOW [A-low] | `past_operators.rs:1961-1971` | neg_since treats the lhs frontier tp itself as complete (`max_relevant_tp` inclusive) — unsound by one tp for a negated operator if a late α arrives at F. |

### 3.5 Sequence data structures (operator state)
| # | Sev | Where | Finding |
|---|-----|-------|---------|
| S1 | HIGH [V-test] | `satisfaction_sequence/shared_functions.rs:268` | `merge_left` emits `new.min..succ.min` even when the predecessor already covered `[new.min, pred.max]` → **already-reported satisfactions re-emitted as new** (duplicate verdicts straight out of joins). Repro: state `[I(0,1), I(3,6), I(9,12), L(15), L(20)]`, insert `Multiple(5,9)` → emits `[5,6,7,8]`, only `[7,8]` new. |
| S2 | HIGH [V-test] | `observation_sequence.rs:179` vs `:238` | `search_lowest_past` k==0 `Literal` arm checks only the lower bound; the future dual also guards `upper_ts` → Past queries below the first timestamp return a **false satisfaction at tp 0** (the normal stream-start shape for `SINCE/ONCE [a,·]`). |
| S3 | HIGH [V] | all 16 `clean_up` copies (`past_since`, `past_neg_since`, `future_until`, `future_neg_until` × 4 variants), e.g. `past_since/variant_a_b.rs:540-557` | When **all** satisfactions are stale, the code calls `stats.register_remove()` but drains nothing; the retain predicate then keeps the subscriber → per-valuation state is immortal, `CleanUp` verdicts unreachable, stats miscounted. |
| S4 | HIGH [V] | same 16 sites, e.g. `past_since/variant_a_b.rs:557` | The retain predicate is `!subs.satisfactions.is_empty()` — **`parked` is never consulted** → subscribers holding only parked betas (the initial state in the a-variants, and *always* for NegSince/NegUntil a-variants) are deleted wholesale; their verdicts are never produced. |
| S5 | HIGH [V] | `future_shared_functions.rs:414`, `future_until/variant_0_b.rs:199`, `future_eventually/variant_0_b.rs:201`, `variant_a_b.rs:353-371` | Future update loops keep the past-style `if remove_stack.is_empty() { update_counter += 1 }` although `remove_loop_future_generic` already returns 1 on the empty case (past returns 0) → counter advances by 2 → **every other pending update silently skipped** (missing verdict ranges). Sibling loops in the same files omit the extra increment — internally inconsistent. |
| S6 | HIGH [V] | `future_eventually/variant_a_b.rs:395` | Merged element written back to `satisfactions[adjusted_beta_index − off_set]` — the offset is subtracted **twice** (the correct `new_ind` is computed 20 lines up and used for the read) → overwrites an unrelated element / release-mode wraparound panic once any prior update accumulated offset. |
| S7 | HIGH [V] | `future_next/variant_general.rs:198,131` | clean_up tests `get(0)` in a loop that advances `running_index` → one stale head element **clears the entire vector** including live state; pred-merge writes `pred.lowest = tp` (dual writes the high field) → corrupted elements, chain-merging disabled. Boundary also diverges from dual (`<=` vs `<`). |
| S8 | HIGH [V] | `future_eventually/overlap_free_sequence.rs:547-559` | GC trim condition inverted vs the past dual: collapses `lowest_tp := highest_tp` when the element is **fully live** (`!lower_out`), and never trims the actually half-expired case → live low-side extensions destroyed by any clean_up pass. |
| S9 | HIGH [A-high] | `past_since/variant_0_b.rs:360-373` | Time updates return the window upper bound **uncapped by `sat.seq`** (a_b caps with `min(sat.seq)`) → satisfaction ranges bridged across alpha gaps → false Since verdicts, `[0,b]` shape only. |
| S10 | HIGH [A-high] | future merge loops (`future_shared_functions.rs:206,251,323,373,426,484` + variant copies) | `remove_stack` (drained **predecessors**, deepest-first) iterated ascending as if nearest-first → first emitted range spans already-emitted blocks (duplicates), later pushes inverted (dropped), merged bounds taken from the wrong element (`compressed_updates_future_ab` in the same repo does it right). Verified concretely for the ±1 divergences at `future_eventually/variant_a_b.rs:385,391` [V]. |
| S11 | MED [A-med] | `past_since/shared_functionalities.rs:74`, `past_shared_functions.rs:394`, etc. | The pending-update protocol assumes updates are index-consecutive with removed sats; the generating loops skip entries (`continue`, `None`) → over-advance drops or misapplies updates. (Same fragility class as S5, past side.) |
| S12 | MED [A-med/high] | `past_since/variant_a_inf.rs:430-454`, `:313` vs a_b | unpark guard `(not_connects \|\| below) && not_relevant` vs a_b's `\|\|` → parked betas unparked by alphas entirely below them, producing **inverted bounds** inserted into sorted state; `highest_out` not reconciled with `seq`; a_b conversely pre-selects parked candidates with the wrong interval (`relevant_interval` vs `new_interval`) → parked betas stuck forever. |
| S13 | MED [A-high] | `past_once/variant_a_b.rs:84,151,340` | Past once a_b drops the fresh `lowest` in pred-merges (future dual handles it) → low-side extensions lost; `set_max_tp(….end − 1)` under-reports by one → boundary updates quick-rejected. |
| S14 | MED [A-med] | `future_neg_until/variant_a_inf.rs:187-195` + `anti_partial_sequence.rs:76-78` | a_inf `compute_sats` lacks a_b's `(lower <= upper)` guard → inverted sats enter sorted state; `find_existing_element`'s len==1 shortcut skips containment validation and is the easiest way to feed it garbage. |
| S15 | MED [A-med] | `future_until/variant_0_b.rs:53,248` | Until`[0,0]` equal-timestamp windows: 0_b lacks a_b's zero-width escape hatch → satisfactions at earlier equal-ts positions never emitted. |
| S16 | MED [A-med] | `future_until/variant_a_inf.rs:64-71` | `insert_beta` emits when the beta's ts-uncertainty straddles the interval start (guard requires *both* bounds below `a`; the sibling `insert_alpha` path guards on `low_ts` alone) → potential premature (unsound) emission. |
| S17 | MED [V] | `satisfaction_sequence/satisfaction_sequence.rs:181` (+ 4 sibling search functions) | `(len − 1) as i64` underflows on empty vectors — debug panic (repro'd), release works only via wraparound to −1. `shared_functions.rs:71` has the safe form — near-duplicate searches diverged. |
| S18 | MED [A-high] | `anti_satisfaction_sequence.rs:138,298` | Anti-sequence `clean_up_to` never got the `trimmed`/min-update fix its non-anti sibling has → stale `self.min` skews cleaner stats; alpha/beta register different stats signals; dormant only because the caller's GC is commented out (R7). |
| S19 | MED [A-med] | all 24 `_inner_new_min_tp` copies (e.g. `future_until/variant_a_b.rs:396`, `future_eventually/overlap_free_sequence.rs:479`) | `min(prev_min, new_first)` always returns the stale old minimum → `min_tp` never rises after GC → quick-reject windows never narrow, cleaner heuristics fed stale minima. |
| S20 | LOW [A-med] | `observation_sequence.rs:784`, `past_since/variant_a_b.rs:494`, others | Frontier-index lookups index `observations[...]` unguarded where `find_index_tp` can return `len` (watermark beyond observed tps) → panic; the adjacent frontier-ts lookup *is* guarded — inconsistent trust in the same invariant. `clean_up_ts` also stops at the first gap interval (under-truncation) and its loop guard permits an OOB index. |
| S21 | MED [A-high] | `truncation_functions.rs:183-205,333-380` | The "optimized" truncation searches (currently not wired in — `place_holder_truncate` is used) are broken: absolute index added as relative offset, and a "binary search" whose midpoint `(end + (start − end))/2` reduces to `start/2`. Green-lit by tests that only pin index 0. Also a live `todo!()` in `init_truncation_function_past`. |

### 3.6 Aggregations, quantifiers, output
| # | Sev | Where | Finding |
|---|-----|-------|---------|
| G1 | HIGH [A-high] | `group_aggregations_sequence.rs:322-343` | Grouped `merge_multiple` first-element handling drops the covered part (or all) of the first overlapping interval unless perfectly aligned — timepoints vanish with their data. The no-group twin is correct. |
| G2 | HIGH [A-high] | `group_aggregations_sequence.rs:407-445` | Gap handling: `(elem_last + 1) − next_first` is backwards (underflows whenever a gap exists); fillers pushed out of order (breaks sort invariant → corrupts later binary searches); two impossible guards mean boundary gaps are never filled. |
| G3 | HIGH [A-high] | `group_aggregations_sequence.rs:528-615,665` | `merge_one`: near-boundary Point×Multiple branches attach the point's **old aggregate** to freshly-covered timepoints (must be `init(cst)`); strict-containment branches apply `add_cst` **twice** (SUM/CNT/AVG wrong; MIN/MAX mask it); `old.eq(&old)` (always true) makes a split arm dead and contaminates the uncovered suffix. |
| G4 | HIGH [V] | `aggregation_types.rs:128` | `AggrAvg::eq_dyn`: `self.count == self.count` — always true; AVG states merged on sum alone. Fix: `other.count`. |
| G5 | HIGH [A-high] | `aggregation_types.rs:22,149-183` | `AggrMed` stores a `BTreeSet` — **multiset collapsed to a set** (MED([1,1,3]) = 2 instead of 1); `extract` arithmetic panics on strings; `BTreeSet` insertion uses the panicking mixed-type `Constant::Ord`. |
| G6 | HIGH [V] | `quantifier_operator.rs:72` | Projection-dedup GC retain **polarity inverted** (`!= CleanUp::Keep`): keeps drained shells, deletes live dedup state → previously-emitted ranges re-emitted as novel (duplicates, double-counted downstream) + leak. |
| G7 | HIGH [A-high] | `operators/aggregation/aggregation.rs:88-99` | Grouped aggregation ignores `release`'s `CleanUp` return — drained groups never removed → unbounded state and per-notification full-map iteration with key clones. |
| G8 | HIGH [V] | `support_operators.rs:205-227` | `-m 2` (batched stdout): `counter` initialized to 0 and **never incremented** → nothing is ever printed, `res` grows unboundedly; no final flush either. |
| G9 | HIGH [V] | `support_operators.rs:266-276` | `partition_hashing` uses the exclusive segment boundary inclusively → boundary tp's bucket depends on the carrying range's shape → cross_product sides land on different workers → **silently lost matches with >1 worker**. |
| G10 | MED [A-med] | `filters.rs:144-157` | Missing-column behavior: RHS variable missing → `val[0]` panic; LHS missing → vacuous pass (see P5). |
| G11 | MED [A-med] | `aggregation_types.rs:92 via formula_syntax_tree.rs:193` | SUM/AVG use bare `+=` on `i64` — silent wraparound in release, panic in debug. |
| C1 | HIGH [A-high] | `src/bin/main.rs:381,258,371,502-520` | A regressing `WATERMARK` line or a data tp below the last watermark **panics the whole monitor** (`cap.downgrade`/`delayed` are unconditional) — the definitional hazard of an out-of-order source; nothing validates monotonicity. Parser aside: any unparseable line *containing* "watermark" is treated as one. |
| C2 | MED [A-high] | `src/bin/main.rs:172-199` | Default invocation (`-m 0` without `-o`) computes everything and **prints nothing**, silently; when writing, uses `write` (not `write_all`), swallows errors, and emits timepoints in HashMap order. |
| C3 | MED [V] | `src/bin/main.rs:95,53,65` + README | Flag drift: `short = "sig"` binds `-s` to the **signature file** while step is `-S`; the README's documented `-s 1` sets a bogus signature path instead of the step. New `short = "ts-samples"` silently becomes `-t`. |
| C4 | MED [V] | `src/bin/main.rs:478` + `src/types.rs:487` | New sampling path: `get_samples()` defaults to 0 (`unwrap_or(0)`), replacing the previous hardcoded 1000 — without `--tssamples` the sampled mode now samples nothing. (In the uncommitted diff.) |
| C5 | MED [V] | `src/types.rs:509,560` | `get_relational_clean_up`/`set_relational_clean_up` both alias `future_temporal_clean_up`: `--future-temporal-clean-up` is **always clobbered** by the relational value (main.rs sets them in that order), and the real `relational_clean_up` field is orphaned at its default forever. |

---

## 4. State-cleaner & GC infrastructure (building blocks)
| # | Sev | Where | Finding |
|---|-----|-------|---------|
| B1 | HIGH [V] | `temporal_state_cleaner.rs:394-398` | The **General** future cleaner computes `safe_cut_off` (interval-adjusted safe tp) but returns `new_high` (raw frontier−1) — the Special variant returns `safe_tp` correctly. Callers clean keyed α-state still inside the active `[a,b]` window → missing verdicts whenever this GC fires with `b > 0` (drives T7). |
| B2 | HIGH [V] | `temporal_state_cleaner.rs:420-421` | `(to_remove.len() / state_aggregators.len()) as f64 > threshold` — **integer division**: 0 unless every key is stale → per-key GC effectively never fires with any live key; combined with never-pruned `state_aggregators` (reset, never removed) → two leaks. |
| B3 | MED [V] | `temporal_state_cleaner.rs:223-225`, `relational_state_cleaner.rs:159-161` | GC-trigger "percentage": `(high − min/max − min) * 0.01` — precedence garbled (intended `(high−min)/(max−min)`); plus `RangeStats::mean_min` divides a sum-of-range-minima by the total element count (unit mismatch) and `sum_min == 0.0` is used as an "unset" sentinel. The adaptive-GC heuristic and all `--*-clean-up` knobs operate on meaningless numbers (soundness unaffected; tuning illusory). |
| B4 | MED [A-high] | `frontiered_notificator_with_state.rs:60-77` | `NotificatorWithMemory::highest_tp` shares the relational cleaner's two defects (no `−1`; escalates to highest-seen when one input closes) — used directly by the aggregation release sites (T4). |

---

## 5. Performance (hot paths, benchmarked in release)

**Per-event allocation & cloning**
- Every β `Multiple(s,e)` is flattened into e−s+1 timepoints and the full tuple `Vec<Constant>` **cloned per timepoint**; each insertion re-runs `merge_and_sort_ranges` over the *accumulated* results (sort per insert ⇒ O(n² log n) per batch). `past_operators.rs:288-292` and every since/until/neg rhs handler. [A-high]
- Partial-sequence structures clone every subscriber's valuation key and update stats per event **even when nothing was produced**; NegUntil `compute_beta` re-scans all resolved entries every activation with no progress cursor. (`past_since/variant_a_b.rs:133-162`, `future_until/variant_a_b.rs:286`, neg twins.) [A-high]
- `distribute`/`distribute_agg` deep-clone every tuple because the move branch is unreachable (`length == 0` can't happen) — one gratuitous clone in front of every operator. `support_operators.rs:84-93,127-137`. [A-high]
- Source operator re-derives blueprint arg lists per record (`split_fact` in the loop) with several clones per event; `let` operator clones its whole output buffer per bundle (`give_container(&mut buf.clone())` then `buf.clear()`) and `pred_args` per record. `source.rs:133-164`, `let_stream.rs:46-51`. [A-high/V]
- Result collection converts the final HashMap by cloning every verdict (`main.rs:309,428,563; verify.rs:799`) — `into_iter()` is a drop-in. [A-high]

**Algorithmic**
- `relevant_sats_*`/`relevant_seqs_*` (both past and future shared types) linear-scan sorted vectors from index 0 per subscriber per event; binary-search helpers exist in the same modules. [A-high]
- A-variants **disable** binary search wholesale (`use_binary_search_range() -> false`, `overlap_free_sequences/types.rs:601,638`) → two full linear scans per tuple per timestamp arrival. [A-high]
- `Vec::remove(0)`-style loops: `split_stash_at`/`split_ranges_at` (with an admitting TODO, `anti_satisfaction_sequence.rs:365-438`), parked-queue removals, dedup range removal (`dedup_sequence.rs:88`), plus `push + sort()` per parked insert in prev/next. [A-high]
- `ObservationSequence::insert` does up to three O(n) `Vec::insert`s per out-of-order event (~2 elements retained per tp until cleanup) — O(n²) on heavily-OOO streams, invisible on ordered benchmarks. [A-med]
- Anti-join unpark rescans the whole (never-GC'd, see R7) beta sequence per alpha. [A-high]
- Exchange partitioning hashes only the predicate **name** → single-predicate workloads get zero source parallelism regardless of `-w`. `source.rs:33-39`. [A-high]
- One `broadcast()` of the time stream **per temporal operator** (23 construction sites) instead of one shared broadcast. [A-high]
- The six `*_agg` operators have no GC at all (§T4) — memory grows linearly with the stream even for bounded intervals. [A-high]
- `verify.rs` steps the worker once per input element (unconditional trailing `worker.step()`), defeating its own batching; `interleave_watermarks` is O(W·E). [A-high]
- Plan construction clones the remaining subtree at every recursion level (`match plan.clone()`), and `Display` for plans does the same. One-shot, but quadratic on generated formulas; recursion is depth-unbounded (stack overflow on pathological nesting — also true of the parser). [A-high]

---

## 6. Broken verification & measurement tooling
These don't affect the monitor but hide its bugs and distort its published numbers:
- `verify.rs --since` is dead — `let is_since = false;` followed by a discarded `match` [V]; ~270 lines of dead interval vectors; `"Negated_Triangle"` silently mapped to `eventually()`; `_save_order` writes a hardcoded `/Users/krq770/...` path with `.unwrap()`. [A-high]
- `ts_vec_eq` compares each element **with itself** (`res[i].0 != res[i].0`) — only lengths checked. Currently unused; a trap. [V]
- `count_ahead` statistics: integer-division average, negative diffs wrapped via `as usize` (~1.8e19), asymmetric min/max sampling, output split on the letter `"A"`, duplicate-tp double counting. [A-high]
- Assert-free tests (`debugging`, `ttt`) with a stale comment documenting a bug that no longer reproduces. [A-med]
- Wrong operator names in timely profiling: until_infinite/until_agg register as "Until finite", once_agg as "Once infinite", eventually_agg as "Eventually finite"; `Display` renders `Eventually` as `Until(...)`. [A-high]

---

## 7. Code health inventory
- **Clippy (lib target): 1201 warnings, 22 deny-level errors.** Deny-level: `derive(Hash)` with manual `PartialEq` (15 types incl. `types.rs:16,202` and every sat type), `derive(Ord)` with manual `PartialOrd`, `x == x`/`x != x` self-comparisons (the G4/`ts_vec_eq` bugs), `.skip(0)` (benign type-unification idiom). Top warnings: 411× arbitrary `self: &mut Self`, 222× `.clone()` on `Copy` `TimeInterval`, 102× `&Vec<_>` parameters, 43× useless `format!`, 37× map-values iteration, 28× very-complex types, 17× non-canonical `partial_cmp` on `Ord` types, 8× same-name module-in-module.
- **`Constant` ordering is a minefield [A-high]:** `Ord::cmp` panics cross-variant while `partial_cmp` returns `None` for the same pair; NaN compares `Greater` both ways; `Decimal`/`DecimalOrInf` derive field-lexicographic `Ord` that is not numeric order. Used in `BTreeSet` (MED), sorts, and joins — combined with per-record type inference (P8), runtime panics are reachable from ordinary data.
- **Dead code shielded by `#![allow(dead_code)]`:** the whole monitorability layer (`monitorable`, `slp`, `check_let_past`), `multi_temporal()` (~270 lines, three mutually inconsistent states), `preprocess_frontier` (the fix for T4), `eventually_relevant_range_*_special`, `search_upper_bound`, a duplicate `FutureSatA` struct missing a field (`future_neg_until/overlap_free_anti_partial_sequence.rs:45-88`), `AggrDefault` with a `todo!()` bomb, `VarEquals` handling for a variant never constructed, dead `dynamic_adapting` with a stray `println!`, `constants.rs` debug machinery with zero callers.
- **Debug leftovers on hot paths:** per-line `println!("Event count …")` in the latency-measurement mode; `println!("Pipeline calls …")` in multi_temporal; commented-out `println!` scaffolding throughout the sequence modules.
- **Sentinel design hazard:** `get_raw_end()` ∞→0 (77 call sites) and `TDataTime::unwrap()` Top→0 make "forgot the guard" silently mean "zero-width" (already weaponized as T1). Prefer `Option`/`usize::MAX` semantics or guard-enforcing names.
- **`OperatorOptions::clone`** is an inherent method shadowing the `Clone` trait; `load_formula` keeps only the last line of the file (blank trailing line ⇒ empty policy) [A-high].

---

## 8. Suggested remediation order

1. **One-line, high-yield fixes (do first):** P1 implication; P3 comparison mirroring; G4 `other.count`; G6 retain polarity; G8 counter increment; G9 fencepost `−1`; C5 relational-cleanup aliases; B1 return `safe_tp`; B2 float division; R1 `lhs_key_indices`; R5 `(ts, tp)` destructure; S5 drop the extra `+= 1`; S6 `new_ind`; S7 `get(running_index)` + `pred.tp = tp`; S8 `else if lower_out`; verify.rs `--since`.
2. **The 16-copy clean_up bug pair (S3/S4)** — one mechanical fix stamped across the copies, plus a parked-staleness rule.
3. **Frontier conventions (T4, R8, B4)** — adopt the temporal cleaner's `min−1` + filter-closed-inputs everywhere (wire in `preprocess_frontier`).
4. **Interval-∞ handling (T1, T2)** — branch on `is_infinite()` before any `get_raw_end()` arithmetic; audit all 77 call sites.
5. **Merged-operator key reordering (R2, R3, R4)** — build the inverse permutation once at construction and share it between `relational` and `merged_*`.
6. **Grouped aggregation merge logic (G1–G3)** — port the no-group twin's logic; add misaligned/gap tests.
7. **Parser/plan rejection (P2, P4–P7, P12)** — make unmonitorable input an error, not a different monitor: require `eof`, word-boundary keywords, explicit brackets, arity checks, and a real error for unhandled `Expr::Not`.
8. **De-duplicate the variant lattice** — merge the four-variant × past/future copies onto the existing generic traits before making further semantic changes; the drift *is* the bug factory.
9. **Perf pass** — per-tp tuple clones + re-sort in β handlers, distribute/source clones, Entry API, binary search in `relevant_*`/A-variants, `drain` instead of `remove(0)`, shared time-stream broadcast, `into_iter` result collection.
10. **Tooling repair (§6)** so future fixes are actually verifiable.

---

## Appendix: review coverage

| Module review | Files | Notable |
|---|---|---|
| Parser & core types | types.rs, constants.rs, timeunits.rs, parser/* | P1–P13, C5, Constant ordering |
| Dataflow construction | dataflow_constructor.rs, evaluation_plan_generator.rs, type_system.rs | P4–P6, L1–L4, broadcast-per-op |
| Binaries, tools, building blocks | bin/*, tools/*, building_blocks/*, source.rs, let_stream.rs | B1–B4, C1–C4, §6 |
| Relational & merged operators | relational_operators.rs, merged_operators/* | R1–R12 |
| Temporal operators | past_operators.rs, future_operators.rs, templates | T1–T12 |
| Observation & satisfaction sequences | observation_sequence.rs, satisfaction_sequence/* | S1, S2, S17, S18 + received_tps leak |
| Overlap-free sequences | overlap_free_sequences/* | S6–S8, S10, S13, S19, S21 |
| Partial sequences (past) | partial_sequence.rs, past_since/*, past_neg_since/* | S3, S4, S9, S11, S12 |
| Partial sequences (future) | anti_partial_sequence.rs, future_until/*, future_neg_until/* | S5, S14–S16 |
| Aggregations, quantifiers, filters, support | aggregations/*, quantifiers/*, filters.rs, support_operators.rs | G1–G11 |

Method note: findings tagged [A] were produced by a focused module review that traced the relevant call paths; ~30 of the highest-severity claims (and every [V] tag) were re-verified against the source in this session, and 3 were confirmed by running throwaway repro tests. No [V] claim was refuted during verification; treat [A-med]/[A-low] items as strong leads to confirm before fixing.

---

## Addendum 2026-07-15: T11, T12, B3, C2, C3, C4 dispositions

- **T11 — FIXED.** `once_relevant_range_a_b` (and the since twin) consolidated: both now use the sound full-rescan fallback `0..tp`; unit test `fallback_tests` pins the equality. The `tp..tp` fallback skipped re-examination of stale runs in incomplete-knowledge OOO states. NOTE: the live `SINCE [2,*)` OOO failures found while proving this are NOT closed by the consolidation — they are a separate `variant_a_inf` bug (data/OpenBugs Bug 3). A third copy (`once_relevant_range_a_b_special`, agg/merged paths) still carries the old fallback — consolidate once agg formulas have differential coverage.
- **T12 — RECLASSIFIED STALE/WRONG.** The nominally inclusive `max_relevant_tp` is consumed end-exclusively everywhere (`compute_beta_neg_0` breaks on `lower >= alpha_frontier`; `past_from_to` caps at `end - 1` in all arms), so absence is never asserted at the frontier tp; ~150 adversarial runs produced zero spurious verdicts. Two NEW findings from the same testing: **T12-NEW-A** (neg_since misses verdicts under frontier jumps — OPEN, data/OpenBugs Bug 4) and **T12-NEW-B** (neg_since capability panic: downgrade bound ignored the rhs frontier — FIXED, `clean_up_notificator` now folds `rhs_frontier` in).
- **B3 — FIXED.** `RangeStats` now tracks `num_ranges` (unit-correct `mean_min/mean_max`, `Option` API, no `0.0` sentinel); both cleaners compute the intended normalized fraction `(elapsed − mean_min)/(mean_max − mean_min)` clamped to [0,1] with degenerate-range handling; adaptive threshold capped at 0.95 (liveness). Dead `variance_*`/`stddev_*` removed. Defaults kept at 0.1/0.025 — validated by same-session A/B: in-order ONCE+EVENTUALLY 100K run went 2.29s/768MB → 1.72s/292MB (−25% time, −62% peak RSS); OOO and verify-path configs flat; no gate regressed.
- **C2 — FIXED.** `-m 0` without `-o` now falls back to stdout with a stderr note (was: silent nothing); file writes use `write_all` with surfaced IO errors; output sorted by timepoint (deterministic).
- **C3 — FIXED.** All shorts explicit (`-s` = sig-file kept for compatibility, step remains `-S`); nonexistent signature path warns with a flag-mix-up hint; README flag table and case-study commands corrected to match the binary.
- **C4 — FIXED.** `get_samples()` default restored to 1000 (git archaeology: regression introduced in d8cd2e8b when the hardcoded `n=1000` became `unwrap_or(0)`).
