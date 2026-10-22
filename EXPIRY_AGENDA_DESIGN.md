# FINAL DESIGN: expiry agenda ("hot-key index") for `once_finite`

> Since this design, the index is `KeyAgenda` (`src/state/agenda.rs`), which
> every operator with a time-path agenda keeps with its states in a
> `KeyedStore` (`src/state/store.rs`). The `key_index` and `hot_scratch` of the
> code below are gone: the walks read the agenda in place, and
> `src/state/legacy.rs` keeps one frozen copy of each walk shape as the
> oracle of the tests. The code's `AGENDA_EDGE_UNBOUNDED` is `UNBANDED_SLOT`
> of `src/state/agenda.rs` now.

Repo: `/Users/krq770/CLionProjects/timelymon`. Scope: exactly two production files plus two 6-line accessor hunks and test plumbing. Gate: canonical `(tp, tuple)`-multiset equality with the current implementation, on every mode of every harness.

## 0. Decision record (judges' base + accepted grafts)

**Architecture (both judges):** the task's literal `BTreeMap<TS, SmallVec<Key>>` window-edge agenda with a refcounted active set is rejected for the event-time role. Four code-grounded reasons, unanimous across readers and judges: (i) parked a>0 betas have no computable ts edges at insert time (`variant_a_b.rs:42-50`, `park_a_b_generic` at `shared_logic.rs:187-204`); (ii) time events regress in both tp and ts (raw line-order feed, `main.rs:326-360`; `admit_fact` is tp-only, `:764-780`), so monotone edge-popping is unsound; (iii) the a>0 T11 `Some(0..tp)` full-rescan fallback and the `build_range` stretch have no edge-event analogue and skipping them has historically produced confirmed missing AND spurious verdicts (`past_shared_functionalities.rs:34-55`); (iv) the a=0 `None` skip-all must be reproduced, not re-derived. The TS-keyed structure survives only as the deferred GC follow-up (Section 5.4).

**Base:** Design 1's std-only threshold index, `BTreeSet<(usize, Vec<Constant>)>`, one entry per key, wholesale rebuild after GC (judge 2's base; judge 1's simplicity grafts: no `smallvec` (not in Cargo.toml, verified), no `Rc`, no tombstones, no new component module).

**Graft A (both judges, from Design 3):** factor `range_generic`'s empty/fast-reject prefix into `band_rejects`, and derive both the operator-level skip predicate and the index slot (`band_edge`) from that same code. The skip lemma becomes same-code-by-construction instead of a mirrored copy.

**Graft B (judge 2, from Design 3):** `cut == 0` direct-iteration fast path for the T11 fallback and the a=0 only-lower arm (no key clones on full rescans).

**Graft C (judge 1 core, from Design 2):** the seed-repair rule, kept permanently (~15 lines). It makes the RangeStats/GC trajectory bit-identical, so whole-run equivalence is a state induction and no GC-timing-neutrality lemma is load-bearing. Judge 2's fragility objection (coupling to FastMap layout determinism) is answered three ways: the heartbeat stays as liveness insurance (Graft D), the frozen-window fallback lemma is written into a comment as PO-11, and the GC-trajectory counter diff (Graft E) empirically detects any determinism break.

**Graft D (judge 1, from Design 1):** the heartbeat, provably a stats no-op while seed-repair exists (PO-9), prevents Design 3's verified starvation failure (`temporal_state_cleaner.rs:222-227`: empty means imply the verdict is false forever) if seed-repair is ever removed.

**Graft E (judge 2):** debug exhaustive under-collection audit, cfg-gated shadow oracle, feature-gated GC-trajectory counters for the A/B gate.

**Explicitly deferred:** Design 3's generic `ExpiryAgenda` component (multi-edge, `pop_expired`, `min_edge`), the exit-edge TS agenda for GC, and any change to the merged/since/agg surfaces.

---

## 1. Data structures added (exact types, exact locations)

**1a. Free functions + constant**, `src/operators/data_structures/overlap_free_sequences/past_once/shared_functionalities.rs`, directly above `range_generic` (currently `:8`):

```rust
/// A band whose bounds are not both resolved can never be skipped by the agenda.
pub const AGENDA_EDGE_UNBOUNDED: usize = usize::MAX;

/// The exact empty/fast-reject prefix of `range_generic`, factored out so the
/// operator-level agenda skip predicate and the in-structure fast path are the
/// same code. `true` => `range_generic(lower, upper, v, min_opt, max_opt)`
/// returns `(None, None)` without reading any element.
#[inline]
pub fn band_rejects<T>(
    v: &[T],
    min_opt: Option<usize>,
    max_opt: Option<usize>,
    lower: usize,
    upper: usize,
) -> bool {
    if v.is_empty() {
        return true;
    }
    if let (Some(min_val), Some(max_val)) = (min_opt, max_opt) {
        upper < min_val || lower > max_val
    } else {
        false
    }
}

/// Agenda index slot matching `band_rejects`: an E such that every range with
/// `lower > E` is rejected. Empty band => 0; unresolved bounds => unbounded.
#[inline]
pub fn band_edge<T>(v: &[T], min_opt: Option<usize>, max_opt: Option<usize>) -> usize {
    if v.is_empty() {
        return 0;
    }
    match (min_opt, max_opt) {
        (Some(_), Some(mx)) => mx,
        _ => AGENDA_EDGE_UNBOUNDED,
    }
}
```

and `range_generic`'s prefix (`:15-23`) is REPLACED by:

```rust
    if band_rejects(betas, min_opt, max_opt, lower, upper) {
        return (None, None);
    }
```

(`&Vec<T>` coerces to `&[T]`; no trait bound needed; behavior-preserving refactor, PO-1.)

**1b. Two defaulted trait methods**, `src/operators/data_structures/overlap_free_sequences/past_once/overlap_free_sequence.rs`, inside `trait OverlapFreeSequencesPast` (`:35-55`, after `min_max_len`), with `&self` receivers:

```rust
    /// Relevance ceiling in the same tp axis as `update`'s relevant range.
    /// Contract (PO-3): if band_reject(l, u) is false for any l..u, then
    /// agenda_edge() >= l. Default keeps non-opted-in implementors in every
    /// candidate set (exact full-sweep behavior).
    fn agenda_edge(&self) -> usize {
        AGENDA_EDGE_UNBOUNDED
    }
    /// True ONLY if update(_, l..u) is guaranteed to take its immediate
    /// empty-return path: no mutation, no emission (PO-2). Must be the same
    /// code as the structure's own range_generic prefix. Default never skips.
    /// Any impl that adds a key-state vector MUST fold its band in here and in
    /// agenda_edge, or once_finite's agenda silently under-selects.
    fn band_reject(&self, _lower: usize, _upper: usize) -> bool {
        false
    }
```

Overrides, ONLY for the two variants `once_finite` can construct (`init_past_once_body!`, `:59-101`):

`impl OverlapFreeSequencesPast for BetaSatisfaction0` (block at ~`:214`):
```rust
    fn agenda_edge(&self) -> usize {
        band_edge(&self.satisfactions, self.min_tp, self.max_tp)
    }
    fn band_reject(&self, lower: usize, upper: usize) -> bool {
        band_rejects(&self.satisfactions, self.min_tp, self.max_tp, lower, upper)
    }
```

`impl OverlapFreeSequencesPast for BetaSatisfactionA` (block at ~`:312`):
```rust
    fn agenda_edge(&self) -> usize {
        band_edge(&self.satisfactions, self.min_tp, self.max_tp).max(band_edge(
            &self.parked,
            self.min_tp_parked,
            self.max_tp_parked,
        ))
    }
    fn band_reject(&self, lower: usize, upper: usize) -> bool {
        band_rejects(&self.satisfactions, self.min_tp, self.max_tp, lower, upper)
            && band_rejects(&self.parked, self.min_tp_parked, self.max_tp_parked, lower, upper)
    }
```

The A-variant conjunction mirrors `update_variant_a_b`'s all-four-None early return (`variant_a_b.rs:168-171`) exactly. `BetaSatisfaction0Inf`, `BetaSatisfactionAInf`, `PrevSatisfactionsGeneral`: no change, defaults apply (never skipped, byte-identical everywhere else).

**1c. Two O(1) accessors.** `src/building_blocks/stats_data_structures/range_stats.rs` (after `update_range`, ~`:155`):
```rust
    /// True iff no range is tracked (fresh or just reset): the next
    /// update_range/insert_range call will SEED via add_range.
    pub fn is_empty(&self) -> bool {
        self.num_ranges == 0
    }
```
`src/building_blocks/state_cleaner_data_structures/temporal_state_cleaner.rs` (next to `insert_range`, ~`:85`):
```rust
    /// True iff the aggregator is fresh/reset (range_stats num_ranges == 0
    /// seeding branch). Consumed by once_finite's seed-repair; keep the two
    /// cross-referenced.
    pub fn is_reset(&self) -> bool {
        self.state_aggregator.is_empty()
    }
```

**1d. Operator-local index**, `src/operators/past_temporal/past_operators.rs`, directly after the `betas` declaration (`:1296-1297`), captured by the same move-closure chain; plus `use std::collections::BTreeSet;` at file top:

```rust
        // Hot-key index. Invariant I1: exactly the keys of `betas`, each in
        // exactly one slot, at slot value == its current agenda_edge().
        let mut key_index: BTreeSet<(usize, Vec<Constant>)> = BTreeSet::new();
        let mut hot_scratch: Vec<(usize, Vec<Constant>)> = Vec::new();
```

No new modules, no new crates, no `Rc`, no `SmallVec`.

---

## 2. Scheduling rules (every site that writes the index)

**Ts-derivation: none, deliberately.** Index slots are pure functions of CURRENT key state in beta-anchor/output-tp space (`agenda_edge`), never of any timestamp. Parked betas are indexed through `max_tp_parked` (anchor tp, set at park time from the tp itself, `shared_logic.rs:194-195`); their unknown ts is never consulted.

**Guard against scheduling below the swept frontier: structurally vacuous.** There is no swept cursor, no destructive pop, and no deferred work: queries are non-destructive suffix lookups against the live index, and every event's full effect happens inside its own activation. An OOO time event with a low window simply issues a low-`lo` query. The only monotone quantity in the operator (the min-frontier) is used exactly where today's code uses it (GC gate `:1434-1437`, cap downgrade `:1451-1457`), both untouched.

Write sites (exhaustive; PO-4 audits that no other site mutates key state):

- **S1, data handler** (`:1381-1403`): before the `insert_beta` loop snapshot `old_u = Some(beta_sats.agenda_edge())` for existing keys, `None` for new; after the loop and the existing `update_range`, compute `new_u = beta_sats.agenda_edge()`; new key: `key_index.insert((new_u, tuple.clone()))`; existing key: move slot iff `old_u != Some(new_u)`. Covers parked insertion (slot = parked anchor max) and resolved insertion (slot = reach end) alike.
- **S2, time handler**: after each processed candidate's `update()`, recompute `agenda_edge()` and move the slot iff changed. Recompute, never derive: slots are NOT assumed monotone (a full unpark empties the parked band while raising `max_tp`; under a corrupted non-monotone-ts log a slot could shrink; the recompute is correct regardless).
- **S3, GC firing** (`:1438-1440`): after `betas.retain(...)`, clear and rebuild the whole index from survivors. This absorbs every clean-up state edit (min recomputed, max stale-high, a_b sats-cleared-keep-parked, whole-key removal) in one stroke and eliminates the deletion-bookkeeping bug class. O(keys log keys) inside a block already O(keys log obs).
- **S4**: there are no other sites. Keys enter `betas` only at `:1382-1387`, leave only via retain `:1438-1440`; `insert_beta`/`update`/`clean_up` are the only key mutators; `obs_seq` queries never mutate beta structures (`observation_sequence.rs:506-515`; locate fns take `&self`, `:623`, `:639`).

---

## 3. Time-handler algorithm (replaces `betas.iter_mut()` at `:1359-1370`)

Everything before the sweep is unchanged: `register_time`, the `TimePoint` guard, `notifier`/`time_notifier` registrations, `obs_seq.insert(tp, ts)`, the `lower`/`upper` computation (`:1339-1354`), and the `once_relevant_range` call itself (`:1356-1357`, selector functions untouched, they are shared with the since family, the once aggs, and every merged operator).

**Step 0, `None` arm (a=0 only; a>0 provably never returns `None`):** do nothing. No enumeration, no heartbeat, no seed-repair. Byte-identical to today's total skip, reproducing the load-bearing asymmetry rather than judging it.

**Step 1, seed-repair** (on `Some(relevant_range)`, with `lo = relevant_range.start`, `hi = relevant_range.end`):

```rust
        let mut seed_front: Option<Vec<Constant>> = None;
        if state_cleaner.is_reset() {
            // Reproduce the full sweep's post-reset RangeStats seeding exactly:
            // the sweep's first update_range after reset_special seeds add_range
            // with the FIRST FastMap-iterated key's triple (range_stats.rs:133-140,
            // exactly one key seeds; verified). FastMap iteration is fixed-seed
            // deterministic (fast_hash.rs) and both runs perform the identical
            // map op sequence, so k0 is the same key the sweep would visit first.
            // FALLBACK if that determinism is ever lost: GC cadence drifts but
            // stays emission-neutral (frozen-window lemma, PO-11).
            if let Some((k0, s0)) = betas.iter_mut().next() {
                if s0.band_reject(lo, hi) {
                    // sweep: update_range(old == new) on unmutated k0 seeds with
                    // its unchanged triple == insert_range (both are add_range,
                    // temporal_state_cleaner.rs:81-84 / range_stats.rs:133-140)
                    let (m, mx, n) = s0.min_max_len();
                    state_cleaner.insert_range(m, mx, n);
                } else {
                    seed_front = Some(k0.clone());
                }
            }
        }
```

**Step 2a, `lo == 0` fast path** (the a>0 T11 `Some(0..tp)` fallback and the a=0 only-lower `0..x+1` arm): direct `betas.iter_mut()` in FastMap order (`k0` first, so `seed_front` is satisfied automatically and stays unused):

```rust
        if lo == 0 {
            betas.iter_mut().for_each(|(tup, beta_sats)| {
                if beta_sats.band_reject(lo, hi) {
                    return; // provably update()'s empty path (PO-2); unmutated
                }
                let old_u = beta_sats.agenda_edge();
                let (old_min, old_max, old_n) = beta_sats.min_max_len();
                let vals = beta_sats.update(&mut obs_seq, relevant_range.clone());
                let (new_min, new_max, new_n) = beta_sats.min_max_len();
                state_cleaner.update_range(old_min, old_max, new_min, new_max, old_n, new_n);
                let new_u = beta_sats.agenda_edge();
                if new_u != old_u {
                    key_index.remove(&(old_u, tup.clone()));
                    key_index.insert((new_u, tup.clone()));
                }
                if !vals.is_empty() {
                    ranges_to_result(tup.clone(), vals, &mut results);
                }
            });
        }
```

The T11 full rescan is reproduced by construction (every key visited or provably-no-op skipped), with zero key clones on the fallback path.

**Step 2b, indexed path (`lo > 0`):**

```rust
        else {
            hot_scratch.clear();
            hot_scratch.extend(key_index.range((lo, Vec::new())..).cloned());
            if let Some(k0) = seed_front {
                // superset lemma (PO-3) guarantees k0 was collected
                if let Some(pos) = hot_scratch.iter().position(|(_, k)| *k == k0) {
                    hot_scratch.swap(0, pos); // k0's own update_range seeds first
                } else {
                    debug_assert!(false, "seed key not collected (PO-3)");
                }
            }
            #[cfg(debug_assertions)]
            {
                // Exhaustive under-collection audit (PO-3).
                let cand: std::collections::HashSet<&Vec<Constant>> =
                    hot_scratch.iter().map(|(_, k)| k).collect();
                for (tup, beta) in betas.iter() {
                    debug_assert!(
                        cand.contains(tup) || beta.band_reject(lo, hi),
                        "expiry agenda under-collected a key"
                    );
                }
            }
            // GC-liveness heartbeat: a stats no-op while seed-repair exists
            // (PO-9); insurance if seed-repair is ever removed.
            if hot_scratch.is_empty() {
                if let Some((_, tup)) = key_index.iter().next().cloned() {
                    let beta_sats = betas.get_mut(&tup).unwrap();
                    let (mn, mx, n) = beta_sats.min_max_len();
                    state_cleaner.update_range(mn, mx, mn, mx, n, n);
                }
            }
            for (slot_u, tup) in hot_scratch.drain(..) {
                let beta_sats = betas.get_mut(&tup).unwrap();
                if beta_sats.band_reject(lo, hi) {
                    continue; // exact two-sided re-check; unmutated, slot stays
                }
                let (old_min, old_max, old_n) = beta_sats.min_max_len();
                let vals = beta_sats.update(&mut obs_seq, relevant_range.clone());
                let (new_min, new_max, new_n) = beta_sats.min_max_len();
                state_cleaner.update_range(old_min, old_max, new_min, new_max, old_n, new_n);
                let new_u = beta_sats.agenda_edge();
                if new_u != slot_u {
                    key_index.remove(&(slot_u, tup.clone()));
                    key_index.insert((new_u, tup.clone()));
                }
                if !vals.is_empty() {
                    ranges_to_result(tup, vals, &mut results);
                }
            }
        }
```

Notes an implementer must not second-guess:
- `range((lo, Vec::new())..)` is INCLUSIVE at `lo`, matching the fast-reject's strict `lower > max_val` (equality is not rejected and must be enumerated). `Vec::new()` is the minimum second component.
- `band_reject(lo, hi)` receives exactly the arguments `update()` forwards to `range_generic`: verified, `update_variant_0_b` passes `(relevant_tp.start, relevant_tp.end)` (`variant_0_b.rs:44-49`), `update_variant_a_b` likewise for both bands (`variant_a_b.rs:153-166`).
- The per-key body is verbatim today's body; only the iteration source and the two-line slot move differ. The a>0 `build_range` stretch, the boundary-run quirks (`shared_functionalities.rs:45-69`), and unparking all execute inside the identical `update()` on enumerated keys.
- Per-event processing stays inside `for_each_time`, so event N's mutations (including slot moves) are indexed before event N+1's query, mirroring the sweep's event-serial semantics.
- Shadow oracle (test builds only, Section 8 V1/V6): in `#[cfg(any(test, feature = "agenda_shadow"))]` builds the handler additionally records processed keys in a `HashSet<Vec<Constant>>` and, after the loop, runs `update()` on every unprocessed key, asserting `vals.is_empty()` and unchanged `(min_max_len, agenda_edge)` snapshots. In such builds skipped keys thus execute exactly the old sweep, so even a predicate bug cannot silently change test emissions before the assert fires.

**Activation-end tripwire** (debug builds, after the EOS check):

```rust
        #[cfg(debug_assertions)]
        {
            debug_assert_eq!(key_index.len(), betas.len(), "I1 size desync");
            for (tup, beta) in betas.iter() {
                debug_assert!(
                    key_index.contains(&(beta.agenda_edge(), tup.clone())),
                    "I1 slot desync"
                );
            }
        }
```

---

## 4. Immediate-emission path for late betas: unchanged, and why

The data handler (`:1375-1405`) keeps its exact flow: `minimal_beta_cap.register_capability(time.delayed(&TimePoint(tp + off_set), 0))` FIRST (`:1378-1379`), key creation via `init_overlap_free_past_once` (`:1382-1387`), `flatten_transmission_ranges` + per-tp `insert_beta` (`:1391-1394`), the `min_max_len`/`update_range` bracket, `ranges_to_result`. The ONLY addition is the S1 index upsert (Section 2) after the bracket.

No agenda involvement is needed because:
1. A late beta whose window already covers swept tps gets its retroactive reach computed at insert time straight from `obs_seq` with immediate delta emission (`variant_0_b.rs:15-36`, `variant_a_b.rs:13-96`), in the same activation, under the message's own capability. There is no scheduled edge that could sit "below the cursor"; the failure mode is structurally absent.
2. A beta at tp whose time event was consumed earlier in the SAME activation (time drains before data, `:1339` vs `:1375`) is not covered by that event's sweep TODAY either; its tp output comes from `insert_beta`. Handler order and code are unchanged, so behavior is identical; the S1 upsert makes the key visible to the NEXT time event's query, which is necessarily a later activation or a later event in this one.
3. Parked a>0 betas (unresolved ts) emit nothing at insert (`park_a_b_generic` returns `vec![]`) and are indexed via their parked-anchor band; unparking happens inside `update()` on keys the query enumerates (PO-3 covers the parked band), including via the `lo == 0` fallback path, exactly as today.

---

## 5. state_cleaner / GC treatment

**5.1 What is skipped and its exact consequence.** Skipped keys lose only their `update_range(old == new)` calls. With seed-repair, the consequence is NIL for every consumed statistic: post-seed, such calls are zero-delta for `n`, `num_ranges`, `sum_min`, `sum_max`, `sum_min_sq`, `sum_max_sq` (`range_stats.rs:142-153`); the single post-reset seeding call is reproduced by the same key with the same triple (PO-6); data-handler `update_range` and `clean_up`'s own `insert_range` reseeds (`overlap_free_sequence.rs:473-474`, `:561-562`) are unchanged code. The ONLY divergent fields are `global_min`/`global_max`, which have zero readers outside `range_stats.rs` (grep-verified by both judges). Therefore `verdict_range_stats` verdicts, `notified_until` burns (`temporal_state_cleaner.rs:170-181`), `reset_special` timings, `betas.retain` firings, `obs_seq.clean_up_ts` timings, and `dynamic_adapting` inputs (fed only by the unchanged retain, `register_remove/modified/nothing`) are bit-identical. Whole-run per-key state identity follows by induction (PO-8); no GC-timing-neutrality lemma is load-bearing.

**5.2 GC block.** `highest_tp_to_clean_up_past` gate, `betas.retain`, the `Literal` gate on `obs_seq.clean_up_ts(frontier_ts - (b+1))`, and `dynamic_adapting` (`:1434-1449`) are untouched. The one addition is the S3 wholesale rebuild after retain:

```rust
                        key_index.clear();
                        for (tup, beta) in betas.iter() {
                            key_index.insert((beta.agenda_edge(), tup.clone()));
                        }
```

Beta-GC and ts-GC keep their existing freedom to advance out of lockstep; the index carries no ts-derived values, so `obs_seq` truncation cannot orphan it.

**5.3 Heartbeat.** Indexed path only, fires only when the query is empty and the index is not; issues one `update_range(old == new)` on the min-slot key. Provably a no-op on the trajectory while seed-repair exists (PO-9); kept as insurance.

**5.4 Deferred follow-up (exit-edge-driven GC), NOT in this pilot.** A second, TS-axis structure (`BTreeMap<TS, Vec<Key>>` over `max(ts_b + b + 1)` per key) popped destructively against the monotone frontier could replace `verdict_range_stats` as the retain trigger. Hard requirements recorded for that design: entries must CARRY their ts (after `clean_up_ts`, `locate_bin`'s miss falls to the last segment, so `obs_seq` cannot answer ts(tp) for dropped tps); keys with non-empty `parked` are unGCable (matches `clean_up_a_b`'s keep-while-parked rule); the agenda must purge in lockstep with `retain`; and the gate must consciously move from byte-identity to a neutrality argument. Out of scope now.

---

## 6. EOS

Untouched, zero diff: the emission block (`:1407-1432`, single session at `min(minimal_beta_cap, cap).delayed(TimePoint(lowest_tp))`, `minimal_beta_cap.reset()`), the downgrade discipline (`:1451-1457`), and the `cap = None` rule (`:1459-1464`). The design defers no work across activations and the agenda stores no verdicts, so there is nothing to flush: after time-EOS the `TimePoint` guard (`:1341`) never matches again, the index is only maintained (data handler) and never queried, and all remaining emissions are data-driven and self-covered by `minimal_beta_cap` exactly as today. The Bug 7/8 invariant (emissions never outrun the held capability) is inherited, not re-proven. Hard constraint on successors: any future change that batches or defers hot-key work across activations re-opens that class and must re-prove the envelope.

---

## 7. Proof obligations (ordered review checklist)

1. **PO-1 Refactor preservation:** `band_rejects` is condition-for-condition the old `range_generic` prefix (`shared_functionalities.rs:15-23`: `is_empty`, then both-`Some` with `upper < min || lower > max`). Discharge: side-by-side diff; existing `range_generic` tests; new property test (V1).
2. **PO-2 Skip-safety:** `band_reject(l, u)` true implies `update(_, l..u)` returns `vec![]` with zero mutation. Discharge: post-refactor `band_rejects` IS the prefix; `update_variant_0_b`'s else arm at `variant_0_b.rs:44-55` and `update_variant_a_b`'s all-four-None return at `variant_a_b.rs:168-171` precede every write; both forward exactly `(relevant_tp.start, relevant_tp.end)` (verified `variant_0_b.rs:44-49`, `variant_a_b.rs:153-166`); `range_generic` is pure. Test: shadow oracle (V1, V6).
3. **PO-3 Superset lemma:** `!band_reject(lo, hi)` implies `agenda_edge() >= lo`. Case split: the non-rejecting band is non-empty; bounds not both `Some` gives `band_edge = MAX`; both `Some` gives `lo <= max = band_edge <= agenda_edge`. The boundary-run quirks (`shared_functionalities.rs:45-69`) are reachable only past the prefix, i.e. on enumerated keys running identical code. Test: per-event debug audit (Hunk in Step 2b) across the whole suite.
4. **PO-4 Invariant I1** (index = betas keys, slot = current `agenda_edge` at every query): established by S1, maintained by S2's recompute-and-move (no monotonicity assumed), restored by S3's rebuild; mutation-site closure per Section 2 S4 (grep `past_operators.rs:1287-1470` for trait calls; `observation_sequence.rs:506-515`, `:623`, `:639` for query purity). Test: activation-end tripwire.
5. **PO-5 Field pairing** (non-empty band implies both bounds `Some`; effectiveness only, the `MAX` arm makes PO-2/3 unconditional): `insert_variant_0_b:22-23`, `once_insert_a_b` (`variant_a_b.rs:52-53`), `park_a_b_generic` (`shared_logic.rs:194-195`), unpark reset only on empty (`shared_logic.rs:230-233`), clean-up recompute (`new_min_tp_0/a`, `shared_logic.rs:247-263`).
6. **PO-6 Seed identity:** (a) FastMap is fixed-seed and documented deterministic across runs (`fast_hash.rs` header + `SEED = 0x517cc1b727220a95`; `past_operators.rs:2` aliases it as `HashMap`), and both runs perform identical map op sequences, so `betas.iter().next()` agrees; (b) `insert_range` is exactly `add_range` (`temporal_state_cleaner.rs:81-84`) and `update_range` with `num_ranges == 0` is exactly `add_range(new)` then return (`range_stats.rs:133-140`, verified: exactly ONE key seeds per reset); unmutated `k0` has new == old triple; mutated `k0` is front-moved so its own `update_range` seeds with its new triple, as in the sweep.
7. **PO-7 Stats-trajectory identity:** by PO-2 skipped keys are unmutated, so omitted calls were zero-delta (post-seed); by PO-6 the seed matches; data-handler and clean-up stats calls are unchanged code; heartbeat is old == new post-seed. All verdict-consumed fields equal at every `highest_tp_to_clean_up_past` evaluation; only `global_min`/`global_max` diverge (consumerless). Consequence: identical GC verdicts, `notified_until`, resets, retain and `clean_up_ts` firings, `dynamic_adapting` inputs. Test: V4 counter diff.
8. **PO-8 Whole-run induction / emission identity:** per activation with identical entry state, the processed set is exactly the sweep's non-no-op set with verbatim bodies (identical mutations to betas, `obs_seq`, `results`), plus PO-7; hence identical exit state, identical `results` content, identical `lowest_tp` (order-invariant min), identical capability choice, downgrade sequence, EOS. Caveat to state in the PR: within-container tuple ORDER may permute (results-map insertion order differs), the gate is the canonical `(tp, tuple)` multiset; per-valuation range vectors are byte-identical.
9. **PO-9 Heartbeat no-op:** it runs only after Step 1 has ensured `num_ranges > 0` (any `Some`-range event with non-empty betas seeds first), where `update_range(old == new)` changes only `global_min`/`global_max` (consumerless).
10. **PO-10 Untouched-surface audit:** zero diff to `once_relevant_range_0_b/_a_b` and every `*_special` selector (shared with since family `:164`, `:396-398`, `:639-641`, `:891-893`, `once_agg :1631-1639`, `once_agg_let_past :1810-1817`, merged join/union/anti-join/multi-temporal), the emission block, capability creation/downgrade/EOS, `minimal_beta_cap` registration order, `summary`/`off_set`, and all non-overridden trait impls.
11. **PO-11 Fallback frozen-window lemma** (documented in the seed-repair comment; NOT load-bearing while PO-6 holds): should GC timing ever drift (e.g. FastMap layout change), firing at any frontier-derived bound is emission-neutral because runs with `beta_ts + b < frontier_ts` cannot gain reach (future alphas have `ts >= frontier_ts` under the ts-monotonicity the code already leans on, `variant_a_b.rs:79-89`; production-unchecked, `verify.rs:704-730` is harness-only) and `clean_up_ts` drops only literals reachable from expired windows.
12. **PO-12 Test-assertion hygiene:** audit `once_test.rs` and harness comparisons for anything diffing raw output line order or asserting state sizes/cleanup counts; with seed-repair none should flip, and any that do indicate a PO-6/7 violation, not a tolerable drift.

---

## 8. Verification battery (strictly sequential, only after the currently running battery finishes; gate = canonical (tp,tuple)-multiset, never verify.rs internals alone)

- **V1 Unit, both profiles:** `cargo test 'operators::past_temporal::past_temporal_test::once_test'` (debug: tripwire + under-collection audit + shadow oracle armed, turning all 12 existing tests including `property_once_special` `:116/:187/:268/:302` and the reorder/duplicates family `:945-:1404` into skip-safety proofs) and `cargo test --release 'operators::past_temporal::past_temporal_test::once_test'`. Plus the new `band_rejects`/`band_edge` property test in the `range_generic` test module (randomized layouts, `None` combinations, `(lower, upper)` grids: assert `band_rejects` equals the inlined old prefix, and `!band_rejects` implies `band_edge >= lower`). Run the since/prev past suites once (trait defaults must not disturb them).
- **V2 New targeted scenarios in `once_test.rs`:** key created in the same activation as its tp's time event; key recreated after GC removal; a>0 trace with permanent T11 fallback (every early event `a > ts`); parked-then-late-unpark; exact boundary ties `ts(tp) - ts(beta) == a` and `== b`; duplicate ts for one tp; all against the naive oracle.
- **V3 A/B byte gate:** build base-commit `verify` + `timelymon` in a separate worktree (plus the V4 counters commit on both sides); capture `--replay-order` files; compare canonical multisets. Commands: `./target/release/verify --formula '((ONCE [0,10) A(a,b)) AND B(b,c)) AND (ONCE [0,10) C(c,d))' --sig data/Linear/sig.sig --log data/Linear/100K100TS.csv --modes in-order,reverse,ooo-epoch,ooo-tuple,delay --runs 3 --seed 1000 --worker 6 --keep-going`; same with `ONCE [2,10)` (a>0: T11 fallback, parked, unpark, stretch under OOO); bare `'ONCE [2,6] A(x,y)'` and boundary `[0,0]`/`[1,1]` on small traces with `--step-batch 1`.
- **V4 GC-trajectory counter diff** (feature `gc_trace`, ~20 LOC of counters: gate evaluations, verdicts fired, resets, retain removed/modified/nothing, `clean_up_ts` calls, dumped at EOS): old vs new on the ooo-tuple/ooo-epoch traces must be byte-identical (empirically discharges PO-6/7).
- **V5** `python3 baseline.py --runs 3 --seed 1000 --workers 6`: all 21 rows PASS, specifically `once_0b/once_ab/once_0inf/once_ainf/once_agg_ab` (the inf/agg rows double as untouched-sibling non-regression).
- **V6** `python3 tools/differential_soak.py --traces N --runs N --seed S` (`once_join` hits a>0; `agg_once` guards the untouched agg path); one run with the timelymon side built with `--features agenda_shadow`.
- **V7** `python3 tools/merged_soak.py --traces N --runs N --seed S` (lane B's unfused side exercises `once_finite`; lane A proves merged operators untouched).
- **V8** `zsh tools/regression_replays.sh` (18 checks incl. `bug5a-once-agg-replay`; its exit-nonzero-on-hang property also guards against BTreeSet-loop livelock).
- **V9 Liveness synthetics:** long time-only tail after last data tuple (a>0): GC still fires and `obs_seq` truncates during the tail (V4 counters); all-keys-expired mid-trace: retain eventually drops them.
- **V10 Perf (the point):** `--perf-only` A/B on `data/Linear/100K100TS.csv` with a high-cardinality-key ONCE formula (expect time-event cost O(hot) instead of O(keys)); confirm no meaningful regression on single-hot-key a>0 and on T11-heavy OOO traces (fallback path is the old sweep plus O(1) `band_reject` per key).

---

## 9. LOC estimate per hunk

| Hunk | File | LOC |
|---|---|---|
| H1 `band_rejects`/`band_edge` + const + prefix replacement | `past_once/shared_functionalities.rs` | +40 / -9 |
| H1t property test | same file, test module | +45 |
| H2 trait methods + 2 impls + imports | `past_once/overlap_free_sequence.rs` | +42 |
| H3 `RangeStats::is_empty` | `range_stats.rs` | +6 |
| H4 `TemporalStateCleanerSpecial::is_reset` | `temporal_state_cleaner.rs` | +6 |
| H5 index/scratch decls + `BTreeSet` import | `past_operators.rs` | +7 |
| H6 time-handler replacement (seed-repair 15, fast path 25, indexed path 40, audit 12, heartbeat 8) | `past_operators.rs:1356-1371` | +105 / -16 |
| H7 data-handler edge maintenance | `past_operators.rs:1381-1403` | +18 |
| H8 GC rebuild | `past_operators.rs:1438-1440` | +8 |
| H9 activation-end tripwire | `past_operators.rs` | +12 |
| H10 shadow oracle helper + processed-set cfg lines | `past_operators.rs` | +35 |
| H11 `gc_trace` counters + EOS dump | `past_operators.rs` | +20 |
| H12 features | `Cargo.toml` | +3 |
| H13 new test scenarios (V2) | `once_test.rs` | +150 |

Core production diff ~250 LOC across 5 files (2 substantive); test/instrumentation ~265 LOC. No new crates, no new modules, no changes to shared selectors, merged operators, the since family, capabilities, or emission code.
---

## Wave 3 outcome: excluded sweeps and the `set_max_tp` finding

**Excluded, permanently.** `once_infinite` and the infinite arms of the agg
operators are EXCLUDE-PERMANENT: their per-tp per-key work *is* the output, not
stale rescanning, so every correct skip predicate is identically false, and the
`[a,inf)` path additionally mutates state before its `init` bail, which no
zero-mutation predicate can precede. The fix would be the lazy open-range
emission redesign already realised as `BetaSatisfaction0InfLazyJoin` on the
fused merged path; it does not transfer, because that impl is admissible only
where the consumer *probes*, while standalone `once_infinite` emits directly as
verdicts. Lifting it needs the transmission protocol to accept open-ended
verdict ranges — tracked separately, not an agenda item. Full rationale lives as
a doc comment above `fn once_infinite`.

**Excluded, by measurement (the Wave 3 surprise).** `once_agg` and
`once_agg_let_past` were implemented, measured, and then REVERTED. They call
`set_max_tp(max(highest_tp, ...))` in their data handler, which raises every
receiving key's ceiling to the GLOBAL highest timepoint, making the band
predicate `lower > max_tp` vacuous by construction. Instrumented on Nokia 250K:
**0 keys skipped out of 235,216,840 key-visits**, and the index maintenance
alone cost 2.7x (22.6s -> 61.8s). The plain `once_finite` has no such call,
which is exactly why the identical agenda wins 44x there on the same data.
Lesson for future waves: before porting the agenda, check whether the target
operator globally bumps its per-key ceiling — if it does, the predicate is dead
on arrival and only measurement will reveal it.

**Kept (measured wins, Nokia 250K, w1):** `since_agg` 145.0s -> 18.4s (7.9x),
`until_agg` 151.1s -> 19.1s (7.9x), `eventually_agg` 19.2s -> 16.3s (1.17x).

**Also excluded:** `aggreg.retain` (unsound to skip — `release` advances
`released_up_to` unconditionally, so a skipped group freezes its watermark and
later out-of-order inserts below the frozen bound get admitted instead of
clamped; blocked behind hoisting that watermark to one monotone counter, a
correctness prerequisite), `until_agg`'s has_gap MIN+veto and `parked_min`
(whole-map properties: any single key can hold the min or the veto), and EOS
`release_all` (once per stream).

**Order-invariance guard (new in Wave 3).** Unlike the plain operators, where
each key writes its own output slot, agg operators fold many keys into one
accumulator, so the agenda's iteration order is observable. `CNT`/`MIN`/`MAX`/
`MED` and integer `SUM`/`AVG` commute exactly; float-capable `SUM`/`AVG` do not
(f64 addition is non-associative, the Int->Flt promotion point is
order-dependent, and structural accumulator equality can change the run
partition). Those route to an order-preserving filtered-full arm that still
skips the expensive update. The guard is pinned by
`float_sum_fold_is_order_sensitive`, which fails loudly if anyone widens it.
