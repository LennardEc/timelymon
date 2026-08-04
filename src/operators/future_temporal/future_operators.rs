use crate::types::FrontierScalar;
use crate::operators::quantifiers::dedup_sequence::DedupSequence;
use std::collections::BTreeSet;
use std::cmp::{max};
use crate::building_blocks::fast_hash::FastMap as HashMap;
use std::ops::Range;
use timely::dataflow::channels::pact::Pipeline;
use timely::dataflow::operators::{FrontierNotificator, Operator};
use timely::progress::{Antichain, Timestamp};
use crate::building_blocks::progress_data_structures::frontiered_notificator_with_state::NotificatorWithMemory;
use crate::building_blocks::state_cleaner_data_structures::temporal_state_cleaner::{TemporalStateCleanerGeneral, TemporalStateCleanerSpecial};
use crate::dataflow_constructor::dataflow_constructor::{MonitorReturn, MonitorStream, TimeStream};
use crate::operators::aggregation::aggregation::{get_group_by_indices, get_term_index, reorder_agg_attributes};
use crate::operators::data_structures::aggregations::aggregation_sequences::group_aggregations_sequence::GroupAggregationSeqs;
use crate::types::{OperatorOptions, Valuation, TDataTime, flatten_transmission_ranges, TransmissionRange, get_last};
use crate::types::TDataTime::{TimePoint, Top};
use crate::operators::data_structures::observation_sequence::{InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::data_structures::observation_sequence::InfinityIntervalsReturn::Literal;
use crate::operators::data_structures::observation_sequence::TimeMode::Future;
use crate::operators::data_structures::overlap_free_partial_sequences::future_neg_until::overlap_free_anti_partial_sequence::init_overlap_free_future_neg_until;
use crate::operators::data_structures::overlap_free_partial_sequences::future_until::overlap_free_partial_sequence::{init_overlap_free_partial_future, OverlapFreePartialSequencesFuture};
use crate::operators::data_structures::overlap_free_sequences::future_eventually::overlap_free_sequence::{init_overlap_free_future_eventually, init_overlap_free_future_next, OverlapFreeSequencesFuture};
use crate::operators::data_structures::types::CleanUp;
use crate::operators::non_temporal_shared_functions::{get_common_variables, split_keys, split_keys_values};
use crate::operators::operator_templates::future_operators_template::FutureOperatorTemplates;
use crate::operators::future_temporal::future_shared_functionalities::{eventually_relevant_range_0_b, eventually_relevant_range_a_b, eventually_relevant_range_a_inf, safe_cut_off};
use crate::operators::temporal_shared_functions::{ranges_to_result};
use crate::parser::formula_syntax_tree::{AggFunc, Constant};
use crate::timeunits::TimeInterval;

pub trait FutureOperators<'scope, T: Timestamp> {
    fn until_finite(
        self,
        rhs_stream: MonitorStream<'scope, T>,
        time_stream: TimeStream<'scope, T>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions,
    ) -> MonitorReturn<'scope, T>;

    fn until_infinite(
        self,
        rhs_stream: MonitorStream<'scope, T>,
        time_stream: TimeStream<'scope, T>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions,
    ) -> MonitorReturn<'scope, T>;

    fn until_agg(
        self,
        rhs_stream: MonitorStream<'scope, T>,
        time_stream: TimeStream<'scope, T>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions,
        agg_f: AggFunc,
        result_var: String,
        term: String,
        group_by: Vec<String>,
    ) -> MonitorReturn<'scope, T>;

    fn next(
        self,
        time_stream: TimeStream<'scope, T>,
        attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions,
    ) -> MonitorReturn<'scope, T>;

    fn eventually_finite(
        self,
        time_stream: TimeStream<'scope, T>,
        attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions,
    ) -> MonitorReturn<'scope, T>;

    fn eventually_infinite(
        self,
        time_stream: TimeStream<'scope, T>,
        attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions,
    ) -> MonitorReturn<'scope, T>;

    fn eventually_agg(
        self,
        time_stream: TimeStream<'scope, T>,
        attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions,
        agg_f: AggFunc,
        result_var: String,
        term: String,
        group_by: Vec<String>,
    ) -> MonitorReturn<'scope, T>;

    fn neg_until(
        self,
        rhs_stream: MonitorStream<'scope, T>,
        time_stream: TimeStream<'scope, T>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions,
    ) -> MonitorReturn<'scope, T>;
}

/// The future operators' owed antichain on a gapped input: the DUAL of the
/// past family's `owed_hulls`. A future output at tp `t` depends on input over
/// `[ts(t)+a, ts(t)+b]`, ABOVE `t`, so the open tail is the TRAILING floor and
/// per-island claims dilate DOWNWARD.
///
/// The downward inversion (`first-carrier(ts - window_end)`) goes through
/// `safe_cut_off`, NOT a fresh implementation: its guarded core is the
/// accumulated bug history of exactly this lookup (the tp-vs-ts chained-query
/// confusion under partially resolved timestamp ties destroyed live parked
/// state, the fail1..fail4 repros). Attempt one of this conversion hand-rolled
/// the inversion and was refuted by the OOO watermark differential with
/// spurious verdicts at both worker counts.
///
/// Diagnostic (TIMELYMON_RULEFLOOR): the release-rule floor from the reverted
/// attempt, byte-equivalent, kept behind an env gate so the 51-verdict loss can
/// be attributed with the probes instead of re-deriving it by hand.
fn owed_from_release_rule(
    cut: &crate::types::SettledCut,
    obs_seq: &mut ObservationSequence,
    window_end: usize,
    has_tail: bool,
) -> Vec<TDataTime> {
    let regions = cut.settled_regions();
    let mut released: Vec<(usize, usize)> = Vec::new();
    for (lo, hi) in regions.iter().copied() {
        let Some(a) = safe_cut_off(hi, window_end, obs_seq) else {
            continue;
        };
        if a > lo {
            released.push((lo, a - 1));
        }
    }
    let top = if has_tail {
        cut.ceiling()
    } else {
        match regions.last() {
            Some((_, hi)) => hi.saturating_add(1),
            None => 0,
        }
    };
    let mut owed: Vec<TDataTime> = Vec::new();
    let mut cursor = 0usize;
    for (lo, hi) in released {
        if lo > cursor {
            owed.push(TDataTime::covering(cursor, lo - 1));
        }
        cursor = cursor.max(hi.saturating_add(1));
    }
    if cursor < top {
        owed.push(TDataTime::covering(cursor, top - 1));
    }
    if has_tail {
        owed.push(TDataTime::open(cut.ceiling()));
    }
    owed
}

/// Diagnostic (TIMELYMON_RELPROBE): attribute released positions to the
/// release path that produced them. `snap` records per-tuple range counts
/// before a release block; `delta` prints the ranges appended since, tagged.
fn rel_probe_snap(
    results: &HashMap<Valuation, Vec<TransmissionRange>>,
) -> Option<std::collections::HashMap<Valuation, usize>> {
    if std::env::var_os("TIMELYMON_RELPROBE").is_none() {
        return None;
    }
    Some(results.iter().map(|(k, v)| (k.clone(), v.len())).collect())
}

fn rel_probe_delta(
    tag: &str,
    snap: &Option<std::collections::HashMap<Valuation, usize>>,
    results: &HashMap<Valuation, Vec<TransmissionRange>>,
) {
    let Some(snap) = snap else { return };
    let mut spans: Vec<(usize, usize)> = Vec::new();
    for (tup, vec) in results.iter() {
        let old = snap.get(tup).copied().unwrap_or(0);
        for r in vec.iter().skip(old) {
            spans.push((r.start(), r.end()));
        }
    }
    if !spans.is_empty() {
        spans.sort_unstable();
        eprintln!("[REL-{tag}] {spans:?}");
    }
}

/// Deriving the tail from the FRONTIER at the end of the activation, instead
/// of from notifications, removes the Bug 8 race at its root: the frontier is
/// causally consistent with every future delivery, while a notification
/// delivers above a live island and races in-flight exchange batches. Claims
/// shrink as resolution grows, so they stay parentable; unmerged and
/// untruncated per the standing rules. All claims are GUARANTEED class.
///
/// The justification for that last part is narrower than it used to read here.
/// The old wording, "future operators cannot sit in LETPAST cycles", is FALSE
/// as literally stated: a future operator may appear inside a LETPAST alpha,
/// and inside beta consuming the binding. `LETPAST P(x) = (A(x) UNTIL [0,5]
/// B(x)) OR (PREVIOUS [0,5] P(x)) IN P(y)` is accepted by the gate and lowers
/// to a real `LetPast` node with a feedback loop, with the UNTIL built inside
/// it and `options.is_in_let_past == true`.
///
/// What VeriMon's `Rec_safety` actually enforces (`slp` / `check_let_past` in
/// evaluation_plan_generator.rs) is that every RECURSIVE OCCURRENCE of the
/// bound predicate is strictly past-guarded. So no future operator lies on a
/// closed cyclic path, i.e. none is in the strongly connected component, which
/// is the property this function needs: a claim here shrinks toward a frontier
/// rather than adding a fixed positive offset, which is right on an acyclic
/// edge and wrong on a back-edge. Being in the loop SCOPE is fine; being on the
/// cycle is not, and only the latter is excluded.
///
/// That distinction is load-bearing, not pedantry: the gate lives only in the
/// two binaries (main.rs, verify.rs). `create_dataflow` is public and does not
/// call it, so a caller going through the library API can build a future
/// operator into the cycle. Doing so is observable: it reports "Cycle detected
/// without timestamp increment" and then hangs.
pub(crate) fn future_owed_hulls(
    frontiers: &[timely::progress::frontier::AntichainRef<'_, TDataTime>],
    time_frontier: timely::progress::frontier::AntichainRef<'_, TDataTime>,
    obs_seq: &mut ObservationSequence,
    window_end: usize,
    floor_hwm: &mut usize,
    // The lowest position this operator has NOT yet emitted and dropped, when
    // it keeps parked state (`None` for operators that emit immediately). The
    // published floor is a promise of completion, so it may never exceed what
    // has actually been DRAINED, whatever the window arithmetic says is
    // releasable. Applied as a cap, so it can only ever LOWER the floor: it
    // cannot lose a verdict, only hold the frontier back.
    drain_floor: Option<usize>,
) -> (Vec<TDataTime>, Vec<TDataTime>) {
    use crate::operators::past_temporal::past_operators::resolved_ts;
    let mut date_pending: Vec<(usize, usize)> = time_frontier
        .iter()
        .filter_map(|el| el.bounds())
        .filter(|(_, hi)| *hi != usize::MAX)
        .collect();
    date_pending.sort_unstable();
    let date_tail = time_frontier
        .iter()
        .filter_map(|el| el.bounds())
        .filter(|(_, hi)| *hi == usize::MAX)
        .map(|(lo, _)| lo)
        .min();
    // Last resolved date strictly BELOW `from`, walking down over the pending
    // islands; None when everything below is pending.
    let prev_resolved = |from: usize| -> Option<usize> {
        let mut t = from;
        loop {
            if t == 0 {
                return None;
            }
            t -= 1;
            if date_tail.is_some_and(|f| t >= f) {
                continue;
            }
            match date_pending.iter().find(|(a, b)| *a <= t && t <= *b) {
                Some((a, _)) => {
                    if *a == 0 {
                        return None;
                    }
                    t = *a; // the loop head decrements to a - 1
                }
                None => return Some(t), // resolution verified in low_reach
            }
        }
    };
    let next_resolved = |from: usize| -> Option<usize> {
        let mut t = from;
        loop {
            if date_tail.is_some_and(|f| t >= f) {
                return None;
            }
            match date_pending.iter().find(|(a, b)| *a <= t && t <= *b) {
                Some((_, b)) => t = b + 1,
                None => return Some(t),
            }
        }
    };
    // The guarded downward reach: 0 (maximally conservative) when unboundable.
    // The resolution check is NOT redundant: `safe_cut_off`'s tp query falls
    // back to the wrong segment for an unknown tp, so an unverified candidate
    // would invert a garbage timestamp.
    let mut low_reach = |v: Option<usize>| -> usize {
        let Some(v) = v else { return 0 };
        if resolved_ts(obs_seq, v).is_none() {
            return 0;
        }
        safe_cut_off(v, window_end, obs_seq).unwrap_or(0)
    };

    let mut islands: Vec<(usize, usize)> = frontiers
        .iter()
        .flat_map(|f| f.iter())
        .filter_map(|el| el.bounds())
        .filter(|(_, hi)| *hi != usize::MAX)
        .collect();
    islands.sort_unstable();
    islands.dedup();
    let tail = frontiers
        .iter()
        .flat_map(|f| f.iter())
        .filter_map(|el| el.bounds())
        .filter(|(_, hi)| *hi == usize::MAX)
        .map(|(lo, _)| lo)
        .min();

    // FORWARD-ONLY floor. `safe_cut_off`'s first-carrier answer moves
    // BACKWARDS under partially resolved timestamp ties (its own comment says
    // so); the old notification path swallowed that with `advance_held_tp`'s
    // forward-only guard, and publishing the raw answer regressed the owed
    // tail (observed on t11_rand: owed=[open(0)] against caps=[open(3)]; in
    // release the filtered tail EMPTIED the set, the frontier closed early,
    // and the anti-join released everything -- 149 -> 300+ spurious pairs).
    // The high-water mark is sound, not a patch: every candidate is derived
    // from a frontier it was valid against, the set of still-possible
    // emissions only shrinks, so the max of past candidates remains a floor.
    // Claims are clamped to it for the same reason, and stay parentable via
    // the previous tail (f_prev <= f, so [max(lo, f), hi] is inside
    // [f_prev, MAX]).
    let mut open_floor: Option<usize> = match tail {
        Some(t) => {
            let mut cand = low_reach(prev_resolved(t)).max(*floor_hwm);
            if let Some(d) = drain_floor {
                cand = cand.min(d);
            }
            *floor_hwm = cand;
            Some(cand)
        }
        None => None,
    };
    let mut owed: Vec<TDataTime> = Vec::new();
    for (p, q) in islands {
        // NO `floor_hwm` clamp here: the high-water mark is a TAIL argument
        // (the trailing floor may not regress), and applying it to a BOUNDED
        // island claim raises that claim to the tail floor, where the guard
        // below then discards it as redundant. That erases the claim for
        // exactly the time-points a live island still owes, which is the whole
        // point of gapped progress. Observed on pf_straggler_mid: the island
        // at tp 150 stayed live while the tail floor ran to 294, so the claim
        // covering [145,151] was dropped every activation, the capability was
        // released, and the end-of-stream flush of tp 146-149 had nothing to
        // mint from (`caps=[]`) -- four verdicts silently lost in release.
        //
        // A bounded claim is bounded ABOVE, so it cannot hold the frontier
        // open the way a regressing tail can. For a FIXED island `p`,
        // `prev_resolved(p)` only moves up as dates resolve, so `lo` is
        // monotone except where `safe_cut_off`'s first-carrier answer itself
        // regresses under a timestamp tie; if that ever makes a claim
        // unparentable, `downgrade_owed_hulls` asserts on it in debug rather
        // than dropping it silently.
        let mut lo = low_reach(prev_resolved(p)).min(p);
        if let Some(d) = drain_floor {
            lo = lo.min(d);
        }
        match next_resolved(q + 1) {
            Some(u) => {
                if open_floor.is_some_and(|f| lo >= f) {
                    continue; // fully under the tail
                }
                let hi = u.max(q);
                if lo <= hi {
                    owed.push(TDataTime::covering(lo, hi));
                }
            }
            None => {
                open_floor = Some(open_floor.map_or(lo, |f| f.min(lo).max(*floor_hwm)));
            }
        }
    }
    if let Some(f) = open_floor {
        owed.push(TDataTime::open(f));
    }
    (owed, Vec::new())
}

impl<'scope> FutureOperators<'scope, TDataTime> for MonitorStream<'scope, TDataTime> {
    fn until_finite(
        self,
        rhs_stream: MonitorStream<'scope, TDataTime>,
        time_stream: TimeStream<'scope, TDataTime>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions,
    ) -> MonitorReturn<'scope, TDataTime> {
        let (_, rhs_index_location) = get_common_variables(lhs_attrs.clone(), rhs_attrs.clone());

        let mut alphas: HashMap<Vec<Constant>, Box<dyn OverlapFreePartialSequencesFuture>> =
            HashMap::with_capacity_and_hasher(8, Default::default());
        // Hot-key index (expiry agenda). I1: exactly the keys of `alphas`,
        // each in exactly one slot, at slot value == its current
        // agenda_edge(). tp axis (anchor admission is anchor >= lower).
        let mut key_index: BTreeSet<(usize, Vec<Constant>)> = BTreeSet::new();
        let mut hot_scratch: Vec<(usize, Vec<Constant>)> = Vec::new();
        // I2 (superset): every alphas key whose per-key RangeStats is empty.
        let mut unseeded: std::collections::HashSet<Vec<Constant>> =
            std::collections::HashSet::new();
        let mut obs_seq = ObservationSequence::init();
        let mut results: HashMap<Valuation, Vec<TransmissionRange>> = HashMap::with_capacity_and_hasher(8, Default::default());

        let top_chain = Antichain::from_elem(Top);
        let relevant_range = if interval.get_start() == 0 {
            eventually_relevant_range_0_b
        } else {
            eventually_relevant_range_a_b
        };

        let output_stream = self.future_ternary_frontier(
            rhs_stream,
            time_stream,
            Pipeline,
            Pipeline,
            Pipeline,
            "Until finite",
            move |capability, _| {
                // (FrontierNotificator removed: the owed-hull downgrade replaces the
                // notification-driven advance; see the end of the activation.)
                let mut state_cleaner = TemporalStateCleanerGeneral::init(
                    options.get_future_temporal_clean_up(),
                    options.get_clean_up_step(),
                    options.get_clean_up_threshold(),
                );
                let mut caps =
                    timely::dataflow::operators::CapabilitySet::from_elem(capability);
                // Forward-only floor high-water mark; see future_owed_hulls.
                let mut floor_hwm: usize = 0;

                move |(time_input, time_frontier),
                      (lhs_input, lhs_frontier),
                      (rhs_input, rhs_frontier),
                      output| {
                    time_input.for_each_time(|time, data| {
                        state_cleaner.register_time(time.time().clone());
                        if let Some((tp, _)) = time.time().bounds() {
                            let ts = data.flat_map(|d| d.drain(..)).next().unwrap();
                            obs_seq.insert(tp, ts);

                            if let Some(relevant_range) = relevant_range(
                                ts + interval.get_start(),
                                ts + interval.get_raw_end(),
                                &mut obs_seq,
                                tp,
                            ) {
                                let lo = relevant_range.start;
                                let hi = relevant_range.end;
                                #[cfg(any(test, feature = "agenda_shadow"))]
                                let mut shadow_processed: std::collections::HashSet<
                                    Vec<Constant>,
                                > = std::collections::HashSet::new();

                                if lo == 0 {
                                    // Genuine stretch-to-0 queries only (the
                                    // future family has no T11 carrier); the
                                    // only skips are the structures' own
                                    // emptiness bails.
                                    alphas.iter_mut().for_each(|(tuple, alpha)| {
                                        if alpha.band_reject(lo, hi) {
                                            return;
                                        }
                                        #[cfg(any(test, feature = "agenda_shadow"))]
                                        shadow_processed.insert(tuple.clone());
                                        let old_u = alpha.agenda_edge();
                                        let range = state_cleaner.get_mut(&tuple);
                                        alpha
                                            .insert_time(
                                                &mut obs_seq,
                                                relevant_range.clone(),
                                                tp,
                                                range,
                                            )
                                            .into_iter()
                                            .for_each(|(tup, vals)| {
                                                ranges_to_result(tup, vals, &mut results);
                                            });
                                        let new_u = alpha.agenda_edge();
                                        if new_u != old_u {
                                            key_index.remove(&(old_u, tuple.clone()));
                                            key_index.insert((new_u, tuple.clone()));
                                        }
                                    });
                                } else {
                                    hot_scratch.clear();
                                    hot_scratch
                                        .extend(key_index.range((lo, Vec::new())..).cloned());
                                    #[cfg(debug_assertions)]
                                    {
                                        // Exhaustive under-collection audit
                                        // (PO-U3).
                                        let cand: std::collections::HashSet<&Vec<Constant>> =
                                            hot_scratch.iter().map(|(_, k)| k).collect();
                                        for (tup, alpha) in alphas.iter() {
                                            debug_assert!(
                                                cand.contains(tup)
                                                    || alpha.band_reject(lo, hi),
                                                "until agenda under-collected a key"
                                            );
                                        }
                                    }
                                    for (slot_u, key) in hot_scratch.drain(..) {
                                        let alpha = alphas.get_mut(&key).unwrap();
                                        if alpha.band_reject(lo, hi) {
                                            continue;
                                        }
                                        #[cfg(any(test, feature = "agenda_shadow"))]
                                        shadow_processed.insert(key.clone());
                                        let range = state_cleaner.get_mut(&key);
                                        alpha
                                            .insert_time(
                                                &mut obs_seq,
                                                relevant_range.clone(),
                                                tp,
                                                range,
                                            )
                                            .into_iter()
                                            .for_each(|(tup, vals)| {
                                                ranges_to_result(tup, vals, &mut results);
                                            });
                                        let new_u = alpha.agenda_edge();
                                        if new_u != slot_u {
                                            key_index.remove(&(slot_u, key.clone()));
                                            key_index.insert((new_u, key.clone()));
                                        }
                                    }
                                }

                                // Per-key seed-repair (PO-U5): replay the
                                // sweep's seeding bracket for keys skipped
                                // while their RangeStats is empty; argument-
                                // identical to the sweep's first bracket for
                                // a skip-proven key. Guard on `alphas` FIRST
                                // so get_mut's auto-registration is never
                                // invoked for dead keys.
                                unseeded.retain(|k| {
                                    let Some(alpha) = alphas.get(k) else {
                                        return false;
                                    };
                                    let stats = state_cleaner.get_mut(k);
                                    if !stats.is_empty() {
                                        return false;
                                    }
                                    match alpha.first_stats_triple() {
                                        Some((mn, mx, n)) => {
                                            stats.update_range_general(
                                                mn as f64, mx as f64, mn as f64, mx as f64, n, n,
                                            );
                                            false
                                        }
                                        None => true,
                                    }
                                });

                                #[cfg(any(test, feature = "agenda_shadow"))]
                                {
                                    // Shadow oracle with THROWAWAY stats: the
                                    // reject path is fully pure, so this is
                                    // side-effect-free on the real per-key
                                    // aggregators.
                                    let unprocessed: Vec<Vec<Constant>> = alphas
                                        .keys()
                                        .filter(|k| !shadow_processed.contains(*k))
                                        .cloned()
                                        .collect();
                                    for key in unprocessed {
                                        let alpha = alphas.get_mut(&key).unwrap();
                                        assert!(
                                            alpha.band_reject(lo, hi),
                                            "shadow: unprocessed until key not band-rejected"
                                        );
                                        let info_before = alpha.get_information(None);
                                        let edge_before = alpha.agenda_edge();
                                        let mut scratch =
                                            crate::building_blocks::stats_data_structures::range_stats::RangeStats::init(0.0, 0.0);
                                        let out = alpha.insert_time(
                                            &mut obs_seq,
                                            relevant_range.clone(),
                                            tp,
                                            &mut scratch,
                                        );
                                        assert!(
                                            out.is_empty(),
                                            "shadow: skipped until key would have emitted"
                                        );
                                        assert_eq!(
                                            info_before,
                                            alpha.get_information(None),
                                            "shadow: skipped until key mutated state"
                                        );
                                        assert_eq!(
                                            edge_before,
                                            alpha.agenda_edge(),
                                            "shadow: skipped until key moved its edge"
                                        );
                                    }
                                }
                            }
                        }
                    });

                    lhs_input.for_each_time(|time, data| {
                        state_cleaner.register_time(time.time().clone());
                        if let Some((tp, _)) = time.time().bounds() {
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                let old_u = if !alphas.contains_key(&tuple) {
                                    state_cleaner.register_data(tuple.clone());
                                    alphas.insert(
                                        tuple.clone(),
                                        init_overlap_free_partial_future(interval),
                                    );
                                    // w1: brand-new key; stats empty until a
                                    // bracket or the watchlist seeds.
                                    unseeded.insert(tuple.clone());
                                    None
                                } else {
                                    Some(alphas.get(&tuple).unwrap().agenda_edge())
                                };

                                let pseq = alphas.get_mut(&tuple).unwrap();
                                let range = state_cleaner.get_mut(&tuple);
                                pseq.insert_alpha(sats, &mut obs_seq, range)
                                    .into_iter()
                                    .for_each(|(tup, vals)| {
                                        ranges_to_result(tup, vals, &mut results);
                                    });
                                // Index maintenance (I1): insert_alpha can
                                // flip emptiness disjuncts and unpark.
                                let new_u = alphas.get(&tuple).unwrap().agenda_edge();
                                match old_u {
                                    None => {
                                        key_index.insert((new_u, tuple.clone()));
                                    }
                                    Some(old_u) if old_u != new_u => {
                                        key_index.remove(&(old_u, tuple.clone()));
                                        key_index.insert((new_u, tuple.clone()));
                                    }
                                    _ => {}
                                }
                            }
                        };
                    });

                    rhs_input.for_each_time(|time, data| {
                        state_cleaner.register_time(time.time().clone());
                        if let Some((tp, _)) = time.time().bounds() {
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                let key_assignments =
                                    split_keys_values(tuple.clone(), &rhs_index_location);
                                let old_u = if !alphas.contains_key(&key_assignments) {
                                    state_cleaner.register_data(key_assignments.clone());
                                    alphas.insert(
                                        key_assignments.clone(),
                                        init_overlap_free_partial_future(interval),
                                    );
                                    unseeded.insert(key_assignments.clone());
                                    None
                                } else {
                                    Some(alphas.get(&key_assignments).unwrap().agenda_edge())
                                };

                                let pseq = alphas.get_mut(&key_assignments).unwrap();
                                let range = state_cleaner.get_mut(&key_assignments);
                                let vals = flatten_transmission_ranges(sats)
                                    .into_iter()
                                    .flat_map(|tp| {
                                        pseq.insert_beta(&tuple, tp, &mut obs_seq, range)
                                    })
                                    .collect::<Vec<Range<usize>>>();
                                // Index maintenance (I1): insert_beta folds
                                // the tp ceiling.
                                let new_u =
                                    alphas.get(&key_assignments).unwrap().agenda_edge();
                                match old_u {
                                    None => {
                                        key_index.insert((new_u, key_assignments.clone()));
                                    }
                                    Some(old_u) if old_u != new_u => {
                                        key_index.remove(&(old_u, key_assignments.clone()));
                                        key_index.insert((new_u, key_assignments.clone()));
                                    }
                                    _ => {}
                                }
                                ranges_to_result(tuple, vals, &mut results);
                            }
                        }
                    });

                    if !results.is_empty() {
                        // Partitioned emission from the owed set; the waiver
                        // bucket clamps under the open tail as everywhere else.
                        let send_result = results
                            .drain()
                            .collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                        for (emit_cap, mut part) in
                            crate::types::emit_cover_partitioned(&caps, send_result)
                        {
                            output.session(&emit_cap).give_container(&mut part);
                        }
                    }

                    if let Some((frontier_tp, to_clean)) = state_cleaner
                        .highest_tp_to_clean_up_future(
                            vec![
                                lhs_frontier.frontier().scalar(),
                                rhs_frontier.frontier().scalar(),
                                time_frontier.frontier().scalar(),
                            ],
                            interval.get_raw_end(),
                            &mut obs_seq,
                        )
                    {
                        let mut to_remove = Vec::new();
                        for a_key in to_clean.iter() {
                            if let Some(inner_map) = alphas.get_mut(a_key) {
                                if CleanUp::CleanUp
                                    == inner_map.clean_up(frontier_tp, state_cleaner.get_mut(a_key))
                                {
                                    to_remove.push(a_key.clone());
                                }
                            }
                        }
                        for key in to_remove {
                            let _ = alphas.remove(&key);
                            state_cleaner.remove_data(&key);
                        }
                        // w2 (PO-U5d): reset-but-surviving keys have empty
                        // stats again; watchlist them for reseeding.
                        for k in to_clean.iter() {
                            if alphas.contains_key(k) {
                                unseeded.insert(k.clone());
                            }
                        }
                        // Index rebuild (I1 restore) after the removal loop.
                        key_index.clear();
                        for (tup, alpha) in alphas.iter() {
                            key_index.insert((alpha.agenda_edge(), tup.clone()));
                        }
                    }

                    // (notification-driven advance removed; see the downgrade below)

                    if [&lhs_frontier, &rhs_frontier, &time_frontier]
                        .iter()
                        .all(|f| !f.less_equal(&Top) || f.frontier() == top_chain.borrow())
                    {
                        if !caps.is_empty() {
                            // End of stream: convert still-parked betas against the
                            // final observation sequence and emit, mirroring
                            // until_agg's release_all flush.
                            for (tuple, alpha) in alphas.iter_mut() {
                                let range = state_cleaner.get_mut(tuple);
                                alpha
                                    .flush_parked(&mut obs_seq, range)
                                    .into_iter()
                                    .for_each(|(tup, vals)| {
                                        ranges_to_result(tup, vals, &mut results);
                                    });
                            }
                            if !results.is_empty() {
                                // The flush runs BEFORE the downgrade below, so
                                // the previous activation's owed set is still
                                // held; parked emissions below its tail ride the
                                // waiver bucket (clamped stamp, payload intact).
                                let send_result = results
                                    .drain()
                                    .collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                                for (emit_cap, mut part) in
                                    crate::types::emit_cover_partitioned(&caps, send_result)
                                {
                                    output.session(&emit_cap).give_container(&mut part);
                                }
                            }
                        }
                    }

                    // Publish the owed HULLS as the last statement; with every
                    // input drained (and the flush above emitted) they are empty
                    // and the set empties itself, replacing `cap = None`.
                    crate::types::downgrade_owed_hulls(
                        &mut caps,
                        future_owed_hulls(
                            &[
                                time_frontier.frontier(),
                                lhs_frontier.frontier(),
                                rhs_frontier.frontier(),
                            ],
                            time_frontier.frontier(),
                            &mut obs_seq,
                            interval.get_raw_end(),
                            &mut floor_hwm,
                            None,
                        ),
                    );

                    #[cfg(debug_assertions)]
                    if !caps.is_empty() {
                        // Activation-end tripwires (cap-gated: the EOS flush
                        // mutates edges after the index is last queried).
                        debug_assert_eq!(key_index.len(), alphas.len(), "I1 size desync");
                        for (tup, alpha) in alphas.iter() {
                            debug_assert!(
                                key_index.contains(&(alpha.agenda_edge(), tup.clone())),
                                "I1 slot desync"
                            );
                        }
                        let i2_violations: Vec<Vec<Constant>> = alphas
                            .keys()
                            .filter(|k| {
                                state_cleaner.get_mut(k).is_empty() && !unseeded.contains(*k)
                            })
                            .cloned()
                            .collect();
                        debug_assert!(i2_violations.is_empty(), "I2 desync: {:?}", i2_violations);
                    }
                }
            },
        );

        (rhs_attrs.clone(), output_stream)
    }

    fn until_infinite(
        self,
        rhs_stream: MonitorStream<'scope, TDataTime>,
        time_stream: TimeStream<'scope, TDataTime>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions,
    ) -> MonitorReturn<'scope, TDataTime> {
        let (_, rhs_index_location) = get_common_variables(lhs_attrs.clone(), rhs_attrs.clone());

        let mut alphas: HashMap<Vec<Constant>, Box<dyn OverlapFreePartialSequencesFuture>> =
            HashMap::with_capacity_and_hasher(8, Default::default());
        let mut obs_seq = ObservationSequence::init();
        let mut results: HashMap<Valuation, Vec<TransmissionRange>> = HashMap::with_capacity_and_hasher(8, Default::default());

        let top_chain = Antichain::from_elem(Top);

        let output_stream = self.future_ternary_frontier(
            rhs_stream,
            time_stream,
            Pipeline,
            Pipeline,
            Pipeline,
            "Until finite",
            move |capability, _| {
                let mut notificator: FrontierNotificator<TDataTime> =
                    FrontierNotificator::default();
                let mut state_cleaner = TemporalStateCleanerGeneral::init(
                    options.get_future_temporal_clean_up(),
                    options.get_clean_up_step(),
                    options.get_clean_up_threshold(),
                );
                let mut cap = Some(capability);

                move |(time_input, time_frontier),
                      (lhs_input, lhs_frontier),
                      (rhs_input, rhs_frontier),
                      output| {
                    time_input.for_each_time(|time, data| {
                        state_cleaner.register_time(time.time().clone());
                        if let Some((tp, _)) = time.time().bounds() {
                            notificator.notify_at(time.delayed(&TimePoint(tp), 0));
                            let ts = data.flat_map(|d| d.drain(..)).next().unwrap();
                            obs_seq.insert(tp, ts);

                            if interval.get_start() != 0 {
                                if let Some(relevant_range) = eventually_relevant_range_a_inf(
                                    ts + interval.get_start(),
                                    &mut obs_seq,
                                    tp,
                                ) {
                                    alphas.iter_mut().for_each(|(tuple, alpha)| {
                                        let range = state_cleaner.get_mut(&tuple);
                                        alpha
                                            .insert_time(
                                                &mut obs_seq,
                                                relevant_range.clone(),
                                                tp,
                                                range,
                                            )
                                            .into_iter()
                                            .for_each(|(tup, vals)| {
                                                ranges_to_result(tup, vals, &mut results);
                                            });
                                    });
                                }
                            }
                        }
                    });

                    lhs_input.for_each_time(|time, data| {
                        state_cleaner.register_time(time.time().clone());
                        if let Some((tp, _)) = time.time().bounds() {
                            notificator.notify_at(time.delayed(&TimePoint(tp), 0));
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                if !alphas.contains_key(&tuple) {
                                    state_cleaner.register_data(tuple.clone());
                                    alphas.insert(
                                        tuple.clone(),
                                        init_overlap_free_partial_future(interval),
                                    );
                                }

                                let pseq = alphas.get_mut(&tuple).unwrap();
                                let range = state_cleaner.get_mut(&tuple);
                                pseq.insert_alpha(sats, &mut obs_seq, range)
                                    .into_iter()
                                    .for_each(|(tup, vals)| {
                                        ranges_to_result(tup, vals, &mut results);
                                    });
                            }
                        }
                    });

                    rhs_input.for_each_time(|time, data| {
                        state_cleaner.register_time(time.time().clone());
                        if let Some((tp, _)) = time.time().bounds() {
                            notificator.notify_at(time.delayed(&TimePoint(tp), 0));
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                let key_assignments =
                                    split_keys_values(tuple.clone(), &rhs_index_location);
                                if !alphas.contains_key(&key_assignments) {
                                    state_cleaner.register_data(key_assignments.clone());
                                    alphas.insert(
                                        key_assignments.clone(),
                                        init_overlap_free_partial_future(interval),
                                    );
                                }

                                let pseq = alphas.get_mut(&key_assignments).unwrap();
                                let range = state_cleaner.get_mut(&key_assignments);
                                let vals = flatten_transmission_ranges(sats)
                                    .into_iter()
                                    .flat_map(|tp| {
                                        pseq.insert_beta(&tuple, tp, &mut obs_seq, range)
                                    })
                                    .collect::<Vec<Range<usize>>>();
                                ranges_to_result(tuple, vals, &mut results);
                            }
                        }
                    });

                    if !results.is_empty() {
                        let lowest_tp =
                            results.iter().map(|(_, vec)| vec[0].start()).min().unwrap();
                        let mut send_result = results
                            .drain()
                            .collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                        if let Some(capas) = cap.as_mut() {
                            output
                                .session(&crate::types::min_stamp_clamped(capas, lowest_tp))
                                .give_container(&mut send_result);
                        }
                    }

                    if let Some((frontier_tp, to_clean)) = state_cleaner
                        .highest_tp_to_clean_up_future(
                            vec![
                                lhs_frontier.frontier().scalar(),
                                rhs_frontier.frontier().scalar(),
                                time_frontier.frontier().scalar(),
                            ],
                            interval.get_raw_end(),
                            &mut obs_seq,
                        )
                    {
                        let mut to_remove = Vec::new();
                        for a_key in to_clean.iter() {
                            if let Some(inner_map) = alphas.get_mut(a_key) {
                                if CleanUp::CleanUp
                                    == inner_map.clean_up(frontier_tp, state_cleaner.get_mut(a_key))
                                {
                                    to_remove.push(a_key.clone());
                                }
                            }
                        }
                        for key in to_remove {
                            let _ = alphas.remove(&key);
                            state_cleaner.remove_data(&key);
                        }
                    }

                    notificator.for_each(
                        &[&time_frontier, &lhs_frontier, &rhs_frontier],
                        |time, _| {
                            if let Some((tp, _)) = time.time().bounds() {
                                if let Literal(current_ts) =
                                    obs_seq.associated_interval_ts_exact(tp, tp, Future)
                                {
                                    let upper_bound = interval.get_start();
                                    if upper_bound <= current_ts {
                                        let cut_off = current_ts - upper_bound;
                                        match obs_seq
                                            .associated_interval_ts_exact(cut_off, cut_off, Future)
                                        {
                                            Literal(_)
                                            | InfinityIntervalsReturn::Interval(_, _) => {
                                                let mut gaps: Vec<usize> =
                                                    Vec::with_capacity(alphas.len());
                                                let mut no_gap = false;
                                                alphas.iter_mut().for_each(|(_, pseq)| {
                                                    if let Some(gap) = pseq.has_gap(tp) {
                                                        gaps.push(gap)
                                                    } else {
                                                        no_gap = true
                                                    }
                                                });

                                                // A key with a smaller gap can still produce
                                                // verdicts above it, so only the minimum gap
                                                // is safe. With no keyed state at all, nothing
                                                // below the notified tp can be satisfied
                                                // anymore. A later key can report a lower gap,
                                                // so never move the capability backwards.
                                                let min_gap = if no_gap {
                                                    None
                                                } else {
                                                    gaps.iter().min().copied().or(Some(tp))
                                                };
                                                if let Some(min_gap) = min_gap {
                                                    if let Some(cap) = cap.as_mut() {
                                                        crate::types::advance_held_tp(cap, min_gap);
                                                    }
                                                }
                                            }
                                            _ => {}
                                        };
                                    }
                                }
                            }
                        },
                    );

                    if [&lhs_frontier, &rhs_frontier, &time_frontier]
                        .iter()
                        .all(|f| !f.less_equal(&Top) || f.frontier() == top_chain.borrow())
                    {
                        if cap.is_some() {
                            // End of stream: the observation sequence is final, so a
                            // parked beta that is resolvable now will never be
                            // revisited by an alpha- or time-input unpark — convert
                            // and emit before dropping the capability (until_agg
                            // does the same via release_all; neg_until flushes
                            // through its per-invocation compute_beta).
                            for (tuple, alpha) in alphas.iter_mut() {
                                let range = state_cleaner.get_mut(tuple);
                                alpha
                                    .flush_parked(&mut obs_seq, range)
                                    .into_iter()
                                    .for_each(|(tup, vals)| {
                                        ranges_to_result(tup, vals, &mut results);
                                    });
                            }
                            if !results.is_empty() {
                                let lowest_tp = results
                                    .iter()
                                    .map(|(_, vec)| vec[0].start())
                                    .min()
                                    .unwrap();
                                let mut send_result = results
                                    .drain()
                                    .collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                                if let Some(capas) = cap.as_mut() {
                                    output
                                        .session(&crate::types::min_stamp_clamped(capas, lowest_tp))
                                        .give_container(&mut send_result);
                                }
                            }
                        }
                        cap = None;
                    }
                }
            },
        );

        (rhs_attrs.clone(), output_stream)
    }

    fn until_agg(
        self,
        rhs_stream: MonitorStream<'scope, TDataTime>,
        time_stream: TimeStream<'scope, TDataTime>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions,
        agg_f: AggFunc,
        result_var: String,
        term: String,
        group_by: Vec<String>,
    ) -> MonitorReturn<'scope, TDataTime> {
        let (_, rhs_index_location) = get_common_variables(lhs_attrs.clone(), rhs_attrs.clone());

        let mut alphas: HashMap<Vec<Constant>, Box<dyn OverlapFreePartialSequencesFuture>> =
            HashMap::with_capacity_and_hasher(8, Default::default());
        // Wave 3 expiry agenda (General cleaner; mirror of since_agg).
        let mut key_index: BTreeSet<(usize, Vec<Constant>)> = BTreeSet::new();
        let mut hot_scratch: Vec<(usize, Vec<Constant>)> = Vec::new();
        let mut unseeded: std::collections::HashSet<Vec<Constant>> =
            std::collections::HashSet::new();
        let agenda_on = !interval.is_infinite();
        // PO-3: many keys fold into ONE GroupAggregationSeqs, so the hot arm's
        // index order is admissible only for commuting aggregators; Sum/Avg take
        // the order-preserving filtered-full arm.
        let reorder_safe = !matches!(agg_f, AggFunc::Sum | AggFunc::Avg);
        let mut obs_seq = ObservationSequence::init();
        let mut results: HashMap<Valuation, Vec<TransmissionRange>> = HashMap::with_capacity_and_hasher(8, Default::default());

        let group_by_indices = get_group_by_indices(&rhs_attrs, &group_by);
        let term_index = get_term_index(&rhs_attrs, term.clone()).unwrap();
        let mut aggreg: HashMap<Valuation, GroupAggregationSeqs> = HashMap::default();

        let mut highest_tp = 0usize;

        let top_chain = Antichain::from_elem(Top);
        let relevant_range = if interval.get_start() == 0 {
            eventually_relevant_range_0_b
        } else {
            eventually_relevant_range_a_b
        };

        let mut new_attrs = split_keys(rhs_attrs.clone(), &group_by_indices).0;
        new_attrs.insert(0, result_var);

        let output_stream = self.future_ternary_frontier(
            rhs_stream,
            time_stream,
            Pipeline,
            Pipeline,
            Pipeline,
            "Until finite",
            move |capability, _| {
                let mut notificator: FrontierNotificator<TDataTime> =
                    FrontierNotificator::default();
                let mut notifier = NotificatorWithMemory::init();
                let mut state_cleaner = TemporalStateCleanerGeneral::init(
                    options.get_future_temporal_clean_up(),
                    options.get_clean_up_step(),
                    options.get_clean_up_threshold(),
                );
                // Same gate as eventually_agg / neg_until: an infinite window
                // has no bounded downward reach, so it keeps the min-stamped
                // capability.
                let gapped = !interval.is_infinite();
                let (mut caps, mut cap) = if gapped {
                    (
                        timely::dataflow::operators::CapabilitySet::from_elem(capability),
                        None,
                    )
                } else {
                    (
                        timely::dataflow::operators::CapabilitySet::new(),
                        Some(capability),
                    )
                };
                // Forward-only floor high-water mark; see future_owed_hulls.
                let mut floor_hwm: usize = 0;
                let mut ua_max_tp: Option<usize> = None;
                let mut released_acc: Vec<(usize, usize)> = Vec::new();
                // Floor of the last open tail published; see the parked-state
                // claim at the end of the activation.
                let mut last_tail: Option<usize> = None;
                // Highest position released by the [a,∞) gap-based release; a later key can
                // report a numerically lower gap, so the bound must never move backwards.
                let mut agg_released_until: Option<usize> = None;

                move |(time_input, time_frontier),
                      (lhs_input, lhs_frontier),
                      (rhs_input, rhs_frontier),
                      output| {
                    time_input.for_each_time(|time, data| {
                        state_cleaner.register_time(time.time().clone());
                        if let Some((tp, _)) = time.time().bounds() {
                            ua_max_tp = Some(ua_max_tp.map_or(tp, |m: usize| m.max(tp)));
                            notificator.notify_at(time.delayed(&TimePoint(tp), 0));
                            // End-of-stream flush needs the highest registered tp
                            // (see since_agg): unregistered => releases up to 0 only.
                            notifier.register_time_point(tp);
                            let ts = data.flat_map(|d| d.drain(..)).next().unwrap();
                            obs_seq.insert(tp, ts);
                            highest_tp = max(highest_tp, tp);

                            let relevant_range_opt = if interval.is_infinite() {
                                eventually_relevant_range_a_inf(
                                    ts + interval.get_start(),
                                    &mut obs_seq,
                                    tp,
                                )
                            } else {
                                relevant_range(
                                    ts + interval.get_start(),
                                    ts + interval.get_raw_end(),
                                    &mut obs_seq,
                                    tp,
                                )
                            };
                            // [0,inf): BetaAlphaSequence0Inf::insert_time is
                            // unconditionally vec![] and does not even bind
                            // _stats, so this sweep is pure O(keys) waste per
                            // time event (landed precedent: until_infinite /
                            // eventually_infinite). Dropping the sweep's
                            // state_cleaner.get_mut calls is inert: get_mut
                            // only auto-registers ABSENT keys, and sweep keys
                            // are already registered via register_data.
                            let inf_0_arm =
                                interval.is_infinite() && interval.get_start() == 0;
                            if let Some(relevant_range) =
                                relevant_range_opt.filter(|_| !inf_0_arm)
                            {
                                let lo = relevant_range.start;
                                let hi = relevant_range.end;
                                #[cfg(any(test, feature = "agenda_shadow"))]
                                let mut shadow_processed: std::collections::HashSet<Vec<Constant>> =
                                    std::collections::HashSet::new();
                                if !agenda_on || !reorder_safe || lo == 0 {
                                    alphas.iter_mut().for_each(|(tuple, alpha)| {
                                        if agenda_on && alpha.band_reject(lo, hi) {
                                            return;
                                        }
                                        #[cfg(any(test, feature = "agenda_shadow"))]
                                        shadow_processed.insert(tuple.clone());
                                        let old_u = alpha.agenda_edge();
                                    let range = state_cleaner.get_mut(&tuple);
                                    alpha
                                        .insert_time(
                                            &mut obs_seq,
                                            relevant_range.clone(),
                                            tp,
                                            range,
                                        )
                                        .into_iter()
                                        .for_each(|(tup, vals)| {
                                            if !vals.is_empty() {
                                                let val_key =
                                                    reorder_agg_attributes(&tup, &group_by_indices);
                                                let cst = tup[term_index].clone();
                                                aggreg
                                                    .entry(val_key)
                                                    .or_insert(GroupAggregationSeqs::init(agg_f))
                                                    .insert(cst, vals);
                                            }
                                        });
                                        if agenda_on {
                                            let new_u = alpha.agenda_edge();
                                            if new_u != old_u {
                                                key_index.remove(&(old_u, tuple.clone()));
                                                key_index.insert((new_u, tuple.clone()));
                                            }
                                        }
                                    });
                                } else {
                                    hot_scratch.clear();
                                    hot_scratch.extend(key_index.range((lo, Vec::new())..).cloned());
                                    #[cfg(debug_assertions)]
                                    {
                                        let cand: std::collections::HashSet<&Vec<Constant>> =
                                            hot_scratch.iter().map(|(_, k)| k).collect();
                                        for (t, a) in alphas.iter() {
                                            debug_assert!(
                                                cand.contains(t) || a.band_reject(lo, hi),
                                                "until_agg agenda under-collected a key"
                                            );
                                        }
                                    }
                                    for (slot_u, key) in hot_scratch.drain(..) {
                                        let alpha = alphas.get_mut(&key).unwrap();
                                        if alpha.band_reject(lo, hi) {
                                            continue;
                                        }
                                        #[cfg(any(test, feature = "agenda_shadow"))]
                                        shadow_processed.insert(key.clone());
                                        let tuple = &key;
                                    let range = state_cleaner.get_mut(&tuple);
                                    alpha
                                        .insert_time(
                                            &mut obs_seq,
                                            relevant_range.clone(),
                                            tp,
                                            range,
                                        )
                                        .into_iter()
                                        .for_each(|(tup, vals)| {
                                            if !vals.is_empty() {
                                                let val_key =
                                                    reorder_agg_attributes(&tup, &group_by_indices);
                                                let cst = tup[term_index].clone();
                                                aggreg
                                                    .entry(val_key)
                                                    .or_insert(GroupAggregationSeqs::init(agg_f))
                                                    .insert(cst, vals);
                                            }
                                        });
                                        let new_u = alpha.agenda_edge();
                                        if new_u != slot_u {
                                            key_index.remove(&(slot_u, key.clone()));
                                            key_index.insert((new_u, key.clone()));
                                        }
                                    }
                                }
                                if agenda_on {
                                    // Per-key seed-repair: replay the sweep's seeding bracket for
                                    // keys skipped while their RangeStats is empty.
                                    unseeded.retain(|k| {
                                        let Some(alpha) = alphas.get(k) else {
                                            return false;
                                        };
                                        let stats = state_cleaner.get_mut(k);
                                        if !stats.is_empty() {
                                            return false;
                                        }
                                        match alpha.first_stats_triple() {
                                            Some((mn, mx, n)) => {
                                                stats.update_range_general(
                                                    mn as f64, mx as f64, mn as f64, mx as f64, n, n,
                                                );
                                                false
                                            }
                                            None => true,
                                        }
                                    });
                                }
                                #[cfg(any(test, feature = "agenda_shadow"))]
                                if agenda_on {
                                    let unprocessed: Vec<Vec<Constant>> = alphas
                                        .keys()
                                        .filter(|k| !shadow_processed.contains(*k))
                                        .cloned()
                                        .collect();
                                    for k in unprocessed {
                                        let a = alphas.get_mut(&k).unwrap();
                                        assert!(a.band_reject(lo, hi), "shadow: unprocessed key not rejected");
                                        let info_before = a.get_information(None);
                                        let edge_before = a.agenda_edge();
                                        let mut scratch =
                                            crate::building_blocks::stats_data_structures::range_stats::RangeStats::init(0.0, 0.0);
                                        let out = a.insert_time(&mut obs_seq, relevant_range.clone(), tp, &mut scratch);
                                        assert!(out.is_empty(), "shadow: skipped key emitted");
                                        assert_eq!(info_before, a.get_information(None));
                                        assert_eq!(edge_before, a.agenda_edge());
                                    }
                                }
                            }
                        }
                    });

                    lhs_input.for_each_time(|time, data| {
                        state_cleaner.register_time(time.time().clone());
                        if let Some((tp, _)) = time.time().bounds() {
                            notificator.notify_at(time.delayed(&TimePoint(tp), 0));
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                let old_u = if !alphas.contains_key(&tuple) {
                                    state_cleaner.register_data(tuple.clone());
                                        alphas.insert(
                                        tuple.clone(),
                                        init_overlap_free_partial_future(interval),
                                        );
                                    unseeded.insert(tuple.clone());
                                    None
                                } else {
                                    Some(alphas.get(&tuple).unwrap().agenda_edge())
                                };

                                let pseq = alphas.get_mut(&tuple).unwrap();
                                let range = state_cleaner.get_mut(&tuple);
                                pseq.insert_alpha(sats, &mut obs_seq, range)
                                    .into_iter()
                                    .for_each(|(tup, vals)| {
                                        if !vals.is_empty() {
                                            let val_key =
                                                reorder_agg_attributes(&tup, &group_by_indices);
                                            let cst = tup[term_index].clone();
                                            aggreg
                                                .entry(val_key)
                                                .or_insert(GroupAggregationSeqs::init(agg_f))
                                                .insert(cst, vals);
                                        }
                                    });
                                                            // Index maintenance (I1).
                                if agenda_on {
                                    let new_u = alphas.get(&tuple).unwrap().agenda_edge();
                                    match old_u {
                                        None => {
                                            key_index.insert((new_u, tuple.clone()));
                                        }
                                        Some(old_u) if old_u != new_u => {
                                            key_index.remove(&(old_u, tuple.clone()));
                                            key_index.insert((new_u, tuple.clone()));
                                        }
                                        _ => {}
                                    }
                                }
}
                        }
                    });

                    rhs_input.for_each_time(|time, data| {
                        state_cleaner.register_time(time.time().clone());
                        if let Some((tp, _)) = time.time().bounds() {
                            notificator.notify_at(time.delayed(&TimePoint(tp), 0));
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                let key_assignments =
                                    split_keys_values(tuple.clone(), &rhs_index_location);
                                let old_u = if !alphas.contains_key(&key_assignments) {
                                    state_cleaner.register_data(key_assignments.clone());
                                        alphas.insert(
                                        key_assignments.clone(),
                                        init_overlap_free_partial_future(interval),
                                        );
                                    unseeded.insert(key_assignments.clone());
                                    None
                                } else {
                                    Some(alphas.get(&key_assignments).unwrap().agenda_edge())
                                };

                                let pseq = alphas.get_mut(&key_assignments).unwrap();
                                let range = state_cleaner.get_mut(&key_assignments);
                                flatten_transmission_ranges(sats).iter().for_each(|tp| {
                                    let vals =
                                        pseq.insert_beta(&tuple, *tp, &mut obs_seq, range);
                                    if !vals.is_empty() {
                                        let val_key =
                                            reorder_agg_attributes(&tuple, &group_by_indices);
                                        let cst = tuple[term_index].clone();
                                        aggreg
                                            .entry(val_key)
                                            .or_insert(GroupAggregationSeqs::init(agg_f))
                                            .insert(cst, vals);
                                    }
                                });
                                                            // Index maintenance (I1).
                                if agenda_on {
                                    let new_u = alphas.get(&key_assignments).unwrap().agenda_edge();
                                    match old_u {
                                        None => {
                                            key_index.insert((new_u, key_assignments.clone()));
                                        }
                                        Some(old_u) if old_u != new_u => {
                                            key_index.remove(&(old_u, key_assignments.clone()));
                                            key_index.insert((new_u, key_assignments.clone()));
                                        }
                                        _ => {}
                                    }
                                }
}
                        }
                    });

                    // DUAL EROSION (future aggregation release). Today's gate
                    // takes the scalar frontier floor and releases below
                    // `safe_cut_off(top, b)`, which is exactly this rule with
                    // the settled set assumed to be ONE PREFIX. On a gapped
                    // input the settled set is a union of regions, and every
                    // region has its own erosion: over `[s, e]` a parked
                    // position is final when its whole window lies at or below
                    // `e`, i.e. strictly below `safe_cut_off(e, b)`. `e` is
                    // settled, so its date is resolved and the inversion is the
                    // same guarded one the scalar path uses.
                    //
                    // Purely ADDITIVE: it reaches only regions ABOVE the
                    // straggler that the scalar floor can never see. Skipped for
                    // infinite windows (no window top to erode against).
                    if !interval.is_infinite() {
                        let cut = crate::types::SettledCut::from_frontiers(
                            &[time_frontier.frontier(),
                                lhs_frontier.frontier(),
                                rhs_frontier.frontier()],
                            usize::MAX,
                        );
                        for (region_lo, region_hi) in cut.settled_regions() {
                            let Some(a) =
                                safe_cut_off(region_hi, interval.get_raw_end(), &mut obs_seq)
                            else {
                                continue;
                            };
                            if a > region_lo {
                                aggreg.retain(|tup, agg| {
                                    CleanUp::Keep
                                        == agg.release_range(
                                            region_lo,
                                            a - 1,
                                            tup.clone(),
                                            &mut results,
                                        )
                                });
                            }
                        }
                    }

                    if let Some(tp) = notifier.highest_tp(vec![
                        time_frontier.frontier().scalar(),
                        lhs_frontier.frontier().scalar(),
                        rhs_frontier.frontier().scalar(),
                    ]) {
                        if interval.is_infinite() {
                            // [a,∞): a position is final once every key's alpha sequence has a
                            // confirmed gap above it — alpha continuity to any future beta is
                            // broken, so no new contribution can reach it. A key that has not
                            // appeared below the frontier can never reach back either.
                            let mut gaps: Vec<usize> = Vec::with_capacity(alphas.len());
                            let mut no_gap = false;
                            alphas.iter_mut().for_each(|(_, pseq)| {
                                if let Some(gap) = pseq.has_gap(tp) {
                                    gaps.push(gap)
                                } else {
                                    no_gap = true
                                }
                            });

                            let bound_opt = if no_gap {
                                None
                            } else {
                                gaps.iter().min().copied().or(Some(tp))
                            };

                            if let Some(bound) = bound_opt {
                                let advance = match agg_released_until {
                                    None => true,
                                    Some(prev) => bound > prev,
                                };
                                if advance {
                                    agg_released_until = Some(bound);
                                    aggreg.retain(|tup, agg| {
                                        CleanUp::Keep
                                            == agg.release(bound, tup.clone(), &mut results)
                                    });

                                    if gapped {
                                        if !results.is_empty() {
                                            let send_result = results
                                                .drain()
                                                .collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                                            for (emit_cap, mut part) in
                                                crate::types::emit_cover_partitioned(&caps, send_result)
                                            {
                                                output.session(&emit_cap).give_container(&mut part);
                                            }
                                        }
                                    } else if let Some(cap) = cap.as_mut() {
                                        if !results.is_empty() {
                                            let lowest_tp = results
                                                .iter()
                                                .map(|(_, vec)| vec[0].start())
                                                .min()
                                                .unwrap();
                                            let mut send_result =
                                                results.drain().collect::<Vec<(
                                                    Valuation,
                                                    Vec<TransmissionRange>,
                                                )>>(
                                                );
                                            output
                                                .session(&crate::types::min_stamp_clamped(cap, lowest_tp))
                                                .give_container(&mut send_result);
                                        }

                                        crate::types::advance_held_tp(cap, bound);
                                    }
                                }
                            }
                        } else if let Some(a) =
                            safe_cut_off(tp, interval.get_raw_end(), &mut obs_seq)
                        {
                            // `a` is the first position with ts == ts(tp) - b, resolved
                            // in the correct domain (tp -> ts, then ts -> first tp) by
                            // safe_cut_off and clamped to the frontier: a later beta with
                            // a tied timestamp still reaches its window edge, so release
                            // only strictly below it.
                            if a > 0 {
                                let bound = a - 1;
                                aggreg.retain(|tup, agg| {
                                    CleanUp::Keep
                                        == agg.release(bound, tup.clone(), &mut results)
                                });

                                if gapped {
                                    if !results.is_empty() {
                                        let send_result = results
                                            .drain()
                                            .collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                                        for (emit_cap, mut part) in
                                            crate::types::emit_cover_partitioned(&caps, send_result)
                                        {
                                            output.session(&emit_cap).give_container(&mut part);
                                        }
                                    }
                                } else if let Some(cap) = cap.as_mut() {
                                    if !results.is_empty() {
                                        let lowest_tp = results
                                            .iter()
                                            .map(|(_, vec)| vec[0].start())
                                            .min()
                                            .unwrap();
                                        let mut send_result =
                                            results.drain().collect::<Vec<(
                                                Valuation,
                                                Vec<TransmissionRange>,
                                            )>>(
                                            );
                                        output
                                            .session(&crate::types::min_stamp_clamped(cap, lowest_tp))
                                            .give_container(&mut send_result);
                                    }
                                }
                            }
                        }
                    }

                    // Runs after the release block: the release bound is computed over
                    // the pre-GC alphas map, pending aggregates live in `aggreg` (which
                    // GC never touches), and the variant clean_up is gap-gated
                    // internally, so it only drains state that can no longer emit
                    // values for any unreleased position.
                    // [a,∞) may run GC again: PartialSequence::clean_up records an
                    // evidence watermark, so when cleanup empties a surviving key's
                    // alpha sequence, has_gap(tp) keeps answering Some(tp) for every
                    // tp at/above the cleanup bound — exactly the index == len answer
                    // of the uncleaned sequence. The gap-based release above queries
                    // at tp = min-frontier - 1, and the GC bound safe_cut_off derives
                    // from the same frontiers in this round (release runs first), so
                    // every later release query is >= the watermark and the release
                    // sees answers identical to the no-GC baseline.
                    if let Some((frontier_tp, to_clean)) = state_cleaner
                        .highest_tp_to_clean_up_future(
                            vec![
                                lhs_frontier.frontier().scalar(),
                                rhs_frontier.frontier().scalar(),
                                time_frontier.frontier().scalar(),
                            ],
                            interval.get_raw_end(),
                            &mut obs_seq,
                        )
                    {
                        let mut to_remove = Vec::new();
                        for a_key in to_clean.iter() {
                            if let Some(inner_map) = alphas.get_mut(a_key) {
                                if CleanUp::CleanUp
                                    == inner_map
                                        .clean_up(frontier_tp, state_cleaner.get_mut(a_key))
                                {
                                    to_remove.push(a_key.clone());
                                }
                            }
                        }
                        for key in to_remove {
                            let _ = alphas.remove(&key);
                            state_cleaner.remove_data(&key);
                        }
                        if agenda_on {
                            for k in to_clean.iter() {
                                if alphas.contains_key(k) {
                                    unseeded.insert(k.clone());
                                }
                            }
                            key_index.clear();
                            for (t, a) in alphas.iter() {
                                key_index.insert((a.agenda_edge(), t.clone()));
                            }
                        }
                    }

                    // Hoisted out of the per-notification closure: aggreg is
                    // not mutated inside the loop, and the scan is O(#groups).
                    let parked_min = aggreg
                        .values()
                        .filter_map(|agg| agg.lowest_pending_tp())
                        .min();
                    notificator.for_each(
                        &[&time_frontier, &lhs_frontier, &rhs_frontier],
                        |time, _| {
                            if let Some((tp, _)) = time.time().bounds() {
                                // Domain-correct tp bound via safe_cut_off (see
                                // until_finite); forward-only downgrade.
                                if !interval.is_infinite() {
                                    if let Some(bound) =
                                        safe_cut_off(tp, interval.get_raw_end(), &mut obs_seq)
                                    {
                                        // Unlike until_finite, verdicts here are not
                                        // emitted where they are computed: they park in
                                        // `aggreg` until a release round drains them at
                                        // their own timepoint, and the release block is
                                        // gated on safe_cut_off resolving at the
                                        // notifier high (Empty when ts(high) - b has no
                                        // carrier => release skipped) while this loop
                                        // resolves per notified tp. Never downgrade past
                                        // the lowest parked aggregate position, or the
                                        // later release / EOS release_all emission
                                        // panics in delayed() (reverse-mode repro on
                                        // agg_ab_small.csv: cap 4 vs parked tp 1).
                                        let bound = match parked_min {
                                            Some(parked_min) => bound.min(parked_min),
                                            None => bound,
                                        };
                                        // On the gapped path the owed set
                                        // published at the end of the activation
                                        // IS the advance, and it already refuses
                                        // to step over a live island, so the
                                        // parked_min clamp above is not needed
                                        // either.
                                        if let Some(cap) = cap.as_mut() {
                                            crate::types::advance_held_tp(cap, bound);
                                        }
                                    }
                                }
                            }
                        },
                    );


                    // The islands pass can produce results in an activation
                    // where the scalar gate does not fire (its bound is the
                    // frontier FLOOR, pinned by the straggler), so emit here
                    // too. Runs before any capability advance below.
                    if !results.is_empty() {
                        if gapped {
                            let send_result = results
                                .drain()
                                .collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                            for (emit_cap, mut part) in
                                crate::types::emit_cover_partitioned(&caps, send_result)
                            {
                                output.session(&emit_cap).give_container(&mut part);
                            }
                        } else if let Some(capas) = cap.as_mut() {
                            let lowest_tp =
                                results.iter().map(|(_, vec)| vec[0].start()).min().unwrap();
                            let mut send_result = results
                                .drain()
                                .collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                            output
                                .session(&crate::types::min_stamp_clamped(capas, lowest_tp))
                                .give_container(&mut send_result);
                        }
                    }
                    if [&lhs_frontier, &rhs_frontier, &time_frontier]
                        .iter()
                        .all(|f| !f.less_equal(&Top) || f.frontier() == top_chain.borrow())
                    {
                        for (tup, agg) in aggreg.iter_mut() {
                            agg.release_all(tup.clone(), &mut results);
                        }

                        if !results.is_empty() {
                            if gapped {
                                let send_result = results
                                    .drain()
                                    .collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                                for (emit_cap, mut part) in
                                    crate::types::emit_cover_partitioned(&caps, send_result)
                                {
                                    output.session(&emit_cap).give_container(&mut part);
                                }
                            } else if let Some(capas) = cap.as_mut() {
                                let lowest_tp =
                                    results.iter().map(|(_, vec)| vec[0].start()).min().unwrap();
                                let mut send_result = results
                                    .drain()
                                    .collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                                output
                                    .session(&crate::types::min_stamp_clamped(capas, lowest_tp))
                                    .give_container(&mut send_result);
                            }
                        }

                        if !gapped {
                            cap = None;
                        }
                    }

                    // Owed hulls as the LAST statement, plus the parked-state
                    // claim. Identical treatment to eventually_agg; see the
                    // commentary there for why the previous tail is re-published
                    // rather than a fresh `open(parked_min)` synthesised.
                    if gapped {
                        // The drain floor: lowest position still parked after
                        // every release pass of this activation. Passed as a cap
                        // so the published floor can never claim completion of a
                        // position this operator has not actually emitted.
                        let drain_floor = aggreg
                            .values()
                            .filter_map(|agg| agg.lowest_pending_tp())
                            .min();
                        let (mut owed, mut best_effort) = future_owed_hulls(
                            &[
                                time_frontier.frontier(),
                                lhs_frontier.frontier(),
                                rhs_frontier.frontier(),
                            ],
                            time_frontier.frontier(),
                            &mut obs_seq,
                            interval.get_raw_end(),
                            &mut floor_hwm,
                            drain_floor,
                        );
                        let still_parked = aggreg
                            .values()
                            .filter_map(|agg| agg.lowest_pending_tp())
                            .min();
                        // Same regression check as eventually_agg: nothing may
                        // remain parked below the published floor. Added so this
                        // operator's zeros mean "clean" rather than "not probed".
                        if std::env::var_os("TIMELYMON_PARKPROBE").is_some() {
                            let floor = owed
                                .iter()
                                .filter_map(|e| e.bounds())
                                .map(|(lo, _)| lo)
                                .min();
                            if let (Some(pk), Some(f)) = (still_parked, floor) {
                                if pk < f {
                                    eprintln!(
                                        "[PARK-VIOLATION until_agg] parked_min={pk} < published_floor={f} owed={owed:?}"
                                    );
                                }
                            }
                        }
                        let has_tail = owed
                            .iter()
                            .filter_map(|e| e.bounds())
                            .any(|(_, hi)| hi == usize::MAX);
                        if has_tail {
                            last_tail = owed
                                .iter()
                                .filter_map(|e| e.bounds())
                                .find(|(_, hi)| *hi == usize::MAX)
                                .map(|(lo, _)| lo);
                        } else if still_parked.is_some() {
                            if let Some(t) = last_tail {
                                owed.push(TDataTime::open(t));
                            }
                        }
                        // Rule floor, same as eventually_agg: gap-plus-tail
                        // complement of the accumulated entitlement over the
                        // three-plane cut; the computation above is overwritten
                        // and dies at the teardown step.
                        {
                            let rc = crate::types::SettledCut::from_frontiers(
                                &[
                                    time_frontier.frontier(),
                                    lhs_frontier.frontier(),
                                    rhs_frontier.frontier(),
                                ],
                                ua_max_tp.map_or(0, |m| m + 1),
                            );
                            let rdrained = time_frontier.frontier().is_empty()
                                && lhs_frontier.frontier().is_empty()
                                && rhs_frontier.frontier().is_empty();
                            for (lo, hi) in rc.settled_regions() {
                                let Some(a) =
                                    safe_cut_off(hi, interval.get_raw_end(), &mut obs_seq)
                                else {
                                    continue;
                                };
                                if a > lo {
                                    released_acc.push((lo, a - 1));
                                }
                            }
                            released_acc.sort_unstable();
                            let mut merged: Vec<(usize, usize)> = Vec::new();
                            for (lo, hi) in released_acc.drain(..) {
                                match merged.last_mut() {
                                    Some((_, mh)) if lo <= mh.saturating_add(1) => {
                                        *mh = (*mh).max(hi)
                                    }
                                    _ => merged.push((lo, hi)),
                                }
                            }
                            released_acc = merged;
                            owed = if rdrained {
                                Vec::new()
                            } else {
                                let mut o: Vec<TDataTime> = Vec::new();
                                let mut cursor = 0usize;
                                for (lo, hi) in released_acc.iter().copied() {
                                    if lo > cursor {
                                        o.push(TDataTime::covering(cursor, lo - 1));
                                    }
                                    cursor = cursor.max(hi.saturating_add(1));
                                }
                                o.push(TDataTime::open(cursor));
                                o
                            };
                            best_effort.clear();
                        }
                        crate::types::downgrade_owed_hulls(&mut caps, (owed, best_effort));
                    }
                }
            },
        );

        (new_attrs, output_stream)
    }

    fn next(
        self,
        time_stream: TimeStream<'scope, TDataTime>,
        attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions,
    ) -> MonitorReturn<'scope, TDataTime> {
        let mut obs_seq = ObservationSequence::init();
        let mut results: HashMap<Valuation, Vec<TransmissionRange>> = HashMap::with_capacity_and_hasher(8, Default::default());
        let mut betas: HashMap<Vec<Constant>, Box<dyn OverlapFreeSequencesFuture>> =
            HashMap::with_capacity_and_hasher(8, Default::default());
        let mut state_cleaner = TemporalStateCleanerSpecial::init(
            options.get_future_temporal_clean_up(),
            options.get_clean_up_step(),
        );

        let top_chain = Antichain::from_elem(Top);

        let output =
            self.binary_frontier(time_stream, Pipeline, Pipeline, "Next", |capability, _| {
                let mut notificator: FrontierNotificator<TDataTime> =
                    FrontierNotificator::default();
                let mut caps =
                    timely::dataflow::operators::CapabilitySet::from_elem(capability);
                // Forward-only floor high-water mark; see future_owed_hulls.
                let mut floor_hwm: usize = 0;

                let mut held_advance = crate::types::HeldCapabilityAdvance::default();
                move |(data_input, data_frontier), (time_input, time_frontier), output| {
                    time_input.for_each_time(|time, data| {
                        if let Some((tp, _)) = time.time().bounds() {
                            state_cleaner.register_time(time.time().clone());
                            notificator.notify_at(time.delayed(&TimePoint(tp), 0));
                            let ts = data.flat_map(|d| d.drain(..)).next().unwrap();
                            obs_seq.insert(tp, ts);

                            betas.iter_mut().for_each(|(tup, sats)| {
                                let (old_min, old_max, old_n) = sats.min_max_len();
                                let vals = sats.update(
                                    &mut obs_seq,
                                    (if tp > 0 { tp - 1 } else { 0 })..tp + 1,
                                );
                                let (new_min, new_max, new_n) = sats.min_max_len();
                                state_cleaner
                                    .update_range(old_min, old_max, new_min, new_max, old_n, new_n);
                                if !vals.is_empty() {
                                    ranges_to_result(tup.clone(), vals, &mut results);
                                }
                            });
                        }

                        if !results.is_empty() {
                            // Partitioned emission from the owed set.
                            let send_result = results
                                .drain()
                                .collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                            for (emit_cap, mut part) in
                                crate::types::emit_cover_partitioned(&caps, send_result)
                            {
                                output.session(&emit_cap).give_container(&mut part);
                            }
                        }
                    });

                    data_input.for_each_time(|time, data| {
                        if let Some((tp, _)) = time.time().bounds() {
                            state_cleaner.register_time(time.time().clone());
                            notificator.notify_at(time.delayed(&TimePoint(tp), 0));
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                if !betas.contains_key(&tuple) {
                                    betas.insert(
                                        tuple.clone(),
                                        init_overlap_free_future_next(interval),
                                    );
                                }

                                let beta_sats = betas.get_mut(&tuple).unwrap();
                                let (old_min, old_max, old_n) = beta_sats.min_max_len();
                                let vals = flatten_transmission_ranges(sats)
                                    .into_iter()
                                    .flat_map(|tp| beta_sats.insert_beta(tp, &mut obs_seq))
                                    .collect::<Vec<Range<usize>>>();

                                let (new_min, new_max, new_n) = beta_sats.min_max_len();
                                state_cleaner
                                    .update_range(old_min, old_max, new_min, new_max, old_n, new_n);

                                ranges_to_result(tuple, vals, &mut results);
                            }
                        }

                        if !results.is_empty() {
                            // Partitioned emission from the owed set.
                            let send_result = results
                                .drain()
                                .collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                            for (emit_cap, mut part) in
                                crate::types::emit_cover_partitioned(&caps, send_result)
                            {
                                output.session(&emit_cap).give_container(&mut part);
                            }
                        }
                    });

                    if let Some(tp) = state_cleaner.highest_tp_to_clean_up_future(
                        vec![
                            time_frontier.frontier().scalar(),
                            data_frontier.frontier().scalar(),
                        ],
                        interval.get_raw_end(),
                        &mut obs_seq,
                    ) {
                        betas.retain(|_, beta| {
                            CleanUp::Keep == beta.clean_up(tp, &mut state_cleaner)
                        });
                        if tp > 0 {
                            obs_seq.clean_up_tp(tp - 1);
                        }
                        state_cleaner.dynamic_adapting();
                    }

                    // A notified time is NOT a prefix boundary any more, so both
                    // the dating cut and the capability advance are clamped to what
                    // the frontiers actually settle. Without this, a notification
                    // above a live island would discard the timestamps of
                    // time-points whose data has not arrived.
                    let settled = crate::types::settled_floor([
                        data_frontier.frontier(),
                        time_frontier.frontier(),
                    ]);
                    notificator.for_each(&[&data_frontier, &time_frontier], |time, _| {
                        if let Some((tp, _)) = time.time().bounds() {
                            // Next's verdict horizon is one step regardless of the interval.
                            if tp > 0 {
                                let cut_off = match settled {
                                    Some(f) => (tp - 1).min(f),
                                    None => tp - 1,
                                };
                                held_advance.notified(cut_off);
                                obs_seq.clean_up_tp(cut_off);
                            }
                        }
                    });
                    // The notificator above still drives obs_seq GC; only the
                    // CAPABILITY advance moves to the owed-hull downgrade below.
                    // (`held_advance` already clamped by the settled floor, the
                    // sanctioned clamp, so `next` never had the Bug 8 overshoot;
                    // the conversion is for gap PUBLICATION, not race safety.)
                    let _ = &held_advance;

                    // Owed hulls for a ONE-STEP operator: an output at tp t reads
                    // input at t+1, so a pending input island [p, q] owes outputs
                    // over [p-1, q] and the open tail shifts down by one. No ts
                    // arithmetic is involved (the horizon is one time-point
                    // regardless of the interval), so `future_owed_hulls`'
                    // window inversion does not apply and would only add its
                    // failure modes. The forward-only high-water mark is kept:
                    // the input floor can still regress under island retirement.
                    {
                        let mut owed: Vec<TDataTime> = Vec::new();
                        let mut islands: Vec<(usize, usize)> = [
                            data_frontier.frontier(),
                            time_frontier.frontier(),
                        ]
                        .iter()
                        .flat_map(|f| f.iter())
                        .filter_map(|el| el.bounds())
                        .filter(|(_, hi)| *hi != usize::MAX)
                        .collect();
                        islands.sort_unstable();
                        islands.dedup();
                        let in_tail = [data_frontier.frontier(), time_frontier.frontier()]
                            .iter()
                            .flat_map(|f| f.iter())
                            .filter_map(|el| el.bounds())
                            .filter(|(_, hi)| *hi == usize::MAX)
                            .map(|(lo, _)| lo)
                            .min();
                        let open_floor = in_tail.map(|t| {
                            let cand = t.saturating_sub(1).max(floor_hwm);
                            floor_hwm = cand;
                            cand
                        });
                        for (p, q) in islands {
                            let lo = p.saturating_sub(1).max(floor_hwm);
                            if open_floor.is_some_and(|f| lo >= f) {
                                continue;
                            }
                            if lo <= q {
                                owed.push(TDataTime::covering(lo, q));
                            }
                        }
                        if let Some(f) = open_floor {
                            owed.push(TDataTime::open(f));
                        }
                        crate::types::downgrade_owed_hulls(&mut caps, (owed, Vec::new()));
                    }
                }
            });

        (attrs.clone(), output)
    }

    fn eventually_finite(
        self,
        time_stream: TimeStream<'scope, TDataTime>,
        attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions,
    ) -> MonitorReturn<'scope, TDataTime> {
        let mut obs_seq = ObservationSequence::init();
        let top_chain = Antichain::from_elem(Top);

        let mut results: HashMap<Valuation, Vec<TransmissionRange>> = HashMap::with_capacity_and_hasher(8, Default::default());
        let mut betas: HashMap<Vec<Constant>, Box<dyn OverlapFreeSequencesFuture>> =
            HashMap::with_capacity_and_hasher(8, Default::default());
        // Hot-key index (expiry agenda). I1: exactly the keys of `betas`,
        // each in exactly one slot, at slot value == its current
        // agenda_edge(). tp axis only; non-destructive queries.
        let mut key_index: BTreeSet<(usize, Vec<Constant>)> = BTreeSet::new();
        let mut hot_scratch: Vec<(usize, Vec<Constant>)> = Vec::new();

        let eventually_relevant_range = if interval.get_start() == 0 {
            eventually_relevant_range_0_b
        } else {
            eventually_relevant_range_a_b
        };

        let output_stream = self.future_binary_frontier(
            time_stream,
            Pipeline,
            Pipeline,
            "Eventually finite",
            move |capability, _info| {
                // The FrontierNotificator is GONE: its capability advance was
                // the Bug 8 race. The owed-hull downgrade below derives the
                // trailing floor from the FRONTIER instead.
                let mut state_cleaner = TemporalStateCleanerSpecial::init(
                    options.get_future_temporal_clean_up(),
                    options.get_clean_up_step(),
                );
                let mut caps =
                    timely::dataflow::operators::CapabilitySet::from_elem(capability);
                // Forward-only floor high-water mark; see future_owed_hulls.
                let mut floor_hwm: usize = 0;

                move |(time_input, time_frontier), (data_input, data_frontier), output| {
                    time_input.for_each_time(|time, data| {
                        state_cleaner.register_time(time.time().clone());
                        if let Some((tp, _)) = time.time().bounds() {
                            let ts = data.flat_map(|d| d.drain(..)).next().unwrap();
                            obs_seq.insert(tp, ts);

                            if let Some(relevant_range) = eventually_relevant_range(
                                ts + interval.get_start(),
                                ts + interval.get_raw_end(),
                                &mut obs_seq,
                                tp,
                            ) {
                                let lo = relevant_range.start;
                                let hi = relevant_range.end;
                                #[cfg(any(test, feature = "agenda_shadow"))]
                                let mut shadow_processed: std::collections::HashSet<
                                    Vec<Constant>,
                                > = std::collections::HashSet::new();

                                // Seed-repair (Special cleaner, once mirror):
                                // reproduce the sweep's post-reset first-key
                                // seeding exactly; fallback if map-iteration
                                // determinism is ever lost: GC cadence drifts
                                // but stays emission-neutral on the tp axis
                                // (safe_cut_off frontier bound).
                                let mut seed_front: Option<Vec<Constant>> = None;
                                if state_cleaner.is_reset() {
                                    if let Some((k0, s0)) = betas.iter_mut().next() {
                                        if s0.band_reject(lo, hi) {
                                            let (m, mx, n) = s0.min_max_len();
                                            state_cleaner.insert_range(m, mx, n);
                                        } else {
                                            seed_front = Some(k0.clone());
                                        }
                                    }
                                }

                                if lo == 0 {
                                    betas.iter_mut().for_each(|(tup, beta_sats)| {
                                        if beta_sats.band_reject(lo, hi) {
                                            return;
                                        }
                                        #[cfg(any(test, feature = "agenda_shadow"))]
                                        shadow_processed.insert(tup.clone());
                                        let old_u = beta_sats.agenda_edge();
                                        let (old_min, old_max, old_n) = beta_sats.min_max_len();
                                        let vals = beta_sats
                                            .update(&mut obs_seq, relevant_range.clone());
                                        let (new_min, new_max, new_n) = beta_sats.min_max_len();
                                        state_cleaner.update_range(
                                            old_min, old_max, new_min, new_max, old_n, new_n,
                                        );
                                        let new_u = beta_sats.agenda_edge();
                                        if new_u != old_u {
                                            key_index.remove(&(old_u, tup.clone()));
                                            key_index.insert((new_u, tup.clone()));
                                        }
                                        if !vals.is_empty() {
                                            ranges_to_result(tup.clone(), vals, &mut results);
                                        }
                                    });
                                } else {
                                    hot_scratch.clear();
                                    hot_scratch
                                        .extend(key_index.range((lo, Vec::new())..).cloned());
                                    if let Some(k0) = seed_front {
                                        if let Some(pos) =
                                            hot_scratch.iter().position(|(_, k)| *k == k0)
                                        {
                                            hot_scratch.swap(0, pos);
                                        } else {
                                            debug_assert!(
                                                false,
                                                "seed key not collected (PO-E3)"
                                            );
                                        }
                                    }
                                    #[cfg(debug_assertions)]
                                    {
                                        let cand: std::collections::HashSet<&Vec<Constant>> =
                                            hot_scratch.iter().map(|(_, k)| k).collect();
                                        for (tup, beta) in betas.iter() {
                                            debug_assert!(
                                                cand.contains(tup)
                                                    || beta.band_reject(lo, hi),
                                                "eventually agenda under-collected a key"
                                            );
                                        }
                                    }
                                    // GC-liveness heartbeat (stats no-op while
                                    // seed-repair exists; insurance).
                                    if hot_scratch.is_empty() {
                                        if let Some((_, tup)) =
                                            key_index.iter().next().cloned()
                                        {
                                            let beta_sats = betas.get_mut(&tup).unwrap();
                                            let (mn, mx, n) = beta_sats.min_max_len();
                                            state_cleaner.update_range(mn, mx, mn, mx, n, n);
                                        }
                                    }
                                    for (slot_u, tup) in hot_scratch.drain(..) {
                                        let beta_sats = betas.get_mut(&tup).unwrap();
                                        if beta_sats.band_reject(lo, hi) {
                                            continue;
                                        }
                                        #[cfg(any(test, feature = "agenda_shadow"))]
                                        shadow_processed.insert(tup.clone());
                                        let (old_min, old_max, old_n) = beta_sats.min_max_len();
                                        let vals = beta_sats
                                            .update(&mut obs_seq, relevant_range.clone());
                                        let (new_min, new_max, new_n) = beta_sats.min_max_len();
                                        state_cleaner.update_range(
                                            old_min, old_max, new_min, new_max, old_n, new_n,
                                        );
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

                                #[cfg(any(test, feature = "agenda_shadow"))]
                                {
                                    // Shadow oracle: skipped keys must take
                                    // update()'s no-op path. Stats brackets
                                    // are operator-level here, so no scratch
                                    // stats are involved.
                                    let unprocessed: Vec<Vec<Constant>> = betas
                                        .keys()
                                        .filter(|k| !shadow_processed.contains(*k))
                                        .cloned()
                                        .collect();
                                    for tup in unprocessed {
                                        let beta_sats = betas.get_mut(&tup).unwrap();
                                        assert!(
                                            beta_sats.band_reject(lo, hi),
                                            "shadow: unprocessed eventually key not band-rejected"
                                        );
                                        let before = beta_sats.min_max_len();
                                        let edge_before = beta_sats.agenda_edge();
                                        let vals = beta_sats
                                            .update(&mut obs_seq, relevant_range.clone());
                                        assert!(
                                            vals.is_empty(),
                                            "shadow: skipped eventually key would have emitted"
                                        );
                                        assert_eq!(
                                            before,
                                            beta_sats.min_max_len(),
                                            "shadow: skipped eventually key mutated state"
                                        );
                                        assert_eq!(
                                            edge_before,
                                            beta_sats.agenda_edge(),
                                            "shadow: skipped eventually key moved its edge"
                                        );
                                    }
                                }
                            }
                        }
                    });

                    data_input.for_each_time(|time, data| {
                        state_cleaner.register_time(time.time().clone());
                        if let Some((tp, _)) = time.time().bounds() {
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                let old_u = if !betas.contains_key(&tuple) {
                                    betas.insert(
                                        tuple.clone(),
                                        init_overlap_free_future_eventually(interval),
                                    );
                                    None
                                } else {
                                    Some(betas.get(&tuple).unwrap().agenda_edge())
                                };

                                let beta_sats = betas.get_mut(&tuple).unwrap();
                                let (old_min, old_max, old_n) = beta_sats.min_max_len();
                                let vals = flatten_transmission_ranges(sats)
                                    .into_iter()
                                    .flat_map(|tp| beta_sats.insert_beta(tp, &mut obs_seq))
                                    .collect::<Vec<Range<usize>>>();
                                let (new_min, new_max, new_n) = beta_sats.min_max_len();
                                state_cleaner
                                    .update_range(old_min, old_max, new_min, new_max, old_n, new_n);

                                // Index maintenance (I1).
                                let new_u = beta_sats.agenda_edge();
                                match old_u {
                                    None => {
                                        key_index.insert((new_u, tuple.clone()));
                                    }
                                    Some(old_u) if old_u != new_u => {
                                        key_index.remove(&(old_u, tuple.clone()));
                                        key_index.insert((new_u, tuple.clone()));
                                    }
                                    _ => {}
                                }

                                if !vals.is_empty() {
                                    ranges_to_result(tuple, vals, &mut results);
                                }
                            }
                        }
                    });

                    if !results.is_empty() {
                        // Partitioned emission from the owed set; the waiver
                        // bucket clamps under the open tail as everywhere else.
                        let send_result = results
                            .drain()
                            .collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                        for (emit_cap, mut part) in
                            crate::types::emit_cover_partitioned(&caps, send_result)
                        {
                            output.session(&emit_cap).give_container(&mut part);
                        }
                    }

                    if let Some(tp) = state_cleaner.highest_tp_to_clean_up_future(
                        vec![
                            time_frontier.frontier().scalar(),
                            data_frontier.frontier().scalar(),
                        ],
                        interval.get_raw_end(),
                        &mut obs_seq,
                    ) {
                        betas.retain(|_, beta| {
                            CleanUp::Keep == beta.clean_up(tp, &mut state_cleaner)
                        });
                        // Index rebuild (I1 restore) after the retain. The
                        // index carries no ts-derived values, so the tp-axis
                        // obs_seq truncation below cannot orphan it.
                        key_index.clear();
                        for (tup, beta) in betas.iter() {
                            key_index.insert((beta.agenda_edge(), tup.clone()));
                        }
                        obs_seq.clean_up_tp(tp);
                        state_cleaner.dynamic_adapting();
                    }

                    // (notification-driven advance removed; see the downgrade below)

                    // Publish the owed HULLS as the last statement; with every
                    // input drained they are empty and the set empties itself,
                    // replacing the explicit EOS `cap = None`.
                    crate::types::downgrade_owed_hulls(
                        &mut caps,
                        future_owed_hulls(
                            &[time_frontier.frontier(), data_frontier.frontier()],
                            time_frontier.frontier(),
                            &mut obs_seq,
                            interval.get_raw_end(),
                            &mut floor_hwm,
                            None,
                        ),
                    );

                    #[cfg(debug_assertions)]
                    if !caps.is_empty() {
                        // Activation-end I1 tripwire (owed-gated: the index is
                        // never queried once the owed set empties at EOS).
                        debug_assert_eq!(key_index.len(), betas.len(), "I1 size desync");
                        for (tup, beta) in betas.iter() {
                            debug_assert!(
                                key_index.contains(&(beta.agenda_edge(), tup.clone())),
                                "I1 slot desync"
                            );
                        }
                    }
                }
            },
        );

        (attrs.clone(), output_stream)
    }

    fn eventually_infinite(
        self,
        time_stream: TimeStream<'scope, TDataTime>,
        attrs: &Vec<String>,
        interval: TimeInterval,
        _options: OperatorOptions,
    ) -> MonitorReturn<'scope, TDataTime> {
        let mut obs_seq = ObservationSequence::init();
        let top_chain = Antichain::from_elem(Top);

        let mut results: HashMap<Valuation, Vec<TransmissionRange>> = HashMap::with_capacity_and_hasher(8, Default::default());
        let mut betas: HashMap<Vec<Constant>, Box<dyn OverlapFreeSequencesFuture>> =
            HashMap::with_capacity_and_hasher(8, Default::default());

        let output_stream = self.future_binary_frontier(
            time_stream,
            Pipeline,
            Pipeline,
            "Eventually infinite",
            move |capability, _info| {
                let mut notifier: FrontierNotificator<TDataTime> = FrontierNotificator::default();
                let mut cap = Some(capability);

                move |(time_input, time_frontier), (data_input, data_frontier), output| {
                    time_input.for_each_time(|time, data| {
                        if let Some((tp, _)) = time.time().bounds() {
                            notifier.notify_at(time.delayed(&TimePoint(tp), 0));
                            let ts = data.flat_map(|d| d.drain(..)).next().unwrap();
                            if interval.get_start() != 0 {
                                obs_seq.insert(tp, ts);
                            }

                            // [0,inf): BetaSatisfaction0Inf::update is
                            // unconditionally empty with zero mutation, the
                            // operator has no state cleaner and no stats
                            // brackets, so this sweep was pure O(keys) waste
                            // per time event. Mirror the obs_seq gate above
                            // (and until_infinite's same-shaped gate).
                            if interval.get_start() != 0 {
                                betas.iter_mut().for_each(|(tup, beta)| {
                                    let vals = beta.update(&mut obs_seq, 0..0);
                                    if !vals.is_empty() {
                                        ranges_to_result(tup.clone(), vals, &mut results);
                                    }
                                });
                            }
                        }
                    });

                    data_input.for_each_time(|time, data| {
                        if let Some((tp, _)) = time.time().bounds() {
                            notifier.notify_at(time.delayed(&TimePoint(tp), 0));
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                if !betas.contains_key(&tuple) {
                                    betas.insert(
                                        tuple.clone(),
                                        init_overlap_free_future_eventually(interval),
                                    );
                                }

                                let beta_sats = betas.get_mut(&tuple).unwrap();
                                let vals = flatten_transmission_ranges(sats)
                                    .into_iter()
                                    .flat_map(|tp| beta_sats.insert_beta(tp, &mut obs_seq))
                                    .collect::<Vec<Range<usize>>>();

                                ranges_to_result(tuple, vals, &mut results);
                            }
                        }
                    });

                    if !results.is_empty() {
                        let lowest_tp =
                            results.iter().map(|(_, vec)| vec[0].start()).min().unwrap();
                        let mut send_result = results
                            .drain()
                            .collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                        if let Some(capas) = cap.as_mut() {
                            output
                                .session(&crate::types::min_stamp_clamped(capas, lowest_tp))
                                .give_container(&mut send_result);
                        }
                    }

                    // Drain pending notifications; eventually [a,∞) cannot downgrade
                    // its capability mid-stream (a beta at any later timestamp can
                    // still satisfy any earlier position).
                    notifier.for_each(&[&time_frontier, &data_frontier], |_, _| {});

                    if [&data_frontier, &time_frontier]
                        .iter()
                        .all(|f| !f.less_equal(&Top) || f.frontier() == top_chain.borrow())
                    {
                        cap = None;
                    }
                }
            },
        );

        (attrs.clone(), output_stream)
    }

    fn eventually_agg(
        self,
        time_stream: TimeStream<'scope, TDataTime>,
        attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions,
        agg_f: AggFunc,
        result_var: String,
        term: String,
        group_by: Vec<String>,
    ) -> MonitorReturn<'scope, TDataTime> {
        let mut obs_seq = ObservationSequence::init();
        let top_chain = Antichain::from_elem(Top);

        let group_by_indices = get_group_by_indices(&attrs, &group_by);
        let term_index = get_term_index(&attrs, term.clone()).unwrap();
        let mut aggreg: HashMap<Valuation, GroupAggregationSeqs> = HashMap::default();

        let mut results: HashMap<Valuation, Vec<TransmissionRange>> = HashMap::with_capacity_and_hasher(8, Default::default());
        let mut betas: HashMap<Vec<Constant>, Box<dyn OverlapFreeSequencesFuture>> =
            HashMap::with_capacity_and_hasher(8, Default::default());
        // Wave 3 expiry agenda (mirror of eventually_finite; Special cleaner).
        let mut key_index: BTreeSet<(usize, Vec<Constant>)> = BTreeSet::new();
        let mut hot_scratch: Vec<(usize, Vec<Constant>)> = Vec::new();
        let agenda_on = !interval.is_infinite();
        // PO-3: many keys fold into ONE GroupAggregationSeqs, so the hot arm's
        // index order is only admissible for commuting aggregators. Sum/Avg go
        // float on first Flt and f64 addition is not associative, so they take
        // the order-preserving filtered-full arm (still skipping the expensive
        // update, losing only the map walk).
        let reorder_safe = !matches!(agg_f, AggFunc::Sum | AggFunc::Avg);

        let eventually_relevant_range = if interval.get_start() == 0 {
            eventually_relevant_range_0_b
        } else {
            eventually_relevant_range_a_b
        };
        let truncation_fn = if interval.is_infinite() {
            get_last
        } else {
            flatten_transmission_ranges
        };

        let mut new_attrs = split_keys(attrs.clone(), &group_by_indices).0;
        new_attrs.insert(0, result_var);

        let output_stream = self.future_binary_frontier(
            time_stream,
            Pipeline,
            Pipeline,
            "Eventually finite",
            move |capability, _info| {
                let mut notifier = NotificatorWithMemory::init();
                let mut state_cleaner = TemporalStateCleanerSpecial::init(
                    options.get_future_temporal_clean_up(),
                    options.get_clean_up_step(),
                );
                // Same gate as neg_until: an infinite window has no bounded
                // downward reach (`safe_cut_off` is None for every tp), so it
                // keeps the min-stamped capability. This operator serves both
                // shapes, like neg_until and unlike eventually_finite.
                let gapped = !interval.is_infinite();
                let (mut caps, mut cap) = if gapped {
                    (
                        timely::dataflow::operators::CapabilitySet::from_elem(capability),
                        None,
                    )
                } else {
                    (
                        timely::dataflow::operators::CapabilitySet::new(),
                        Some(capability),
                    )
                };
                // Forward-only floor high-water mark; see future_owed_hulls.
                let mut floor_hwm: usize = 0;
                // Real EOS bound for the cut geometry (the neg_until fix): at
                // the EOS transition the frontiers hold only covering TimePoint
                // stamps, and a usize::MAX eos fabricates a phantom region.
                let mut agg_max_tp: Option<usize> = None;
                // Monotone accumulated entitlement (rule floor): spans once
                // released may never be re-claimed, so the complement is
                // computed against this union, never from scratch.
                let mut released_acc: Vec<(usize, usize)> = Vec::new();
                // Floor of the last open tail published; see the parked-state
                // claim at the end of the activation.
                let mut last_tail: Option<usize> = None;

                move |(time_input, time_frontier), (data_input, data_frontier), output| {
                    time_input.for_each_time(|time, data| {
                        state_cleaner.register_time(time.time().clone());
                        if let Some((tp, _)) = time.time().bounds() {
                            agg_max_tp = Some(agg_max_tp.map_or(tp, |m: usize| m.max(tp)));
                            notifier.register_time_point(tp);
                            let ts = data.flat_map(|d| d.drain(..)).next().unwrap();
                            obs_seq.insert(tp, ts);

                            let relevant_range_opt = if interval.is_infinite() {
                                eventually_relevant_range_a_inf(
                                    ts + interval.get_start(),
                                    &mut obs_seq,
                                    tp,
                                )
                            } else {
                                eventually_relevant_range(
                                    ts + interval.get_start(),
                                    ts + interval.get_raw_end(),
                                    &mut obs_seq,
                                    tp,
                                )
                            };
                            // [0,inf): BetaSatisfaction0Inf::update is unconditionally
                            // vec![] with zero mutation, so this sweep is pure O(keys)
                            // waste per time event (landed precedent:
                            // eventually_infinite / until_infinite).
                            let inf_0_arm = interval.is_infinite() && interval.get_start() == 0;
                            if let Some(relevant_range) = relevant_range_opt.filter(|_| !inf_0_arm) {
                                let lo = relevant_range.start;
                                let hi = relevant_range.end;
                                #[cfg(any(test, feature = "agenda_shadow"))]
                                let mut shadow_processed: std::collections::HashSet<
                                    Vec<Constant>,
                                > = std::collections::HashSet::new();

                                let mut seed_front: Option<Vec<Constant>> = None;
                                if agenda_on && state_cleaner.is_reset() {
                                    if let Some((k0, s0)) = betas.iter_mut().next() {
                                        if s0.band_reject(lo, hi) {
                                            let (m, mx, n) = s0.min_max_len();
                                            state_cleaner.insert_range(m, mx, n);
                                        } else {
                                            seed_front = Some(k0.clone());
                                        }
                                    }
                                }

                                if !agenda_on || !reorder_safe || lo == 0 {
                                    betas.iter_mut().for_each(|(tup, beta_sats)| {
                                        if agenda_on && beta_sats.band_reject(lo, hi) {
                                            return;
                                        }
                                        #[cfg(any(test, feature = "agenda_shadow"))]
                                        shadow_processed.insert(tup.clone());
                                        let old_u = beta_sats.agenda_edge();
                                        let (old_min, old_max, old_n) = beta_sats.min_max_len();
                                        let vals =
                                            beta_sats.update(&mut obs_seq, relevant_range.clone());
                                        let (new_min, new_max, new_n) = beta_sats.min_max_len();
                                        state_cleaner.update_range(
                                            old_min, old_max, new_min, new_max, old_n, new_n,
                                        );
                                        if agenda_on {
                                            let new_u = beta_sats.agenda_edge();
                                            if new_u != old_u {
                                                key_index.remove(&(old_u, tup.clone()));
                                                key_index.insert((new_u, tup.clone()));
                                            }
                                        }
                                        if !vals.is_empty() {
                                            let val_key =
                                                reorder_agg_attributes(tup, &group_by_indices);
                                            let cst = tup[term_index].clone();
                                            aggreg
                                                .entry(val_key)
                                                .or_insert(GroupAggregationSeqs::init(agg_f))
                                                .insert(cst, vals);
                                        }
                                    });
                                } else {
                                    hot_scratch.clear();
                                    hot_scratch
                                        .extend(key_index.range((lo, Vec::new())..).cloned());
                                    if let Some(k0) = seed_front {
                                        if let Some(pos) =
                                            hot_scratch.iter().position(|(_, k)| *k == k0)
                                        {
                                            hot_scratch.swap(0, pos);
                                        } else {
                                            debug_assert!(false, "seed key not collected");
                                        }
                                    }
                                    #[cfg(debug_assertions)]
                                    {
                                        let cand: std::collections::HashSet<&Vec<Constant>> =
                                            hot_scratch.iter().map(|(_, k)| k).collect();
                                        for (tup, beta) in betas.iter() {
                                            debug_assert!(
                                                cand.contains(tup) || beta.band_reject(lo, hi),
                                                "eventually_agg agenda under-collected a key"
                                            );
                                        }
                                    }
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
                                            continue;
                                        }
                                        #[cfg(any(test, feature = "agenda_shadow"))]
                                        shadow_processed.insert(tup.clone());
                                        let (old_min, old_max, old_n) = beta_sats.min_max_len();
                                        let vals =
                                            beta_sats.update(&mut obs_seq, relevant_range.clone());
                                        let (new_min, new_max, new_n) = beta_sats.min_max_len();
                                        state_cleaner.update_range(
                                            old_min, old_max, new_min, new_max, old_n, new_n,
                                        );
                                        let new_u = beta_sats.agenda_edge();
                                        if new_u != slot_u {
                                            key_index.remove(&(slot_u, tup.clone()));
                                            key_index.insert((new_u, tup.clone()));
                                        }
                                        if !vals.is_empty() {
                                            let val_key =
                                                reorder_agg_attributes(&tup, &group_by_indices);
                                            let cst = tup[term_index].clone();
                                            aggreg
                                                .entry(val_key)
                                                .or_insert(GroupAggregationSeqs::init(agg_f))
                                                .insert(cst, vals);
                                        }
                                    }
                                }

                                #[cfg(any(test, feature = "agenda_shadow"))]
                                if agenda_on {
                                    let unprocessed: Vec<Vec<Constant>> = betas
                                        .keys()
                                        .filter(|k| !shadow_processed.contains(*k))
                                        .cloned()
                                        .collect();
                                    for tup in unprocessed {
                                        let beta_sats = betas.get_mut(&tup).unwrap();
                                        assert!(
                                            beta_sats.band_reject(lo, hi),
                                            "shadow: unprocessed eventually_agg key not rejected"
                                        );
                                        let before = beta_sats.min_max_len();
                                        let edge_before = beta_sats.agenda_edge();
                                        let vals =
                                            beta_sats.update(&mut obs_seq, relevant_range.clone());
                                        assert!(vals.is_empty(), "shadow: skipped key emitted");
                                        assert_eq!(before, beta_sats.min_max_len());
                                        assert_eq!(edge_before, beta_sats.agenda_edge());
                                    }
                                }
                            }
                        }
                    });

                    data_input.for_each_time(|time, data| {
                        state_cleaner.register_time(time.time().clone());
                        if let Some((_, _)) = time.time().bounds() {
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                let old_u = if !betas.contains_key(&tuple) {
                                    betas.insert(
                                        tuple.clone(),
                                        init_overlap_free_future_eventually(interval),
                                    );
                                    None
                                } else {
                                    Some(betas.get(&tuple).unwrap().agenda_edge())
                                };

                                let beta_sats = betas.get_mut(&tuple).unwrap();
                                let (old_min, old_max, old_n) = beta_sats.min_max_len();
                                let vals = truncation_fn(sats)
                                    .into_iter()
                                    .flat_map(|tp| beta_sats.insert_beta(tp, &mut obs_seq))
                                    .collect::<Vec<Range<usize>>>();
                                let (new_min, new_max, new_n) = beta_sats.min_max_len();
                                state_cleaner
                                    .update_range(old_min, old_max, new_min, new_max, old_n, new_n);

                                if agenda_on {
                                    let new_u = beta_sats.agenda_edge();
                                    match old_u {
                                        None => {
                                            key_index.insert((new_u, tuple.clone()));
                                        }
                                        Some(old_u) if old_u != new_u => {
                                            key_index.remove(&(old_u, tuple.clone()));
                                            key_index.insert((new_u, tuple.clone()));
                                        }
                                        _ => {}
                                    }
                                }

                                if !vals.is_empty() {
                                    let val_key = reorder_agg_attributes(&tuple, &group_by_indices);
                                    let cst = tuple[term_index].clone();
                                    aggreg
                                        .entry(val_key)
                                        .or_insert(GroupAggregationSeqs::init(agg_f))
                                        .insert(cst, vals);
                                }
                            }
                        }
                    });

                    // DUAL EROSION (future aggregation release). Today's gate
                    // takes the scalar frontier floor and releases below
                    // `safe_cut_off(top, b)`, which is exactly this rule with
                    // the settled set assumed to be ONE PREFIX. On a gapped
                    // input the settled set is a union of regions, and every
                    // region has its own erosion: over `[s, e]` a parked
                    // position is final when its whole window lies at or below
                    // `e`, i.e. strictly below `safe_cut_off(e, b)`. `e` is
                    // settled, so its date is resolved and the inversion is the
                    // same guarded one the scalar path uses.
                    //
                    // Purely ADDITIVE: it reaches only regions ABOVE the
                    // straggler that the scalar floor can never see. Skipped for
                    // infinite windows (no window top to erode against).
                    let relsnap = rel_probe_snap(&results);
                    if !interval.is_infinite() {
                        let cut = crate::types::SettledCut::from_frontiers(
                            &[time_frontier.frontier(), data_frontier.frontier()],
                            agg_max_tp.map_or(0, |m| m + 1),
                        );
                        if std::env::var_os("TIMELYMON_RELPROBE").is_some() {
                            eprintln!("[CUT-ERO] regions={:?}", cut.settled_regions());
                        }
                        for (region_lo, region_hi) in cut.settled_regions() {
                            let Some(a) =
                                safe_cut_off(region_hi, interval.get_raw_end(), &mut obs_seq)
                            else {
                                continue;
                            };
                            if a > region_lo {
                                aggreg.retain(|tup, agg| {
                                    CleanUp::Keep
                                        == agg.release_range(
                                            region_lo,
                                            a - 1,
                                            tup.clone(),
                                            &mut results,
                                        )
                                });
                            }
                        }
                    }

                    rel_probe_delta("EROSION", &relsnap, &results);
                    let relsnap = rel_probe_snap(&results);
                    if let Some(tp) = notifier.highest_tp(vec![
                        time_frontier.frontier().scalar(),
                        data_frontier.frontier().scalar(),
                    ]) {
                        if !interval.is_infinite() {
                            if let Some(a) =
                                safe_cut_off(tp, interval.get_raw_end(), &mut obs_seq)
                            {
                                // `a` is the first position with ts == ts(tp) - b, resolved
                                // in the correct domain (tp -> ts, then ts -> first tp) by
                                // safe_cut_off and clamped to the frontier: a later beta
                                // with a tied timestamp still reaches its window edge, so
                                // release only strictly below it. Downgrade forward-only.
                                if a > 0 {
                                    let bound = a - 1;
                                    aggreg.retain(|tup, agg| {
                                        CleanUp::Keep
                                            == agg.release(bound, tup.clone(), &mut results)
                                    });
                                    rel_probe_delta("SCALAR", &relsnap, &results);

                                    if gapped {
                                        if !results.is_empty() {
                                            let send_result =
                                                results.drain().collect::<Vec<(
                                                    Valuation,
                                                    Vec<TransmissionRange>,
                                                )>>(
                                                );
                                            for (emit_cap, mut part) in
                                                crate::types::emit_cover_partitioned(
                                                    &caps,
                                                    send_result,
                                                )
                                            {
                                                output
                                                    .session(&emit_cap)
                                                    .give_container(&mut part);
                                            }
                                        }
                                        // No `advance_held_tp`: the owed set
                                        // published at the end of the activation
                                        // IS the advance, and being derived from
                                        // the frontiers it also claims BELOW a
                                        // live island instead of stepping over it.
                                    } else if let Some(cap) = cap.as_mut() {
                                        if !results.is_empty() {
                                            let lowest_tp = results
                                                .iter()
                                                .map(|(_, vec)| vec[0].start())
                                                .min()
                                                .unwrap();
                                            let mut send_result =
                                                results.drain().collect::<Vec<(
                                                    Valuation,
                                                    Vec<TransmissionRange>,
                                                )>>(
                                                );
                                            output
                                                .session(&crate::types::min_stamp_clamped(cap, lowest_tp))
                                                .give_container(&mut send_result);
                                        }

                                        crate::types::advance_held_tp(cap, a);
                                    }
                                }
                            }
                        }
                    }

                    // GC is gated to finite intervals: for [a,∞) a later beta can
                    // still satisfy any earlier position (eventually_infinite has no
                    // GC and the infinite variants' clean_up is a no-op), and the
                    // observation sequence must be kept in full.
                    if !interval.is_infinite() {
                        if let Some(tp) = state_cleaner.highest_tp_to_clean_up_future(
                            vec![
                                time_frontier.frontier().scalar(),
                                data_frontier.frontier().scalar(),
                            ],
                            interval.get_raw_end(),
                            &mut obs_seq,
                        ) {
                            betas.retain(|_, beta| {
                                CleanUp::Keep == beta.clean_up(tp, &mut state_cleaner)
                            });
                            // I1 restore after clean_up.
                            if agenda_on {
                                key_index.clear();
                                for (tup, beta) in betas.iter() {
                                    key_index.insert((beta.agenda_edge(), tup.clone()));
                                }
                            }
                            obs_seq.clean_up_tp(tp);
                            state_cleaner.dynamic_adapting();
                        }
                    }


                    // The islands pass can produce results in an activation
                    // where the scalar gate does not fire (its bound is the
                    // frontier FLOOR, pinned by the straggler), so emit here
                    // too. Runs before any capability advance below.
                    if !results.is_empty() {
                        if gapped {
                            let send_result = results
                                .drain()
                                .collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                            for (emit_cap, mut part) in
                                crate::types::emit_cover_partitioned(&caps, send_result)
                            {
                                output.session(&emit_cap).give_container(&mut part);
                            }
                        } else if let Some(capas) = cap.as_mut() {
                            let lowest_tp =
                                results.iter().map(|(_, vec)| vec[0].start()).min().unwrap();
                            let mut send_result = results
                                .drain()
                                .collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                            output
                                .session(&crate::types::min_stamp_clamped(capas, lowest_tp))
                                .give_container(&mut send_result);
                        }
                    }
                    if [&data_frontier, &time_frontier]
                        .iter()
                        .all(|f| !f.less_equal(&Top) || f.frontier() == top_chain.borrow())
                    {
                        let eossnap = rel_probe_snap(&results);
                        for (tup, agg) in aggreg.iter_mut() {
                            agg.release_all(tup.clone(), &mut results);
                        }
                        rel_probe_delta("EOS", &eossnap, &results);

                        if !results.is_empty() {
                            if gapped {
                                let send_result = results
                                    .drain()
                                    .collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                                for (emit_cap, mut part) in
                                    crate::types::emit_cover_partitioned(&caps, send_result)
                                {
                                    output.session(&emit_cap).give_container(&mut part);
                                }
                            } else if let Some(capas) = cap.as_mut() {
                                let lowest_tp =
                                    results.iter().map(|(_, vec)| vec[0].start()).min().unwrap();
                                let mut send_result = results
                                    .drain()
                                    .collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                                output
                                    .session(&crate::types::min_stamp_clamped(capas, lowest_tp))
                                    .give_container(&mut send_result);
                            }
                        }

                        if !gapped {
                            cap = None;
                        }
                    }

                    // Publish the owed HULLS as the LAST statement, after the
                    // erosion release, the islands emission and the drained
                    // flush have all run. That ordering is what makes a
                    // parked-state floor unnecessary: everything this activation
                    // can release has already been released when the set is
                    // recomputed, and what stays parked sits below a live island
                    // whose own bounded claim covers it -- the claim `floor_hwm`
                    // used to erase, which is the defect that made the earlier
                    // attempts at this operator look unfixable. With every input
                    // drained the hulls are empty and the set empties itself,
                    // which is what replaces `cap = None`.
                    if gapped {
                        // The drain floor: lowest position still parked after
                        // every release pass of this activation. Passed as a cap
                        // so the published floor can never claim completion of a
                        // position this operator has not actually emitted.
                        let drain_floor = aggreg
                            .values()
                            .filter_map(|agg| agg.lowest_pending_tp())
                            .min();
                        let (mut owed, mut best_effort) = future_owed_hulls(
                            &[time_frontier.frontier(), data_frontier.frontier()],
                            time_frontier.frontier(),
                            &mut obs_seq,
                            interval.get_raw_end(),
                            &mut floor_hwm,
                            drain_floor,
                        );
                        // PARKED-STATE CLAIM. The frontier hulls describe
                        // pending INPUT; an aggregation additionally owes a
                        // verdict at every position still parked in its
                        // sequences, and those are emitted later at their OWN
                        // time-point (erosion release, or `release_all` at end
                        // of stream). Near the top of a trace nothing is far
                        // enough above to erode against, so those positions
                        // survive to the EOS flush -- by which point the
                        // frontiers are drained and the input-derived hulls are
                        // empty. That is the whole gap: observed as
                        // `caps=[Interval(0,1)]` (the input island at the
                        // bottom) against a flush of tp 295-299 at the top.
                        //
                        // Added BELOW the tail rather than by lowering it, so
                        // the trailing floor never regresses: a bounded claim
                        // under the open tail is the same shape as an island
                        // claim and is parented the same way. `release_all`
                        // empties `sats`, so once the flush has run
                        // `lowest_pending_tp` is None for every group, this
                        // claim disappears and the set empties itself. That is
                        // what makes the EOS latch unnecessary -- and computing
                        // the floor from live parked POSITIONS rather than from
                        // the presence of map entries is what keeps it from
                        // pinning the frontier open forever.
                        let parked = aggreg
                            .values()
                            .filter_map(|agg| agg.lowest_pending_tp())
                            .min();
                        // INVARIANT UNDER TEST: a parked position below the
                        // published floor means [p, p+b] is settled, so p is
                        // final and the release should already have fired.
                        if std::env::var_os("TIMELYMON_PARKPROBE").is_some() {
                            let floor = owed
                                .iter()
                                .filter_map(|e| e.bounds())
                                .map(|(lo, _)| lo)
                                .min();
                            if let (Some(pk), Some(f)) = (parked, floor) {
                                if pk < f {
                                    eprintln!(
                                        "[PARK-VIOLATION] parked_min={pk} < published_floor={f} owed={:?} hwm={}",
                                        owed, floor_hwm
                                    );
                                }
                            }
                        }
                        // Only when the frontier-derived set has NO open tail.
                        // While a tail exists it already covers everything from
                        // its floor upward, and a separate bounded claim for the
                        // parked span is worse than redundant: it STRADDLES the
                        // island/tail boundary, and a claim has to sit inside a
                        // single parent, not a union of two. Observed directly:
                        // `owed element Interval(0,2) has no covering parent in
                        // caps [Interval(0,1), Interval(2,MAX)]`, where the two
                        // caps jointly covered it and neither did alone.
                        // Re-publish the PREVIOUS tail rather than synthesising
                        // one at the parked floor. `open(pk)` is both too coarse
                        // and unparentable when parked state sits in two regions:
                        // on pf_straggler the aggregate at tp 0 never releases
                        // (the straggler never elapses) while 295-299 park at the
                        // top, so `pk` is 0 and `open(0)` is inside neither
                        // `Interval(0,1)` nor `Interval(295,MAX)` -- it needs both
                        // at once, which no single parent provides. The last tail
                        // this operator published IS still a held capability, so
                        // re-publishing it is parentable by identity, and the
                        // positions below it are covered by the island claims the
                        // frontier still produces.
                        let has_tail = owed
                            .iter()
                            .filter_map(|e| e.bounds())
                            .any(|(_, hi)| hi == usize::MAX);
                        if has_tail {
                            last_tail = owed
                                .iter()
                                .filter_map(|e| e.bounds())
                                .find(|(_, hi)| *hi == usize::MAX)
                                .map(|(lo, _)| lo);
                        } else if parked.is_some() {
                            if let Some(t) = last_tail {
                                owed.push(TDataTime::open(t));
                            }
                        }
                        // DEFAULT since the gate-verified flip: the rule floor
                        // (gap-plus-tail complement of accumulated entitlement)
                        // replaces the one-plane walk + drain cap computed
                        // above, which are left in place until the teardown
                        // step and are overwritten here.
                        {
                            let rc = crate::types::SettledCut::from_frontiers(
                                &[time_frontier.frontier(), data_frontier.frontier()],
                                agg_max_tp.map_or(0, |m| m + 1),
                            );
                            let rdrained = time_frontier.frontier().is_empty()
                                && data_frontier.frontier().is_empty();
                            let rhas_tail = [time_frontier.frontier(), data_frontier.frontier()]
                                .iter()
                                .flat_map(|f| f.iter())
                                .filter_map(|el| el.bounds())
                                .any(|(_, hi)| hi == usize::MAX);
                            if std::env::var_os("TIMELYMON_RELPROBE").is_some() {
                                eprintln!("[CUT-RULE] regions={:?} drained={rdrained}", rc.settled_regions());
                            }
                            for (lo, hi) in rc.settled_regions() {
                                let Some(a) =
                                    safe_cut_off(hi, interval.get_raw_end(), &mut obs_seq)
                                else {
                                    continue;
                                };
                                if a > lo {
                                    released_acc.push((lo, a - 1));
                                }
                            }
                            released_acc.sort_unstable();
                            let mut merged: Vec<(usize, usize)> = Vec::new();
                            for (lo, hi) in released_acc.drain(..) {
                                match merged.last_mut() {
                                    Some((_, mh)) if lo <= mh.saturating_add(1) => {
                                        *mh = (*mh).max(hi)
                                    }
                                    _ => merged.push((lo, hi)),
                                }
                            }
                            released_acc = merged;
                            // Complement with NO ceiling-bounded piece: gaps
                            // between accumulated released spans, then ONE open
                            // tail at the release's end. A ceiling-bounded
                            // piece merges across the previous antichain's
                            // partition boundary every activation and is
                            // unparentable under the single-parent rule; this
                            // shape shrinks inside its parents by construction.
                            owed = if rdrained {
                                Vec::new()
                            } else {
                                let mut o: Vec<TDataTime> = Vec::new();
                                let mut cursor = 0usize;
                                for (lo, hi) in released_acc.iter().copied() {
                                    if lo > cursor {
                                        o.push(TDataTime::covering(cursor, lo - 1));
                                    }
                                    cursor = cursor.max(hi.saturating_add(1));
                                }
                                o.push(TDataTime::open(cursor));
                                o
                            };
                            best_effort.clear();
                            if std::env::var_os("TIMELYMON_RELPROBE").is_some() {
                                eprintln!("[DOWN] owed={owed:?}");
                            }
                        }
                        crate::types::downgrade_owed_hulls(&mut caps, (owed, best_effort));
                    }
                }
            },
        );

        (new_attrs, output_stream)
    }

    fn neg_until(
        self,
        rhs_stream: MonitorStream<'scope, TDataTime>,
        time_stream: TimeStream<'scope, TDataTime>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions,
    ) -> MonitorReturn<'scope, TDataTime> {
        // get the common subset and the location of the key variables in the rhs
        let (_, rhs_index_location) = get_common_variables(lhs_attrs.clone(), rhs_attrs.clone());
        // data structures
        // alpha_tuple -> SatisfactionDs
        let mut alphas: HashMap<Vec<Constant>, Box<dyn crate::operators::data_structures::overlap_free_partial_sequences::future_neg_until::overlap_free_anti_partial_sequence::OverlapFreePartialSequencesFuture>> = HashMap::with_capacity_and_hasher(8, Default::default());
        // Expiry agenda (dual of neg_since): keys with a PENDING subscriber, keyed
        // by (min_tp, key). The sweep resolves only min_tp <= frontier; keys with no
        // pending subscriber (min_tp None) emit nothing and are left out/skipped,
        // verdict-neutrally. Maintained on insert_beta + compute_sats.
        let mut key_index: BTreeSet<(usize, Vec<Constant>)> = BTreeSet::new();
        let mut obs_seq = ObservationSequence::init();
        // Finding 15: for an UNBOUNDED interval a later beta witness re-derives
        // absence positions an earlier witness already certified, so the same
        // (tp, tuple) verdict was emitted twice (observed as overlapping ranges
        // 32-33 then 32-50). Verdicts are a SET per tp and downstream
        // union/joins do not dedup, so filter per tuple at the emission sites.
        let mut emitted_ranges: HashMap<Valuation, DedupSequence> = HashMap::default();

        // Result: save time together with data, in each iteration iterate of each non empty entrance and send data
        let mut results: HashMap<Valuation, Vec<TransmissionRange>> = HashMap::with_capacity_and_hasher(8, Default::default());
        let top_chain = Antichain::from_elem(Top);

        let mut max_tp: Option<usize> = None;

        let output_stream = self.future_ternary_frontier(
            rhs_stream,
            time_stream,
            Pipeline,
            Pipeline,
            Pipeline,
            "Negative Until",
            move |capability, _| {
                // GATED conversion. The owed set is derived from the window's
                // downward reach (`safe_cut_off` inverts `ts - b`), which does
                // not exist for b = INFINITY: `safe_cut_off` returns None for
                // every tp, so a published hull would under-claim and the
                // partitioned emission would abort on a time-point still owed.
                // That is not a defect to fix, it is the semantics: an
                // unbounded future window can be discharged by a witness
                // arbitrarily far ahead, so NO progress is threadable and the
                // owed set is everything. Infinite variants keep the
                // min-stamped capability (the pre-existing, correct path);
                // finite ones publish hulls. neg_until is the only future
                // operator serving both, which is why it alone hit this.
                let gapped = !interval.is_infinite();
                let (mut caps, mut cap) = if gapped {
                    (
                        timely::dataflow::operators::CapabilitySet::from_elem(capability),
                        None,
                    )
                } else {
                    (
                        timely::dataflow::operators::CapabilitySet::new(),
                        Some(capability),
                    )
                };
                // Forward-only floor high-water mark; see future_owed_hulls.
                let mut floor_hwm: usize = 0;
                let mut state_cleaner = TemporalStateCleanerGeneral::init(
                    options.get_future_temporal_clean_up(),
                    options.get_clean_up_step(),
                    options.get_clean_up_threshold(),
                );
                let mut clean_up_notificator: FrontierNotificator<TDataTime> =
                    FrontierNotificator::default();

                let mut held_advance = crate::types::HeldCapabilityAdvance::default();
                move |(time_input, time_frontier),
                      (lhs_input, lhs_frontier),
                      (rhs_input, rhs_frontier),
                      output| {
                    time_input.for_each_time(|time, data| {
                        state_cleaner.register_time(time.time().clone());
                        if let Some((tp, _)) = time.time().bounds() {
                            clean_up_notificator.notify_at(time.delayed(&TimePoint(tp), 0));
                            obs_seq.insert(tp, data.flat_map(|d| d.drain(..)).next().unwrap());
                        }
                    });

                    lhs_input.for_each_time(|time, data| {
                        state_cleaner.register_time(time.time().clone());
                        if let Some((tp, _)) = time.time().bounds() {
                            max_tp = if let Some(curr_max_tp) = max_tp {
                                Some(max(curr_max_tp, tp))
                            } else {
                                Some(tp)
                            };
                            clean_up_notificator.notify_at(time.delayed(&TimePoint(tp), 0));
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                if !alphas.contains_key(&tuple) {
                                    state_cleaner.register_data(tuple.clone());
                                    alphas.insert(
                                        tuple.clone(),
                                        init_overlap_free_future_neg_until(interval),
                                    );
                                }

                                let pseq = alphas.get_mut(&tuple).unwrap();
                                flatten_transmission_ranges(sats)
                                    .into_iter()
                                    .for_each(|tp| {
                                        pseq.insert_alpha(tp, &mut obs_seq);
                                    });
                            }
                        }
                    });

                    rhs_input.for_each_time(|time, data| {
                        state_cleaner.register_time(time.time().clone());
                        if let Some((tp, _)) = time.time().bounds() {
                            max_tp = if let Some(curr_max_tp) = max_tp {
                                Some(max(curr_max_tp, tp))
                            } else {
                                Some(tp)
                            };
                            clean_up_notificator.notify_at(time.delayed(&TimePoint(tp), 0));
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                let key_assignments =
                                    split_keys_values(tuple.clone(), &rhs_index_location);
                                if !alphas.contains_key(&key_assignments) {
                                    state_cleaner.register_data(key_assignments.clone());
                                    alphas.insert(
                                        key_assignments.clone(),
                                        init_overlap_free_future_neg_until(interval),
                                    );
                                }

                                let pseq = alphas.get_mut(&key_assignments).unwrap();
                                let old_min = pseq.min_tp();
                                let range = state_cleaner.get_mut(&key_assignments);
                                let vals = flatten_transmission_ranges(sats)
                                    .into_iter()
                                    .flat_map(|tp| {
                                        pseq.insert_beta(&tuple, tp, &mut obs_seq, range)
                                    })
                                    .collect::<Vec<Range<usize>>>();
                                let new_min = pseq.min_tp();
                                if old_min != new_min {
                                    if let Some(om) = old_min {
                                        key_index.remove(&(om, key_assignments.clone()));
                                    }
                                    if let Some(nm) = new_min {
                                        key_index.insert((nm, key_assignments.clone()));
                                    }
                                }
                                let vals = dedup_new_ranges(&mut emitted_ranges, &tuple, vals);
                                ranges_to_result(tuple, vals, &mut results);
                            }
                        }
                    });

                    // ISLANDS-AWARE SWEEP BOUND, the neg_since treatment applied
                    // to the future dual. `compute_sats(f)` admits an entry only
                    // when its POSITION is below `f` (`b.tp < f` / `lower < f` in
                    // every variant); the evidence read `future_from_to(x)` takes
                    // no upper bound and is clipped by the window through
                    // obs_seq, so the gate is about entry positions, not evidence
                    // extent. The sound bound for a key is therefore the first
                    // LIVE tp at or above its earliest anchor: every position in
                    // between is settled.
                    //
                    // The old bound was the lhs frontier's global `scalar()`
                    // floor, which a straggler collapses to the straggler,
                    // stopping the sweep dead. With no islands the two are the
                    // same number for every hot key.
                    let eos_bound = max_tp.unwrap_or(0) + 1;
                    let cut = crate::types::SettledCut::from_frontiers(
                        &[lhs_frontier.frontier()],
                        eos_bound,
                    );
                    {
                        // Hot keys: anchored below the open TAIL rather than
                        // below the collapsed floor, so a key above a straggler
                        // island is considered at all. Keys with min_tp None emit
                        // nothing and stay out of the index, verdict-neutrally.
                        let hot: Vec<(usize, Vec<Constant>)> = key_index
                            .range(..(cut.ceiling().saturating_add(1), Vec::new()))
                            .cloned()
                            .collect();
                        for (old_min, tuple) in hot {
                            let Some(betas) = alphas.get_mut(&tuple) else {
                                key_index.remove(&(old_min, tuple));
                                continue;
                            };
                            // Take the bound from the key's LIVE minimum, not the
                            // agenda snapshot: the slot is the sweep's soundness
                            // input now, not just a selection hint.
                            // The CUT goes down: gating is per RECORD inside
                            // compute_sats now (each entry admitted when its own
                            // position is settled), so deferral granularity
                            // matches claim granularity. That is the recorded
                            // prerequisite for tightening this operator's
                            // capability, which remains min-stamped for now.
                            let range = state_cleaner.get_mut(&tuple);
                            for (tup, vals) in
                                betas.compute_sats(&cut, &mut obs_seq, range)
                            {
                                let vals = dedup_new_ranges(&mut emitted_ranges, &tup, vals);
                                ranges_to_result(tup, vals, &mut results);
                            }
                            let new_min = betas.min_tp();
                            key_index.remove(&(old_min, tuple.clone()));
                            if let Some(nm) = new_min {
                                key_index.insert((nm, tuple));
                            }
                        }
                    }
                    #[cfg(debug_assertions)]
                    {
                        for (slot, k) in key_index.iter() {
                            debug_assert_eq!(
                                alphas.get_mut(k).and_then(|a| a.min_tp()),
                                Some(*slot),
                                "neg_until key_index desync"
                            );
                        }
                    }

                    if !results.is_empty() {
                        let lowest_tp =
                            results.iter().map(|(_, vec)| vec[0].start()).min().unwrap();
                        let mut send_result = results
                            .drain()
                            .collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                        if gapped {
                            if std::env::var_os("TIMELYMON_NUPROBE").is_some() {
                                eprintln!(
                                    "[EMIT] lowest={} caps={:?} tf={:?} lf={:?} rf={:?}",
                                    lowest_tp,
                                    caps.iter().map(|c| c.time().clone()).collect::<Vec<_>>(),
                                    time_frontier.frontier().to_vec(),
                                    lhs_frontier.frontier().to_vec(),
                                    rhs_frontier.frontier().to_vec(),
                                );
                            }
                            for (emit_cap, mut part) in
                                crate::types::emit_cover_partitioned(&caps, send_result)
                            {
                                output.session(&emit_cap).give_container(&mut part);
                            }
                        } else if let Some(capas) = cap.as_mut() {
                            output
                                .session(&crate::types::min_stamp_clamped(capas, lowest_tp))
                                .give_container(&mut send_result);
                        }
                    }

                    if let Some((frontier_tp, to_clean)) = state_cleaner
                        .highest_tp_to_clean_up_past(vec![
                            lhs_frontier.frontier().scalar(),
                            rhs_frontier.frontier().scalar(),
                            time_frontier.frontier().scalar(),
                        ])
                    {
                        let mut to_remove = Vec::new();
                        for a_key in to_clean.iter() {
                            if let Some(inner_map) = alphas.get_mut(a_key) {
                                if CleanUp::CleanUp
                                    == inner_map.clean_up(frontier_tp, state_cleaner.get_mut(a_key))
                                {
                                    to_remove.push(a_key.clone());
                                }
                            }
                        }
                        for key in to_remove {
                            let _ = alphas.remove(&key);
                            state_cleaner.remove_data(&key);
                        }
                    }

                    // A notified time is not a prefix boundary, so the tp that
                    // seeds `safe_cut_off` is clamped to what the frontiers really
                    // settle. Unclamped, a notification above a live island drives
                    // the capability past a time-point this operator still owes a
                    // verdict for, and the emission below aborts the worker.
                    let settled = crate::types::settled_floor([
                        time_frontier.frontier(),
                        lhs_frontier.frontier(),
                        rhs_frontier.frontier(),
                    ]);
                    clean_up_notificator.for_each(
                        &[&time_frontier, &lhs_frontier, &rhs_frontier],
                        |time, _| {
                            let frontier_tp = match (time.time().bounds(), settled) {
                                (Some((lo, _)), Some(f)) => lo.min(f),
                                (Some((lo, _)), None) => lo,
                                (None, _) => time.time().unwrap(),
                            };
                            if !interval.is_infinite() {
                                // Finite window: resolve ts(frontier_tp) and derive the
                                // tp-domain bound via safe_cut_off (domain-correct chain);
                                // downgrade forward-only, a no-op is always safe.
                                if let Some(bound) = safe_cut_off(
                                    frontier_tp,
                                    interval.get_raw_end(),
                                    &mut obs_seq,
                                ) {
                                    held_advance.notified(bound);
                                }
                            } else if let Literal(current_ts) = obs_seq
                                .associated_interval_ts_exact(frontier_tp, frontier_tp, Future)
                            {
                                let upper_bound = interval.get_start();
                                if upper_bound <= current_ts {
                                    let cut_off = current_ts - upper_bound;
                                    match obs_seq
                                        .associated_interval_ts_exact(cut_off, cut_off, Future)
                                    {
                                        Literal(_) | InfinityIntervalsReturn::Interval(_, _) => {
                                            let mut gaps: Vec<usize> =
                                                Vec::with_capacity(alphas.len());
                                            let mut no_gap = false;
                                            alphas.iter_mut().for_each(|(_, pseq)| {
                                                if let Some(gap) = pseq.has_gap(frontier_tp) {
                                                    gaps.push(gap)
                                                } else {
                                                    no_gap = true
                                                }
                                            });

                                            // Only the minimum gap across keys is safe, and
                                            // a later key can report a lower gap, so never
                                            // move the capability backwards. No fallback for
                                            // an empty key map: with no alpha state at all,
                                            // future betas can still emit at old positions.
                                            let min_gap = if !no_gap && !gaps.is_empty() {
                                                gaps.iter().min()
                                            } else {
                                                None
                                            };
                                            if let Some(min_gap) = min_gap {
                                                held_advance.notified(*min_gap);
                                            }
                                        }
                                        _ => {}
                                    };
                                }
                            }
                        },
                    );
                    if gapped {
                        // Publish the owed HULLS; with every input drained they
                        // are empty and the set empties itself, which is what
                        // replaces the `cap = None` latch below.
                        crate::types::downgrade_owed_hulls(
                            &mut caps,
                            future_owed_hulls(
                                &[
                                    time_frontier.frontier(),
                                    lhs_frontier.frontier(),
                                    rhs_frontier.frontier(),
                                ],
                                time_frontier.frontier(),
                                &mut obs_seq,
                                interval.get_raw_end(),
                                &mut floor_hwm,
                                None,
                            ),
                        );
                        if std::env::var_os("TIMELYMON_NUPROBE").is_some() {
                            eprintln!(
                                "[DOWN] caps={:?} tf={:?} lf={:?} rf={:?}",
                                caps.iter().map(|c| c.time().clone()).collect::<Vec<_>>(),
                                time_frontier.frontier().to_vec(),
                                lhs_frontier.frontier().to_vec(),
                                rhs_frontier.frontier().to_vec(),
                            );
                        }
                    } else {
                        held_advance.apply(cap.as_mut(), settled);

                        if [&time_frontier, &lhs_frontier, &rhs_frontier]
                            .iter()
                            .all(|f| !f.less_equal(&Top) || f.frontier() == top_chain.borrow())
                        {
                            cap = None;
                        }
                    }

                    // Bug 12 wedge probe (env-gated). Logs, per activation and
                    // per worker: whether this operator still HOLDS its
                    // capability and where the three input frontiers are. The
                    // hypothesis under test is that at wedge time one worker
                    // still holds an un-downgraded capability while its peer
                    // has already exited.
                    if std::env::var_os("TIMELYMON_NUCAP").is_some() {
                        // Log ONLY the suspicious state, not every activation:
                        // all three inputs drained (frontier empty => no more
                        // input can ever arrive) while this operator STILL
                        // holds its capability. If the wedge hypothesis is
                        // right, the surviving worker sits here forever.
                        let drained = time_frontier.frontier().is_empty()
                            && lhs_frontier.frontier().is_empty()
                            && rhs_frontier.frontier().is_empty();
                        if drained && cap.is_some() {
                            eprintln!(
                                "[NUCAP-STUCK {}] cap={:?} alphas={} (all inputs drained, capability retained)",
                                std::thread::current().name().unwrap_or("?"),
                                cap.as_ref().map(|c| c.time().clone()),
                                alphas.len(),
                            );
                        }
                    }
                }
            },
        );

        (rhs_attrs.clone(), output_stream)
    }
}

/// Verdict dedup for an operator that can RE-DERIVE ranges it already emitted
/// (see Finding 15 and `ElapsedSet::take_new`): keeps only the positions of
/// `vals` not yet emitted for `tuple`, recording them as emitted.
fn dedup_new_ranges(
    emitted: &mut HashMap<Valuation, DedupSequence>,
    tuple: &Valuation,
    vals: Vec<Range<usize>>,
) -> Vec<Range<usize>> {
    let seq = emitted.entry(tuple.clone()).or_insert_with(DedupSequence::new);
    let ranges: Vec<TransmissionRange> = vals
        .iter()
        .filter(|r| r.start < r.end)
        .map(|r| {
            if r.end - r.start == 1 {
                TransmissionRange::Single(r.start)
            } else {
                TransmissionRange::Multiple(r.start, r.end - 1)
            }
        })
        .collect();
    seq.dedup(ranges)
        .into_iter()
        .map(|tr| match tr {
            TransmissionRange::Single(a) => a..a + 1,
            TransmissionRange::Multiple(a, b) => a..b + 1,
        })
        .collect()
}
