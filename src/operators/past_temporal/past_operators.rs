use std::cmp::max;
use crate::building_blocks::fast_hash::FastMap as HashMap;
use std::collections::BTreeSet;
use std::ops::Range;

use crate::building_blocks::progress_data_structures::frontiered_notificator_with_state::NotificatorWithMemory;
use crate::building_blocks::state_cleaner_data_structures::temporal_state_cleaner::TemporalStateCleanerSpecial;
use crate::dataflow_constructor::dataflow_constructor::{MonitorReturn, MonitorStream, TimeStream};
use crate::parser::formula_syntax_tree::{AggFunc, Constant};
use crate::timeunits::TimeInterval;
use crate::types::TDataTime::TimePoint;
use crate::types::{
    flatten_transmission_ranges, get_first, get_first_and_last, get_last_elem, OperatorOptions,
    TDataTime, TransmissionRange, Valuation,
};
use timely::dataflow::channels::pact::Pipeline;
use timely::dataflow::operators::{FrontierNotificator, Operator};
use timely::progress::frontier::AntichainRef;
use timely::progress::Timestamp;

use crate::operators;
use crate::operators::aggregation::aggregation::{get_group_by_indices, get_term_index, reorder_agg_attributes};
use crate::operators::data_structures::aggregations::aggregation_sequences::group_aggregations_sequence::GroupAggregationSeqs;
use crate::operators::data_structures::observation_sequence::{InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::data_structures::overlap_free_partial_sequences::past_since::overlap_free_partial_sequence::{init_overlap_free_partial_since, OverlapFreePartialSequencesPast};
use crate::operators::data_structures::overlap_free_partial_sequences::past_neg_since::overlap_free_partial_sequence::init_overlap_free_partial_neg_since;
use crate::operators::data_structures::overlap_free_sequences::past_once::overlap_free_sequence::{init_overlap_free_past_once, init_overlap_free_past_prev, OverlapFreeSequencesPast};
use crate::operators::data_structures::types::CleanUp;
use crate::operators::data_structures::types::CleanUp::Keep;
use crate::operators::non_temporal_shared_functions::{get_common_variables, split_keys, split_keys_values};
use crate::operators::operator_templates::past_operators_template::PastOperatorsTemplate;
use crate::operators::past_temporal::once_due::{self, OnceDue};
use crate::operators::past_temporal::since_due::{moved_down, SinceDue};
use crate::operators::past_temporal::past_shared_functionalities::{
    once_relevant_range_0_a_inf_special, once_relevant_range_0_b,
    once_relevant_range_0_b_special, once_relevant_range_a_b,
    once_relevant_range_a_b_special, relevant_range_since_a_b
};
use crate::operators::temporal_shared_functions::{ranges_to_result, with_undated_neighbours};
use crate::core::run::Run;
use crate::progress::cycle::{published_floor, CycleInputs, CycleOperator};
use crate::progress::frontiers::{time_domain_ceiling, Frontiers, Input, InputSet, Port};
use crate::progress::settled::{SettledView, TimedView, TopRule, EOS_UNBOUNDED};

/// The owed hull of a bounded input island under a past window: everything in
/// `[a, last_tp_with_ts <= ts(b) + window_end]` is undetermined by it (the
/// EROSION of the composition rule, computed in the timestamp domain through
/// obs_seq). Unknown dating or an unbounded window degrades to the open island.
/// Probe the resolved timestamp of `tp`: Some(ts) iff the date record for
/// `tp` has been delivered (an exact `Literal` segment). The tp-indexed
/// queries are unusable here: their bin location falls back to the last
/// segment for unknown tps and returns another tp's timestamp.
pub(crate) fn resolved_ts(obs_seq: &mut ObservationSequence, tp: usize) -> Option<usize> {
    use crate::operators::data_structures::observation_sequence::InfinityIntervals;
    for seg in obs_seq.range_query(tp, tp) {
        if let InfinityIntervals::Literal(a, b) = seg {
            if a == tp {
                return Some(b);
            }
        }
    }
    None
}

/// The date the aggregations' islands-aware release erodes a settled region
/// `[region_lo, _]` from: the date of the live tp `region_lo - 1` once it is
/// delivered, otherwise the region's own first date. This is the reach bound
/// `owed_hulls` gives the island ending at `region_lo - 1` (its own date, else
/// the first resolved tp above it, which is `region_lo`), so every position the
/// erosion leaves parked lies inside that island's claim. A region starting at
/// 0 has no live tp below it; the scalar pass releases it.
fn erosion_anchor_ts(obs_seq: &mut ObservationSequence, region_lo: usize) -> Option<usize> {
    region_lo
        .checked_sub(1)
        .and_then(|below| resolved_ts(obs_seq, below))
        .or_else(|| resolved_ts(obs_seq, region_lo))
}

/// The past temporal operators' owed antichain on a gapped input: one bounded
/// claim per pending input island, dilated to a SOUND bound on its emission
/// reach, plus the time-driven open tail (joined by the open floor of the
/// deadlock-safe data inputs).
///
/// Reach bound: an emission caused by a pending record on island `[a, b]`
/// (a date arriving there, or a beta arriving there and matching resolved
/// dates) lands at tps `t >= a` with `ts(t) <= ts(record) + window_end`. By
/// ts monotonicity the record's ts is at most `ts(b)`. When `b`'s date has
/// already been delivered (a fact dates its tp on arrival, long before the
/// tp's claim retires the island) and the island is GUARANTEED, `u = b`;
/// otherwise `u` is the first RESOLVED date above the island. Either way
/// every reachable `t` has `ts(t) <= ts(u) + window_end`; the claim ends just
/// before the first resolved date beyond that bound. For a SINCE the same
/// bound holds for all three triggers through the witness chain: a
/// satisfaction at `t` has a beta witness `j <= t` with
/// `ts(t) <= ts(j) + window_end` and alphas on all of `(j, t]`, so a trigger
/// at island tp `k` implies `j <= k` and
/// `ts(t) <= ts(j) + window_end <= ts(k) + window_end <= ts(u) + window_end`. Both bounds are computed over the resolved
/// set, which only grows, so claims SHRINK activation over activation and stay
/// parentable in the capability set.
///
/// "Resolved" means the tp's date was DELIVERED: the input protocol dates a tp
/// before retiring its island, so a tp neither inside a pending time island
/// nor at/above the time tail is resolved. Pendency is a TIME-side notion; a
/// tp with a pending beta but a delivered date is resolved.
///
/// The open tail joins the time input and the ports of `tail_frontiers`: the
/// deadlock-safe ports and, on the LETPAST cycle, a port read negated (the
/// left operand of NOT SINCE) or the left operand of SINCE, whose floor
/// climbs one trip round the loop per activation up to the time domain's
/// ceiling. The open part of a feedback port's frontier is deliberately
/// ignored: waiting on it is the LETPAST deadlock. Its bounded elements ARE
/// claimed, as best effort. They are what can still arrive there: rounds in
/// flight and exact capabilities upstream on the loop, which retire with
/// them; live stretches of base predicates joined into the loop after the
/// guard; live stretches of the time input passed through a two-input
/// guard's time input; other operators' claims on the loop; and this
/// operator's own bounded capabilities, reflected back unchanged through the
/// `By(0)` feedback edge. Their reach is therefore always taken from the
/// first resolved date ABOVE the island: a claim then ends strictly above its
/// island, no capability parents the claim of its own reflection, and nothing
/// pins teardown.
fn owed_hulls<'a, 'f: 'a>(
    time_frontier: AntichainRef<'f, TDataTime>,
    tail_frontiers: impl Iterator<Item = &'a AntichainRef<'f, TDataTime>> + Clone,
    island_frontiers: impl Iterator<Item = &'a AntichainRef<'f, TDataTime>>,
    obs_seq: &mut ObservationSequence,
    interval: &TimeInterval,
) -> (Vec<TDataTime>, Vec<TDataTime>) {
    // Output floor: a `ONCE/SINCE [k>=1, _]` never emits at tp 0 and its
    // initial capability is open(1); a claim below the floor is unparentable,
    // and an unparentable TAIL empties the capability set (observed:
    // owed=[open(0)] against caps={open(1)} dropping every later time-driven
    // emission).
    let out_floor: usize = if interval.get_start() == 0 { 0 } else { 1 };
    // Date pendency is a TIME-side fact: the resolved-tp walk is guarded by
    // the time frontier's open floor alone (dates at/above it may never come).
    // A data input's open floor says nothing about date delivery.
    let date_tail = time_frontier
        .iter()
        .filter_map(|el| el.bounds())
        .filter(|(_, hi)| *hi == usize::MAX)
        .map(|(lo, _)| lo)
        .min();
    // The owed OPEN floor additionally folds in the deadlock-safe data
    // inputs' open elements (`tail_frontiers`, the lhs of a since): their
    // pending region has no reach bound, exactly the pre-hull tail role.
    // Feedback-capable inputs (`island_frontiers`) contribute NO open floor:
    // waiting on the loop's own output deadlocks the loop.
    let tail = time_frontier
        .iter()
        .filter_map(|el| el.bounds())
        .chain(tail_frontiers.clone().flat_map(|f| f.iter()).filter_map(|el| el.bounds()))
        .filter(|(_, hi)| *hi == usize::MAX)
        .map(|(lo, _)| lo.max(out_floor))
        .min();

    // Pending-DATE geometry: merged bounded time islands. Used both as claims
    // and as the skip list of the resolved-tp walk.
    let mut time_islands: Vec<(usize, usize)> = time_frontier
        .iter()
        .filter_map(|el| el.bounds())
        .filter(|(_, hi)| *hi != usize::MAX)
        .collect();
    time_islands.sort_unstable();
    let mut date_pending: Vec<(usize, usize)> = Vec::new();
    for (a, b) in time_islands {
        match date_pending.last_mut() {
            Some((_, pb)) if a <= pb.saturating_add(1) => *pb = (*pb).max(b),
            _ => date_pending.push((a, b)),
        }
    }

    // The TIME DOMAIN CEILING. The tail below folds the tail ports' open
    // elements, and on a LETPAST cycle a tail port that reads the feedback
    // holds this operator's own output raised by the guards on the loop:
    // publish `open(f)`, it returns as `open(f+1)`, and the tail chases itself
    // one tp per activation without bound (measured: 1.9M `SETTLED` lines on a
    // 24-tp trace). A claim lying wholly above the ceiling is vacuous, because the
    // time input is the sole authority on which tps exist and a past operator
    // only emits at existing tps, so dropping it loses nothing and breaks the
    // recurrence.
    let ceiling: Option<usize> = time_domain_ceiling(time_frontier, || obs_seq.highest_resolved_tp());

    // First tp at or after `from` with a delivered date: skips pending islands,
    // fails at the tail (dates there may never come).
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

    // One claim per island, tagged by source class. GUARANTEED islands come
    // from the time input and the tail ports: they can only
    // emerge from open elements already inside the floor, so their claims
    // (and unboundable-reach folds into the open floor) always have a
    // covering parent. BEST-EFFORT islands come from the feedback-capable
    // inputs, whose open elements are deliberately outside the floor: an
    // island emerging from one can sit BELOW the current capability floor,
    // where a claim is unparentable and a fold would REGRESS the tail
    // (observed: owed=[open(1)] against caps={open(2)} when a feedback
    // message materialised under the tail). Their bounded claims are pure
    // refinements over the pre-hull design (which covered these inputs by
    // mint-at-arrival alone), so an unparentable one is dropped silently and
    // an unboundable one is skipped, never folded into the floor.
    let mut islands: Vec<(usize, usize, bool)> = date_pending
        .iter()
        .map(|&(a, b)| (a, b, true))
        .collect();
    islands.extend(
        tail_frontiers
            .flat_map(|f| f.iter())
            .filter_map(|el| el.bounds())
            .filter(|(_, hi)| *hi != usize::MAX)
            .map(|(a, b)| (a, b, true)),
    );
    islands.extend(
        island_frontiers
            .flat_map(|f| f.iter())
            .filter_map(|el| el.bounds())
            .filter(|(_, hi)| *hi != usize::MAX)
            .map(|(a, b)| (a, b, false)),
    );
    islands.sort_unstable();
    islands.dedup();

    // A tail above the time domain is the ratchet, not an obligation.
    let mut open_floor: Option<usize> = match (tail, ceiling) {
        (Some(f), Some(c)) if f > c => None,
        (t, _) => t,
    };
    let mut claims: Vec<(usize, usize, bool)> = Vec::new();
    for (a, b, guaranteed) in islands {
        // The output floor clamps the CLAIM, not the island. An island wholly
        // below the floor still has REACH above it: a `[a>=1, b]` operator
        // cannot emit at tp 0, but a record pending at tp 0 causes emissions at
        // tps 1..dilate(0). Clamping the island first dropped those claims
        // entirely, which was invisible while the `By(1)` summary was covering
        // the same span with `open(1)`, and became an unsound frontier advance
        // the moment the summary went away (observed: a straggler at tp 0 with
        // `SINCE[1,3]` publishing a bare `open(tail)` and declaring tps 1..3
        // settled while they still depended on tp 0).
        let end: Option<usize> = (|| {
            if interval.is_infinite() {
                return None; // an unbounded window reaches forever
            }
            // An island whose last tp is already dated is bounded by that
            // date itself. `next_resolved` cannot see it: it reads pendency
            // off the time frontier, whose island for `b` retires only with
            // `b`'s claim, while the date arrived with `b`'s first fact. Using
            // the next resolved tp instead held, e.g., a `NOT ONCE[1,60]`
            // verdict until the claim of the tp just BEFORE its window, a tp
            // dated outside the window but still waiting for a straggler.
            //
            // GUARANTEED islands only. A feedback island can be this
            // operator's own capability reflected through the `By(0)` feedback
            // edge, and bounded by its own date its claim can be the island
            // itself, which that capability then parents: the capability holds
            // itself for ever (observed: a LETPAST whose `ONCE[1,10)` kept
            // `[1,2]` once the input ended without a final watermark, and the
            // monitor never exited). Through the next resolved tp a feedback
            // claim always ends strictly above its island.
            let own_date = if guaranteed { resolved_ts(obs_seq, b) } else { None };
            let ts_u = match own_date {
                Some(ts_b) => ts_b,
                None => {
                    let u = next_resolved(b + 1)?;
                    // Beyond every delivered date `resolved_ts` fails and the
                    // reach stays unbounded; conservative, matches the
                    // pre-hull tail.
                    resolved_ts(obs_seq, u)?
                }
            };
            let bound = ts_u.saturating_add(interval.get_raw_end());
            let e = match obs_seq.associated_upper_bound_ts(bound) {
                InfinityIntervalsReturn::Literal(e) => e,
                _ => return None,
            };
            // Resolved dates <= bound form a prefix (ts monotone), so the
            // first resolved date beyond the bound is the next one after `e`;
            // the claim ends just before it. `f - 1 >= e >= u >= b`, and
            // `u > b` for every feedback island.
            let f = next_resolved(e.saturating_add(1))?;
            Some(f - 1)
        })();
        let a = a.max(out_floor);
        match (end, guaranteed) {
            // An empty claim means the island's whole reach is below the
            // operator's output floor, so it genuinely owes nothing for it.
            (Some(end), g) => {
                // Only ever SHRINKS a claim, so forward-only still holds.
                let end = ceiling.map_or(end, |c| end.min(c));
                if a <= end {
                    claims.push((a, end, g));
                }
            }
            // Not optional: under `interval.is_infinite()` the reach closure
            // returns `None` on its first line, so in `since_infinite` EVERY
            // island takes this arm and would bypass the cap.
            (None, true) => {
                if ceiling.map_or(true, |c| a <= c) {
                    open_floor = Some(open_floor.map_or(a, |fl| fl.min(a)));
                }
            }
            (None, false) => {} // feedback island: mints cover, never fold
        }
    }

    // One owed element PER claim, deliberately NOT merged and NOT truncated
    // under the open floor. Merging fuses two separately parentable claims
    // into a span no single capability parents; truncation splits a claim's
    // cover across bounded-part + tail, and when the tail later advances the
    // claim re-materialises wider than any single element (observed:
    // owed=[Interval(1,4)] against caps={Interval(1,3), open(4)}). Per
    // island a full claim only shrinks, so untruncated separate elements
    // stay parentable; the capability set minimises contained targets.
    claims.sort_unstable();
    claims.dedup();
    let mut owed: Vec<TDataTime> = Vec::new();
    let mut best_effort: Vec<TDataTime> = Vec::new();
    for (a, b, guaranteed) in claims {
        if open_floor.is_some_and(|f| a >= f) {
            continue; // fully covered by the open tail
        }
        if guaranteed {
            owed.push(TDataTime::covering(a, b));
        } else {
            best_effort.push(TDataTime::covering(a, b));
        }
    }
    if let Some(f) = open_floor {
        owed.push(TDataTime::open(f));
    }
    (owed, best_effort)
}

pub trait PastOperators<'scope, T: Timestamp> {
    fn since_finite(
        self,
        rhs_stream: MonitorStream<'scope, T>,
        time_stream: TimeStream<'scope, T>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions,
    ) -> MonitorReturn<'scope, T>;

    fn since_infinite(
        self,
        rhs_stream: MonitorStream<'scope, T>,
        time_stream: TimeStream<'scope, T>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions,
    ) -> MonitorReturn<'scope, T>;

    fn since_agg(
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

    fn since_agg_let_past(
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

    fn prev(
        self,
        time_stream: TimeStream<'scope, T>,
        attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions,
    ) -> MonitorReturn<'scope, T>;


    fn once_finite(
        self,
        time_stream: TimeStream<'scope, T>,
        attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions,
    ) -> MonitorReturn<'scope, T>;

    fn once_infinite(
        self,
        time_stream: TimeStream<'scope, T>,
        attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions,
    ) -> MonitorReturn<'scope, T>;

    fn once_agg(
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

    fn once_agg_let_past(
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

    fn neg_since(
        self,
        rhs_stream: MonitorStream<'scope, T>,
        time_stream: TimeStream<'scope, T>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions,
    ) -> MonitorReturn<'scope, T>;
}

impl<'scope> PastOperators<'scope, TDataTime> for MonitorStream<'scope, TDataTime> {
    fn since_finite(
        self,
        rhs_stream: MonitorStream<'scope, TDataTime>,
        time_stream: TimeStream<'scope, TDataTime>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions,
    ) -> MonitorReturn<'scope, TDataTime> {
        let rhs_index_location = get_common_variables(lhs_attrs.clone(), rhs_attrs.clone()).1;

        let mut alphas: HashMap<Vec<Constant>, Box<dyn OverlapFreePartialSequencesPast>> =
            HashMap::with_capacity_and_hasher(8, Default::default());
        // Hot-key index (expiry agenda): exactly the keys of `alphas`,
        // each in exactly one slot, at slot value == its current
        // agenda_edge(). tp/seq axis only; non-destructive queries; no ts
        // anywhere (time events regress in ts).
        let mut key_index: BTreeSet<(usize, Vec<Constant>)> = BTreeSet::new();
        let mut hot_scratch: Vec<(usize, Vec<Constant>)> = Vec::new();
        let mut obs_seq = ObservationSequence::init();
        // [a,b]: an update can move a run's lowest output down, and with it the
        // key's due window.
        let lowers = interval.get_start() > 0;
        let relevant_range = if interval.get_start() == 0 {
            once_relevant_range_0_b
        } else {
            relevant_range_since_a_b
        };

        let mut results: HashMap<Valuation, Vec<TransmissionRange>> = HashMap::with_capacity_and_hasher(8, Default::default());

        // The summary of each input and the role of each port, from where the
        // plan puts the LETPAST feedback; see the note on `once_finite`. Either
        // operand can read the feedback.
        let cycle = CycleInputs::new(
            CycleOperator::Since { starts_at_zero: interval.get_start() == 0 },
            InputSet::ALL,
            options.cycle_ports(),
        );

        let output_stream = self.past_ternary_frontier(
            rhs_stream,
            time_stream,
            Pipeline,
            Pipeline,
            Pipeline,
            "Since finite",
            cycle.summaries(),
            move |capability, _| {
                // Clean-up: every key filed under its due window (since_due).
                let mut due = SinceDue::new(interval);
                let mut all = TimedView::new();
                // The owed-islands capability set, hulls form: downgraded
                // after every emission of an activation to the owed antichain
                // of `owed_hulls` (bounded per-island claims plus the open
                // tail over time+lhs; the rhs is feedback-capable and joins
                // via islands only), and emptied once nothing is owed. The old advance tracked a SUBSET of the inputs and
                // relied on retained message capabilities for emissions driven by
                // the excluded ones -- the retainer/fallback machinery this deletes.
                let mut caps = timely::dataflow::operators::CapabilitySet::from_elem(
                    if interval.get_start() == 0 {
                        capability
                    } else {
                        capability.delayed(&TDataTime::open(1))
                    },
                );
                move |(time_input, time_frontier),
                      (lhs_input, lhs_frontier),
                      (rhs_input, rhs_frontier),
                      output| {
                    time_input.for_each_time(|time, data| {
                        due.register_time(time.time());
                        if let Some((tp, _)) = time.time().bounds() {

                            let ts = data.flat_map(|d| d.drain(..)).next().unwrap();
                            obs_seq.insert(tp, ts);
                            let a = interval.get_start();
                            let lower = if a > ts { None } else { Some(ts - a) };
                            let b = interval.get_raw_end();
                            let upper = if interval.is_infinite() || b > ts {
                                None
                            } else {
                                Some(ts - b)
                            };

                            // upon a new update give alpha frontier and probe
                            if let Some(relevant_range) =
                                relevant_range(lower, upper, &mut obs_seq, tp)
                            {
                                let lo = relevant_range.start;
                                let hi = relevant_range.end;

                                if lo == 0 {
                                    // a>0 unresolved-window fallback / a=0 only-lower arm:
                                    // full rescan reproduced by construction;
                                    // the only skips are the structure's own
                                    // bail conditions (byte-identical work).
                                    alphas.iter_mut().for_each(|(tuple, alpha)| {
                                        if alpha.band_reject(lo, hi) {
                                            return;
                                        }
                                        let old_u = alpha.agenda_edge();
                                        for (tup, vals) in alpha.insert_time(
                                            &mut obs_seq,
                                            relevant_range.clone(),
                                            tp,
                                        ) {
                                            if lowers && !vals.is_empty() {
                                                due.lower(tuple, &alpha.due_state(Some(&tup)), &mut obs_seq);
                                            }
                                            ranges_to_result(tup, vals, &mut results);
                                        }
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
                                        // (PO-S3).
                                        let cand: std::collections::HashSet<&Vec<Constant>> =
                                            hot_scratch.iter().map(|(_, k)| k).collect();
                                        for (tup, alpha) in alphas.iter() {
                                            debug_assert!(
                                                cand.contains(tup)
                                                    || alpha.band_reject(lo, hi),
                                                "since agenda under-collected a key"
                                            );
                                        }
                                    }
                                    for (slot_u, key) in hot_scratch.drain(..) {
                                        let alpha = alphas.get_mut(&key).unwrap();
                                        if alpha.band_reject(lo, hi) {
                                            continue;
                                        }
                                        for (tup, vals) in alpha.insert_time(
                                            &mut obs_seq,
                                            relevant_range.clone(),
                                            tp,
                                        ) {
                                            if lowers && !vals.is_empty() {
                                                due.lower(&key, &alpha.due_state(Some(&tup)), &mut obs_seq);
                                            }
                                            ranges_to_result(tup, vals, &mut results);
                                        }
                                        let new_u = alpha.agenda_edge();
                                        if new_u != slot_u {
                                            key_index.remove(&(slot_u, key.clone()));
                                            key_index.insert((new_u, key.clone()));
                                        }
                                    }
                                }
                            }
                            // A window whose end waited for this date.
                            due.dated(ts, &mut alphas, &mut obs_seq);
                        }
                    });

                    lhs_input.for_each_time(|time, data| {
                        due.register_time(time.time());
                        if let Some((_tp, _)) = time.time().bounds() {
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                let old_u = if !alphas.contains_key(&tuple) {
                                    alphas.insert(
                                        tuple.clone(),
                                        init_overlap_free_partial_since(interval),
                                    );
                                    None
                                } else {
                                    Some(alphas.get(&tuple).unwrap().agenda_edge())
                                };

                                let pseq = alphas.get_mut(&tuple).unwrap();
                                let first_alpha = pseq.first_alpha();
                                for (tup, vals) in pseq.insert_alpha(sats, &mut obs_seq) {
                                    if lowers && old_u.is_some() && !vals.is_empty() {
                                        due.lower(&tuple, &pseq.due_state(Some(&tup)), &mut obs_seq);
                                    }
                                    ranges_to_result(tup, vals, &mut results);
                                }
                                // A new key is filed; an alpha below an existing
                                // key's first one moves its window down.
                                if old_u.is_none() {
                                    due.file(tuple.clone(), &pseq.due_state(None), &mut obs_seq);
                                } else if moved_down(first_alpha, pseq.first_alpha()) {
                                    due.lower(&tuple, &pseq.due_state(None), &mut obs_seq);
                                }
                                // Index maintenance (slot = agenda edge): insert_alpha can
                                // raise subscriber seqs and the ceiling.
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
                    });

                    rhs_input.for_each_time(|time, data| {
                        due.register_time(time.time());
                        if let Some((_tp, _)) = time.time().bounds() {
                            // An arrival on a port kept out of the owed set mints
                            // what it can cause for this activation's emissions
                            // (see `CycleInputs::mint`); the downgrade at the end
                            // of the activation drops the mint again.
                            if let Some(cap) = cycle.mint(Port::Beta, &time) {
                                caps.insert(cap);
                            }
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                let key_assignments =
                                    split_keys_values(tuple.clone(), &rhs_index_location);
                                let old_u = if !alphas.contains_key(&key_assignments) {
                                    alphas.insert(
                                        key_assignments.clone(),
                                        init_overlap_free_partial_since(interval),
                                    );
                                    None
                                } else {
                                    Some(alphas.get(&key_assignments).unwrap().agenda_edge())
                                };

                                let pseq = alphas.get_mut(&key_assignments).unwrap();
                                let vals = flatten_transmission_ranges(sats)
                                    .iter()
                                    .flat_map(|tp| {
                                        pseq.insert_beta(&tuple, *tp, &mut obs_seq)
                                    })
                                    .collect::<Vec<Range<usize>>>();
                                // A new key is filed; a beta moves an existing
                                // key's window down by its own subscriber's items
                                // alone, which no other subscriber's insert moves.
                                if old_u.is_none() {
                                    due.file(key_assignments.clone(), &pseq.due_state(None), &mut obs_seq);
                                } else {
                                    due.lower(&key_assignments, &pseq.due_state(Some(&tuple)), &mut obs_seq);
                                }
                                // Index maintenance (slot = agenda edge): insert_beta folds
                                // the ceiling (new seq / parked entries).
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
                        let lowest_tp =
                            results.iter().map(|(_, vec)| vec[0].start()).min().unwrap();
                        let highest_tp = results
                            .iter()
                            .flat_map(|(_, v)| v.iter())
                            .map(|r| r.end())
                            .max()
                            .unwrap();
                        let send_result = results
                            .drain()
                            .collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                        // Partitioned emission: with a multi-island owed set a
                        // batch spanning two islands has no single covering
                        // element, so each part mints from its own island.
                        let _ = (lowest_tp, highest_tp);
                        for (emit_cap, mut part) in
                            crate::types::emit_cover_partitioned(&caps, send_result)
                        {
                            output.session(&emit_cap).give_container(&mut part);
                        }
                    }

                    // Clean-up, after this activation's emissions: the keys
                    // whose due window the settled set of the inputs, the time
                    // input's included, covers. A visit keeps the visited key's
                    // agenda slot at its agenda edge.
                    let ports = [lhs_frontier.frontier(), rhs_frontier.frontier()];
                    all.reread(Frontiers { time: time_frontier.frontier(), data: &ports }, InputSet::DATA);
                    due.clean(&all, &mut alphas, Some(&mut key_index), &mut obs_seq);

                    // Downgrade after every emission of this activation to the
                    // owed HULLS, so gaps in any input pass THROUGH instead of
                    // collapsing at the tail. The open tail leaves out every
                    // port the owed set does not cover (`CycleInputs`): a tail
                    // waiting on the loop's own output deadlocks the loop. Their
                    // bounded elements are still claimed, and their
                    // same-activation emissions are covered by the arrival
                    // mints. Off the cycle, with a window starting at 1 or
                    // later, every input joins the open tail, so the owed set
                    // covers each arrival and no mint is needed: that is what
                    // makes the `Never` summary safe.
                    crate::types::downgrade_owed_hulls(
                        &mut caps,
                        owed_hulls(
                            time_frontier.frontier(),
                            cycle.tail_ports(&ports),
                            cycle.claim_ports(&ports),
                            &mut obs_seq,
                            &interval,
                        ),
                    );

                    #[cfg(debug_assertions)]
                    {
                        // Activation-end check: each key's slot is its agenda edge.
                        debug_assert_eq!(key_index.len(), alphas.len(), "I1 size desync");
                        for (tup, alpha) in alphas.iter() {
                            debug_assert!(
                                key_index.contains(&(alpha.agenda_edge(), tup.clone())),
                                "I1 slot desync"
                            );
                        }
                    }
                }
            },
        );

        (rhs_attrs.clone(), output_stream)
    }

    fn since_infinite(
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
        let mut alphas: HashMap<Vec<Constant>, Box<dyn OverlapFreePartialSequencesPast>> =
            HashMap::with_capacity_and_hasher(8, Default::default());
        let mut obs_seq = ObservationSequence::init();
        let mut results: HashMap<Valuation, Vec<TransmissionRange>> = HashMap::with_capacity_and_hasher(8, Default::default());
        // [a,*): an update can move a run's lowest output down, and with it the
        // key's due window.
        let lowers = interval.get_start() > 0;

        let relevant_range = if interval.get_start() == 0 {
            once_relevant_range_0_b
        } else {
            once_relevant_range_a_b
        };
        // The summary of each input and the role of each port, from where the
        // plan puts the LETPAST feedback; see the note on `once_finite`. Either
        // operand can read the feedback.
        let cycle = CycleInputs::new(
            CycleOperator::Since { starts_at_zero: interval.get_start() == 0 },
            InputSet::ALL,
            options.cycle_ports(),
        );

        let output_stream = self.past_ternary_frontier(
            rhs_stream,
            time_stream,
            Pipeline,
            Pipeline,
            Pipeline,
            "Since infinite",
            cycle.summaries(),
            move |capability, _| {
                // Clean-up: every key filed under its due window (since_due).
                let mut due = SinceDue::new(interval);
                let mut all = TimedView::new();
                // The owed-islands capability set, hulls form: downgraded
                // after every emission of an activation to the owed antichain
                // of `owed_hulls` (bounded per-island claims plus the open
                // tail over time+lhs; the rhs is feedback-capable and joins
                // via islands only), and emptied once nothing is owed. The old advance tracked a SUBSET of the inputs and
                // relied on retained message capabilities for emissions driven by
                // the excluded ones -- the retainer/fallback machinery this deletes.
                let mut caps = timely::dataflow::operators::CapabilitySet::from_elem(
                    if interval.get_start() == 0 {
                        capability
                    } else {
                        capability.delayed(&TDataTime::open(1))
                    },
                );
                move |(time_input, time_frontier),
                      (lhs_input, lhs_frontier),
                      (rhs_input, rhs_frontier),
                      output| {
                    time_input.for_each_time(|time, data| {
                        due.register_time(time.time());
                        if let Some((tp, _)) = time.time().bounds() {
                            let ts = data.flat_map(|d| d.drain(..)).next().unwrap();
                            obs_seq.insert(tp, ts);
                            let a = interval.get_start();
                            let lower = if a > ts { None } else { Some(ts - a) };
                            let b = interval.get_raw_end();
                            let upper = if interval.is_infinite() || b > ts {
                                None
                            } else {
                                Some(ts - b)
                            };

                            if interval.get_start() != 0 {
                                if let Some(relevant_range) =
                                    relevant_range(lower, upper, &mut obs_seq, tp)
                                {
                                    alphas.iter_mut().for_each(|(tuple, alpha)| {
                                        for (tup, vals) in alpha.insert_time(
                                            &mut obs_seq,
                                            relevant_range.clone(),
                                            tp,
                                        ) {
                                            if lowers && !vals.is_empty() {
                                                due.lower(tuple, &alpha.due_state(Some(&tup)), &mut obs_seq);
                                            }
                                            ranges_to_result(tup, vals, &mut results);
                                        }
                                    });
                                }
                            }
                            // A window whose end waited for this date.
                            due.dated(ts, &mut alphas, &mut obs_seq);
                        }
                    });

                    lhs_input.for_each_time(|time, data| {
                        due.register_time(time.time());
                        if let Some((_tp, _)) = time.time().bounds() {
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                let is_new = !alphas.contains_key(&tuple);
                                if is_new {
                                    alphas.insert(
                                        tuple.clone(),
                                        init_overlap_free_partial_since(interval),
                                    );
                                }

                                let pseq = alphas.get_mut(&tuple).unwrap();
                                let first_alpha = pseq.first_alpha();
                                for (tup, vals) in pseq.insert_alpha(sats, &mut obs_seq) {
                                    if lowers && !is_new && !vals.is_empty() {
                                        due.lower(&tuple, &pseq.due_state(Some(&tup)), &mut obs_seq);
                                    }
                                    ranges_to_result(tup, vals, &mut results);
                                }
                                // A new key is filed; an alpha below an existing
                                // key's first one moves its window down.
                                if is_new {
                                    due.file(tuple.clone(), &pseq.due_state(None), &mut obs_seq);
                                } else if moved_down(first_alpha, pseq.first_alpha()) {
                                    due.lower(&tuple, &pseq.due_state(None), &mut obs_seq);
                                }
                            }
                        }
                    });

                    rhs_input.for_each_time(|time, data| {
                        due.register_time(time.time());
                        if let Some((_tp, _)) = time.time().bounds() {
                            // An arrival on a port kept out of the owed set mints
                            // what it can cause for this activation's emissions
                            // (see `CycleInputs::mint`); the downgrade at the end
                            // of the activation drops the mint again.
                            if let Some(cap) = cycle.mint(Port::Beta, &time) {
                                caps.insert(cap);
                            }
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                let key_assignments =
                                    split_keys_values(tuple.clone(), &rhs_index_location);
                                let is_new = !alphas.contains_key(&key_assignments);
                                if is_new {
                                    alphas.insert(
                                        key_assignments.clone(),
                                        init_overlap_free_partial_since(interval),
                                    );
                                }

                                let pseq = alphas.get_mut(&key_assignments).unwrap();
                                let vals = flatten_transmission_ranges(sats)
                                    .iter()
                                    .flat_map(|tp| {
                                        pseq.insert_beta(&tuple, *tp, &mut obs_seq)
                                    })
                                    .collect::<Vec<Range<usize>>>();
                                // A new key is filed; a beta moves an existing
                                // key's window down by its own subscriber's items
                                // alone.
                                if is_new {
                                    due.file(key_assignments.clone(), &pseq.due_state(None), &mut obs_seq);
                                } else {
                                    due.lower(&key_assignments, &pseq.due_state(Some(&tuple)), &mut obs_seq);
                                }
                                ranges_to_result(tuple, vals, &mut results);
                            }
                        }
                    });

                    if !results.is_empty() {
                        let lowest_tp =
                            results.iter().map(|(_, vec)| vec[0].start()).min().unwrap();
                        let highest_tp = results
                            .iter()
                            .flat_map(|(_, v)| v.iter())
                            .map(|r| r.end())
                            .max()
                            .unwrap();
                        let send_result = results
                            .drain()
                            .collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                        // Partitioned emission: with a multi-island owed set a
                        // batch spanning two islands has no single covering
                        // element, so each part mints from its own island.
                        let _ = (lowest_tp, highest_tp);
                        for (emit_cap, mut part) in
                            crate::types::emit_cover_partitioned(&caps, send_result)
                        {
                            output.session(&emit_cap).give_container(&mut part);
                        }
                    }

                    // Clean-up, after this activation's emissions: the keys
                    // whose due window the settled set of the inputs, the time
                    // input's included, covers.
                    let ports = [lhs_frontier.frontier(), rhs_frontier.frontier()];
                    all.reread(Frontiers { time: time_frontier.frontier(), data: &ports }, InputSet::DATA);
                    due.clean(&all, &mut alphas, None, &mut obs_seq);

                    // Downgrade after every emission of this activation to the
                    // owed HULLS, so gaps in any input pass THROUGH instead of
                    // collapsing at the tail. The open tail leaves out every
                    // port the owed set does not cover (`CycleInputs`): a tail
                    // waiting on the loop's own output deadlocks the loop. Their
                    // bounded elements are still claimed, and their
                    // same-activation emissions are covered by the arrival
                    // mints. Off the cycle, with a window starting at 1 or
                    // later, every input joins the open tail, so the owed set
                    // covers each arrival and no mint is needed: that is what
                    // makes the `Never` summary safe.
                    crate::types::downgrade_owed_hulls(
                        &mut caps,
                        owed_hulls(
                            time_frontier.frontier(),
                            cycle.tail_ports(&ports),
                            cycle.claim_ports(&ports),
                            &mut obs_seq,
                            &interval,
                        ),
                    );
                }
            },
        );

        (rhs_attrs.clone(), output_stream)
    }

    fn since_agg(
        self,
        rhs_stream: MonitorStream<'scope, TDataTime>,
        time_stream: TimeStream<'scope, TDataTime>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
        interval: TimeInterval,
        _options: OperatorOptions,
        agg_f: AggFunc,
        result_var: String,
        term: String,
        group_by: Vec<String>,
    ) -> MonitorReturn<'scope, TDataTime> {
        let (_, rhs_index_location) = get_common_variables(lhs_attrs.clone(), rhs_attrs.clone());

        let mut obs_seq = ObservationSequence::init();
        let mut alphas: HashMap<Vec<Constant>, Box<dyn OverlapFreePartialSequencesPast>> =
            HashMap::with_capacity_and_hasher(8, Default::default());
        // Wave 3 expiry agenda (General cleaner; mirror of since_finite).
        let mut key_index: BTreeSet<(usize, Vec<Constant>)> = BTreeSet::new();
        let mut hot_scratch: Vec<(usize, Vec<Constant>)> = Vec::new();
        let agenda_on = !interval.is_infinite();
        // [a,b] and [a,*): an update can move a run's lowest output down, and
        // with it the key's due window.
        let lowers = interval.get_start() > 0;
        // PO-3: many keys fold into ONE GroupAggregationSeqs, so the hot arm's
        // index order is admissible only for commuting aggregators; Sum/Avg take
        // the order-preserving filtered-full arm.
        let reorder_safe = !matches!(agg_f, AggFunc::Sum | AggFunc::Avg);
        let mut results: HashMap<Valuation, Vec<TransmissionRange>> = HashMap::with_capacity_and_hasher(8, Default::default());

        let group_by_indices = get_group_by_indices(&rhs_attrs, &group_by);
        let term_index = get_term_index(&rhs_attrs, term.clone()).unwrap();
        let mut aggreg: HashMap<Valuation, GroupAggregationSeqs> = HashMap::default();

        // The offset depends on the INTERVAL only, matching `once_agg`. It used
        // to carry a `&& group_by.is_empty()` conjunct, which forced `By(1)` on
        // every grouped aggregation even at interval start 0, with no comment
        // and no counterpart in the window geometry (`relevant_range` below keys
        // on the interval alone).
        //
        // That conjunct was the whole reason a gap could not leave this operator:
        // `results_in(By(1), TimePoint(0))` is `open(1)`, and a straggler at tp 0
        // never clears, so the tail was pinned at 1 for the entire run and the
        // frontier reaching a consumer was `{Interval(0,7), open(1)}` -- live set
        // `[0, inf)`, nothing settled. Measured at the anti-join: 1491 of 1494
        // settled-set reads came back empty, against 33 for the `once_agg` case
        // that has no such conjunct.
        //
        // Dropping it is verdict-neutral: identical verdict sets over five
        // aggregators (CNT/SUM/AVG/MIN/MAX) and five interval shapes including
        // grouped, ungrouped, `[a>=1,b]` and `[0,*)`, at 1 and 4 workers, on both
        // a gapped and a watermark trace.
        let summary = if interval.get_start() == 0 {
            crate::types::TpOffset::By(0)
        } else {
            crate::types::TpOffset::By(1)
        };
        let off_set = if interval.get_start() == 0 { 0usize } else { 1usize };
        let relevant_range = if interval.get_start() == 0 {
            once_relevant_range_0_b
        } else {
            once_relevant_range_a_b
        };

        let mut new_attrs = split_keys(rhs_attrs.clone(), &group_by_indices).0;
        new_attrs.insert(0, result_var);

        let output_stream = self.past_ternary_frontier(
            rhs_stream,
            time_stream,
            Pipeline,
            Pipeline,
            Pipeline,
            "Since Aggregation",
            [summary; 3],
            move |capability, _| {
                let mut notificator: FrontierNotificator<TDataTime> =
                    FrontierNotificator::default();
                let mut notifier = NotificatorWithMemory::init();
                // Clean-up of the SINCE state: every key filed under its due
                // window (since_due). The aggregates are released apart.
                let mut due = SinceDue::new(interval);
                let mut all = TimedView::new();
                // Owed-islands capability set (aggregation plane): the
                // old single `cap` was notification-advanced to a scalar and
                // min-stamped every batch, so no gap could leave this operator.
                let mut caps =
                    timely::dataflow::operators::CapabilitySet::from_elem(capability);

                let mut held_advance = crate::types::HeldCapabilityAdvance::default();
                move |(time_input, time_frontier),
                      (lhs_input, lhs_frontier),
                      (rhs_input, rhs_frontier),
                      output| {
                    time_input.for_each_time(|time, data| {
                        due.register_time(time.time());
                        if let Some((tp, _)) = time.time().bounds() {
                            notificator.notify_at(time.delayed(&TimePoint(tp + off_set), 0));
                            // The end-of-stream flush releases up to the highest
                            // REGISTERED tp (NotificatorWithMemory falls back to 0
                            // otherwise): without this, reverse/OOO tails were lost
                            // -- reverse delivery emitted zero verdicts.
                            notifier.register_time_point(tp);
                            let ts = data.flat_map(|d| d.drain(..)).next().unwrap();
                            obs_seq.insert(tp, ts);
                            let a = interval.get_start();
                            let lower = if a > ts { None } else { Some(ts - a) };
                            let b = interval.get_raw_end();
                            let upper = if interval.is_infinite() || b > ts {
                                None
                            } else {
                                Some(ts - b)
                            };

                            if let Some(relevant_range) =
                                relevant_range(lower, upper, &mut obs_seq, tp)
                            {
                                let lo = relevant_range.start;
                                let hi = relevant_range.end;
                                if !agenda_on || !reorder_safe || lo == 0 {
                                    alphas.iter_mut().for_each(|(tuple, alpha)| {
                                        if agenda_on && alpha.band_reject(lo, hi) {
                                            return;
                                        }
                                        let old_u = alpha.agenda_edge();
                                    for (tup, vals) in alpha.insert_time(
                                        &mut obs_seq,
                                        relevant_range.clone(),
                                        tp,
                                    ) {
                                            if !vals.is_empty() {
                                                if lowers {
                                                    due.lower(tuple, &alpha.due_state(Some(&tup)), &mut obs_seq);
                                                }
                                                let val_key =
                                                    reorder_agg_attributes(&tup, &group_by_indices);
                                                let cst = tup[term_index].clone();
                                                aggreg
                                                    .entry(val_key)
                                                    .or_insert(GroupAggregationSeqs::init(agg_f))
                                                    .insert(cst, vals);
                                            }
                                    }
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
                                                "since_agg agenda under-collected a key"
                                            );
                                        }
                                    }
                                    for (slot_u, key) in hot_scratch.drain(..) {
                                        let alpha = alphas.get_mut(&key).unwrap();
                                        if alpha.band_reject(lo, hi) {
                                            continue;
                                        }
                                        let tuple = &key;
                                    for (tup, vals) in alpha.insert_time(
                                        &mut obs_seq,
                                        relevant_range.clone(),
                                        tp,
                                    ) {
                                            if !vals.is_empty() {
                                                if lowers {
                                                    due.lower(tuple, &alpha.due_state(Some(&tup)), &mut obs_seq);
                                                }
                                                let val_key =
                                                    reorder_agg_attributes(&tup, &group_by_indices);
                                                let cst = tup[term_index].clone();
                                                aggreg
                                                    .entry(val_key)
                                                    .or_insert(GroupAggregationSeqs::init(agg_f))
                                                    .insert(cst, vals);
                                            }
                                    }
                                        let new_u = alpha.agenda_edge();
                                        if new_u != slot_u {
                                            key_index.remove(&(slot_u, key.clone()));
                                            key_index.insert((new_u, key.clone()));
                                        }
                                    }
                                }
                            }
                            // A window whose end waited for this date.
                            due.dated(ts, &mut alphas, &mut obs_seq);
                        }
                    });

                    lhs_input.for_each_time(|time, data| {
                        due.register_time(time.time());
                        if let Some((tp, _)) = time.time().bounds() {
                            notificator.notify_at(time.delayed(&TimePoint(tp + off_set), 0));
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                let old_u = if !alphas.contains_key(&tuple) {
                                    alphas.insert(
                                        tuple.clone(),
                                        init_overlap_free_partial_since(interval),
                                    );
                                    None
                                } else {
                                    Some(alphas.get(&tuple).unwrap().agenda_edge())
                                };

                                let pseq = alphas.get_mut(&tuple).unwrap();
                                let first_alpha = pseq.first_alpha();
                                for (tup, vals) in pseq.insert_alpha(sats, &mut obs_seq) {
                                        if !vals.is_empty() {
                                            if lowers && old_u.is_some() {
                                                due.lower(&tuple, &pseq.due_state(Some(&tup)), &mut obs_seq);
                                            }
                                            let val_key =
                                                reorder_agg_attributes(&tup, &group_by_indices);
                                            // term_index indexes an RHS-shaped tuple (it is computed
                                            // against rhs_attrs), and the group key on the line above
                                            // already comes from `tup`. `tuple` here is the raw LHS
                                            // valuation used as the alphas key, which is a DIFFERENT
                                            // shape whenever lhs_attrs != rhs_attrs: that indexed the
                                            // wrong column (silent wrong aggregate) or panicked when the
                                            // LHS tuple was shorter. Byte-identical when the attribute
                                            // lists coincide, which is every pre-existing fixture.
                                            let cst = tup[term_index].clone();
                                            aggreg
                                                .entry(val_key)
                                                .or_insert(GroupAggregationSeqs::init(agg_f))
                                                .insert(cst, vals);
                                        }
                                }
                                // A new key is filed; an alpha below an existing
                                // key's first one moves its window down.
                                if old_u.is_none() {
                                    due.file(tuple.clone(), &pseq.due_state(None), &mut obs_seq);
                                } else if moved_down(first_alpha, pseq.first_alpha()) {
                                    due.lower(&tuple, &pseq.due_state(None), &mut obs_seq);
                                }
                                // Index maintenance (slot = agenda edge): insert_alpha can
                                // raise the ceiling and flip emptiness.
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
                        due.register_time(time.time());
                        if let Some((tp, _)) = time.time().bounds() {
                            notificator.notify_at(time.delayed(&TimePoint(tp + off_set), 0));
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                let key_assignments =
                                    split_keys_values(tuple.clone(), &rhs_index_location);
                                let old_u = if !alphas.contains_key(&key_assignments) {
                                    alphas.insert(
                                        key_assignments.clone(),
                                        init_overlap_free_partial_since(interval),
                                    );
                                    None
                                } else {
                                    Some(alphas.get(&key_assignments).unwrap().agenda_edge())
                                };

                                let pseq = alphas.get_mut(&key_assignments).unwrap();
                                flatten_transmission_ranges(sats).iter().for_each(|tp| {
                                    let vals =
                                        pseq.insert_beta(&tuple, *tp, &mut obs_seq);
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
                                // A new key is filed; a beta moves an existing
                                // key's window down by its own subscriber's items
                                // alone.
                                if old_u.is_none() {
                                    due.file(key_assignments.clone(), &pseq.due_state(None), &mut obs_seq);
                                } else {
                                    due.lower(&key_assignments, &pseq.due_state(Some(&tuple)), &mut obs_seq);
                                }
                                // Index maintenance (slot = agenda edge): insert_beta folds
                                // the ceiling.
                                if agenda_on {
                                    let new_u =
                                        alphas.get(&key_assignments).unwrap().agenda_edge();
                                    match old_u {
                                        None => {
                                            key_index.insert((new_u, key_assignments.clone()));
                                        }
                                        Some(old_u) if old_u != new_u => {
                                            key_index
                                                .remove(&(old_u, key_assignments.clone()));
                                            key_index.insert((new_u, key_assignments.clone()));
                                        }
                                        _ => {}
                                    }
                                }
                            }
                        }
                    });

                    // ISLANDS-AWARE RELEASE, the same erosion as
                    // `once_agg`: an aggregate at position p is final when its
                    // whole WINDOW is settled, not when p is, so over a settled
                    // region [s, e] the releasable positions are [p0, e] with p0
                    // the first p having ts(p) > ts(s - 1) + window_end, anchored
                    // where `owed_hulls` dilates from (`erosion_anchor_ts`; see
                    // `once_agg` for the verdicts lost when the two disagree).
                    // The settled set here is the intersection of all THREE
                    // inputs: `all`, read once for this erosion and the due pass
                    // below; the erosion's cut has no end of stream. Purely
                    // additive to the scalar pass below; skipped for an infinite
                    // window, which reaches back forever.
                    let ports = [lhs_frontier.frontier(), rhs_frontier.frontier()];
                    all.reread(Frontiers { time: time_frontier.frontier(), data: &ports }, InputSet::DATA);
                    if !interval.is_infinite() {
                        for Run { lo: stretch_lo, hi: stretch_hi } in all.cut(EOS_UNBOUNDED).settled_stretches() {
                            let Some(ts_lo) = erosion_anchor_ts(&mut obs_seq, stretch_lo) else {
                                continue;
                            };
                            let bound = ts_lo
                                .saturating_add(interval.get_raw_end())
                                .saturating_add(1);
                            let InfinityIntervalsReturn::Literal(first) =
                                obs_seq.associated_lower_bound_ts(bound)
                            else {
                                continue;
                            };
                            let first = first.max(stretch_lo);
                            if first <= stretch_hi {
                                aggreg.retain(|tup, agg| {
                                    CleanUp::Keep
                                        == agg.release_range(
                                            first,
                                            stretch_hi,
                                            tup.clone(),
                                            &mut results,
                                        )
                                });
                            }
                        }
                    }

                    if let Some(tp) = notifier.highest_tp(all.prefix(TopRule::Block)) {
                        aggreg.retain(|tup, agg| {
                            CleanUp::Keep == agg.release(tp, tup.clone(), &mut results)
                        });
                    }

                    // One partitioned emission for BOTH passes: a batch spanning
                    // two islands has no single covering element.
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

                    // Clean-up of the SINCE state, after this activation's
                    // releases and emissions: the keys whose due window the
                    // settled set of the inputs, the time input's included,
                    // covers (`all`, read before the erosion). A visit keeps the
                    // visited key's agenda slot at its agenda edge.
                    due.clean(&all, &mut alphas, if agenda_on { Some(&mut key_index) } else { None }, &mut obs_seq);

                    notificator.for_each(
                        &[&time_frontier, &lhs_frontier, &rhs_frontier],
                        |time, _| {
                            if let Some((tp, _)) = time.time().bounds() {
                                held_advance.notified(tp);
                            }
                        },
                    );
                    // The notification-driven scalar advance is replaced by the
                    // owed-hull downgrade below.

                    // Publish the owed HULLS. ALL THREE inputs join the open tail:
                    // this operator parks no arrival mints, and the old comment
                    // here recorded why every input must be in that floor --
                    // dropping the capability once only time+lhs had closed
                    // silently discarded the whole unreleased tail when rhs closed
                    // in a later activation (reverse mode: all verdicts). Safe
                    // outside a cycle by construction: the LETPAST variant is a
                    // separate operator.
                    let owed = owed_hulls(
                        time_frontier.frontier(),
                        [lhs_frontier.frontier(), rhs_frontier.frontier()].iter(),
                        std::iter::empty(),
                        &mut obs_seq,
                        &interval,
                    );
                    // PARKED-STATE FLOOR, the same enforcement as `once_agg`: the
                    // hulls describe what PENDING INPUT can cause, not what PARKED
                    // state will emit, and the two diverge once the input loses
                    // its open tail (a straggler leaves an island whose dilation
                    // is a bounded claim, and parked aggregates above it lose
                    // their capability -- dropped silently at emission).
                    let mut owed = owed;
                    if let Some(pending) =
                        aggreg.values().filter_map(|a| a.lowest_pending_tp()).min()
                    {
                        let covered = owed.0.iter().chain(owed.1.iter()).any(|el| {
                            el.bounds()
                                .is_some_and(|(lo, hi)| lo <= pending && pending <= hi)
                        });
                        if !covered {
                            owed.0.push(crate::types::TDataTime::open(pending));
                        }
                    }
                    crate::types::downgrade_owed_hulls(&mut caps, owed);
                    #[cfg(debug_assertions)]
                    if agenda_on {
                        debug_assert_eq!(key_index.len(), alphas.len(), "I1 size desync");
                        for (t, a) in alphas.iter() {
                            debug_assert!(
                                key_index.contains(&(a.agenda_edge(), t.clone())),
                                "I1 slot desync"
                            );
                        }
                    }

                }
            },
        );

        (new_attrs, output_stream)
    }

    fn since_agg_let_past(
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

        let mut obs_seq = ObservationSequence::init();
        let mut alphas: HashMap<Vec<Constant>, Box<dyn OverlapFreePartialSequencesPast>> =
            HashMap::with_capacity_and_hasher(8, Default::default());
        // Wave 3 expiry agenda (General cleaner; mirror of since_agg).
        let mut key_index: BTreeSet<(usize, Vec<Constant>)> = BTreeSet::new();
        let mut hot_scratch: Vec<(usize, Vec<Constant>)> = Vec::new();
        let agenda_on = !interval.is_infinite();
        // [a,b] and [a,*): an update can move a run's lowest output down, and
        // with it the key's due window.
        let lowers = interval.get_start() > 0;
        // PO-3: many keys fold into ONE GroupAggregationSeqs, so the hot arm's
        // index order is admissible only for commuting aggregators; Sum/Avg take
        // the order-preserving filtered-full arm.
        let reorder_safe = !matches!(agg_f, AggFunc::Sum | AggFunc::Avg);
        let mut results: HashMap<Valuation, Vec<TransmissionRange>> = HashMap::with_capacity_and_hasher(8, Default::default());

        let group_by_indices = get_group_by_indices(&rhs_attrs, &group_by);
        let term_index = get_term_index(&rhs_attrs, term.clone()).unwrap();
        let mut aggreg: HashMap<Valuation, GroupAggregationSeqs> = HashMap::default();

        let relevant_range = if interval.get_start() == 0 {
            once_relevant_range_0_b
        } else {
            once_relevant_range_a_b
        };

        let mut new_attrs = split_keys(rhs_attrs.clone(), &group_by_indices).0;
        new_attrs.insert(0, result_var);

        // The deadlock-safe inputs and those on the cycle, the summary of each
        // input and the role of each port: either operand can read the
        // feedback.
        let mut cycle = CycleInputs::new(
            CycleOperator::SinceAggregation { starts_at_zero: interval.get_start() == 0 },
            InputSet::ALL,
            options.cycle_ports(),
        );

        let output_stream = self.past_ternary_frontier(
            rhs_stream,
            time_stream,
            Pipeline,
            Pipeline,
            Pipeline,
            "Since Aggregation",
            cycle.summaries(),
            move |capability, _| {
                let mut notifier = NotificatorWithMemory::init();
                // Clean-up of the SINCE state: every key filed under its due
                // window (since_due), over the settled set of all three inputs,
                // the feedback input's included. The aggregates are released
                // apart.
                let mut due = SinceDue::new(interval);
                let mut all = TimedView::new();
                // The owed-islands capability set: per-activation islands
                // minted at arrival on the feedback-capable input, plus an open
                // tail over the deadlock-safe inputs that FREEZES (never
                // empties) once those drain, until the all-inputs EOS. Each arm
                // is pinned by a traced teardown and a refuted alternative; see
                // downgrade_owed_letpast.
                let mut caps = timely::dataflow::operators::CapabilitySet::from_elem(
                    if interval.get_start() == 0 {
                        capability
                    } else {
                        capability.delayed(&TDataTime::open(1))
                    },
                );

                move |(time_input, time_frontier),
                      (lhs_input, lhs_frontier),
                      (rhs_input, rhs_frontier),
                      output| {
                    // What this operator has published, before this
                    // activation's arrivals mint (`CycleInputs::loop_busy`).
                    let published = published_floor(&caps);
                    time_input.for_each_time(|time, data| {
                        due.register_time(time.time());
                        if let Some((tp, _)) = time.time().bounds() {
                            // End-of-stream flush needs the highest registered tp
                            // (see since_agg): unregistered => releases up to 0 only.
                            notifier.register_time_point(tp);

                            let ts = data.flat_map(|d| d.drain(..)).next().unwrap();
                            obs_seq.insert(tp, ts);
                            let a = interval.get_start();
                            let lower = if a > ts { None } else { Some(ts - a) };
                            let b = interval.get_raw_end();
                            let upper = if interval.is_infinite() || b > ts {
                                None
                            } else {
                                Some(ts - b)
                            };

                            if let Some(relevant_range) =
                                relevant_range(lower, upper, &mut obs_seq, tp)
                            {
                                let lo = relevant_range.start;
                                let hi = relevant_range.end;
                                if !agenda_on || !reorder_safe || lo == 0 {
                                    alphas.iter_mut().for_each(|(tuple, alpha)| {
                                        if agenda_on && alpha.band_reject(lo, hi) {
                                            return;
                                        }
                                        let old_u = alpha.agenda_edge();
                                    for (tup, vals) in alpha.insert_time(
                                        &mut obs_seq,
                                        relevant_range.clone(),
                                        tp,
                                    ) {
                                            if !vals.is_empty() {
                                                if lowers {
                                                    due.lower(tuple, &alpha.due_state(Some(&tup)), &mut obs_seq);
                                                }
                                                let cst = tup[term_index].clone();
                                                aggreg
                                                    .entry(reorder_agg_attributes(
                                                        &tup,
                                                        &group_by_indices,
                                                    ))
                                                    .or_insert(GroupAggregationSeqs::init(agg_f))
                                                    .insert(cst, vals);
                                            }
                                    }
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
                                                "since_agg_let_past agenda under-collected a key"
                                            );
                                        }
                                    }
                                    for (slot_u, key) in hot_scratch.drain(..) {
                                        let alpha = alphas.get_mut(&key).unwrap();
                                        if alpha.band_reject(lo, hi) {
                                            continue;
                                        }
                                        let tuple = &key;
                                    for (tup, vals) in alpha.insert_time(
                                        &mut obs_seq,
                                        relevant_range.clone(),
                                        tp,
                                    ) {
                                            if !vals.is_empty() {
                                                if lowers {
                                                    due.lower(tuple, &alpha.due_state(Some(&tup)), &mut obs_seq);
                                                }
                                                let cst = tup[term_index].clone();
                                                aggreg
                                                    .entry(reorder_agg_attributes(
                                                        &tup,
                                                        &group_by_indices,
                                                    ))
                                                    .or_insert(GroupAggregationSeqs::init(agg_f))
                                                    .insert(cst, vals);
                                            }
                                    }
                                        let new_u = alpha.agenda_edge();
                                        if new_u != slot_u {
                                            key_index.remove(&(slot_u, key.clone()));
                                            key_index.insert((new_u, key.clone()));
                                        }
                                    }
                                }
                            }
                            // A window whose end waited for this date.
                            due.dated(ts, &mut alphas, &mut obs_seq);
                        }
                    });

                    lhs_input.for_each_time(|time, data| {
                        due.register_time(time.time());
                        if let Some((_tp, _)) = time.time().bounds() {
                            // The left operand can read the feedback too; its
                            // arrivals then mint like the right operand's.
                            if let Some(cap) = cycle.mint(Port::Alpha, &time) {
                                caps.insert(cap);
                            }
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                let old_u = if !alphas.contains_key(&tuple) {
                                        alphas.insert(
                                        tuple.clone(),
                                        init_overlap_free_partial_since(interval),
                                        );
                                    None
                                } else {
                                    Some(alphas.get(&tuple).unwrap().agenda_edge())
                                };

                                let pseq = alphas.get_mut(&tuple).unwrap();
                                let first_alpha = pseq.first_alpha();
                                for (tup, vals) in pseq.insert_alpha(sats, &mut obs_seq) {
                                        if !vals.is_empty() {
                                            if lowers && old_u.is_some() {
                                                due.lower(&tuple, &pseq.due_state(Some(&tup)), &mut obs_seq);
                                            }
                                            // term_index indexes an RHS-shaped tuple (it is computed
                                            // against rhs_attrs), and the group key on the line above
                                            // already comes from `tup`. `tuple` here is the raw LHS
                                            // valuation used as the alphas key, which is a DIFFERENT
                                            // shape whenever lhs_attrs != rhs_attrs: that indexed the
                                            // wrong column (silent wrong aggregate) or panicked when the
                                            // LHS tuple was shorter. Byte-identical when the attribute
                                            // lists coincide, which is every pre-existing fixture.
                                            let cst = tup[term_index].clone();
                                            aggreg
                                                .entry(reorder_agg_attributes(
                                                    &tup,
                                                    &group_by_indices,
                                                ))
                                                .or_insert(GroupAggregationSeqs::init(agg_f))
                                                .insert(cst, vals);
                                        }
                                }
                                // A new key is filed; an alpha below an existing
                                // key's first one moves its window down.
                                if old_u.is_none() {
                                    due.file(tuple.clone(), &pseq.due_state(None), &mut obs_seq);
                                } else if moved_down(first_alpha, pseq.first_alpha()) {
                                    due.lower(&tuple, &pseq.due_state(None), &mut obs_seq);
                                }
                                                            // Index maintenance (slot = agenda edge).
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
                        due.register_time(time.time());
                        if let Some((_tp, _)) = time.time().bounds() {
                            // An arrival on a feedback port mints what it can
                            // cause for this activation's emissions (see
                            // `CycleInputs::mint`). Dropped at the downgrade: a
                            // mint kept beyond its activation holds the loop's
                            // floor, which holds the release floor, which is the
                            // only thing that would retire it.
                            if let Some(cap) = cycle.mint(Port::Beta, &time) {
                                caps.insert(cap);
                            }
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                let key_assignments =
                                    split_keys_values(tuple.clone(), &rhs_index_location);
                                let old_u = if !alphas.contains_key(&key_assignments) {
                                        alphas.insert(
                                        key_assignments.clone(),
                                        init_overlap_free_partial_since(interval),
                                        );
                                    None
                                } else {
                                    Some(alphas.get(&key_assignments).unwrap().agenda_edge())
                                };

                                let pseq = alphas.get_mut(&key_assignments).unwrap();
                                flatten_transmission_ranges(sats).iter().for_each(|tp| {
                                    let vals =
                                        pseq.insert_beta(&tuple, *tp, &mut obs_seq);
                                    if !vals.is_empty() {
                                        let cst = tuple[term_index].clone();
                                        aggreg
                                            .entry(reorder_agg_attributes(
                                                &tuple,
                                                &group_by_indices,
                                            ))
                                            .or_insert(GroupAggregationSeqs::init(agg_f))
                                            .insert(cst, vals);
                                    }
                                });
                                // A new key is filed; a beta moves an existing
                                // key's window down by its own subscriber's items
                                // alone.
                                if old_u.is_none() {
                                    due.file(key_assignments.clone(), &pseq.due_state(None), &mut obs_seq);
                                } else {
                                    due.lower(&key_assignments, &pseq.due_state(Some(&tuple)), &mut obs_seq);
                                }
                                                            // Index maintenance (slot = agenda edge).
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

                    // ISLANDS-AWARE RELEASE, the same erosion as the
                    // non-LETPAST aggregations: an aggregate at position p is
                    // final when its whole WINDOW is settled, not when p is, so
                    // over a settled region [s, e] the releasable positions are
                    // [p0, e] with p0 the first p having ts(p) > ts(s) +
                    // window_end. The anchor stays at ts(s), one step more
                    // conservative than `erosion_anchor_ts`: the floor published
                    // here is open from the lowest parked position, so a position
                    // left parked keeps its capability without a matching hull
                    // claim. Purely additive to the scalar pass below, and
                    // deliberately the ONLY half of the conversion done here:
                    // owed hulls would replace the capability handling, and this
                    // operator's `downgrade_owed_letpast` carries freeze-not-empty
                    // semantics that a hulls variant has to reproduce. Emission
                    // still goes through the single covering `emit_cover_from_set`
                    // whose owed set keeps an open tail, so the extra releases are
                    // covered by the existing clamp waiver.
                    // The safe inputs' floor and END OF INPUT, as in
                    // once_agg_let_past. EITHER operand can carry the
                    // feedback: the rhs is the strict-past guard, but that
                    // guard may equally sit inside the lhs subtree.
                    let ceiling = time_domain_ceiling(time_frontier.frontier(), || obs_seq.highest_resolved_tp());
                    let ports = [lhs_frontier.frontier(), rhs_frontier.frontier()];
                    let fr = Frontiers { time: time_frontier.frontier(), data: &ports };
                    cycle.reread(fr, published);
                    let safe_floor = cycle.safe().floor().filter(|v| ceiling.map_or(true, |c| *v <= c));
                    let quiescent = safe_floor.is_none() && !cycle.loop_busy();
                    let parked_before = aggreg
                        .values()
                        .filter_map(|a| a.lowest_pending_tp())
                        .min();

                    // `all`, read once for this erosion and the due pass below;
                    // the erosion's cut has no end of stream.
                    all.reread(fr, InputSet::DATA);
                    if !interval.is_infinite() && cycle.feedback_inputs().is_empty() {
                        for Run { lo: stretch_lo, hi: stretch_hi } in all.cut(EOS_UNBOUNDED).settled_stretches() {
                            let Some(ts_lo) = resolved_ts(&mut obs_seq, stretch_lo) else {
                                continue;
                            };
                            let bound = ts_lo
                                .saturating_add(interval.get_raw_end())
                                .saturating_add(1);
                            let InfinityIntervalsReturn::Literal(first) =
                                obs_seq.associated_lower_bound_ts(bound)
                            else {
                                continue;
                            };
                            let first = first.max(stretch_lo);
                            if first <= stretch_hi {
                                aggreg.retain(|tup, agg| {
                                    CleanUp::Keep
                                        == agg.release_range(
                                            first,
                                            stretch_hi,
                                            tup.clone(),
                                            &mut results,
                                        )
                                });
                            }
                        }
                    }

                    // RELEASE ON THE CYCLE, the rule of once_agg_let_past
                    // (`CycleInputs::release_gate`). The left operand is read
                    // at the output position itself, the right one strictly
                    // before it once the window starts at 1 or later.
                    let gate = if cycle.feedback_inputs().is_empty() {
                        all.prefix(TopRule::Block)
                    } else {
                        cycle.release_gate(safe_floor.is_none(), parked_before)
                    };
                    if let Some(tp) = notifier.highest_tp(gate) {
                        aggreg.retain(|tup, agg| {
                            CleanUp::Keep == agg.release(tp, tup.clone(), &mut results)
                        });

                        if !results.is_empty() {
                            let lowest_tp =
                                results.iter().map(|(_, vec)| vec[0].start()).min().unwrap();
                            let highest_tp = results
                                .iter()
                                .flat_map(|(_, v)| v.iter())
                                .map(|r| r.end())
                                .max()
                                .unwrap();
                            let mut send_result = results
                                .drain()
                                .collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                            // Emission from the owed set: an arrival-minted
                            // island mints a re-surfaced round's tp EXACTLY when
                            // it can; otherwise emit_from_set clamps to the tail,
                            // which is the old `.max(floor)` terminal-emission
                            // waiver, unchanged.
                            if let Some(emit_cap) = crate::types::emit_cover_from_set(&caps, lowest_tp, highest_tp) {
                                output.session(&emit_cap).give_container(&mut send_result);
                            } else {
                                debug_assert!(false, "since_agg_let_past: emission from an empty owed set");
                            }
                        }
                    }

                    // Clean-up of the SINCE state, after this activation's
                    // releases and emissions: the keys whose due window the
                    // settled set of the inputs, the time input's included,
                    // covers (`all`, read before the erosion). A visit keeps the
                    // visited key's agenda slot at its agenda edge.
                    due.clean(&all, &mut alphas, if agenda_on { Some(&mut key_index) } else { None }, &mut obs_seq);

                    // Tail over time+lhs only (the rhs can carry the LETPAST
                    // feedback; a tail waiting on the loop's own output
                    // deadlocks the loop). Freeze-not-empty once time+lhs
                    // drain; empty at the all-three EOS, which the traced
                    // teardown shows is reachable with the capability held.
                    let parked_after = aggreg
                        .values()
                        .filter_map(|a| a.lowest_pending_tp())
                        .min();
                    crate::types::downgrade_owed_letpast(
                        &mut caps,
                        // MINIMUM, not `or`. `or` consulted the parked
                        // position only when the time side had already drained,
                        // so while `safe_floor` was Some the published floor
                        // walked straight past positions this operator had not
                        // released yet -- release on the cycle waits for the
                        // safe inputs to drain, so almost everything is
                        // unreleased for almost the whole run. `cover_target`
                        // then found no element covering the emission and fell
                        // back to its clamp, relabelling a tp-2 verdict as tp
                        // 23. That
                        // waiver is sound only "when the stream's consumers are
                        // terminal", and on a LETPAST cycle they are not: the
                        // relabelled batch reached a `prev` with a `By(1)`
                        // summary, which derived a time below its own capability
                        // and aborted the worker inside timely.
                        //
                        // Taking the minimum is the PARKED-STATE FLOOR the
                        // non-cycle twins already apply (`once_finite`,
                        // `since_finite`): never declare settled what is still
                        // owed. It cannot stall teardown, because `eos` below
                        // independently requires `parked_after.is_none()`.
                        safe_floor.into_iter().chain(parked_after).min(),
                        all.at_top() || (quiescent && parked_after.is_none() && results.is_empty()),
                    );
                    // Index check, as in since_agg: the key_index must stay in
                    // lockstep with the alpha map when the agenda is on -- one
                    // slot per alpha, keyed by its agenda_edge. A desync silently
                    // mis-skips alphas, so assert it in debug builds on every
                    // activation.
                    #[cfg(debug_assertions)]
                    if agenda_on {
                        debug_assert_eq!(key_index.len(), alphas.len(), "I1 size desync");
                        for (t, a) in alphas.iter() {
                            debug_assert!(
                                key_index.contains(&(a.agenda_edge(), t.clone())),
                                "I1 slot desync"
                            );
                        }
                    }
                }
            },
        );

        (new_attrs, output_stream)
    }

    fn prev(
        self,
        time_stream: TimeStream<'scope, TDataTime>,
        attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions,
    ) -> MonitorReturn<'scope, TDataTime> {
        let mut obs_seq = ObservationSequence::init();
        let mut betas: HashMap<Vec<Constant>, Box<dyn OverlapFreeSequencesPast>> =
            HashMap::with_capacity_and_hasher(8, Default::default());
        let mut results: HashMap<Valuation, Vec<TransmissionRange>> = HashMap::with_capacity_and_hasher(8, Default::default());
        // Whether the operand reads the LETPAST feedback; PREVIOUS shifts by
        // one either way.
        let cycle = CycleInputs::new(CycleOperator::Previous, InputSet::TIME.union(InputSet::ALPHA), options.cycle_ports());

        let output = self.past_binary_frontier(
            time_stream,
            Pipeline,
            Pipeline,
            "Prev",
            cycle.summary(Input::Data(Port::Alpha)),
            |capability, _| {
                let mut notifier = NotificatorWithMemory::init();
                let mut time_notifier: FrontierNotificator<TDataTime> =
                    FrontierNotificator::default();
                let mut state_cleaner = TemporalStateCleanerSpecial::init(
                    options.get_past_temporal_clean_up(),
                    options.get_clean_up_step(),
                );
                // DUAL PATH. On the LETPAST cycle prev keeps its EXACT scalar
                // mechanism (a single held capability advanced by held_advance,
                // output emitted under the INPUT capability): the CapabilitySet
                // / owed-set machinery diverges the cycle's progress worklist
                // even publishing a single open-tail capability, so the shape is
                // not the issue, the mechanism is. Off the cycle (the operand
                // does not read the feedback, so this operator is on no loop)
                // prev publishes its live stretches like every other operator,
                // because its output at t is the input at t-1, a pure +1 shift
                // with the input's gaps preserved.
                let in_cycle = cycle.reads_feedback(Port::Alpha);
                let (mut cap, mut caps) = if in_cycle {
                    (Some(capability), timely::dataflow::operators::CapabilitySet::new())
                } else {
                    (None, timely::dataflow::operators::CapabilitySet::from_elem(capability))
                };
                let mut held_advance = crate::types::HeldCapabilityAdvance::default();
                let mut prev_max_tp: Option<usize> = None;
                // The time and data frontiers, read once per activation.
                let mut all = TimedView::new();
                // The time frontier alone, which the cycle path reads.
                let mut time_view = SettledView::new();
                move |(time_input, time_frontier), (data_input, data_frontier), output| {
                    time_input.for_each_time(|time, data| {
                        state_cleaner.register_time(time.time().clone());
                        if let Some((tp, _)) = time.time().bounds() {
                            prev_max_tp = Some(prev_max_tp.map_or(tp, |m: usize| m.max(tp)));
                            notifier.register_time_point(tp);
                            time_notifier.notify_at(time.delayed(&TimePoint(tp), 0));
                            let ts = data.flat_map(|d| d.drain(..)).next().unwrap();
                            obs_seq.insert(tp, ts);

                            let relevant_range = (if tp > 0 { tp - 1 } else { 0 })..tp + 1;
                            betas.iter_mut().for_each(|(tup, sats)| {
                                let (old_min, old_max, old_n) = sats.min_max_len();
                                let vals = sats.update(&mut obs_seq, relevant_range.clone());
                                let (new_min, new_max, new_n) = sats.min_max_len();
                                state_cleaner
                                    .update_range(old_min, old_max, new_min, new_max, old_n, new_n);
                                if !vals.is_empty() {
                                    ranges_to_result(tup.clone(), vals, &mut results);
                                }
                            });
                        }

                        if !results.is_empty() {
                            let lowest_tp =
                                results.iter().map(|(_, vec)| vec[0].start()).min().unwrap();
                            let mut send_result = results
                                .drain()
                                .collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                            if in_cycle {
                                if let Some(capas) = cap.as_mut() {
                                    output
                                        .session(&capas.delayed(&TimePoint(lowest_tp)))
                                        .give_container(&mut send_result);
                                }
                            } else {
                                for (emit_cap, mut part) in
                                    crate::types::emit_cover_partitioned(&caps, send_result)
                                {
                                    output.session(&emit_cap).give_container(&mut part);
                                }
                            }
                        }
                    });

                    data_input.for_each_time(|time, data| {
                        if let Some((tp, _)) = time.time().bounds() {
                            state_cleaner.register_time(time.time().clone());
                            notifier.register_time_point(tp);
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                if !betas.contains_key(&tuple) {
                                    betas.insert(
                                        tuple.clone(),
                                        init_overlap_free_past_prev(interval),
                                    );
                                }

                                let pseq = betas.get_mut(&tuple).unwrap();
                                let (old_min, old_max, old_n) = pseq.min_max_len();
                                let vals = flatten_transmission_ranges(sats)
                                    .iter()
                                    .flat_map(|tp| pseq.insert_beta(*tp, &mut obs_seq))
                                    .collect::<Vec<Range<usize>>>();

                                let (new_min, new_max, new_n) = pseq.min_max_len();
                                state_cleaner
                                    .update_range(old_min, old_max, new_min, new_max, old_n, new_n);

                                if !vals.is_empty() {
                                    ranges_to_result(tuple, vals, &mut results);
                                }
                            }
                        }

                        if !results.is_empty() {
                            let lowest_tp =
                                results.iter().map(|(_, vec)| vec[0].start()).min().unwrap();
                            let mut send_result = results
                                .drain()
                                .collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                            if in_cycle {
                                // Under the INPUT capability: output at p derives
                                // from data at p-1, so the derived time respects
                                // the By(1) summary and this is the exact scalar
                                // behaviour the cycle needs.
                                output
                                    .session(&time.delayed(&TimePoint(lowest_tp), 0))
                                    .give_container(&mut send_result);
                            } else {
                                let _ = time;
                                for (emit_cap, mut part) in
                                    crate::types::emit_cover_partitioned(&caps, send_result)
                                {
                                    output.session(&emit_cap).give_container(&mut part);
                                }
                            }
                        }
                    });
                    let ports = [data_frontier.frontier()];
                    all.reread(Frontiers { time: time_frontier.frontier(), data: &ports }, InputSet::ALPHA);

                    if let Some(tp) = state_cleaner.highest_tp_to_clean_up_past(all.prefix(TopRule::AsZero)) {
                        betas.retain(|_, beta| {
                            Keep == beta.clean_up(tp, &mut obs_seq, &mut state_cleaner)
                        });
                        if tp > 0 {
                            obs_seq.clean_up_tp(tp - 1);
                        }
                        state_cleaner.dynamic_adapting();
                    }

                    if in_cycle {
                        // EXACT original scalar path, verbatim.
                        time_view.reread([time_frontier.frontier()]);
                        let settled = time_view.floor();
                        time_notifier.for_each(&[&time_frontier], |time, _| {
                            match time.time().bounds() {
                                Some((lo, _)) => held_advance.notified(lo + 1),
                                None => {
                                    if let Some(capa) = cap.as_mut() {
                                        crate::types::advance_held(capa, &TDataTime::Top);
                                    }
                                }
                            }
                        });
                        held_advance.apply(cap.as_mut(), settled);

                        if time_view.at_top() {
                            cap = None;
                        }
                    } else {
                        // Gapped: output t is final once input t-1 is settled and
                        // t dated, so prev's settled OUTPUT regions are the
                        // input's shifted up by one. Owed = complement.
                        time_notifier.for_each(&[&time_frontier], |_, _| {});
                        // the eos comes from the time input
                        let owed = if all.drained() {
                            Vec::new()
                        } else {
                            let mut o: Vec<TDataTime> = Vec::new();
                            let mut cursor = 0usize;
                            for Run { lo, hi } in all.cut(prev_max_tp.map_or(0, |m| m + 1)).settled_stretches() {
                                // output settled [lo+1, hi+1]; position 0 is the
                                // empty PREVIOUS, final as soon as tp 0 exists.
                                let olo = if lo == 0 { 0 } else { lo + 1 };
                                let ohi = hi + 1;
                                if olo > cursor {
                                    o.push(TDataTime::covering(cursor, olo - 1));
                                }
                                cursor = cursor.max(ohi.saturating_add(1));
                            }
                            o.push(TDataTime::open(cursor));
                            o
                        };
                        crate::types::downgrade_owed_hulls(&mut caps, (owed, Vec::new()));
                    }
                }
            },
        );

        (attrs.clone(), output)
    }

    fn once_finite(
        self,
        time_stream: TimeStream<'scope, TDataTime>,
        attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions,
    ) -> MonitorReturn<'scope, TDataTime> {
        let mut obs_seq = ObservationSequence::init_for(options.tp_eq_ts());
        // tp = ts: a beta's whole window is known when it arrives and is emitted
        // then, so a time event cannot add to any key (no window is incomplete,
        // no beta waits for its timestamp). The per-time-event sweep and the
        // agenda index that steers it are skipped; the time path keeps the
        // clock, the clean-up registration and the owed-hull bookkeeping (the
        // downgrade below reads the frontiers, not the sweep). Test builds
        // still run the sweep and check that it would not have changed a key.
        let sweeps = !options.tp_eq_ts();
        let mut results: HashMap<Valuation, Vec<TransmissionRange>> = HashMap::with_capacity_and_hasher(8, Default::default());
        let mut betas: HashMap<Vec<Constant>, Box<dyn OverlapFreeSequencesPast>> =
            HashMap::with_capacity_and_hasher(8, Default::default());
        // Hot-key index (expiry agenda). Invariant: exactly the keys of
        // `betas`, each in exactly one slot, at slot value == its current
        // agenda_edge(). Slots live in the same tp axis as relevant ranges;
        // no timestamps (time events may regress in ts, so a popped ts-queue
        // would be unsound — this is a non-destructive threshold index).
        let mut key_index: BTreeSet<(usize, Vec<Constant>)> = BTreeSet::new();
        let mut hot_scratch: Vec<(usize, Vec<Constant>)> = Vec::new();

        // The summary of each input, and how the data port is covered.
        //
        // A window starting at 1 or later: an input at time point t can cause
        // output at t+1 and, for a large enough window, arbitrarily far above
        // it, so `By(1)` is the tightest sound static summary, and it maps a
        // pending `TimePoint(p)` to `open(p+1)`, which leaves nothing settled
        // downstream. Off the LETPAST cycle the summary is not needed at all:
        // a message only ever arrives at a time that was live at the previous
        // downgrade and the owed set is computed from the input frontiers, so
        // the capability set alone declares what this operator may emit, and
        // `Never` (resolving to `Top`, which constrains no frontier) leaves the
        // whole job to it. On the cycle the owed tail leaves out a port that
        // reads the feedback, so what is still pending on that port is not
        // covered by the owed set and its arrival mints must carry it,
        // through `By(1)`.
        // The cycle also needs a strictly advancing summary to terminate, and
        // the feedback edge itself is the identity (`By(0)`, whose timestamps
        // must not be rewritten), so the advance lives at the strict-past
        // guards. A port on the cycle that is read at the output time point
        // itself takes `Onward` instead. See `CycleInputs`.
        let cycle = CycleInputs::new(
            CycleOperator::Once { starts_at_zero: interval.get_start() == 0 },
            InputSet::TIME.union(InputSet::ALPHA),
            options.cycle_ports(),
        );

        let once_relevant_range = if interval.get_start() == 0 {
            once_relevant_range_0_b
        } else {
            once_relevant_range_a_b
        };

        let output_stream = self.past_binary_frontier(
            time_stream,
            Pipeline,
            Pipeline,
            "Once finite",
            cycle.summary(Input::Data(Port::Alpha)),
            move |capability, _info| {
                let mut notifier = NotificatorWithMemory::init();
                // Clean-up through due windows (see once_due).
                let mut due = OnceDue::new(interval);
                let mut all = TimedView::new();
                // The owed-islands capability set, tail-only form: downgraded
                // after every emission of an activation to the open tail at the
                // settled floor over BOTH inputs, and emptied once neither input
                // has a floor left. The old advance tracked the TIME frontier
                // alone and relied on retained message capabilities for the
                // data-driven emissions below it -- the retainer/fallback
                // machinery this deletes.
                let mut caps = timely::dataflow::operators::CapabilitySet::from_elem(
                    if interval.get_start() == 0 {
                        capability
                    } else {
                        capability.delayed(&TDataTime::open(1))
                    },
                );
                move |(time_input, time_frontier), (data_input, data_frontier), output| {
                    time_input.for_each_time(|time, data| {
                        due.register_time(time.time());
                        if let Some((tp, _)) = time.time().bounds() {
                            notifier.register_time_point(tp);

                            let ts = data.flat_map(|d| d.drain(..)).next().unwrap();
                            obs_seq.insert(tp, ts);
                            // A date can make window ends known (tp = ts knows
                            // them all from the start).
                            due.dated(ts, &mut betas, &mut obs_seq);
                            if !sweeps && !cfg!(test) {
                                return;
                            }
                            let a = interval.get_start();
                            let lower = if a > ts { None } else { Some(ts - a) };
                            let b = interval.get_raw_end();
                            let upper = if interval.is_infinite() || b > ts {
                                None
                            } else {
                                Some(ts - b)
                            };

                            // The date also bounds the undated time points next to
                            // it: their betas can be placed now.
                            if let Some(relevant_range) = once_relevant_range(lower, upper, &mut obs_seq, tp)
                                .map(|range| with_undated_neighbours(range, tp, &obs_seq))
                            {
                                let lo = relevant_range.start;
                                let hi = relevant_range.end;

                                if !sweeps {
                                    // tp = ts (see `sweeps`): the check of test builds.
                                    for (tup, beta_sats) in betas.iter_mut() {
                                        let before = (beta_sats.agenda_edge(), beta_sats.min_max_len());
                                        let vals = beta_sats.update(&mut obs_seq, relevant_range.clone());
                                        let after = (beta_sats.agenda_edge(), beta_sats.min_max_len());
                                        assert!(
                                            vals.is_empty() && before == after,
                                            "tp = ts: the skipped ONCE sweep would have changed key \
                                             {tup:?}: emitted {vals:?}, (edge, min/max/len) {before:?} -> {after:?}"
                                        );
                                    }
                                    return;
                                }

                                if lo == 0 {
                                    // Unresolved-window fallback / a=0 only-lower arm: full
                                    // rescan reproduced by construction, with
                                    // band-rejected keys skipped only when
                                    // update() is provably its no-op path.
                                    betas.iter_mut().for_each(|(tup, beta_sats)| {
                                        if beta_sats.band_reject(lo, hi) {
                                            return;
                                        }
                                        let old_u = beta_sats.agenda_edge();
                                        let before = once_due::mark(beta_sats.as_ref());
                                        let vals = beta_sats
                                            .update(&mut obs_seq, relevant_range.clone());
                                        // Placing a parked beta can start a run ahead of the key's first.
                                        due.touched(tup, before, beta_sats.as_ref(), &mut obs_seq);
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
                                    #[cfg(debug_assertions)]
                                    {
                                        // Exhaustive under-collection audit
                                        // (PO-3).
                                        let cand: std::collections::HashSet<&Vec<Constant>> =
                                            hot_scratch.iter().map(|(_, k)| k).collect();
                                        for (tup, beta) in betas.iter() {
                                            debug_assert!(
                                                cand.contains(tup)
                                                    || beta.band_reject(lo, hi),
                                                "expiry agenda under-collected a key"
                                            );
                                        }
                                    }
                                    for (slot_u, tup) in hot_scratch.drain(..) {
                                        let beta_sats = betas.get_mut(&tup).unwrap();
                                        if beta_sats.band_reject(lo, hi) {
                                            continue;
                                        }
                                        let before = once_due::mark(beta_sats.as_ref());
                                        let vals = beta_sats
                                            .update(&mut obs_seq, relevant_range.clone());
                                        // Placing a parked beta can start a run ahead of the key's first.
                                        due.touched(&tup, before, beta_sats.as_ref(), &mut obs_seq);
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

                            }
                        }
                    });

                    data_input.for_each_time(|time, data| {
                        due.register_time(time.time());
                        if let Some((tp, _)) = time.time().bounds() {
                            // An arrival on a port kept out of the owed set mints
                            // what it can cause for this activation's emissions
                            // (see `CycleInputs::mint`); the downgrade at the end
                            // of the activation drops the mint again.
                            if let Some(cap) = cycle.mint(Port::Alpha, &time) {
                                caps.insert(cap);
                            }
                            notifier.register_time_point(tp);
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                let old_u = if !betas.contains_key(&tuple) {
                                    betas.insert(
                                        tuple.clone(),
                                        init_overlap_free_past_once(interval),
                                    );
                                    None
                                } else {
                                    Some(betas.get(&tuple).unwrap().agenda_edge())
                                };

                                let beta_sats = betas.get_mut(&tuple).unwrap();
                                let before = once_due::mark(beta_sats.as_ref());
                                let vals = flatten_transmission_ranges(sats)
                                    .into_iter()
                                    .flat_map(|tp| beta_sats.insert_beta(tp, &mut obs_seq))
                                    .collect::<Vec<Range<usize>>>();
                                if old_u.is_none() {
                                    due.file(tuple.clone(), beta_sats.as_ref(), &mut obs_seq);
                                } else {
                                    // An older beta can arrive after the key was filed.
                                    due.touched(&tuple, before, beta_sats.as_ref(), &mut obs_seq);
                                }

                                // Index maintenance (slot = agenda edge): new keys enter at
                                // their current edge; existing keys move only
                                // when the edge changed. Only the sweep reads it.
                                let new_u = beta_sats.agenda_edge();
                                match old_u {
                                    _ if !sweeps => {}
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
                        let lowest_tp =
                            results.iter().map(|(_, vec)| vec[0].start()).min().unwrap();
                        let highest_tp = results
                            .iter()
                            .flat_map(|(_, v)| v.iter())
                            .map(|r| r.end())
                            .max()
                            .unwrap();
                        let send_result = results
                            .drain()
                            .collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                        // Partitioned emission: with a multi-island owed set a
                        // batch spanning two islands has no single covering
                        // element, so each part mints from its own island.
                        let _ = (lowest_tp, highest_tp);
                        for (emit_cap, mut part) in
                            crate::types::emit_cover_partitioned(&caps, send_result)
                        {
                            output.session(&emit_cap).give_container(&mut part);
                        }
                    }

                    // Clean-up at the keys whose due window is settled; the
                    // agenda index follows each visited key's slot (only the
                    // sweep reads it).
                    let ports = [data_frontier.frontier()];
                    all.reread(Frontiers { time: time_frontier.frontier(), data: &ports }, InputSet::ALPHA);
                    due.clean(&all, &mut betas, sweeps.then_some(&mut key_index), &mut obs_seq);

                    // Downgrade after every emission of this activation to the
                    // owed HULLS: the dilated claims of the inputs' live
                    // stretches plus the open tail, so gaps pass THROUGH this
                    // operator instead of
                    // collapsing at its tail. The tail leaves out a data port
                    // the owed set does not cover (`CycleInputs`): on the
                    // LETPAST cycle a tail waiting on the loop's own output
                    // deadlocks the loop. Its arrivals are covered by the
                    // mints in the data input block. Off the cycle, with a
                    // window starting at 1 or later, the data port joins the
                    // tail, so the owed set covers every arrival and no mint is
                    // needed: that is what makes the `Never` summary safe.
                    crate::types::downgrade_owed_hulls(
                        &mut caps,
                        owed_hulls(
                            time_frontier.frontier(),
                            cycle.tail_ports(&ports),
                            cycle.claim_ports(&ports),
                            &mut obs_seq,
                            &interval,
                        ),
                    );

                    #[cfg(debug_assertions)]
                    if sweeps {
                        // Activation-end check, slot = agenda edge (tp = ts
                        // keeps no index).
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

    // EXPIRY AGENDA: PERMANENTLY EXCLUDED (Wave 3). Not deferred -- no skip
    // predicate can ever help here, because the per-tp per-key work IS the
    // output. The cost is emission/transmission-protocol-bound, not
    // selection-bound. Four reasons, in order of decisiveness:
    //
    // 1. Every live key legitimately emits, every tp. update_variant_0_inf
    //    advances max_tp to the new tp and pushes `highest + 1 .. max + 1`
    //    whenever max > highest, so EVERY initialized key returns a NON-EMPTY
    //    range at EVERY time event. A skip predicate must mean "this key emits
    //    nothing now"; that proposition is identically FALSE here. The
    //    Theta(#satisfied keys) per-tp cost is the OUTPUT SIZE, not stale
    //    rescanning. Contrast the finite variants, whose empty/fast-reject
    //    prefix is exactly what band_rejects factors out
    //    (past_once/shared_functionalities.rs).
    //
    // 2. [a,inf) cannot even host a predicate. update_variant_a_inf's FIRST
    //    statement is `betas.set_max_tp(relevant_tp.end)`, ahead of the
    //    `if !betas.initialized { return res; }` bail. Every landed agenda
    //    depends on a skipped key being byte-unchanged; here no predicate can
    //    be positioned before an unconditional write. And `init` is a monotone
    //    latch, so the non-emitting population shrinks to zero -- no
    //    steady-state benefit even if it were safe.
    //
    // 3. Structural corroboration. This operator constructs no state cleaner
    //    at all, its sweep is unconditional (`tp..tp`, no relevant_range
    //    guard), the *Inf variants override neither agenda_edge nor
    //    band_reject (they take the never-skip trait defaults), and their
    //    clean_up is an unconditional Keep. Nothing is ever expirable, so
    //    there is no band to reject against and no GC cadence to preserve.
    //
    // 4. The real fix is an EMISSION redesign, already realised elsewhere, and
    //    it does not transfer. BetaSatisfaction0InfLazyJoin (in
    //    merged_relational_operators/operator_interfaces/past_ops.rs) removes
    //    this sweep entirely: update_time returns vec![] unconditionally,
    //    coverage is carried as the OPEN range Multiple(new_beta, usize::MAX),
    //    and it is materialised lazily by join_wrapper's probe. It is
    //    admissible ONLY because its consumer PROBES; the routing predicate's
    //    note (merged_operators/shared_functions.rs) records that union and
    //    anti-join keep the eager impls precisely because they emit directly
    //    as verdicts. once_infinite is in exactly that class: it pushes
    //    materialised ranges into `results` via ranges_to_result. Going lazy
    //    here requires the DOWNSTREAM TRANSMISSION PROTOCOL to accept an
    //    open-ended "[lo, inf) until revoked" verdict -- a protocol redesign,
    //    outside the agenda programme, needing its own sponsor. Note also that
    //    [a,*) has no lazy analogue at all (BetaSatisfactionAInf is still
    //    eager on the merged path).
    fn once_infinite(
        self,
        time_stream: TimeStream<'scope, TDataTime>,
        attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions,
    ) -> MonitorReturn<'scope, TDataTime> {
        let mut obs_seq = ObservationSequence::init();
        // The summary of each input and the role of the data port, from where
        // the plan puts the LETPAST feedback; see the note on `once_finite`.
        let cycle = CycleInputs::new(
            CycleOperator::Once { starts_at_zero: interval.get_start() == 0 },
            InputSet::TIME.union(InputSet::ALPHA),
            options.cycle_ports(),
        );

        let mut results: HashMap<Valuation, Vec<TransmissionRange>> = HashMap::with_capacity_and_hasher(8, Default::default());
        let mut betas: HashMap<Vec<Constant>, Box<dyn OverlapFreeSequencesPast>> =
            HashMap::with_capacity_and_hasher(8, Default::default());

        let output_stream = self.past_binary_frontier(
            time_stream,
            Pipeline,
            Pipeline,
            "Once infinite",
            cycle.summary(Input::Data(Port::Alpha)),
            move |capability, _info| {
                let mut notifier = NotificatorWithMemory::init();
                // The owed-islands capability set, tail-only form: downgraded as
                // the LAST statement of every activation to the open tail at the
                // settled floor over BOTH inputs, or emptied once neither input
                // has a floor left. The old single capability advanced on the
                // TIME frontier alone and relied on retained message capabilities
                // for the data-driven emissions below the time floor -- exactly
                // the retainer/fallback machinery this deletes.
                let mut caps = timely::dataflow::operators::CapabilitySet::from_elem(
                    if interval.get_start() == 0 {
                        capability
                    } else {
                        capability.delayed(&TDataTime::open(1))
                    },
                );
                let mut highest_tp = 0;
                move |(time_input, time_frontier), (data_input, data_frontier), output| {
                    time_input.for_each_time(|time, data| {
                        if let Some((tp, _)) = time.time().bounds() {
                            notifier.register_time_point(tp);

                            highest_tp = max(highest_tp, tp);
                            let ts = data.flat_map(|d| d.drain(..)).next().unwrap();
                            // Dating is needed unconditionally now: the owed-hull
                            // dilation translates island bounds through obs_seq
                            // even for `[0, b]` windows, which previously skipped
                            // the insert.
                            obs_seq.insert(tp, ts);

                            betas.iter_mut().for_each(|(tuple, beta)| {
                                let vals = beta.update(&mut obs_seq, tp..tp);
                                if !vals.is_empty() {
                                    ranges_to_result(tuple.clone(), vals, &mut results);
                                }
                            });
                        }
                    });

                    data_input.for_each_time(|time, data| {
                        if let Some((tp, _)) = time.time().bounds() {
                            // An arrival on a port kept out of the owed set mints
                            // what it can cause for this activation's emissions
                            // (see `CycleInputs::mint`); the downgrade at the end
                            // of the activation drops the mint again.
                            if let Some(cap) = cycle.mint(Port::Alpha, &time) {
                                caps.insert(cap);
                            }
                            notifier.register_time_point(tp);
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                if !betas.contains_key(&tuple) {
                                    betas.insert(
                                        tuple.clone(),
                                        init_overlap_free_past_once(interval),
                                    );
                                }

                                let beta = betas.get_mut(&tuple).unwrap();

                                // unify by removing get_last and first
                                let (insert_tp, _) = get_first_and_last(&sats);

                                beta.set_max_tp(max(highest_tp, get_last_elem(&sats)));
                                let vals = beta.insert_beta(insert_tp, &mut obs_seq);
                                if !vals.is_empty() {
                                    ranges_to_result(tuple, vals, &mut results);
                                }
                            }
                        }
                    });

                    if !results.is_empty() {
                        let lowest_tp =
                            results.iter().map(|(_, vec)| vec[0].start()).min().unwrap();
                        let highest_tp = results
                            .iter()
                            .flat_map(|(_, v)| v.iter())
                            .map(|r| r.end())
                            .max()
                            .unwrap();
                        let send_result = results
                            .drain()
                            .collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();

                        // Partitioned emission: with a multi-island owed set a
                        // batch spanning two islands has no single covering
                        // element, so each part mints from its own island.
                        let _ = (lowest_tp, highest_tp);
                        for (emit_cap, mut part) in
                            crate::types::emit_cover_partitioned(&caps, send_result)
                        {
                            output.session(&emit_cap).give_container(&mut part);
                        }
                    }

                    // Downgrade after every emission of this activation to the
                    // owed HULLS: the dilated claims of the inputs' live
                    // stretches plus the open tail, so gaps pass THROUGH this
                    // operator instead of
                    // collapsing at its tail. The tail leaves out a data port
                    // the owed set does not cover (`CycleInputs`): on the
                    // LETPAST cycle a tail waiting on the loop's own output
                    // deadlocks the loop. Its arrivals are covered by the
                    // mints in the data input block. Off the cycle, with a
                    // window starting at 1 or later, the data port joins the
                    // tail, so the owed set covers every arrival and no mint is
                    // needed: that is what makes the `Never` summary safe.
                    let ports = [data_frontier.frontier()];
                    crate::types::downgrade_owed_hulls(
                        &mut caps,
                        owed_hulls(
                            time_frontier.frontier(),
                            cycle.tail_ports(&ports),
                            cycle.claim_ports(&ports),
                            &mut obs_seq,
                            &interval,
                        ),
                    );
                }
            },
        );

        (attrs.clone(), output_stream)
    }

    fn once_agg(
        self,
        time_stream: TimeStream<'scope, TDataTime>,
        attrs: &Vec<String>,
        interval: TimeInterval,
        _options: OperatorOptions,
        agg_f: AggFunc,
        result_var: String,
        term: String,
        group_by: Vec<String>,
    ) -> MonitorReturn<'scope, TDataTime> {
        let mut obs_seq = ObservationSequence::init();

        let group_by_indices = get_group_by_indices(&attrs, &group_by);
        let term_index = get_term_index(&attrs, term.clone()).unwrap();
        let mut aggreg: HashMap<Valuation, GroupAggregationSeqs> = HashMap::default();

        let mut results: HashMap<Valuation, Vec<TransmissionRange>> = HashMap::with_capacity_and_hasher(8, Default::default());
        let mut betas: HashMap<Vec<Constant>, Box<dyn OverlapFreeSequencesPast>> =
            HashMap::with_capacity_and_hasher(8, Default::default());
        // EXPIRY AGENDA: EXCLUDED (Wave 3, by measurement). This operator bumps
        // every receiving key's ceiling to the GLOBAL highest_tp via
        // `set_max_tp(max(highest_tp, ...))` below, so the agenda's band
        // predicate (`lower > max_tp`) is VACUOUS by construction: instrumented
        // on Nokia 250K it skipped 0 keys out of 235,216,840 key-visits, and the
        // index maintenance alone made the operator 2.7x SLOWER (22.6s -> 61.8s).
        // The plain `once_finite` has no such call, which is exactly why the same
        // agenda wins 44x there on identical data. Re-open only if the
        // set_max_tp(highest_tp) contract changes. Sibling agg operators without
        // that call DO benefit and keep their agendas (since_agg 6.9x,
        // eventually_agg 1.17x measured).
        // Groups that a time walk inserted into without merging (see insert_unmerged).
        let mut unmerged_groups: Vec<Valuation> = Vec::new();

        let relevant_range_fn = if interval.is_infinite() {
            once_relevant_range_0_a_inf_special
        } else {
            if interval.get_start() == 0 {
                once_relevant_range_0_b_special
            } else {
                once_relevant_range_a_b_special
            }
        };
        let truncation_fn = if interval.is_infinite() {
            get_first
        } else {
            flatten_transmission_ranges
        };

        let mut new_attrs = split_keys(attrs.clone(), &group_by_indices).0;
        new_attrs.insert(0, result_var);

        let output_stream = self.binary_frontier(
            time_stream,
            Pipeline,
            Pipeline,
            "Once infinite",
            move |capability, _info| {
                let mut notifier = NotificatorWithMemory::init();
                // Clean-up through due windows, for finite windows only (see
                // once_due).
                let mut due = (!interval.is_infinite()).then(|| OnceDue::new(interval));
                let mut all = TimedView::new();
                // Owed-islands capability set (aggregation plane). The
                // old single `cap` was advanced by `advance_held_tp` to a scalar
                // and stamped every batch at its MINIMUM, so this operator's
                // output frontier could not carry a gap however much its release
                // side had learned. The owed set publishes the hulls instead and
                // each batch mints a covering stamp per island.
                let mut caps =
                    timely::dataflow::operators::CapabilitySet::from_elem(capability);
                let mut highest_tp = 0;

                move |(data_input, data_frontier), (time_input, time_frontier), output| {
                    time_input.for_each_time(|time, data| {
                        if let Some(due) = due.as_mut() {
                            due.register_time(time.time());
                        }
                        if let Some((tp, _)) = time.time().bounds() {
                            notifier.register_time_point(tp);
                            highest_tp = max(highest_tp, tp);
                            let ts = data.flat_map(|d| d.drain(..)).next().unwrap();
                            obs_seq.insert(tp, ts);

                            // A bounded window: the date also bounds the undated time
                            // points next to it, and their betas can be placed now.
                            if let Some(relevant_range) = relevant_range_fn(ts, interval.clone(), &mut obs_seq, tp)
                                .map(|range| {
                                    if interval.is_infinite() {
                                        range
                                    } else {
                                        with_undated_neighbours(range, tp, &obs_seq)
                                    }
                                })
                            {
                                betas.iter_mut().for_each(|(tuple, beta)| {
                                    let before = once_due::mark(beta.as_ref());
                                    let vals = beta.update(&mut obs_seq, relevant_range.clone());
                                    // Placing a parked beta can start a run ahead of the key's first.
                                    if let Some(due) = due.as_mut() {
                                        due.touched(tuple, before, beta.as_ref(), &mut obs_seq);
                                    }
                                    if !vals.is_empty() {
                                        let group = reorder_agg_attributes(tuple, &group_by_indices);
                                        let seqs = aggreg
                                            .entry(group.clone())
                                            .or_insert(GroupAggregationSeqs::init(agg_f));
                                        if seqs.insert_unmerged(tuple[term_index].clone(), vals) {
                                            unmerged_groups.push(group);
                                        }
                                    }
                                });
                                // Every key of a group adds its term in this walk: merge each
                                // touched group once, not after every key.
                                for group in unmerged_groups.drain(..) {
                                    aggreg.get_mut(&group).unwrap().merge_pending();
                                }
                            }
                            // A date can make window ends known.
                            if let Some(due) = due.as_mut() {
                                due.dated(ts, &mut betas, &mut obs_seq);
                            }
                        }
                    });

                    data_input.for_each_time(|time, data| {
                        if let Some(due) = due.as_mut() {
                            due.register_time(time.time());
                        }
                        if let Some((_, _)) = time.time().bounds() {
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                let is_new = !betas.contains_key(&tuple);
                                if is_new {
                                    betas.insert(
                                        tuple.clone(),
                                        init_overlap_free_past_once(interval),
                                    );
                                }

                                let beta = betas.get_mut(&tuple).unwrap();
                                beta.set_max_tp(max(highest_tp, get_last_elem(&sats)));
                                let before = once_due::mark(beta.as_ref());
                                let vals = truncation_fn(sats)
                                    .into_iter()
                                    .flat_map(|tp| beta.insert_beta(tp, &mut obs_seq))
                                    .collect::<Vec<Range<usize>>>();
                                if let Some(due) = due.as_mut() {
                                    if is_new {
                                        due.file(tuple.clone(), beta.as_ref(), &mut obs_seq);
                                    } else {
                                        // An older beta can arrive after the key was filed.
                                        due.touched(&tuple, before, beta.as_ref(), &mut obs_seq);
                                    }
                                }


                                if !vals.is_empty() {
                                    aggreg
                                        .entry(reorder_agg_attributes(&tuple, &group_by_indices))
                                        .or_insert(GroupAggregationSeqs::init(agg_f))
                                        .insert(tuple[term_index].clone(), vals);
                                }
                            }
                        }
                    });

                    // ISLANDS-AWARE RELEASE (aggregation plane). The
                    // scalar pass below drains the settled PREFIX. On a gapped
                    // input the settled set also has regions ABOVE the straggler
                    // whose aggregates are already final, and a prefix drain
                    // cannot reach them -- which is why this operator was the
                    // last place a gap died.
                    //
                    // An aggregate parked at position p is final when its whole
                    // WINDOW is settled, not when p is: the EROSION dual of the
                    // dilation the hulls use. Over a settled region [s, e] the
                    // releasable positions are [p0, e], where p0 is the first
                    // position whose window lies above the live tp s - 1, i.e.
                    // the first p with ts(p) > ts(s - 1) + window_end.
                    //
                    // The anchor must be the one `owed_hulls` dilates from, or
                    // a position is neither released here nor claimed there.
                    // The hull bounds the island ending at s - 1 by that tp's
                    // OWN date once it is delivered (b6ae9908), so the erosion
                    // anchors there too. Anchored at ts(s), as before, the
                    // positions with ts(s - 1) + window_end < ts(p) <= ts(s) +
                    // window_end stayed parked outside every claim, and the
                    // parked-state floor below only checks the LOWEST parked
                    // position: the capability set dropped them and their
                    // final release was discarded (observed: CNT ONCE[0,4]
                    // behind a straggler at tp 0 lost every verdict at tp 5).
                    // While s - 1 is undated the hull falls back to the first
                    // resolved tp above the island, which is s, and so does
                    // this anchor.
                    //
                    // Purely ADDITIVE: it releases only what the scalar pass
                    // cannot reach, and leaves `released_up_to` to that pass
                    // (`release_range` advances it only on a prefix release).
                    // An infinite window reaches back forever, so nothing above
                    // a live time-point is ever final and the whole pass is
                    // skipped -- the same reason `once_infinite` publishes no
                    // bounded claims.
                    // One reading of the time and data frontiers, for this
                    // erosion and the due pass below (finite windows only) and
                    // the prefix release (every window). The erosion's cut has
                    // no end of stream.
                    let ports = [data_frontier.frontier()];
                    all.reread(Frontiers { time: time_frontier.frontier(), data: &ports }, InputSet::ALPHA);
                    if !interval.is_infinite() {
                        for Run { lo: stretch_lo, hi: stretch_hi } in all.cut(EOS_UNBOUNDED).settled_stretches() {
                            let Some(ts_lo) = erosion_anchor_ts(&mut obs_seq, stretch_lo) else {
                                continue;
                            };
                            let bound = ts_lo
                                .saturating_add(interval.get_raw_end())
                                .saturating_add(1);
                            let InfinityIntervalsReturn::Literal(first) =
                                obs_seq.associated_lower_bound_ts(bound)
                            else {
                                continue;
                            };
                            let first = first.max(stretch_lo);
                            if first <= stretch_hi {
                                aggreg.retain(|tup, agg| {
                                    CleanUp::Keep
                                        == agg.release_range(
                                            first,
                                            stretch_hi,
                                            tup.clone(),
                                            &mut results,
                                        )
                                });
                            }
                        }
                    }

                    if let Some(tp) = notifier.highest_tp(all.prefix(TopRule::Block)) {
                        aggreg.retain(|tup, agg| {
                            CleanUp::Keep == agg.release(tp, tup.clone(), &mut results)
                        });

                    }

                    // One emission for BOTH release passes. There used to be two,
                    // because the scalar pass emitted before its own
                    // `advance_held_tp` and the islands pass had to emit after;
                    // with the advance replaced by the end-of-activation
                    // downgrade there is no ordering constraint left.
                    //
                    // Partitioned: a batch spanning two islands has no single
                    // covering element, so each part mints from its own.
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

                    // GC only for finite intervals: an infinite Once must keep its earliest
                    // satisfactions and their obs_seq entries live forever (mirrors
                    // once_infinite, which runs no state cleaner). A key is cleaned
                    // once its due window is settled, a live island below it holding
                    // nothing back; the history prune keeps every date the release
                    // passes and the owed hulls above read (see once_due). `all`
                    // was read before the erosion: `due` is set exactly for a
                    // finite window.
                    if let Some(due) = due.as_mut() {
                        due.clean(&all, &mut betas, None, &mut obs_seq);
                    }

                    // Publish the owed HULLS as the last statement of the
                    // activation. This replaces both the scalar `advance_held_tp`
                    // and the explicit end-of-stream `cap = None`: with every
                    // input drained the hulls are empty and the set empties
                    // itself, closing the output frontier.
                    //
                    // No separate floor for PARKED aggregates is needed, and that
                    // is a property worth stating: an aggregate is parked exactly
                    // because its window overlaps a live time-point, so it sits
                    // either above the tail or inside the dilation of the island
                    // that blocks it -- which is what the hull claims already
                    // cover. `lowest_pending_tp` documents the invariant ("must
                    // never downgrade past this position"), so it is asserted
                    // rather than assumed: the earlier island-clamp bug in
                    // `owed_hulls` was exactly this kind of silently-missing
                    // claim.
                    let owed = owed_hulls(
                        time_frontier.frontier(),
                        [data_frontier.frontier()].iter(),
                        std::iter::empty(),
                        &mut obs_seq,
                        &interval,
                    );
                    // PARKED-STATE FLOOR. The hulls describe what PENDING INPUT
                    // can still cause; they do NOT describe what PARKED state
                    // will still emit, and the two diverge the moment the input
                    // loses its open tail. Observed: with a straggler that never
                    // elapses, the frontier becomes `{TimePoint(0)}` alone, the
                    // hulls become `[Interval(0,5)]` (the correct dilation of
                    // that island), and the aggregates parked at tps 6..299 lost
                    // their capability -- their later flush was then dropped by
                    // the covering emission, silently in release, in about a
                    // quarter of runs at 4 workers.
                    //
                    // This is the invariant `lowest_pending_tp` documents, and it
                    // needs enforcing rather than asserting. The settled stretches
                    // cover a drained input too, so the release above
                    // normally drains everything releasable first and whatever
                    // stays parked is blocked by an island and already inside its
                    // claim. The floor is the guard for when it is not: an OPEN
                    // element at the lowest parked position, which costs
                    // downstream progress but only in that case, and never drops
                    // a verdict. The debug assertion says how often the guard is
                    // actually load-bearing.
                    let mut owed = owed;
                    if let Some(pending) =
                        aggreg.values().filter_map(|a| a.lowest_pending_tp()).min()
                    {
                        let covered = owed.0.iter().chain(owed.1.iter()).any(|el| {
                            el.bounds()
                                .is_some_and(|(lo, hi)| lo <= pending && pending <= hi)
                        });
                        if !covered {
                            owed.0.push(crate::types::TDataTime::open(pending));
                        }
                    }
                    crate::types::downgrade_owed_hulls(&mut caps, owed);
                }
            },
        );

        (new_attrs, output_stream)
    }

    fn once_agg_let_past(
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

        let group_by_indices = get_group_by_indices(&attrs, &group_by);
        let term_index = get_term_index(&attrs, term.clone()).unwrap();
        let mut aggreg: HashMap<Valuation, GroupAggregationSeqs> = HashMap::default();

        let mut results: HashMap<Valuation, Vec<TransmissionRange>> = HashMap::with_capacity_and_hasher(8, Default::default());
        let mut betas: HashMap<Vec<Constant>, Box<dyn OverlapFreeSequencesPast>> =
            HashMap::with_capacity_and_hasher(8, Default::default());
        // EXPIRY AGENDA: EXCLUDED (Wave 3, by measurement). This operator bumps
        // every receiving key's ceiling to the GLOBAL highest_tp via
        // `set_max_tp(max(highest_tp, ...))` below, so the agenda's band
        // predicate (`lower > max_tp`) is VACUOUS by construction: instrumented
        // on Nokia 250K it skipped 0 keys out of 235,216,840 key-visits, and the
        // index maintenance alone made the operator 2.7x SLOWER (22.6s -> 61.8s).
        // The plain `once_finite` has no such call, which is exactly why the same
        // agenda wins 44x there on identical data. Re-open only if the
        // set_max_tp(highest_tp) contract changes. Sibling agg operators without
        // that call DO benefit and keep their agendas (since_agg 6.9x,
        // eventually_agg 1.17x measured).

        let relevant_range_fn = if interval.is_infinite() {
            once_relevant_range_0_a_inf_special
        } else {
            if interval.get_start() == 0 {
                once_relevant_range_0_b_special
            } else {
                once_relevant_range_a_b_special
            }
        };
        let truncation_fn = if interval.is_infinite() {
            get_first
        } else {
            flatten_transmission_ranges
        };
        // The time input is safe; the data port carries the feedback (the
        // constructor builds this operator only then). Its summary and role
        // follow from where the window starts.
        let mut cycle = CycleInputs::new(
            CycleOperator::OnceAggregation { starts_at_zero: interval.get_start() == 0 },
            InputSet::TIME.union(InputSet::ALPHA),
            options.cycle_ports(),
        );

        let mut new_attrs = split_keys(attrs.clone(), &group_by_indices).0;
        new_attrs.insert(0, result_var);

        let output_stream = self.past_binary_frontier(
            time_stream,
            Pipeline,
            Pipeline,
            "Once infinite",
            cycle.summary(Input::Data(Port::Alpha)),
            |capability, _info| {
                let mut notifier = NotificatorWithMemory::init();
                let mut state_cleaner = TemporalStateCleanerSpecial::init(
                    options.get_past_temporal_clean_up(),
                    options.get_clean_up_step(),
                );
                // The owed-islands capability set: per-activation islands
                // minted at arrival on the feedback-capable input, plus an open
                // tail over the deadlock-safe inputs that FREEZES (never
                // empties) once those drain, until the all-inputs EOS. Each arm
                // is pinned by a traced teardown and a refuted alternative; see
                // downgrade_owed_letpast.
                let mut caps = timely::dataflow::operators::CapabilitySet::from_elem(
                    if interval.get_start() == 0 {
                        capability
                    } else {
                        capability.delayed(&TDataTime::open(1))
                    },
                );
                let mut highest_tp = 0;
                // The time and data frontiers, read once per activation.
                let mut all = TimedView::new();

                move |(time_input, time_frontier), (data_input, data_frontier), output| {
                    // What this operator has published, before this
                    // activation's arrivals mint (`CycleInputs::loop_busy`).
                    let published = published_floor(&caps);
                    time_input.for_each_time(|time, data| {
                        state_cleaner.register_time(time.time().clone());
                        if let Some((tp, _)) = time.time().bounds() {
                            // End-of-stream flush needs the highest registered tp
                            // (see since_agg): unregistered => releases up to 0 only.
                            notifier.register_time_point(tp);

                            highest_tp = max(highest_tp, tp);
                            let ts = data.flat_map(|d| d.drain(..)).next().unwrap();
                            obs_seq.insert(tp, ts);

                            if let Some(relevant_range) =
                                relevant_range_fn(ts, interval.clone(), &mut obs_seq, tp)
                            {
                                betas.iter_mut().for_each(|(tuple, beta)| {
                                    let (old_min, old_max, old_n) = beta.min_max_len();
                                    let vals = beta.update(&mut obs_seq, relevant_range.clone());
                                    let (new_min, new_max, new_n) = beta.min_max_len();
                                    state_cleaner.update_range(
                                        old_min, old_max, new_min, new_max, old_n, new_n,
                                    );
                                    if !vals.is_empty() {
                                        aggreg
                                            .entry(reorder_agg_attributes(tuple, &group_by_indices))
                                            .or_insert(GroupAggregationSeqs::init(agg_f))
                                            .insert(tuple[term_index].clone(), vals);
                                    }
                                });
                            }
                        }
                    });

                    data_input.for_each_time(|time, data| {
                        state_cleaner.register_time(time.time().clone());
                        if let Some((_tp, _)) = time.time().bounds() {
                            // An arrival on a feedback port mints what it can
                            // cause for this activation's emissions (see
                            // `CycleInputs::mint`). Dropped at the downgrade: a
                            // mint kept beyond its activation holds the loop's
                            // floor, which holds the release floor, which is the
                            // only thing that would retire it.
                            if let Some(cap) = cycle.mint(Port::Alpha, &time) {
                                caps.insert(cap);
                            }
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                if !betas.contains_key(&tuple) {
                                    betas.insert(
                                        tuple.clone(),
                                        init_overlap_free_past_once(interval),
                                    );
                                }

                                let beta = betas.get_mut(&tuple).unwrap();
                                beta.set_max_tp(max(highest_tp, get_last_elem(&sats)));
                                let (old_min, old_max, old_n) = beta.min_max_len();
                                let vals = truncation_fn(sats)
                                    .into_iter()
                                    .flat_map(|tp| beta.insert_beta(tp, &mut obs_seq))
                                    .collect::<Vec<Range<usize>>>();

                                let (new_min, new_max, new_n) = beta.min_max_len();
                                state_cleaner
                                    .update_range(old_min, old_max, new_min, new_max, old_n, new_n);


                                if !vals.is_empty() {
                                    aggreg
                                        .entry(reorder_agg_attributes(&tuple, &group_by_indices))
                                        .or_insert(GroupAggregationSeqs::init(agg_f))
                                        .insert(tuple[term_index].clone(), vals);
                                }
                            }
                        }
                    });

                    // ISLANDS-AWARE RELEASE, the same erosion as the
                    // non-LETPAST aggregations: an aggregate at position p is
                    // final when its whole WINDOW is settled, not when p is, so
                    // over a settled region [s, e] the releasable positions are
                    // [p0, e] with p0 the first p having ts(p) > ts(s) +
                    // window_end. The anchor stays at ts(s), one step more
                    // conservative than `erosion_anchor_ts`: the floor published
                    // here is open from the lowest parked position, so a position
                    // left parked keeps its capability without a matching hull
                    // claim. Purely additive to the scalar pass below, and
                    // deliberately the ONLY half of the conversion done here:
                    // owed hulls would replace the capability handling, and this
                    // operator's `downgrade_owed_letpast` carries freeze-not-empty
                    // semantics that a hulls variant has to reproduce. Emission
                    // still goes through the single covering `emit_cover_from_set`
                    // whose owed set keeps an open tail, so the extra releases are
                    // covered by the existing clamp waiver.
                    // The deadlock-safe inputs' floor (a floor above the time
                    // domain's ceiling counts as drained), and QUIESCENCE,
                    // which only the end of input below reads: the safe inputs
                    // drained and nothing but this operator's own capability
                    // still to come on the cycle (`CycleInputs::loop_busy`).
                    // The feedback input's floor alone is no evidence that
                    // anything is settled (it holds this operator's own
                    // capability coming back), which is why the old
                    // all-inputs-drained test could never fire.
                    let ceiling = time_domain_ceiling(time_frontier.frontier(), || obs_seq.highest_resolved_tp());
                    let on_cycle = cycle.reads_feedback(Port::Alpha);
                    let ports = [data_frontier.frontier()];
                    let fr = Frontiers { time: time_frontier.frontier(), data: &ports };
                    cycle.reread(fr, published);
                    let safe_floor = cycle.safe().floor().filter(|v| ceiling.map_or(true, |c| *v <= c));
                    let quiescent = safe_floor.is_none() && !cycle.loop_busy();
                    let parked_before = aggreg
                        .values()
                        .filter_map(|a| a.lowest_pending_tp())
                        .min();

                    // the erosion's cut has no end of stream
                    all.reread(fr, InputSet::ALPHA);
                    if !interval.is_infinite() && !on_cycle {
                        for Run { lo: stretch_lo, hi: stretch_hi } in all.cut(EOS_UNBOUNDED).settled_stretches() {
                            let Some(ts_lo) = resolved_ts(&mut obs_seq, stretch_lo) else {
                                continue;
                            };
                            let bound = ts_lo
                                .saturating_add(interval.get_raw_end())
                                .saturating_add(1);
                            let InfinityIntervalsReturn::Literal(first) =
                                obs_seq.associated_lower_bound_ts(bound)
                            else {
                                continue;
                            };
                            let first = first.max(stretch_lo);
                            if first <= stretch_hi {
                                aggreg.retain(|tup, agg| {
                                    CleanUp::Keep
                                        == agg.release_range(
                                            first,
                                            stretch_hi,
                                            tup.clone(),
                                            &mut results,
                                        )
                                });
                            }
                        }
                    }

                    // RELEASE ON THE CYCLE. An aggregate is final once
                    // emitted, and rec converges at p only after every round
                    // that contributes to p has landed, which the scalar
                    // prefix of the inputs does not report (it is pinned by
                    // this operator's own capability coming back), so the
                    // eager paths would publish a partly converged count. The
                    // gate releases the lowest parked position alone, once
                    // the safe inputs are drained and nothing still to come
                    // on the cycle lies at a time point it reads; a window
                    // starting at 0 reads its operand at that position
                    // itself (`CycleInputs::release_gate`).
                    let gate = if on_cycle {
                        cycle.release_gate(safe_floor.is_none(), parked_before)
                    } else {
                        all.prefix(TopRule::Block)
                    };
                    if let Some(tp) = notifier.highest_tp(gate) {
                        aggreg.retain(|tup, agg| {
                            CleanUp::Keep == agg.release(tp, tup.clone(), &mut results)
                        });

                        if !results.is_empty() {
                            let lowest_tp =
                                results.iter().map(|(_, vec)| vec[0].start()).min().unwrap();
                            let highest_tp = results
                                .iter()
                                .flat_map(|(_, v)| v.iter())
                                .map(|r| r.end())
                                .max()
                                .unwrap();
                            let mut send_result = results
                                .drain()
                                .collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                            // Emission from the owed set: an arrival-minted
                            // island mints a re-surfaced round's tp EXACTLY when
                            // it can; otherwise emit_from_set clamps to the tail,
                            // which is the old `.max(floor)` terminal-emission
                            // waiver, unchanged.
                            if let Some(emit_cap) = crate::types::emit_cover_from_set(&caps, lowest_tp, highest_tp) {
                                output.session(&emit_cap).give_container(&mut send_result);
                            } else {
                                debug_assert!(false, "once_agg_let_past: emission from an empty owed set");
                            }
                        }
                    }

                    // GC only for finite intervals: an infinite Once must keep its earliest
                    // satisfactions and their obs_seq entries live forever (mirrors
                    // once_infinite, which runs no state cleaner).
                    if !interval.is_infinite() {
                        if let Some(tp) = state_cleaner.highest_tp_to_clean_up_past(all.prefix(TopRule::AsZero)) {
                            betas.retain(|_, beta| {
                                CleanUp::Keep == beta.clean_up(tp, &mut obs_seq, &mut state_cleaner)
                            });
                            if let InfinityIntervalsReturn::Literal(frontier_ts) =
                                obs_seq.associated_interval_tp(tp)
                            {
                                if frontier_ts > interval.get_raw_end() {
                                    obs_seq.clean_up_ts(frontier_ts - (interval.get_raw_end() + 1));
                                }
                            }
                            state_cleaner.dynamic_adapting();
                        }
                    }

                    // Tail over the time input only (the data input can carry
                    // the LETPAST feedback). Freeze-not-empty once time drains;
                    // empty at the both-inputs EOS. See since_agg_let_past.
                    // Sampled AFTER the release: sampling before leaves a
                    // stale value on the very activation that drained the set.
                    let parked_after = aggreg
                        .values()
                        .filter_map(|a| a.lowest_pending_tp())
                        .min();
                    crate::types::downgrade_owed_letpast(
                        &mut caps,
                        // The honest lowest unreleased position replaces the
                        // freeze: publishing it raises the cycle's floor, which
                        // lets the release gate retire the next one.
                        // MINIMUM, not `or`. `or` consulted the parked
                        // position only when the time side had already drained,
                        // so while `safe_floor` was Some the published floor
                        // walked straight past positions this operator had not
                        // released yet -- release on the cycle waits for the
                        // safe inputs to drain, so almost everything is
                        // unreleased for almost the whole run. `cover_target`
                        // then found no element covering the emission and fell
                        // back to its clamp, relabelling a tp-2 verdict as tp
                        // 23. That
                        // waiver is sound only "when the stream's consumers are
                        // terminal", and on a LETPAST cycle they are not: the
                        // relabelled batch reached a `prev` with a `By(1)`
                        // summary, which derived a time below its own capability
                        // and aborted the worker inside timely.
                        //
                        // Taking the minimum is the PARKED-STATE FLOOR the
                        // non-cycle twins already apply (`once_finite`,
                        // `since_finite`): never declare settled what is still
                        // owed. It cannot stall teardown, because `eos` below
                        // independently requires `parked_after.is_none()`.
                        safe_floor.into_iter().chain(parked_after).min(),
                        all.at_top() || (quiescent && parked_after.is_none() && results.is_empty()),
                    );
                }
            },
        );

        (new_attrs, output_stream)
    }

    fn neg_since(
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
        let mut alphas: HashMap<Vec<Constant>, Box<dyn operators::data_structures::overlap_free_partial_sequences::past_neg_since::overlap_free_partial_sequence::OverlapFreePartialSequencesPast>> = HashMap::with_capacity_and_hasher(8, Default::default());
        // Expiry agenda: keys with a PENDING subscriber (an unresolved B trigger),
        // keyed by (min_tp = earliest pending tp, key). The per-frontier sweep must
        // resolve exactly the keys the old scan did -- those with
        // min_tp().unwrap_or(0) <= frontier -- but a key with NO pending subscriber
        // (min_tp None) emits nothing from compute_sats, so it can be left out of
        // the index and skipped, verdict-neutrally. min_tp is over the subscribers,
        // so it only moves on insert_beta and compute_sats; insert_alpha never
        // touches the index. Turns the O(all keys) scan into O(hot keys).
        let mut key_index: BTreeSet<(usize, Vec<Constant>)> = BTreeSet::new();
        // Keys whose agenda slot moved during a visit (see the agenda loop).
        let mut moved_slots: Vec<(usize, Vec<Constant>, Option<usize>)> = Vec::new();
        let mut obs_seq: ObservationSequence = ObservationSequence::init();
        // [a,b] and [a,*): resolving a pending beta can move a run's lowest
        // output down, and with it the key's due window.
        let lowers = interval.get_start() > 0;
        let mut emitted: Vec<Valuation> = Vec::new();
        let mut results: HashMap<Valuation, Vec<TransmissionRange>> = HashMap::with_capacity_and_hasher(8, Default::default());

        let mut max_tp: Option<usize> = None;

        // The summary of each input and the role of each port, from where the
        // plan puts the LETPAST feedback; see the note on `once_finite`. Off
        // the cycle, with a window starting at 1 or later, every input joins
        // the owed open tail, which covers each arrival and makes the `Never`
        // summary safe. On it, a right operand that reads the feedback is kept
        // out of the tail, since a tail waiting on the loop's own output is a
        // deadlock (the owed floor becomes the minimum of the time input, the
        // left operand and this operator's own output raised by `By(1)`, and
        // can never advance); its arrivals mint instead. A left operand on the
        // cycle is read negated and stays in the tail: its settledness decides
        // which verdicts can be given.
        let cycle = CycleInputs::new(
            CycleOperator::NegSince { starts_at_zero: interval.get_start() == 0 },
            InputSet::ALL,
            options.cycle_ports(),
        );

        let output_stream = self.past_ternary_frontier(
            rhs_stream,
            time_stream,
            Pipeline,
            Pipeline,
            Pipeline,
            "Negative Since",
            cycle.summaries(),
            move |capability, _| {
                // The owed-islands capability set, hulls form: downgraded as
                // the LAST statement of every activation to the owed antichain of
                // `owed_hulls` over all THREE inputs. Every input joins the open
                // tail, so with nothing gapped the floor is the old settled floor
                // and the guarantee the old comment fought for (never advance
                // past outstanding betas) is preserved. Bounded islands
                // additionally become CLAIMS, so a gap passes through.
                // Clean-up: every key filed under its due window (since_due),
                // paced by one timestamp, since the sweep below walks every
                // pending beta at every activation.
                let mut due = SinceDue::swept(interval);
                let mut all = TimedView::new();
                // The lhs frontier alone, for the per-record sweep.
                let mut alpha = SettledView::new();
                let mut caps = timely::dataflow::operators::CapabilitySet::from_elem(
                    if interval.get_start() == 0 {
                        capability
                    } else {
                        capability.delayed(&TDataTime::open(1))
                    },
                );

                move |(time_input, time_frontier),
                      (lhs_input, lhs_frontier),
                      (rhs_input, rhs_frontier),
                      output| {
                    time_input.for_each_time(|time, data| {
                        due.register_time(time.time());
                        if let Some((tp, _)) = time.time().bounds() {
                            max_tp = if let Some(curr_max_tp) = max_tp {
                                Some(max(curr_max_tp, tp))
                            } else {
                                Some(tp)
                            };
                            let ts = data.flat_map(|d| d.drain(..)).next().unwrap();
                            if !(interval.is_infinite() && interval.get_start() == 0) {
                                obs_seq.insert(tp, ts);
                                // A window whose end waited for this date.
                                due.dated(ts, &mut alphas, &mut obs_seq);
                            }
                        }
                    });

                    lhs_input.for_each_time(|time, data| {
                        due.register_time(time.time());
                        if let Some((tp, _)) = time.time().bounds() {
                            max_tp = if let Some(curr_max_tp) = max_tp {
                                Some(max(curr_max_tp, tp))
                            } else {
                                Some(tp)
                            };
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                let is_new = !alphas.contains_key(&tuple);
                                if is_new {
                                    alphas.insert(
                                        tuple.clone(),
                                        init_overlap_free_partial_neg_since(interval),
                                    );
                                }

                                let pseq = alphas.get_mut(&tuple).unwrap();
                                let alpha_tps = flatten_transmission_ranges(sats);
                                alpha_tps.iter().for_each(|tp| {
                                    pseq.insert_alpha(*tp, &mut obs_seq);
                                });
                                // A new key is filed. An alpha ends every run
                                // below it, which is dead once it is settled: the
                                // key's window ends there at the latest.
                                if is_new {
                                    due.file(tuple.clone(), &pseq.due_state(None), &mut obs_seq);
                                } else if let Some(&first) = alpha_tps.first() {
                                    due.alpha_arrived(&tuple, &pseq.due_state(None), first, &mut obs_seq);
                                }
                            }
                        }
                    });

                    rhs_input.for_each_time(|time, data| {
                        due.register_time(time.time());
                        if let Some((tp, _)) = time.time().bounds() {
                            max_tp = if let Some(curr_max_tp) = max_tp {
                                Some(max(curr_max_tp, tp))
                            } else {
                                Some(tp)
                            };
                            // An arrival on a port kept out of the owed set mints
                            // what it can cause for this activation's emissions
                            // (see `CycleInputs::mint`); without the mint, keeping
                            // the port out of the tail would trade a deadlock for
                            // silent verdict loss. The downgrade at the end of the
                            // activation drops it again.
                            if let Some(cap) = cycle.mint(Port::Beta, &time) {
                                caps.insert(cap);
                            }
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                let key_assignments =
                                    split_keys_values(tuple.clone(), &rhs_index_location);
                                let is_new = !alphas.contains_key(&key_assignments);
                                if is_new {
                                    alphas.insert(
                                        key_assignments.clone(),
                                        init_overlap_free_partial_neg_since(interval),
                                    );
                                }

                                let pseq = alphas.get_mut(&key_assignments).unwrap();
                                let old_min = pseq.min_tp();
                                let vals = flatten_transmission_ranges(sats)
                                    .into_iter()
                                    .flat_map(|tp| {
                                        pseq.insert_beta(&tuple, tp, &mut obs_seq)
                                    })
                                    .collect::<Vec<Range<usize>>>();
                                // A new key is filed; a beta moves an existing
                                // key's window down by its own subscriber's items
                                // alone.
                                if is_new {
                                    due.file(key_assignments.clone(), &pseq.due_state(None), &mut obs_seq);
                                } else {
                                    due.lower(&key_assignments, &pseq.due_state(Some(&tuple)), &mut obs_seq);
                                }
                                // Keep the agenda in sync: a new subscriber can lower
                                // the key's earliest pending tp.
                                let new_min = pseq.min_tp();
                                if old_min != new_min {
                                    if let Some(om) = old_min {
                                        key_index.remove(&(om, key_assignments.clone()));
                                    }
                                    if let Some(nm) = new_min {
                                        key_index.insert((nm, key_assignments.clone()));
                                    }
                                }
                                if !vals.is_empty() {
                                    ranges_to_result(tuple, vals, &mut results);
                                }
                            }
                        }
                    });

                    // PER-RECORD sweep bound. The cut is the lhs frontier's
                    // settled set, and `compute_sats` asks it for a bound per
                    // satisfaction entry, relative to THAT entry's own evidence
                    // window (`(anchor, bound)`), so a gap holds back exactly
                    // the records whose window crosses it.
                    //
                    // The previous bound was per KEY, taken from the key's
                    // lowest anchor. That is what made bounded output claims
                    // unsound here: it deferred a whole key on account of one
                    // low anchor, including betas anchored far above the island,
                    // whose later emissions no island's window reach bounds
                    // (observed: `no mintable cover for [6,291]` against
                    // caps=[Interval(0,5)], 114 verdicts lost). With per-record
                    // deferral every held-back emission is bounded by its own
                    // island's dilation, which is exactly the condition the
                    // claim calculus needs, so the hulls below are sound.
                    //
                    // A frontier `{open(f)}` cuts as the pre-gap scalar bound
                    // exactly, so an ungapped frontier reproduces the old bound
                    // for every entry by construction rather than by
                    // measurement. The eos is fed by all three inputs.
                    alpha.reread([lhs_frontier.frontier()]);
                    let cut = alpha.cut(max_tp.unwrap_or(0) + 1);

                    // Resolve only the HOT keys via the agenda instead of
                    // scanning every alpha. Keys with no pending subscriber
                    // (min_tp None) are absent from the index and compute_sats
                    // would emit nothing for them, so skipping them is
                    // verdict-neutral. The selection bound is the tail, not the
                    // collapsed floor: a key anchored above a straggler island
                    // can still resolve. Per-record gating happens inside
                    // compute_sats; this is only the O(hot) selection.
                    //
                    // Most visits leave the key's slot as it was, so the index
                    // is walked in place and only the keys whose slot moved are
                    // refiled afterwards.
                    for (old_min, tuple) in
                        key_index.range(..(cut.scan_end().saturating_add(1), Vec::new()))
                    {
                        let Some(betas) = alphas.get_mut(tuple) else {
                            // Stale agenda entry: the clean-up dropped the key.
                            // The visits keep the index in step; drop it rather
                            // than aborting the worker if it ever is not.
                            moved_slots.push((*old_min, tuple.clone(), None));
                            continue;
                        };
                        for (tup, vals) in betas.compute_sats(&cut, &mut obs_seq) {
                            if !vals.is_empty() {
                                if lowers {
                                    emitted.push(tup.clone());
                                }
                                ranges_to_result(tup, vals, &mut results);
                            }
                        }
                        // [a,b], [a,*): a run whose lowest output moved down
                        // moves the key's window with it.
                        for tup in emitted.drain(..) {
                            due.lower(tuple, &betas.due_state(Some(&tup)), &mut obs_seq);
                        }
                        // compute_sats does NOT advance min_tp (it is the
                        // smallest stored ANCHOR, not a resolution pointer; keys
                        // leave the agenda only through the clean-up), so this
                        // normally keeps the same slot; the clean-up's drain CAN
                        // move it.
                        let new_min = betas.min_tp();
                        if new_min != Some(*old_min) {
                            moved_slots.push((*old_min, tuple.clone(), new_min));
                        }
                    }
                    for (old_min, tuple, new_min) in moved_slots.drain(..) {
                        key_index.remove(&(old_min, tuple.clone()));
                        if let Some(nm) = new_min {
                            key_index.insert((nm, tuple));
                        }
                    }
                    #[cfg(debug_assertions)]
                    {
                        // Every agenda entry mirrors a live key whose current
                        // earliest pending tp equals the entry's slot.
                        for (slot, k) in key_index.iter() {
                            debug_assert_eq!(
                                alphas.get_mut(k).and_then(|a| a.min_tp()),
                                Some(*slot),
                                "neg_since key_index desync"
                            );
                        }
                    }

                    if !results.is_empty() {
                        let lowest_tp =
                            results.iter().map(|(_, vec)| vec[0].start()).min().unwrap();
                        let highest_tp = results
                            .iter()
                            .flat_map(|(_, v)| v.iter())
                            .map(|r| r.end())
                            .max()
                            .unwrap();
                        let send_result = results
                            .drain()
                            .collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();

                        // Partitioned emission: with a multi-island owed set a
                        // batch spanning two islands has no single covering
                        // element, so each part mints from its own island.
                        let _ = (lowest_tp, highest_tp);
                        for (emit_cap, mut part) in
                            crate::types::emit_cover_partitioned(&caps, send_result)
                        {
                            output.session(&emit_cap).give_container(&mut part);
                        }
                    }

                    // Clean-up, after the sweep has answered every pending beta
                    // it can: the keys whose due window the settled set of the
                    // inputs, the time input's included, covers. A visit drains
                    // subscribers and parked betas, which moves the key's
                    // earliest pending tp, and a removed key leaves the agenda:
                    // the visits keep the agenda in step per visited key.
                    // Keys with no pending subscriber stay OUT of the index by
                    // design.
                    let ports = [lhs_frontier.frontier(), rhs_frontier.frontier()];
                    all.reread(Frontiers { time: time_frontier.frontier(), data: &ports }, InputSet::DATA);
                    due.clean(&all, &mut alphas, Some(&mut key_index), &mut obs_seq);

                    // Last statement on purpose: every emission above minted
                    // from the pre-downgrade set. None (no floors anywhere)
                    // empties the set and closes the output frontier.
                    // Publish the owed HULLS. Off the cycle, with a window
                    // starting at 1 or later, NO input is left out of the open
                    // tail: this operator then parks no arrival mints, and its
                    // immediate beta emissions are covered precisely BY keeping
                    // the rhs floor in the tail. Every input therefore
                    // contributes guaranteed claims, and with no live stretch
                    // anywhere this is exactly the three-input settled floor. A
                    // port the owed set does not cover (`CycleInputs`)
                    // contributes bounded claims and no open floor; the arrival
                    // mints above carry what the tail no longer covers.
                    //
                    // Sound only because the sweep above defers PER RECORD: an
                    // emission held back by island [p,q] comes from an entry
                    // whose anchor is at or below q, so its timestamp is at most
                    // ts(q) and the dilation of [p,q] bounds it. Under the old
                    // per-key bound this failed, and the claims silently dropped
                    // verdicts at the emission.
                    crate::types::downgrade_owed_hulls(
                        &mut caps,
                        owed_hulls(
                            time_frontier.frontier(),
                            cycle.tail_ports(&ports),
                            cycle.claim_ports(&ports),
                            &mut obs_seq,
                            &interval,
                        ),
                    );
                }
            },
        );

        (rhs_attrs.clone(), output_stream)
    }
}

/// The time-domain ceiling as `owed_hulls` and the two LETPAST aggregations
/// read it before `progress::frontiers::time_domain_ceiling`, frozen: the
/// oracle of its test.
#[cfg(test)]
pub(crate) mod legacy {
    use crate::operators::data_structures::observation_sequence::ObservationSequence;
    use crate::types::TDataTime;

    pub(crate) fn time_domain_ceiling(
        time_frontier: timely::progress::frontier::AntichainRef<'_, TDataTime>,
        obs_seq: &ObservationSequence,
    ) -> Option<usize> {
        let mut pending_hi: Option<usize> = None;
        for (_, hi) in time_frontier.iter().filter_map(|el| el.bounds()) {
            if hi == usize::MAX {
                return None; // domain still open
            }
            pending_hi = Some(pending_hi.map_or(hi, |p: usize| p.max(hi)));
        }
        obs_seq
            .highest_resolved_tp()
            .into_iter()
            .chain(pending_hi)
            .max()
    }
}
