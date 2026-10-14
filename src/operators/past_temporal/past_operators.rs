use crate::types::FrontierScalar;
use std::cmp::max;
use crate::building_blocks::fast_hash::FastMap as HashMap;
use std::collections::BTreeSet;
use std::ops::Range;

use crate::building_blocks::progress_data_structures::frontiered_notificator_with_state::NotificatorWithMemory;
use crate::building_blocks::state_cleaner_data_structures::temporal_state_cleaner::{
    TemporalStateCleanerGeneral, TemporalStateCleanerSpecial,
};
use crate::dataflow_constructor::dataflow_constructor::{MonitorReturn, MonitorStream, TimeStream};
use crate::parser::formula_syntax_tree::{AggFunc, Constant};
use crate::timeunits::TimeInterval;
use crate::types::TDataTime::{TimePoint, Top};
use crate::types::{
    flatten_transmission_ranges, get_first, get_first_and_last, get_last_elem, OperatorOptions,
    TDataTime, TransmissionRange, Valuation,
};
use timely::dataflow::channels::pact::Pipeline;
use timely::dataflow::operators::{FrontierNotificator, Operator};
use timely::progress::{Antichain, Timestamp};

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
use crate::operators::past_temporal::past_shared_functionalities::{
    once_relevant_range_0_a_inf_special, once_relevant_range_0_b,
    once_relevant_range_0_b_special, once_relevant_range_a_b,
    once_relevant_range_a_b_special, relevant_range_since_a_b
};
use crate::operators::temporal_shared_functions::ranges_to_result;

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
/// The open part of the DATA frontier is deliberately ignored: waiting on the
/// data input's open tail is the LETPAST deadlock. Bounded data islands ARE
/// claimed. On a feedback input they mirror in-flight feedback messages and
/// exact capabilities upstream on the loop, which retire with them, but also
/// this operator's own bounded capabilities, reflected back unchanged through
/// the `By(0)` feedback edge. Their reach is therefore always taken from the
/// first resolved date ABOVE the island: a claim then ends strictly above its
/// island, no capability parents the claim of its own reflection, and nothing
/// pins teardown.
/// The highest time-point that can ever exist, when that is decidable.
///
/// `None` while the TIME frontier still carries an open element: new dates may
/// still arrive above everything seen. Once it does not, no stamp above the
/// surviving bounded time islands can be delivered, so the domain is closed
/// there. The time stream is broadcast, so this is worker-invariant.
fn time_domain_ceiling(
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

fn owed_hulls(
    time_frontier: timely::progress::frontier::AntichainRef<'_, TDataTime>,
    tail_frontiers: &[timely::progress::frontier::AntichainRef<'_, TDataTime>],
    island_frontiers: &[timely::progress::frontier::AntichainRef<'_, TDataTime>],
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
    let tail = std::iter::once(&time_frontier)
        .chain(tail_frontiers.iter())
        .flat_map(|f| f.iter())
        .filter_map(|el| el.bounds())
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

    // The TIME DOMAIN CEILING. The tail below folds the deadlock-safe data
    // inputs' open elements, and around a LETPAST cycle one of those is this
    // operator's own output shifted up by the guard's `By(1)`: publish
    // `open(f)`, it returns as `open(f+1)`, and the tail chases itself one tp
    // per activation without bound (measured: 1.9M `SETTLED` lines on a 24-tp
    // trace). A claim lying wholly above the ceiling is vacuous, because the
    // time input is the sole authority on which tps exist and a past operator
    // only emits at existing tps, so dropping it loses nothing and breaks the
    // recurrence.
    let ceiling: Option<usize> = time_domain_ceiling(time_frontier, obs_seq);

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
    // from the time input and the tail-joining data inputs: they can only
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
            .iter()
            .flat_map(|f| f.iter())
            .filter_map(|el| el.bounds())
            .filter(|(_, hi)| *hi != usize::MAX)
            .map(|(a, b)| (a, b, true)),
    );
    islands.extend(
        island_frontiers
            .iter()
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
        // Hot-key index (expiry agenda). I1: exactly the keys of `alphas`,
        // each in exactly one slot, at slot value == its current
        // agenda_edge(). tp/seq axis only; non-destructive queries; no ts
        // anywhere (time events regress in ts).
        let mut key_index: BTreeSet<(usize, Vec<Constant>)> = BTreeSet::new();
        let mut hot_scratch: Vec<(usize, Vec<Constant>)> = Vec::new();
        // I2 (superset): contains every alphas key whose per-key RangeStats
        // is empty (num_ranges == 0), pending its watchlist seeding.
        let mut unseeded: std::collections::HashSet<Vec<Constant>> =
            std::collections::HashSet::new();
        let mut obs_seq = ObservationSequence::init();
        let relevant_range = if interval.get_start() == 0 {
            once_relevant_range_0_b
        } else {
            relevant_range_since_a_b
        };

        let mut results: HashMap<Valuation, Vec<TransmissionRange>> = HashMap::with_capacity_and_hasher(8, Default::default());

        let off_set = if interval.get_start() == 0 {
            0usize
        } else {
            1usize
        };
        // PER-EDGE SUMMARY (OPEN ISSUE 2); see the long note on `once_finite`.
        // `By(1)` is the tightest SOUND static summary for a `[a>=1, b]` window
        // and is exactly what collapses gaps (`TimePoint(p)` -> `open(p+1)`).
        // Outside a cycle it is redundant, because the owed set already covers
        // every message that can still arrive, so `Never` hands the job to the
        // capability set. Inside a LETPAST cycle it is load-bearing: the tail
        // excludes the feedback input there, so the arrival mints must carry it
        // and the cycle needs a strictly advancing summary.
        let in_cycle = options.get_is_in_let_past();
        let covering_summary = interval.get_start() != 0 && !in_cycle;
        let summary = if interval.get_start() == 0 {
            crate::types::TpOffset::By(0)
        } else if in_cycle {
            crate::types::TpOffset::By(1)
        } else {
            crate::types::TpOffset::Never
        };

        let output_stream = self.past_ternary_frontier(
            rhs_stream,
            time_stream,
            Pipeline,
            Pipeline,
            Pipeline,
            "Since finite",
            summary,
            move |capability, _| {
                let mut state_cleaner = TemporalStateCleanerGeneral::init(
                    options.get_past_temporal_clean_up(),
                    options.get_clean_up_step(),
                    options.get_clean_up_threshold(),
                );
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
                        state_cleaner.register_time(time.time().clone());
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
                                    // a>0 T11 fallback / a=0 only-lower arm:
                                    // full rescan reproduced by construction;
                                    // the only skips are the structure's own
                                    // bail conditions (byte-identical work).
                                    alphas.iter_mut().for_each(|(tuple, alpha)| {
                                        if alpha.band_reject(lo, hi) {
                                            return;
                                        }
                                        let old_u = alpha.agenda_edge();
                                        let range = state_cleaner.get_mut(tuple);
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

                                // Per-key seed-repair (PO-S5): replay the
                                // sweep's seeding bracket for keys skipped
                                // while their RangeStats is empty. Argument-
                                // identical to the sweep's first bracket for
                                // a no-op key (old == new triple, seeds via
                                // update_range_general's num_ranges == 0
                                // branch). FastMap iteration is fixed-seed
                                // deterministic, so first_stats_triple picks
                                // the SAME subscriber the sweep would bracket
                                // first. Fallback if that determinism is ever
                                // lost: GC cadence drifts but stays emission-
                                // neutral (verdict_range_stats is trigger-
                                // only; clean_up safety comes from the
                                // frontier bounds) — PO-S10.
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
                        }
                    });

                    lhs_input.for_each_time(|time, data| {
                        state_cleaner.register_time(time.time().clone());
                        if let Some((_tp, _)) = time.time().bounds() {
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                let old_u = if !alphas.contains_key(&tuple) {
                                    state_cleaner.register_data(tuple.clone());
                                    alphas.insert(
                                        tuple.clone(),
                                        init_overlap_free_partial_since(interval),
                                    );
                                    // w1: brand-new key; stats stay empty
                                    // until a bracket or the watchlist seeds.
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
                        state_cleaner.register_time(time.time().clone());
                        if let Some((tp, _)) = time.time().bounds() {
                            // Mint-at-arrival: this input can carry the LETPAST
                            // feedback, so it is EXCLUDED from the tail (a tail
                            // waiting on the loop's own output deadlocks the
                            // loop). The message's capability still reaches its
                            // own time-points, so park an exact island for this
                            // activation's emissions; the end-of-activation
                            // downgrade drops it, exactly the envelope the old
                            // per-activation retainer provided.
                            // Under a `Never` summary nothing is mintable from
                            // a message capability, and nothing needs to be: this
                            // input joins the tail below, so the owed set already
                            // covers this arrival's reach.
                            if !covering_summary {
                            caps.insert(if off_set == 0 {
                                // By(0) connection: only the exact point is
                                // mintable. Safe: off_set = 0 cannot occur inside
                                // a LETPAST cycle (the recursion needs a
                                // strict-past guard), so this input's tail never
                                // drains mid-run and the island is belt-and-braces.
                                time.delayed(&TimePoint(tp), 0)
                            } else {
                                // Through By(off_set >= 1) the message legally
                                // mints an OPEN island, which is also the honest
                                // reach declaration: this message may cause output
                                // at tp+off_set and BEYOND (window reach). An
                                // exact island cannot carry a span: a batch
                                // covered by the UNION of exact islands but by no
                                // single one is honestly uncoverable and was
                                // silently DROPPED (the let_past_prev_almost_same_1
                                // verdict loss: batch [1,2] against islands
                                // {TimePoint(1), TimePoint(2)}). Open islands
                                // collapse to their minimum and cover any span.
                                // Same per-activation lifetime: dropped at the
                                // downgrade, so teardown is unaffected.
                                time.delayed(&crate::types::TDataTime::open(tp + off_set), 0)
                            });
                            }
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                let key_assignments =
                                    split_keys_values(tuple.clone(), &rhs_index_location);
                                let old_u = if !alphas.contains_key(&key_assignments) {
                                    state_cleaner.register_data(key_assignments.clone());
                                    alphas.insert(
                                        key_assignments.clone(),
                                        init_overlap_free_partial_since(interval),
                                    );
                                    unseeded.insert(key_assignments.clone());
                                    None
                                } else {
                                    Some(alphas.get(&key_assignments).unwrap().agenda_edge())
                                };

                                let pseq = alphas.get_mut(&key_assignments).unwrap();
                                let range = state_cleaner.get_mut(&key_assignments);
                                let vals = flatten_transmission_ranges(sats)
                                    .iter()
                                    .flat_map(|tp| {
                                        pseq.insert_beta(&tuple, *tp, &mut obs_seq, range)
                                    })
                                    .collect::<Vec<Range<usize>>>();
                                // Index maintenance (I1): insert_beta folds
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
                                    == inner_map.clean_up(
                                        frontier_tp,
                                        &mut obs_seq,
                                        state_cleaner.get_mut(a_key),
                                    )
                                {
                                    to_remove.push(a_key.clone());
                                }
                            }
                        }
                        for key in to_remove {
                            let _ = alphas.remove(&key);
                            state_cleaner.remove_data(&key);
                        }
                        // w2 (PO-S5d): reset-but-surviving keys have empty
                        // stats again; watchlist them for reseeding.
                        for k in to_clean.iter() {
                            if alphas.contains_key(k) {
                                unseeded.insert(k.clone());
                            }
                        }
                        // Index rebuild (I1 restore): clean_up edits bands
                        // per key; a wholesale rebuild from survivors absorbs
                        // every such edit.
                        key_index.clear();
                        for (tup, alpha) in alphas.iter() {
                            key_index.insert((alpha.agenda_edge(), tup.clone()));
                        }
                    }

                    // Downgrade after every emission of this activation. The
                    // open tail deliberately EXCLUDES the rhs: with
                    // `SINCE [a,b]`, a >= 1, the rhs is a strict-past guard and
                    // may carry the LETPAST feedback, and a tail waiting on the
                    // loop's own output deadlocks the loop (observed:
                    // let_past_prev_almost_same_1 spinning). Rhs bounded
                    // islands ARE claimed (they mirror in-flight messages and
                    // retire with them); rhs same-activation emissions are
                    // covered by the mint-at-arrival islands parked in the rhs
                    // input block. Publish the owed HULLS so gaps in any input
                    // pass THROUGH instead of collapsing at the tail; with no
                    // bounded islands this is exactly the old time+lhs tail.
                    crate::types::downgrade_owed_hulls(
                        &mut caps,
                        if covering_summary {
                            // No cycle: every data input joins the OPEN TAIL, so
                            // the owed set covers each arrival and no mint is
                            // needed. That is what makes `Never` safe here.
                            owed_hulls(
                                time_frontier.frontier(),
                                &[lhs_frontier.frontier(), rhs_frontier.frontier()],
                                &[],
                                &mut obs_seq,
                                &interval,
                            )
                        } else {
                            owed_hulls(
                                time_frontier.frontier(),
                                &[lhs_frontier.frontier()],
                                &[rhs_frontier.frontier()],
                                &mut obs_seq,
                                &interval,
                            )
                        },
                    );

                    #[cfg(debug_assertions)]
                    {
                        // Activation-end tripwires: I1 (index coherence) and
                        // I2 (empty-stats keys are watchlisted).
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


        let relevant_range = if interval.get_start() == 0 {
            once_relevant_range_0_b
        } else {
            once_relevant_range_a_b
        };
        let off_set = if interval.get_start() == 0 {
            0usize
        } else {
            1usize
        };
        // PER-EDGE SUMMARY (OPEN ISSUE 2); see the long note on `once_finite`.
        // `By(1)` is the tightest SOUND static summary for a `[a>=1, b]` window
        // and is exactly what collapses gaps (`TimePoint(p)` -> `open(p+1)`).
        // Outside a cycle it is redundant, because the owed set already covers
        // every message that can still arrive, so `Never` hands the job to the
        // capability set. Inside a LETPAST cycle it is load-bearing: the tail
        // excludes the feedback input there, so the arrival mints must carry it
        // and the cycle needs a strictly advancing summary.
        let in_cycle = options.get_is_in_let_past();
        let covering_summary = interval.get_start() != 0 && !in_cycle;
        let summary = if interval.get_start() == 0 {
            crate::types::TpOffset::By(0)
        } else if in_cycle {
            crate::types::TpOffset::By(1)
        } else {
            crate::types::TpOffset::Never
        };

        let output_stream = self.past_ternary_frontier(
            rhs_stream,
            time_stream,
            Pipeline,
            Pipeline,
            Pipeline,
            "Since infinite",
            summary,
            move |capability, _| {
                let mut state_cleaner = TemporalStateCleanerGeneral::init(
                    options.get_past_temporal_clean_up(),
                    options.get_clean_up_step(),
                    options.get_clean_up_threshold(),
                );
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
                        state_cleaner.register_time(time.time().clone());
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
                                        let range = state_cleaner.get_mut(tuple);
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
                        if let Some((_tp, _)) = time.time().bounds() {
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                if !alphas.contains_key(&tuple) {
                                    state_cleaner.register_data(tuple.clone());
                                    alphas.insert(
                                        tuple.clone(),
                                        init_overlap_free_partial_since(interval),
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
                            // Mint-at-arrival: this input can carry the LETPAST
                            // feedback, so it is EXCLUDED from the tail (a tail
                            // waiting on the loop's own output deadlocks the
                            // loop). The message's capability still reaches its
                            // own time-points, so park an exact island for this
                            // activation's emissions; the end-of-activation
                            // downgrade drops it, exactly the envelope the old
                            // per-activation retainer provided.
                            // Under a `Never` summary nothing is mintable from
                            // a message capability, and nothing needs to be: this
                            // input joins the tail below, so the owed set already
                            // covers this arrival's reach.
                            if !covering_summary {
                            caps.insert(if off_set == 0 {
                                // By(0) connection: only the exact point is
                                // mintable. Safe: off_set = 0 cannot occur inside
                                // a LETPAST cycle (the recursion needs a
                                // strict-past guard), so this input's tail never
                                // drains mid-run and the island is belt-and-braces.
                                time.delayed(&TimePoint(tp), 0)
                            } else {
                                // Through By(off_set >= 1) the message legally
                                // mints an OPEN island, which is also the honest
                                // reach declaration: this message may cause output
                                // at tp+off_set and BEYOND (window reach). An
                                // exact island cannot carry a span: a batch
                                // covered by the UNION of exact islands but by no
                                // single one is honestly uncoverable and was
                                // silently DROPPED (the let_past_prev_almost_same_1
                                // verdict loss: batch [1,2] against islands
                                // {TimePoint(1), TimePoint(2)}). Open islands
                                // collapse to their minimum and cover any span.
                                // Same per-activation lifetime: dropped at the
                                // downgrade, so teardown is unaffected.
                                time.delayed(&crate::types::TDataTime::open(tp + off_set), 0)
                            });
                            }
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                let key_assignments =
                                    split_keys_values(tuple.clone(), &rhs_index_location);
                                if !alphas.contains_key(&key_assignments) {
                                    state_cleaner.register_data(key_assignments.clone());
                                    alphas.insert(
                                        key_assignments.clone(),
                                        init_overlap_free_partial_since(interval),
                                    );
                                }

                                let pseq = alphas.get_mut(&key_assignments).unwrap();
                                let range = state_cleaner.get_mut(&key_assignments);
                                let vals = flatten_transmission_ranges(sats)
                                    .iter()
                                    .flat_map(|tp| {
                                        pseq.insert_beta(&tuple, *tp, &mut obs_seq, range)
                                    })
                                    .collect::<Vec<Range<usize>>>();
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
                                    == inner_map.clean_up(
                                        frontier_tp,
                                        &mut obs_seq,
                                        state_cleaner.get_mut(a_key),
                                    )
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

                    // Downgrade after every emission of this activation. The
                    // open tail deliberately EXCLUDES the rhs: with
                    // `SINCE [a,b]`, a >= 1, the rhs is a strict-past guard and
                    // may carry the LETPAST feedback, and a tail waiting on the
                    // loop's own output deadlocks the loop (observed:
                    // let_past_prev_almost_same_1 spinning). Rhs bounded
                    // islands ARE claimed (they mirror in-flight messages and
                    // retire with them); rhs same-activation emissions are
                    // covered by the mint-at-arrival islands parked in the rhs
                    // input block. Publish the owed HULLS so gaps in any input
                    // pass THROUGH instead of collapsing at the tail; with no
                    // bounded islands this is exactly the old time+lhs tail.
                    crate::types::downgrade_owed_hulls(
                        &mut caps,
                        if covering_summary {
                            // No cycle: every data input joins the OPEN TAIL, so
                            // the owed set covers each arrival and no mint is
                            // needed. That is what makes `Never` safe here.
                            owed_hulls(
                                time_frontier.frontier(),
                                &[lhs_frontier.frontier(), rhs_frontier.frontier()],
                                &[],
                                &mut obs_seq,
                                &interval,
                            )
                        } else {
                            owed_hulls(
                                time_frontier.frontier(),
                                &[lhs_frontier.frontier()],
                                &[rhs_frontier.frontier()],
                                &mut obs_seq,
                                &interval,
                            )
                        },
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
        // Wave 3 expiry agenda (General cleaner; mirror of since_finite).
        let mut key_index: BTreeSet<(usize, Vec<Constant>)> = BTreeSet::new();
        let mut hot_scratch: Vec<(usize, Vec<Constant>)> = Vec::new();
        // I2 (superset): keys whose per-key RangeStats is still empty.
        let mut unseeded: std::collections::HashSet<Vec<Constant>> =
            std::collections::HashSet::new();
        let agenda_on = !interval.is_infinite();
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
            summary,
            move |capability, _| {
                let mut notificator: FrontierNotificator<TDataTime> =
                    FrontierNotificator::default();
                let mut notifier = NotificatorWithMemory::init();
                let mut state_cleaner = TemporalStateCleanerGeneral::init(
                    options.get_past_temporal_clean_up(),
                    options.get_clean_up_step(),
                    options.get_clean_up_threshold(),
                );
                // Owed-islands capability set (aggregation plane, step 3): the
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
                        state_cleaner.register_time(time.time().clone());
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
                                    let range = state_cleaner.get_mut(tuple);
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
                                    let range = state_cleaner.get_mut(tuple);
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
                                // Per-key seed-repair (PO-U5/PO-S5): replay the sweep's seeding
                                // bracket for keys skipped while their RangeStats is empty.
                                if agenda_on {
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
                            }
                        }
                    });

                    lhs_input.for_each_time(|time, data| {
                        state_cleaner.register_time(time.time().clone());
                        if let Some((tp, _)) = time.time().bounds() {
                            notificator.notify_at(time.delayed(&TimePoint(tp + off_set), 0));
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                let old_u = if !alphas.contains_key(&tuple) {
                                    state_cleaner.register_data(tuple.clone());
                                    alphas.insert(
                                        tuple.clone(),
                                        init_overlap_free_partial_since(interval),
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
                                    });
                                // Index maintenance (I1): insert_alpha can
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
                        state_cleaner.register_time(time.time().clone());
                        if let Some((tp, _)) = time.time().bounds() {
                            notificator.notify_at(time.delayed(&TimePoint(tp + off_set), 0));
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                let key_assignments =
                                    split_keys_values(tuple.clone(), &rhs_index_location);
                                let old_u = if !alphas.contains_key(&key_assignments) {
                                    state_cleaner.register_data(key_assignments.clone());
                                    alphas.insert(
                                        key_assignments.clone(),
                                        init_overlap_free_partial_since(interval),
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
                                // Index maintenance (I1): insert_beta folds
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

                    // ISLANDS-AWARE RELEASE (step 2), the same erosion as
                    // `once_agg`: an aggregate at position p is final when its
                    // whole WINDOW is settled, not when p is, so over a settled
                    // region [s, e] the releasable positions are [p0, e] with p0
                    // the first p having ts(p) > ts(s - 1) + window_end, anchored
                    // where `owed_hulls` dilates from (`erosion_anchor_ts`; see
                    // `once_agg` for the verdicts lost when the two disagree).
                    // The settled set here is the intersection of all THREE
                    // inputs. Purely additive to the scalar pass below; skipped
                    // for an infinite window, which reaches back forever.
                    if !interval.is_infinite() {
                        let cut = crate::types::SettledCut::from_frontiers(
                            &[
                                time_frontier.frontier(),
                                lhs_frontier.frontier(),
                                rhs_frontier.frontier(),
                            ],
                            usize::MAX,
                        );
                        for (region_lo, region_hi) in cut.settled_regions() {
                            let Some(ts_lo) = erosion_anchor_ts(&mut obs_seq, region_lo) else {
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
                            let first = first.max(region_lo);
                            if first <= region_hi {
                                aggreg.retain(|tup, agg| {
                                    CleanUp::Keep
                                        == agg.release_range(
                                            first,
                                            region_hi,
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
                                    == inner_map.clean_up(
                                        frontier_tp,
                                        &mut obs_seq,
                                        state_cleaner.get_mut(a_key),
                                    )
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
                            // w2: reset-but-surviving keys have empty stats again.
                            for k in to_clean.iter() {
                                if alphas.contains_key(k) {
                                    unseeded.insert(k.clone());
                                }
                            }
                            // I1 restore after clean_up.
                            key_index.clear();
                            for (t, a) in alphas.iter() {
                                key_index.insert((a.agenda_edge(), t.clone()));
                            }
                        }
                    }

                    let settled = crate::types::settled_floor([
                        time_frontier.frontier(),
                        lhs_frontier.frontier(),
                        rhs_frontier.frontier(),
                    ]);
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
                    let _ = settled;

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
                        &[lhs_frontier.frontier(), rhs_frontier.frontier()],
                        &[],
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
        let mut unseeded: std::collections::HashSet<Vec<Constant>> =
            std::collections::HashSet::new();
        let agenda_on = !interval.is_infinite();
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

        let summary = if interval.get_start() == 0 {
            crate::types::TpOffset::By(0)
        } else {
            crate::types::TpOffset::By(1)
        };
        let off_set = if interval.get_start() == 0 {
            0usize
        } else {
            1usize
        };

        let output_stream = self.past_ternary_frontier(
            rhs_stream,
            time_stream,
            Pipeline,
            Pipeline,
            Pipeline,
            "Since Aggregation",
            summary,
            move |capability, _| {
                let mut notifier = NotificatorWithMemory::init();
                let mut state_cleaner = TemporalStateCleanerGeneral::init(
                    options.get_past_temporal_clean_up(),
                    options.get_clean_up_step(),
                    options.get_clean_up_threshold(),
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

                move |(time_input, time_frontier),
                      (lhs_input, lhs_frontier),
                      (rhs_input, rhs_frontier),
                      output| {
                    time_input.for_each_time(|time, data| {
                        state_cleaner.register_time(time.time().clone());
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
                                    let range = state_cleaner.get_mut(tuple);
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
                                                let cst = tup[term_index].clone();
                                                aggreg
                                                    .entry(reorder_agg_attributes(
                                                        &tup,
                                                        &group_by_indices,
                                                    ))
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
                                    let range = state_cleaner.get_mut(tuple);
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
                                                let cst = tup[term_index].clone();
                                                aggreg
                                                    .entry(reorder_agg_attributes(
                                                        &tup,
                                                        &group_by_indices,
                                                    ))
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
                            }
                        }
                    });

                    lhs_input.for_each_time(|time, data| {
                        state_cleaner.register_time(time.time().clone());
                        if let Some((_tp, _)) = time.time().bounds() {
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                let old_u = if !alphas.contains_key(&tuple) {
                                    state_cleaner.register_data(tuple.clone());
                                        alphas.insert(
                                        tuple.clone(),
                                        init_overlap_free_partial_since(interval),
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
                            // Mint-at-arrival island for the feedback-capable
                            // input, from the message itself (this input's
                            // connection summary is By(off_set), so the mint is
                            // always legal; a below-tail island is INCOMPARABLE
                            // with the tail, so the set keeps it for THIS
                            // activation's emissions). Dropped at the downgrade:
                            // a persisted island pins the loop edge, which pins
                            // the release floor, which is the only thing that
                            // would retire the island -- the traced ~50% w4
                            // teardown deadlock of an earlier attempt.
                            caps.insert(if off_set == 0 {
                                // By(0) connection: only the exact point is
                                // mintable. Safe: off_set = 0 cannot occur inside
                                // a LETPAST cycle (the recursion needs a
                                // strict-past guard), so this input's tail never
                                // drains mid-run and the island is belt-and-braces.
                                time.delayed(&TimePoint(tp), 0)
                            } else {
                                // Through By(off_set >= 1) the message legally
                                // mints an OPEN island, which is also the honest
                                // reach declaration: this message may cause output
                                // at tp+off_set and BEYOND (window reach). An
                                // exact island cannot carry a span: a batch
                                // covered by the UNION of exact islands but by no
                                // single one is honestly uncoverable and was
                                // silently DROPPED (the let_past_prev_almost_same_1
                                // verdict loss: batch [1,2] against islands
                                // {TimePoint(1), TimePoint(2)}). Open islands
                                // collapse to their minimum and cover any span.
                                // Same per-activation lifetime: dropped at the
                                // downgrade, so teardown is unaffected.
                                time.delayed(&crate::types::TDataTime::open(tp + off_set), 0)
                            });
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                let key_assignments =
                                    split_keys_values(tuple.clone(), &rhs_index_location);
                                let old_u = if !alphas.contains_key(&key_assignments) {
                                    state_cleaner.register_data(key_assignments.clone());
                                        alphas.insert(
                                        key_assignments.clone(),
                                        init_overlap_free_partial_since(interval),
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

                    // ISLANDS-AWARE RELEASE (step 2), the same erosion as the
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
                    // step 3 would replace the capability handling, and this
                    // operator's `downgrade_owed_letpast` carries freeze-not-empty
                    // semantics that a hulls variant has to reproduce. Emission
                    // still goes through the single covering `emit_cover_from_set`
                    // whose owed set keeps an open tail, so the extra releases are
                    // covered by the existing clamp waiver.
                    // QUIESCENCE, the three-input mirror of once_agg_let_past.
                    // EITHER operand can carry the feedback: the rhs is the
                    // strict-past guard, but that guard may equally sit inside
                    // the lhs subtree, which is what the old "tail over
                    // time+lhs" comment missed.
                    let ceiling = time_domain_ceiling(time_frontier.frontier(), &obs_seq);
                    let lhs_cyc = options.get_lhs_on_cycle();
                    let rhs_cyc = options.get_rhs_on_cycle();
                    let mut safe_fs = vec![time_frontier.frontier()];
                    let mut feedback_fs = Vec::new();
                    if lhs_cyc {
                        feedback_fs.push(lhs_frontier.frontier());
                    } else {
                        safe_fs.push(lhs_frontier.frontier());
                    }
                    if rhs_cyc {
                        feedback_fs.push(rhs_frontier.frontier());
                    } else {
                        safe_fs.push(rhs_frontier.frontier());
                    }
                    let safe_floor = crate::types::settled_floor(safe_fs.iter().copied())
                        .filter(|v| ceiling.map_or(true, |c| *v <= c));
                    let round_in_flight = feedback_fs.iter().any(|f| {
                        f.iter()
                            .filter_map(|el| el.bounds())
                            .any(|(_, hi)| hi != usize::MAX)
                    });
                    let quiescent = safe_floor.is_none() && !round_in_flight;
                    let parked_before = aggreg
                        .values()
                        .filter_map(|a| a.lowest_pending_tp())
                        .min();
                    let loop_floor = crate::types::settled_floor(feedback_fs.iter().copied());

                    if !interval.is_infinite() && feedback_fs.is_empty() {
                        let cut = crate::types::SettledCut::from_frontiers(
                            &[
                                time_frontier.frontier(),
                                lhs_frontier.frontier(),
                                rhs_frontier.frontier(),
                            ],
                            usize::MAX,
                        );
                        for (region_lo, region_hi) in cut.settled_regions() {
                            let Some(ts_lo) = resolved_ts(&mut obs_seq, region_lo) else {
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
                            let first = first.max(region_lo);
                            if first <= region_hi {
                                aggreg.retain(|tup, agg| {
                                    CleanUp::Keep
                                        == agg.release_range(
                                            first,
                                            region_hi,
                                            tup.clone(),
                                            &mut results,
                                        )
                                });
                            }
                        }
                    }

                    // One position per quiescent round; see once_agg_let_past.
                    let gate: Vec<Option<TDataTime>> =
                        match (quiescent, parked_before, loop_floor) {
                            (true, Some(p), Some(f)) if f >= p => {
                                vec![Some(TDataTime::TimePoint(p + 1))]
                            }
                            // ON THE CYCLE, release ONLY at quiescence; see
                            // once_agg_let_past. An aggregate is final once
                            // emitted, but a recursive operand converges only
                            // after every contributing feedback round lands.
                            _ if !feedback_fs.is_empty() => Vec::new(),
                            _ => vec![
                                time_frontier.frontier().scalar(),
                                lhs_frontier.frontier().scalar(),
                                rhs_frontier.frontier().scalar(),
                            ],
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
                                    == inner_map.clean_up(
                                        frontier_tp,
                                        &mut obs_seq,
                                        state_cleaner.get_mut(a_key),
                                    )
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
                        // released yet -- release on the cycle is deferred to
                        // quiescence, so almost everything is unreleased for
                        // almost the whole run. `cover_target` then found no
                        // element covering the emission and fell back to its
                        // clamp, relabelling a tp-2 verdict as tp 23. That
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
                        crate::types::settled_floor([
                            time_frontier.frontier(),
                            lhs_frontier.frontier(),
                            rhs_frontier.frontier(),
                        ])
                        .is_none()
                            || (quiescent && parked_after.is_none() && results.is_empty()),
                    );
                    // I1 tripwire (parity with since_agg :1266): the key_index
                    // must stay in lockstep with the alpha map when the agenda is
                    // on -- one slot per alpha, keyed by its agenda_edge. Absent
                    // here before (Bug 13 residual); a desync silently mis-skips
                    // alphas, so assert it in debug builds on every activation.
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

        let top_chain = Antichain::from_elem(Top);

        let output = self.past_binary_frontier(
            time_stream,
            Pipeline,
            Pipeline,
            "Prev",
            crate::types::TpOffset::By(1),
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
                // not the issue, the mechanism is. Off the cycle -- the only
                // cycle in the monitor is LETPAST, so is_in_let_past=false means
                // acyclic -- prev publishes gapped islands like every other
                // operator, because its output at t is the input at t-1, a pure
                // +1 shift with the input's gaps preserved.
                let in_cycle = options.get_is_in_let_past();
                let (mut cap, mut caps) = if in_cycle {
                    (Some(capability), timely::dataflow::operators::CapabilitySet::new())
                } else {
                    (None, timely::dataflow::operators::CapabilitySet::from_elem(capability))
                };
                let mut held_advance = crate::types::HeldCapabilityAdvance::default();
                let mut prev_max_tp: Option<usize> = None;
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

                    if let Some(tp) = state_cleaner.highest_tp_to_clean_up_past(vec![
                        time_frontier.frontier().scalar(),
                        data_frontier.frontier().scalar(),
                    ]) {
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
                        let settled = crate::types::settled_floor([time_frontier.frontier()]);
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

                        if [&time_frontier]
                            .iter()
                            .all(|f| !f.less_equal(&Top) || f.frontier() == top_chain.borrow())
                        {
                            cap = None;
                        }
                    } else {
                        // Gapped: output t is final once input t-1 is settled and
                        // t dated, so prev's settled OUTPUT regions are the
                        // input's shifted up by one. Owed = complement.
                        time_notifier.for_each(&[&time_frontier], |_, _| {});
                        let rc = crate::types::SettledCut::from_frontiers(
                            &[time_frontier.frontier(), data_frontier.frontier()],
                            prev_max_tp.map_or(0, |m| m + 1),
                        );
                        let drained = time_frontier.frontier().is_empty()
                            && data_frontier.frontier().is_empty();
                        let owed = if drained {
                            Vec::new()
                        } else {
                            let mut o: Vec<TDataTime> = Vec::new();
                            let mut cursor = 0usize;
                            for (lo, hi) in rc.settled_regions() {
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
        // Hot-key index (expiry agenda). Invariant I1: exactly the keys of
        // `betas`, each in exactly one slot, at slot value == its current
        // agenda_edge(). Slots live in the same tp axis as relevant ranges;
        // no timestamps (time events may regress in ts, so a popped ts-queue
        // would be unsound — this is a non-destructive threshold index).
        let mut key_index: BTreeSet<(usize, Vec<Constant>)> = BTreeSet::new();
        let mut hot_scratch: Vec<(usize, Vec<Constant>)> = Vec::new();

        let off_set = if interval.get_start() == 0 {
            0usize
        } else {
            1usize
        };
        // PER-EDGE SUMMARY (OPEN ISSUE 2). `By(1)` is the tightest SOUND static
        // summary for a `[a>=1, b]` window: an input at tp t can cause output at
        // t+1 and, for a large enough window, arbitrarily far above it, so a
        // bound-preserving shift would be a lie. It is also what collapses gaps,
        // mapping a pending island `TimePoint(p)` to `open(p+1)`, which covers
        // everything above p and leaves nothing settled downstream. No tighter
        // STATIC summary exists, so the fix is not to choose a better one.
        //
        // Outside a cycle the summary is REDUNDANT and can be dropped entirely.
        // A message only ever arrives on a time that was LIVE at the previous
        // downgrade, and the owed set is computed from the input frontier, so it
        // already covers every message that can still arrive: the capability set
        // alone is a complete declaration of what this operator may emit. That is
        // the owed-set discipline, and `Never` (resolving to `Top`, which
        // constrains no frontier) hands the whole job to it.
        //
        // Inside a LETPAST cycle it is NOT redundant: there the tail excludes the
        // feedback-capable input, so that input's pending region is not covered
        // by the owed set and the arrival mints must carry it, which needs a
        // `By(k>=1)` summary to mint an open island through. The cycle also needs
        // a strictly advancing summary to terminate, and the feedback edge itself
        // is `By(0)` (dataflow_constructor.rs:251, an identity wire whose
        // timestamps must not be rewritten), so that advance has to live here.
        // Hence per EDGE: widen only where a cycle needs it.
        let in_cycle = options.get_is_in_let_past();
        let covering_summary = interval.get_start() != 0 && !in_cycle;
        let summary = if interval.get_start() == 0 {
            crate::types::TpOffset::By(0)
        } else if in_cycle {
            crate::types::TpOffset::By(1)
        } else {
            crate::types::TpOffset::Never
        };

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
            summary,
            move |capability, _info| {
                let mut notifier = NotificatorWithMemory::init();
                let mut state_cleaner = TemporalStateCleanerSpecial::init(
                    options.get_past_temporal_clean_up(),
                    options.get_clean_up_step(),
                );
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
                        state_cleaner.register_time(time.time().clone());
                        if let Some((tp, _)) = time.time().bounds() {
                            notifier.register_time_point(tp);

                            let ts = data.flat_map(|d| d.drain(..)).next().unwrap();
                            obs_seq.insert(tp, ts);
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

                            if let Some(relevant_range) =
                                once_relevant_range(lower, upper, &mut obs_seq, tp)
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

                                // Seed-repair: the full sweep's FIRST
                                // update_range after a stats reset SEEDS the
                                // aggregator with the first-iterated key's
                                // triple (RangeStats::update_range's
                                // num_ranges == 0 branch). Reproduce that
                                // exactly so the GC trajectory stays
                                // bit-identical even when that key is
                                // band-rejected and skipped below. Fallback
                                // if map-iteration determinism is ever lost:
                                // GC cadence drifts but stays emission-
                                // neutral (expired windows cannot gain
                                // reach under ts-monotone input).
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
                                    // T11 fallback / a=0 only-lower arm: full
                                    // rescan reproduced by construction, with
                                    // band-rejected keys skipped only when
                                    // update() is provably its no-op path.
                                    betas.iter_mut().for_each(|(tup, beta_sats)| {
                                        if beta_sats.band_reject(lo, hi) {
                                            return;
                                        }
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
                                        // Superset lemma: a non-rejecting key
                                        // has agenda_edge() >= lo, so k0 was
                                        // collected; front-move it so its own
                                        // update_range seeds first, as in the
                                        // sweep.
                                        if let Some(pos) =
                                            hot_scratch.iter().position(|(_, k)| *k == k0)
                                        {
                                            hot_scratch.swap(0, pos);
                                        } else {
                                            debug_assert!(
                                                false,
                                                "seed key not collected (PO-3)"
                                            );
                                        }
                                    }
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
                                    // GC-liveness heartbeat: a stats no-op
                                    // while seed-repair exists; insurance if
                                    // seed-repair is ever removed.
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

                            }
                        }
                    });

                    data_input.for_each_time(|time, data| {
                        state_cleaner.register_time(time.time().clone());
                        if let Some((tp, _)) = time.time().bounds() {
                            // Mint-at-arrival: this input can carry the LETPAST
                            // feedback, so it is EXCLUDED from the tail (a tail
                            // waiting on the loop's own output deadlocks the
                            // loop). The message's capability still reaches its
                            // own time-points, so park an exact island for this
                            // activation's emissions; the end-of-activation
                            // downgrade drops it, exactly the envelope the old
                            // per-activation retainer provided.
                            // Under a `Never` summary nothing is mintable from
                            // a message capability, and nothing needs to be: the
                            // data input joins the tail below, so the owed set
                            // already covers this arrival's reach.
                            if !covering_summary {
                            caps.insert(if off_set == 0 {
                                // By(0) connection: only the exact point is
                                // mintable. Safe: off_set = 0 cannot occur inside
                                // a LETPAST cycle (the recursion needs a
                                // strict-past guard), so this input's tail never
                                // drains mid-run and the island is belt-and-braces.
                                time.delayed(&TimePoint(tp), 0)
                            } else {
                                // Through By(off_set >= 1) the message legally
                                // mints an OPEN island, which is also the honest
                                // reach declaration: this message may cause output
                                // at tp+off_set and BEYOND (window reach). An
                                // exact island cannot carry a span: a batch
                                // covered by the UNION of exact islands but by no
                                // single one is honestly uncoverable and was
                                // silently DROPPED (the let_past_prev_almost_same_1
                                // verdict loss: batch [1,2] against islands
                                // {TimePoint(1), TimePoint(2)}). Open islands
                                // collapse to their minimum and cover any span.
                                // Same per-activation lifetime: dropped at the
                                // downgrade, so teardown is unaffected.
                                time.delayed(&crate::types::TDataTime::open(tp + off_set), 0)
                            });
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
                                let (old_min, old_max, old_n) = beta_sats.min_max_len();
                                let vals = flatten_transmission_ranges(sats)
                                    .into_iter()
                                    .flat_map(|tp| beta_sats.insert_beta(tp, &mut obs_seq))
                                    .collect::<Vec<Range<usize>>>();

                                let (new_min, new_max, new_n) = beta_sats.min_max_len();
                                state_cleaner
                                    .update_range(old_min, old_max, new_min, new_max, old_n, new_n);

                                // Index maintenance (I1): new keys enter at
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

                    if let Some(tp) = state_cleaner.highest_tp_to_clean_up_past(vec![
                        time_frontier.frontier().scalar(),
                        data_frontier.frontier().scalar(),
                    ]) {
                        betas.retain(|_, beta| {
                            CleanUp::Keep == beta.clean_up(tp, &mut obs_seq, &mut state_cleaner)
                        });
                        // Index rebuild (I1 restore): clean_up edits mins,
                        // maxes and whole bands per key; a wholesale rebuild
                        // from survivors absorbs every such edit and removes
                        // the deletion-bookkeeping bug class. O(keys log
                        // keys) inside a block that is already O(keys).
                        // Only the sweep reads it.
                        key_index.clear();
                        if sweeps {
                            for (tup, beta) in betas.iter() {
                                key_index.insert((beta.agenda_edge(), tup.clone()));
                            }
                        }
                        if let InfinityIntervalsReturn::Literal(frontier_ts) =
                            obs_seq.associated_interval_tp(tp)
                        {
                            if frontier_ts > interval.get_raw_end() {
                                obs_seq.clean_up_ts(frontier_ts - (interval.get_raw_end() + 1));
                            }
                        }
                        state_cleaner.dynamic_adapting();
                    }

                    // Downgrade after every emission of this activation. The tail
                    // deliberately EXCLUDES the data input: a `ONCE` whose
                    // interval start is >= 1 is a strict-past guard, so the data
                    // input may carry the LETPAST feedback, and a tail waiting
                    // on the loop's own output deadlocks the loop (observed:
                    // let_past_prev_almost_same_1 spinning). Data-driven
                    // emissions are covered by the mint-at-arrival islands
                    // parked in the data input block.
                    // Publish the owed HULLS: dilated bounded input islands
                    // plus the time tail, so gaps pass THROUGH this operator
                    // instead of collapsing at its tail. With no bounded input
                    // islands this is exactly the old single tail.
                    crate::types::downgrade_owed_hulls(
                        &mut caps,
                        if covering_summary {
                            // No cycle: the data input joins the OPEN TAIL, so the
                            // owed set covers every arrival and no mint is needed.
                            // This is what makes the `Never` summary safe.
                            owed_hulls(
                                time_frontier.frontier(),
                                &[data_frontier.frontier()],
                                &[],
                                &mut obs_seq,
                                &interval,
                            )
                        } else {
                            owed_hulls(
                                time_frontier.frontier(),
                                &[],
                                &[data_frontier.frontier()],
                                &mut obs_seq,
                                &interval,
                            )
                        },
                    );

                    #[cfg(debug_assertions)]
                    if sweeps {
                        // Activation-end tripwire for invariant I1 (tp = ts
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
        let off_set = if interval.get_start() == 0 {
            0usize
        } else {
            1usize
        };
        // PER-EDGE SUMMARY (OPEN ISSUE 2); see the long note on `once_finite`.
        // `By(1)` is the tightest SOUND static summary for a `[a>=1, b]` window
        // and is exactly what collapses gaps (`TimePoint(p)` -> `open(p+1)`).
        // Outside a cycle it is redundant, because the owed set already covers
        // every message that can still arrive, so `Never` hands the job to the
        // capability set. Inside a LETPAST cycle it is load-bearing: the tail
        // excludes the feedback input there, so the arrival mints must carry it
        // and the cycle needs a strictly advancing summary.
        let in_cycle = options.get_is_in_let_past();
        let covering_summary = interval.get_start() != 0 && !in_cycle;
        let summary = if interval.get_start() == 0 {
            crate::types::TpOffset::By(0)
        } else if in_cycle {
            crate::types::TpOffset::By(1)
        } else {
            crate::types::TpOffset::Never
        };

        let mut results: HashMap<Valuation, Vec<TransmissionRange>> = HashMap::with_capacity_and_hasher(8, Default::default());
        let mut betas: HashMap<Vec<Constant>, Box<dyn OverlapFreeSequencesPast>> =
            HashMap::with_capacity_and_hasher(8, Default::default());

        let output_stream = self.past_binary_frontier(
            time_stream,
            Pipeline,
            Pipeline,
            "Once infinite",
            summary,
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
                move |(time_input, time_frontier), (data_input, _data_frontier), output| {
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
                            // Mint-at-arrival: this input can carry the LETPAST
                            // feedback, so it is EXCLUDED from the tail (a tail
                            // waiting on the loop's own output deadlocks the
                            // loop). The message's capability still reaches its
                            // own time-points, so park an exact island for this
                            // activation's emissions; the end-of-activation
                            // downgrade drops it, exactly the envelope the old
                            // per-activation retainer provided.
                            // Under a `Never` summary nothing is mintable from
                            // a message capability, and nothing needs to be: this
                            // input joins the tail below, so the owed set already
                            // covers this arrival's reach.
                            if !covering_summary {
                            caps.insert(if off_set == 0 {
                                // By(0) connection: only the exact point is
                                // mintable. Safe: off_set = 0 cannot occur inside
                                // a LETPAST cycle (the recursion needs a
                                // strict-past guard), so this input's tail never
                                // drains mid-run and the island is belt-and-braces.
                                time.delayed(&TimePoint(tp), 0)
                            } else {
                                // Through By(off_set >= 1) the message legally
                                // mints an OPEN island, which is also the honest
                                // reach declaration: this message may cause output
                                // at tp+off_set and BEYOND (window reach). An
                                // exact island cannot carry a span: a batch
                                // covered by the UNION of exact islands but by no
                                // single one is honestly uncoverable and was
                                // silently DROPPED (the let_past_prev_almost_same_1
                                // verdict loss: batch [1,2] against islands
                                // {TimePoint(1), TimePoint(2)}). Open islands
                                // collapse to their minimum and cover any span.
                                // Same per-activation lifetime: dropped at the
                                // downgrade, so teardown is unaffected.
                                time.delayed(&crate::types::TDataTime::open(tp + off_set), 0)
                            });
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

                    // Downgrade after every emission of this activation. The tail
                    // deliberately EXCLUDES the data input: a `ONCE` whose
                    // interval start is >= 1 is a strict-past guard, so the data
                    // input may carry the LETPAST feedback, and a tail waiting
                    // on the loop's own output deadlocks the loop (observed:
                    // let_past_prev_almost_same_1 spinning). Data-driven
                    // emissions are covered by the mint-at-arrival islands
                    // parked in the data input block.
                    // Publish the owed HULLS: dilated bounded input islands
                    // plus the time tail, so gaps pass THROUGH this operator
                    // instead of collapsing at its tail. With no bounded input
                    // islands this is exactly the old single tail.
                    crate::types::downgrade_owed_hulls(
                        &mut caps,
                        if covering_summary {
                            // No cycle: every data input joins the OPEN TAIL, so
                            // the owed set covers each arrival and no mint is
                            // needed. That is what makes `Never` safe here.
                            owed_hulls(
                                time_frontier.frontier(),
                                &[_data_frontier.frontier()],
                                &[],
                                &mut obs_seq,
                                &interval,
                            )
                        } else {
                            owed_hulls(
                                time_frontier.frontier(),
                                &[],
                                &[_data_frontier.frontier()],
                                &mut obs_seq,
                                &interval,
                            )
                        },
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
                let mut state_cleaner = TemporalStateCleanerSpecial::init(
                    options.get_past_temporal_clean_up(),
                    options.get_clean_up_step(),
                );
                // Owed-islands capability set (aggregation plane, step 3). The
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
                        state_cleaner.register_time(time.time().clone());
                        if let Some((tp, _)) = time.time().bounds() {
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
                        }
                    });

                    data_input.for_each_time(|time, data| {
                        state_cleaner.register_time(time.time().clone());
                        if let Some((_, _)) = time.time().bounds() {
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

                    // ISLANDS-AWARE RELEASE (aggregation plane, step 2). The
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
                    if !interval.is_infinite() {
                        let cut = crate::types::SettledCut::from_frontiers(
                            &[time_frontier.frontier(), data_frontier.frontier()],
                            usize::MAX,
                        );
                        for (region_lo, region_hi) in cut.settled_regions() {
                            let Some(ts_lo) = erosion_anchor_ts(&mut obs_seq, region_lo) else {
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
                            let first = first.max(region_lo);
                            if first <= region_hi {
                                aggreg.retain(|tup, agg| {
                                    CleanUp::Keep
                                        == agg.release_range(
                                            first,
                                            region_hi,
                                            tup.clone(),
                                            &mut results,
                                        )
                                });
                            }
                        }
                    }

                    if let Some(tp) = notifier.highest_tp(vec![
                        time_frontier.frontier().scalar(),
                        data_frontier.frontier().scalar(),
                    ]) {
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
                    // once_infinite, which runs no state cleaner).
                    if !interval.is_infinite() {
                        if let Some(tp) = state_cleaner.highest_tp_to_clean_up_past(vec![
                            time_frontier.frontier().scalar(),
                            data_frontier.frontier().scalar(),
                        ]) {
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
                        &[data_frontier.frontier()],
                        &[],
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
                    // needs enforcing rather than asserting. `settled_regions`
                    // now reports a drained input's regions, so the release above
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
        let summary = if interval.get_start() == 0 {
            crate::types::TpOffset::By(0)
        } else {
            crate::types::TpOffset::By(1)
        };
        let off_set = if interval.get_start() == 0 {
            0usize
        } else {
            1usize
        };

        let mut new_attrs = split_keys(attrs.clone(), &group_by_indices).0;
        new_attrs.insert(0, result_var);

        let output_stream = self.past_binary_frontier(
            time_stream,
            Pipeline,
            Pipeline,
            "Once infinite",
            summary,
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

                move |(time_input, time_frontier), (data_input, data_frontier), output| {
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
                        if let Some((tp, _)) = time.time().bounds() {
                            // Mint-at-arrival island for the feedback-capable
                            // input, from the message itself (this input's
                            // connection summary is By(off_set), so the mint is
                            // always legal; a below-tail island is INCOMPARABLE
                            // with the tail, so the set keeps it for THIS
                            // activation's emissions). Dropped at the downgrade:
                            // a persisted island pins the loop edge, which pins
                            // the release floor, which is the only thing that
                            // would retire the island -- the traced ~50% w4
                            // teardown deadlock of an earlier attempt.
                            caps.insert(if off_set == 0 {
                                // By(0) connection: only the exact point is
                                // mintable. Safe: off_set = 0 cannot occur inside
                                // a LETPAST cycle (the recursion needs a
                                // strict-past guard), so this input's tail never
                                // drains mid-run and the island is belt-and-braces.
                                time.delayed(&TimePoint(tp), 0)
                            } else {
                                // Through By(off_set >= 1) the message legally
                                // mints an OPEN island, which is also the honest
                                // reach declaration: this message may cause output
                                // at tp+off_set and BEYOND (window reach). An
                                // exact island cannot carry a span: a batch
                                // covered by the UNION of exact islands but by no
                                // single one is honestly uncoverable and was
                                // silently DROPPED (the let_past_prev_almost_same_1
                                // verdict loss: batch [1,2] against islands
                                // {TimePoint(1), TimePoint(2)}). Open islands
                                // collapse to their minimum and cover any span.
                                // Same per-activation lifetime: dropped at the
                                // downgrade, so teardown is unaffected.
                                time.delayed(&crate::types::TDataTime::open(tp + off_set), 0)
                            });
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                // Old edge sampled BEFORE set_max_tp, which
                                // can move it (I1).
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

                    // ISLANDS-AWARE RELEASE (step 2), the same erosion as the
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
                    // step 3 would replace the capability handling, and this
                    // operator's `downgrade_owed_letpast` carries freeze-not-empty
                    // semantics that a hulls variant has to reproduce. Emission
                    // still goes through the single covering `emit_cover_from_set`
                    // whose owed set keeps an open tail, so the extra releases are
                    // covered by the existing clamp waiver.
                    // QUIESCENCE: which inputs are real evidence, and whether
                    // the cycle has gone quiet. On a feedback edge a BOUNDED
                    // element is a round in flight; an OPEN one is this
                    // operator's own held capability reflected back, which is
                    // why the old all-inputs-drained test could never fire.
                    let ceiling = time_domain_ceiling(time_frontier.frontier(), &obs_seq);
                    let on_cycle = options.get_rhs_on_cycle();
                    let safe_floor = if on_cycle {
                        crate::types::settled_floor([time_frontier.frontier()])
                    } else {
                        crate::types::settled_floor([
                            time_frontier.frontier(),
                            data_frontier.frontier(),
                        ])
                    };
                    let safe_floor = safe_floor.filter(|v| ceiling.map_or(true, |c| *v <= c));
                    let round_in_flight = on_cycle
                        && data_frontier
                            .frontier()
                            .iter()
                            .filter_map(|el| el.bounds())
                            .any(|(_, hi)| hi != usize::MAX);
                    let quiescent = safe_floor.is_none() && !round_in_flight;
                    let parked_before = aggreg
                        .values()
                        .filter_map(|a| a.lowest_pending_tp())
                        .min();
                    let loop_floor = if on_cycle {
                        crate::types::settled_floor([data_frontier.frontier()])
                    } else {
                        None
                    };

                    if !interval.is_infinite() && !on_cycle {
                        let cut = crate::types::SettledCut::from_frontiers(
                            &[
                                time_frontier.frontier(),
                                data_frontier.frontier(),
                            ],
                            usize::MAX,
                        );
                        for (region_lo, region_hi) in cut.settled_regions() {
                            let Some(ts_lo) = resolved_ts(&mut obs_seq, region_lo) else {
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
                            let first = first.max(region_lo);
                            if first <= region_hi {
                                aggreg.retain(|tup, agg| {
                                    CleanUp::Keep
                                        == agg.release_range(
                                            first,
                                            region_hi,
                                            tup.clone(),
                                            &mut results,
                                        )
                                });
                            }
                        }
                    }

                    // At quiescence the scalar gate is pinned by our own
                    // reflected capability, so drive it from the parked state:
                    // retire EXACTLY ONE position, the lowest still owed.
                    // `release` drains a PREFIX, so `p + 1` releases p alone --
                    // required, because a verdict emitted at p travels the
                    // cycle and lands at >= p + 1, so p is final at quiescence
                    // and p + 1 is not. `f >= p` acts only while we hold the
                    // cycle's global minimum, so two deferred operators on one
                    // cycle cannot retire past each other.
                    let gate: Vec<Option<TDataTime>> =
                        match (quiescent, parked_before, loop_floor) {
                            (true, Some(p), Some(f)) if f >= p => {
                                vec![Some(TDataTime::TimePoint(p + 1))]
                            }
                            // ON THE CYCLE, release ONLY at quiescence. An
                            // aggregate is FINAL once emitted, but rec(q)
                            // converges only after every feedback round that
                            // contributes to q has landed, and no input
                            // frontier reports that. The eager paths therefore
                            // publish a partially-converged count.
                            _ if on_cycle => Vec::new(),
                            _ => vec![
                                time_frontier.frontier().scalar(),
                                data_frontier.frontier().scalar(),
                            ],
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
                        if let Some(tp) = state_cleaner.highest_tp_to_clean_up_past(vec![
                            time_frontier.frontier().scalar(),
                            data_frontier.frontier().scalar(),
                        ]) {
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
                        // lets the next quiescent round retire the next one.
                        // MINIMUM, not `or`. `or` consulted the parked
                        // position only when the time side had already drained,
                        // so while `safe_floor` was Some the published floor
                        // walked straight past positions this operator had not
                        // released yet -- release on the cycle is deferred to
                        // quiescence, so almost everything is unreleased for
                        // almost the whole run. `cover_target` then found no
                        // element covering the emission and fell back to its
                        // clamp, relabelling a tp-2 verdict as tp 23. That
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
                        crate::types::settled_floor([
                            time_frontier.frontier(),
                            data_frontier.frontier(),
                        ])
                        .is_none()
                            || (quiescent && parked_after.is_none() && results.is_empty()),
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
        let mut obs_seq: ObservationSequence = ObservationSequence::init();
        let mut results: HashMap<Valuation, Vec<TransmissionRange>> = HashMap::with_capacity_and_hasher(8, Default::default());

        let mut max_tp: Option<usize> = None;

        // PER-EDGE SUMMARY (OPEN ISSUE 2); see the note on `once_finite`. Outside
        // a cycle the summary is redundant, because the owed set is computed from
        // the input frontiers and so already covers every message that can still
        // arrive; `Never` resolves to `Top` and constrains no frontier, handing
        // the job to the capability set. This operator needs no other change for
        // it: unlike the since pair it parks NO arrival mints and every input
        // already joins the open tail, which is exactly the precondition that
        // makes dropping the summary safe.
        //
        // Reachable only now that this operator receives the caller's options
        // (dataflow_constructor.rs, the NegSince arm): under `default_options()`
        // `is_in_let_past` was pinned false, so it could not tell a cycle from a
        // straight line and had to keep the widening unconditionally.
        let in_cycle = options.get_is_in_let_past();
        let summary = if interval.get_start() == 0 {
            crate::types::TpOffset::By(0)
        } else if in_cycle {
            crate::types::TpOffset::By(1)
        } else {
            crate::types::TpOffset::Never
        };
        // Same pair `since_finite` carries, and for the same reason. OUTSIDE a
        // cycle every input joins the owed open tail, which covers each arrival
        // and makes the `Never` summary safe. INSIDE one the rhs is the feedback
        // edge, and a tail waiting on the loop's own output is a deadlock: the
        // owed floor becomes min(time, lhs, our-own-output-raised-by-`By(1)`)
        // and can never advance. `neg_since` had no such branch and folded all
        // THREE inputs into the tail unconditionally, so every LETPAST that put
        // the recursion on its right operand hung (measured: exit 134, no
        // verdicts, at 1 and 4 workers, on a 24-timepoint trace).
        let covering_summary = interval.get_start() != 0 && !in_cycle;
        let off_set = if interval.get_start() == 0 { 0usize } else { 1usize };

        let output_stream = self.past_ternary_frontier(
            rhs_stream,
            time_stream,
            Pipeline,
            Pipeline,
            Pipeline,
            "Negative Since",
            summary,
            move |capability, _| {
                // The owed-islands capability set, hulls form: downgraded as
                // the LAST statement of every activation to the owed antichain of
                // `owed_hulls` over all THREE inputs. Every input joins the open
                // tail, so with nothing gapped the floor is the old settled floor
                // and the guarantee the old comment fought for (never advance
                // past outstanding betas) is preserved. Bounded islands
                // additionally become CLAIMS, so a gap passes through.
                let mut state_cleaner = TemporalStateCleanerGeneral::init(
                    options.get_past_temporal_clean_up(),
                    options.get_clean_up_step(),
                    options.get_clean_up_threshold(),
                );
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
                        state_cleaner.register_time(time.time().clone());
                        if let Some((tp, _)) = time.time().bounds() {
                            max_tp = if let Some(curr_max_tp) = max_tp {
                                Some(max(curr_max_tp, tp))
                            } else {
                                Some(tp)
                            };
                            let ts = data.flat_map(|d| d.drain(..)).next().unwrap();
                            if !(interval.is_infinite() && interval.get_start() == 0) {
                                obs_seq.insert(tp, ts);
                            }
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
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                if !alphas.contains_key(&tuple) {
                                    state_cleaner.register_data(tuple.clone());
                                    alphas.insert(
                                        tuple.clone(),
                                        init_overlap_free_partial_neg_since(interval),
                                    );
                                }

                                let pseq = alphas.get_mut(&tuple).unwrap();
                                flatten_transmission_ranges(sats).iter().for_each(|tp| {
                                    pseq.insert_alpha(*tp, &mut obs_seq);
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
                            // Mint-at-arrival, the other half of excluding this
                            // input from the tail: the owed set no longer covers
                            // what this message can cause, so the message's own
                            // capability must. Park an exact-or-open island for
                            // this activation; the end-of-activation downgrade
                            // drops it again. Without the mint, dropping the rhs
                            // from the tail would trade a deadlock for silent
                            // verdict loss. Outside a cycle nothing is mintable
                            // under `Never` and nothing needs to be.
                            if !covering_summary {
                                caps.insert(if off_set == 0 {
                                    // A `By(0)` connection makes only the exact
                                    // point mintable. Unreachable inside a cycle
                                    // anyway: the gate requires the recursion to
                                    // be strictly past-guarded, so a window
                                    // starting at 0 cannot host one.
                                    time.delayed(&TimePoint(tp), 0)
                                } else {
                                    // Through `By(1)` the message legally mints an
                                    // OPEN island, which is also the honest reach:
                                    // it may cause output at tp+1 and beyond. An
                                    // exact island cannot carry a span, and a
                                    // batch covered by the UNION of exact islands
                                    // but by no single one is silently dropped.
                                    time.delayed(&crate::types::TDataTime::open(tp + off_set), 0)
                                });
                            }
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                let key_assignments =
                                    split_keys_values(tuple.clone(), &rhs_index_location);
                                if !alphas.contains_key(&key_assignments) {
                                    state_cleaner.register_data(key_assignments.clone());
                                    alphas.insert(
                                        key_assignments.clone(),
                                        init_overlap_free_partial_neg_since(interval),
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
                    // `SettledCut::scalar(f)` is the pre-gap behaviour exactly,
                    // so an ungapped frontier reproduces the old bound for every
                    // entry by construction rather than by measurement.
                    let eos_bound = max_tp.unwrap_or(0) + 1;
                    let cut =
                        crate::types::SettledCut::from_frontier(lhs_frontier.frontier(), eos_bound);

                    // Resolve only the HOT keys via the agenda instead of
                    // scanning every alpha. Keys with no pending subscriber
                    // (min_tp None) are absent from the index and compute_sats
                    // would emit nothing for them, so skipping them is
                    // verdict-neutral. The selection bound is the tail, not the
                    // collapsed floor: a key anchored above a straggler island
                    // can still resolve. Per-record gating happens inside
                    // compute_sats; this is only the O(hot) selection.
                    let hot: Vec<(usize, Vec<Constant>)> = key_index
                        .range(..(cut.ceiling().saturating_add(1), Vec::new()))
                        .cloned()
                        .collect();
                    for (old_min, tuple) in hot {
                        let Some(betas) = alphas.get_mut(&tuple) else {
                            // Stale agenda entry: GC dropped the key. The rebuild
                            // below keeps this from happening; drop it rather than
                            // aborting the worker if it ever does.
                            key_index.remove(&(old_min, tuple));
                            continue;
                        };
                        let range = state_cleaner.get_mut(&tuple);
                        for (tup, vals) in betas.compute_sats(&cut, &mut obs_seq, range) {
                            if !vals.is_empty() {
                                ranges_to_result(tup, vals, &mut results);
                            }
                        }
                        // Re-slot the key. compute_sats does NOT advance min_tp
                        // (it is the smallest stored ANCHOR, not a resolution
                        // pointer; keys leave the agenda only through GC), so
                        // this normally re-inserts the same slot; it is kept
                        // because the GC drain CAN move it.
                        let new_min = betas.min_tp();
                        key_index.remove(&(old_min, tuple.clone()));
                        if let Some(nm) = new_min {
                            key_index.insert((nm, tuple));
                        }
                    }
                    #[cfg(debug_assertions)]
                    {
                        // I1: every agenda entry mirrors a live key whose current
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
                                // I1, per visited key: clean_up drains subscribers
                                // and parked betas, which moves the key's earliest
                                // pending tp, and a removed key must leave the
                                // agenda: the islands-aware hot set selects the
                                // whole agenda, so a stale entry would be
                                // dereferenced. Only visited keys change, so
                                // syncing them replaces the rebuild from every key.
                                // Keys with no pending subscriber stay OUT of the
                                // index by design.
                                let old_min = inner_map.min_tp();
                                let verdict = inner_map.clean_up(
                                    frontier_tp,
                                    &mut obs_seq,
                                    state_cleaner.get_mut(a_key),
                                );
                                let new_min = inner_map.min_tp();
                                if old_min != new_min {
                                    if let Some(om) = old_min {
                                        key_index.remove(&(om, a_key.clone()));
                                    }
                                    if let Some(nm) = new_min {
                                        key_index.insert((nm, a_key.clone()));
                                    }
                                }
                                if CleanUp::CleanUp == verdict {
                                    debug_assert!(new_min.is_none(), "neg_since removed a key with a pending beta");
                                    to_remove.push(a_key.clone());
                                }
                            }
                        }
                        for key in to_remove {
                            let _ = alphas.remove(&key);
                            state_cleaner.remove_data(&key);
                        }
                    }

                    // Last statement on purpose: every emission above minted
                    // from the pre-downgrade set. The tail spans all THREE
                    // inputs; None (no floors anywhere) empties the set and
                    // closes the output frontier.
                    // Publish the owed HULLS. Unlike the since pair, NO input
                    // is excluded from the open tail: this operator parks no
                    // mint-at-arrival islands, and its immediate beta emissions
                    // are covered precisely BY keeping the rhs floor in the tail.
                    // Every input therefore contributes guaranteed claims, and
                    // with no bounded islands anywhere this is exactly the old
                    // three-input settled floor.
                    //
                    // Sound only because the sweep above defers PER RECORD: an
                    // emission held back by island [p,q] comes from an entry
                    // whose anchor is at or below q, so its timestamp is at most
                    // ts(q) and the dilation of [p,q] bounds it. Under the old
                    // per-key bound this failed, and the claims silently dropped
                    // verdicts at the emission.
                    crate::types::downgrade_owed_hulls(
                        &mut caps,
                        if covering_summary {
                            // No cycle: every input joins the OPEN TAIL, so the
                            // owed set covers each arrival and no mint is needed.
                            owed_hulls(
                                time_frontier.frontier(),
                                &[lhs_frontier.frontier(), rhs_frontier.frontier()],
                                &[],
                                &mut obs_seq,
                                &interval,
                            )
                        } else {
                            // On the cycle the rhs is feedback-capable, so it
                            // contributes bounded ISLANDS and no open floor; the
                            // arrival mints above carry what the tail no longer
                            // covers.
                            owed_hulls(
                                time_frontier.frontier(),
                                &[lhs_frontier.frontier()],
                                &[rhs_frontier.frontier()],
                                &mut obs_seq,
                                &interval,
                            )
                        },
                    );
                }
            },
        );

        (rhs_attrs.clone(), output_stream)
    }
}
