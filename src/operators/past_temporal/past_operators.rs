use std::cmp::max;
use std::ops::Range;

use crate::building_blocks::progress_data_structures::frontiered_notificator_with_state::NotificatorWithMemory;
use crate::building_blocks::state_cleaner_data_structures::temporal_state_cleaner::TemporalStateCleanerSpecial;
use crate::dataflow_constructor::dataflow_constructor::{MonitorReturn, MonitorStream, TimeStream};
use crate::parser::formula_syntax_tree::{AggFunc, Constant};
use crate::timeunits::TimeInterval;
use crate::types::TDataTime::TimePoint;
use crate::types::{get_first_and_last, get_last_elem, OperatorOptions, TDataTime, TransmissionRange};
use timely::dataflow::channels::pact::Pipeline;
use timely::dataflow::operators::{FrontierNotificator, Operator};
use timely::progress::frontier::AntichainRef;
use timely::progress::Timestamp;

use crate::operators::aggregation::aggregation::{get_group_by_indices, get_term_index};
use crate::operators::aggregation::table::{AggregationTable, Erosion};
use crate::operators::data_structures::observation_sequence::{InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::data_structures::overlap_free_partial_sequences::past_since::overlap_free_partial_sequence::{init_overlap_free_partial_since, OverlapFreePartialSequencesPast};
use crate::operators::data_structures::overlap_free_sequences::past_once::overlap_free_sequence::{init_overlap_free_past_once, init_overlap_free_past_prev, OverlapFreeSequencesPast};
use crate::operators::data_structures::types::CleanUp;
use crate::operators::data_structures::types::CleanUp::Keep;
use crate::operators::non_temporal_shared_functions::{get_common_variables, split_keys};
use crate::operators::operator_templates::past_operators_template::PastOperatorsTemplate;
use crate::operators::framework::{
    past_window_capability, Aggregate, AggregateWindow, DatedOrder, EndPath, EosGate, HullsProgress, SweepMode, TemporalOp, TimePath, Verdicts, VisitOrder, WalkRule,
};
use crate::operators::past_temporal::once_due::OnceDue;
use crate::operators::past_temporal::once_family::Once;
use crate::operators::past_temporal::not_since_family::NotSince;
use crate::operators::past_temporal::since_family::Since;
use crate::operators::due_windows::reach::moved_down;
use crate::operators::past_temporal::since_due::SinceDue;
use crate::operators::past_temporal::past_shared_functionalities::{once_message_selector_in_letpast, since_message_selector};
use crate::operators::temporal_shared_functions::step_selector;
use crate::core::high_water::{HighWater, TimeInput};
use crate::core::projection::{OutOfRange, Projection};
use crate::core::run::Run;
use crate::progress::cycle::{published_floor, CycleInputs, CycleOperator, CyclePorts};
use crate::progress::frontiers::{time_domain_ceiling, Frontiers, Input, InputSet, Port};
use crate::progress::output::{OutputStage, EMISSION_CHECKS};
use crate::progress::owed::OwedSet;
use crate::progress::settled::{SettledView, TimedView, TopRule, EOS_UNBOUNDED};
use crate::progress::time_message::TimeMessage;
use crate::state::agenda::Stale;
use crate::state::store::{Entry, KeyedStore};

/// The resolved timestamp of `tp`: Some(ts) iff the timestamp of `tp` has
/// been delivered (an exact `Literal` segment). The tp-indexed queries are
/// unusable here: their bin location falls back to the last segment for
/// unknown tps and returns another tp's timestamp.
pub(crate) fn resolved_ts(obs_seq: &mut ObservationSequence, tp: usize) -> Option<usize> {
    use crate::operators::data_structures::observation_sequence::InfinityIntervals;
    match obs_seq.interval_at(tp) {
        InfinityIntervals::Literal(a, b) if a == tp => Some(b),
        _ => None,
    }
}

/// The timestamp the aggregations' release erodes a settled stretch
/// `[stretch_lo, _]` from: that of the live tp `stretch_lo - 1` once it has
/// one, otherwise that of the first tp at or above the stretch that has its
/// timestamp (`stretch_lo` itself under the timestamp contract, which gives
/// a settled time point its timestamp). This is the reach bound
/// `PastHulls::owed` gives the live stretch ending at `stretch_lo - 1` (its
/// own timestamp, else that of the first time point above it that has its
/// timestamp), so every position the erosion leaves parked lies inside that
/// stretch's claim. A settled stretch starting at 0 has no live tp below it;
/// the scalar pass releases it.
fn erosion_anchor_ts(obs_seq: &mut ObservationSequence, stretch_lo: usize) -> Option<usize> {
    let Some(below) = stretch_lo.checked_sub(1) else {
        return resolved_ts(obs_seq, 0);
    };
    resolved_ts(obs_seq, below).or_else(|| {
        let u = obs_seq.first_resolved_tp(stretch_lo)?;
        resolved_ts(obs_seq, u)
    })
}

/// A record of ONCE's operand goes into its key's structure: under a bounded
/// window every beta of it, an alike run at a time where the structure has
/// range rules (`insert_betas`); under an unbounded window its first beta
/// alone. Returns the positions emitted.
pub(crate) fn insert_once_record(
    beta: &mut dyn OverlapFreeSequencesPast,
    interval: TimeInterval,
    sats: &Vec<TransmissionRange>,
    obs_seq: &mut ObservationSequence,
) -> Vec<Range<usize>> {
    if interval.is_infinite() {
        beta.insert_beta(get_first_and_last(sats).0, obs_seq)
    } else {
        beta.insert_betas(sats, obs_seq)
    }
}

/// Cuts `ranges` at `ceiling`: the time points above it go. Returns whether
/// any time point is left.
pub(crate) fn cut_above(ranges: &mut Vec<TransmissionRange>, ceiling: usize) -> bool {
    ranges.retain_mut(|range| {
        if range.start() > ceiling {
            return false;
        }
        if range.end() > ceiling {
            range.set_range(range.start(), ceiling);
        }
        true
    });
    !ranges.is_empty()
}

/// The past temporal operators' owed set on a gapped input: one bounded
/// claim per live stretch of an input, dilated to a SOUND bound on its
/// emission reach, plus the time-driven open tail (joined by the open floor
/// of the deadlock-safe data inputs). Its buffers are reused from one
/// activation to the next.
///
/// Reach bound: an emission caused by a pending record on the live stretch
/// `[a, b]` (a timestamp arriving there, or a beta arriving there and
/// matching resolved timestamps) lands at tps `t >= a` with
/// `ts(t) <= ts(record) + window_end`. By ts monotonicity the record's ts is
/// at most `ts(b)`. When `b`'s timestamp has already been delivered (a fact
/// carries its tp's timestamp on arrival, long before the tp's claim retires
/// the stretch) and the stretch is GUARANTEED, `u = b`; otherwise `u` is the
/// first RESOLVED time point above the stretch. Either way every reachable
/// `t` has `ts(t) <= ts(u) + window_end`; the claim ends just before the
/// first time point whose timestamp lies beyond that bound
/// (`ObservationSequence::first_resolved_beyond`): every time point below it
/// has a timestamp within the bound or none yet, which can still be within
/// it. For a SINCE the same bound holds for all three triggers through the
/// witness chain: a satisfaction at `t` has a beta witness `j <= t` with
/// `ts(t) <= ts(j) + window_end` and alphas on all of `(j, t]`, so a trigger
/// at a tp `k` of the stretch implies `j <= k` and
/// `ts(t) <= ts(j) + window_end <= ts(k) + window_end <= ts(u) + window_end`.
/// Both bounds are computed over the resolved set, which only grows, so a
/// claim SHRINKS activation over activation and stays parentable in the
/// capability set, as long as each element's claim is published on its own:
/// merged, the claims of two elements form a span that no single capability
/// parents once the two elements' capabilities differ.
///
/// "Resolved" means the tp's timestamp was delivered: read off the delivered
/// timestamps (`ObservationSequence::first_resolved_tp`), not off the time
/// frontier. A fact line carries its time point's timestamp, so a time point
/// can have its timestamp while it is still live on the time input, at or
/// above the time input's open element too; a settled time point has its
/// timestamp. In a closed time domain no time point exists above the
/// ceiling, so a bounded window's reach that no delivered timestamp bounds
/// yet ends there.
///
/// The open tail joins the time input and the tail ports: every port off the
/// LETPAST cycle and, on it, a port read negated (the left operand of NOT
/// SINCE) or the left operand of SINCE, whose floor climbs one trip round the
/// loop per activation up to the time domain's ceiling. The open part of a
/// feedback port's frontier is deliberately ignored: waiting on it is the
/// LETPAST deadlock. Its bounded elements ARE claimed, as best effort. They
/// are what can still arrive there: rounds in flight and exact capabilities
/// upstream on the loop, which retire with them; live stretches of base
/// predicates joined into the loop after the guard; live stretches of the
/// time input passed through a two-input guard's time input; other
/// operators' claims on the loop; and this operator's own bounded
/// capabilities, reflected back unchanged through the `By(0)` feedback edge.
/// Their reach is therefore always taken from the first time point ABOVE the
/// stretch that has its timestamp: a claim then ends strictly above its
/// stretch, no capability parents the claim of its own reflection, and
/// nothing pins teardown.
///
/// A negated SINCE ([`holding_undated`](Self::holding_undated)) also owes the
/// time points without a timestamp right below each live element of the time
/// input, with the element. Its bounded window's verdict at such a time point
/// holds only if it holds for every timestamp the time point can still have,
/// which the next time point with a timestamp bounds. That timestamp comes
/// with a time message after the time input has settled the time point, and
/// the verdict goes out then. So the verdict can still come while every time
/// point between it and a live one of the time input lacks a timestamp: a
/// timestamp delivered further up bounds it less tightly, and the verdict can
/// wait for the nearer one. Unbounded windows never read that bound.
#[derive(Debug, Default)]
pub(crate) struct PastHulls {
    /// The time input and the tail ports, as last read.
    tail: SettledView,
    /// One live stretch per bounded frontier element, tagged guaranteed.
    stretches: Vec<(usize, usize, bool)>,
    /// One claim per stretch, tagged as its stretch.
    claims: Vec<(usize, usize, bool)>,
    /// Owe the time points without a timestamp below the time input's live
    /// elements (a negated SINCE).
    hold_undated: bool,
}

impl PastHulls {
    /// The hulls of a negated SINCE, which owe the time points without a
    /// timestamp below the time input's live elements.
    pub(crate) fn holding_undated() -> Self {
        PastHulls { hold_undated: true, ..PastHulls::default() }
    }

    /// The owed set, written into `out`: the claims of the live stretches of
    /// the time input, of `tail_frontiers` (guaranteed) and of
    /// `feedback_frontiers` (best effort, the feedback ports), and the open
    /// floor of the time input and `tail_frontiers`.
    pub(crate) fn owed<'a, 'f: 'a>(
        &mut self,
        time_frontier: AntichainRef<'f, TDataTime>,
        tail_frontiers: impl Iterator<Item = &'a AntichainRef<'f, TDataTime>>,
        feedback_frontiers: impl Iterator<Item = &'a AntichainRef<'f, TDataTime>>,
        obs_seq: &mut ObservationSequence,
        interval: &TimeInterval,
        out: &mut OwedSet,
    ) {
        // Output floor: a `ONCE/SINCE [k>=1, _]` never emits at tp 0 and its
        // initial capability is open(1); a claim below the floor is
        // unparentable, and an unparentable TAIL empties the capability set
        // (observed: owed=[open(0)] against caps={open(1)} dropping every
        // later time-driven emission).
        let out_floor: usize = if interval.get_start() == 0 { 0 } else { 1 };
        // The owed OPEN floor additionally folds in the deadlock-safe data
        // inputs' open elements (the tail ports, the lhs of a since): their
        // pending stretch has no reach bound, exactly the pre-hull tail role.
        // The feedback ports (`feedback_frontiers`) contribute NO open floor:
        // waiting on the loop's own output deadlocks the loop.
        let tail = self.reread_tail(time_frontier, tail_frontiers, out_floor);

        // The TIME DOMAIN CEILING. The tail below folds the tail ports' open
        // elements, and on a LETPAST cycle a tail port that reads the feedback
        // holds this operator's own output raised by the guards on the loop:
        // publish `open(f)`, it returns as `open(f+1)`, and the tail chases
        // itself one tp per activation without bound (measured: 1.9M `SETTLED`
        // lines on a 24-tp trace). A claim lying wholly above the ceiling is
        // vacuous, because the time input is the sole authority on which tps
        // exist and a past operator only emits at existing tps, so dropping it
        // loses nothing and breaks the recurrence.
        let ceiling: Option<usize> = time_domain_ceiling(time_frontier, || obs_seq.highest_resolved_tp());

        // One claim per live stretch, one stretch per bounded frontier
        // element, tagged by source class. GUARANTEED stretches come from the
        // time input and the tail ports: they can only emerge from open
        // elements already inside the floor, so their claims (and
        // unboundable-reach folds into the open floor) always have a covering
        // parent. BEST-EFFORT stretches come from the feedback ports, whose
        // open elements are deliberately outside the floor: a stretch
        // emerging from one can sit BELOW the current capability floor, where
        // a claim is unparentable and a fold would REGRESS the tail
        // (observed: owed=[open(1)] against caps={open(2)} when a feedback
        // message materialised under the tail). Their bounded claims
        // are pure refinements over the pre-hull design (which covered these
        // inputs by mint-at-arrival alone), so an unparentable one is dropped
        // silently and an unboundable one is skipped, never folded into the
        // floor.
        self.stretches.clear();
        self.stretches.extend(self.tail.stretch_elements().map(|r| (r.lo, r.hi, true)));
        self.stretches.extend(
            feedback_frontiers
                .flat_map(|f| f.iter())
                .filter_map(|el| el.bounds())
                .filter(|(_, hi)| *hi != usize::MAX)
                .map(|(a, b)| (a, b, false)),
        );
        self.stretches.sort_unstable();
        self.stretches.dedup();

        // A tail above the time domain is the ratchet, not an obligation.
        let mut open_floor: Option<usize> = match (tail, ceiling) {
            (Some(f), Some(c)) if f > c => None,
            (t, _) => t,
        };

        // A negated SINCE's bounded window: each live element of the time
        // input owes the time points without a timestamp right below it, the
        // open one by its floor, a bounded one as part of its stretch. Each
        // was owed while it was live, and the run below an element only
        // shrinks as timestamps come, so the claims stay parentable.
        if self.hold_undated && !interval.is_infinite() {
            for (lo, hi) in time_frontier.iter().filter_map(|el| el.bounds()) {
                let from = obs_seq.undated_run_below(lo).max(out_floor);
                if from >= lo || ceiling.is_some_and(|c| from > c) {
                    continue;
                }
                if hi == usize::MAX {
                    open_floor = Some(open_floor.map_or(from, |f| f.min(from)));
                } else {
                    self.stretches.push((from, hi, true));
                }
            }
            self.stretches.sort_unstable();
            self.stretches.dedup();
        }
        self.claims.clear();
        for &(a, b, guaranteed) in &self.stretches {
            // The output floor clamps the CLAIM, not the stretch. A stretch
            // wholly below the floor still has REACH above it: a `[a>=1, b]`
            // operator cannot emit at tp 0, but a record pending at tp 0
            // causes emissions at tps 1..dilate(0). Clamping the stretch first
            // dropped those claims entirely, which was invisible while the
            // `By(1)` summary was covering the same span with `open(1)`, and
            // became an unsound frontier advance the moment the summary went
            // away (observed: a late fact at tp 0 with `SINCE[1,3]` publishing
            // a bare `open(tail)` and declaring tps 1..3 settled while they
            // still depended on tp 0).
            let end: Option<usize> = (|| {
                if interval.is_infinite() {
                    return None; // an unbounded window reaches forever
                }
                // A stretch whose last tp already has its timestamp is bounded
                // by that timestamp itself: it arrived with `b`'s first fact,
                // while the time input's element for `b` retires only with
                // `b`'s claim. Using the next resolved tp instead held, e.g., a
                // `NOT ONCE[1,60]` verdict until the claim of the tp just
                // BEFORE its window, a tp with its timestamp outside the window
                // but still waiting for a late fact.
                //
                // GUARANTEED stretches only. A feedback stretch can be this
                // operator's own capability reflected through the `By(0)`
                // feedback edge, and bounded by its own timestamp its claim can
                // be the stretch itself, which that capability then parents:
                // the capability holds itself for ever (observed: a LETPAST
                // whose `ONCE[1,10)` kept `[1,2]` once the input ended without
                // a final watermark, and the monitor never exited). Through the
                // next resolved tp a feedback claim always ends strictly above
                // its stretch.
                let own_ts = if guaranteed { resolved_ts(obs_seq, b) } else { None };
                let ts_u = match own_ts {
                    Some(ts_b) => ts_b,
                    None => {
                        // Above every delivered timestamp the reach stays
                        // unbounded.
                        let u = obs_seq.first_resolved_tp(b + 1)?;
                        resolved_ts(obs_seq, u)?
                    }
                };
                let bound = ts_u.saturating_add(interval.get_raw_end());
                // The claim ends just before the first time point whose
                // timestamp lies beyond the bound: `f - 1 >= u >= b`, and
                // `u > b` for every feedback stretch.
                let f = obs_seq.first_resolved_beyond(bound)?;
                Some(f - 1)
            })();
            // In a closed time domain no time point exists above the ceiling,
            // so a reach that no delivered timestamp bounds yet ends there.
            let end = match end {
                None if guaranteed && !interval.is_infinite() => ceiling,
                end => end,
            };
            let a = a.max(out_floor);
            match (end, guaranteed) {
                // An empty claim means the stretch's whole reach is below the
                // operator's output floor, so it genuinely owes nothing for it.
                (Some(end), g) => {
                    // Only ever SHRINKS a claim, so forward-only still holds.
                    let end = ceiling.map_or(end, |c| end.min(c));
                    if a <= end {
                        self.claims.push((a, end, g));
                    }
                }
                // Not optional: under `interval.is_infinite()` the reach
                // closure returns `None` on its first line, so in
                // `since_infinite` EVERY stretch takes this arm and would
                // bypass the cap.
                (None, true) => {
                    if ceiling.map_or(true, |c| a <= c) {
                        open_floor = Some(open_floor.map_or(a, |fl| fl.min(a)));
                    }
                }
                (None, false) => {} // feedback stretch: mints cover, never fold
            }
        }

        // One owed element PER claim, deliberately NOT merged and NOT
        // truncated under the open floor. Merging fuses two separately
        // parentable claims into a span no single capability parents;
        // truncation splits a claim's cover across bounded-part + tail, and
        // when the tail later advances the claim re-materialises wider than
        // any single element (observed: owed=[Interval(1,4)] against
        // caps={Interval(1,3), open(4)}). Per stretch a full claim only
        // shrinks, so untruncated separate elements stay parentable; the
        // capability set minimises contained targets.
        self.claims.sort_unstable();
        self.claims.dedup();
        out.clear();
        for &(a, b, guaranteed) in &self.claims {
            if open_floor.is_some_and(|f| a >= f) {
                continue; // fully covered by the open tail
            }
            if guaranteed {
                out.push_guaranteed(TDataTime::covering(a, b));
            } else {
                out.push_best_effort(TDataTime::covering(a, b));
            }
        }
        if let Some(f) = open_floor {
            out.push_guaranteed(TDataTime::open(f));
        }
    }

    /// Reads the time input and `tail_frontiers` afresh and returns the owed
    /// open floor: the lowest `lo` of an open element among them, raised to
    /// the output floor `out_floor`; `None` when none is open.
    fn reread_tail<'a, 'f: 'a>(
        &mut self,
        time_frontier: AntichainRef<'f, TDataTime>,
        tail_frontiers: impl Iterator<Item = &'a AntichainRef<'f, TDataTime>>,
        out_floor: usize,
    ) -> Option<usize> {
        self.tail.reread(std::iter::once(time_frontier).chain(tail_frontiers.copied()));
        self.tail.tail().map(|lo| lo.max(out_floor))
    }
}

pub trait PastOperators<'scope, T: Timestamp> {
    fn since(
        self,
        rhs_stream: MonitorStream<'scope, T>,
        time_stream: TimeStream<'scope, T>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions,
    ) -> MonitorReturn<'scope, T>;

    #[cfg(test)]
    fn since_finite(
        self,
        rhs_stream: MonitorStream<'scope, T>,
        time_stream: TimeStream<'scope, T>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions,
    ) -> MonitorReturn<'scope, T>;

    #[cfg(test)]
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


    fn once(
        self,
        time_stream: TimeStream<'scope, T>,
        attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions,
    ) -> MonitorReturn<'scope, T>;

    #[cfg(test)]
    fn once_finite(
        self,
        time_stream: TimeStream<'scope, T>,
        attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions,
    ) -> MonitorReturn<'scope, T>;

    #[cfg(test)]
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
    /// SINCE over `interval`, bounded or not: the window decides the walk. A
    /// bounded window walks every key from a band at 0 and the agenda's keys
    /// from a band above it; an unbounded one walks every key at every time
    /// message, without an agenda. Under tp = ts the per-time-message sweep
    /// and the agenda that steers it are skipped (see `skipped_sweep`); test
    /// builds still run it and check that it would not have changed a key. A
    /// timestamp is filed with the due windows after the sweep.
    fn since(
        self,
        rhs_stream: MonitorStream<'scope, TDataTime>,
        time_stream: TimeStream<'scope, TDataTime>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions,
    ) -> MonitorReturn<'scope, TDataTime> {
        let rhs_index_location = get_common_variables(lhs_attrs.clone(), rhs_attrs.clone()).1;
        let rhs_key = Projection::new(rhs_index_location, rhs_attrs.len(), OutOfRange::Skip);
        let bounded = !interval.is_infinite();
        let sweep = if options.tp_eq_ts() { SweepMode::Identity { check: cfg!(test) } } else { SweepMode::Sweep };
        let (walk, agenda) = if bounded { (WalkRule::FullAtZero, !options.tp_eq_ts()) } else { (WalkRule::FullAlways, false) };
        let path = TimePath { dated: DatedOrder::AfterWalk, sweep, walk, agenda };
        let end = EndPath { cut_at_ceiling: false, visit: VisitOrder::AfterFlush, eos: EosGate::Never };
        let obs = ObservationSequence::new(options.lookup());
        // The summary of each input and the role of each port, from where the
        // plan puts the LETPAST feedback; see the note on `once`. Either
        // operand can read the feedback; a right operand that does joins the
        // owed set through its bounded elements only, and its arrivals mint.
        let cycle = CycleInputs::new(
            CycleOperator::Since { starts_at_zero: interval.get_start() == 0 },
            InputSet::ALL,
            options.cycle_ports(),
        );
        let summaries = cycle.summaries();

        let output_stream = self.past_ternary_frontier(
            rhs_stream,
            time_stream,
            Pipeline,
            Pipeline,
            Pipeline,
            "Since",
            summaries,
            move |capability, _| {
                let progress = HullsProgress::new(past_window_capability(capability, interval), interval, cycle, &[Port::Beta], PastHulls::default());
                let family = Since::new(interval, rhs_key);
                let due = SinceDue::new(interval);
                let mut op = TemporalOp::new("since", family, due, path, end, obs, Verdicts, progress);
                move |(time_input, time_frontier), (lhs_input, lhs_frontier), (rhs_input, rhs_frontier), output| {
                    time_input.for_each_time(|time, data| {
                        op.on_time(time.time(), TimeMessage::read(time.time(), data.flat_map(|d| d.drain(..))));
                    });
                    lhs_input.for_each_time(|time, data| {
                        op.on_data(Port::Alpha, &time, data.flat_map(|d| d.drain(..)));
                    });
                    rhs_input.for_each_time(|time, data| {
                        op.on_data(Port::Beta, &time, data.flat_map(|d| d.drain(..)));
                    });
                    op.end_activation(
                        time_frontier.frontier(),
                        &[lhs_frontier.frontier(), rhs_frontier.frontier()],
                        |cap, part| output.session(cap).give_container(part),
                    );
                }
            },
        );

        (rhs_attrs.clone(), output_stream)
    }

    /// The bounded arm of `since` as it was built apart, kept as its twin
    /// (`operators::twin`).
    #[cfg(test)]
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
        let rhs_key = Projection::new(rhs_index_location, rhs_attrs.len(), OutOfRange::Skip);
        // tp = ts: the per-time-message sweep and the agenda that steers it is skipped (see
        // `skipped_sweep`); test builds still run it and check that it would
        // not have changed a key. A timestamp is filed with the due windows
        // after the sweep.
        let sweep = if options.tp_eq_ts() { SweepMode::Identity { check: cfg!(test) } } else { SweepMode::Sweep };
        let path = TimePath { dated: DatedOrder::AfterWalk, sweep, walk: WalkRule::FullAtZero, agenda: !options.tp_eq_ts() };
        let end = EndPath { cut_at_ceiling: false, visit: VisitOrder::AfterFlush, eos: EosGate::Never };
        let obs = ObservationSequence::new(options.lookup());
        // The summary of each input and the role of each port, from where the
        // plan puts the LETPAST feedback; see the note on `once`. Either
        // operand can read the feedback; a right operand that does joins the
        // owed set through its bounded elements only, and its arrivals mint.
        let cycle = CycleInputs::new(
            CycleOperator::Since { starts_at_zero: interval.get_start() == 0 },
            InputSet::ALL,
            options.cycle_ports(),
        );
        let summaries = cycle.summaries();

        let output_stream = self.past_ternary_frontier(
            rhs_stream,
            time_stream,
            Pipeline,
            Pipeline,
            Pipeline,
            "Since finite",
            summaries,
            move |capability, _| {
                let progress = HullsProgress::new(past_window_capability(capability, interval), interval, cycle, &[Port::Beta], PastHulls::default());
                let family = Since::new(interval, rhs_key);
                let due = SinceDue::new(interval);
                let mut op = TemporalOp::new("since_finite", family, due, path, end, obs, Verdicts, progress);
                move |(time_input, time_frontier), (lhs_input, lhs_frontier), (rhs_input, rhs_frontier), output| {
                    time_input.for_each_time(|time, data| {
                        op.on_time(time.time(), TimeMessage::read(time.time(), data.flat_map(|d| d.drain(..))));
                    });
                    lhs_input.for_each_time(|time, data| {
                        op.on_data(Port::Alpha, &time, data.flat_map(|d| d.drain(..)));
                    });
                    rhs_input.for_each_time(|time, data| {
                        op.on_data(Port::Beta, &time, data.flat_map(|d| d.drain(..)));
                    });
                    op.end_activation(
                        time_frontier.frontier(),
                        &[lhs_frontier.frontier(), rhs_frontier.frontier()],
                        |cap, part| output.session(cap).give_container(part),
                    );
                }
            },
        );

        (rhs_attrs.clone(), output_stream)
    }

    /// The unbounded arm of `since` as it was built apart, kept as its twin
    /// (`operators::twin`).
    #[cfg(test)]
    fn since_infinite(
        self,
        rhs_stream: MonitorStream<'scope, TDataTime>,
        time_stream: TimeStream<'scope, TDataTime>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions,
    ) -> MonitorReturn<'scope, TDataTime> {
        let rhs_index_location = get_common_variables(lhs_attrs.clone(), rhs_attrs.clone()).1;
        let rhs_key = Projection::new(rhs_index_location, rhs_attrs.len(), OutOfRange::Skip);
        // tp = ts: the per-time-message sweep is skipped (see
        // `skipped_sweep`); test builds still run it and check that it would
        // not have changed a key. A timestamp is filed with the due windows
        // after the sweep.
        let sweep = if options.tp_eq_ts() { SweepMode::Identity { check: cfg!(test) } } else { SweepMode::Sweep };
        let path = TimePath { dated: DatedOrder::AfterWalk, sweep, walk: WalkRule::FullAlways, agenda: false };
        let end = EndPath { cut_at_ceiling: false, visit: VisitOrder::AfterFlush, eos: EosGate::Never };
        let obs = ObservationSequence::new(options.lookup());
        // The summary of each input and the role of each port, from where the
        // plan puts the LETPAST feedback; see the note on `once`. Either
        // operand can read the feedback; a right operand that does joins the
        // owed set through its bounded elements only, and its arrivals mint.
        let cycle = CycleInputs::new(
            CycleOperator::Since { starts_at_zero: interval.get_start() == 0 },
            InputSet::ALL,
            options.cycle_ports(),
        );
        let summaries = cycle.summaries();

        let output_stream = self.past_ternary_frontier(
            rhs_stream,
            time_stream,
            Pipeline,
            Pipeline,
            Pipeline,
            "Since infinite",
            summaries,
            move |capability, _| {
                let progress = HullsProgress::new(past_window_capability(capability, interval), interval, cycle, &[Port::Beta], PastHulls::default());
                let family = Since::new(interval, rhs_key);
                let due = SinceDue::new(interval);
                let mut op = TemporalOp::new("since_infinite", family, due, path, end, obs, Verdicts, progress);
                move |(time_input, time_frontier), (lhs_input, lhs_frontier), (rhs_input, rhs_frontier), output| {
                    time_input.for_each_time(|time, data| {
                        op.on_time(time.time(), TimeMessage::read(time.time(), data.flat_map(|d| d.drain(..))));
                    });
                    lhs_input.for_each_time(|time, data| {
                        op.on_data(Port::Alpha, &time, data.flat_map(|d| d.drain(..)));
                    });
                    rhs_input.for_each_time(|time, data| {
                        op.on_data(Port::Beta, &time, data.flat_map(|d| d.drain(..)));
                    });
                    op.end_activation(
                        time_frontier.frontier(),
                        &[lhs_frontier.frontier(), rhs_frontier.frontier()],
                        |cap, part| output.session(cap).give_container(part),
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
        let rhs_key = Projection::new(rhs_index_location, rhs_attrs.len(), OutOfRange::Skip);
        // tp = ts: the per-time-message sweep and the agenda that steers it
        // are skipped (see `skipped_sweep`); test builds still run the sweep
        // and check that it would not have changed a key. A window without an
        // end rejects no band and keeps no agenda. Many keys fold into one
        // group's aggregate, so SUM and AVG visit every key in the map's order
        // (`Aggregate::order_sensitive`).
        let sweep = if options.tp_eq_ts() { SweepMode::Identity { check: cfg!(test) } } else { SweepMode::Sweep };
        let agenda = !interval.is_infinite() && !options.tp_eq_ts();
        let path = TimePath { dated: DatedOrder::AfterWalk, sweep, walk: WalkRule::FullAtZero, agenda };
        let end = EndPath { cut_at_ceiling: false, visit: VisitOrder::AfterFlush, eos: EosGate::Never };
        let obs = ObservationSequence::new(options.lookup());

        let group_by_indices = get_group_by_indices(&rhs_attrs, &group_by);
        let term_index = get_term_index(&rhs_attrs, term.clone()).unwrap();
        // The offset depends on the interval only, matching `once_agg` (it used
        // to carry a `&& group_by.is_empty()` conjunct, which forced `By(1)` on
        // every grouped aggregation and pinned a straggler's gap at 1).
        let summary = if interval.get_start() == 0 {
            crate::types::TpOffset::By(0)
        } else {
            crate::types::TpOffset::By(1)
        };
        let mut new_attrs = split_keys(rhs_attrs.clone(), &group_by_indices).0;
        new_attrs.insert(0, result_var);
        // The group of a tuple: its group-by columns, in the order of
        // `group_by`; a position past the tuple panics.
        let group_key = Projection::new(group_by_indices, rhs_attrs.len(), OutOfRange::Panic);
        // The erosion as `once_agg`'s, anchored where `PastHulls::owed`
        // dilates from (`erosion_anchor_ts`), over the settled set of all
        // three inputs; an infinite window reaches back forever and releases
        // only by the prefix.
        let erosion = (!interval.is_infinite())
            .then(|| Erosion::Past { b: interval.get_raw_end(), anchor: erosion_anchor_ts });

        let output_stream = self.past_ternary_frontier(
            rhs_stream,
            time_stream,
            Pipeline,
            Pipeline,
            Pipeline,
            "Since Aggregation",
            [summary; 3],
            move |capability, _| {
                // The owed hulls, with the lowest parked aggregate kept owed.
                // All three inputs join the open tail: the operator parks no
                // arrival mints, and dropping the capability once only time and
                // lhs had closed discarded the whole unreleased tail when rhs
                // closed later. It is off every cycle (the LETPAST variant is a
                // separate operator).
                let cycle = CycleInputs::new(
                    CycleOperator::Since { starts_at_zero: interval.get_start() == 0 },
                    InputSet::ALL,
                    CyclePorts::NONE,
                );
                let progress = HullsProgress::new(capability, interval, cycle, &[], PastHulls::default());
                let family = Since::new(interval, rhs_key);
                let due = SinceDue::new(interval);
                let sink = Aggregate::new(agg_f, group_key, term_index, AggregateWindow::Past { erosion }, false, None);
                let mut op = TemporalOp::new("since_agg", family, due, path, end, obs, sink, progress);
                move |(time_input, time_frontier), (lhs_input, lhs_frontier), (rhs_input, rhs_frontier), output| {
                    time_input.for_each_time(|time, data| {
                        op.on_time(time.time(), TimeMessage::read(time.time(), data.flat_map(|d| d.drain(..))));
                    });
                    lhs_input.for_each_time(|time, data| {
                        op.on_data(Port::Alpha, &time, data.flat_map(|d| d.drain(..)));
                    });
                    rhs_input.for_each_time(|time, data| {
                        op.on_data(Port::Beta, &time, data.flat_map(|d| d.drain(..)));
                    });
                    op.end_activation(
                        time_frontier.frontier(),
                        &[lhs_frontier.frontier(), rhs_frontier.frontier()],
                        |cap, part| output.session(cap).give_container(part),
                    );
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
        // The key of a right tuple: its columns at those positions, in their
        // order; a position past the tuple is left out.
        let rhs_key = Projection::new(rhs_index_location, rhs_attrs.len(), OutOfRange::Skip);

        let mut obs_seq = ObservationSequence::new(options.lookup().in_trace());
        let agenda_on = !interval.is_infinite();
        // Every key's state and, while `agenda_on`, the agenda of the time
        // path, as in since_agg; there is no tp = ts skip here.
        let mut alphas: KeyedStore<Vec<Constant>, Box<dyn OverlapFreePartialSequencesPast>> =
            KeyedStore::new(agenda_on);
        // [a,b] and [a,*): an update can move a run's lowest output down, and
        // with it the key's due window.
        let lowers = interval.get_start() > 0;
        // PO-3: many keys fold into ONE GroupAggregationSeqs, so the hot arm's
        // index order is admissible only for commuting aggregators; Sum/Avg take
        // the order-preserving filtered-full arm.
        let reorder_safe = !matches!(agg_f, AggFunc::Sum | AggFunc::Avg);
        let mut results = OutputStage::with_capacity(8);

        let group_by_indices = get_group_by_indices(&rhs_attrs, &group_by);
        let term_index = get_term_index(&rhs_attrs, term.clone()).unwrap();
        let mut aggreg = AggregationTable::new(agg_f);


        let mut new_attrs = split_keys(rhs_attrs.clone(), &group_by_indices).0;
        new_attrs.insert(0, result_var);
        // The group of a tuple: its group-by columns, in the order of
        // `group_by`; a position past the tuple panics.
        let group_key = Projection::new(group_by_indices, rhs_attrs.len(), OutOfRange::Panic);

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
                        if let Some(m) = TimeMessage::read(time.time(), data.flat_map(|d| d.drain(..))) {
                            // End-of-stream flush needs the highest registered tp
                            // (see since_agg): unregistered => releases up to 0 only.
                            notifier.register_time_points(m.lo, m.hi);

                            obs_seq.name(&m);

                            if let Some(relevant_range) = since_message_selector(&m, interval, &mut obs_seq) {
                                let lo = relevant_range.start;
                                let hi = relevant_range.end;
                                let visit = |tuple: &Vec<Constant>, alpha: &mut Box<dyn OverlapFreePartialSequencesPast>| {
                                    for (tup, vals) in alpha.insert_time_message(
                                        &mut obs_seq,
                                        relevant_range.clone(),
                                        &m,
                                    ) {
                                        if !vals.is_empty() {
                                            if lowers {
                                                due.lower(tuple, &alpha.due_state(Some(&tup)), &mut obs_seq);
                                            }
                                            let cst = tup[term_index].clone();
                                            aggreg.insert(group_key.gather(&tup), cst, vals);
                                        }
                                    }
                                };
                                // Every key in the map's order, or the keys the
                                // agenda files at the band's start or above,
                                // chosen as in since_agg.
                                if !agenda_on || !reorder_safe || lo == 0 {
                                    alphas.walk_all(lo, hi, visit);
                                } else {
                                    alphas.walk_band(lo, hi, Stale::Abort, "since_agg_let_past", visit);
                                }
                            }
                            // A window whose end waited for this date.
                            due.dated(m.ts_hi(), &mut alphas, &mut obs_seq);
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
                                // The store files a new key, and refiles one whose
                                // slot the insert moved, while `agenda_on`.
                                alphas.upsert(&tuple, || init_overlap_free_partial_since(interval), |pseq, entry| {
                                    let first_alpha = pseq.first_alpha();
                                    for (tup, vals) in pseq.insert_alpha(sats, &mut obs_seq) {
                                        if !vals.is_empty() {
                                            if lowers && entry == Entry::Existing {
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
                                            aggreg.insert(group_key.gather(&tup), cst, vals);
                                        }
                                    }
                                    // A new key is filed; an alpha below an existing
                                    // key's first one moves its window down.
                                    if entry == Entry::New {
                                        due.file(tuple.clone(), &pseq.due_state(None), &mut obs_seq);
                                    } else if moved_down(first_alpha, pseq.first_alpha()) {
                                        due.lower(&tuple, &pseq.due_state(None), &mut obs_seq);
                                    }
                                });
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
                                let key_assignments = rhs_key.gather(&tuple);
                                // The store files a new key, and refiles one whose
                                // slot the insert moved, while `agenda_on`.
                                alphas.upsert(&key_assignments, || init_overlap_free_partial_since(interval), |pseq, entry| {
                                    // One aggregate insert per record: the term goes in
                                    // at every position the record's betas emitted, once
                                    // per emission.
                                    let vals = pseq.insert_betas(&tuple, &sats, &mut obs_seq);
                                    if !vals.is_empty() {
                                        let cst = tuple[term_index].clone();
                                        aggreg.insert(group_key.gather(&tuple), cst, vals);
                                    }
                                    // A new key is filed; a beta moves an existing
                                    // key's window down by its own subscriber's items
                                    // alone.
                                    match entry {
                                        Entry::New => due.file(key_assignments.clone(), &pseq.due_state(None), &mut obs_seq),
                                        Entry::Existing => due.lower(&key_assignments, &pseq.due_state(Some(&tuple)), &mut obs_seq),
                                    }
                                });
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
                    // still goes through the single cover
                    // (`OutputStage::flush_single_cover`), whose owed set keeps an
                    // open tail; a release it does not cover is clamped in
                    // release builds and refused in debug and checks builds.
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
                    let parked_before = aggreg.lowest_pending();

                    // `all`, read once for this erosion and the due pass below;
                    // the erosion's cut has no end of stream.
                    all.reread(fr, InputSet::DATA);
                    if !interval.is_infinite() && cycle.feedback_inputs().is_empty() {
                        aggreg.release_eroded(
                            all.cut(EOS_UNBOUNDED).settled_stretches(),
                            Erosion::Past { b: interval.get_raw_end(), anchor: resolved_ts },
                            &mut obs_seq,
                            &mut results,
                            |_| {},
                        );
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
                        aggreg.release(tp, &mut results);

                        // Emission from the owed set: the open capability a
                        // feedback arrival mints (`CycleInputs::mint`) covers
                        // every time point the arrival can cause, so a
                        // re-surfaced round's batch goes out under it
                        // unclamped; otherwise the single cover clamps to the
                        // tail in release builds (the old `.max(floor)`
                        // terminal-emission waiver), and debug and checks builds
                        // refuse the clamp, as they refuse a drop for want of
                        // any capability.
                        if !results.flush_single_cover(&caps, |emit_cap, part| output.session(emit_cap).give_container(part)) {
                            assert!(!EMISSION_CHECKS, "since_agg_let_past: emission from an empty owed set");
                        }
                    }

                    // Clean-up of the SINCE state, after this activation's
                    // releases and emissions: the keys whose due window the
                    // settled set of the inputs, the time input's included,
                    // covers (`all`, read before the erosion). A visit keeps the
                    // visited key's agenda entry at its slot.
                    due.clean(&all, &mut alphas, &mut obs_seq);

                    // Tail over time+lhs only (the rhs can carry the LETPAST
                    // feedback; a tail waiting on the loop's own output
                    // deadlocks the loop). Freeze-not-empty once time+lhs
                    // drain; empty at the all-three EOS, which the traced
                    // teardown shows is reachable with the capability held.
                    let parked_after = aggreg.lowest_pending();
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
                    // Activation-end check, as in since_agg: the agenda files
                    // each key once, at its slot (none without `agenda_on`). A
                    // key filed elsewhere would be passed over by a walk that
                    // must visit it.
                    #[cfg(debug_assertions)]
                    alphas.check_coherent("since_agg_let_past");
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
        let mut obs_seq = ObservationSequence::new(options.lookup().in_trace());
        // Every key's state; PREVIOUS visits every key at every time message,
        // so the store keeps no agenda.
        let mut betas: KeyedStore<Vec<Constant>, Box<dyn OverlapFreeSequencesPast>> =
            KeyedStore::new(false);
        let mut results = OutputStage::with_capacity(8);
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
                // Off the cycle: what the operator owes.
                let mut owed = OwedSet::default();
                let mut held_advance = crate::types::HeldCapabilityAdvance::default();
                // The time points the time messages named.
                let mut named = HighWater::<TimeInput>::default();
                // The time and data frontiers, read once per activation.
                let mut all = TimedView::new();
                // The time frontier alone.
                let mut time_view = SettledView::new();
                move |(time_input, time_frontier), (data_input, data_frontier), output| {
                    time_input.for_each_time(|time, data| {
                        state_cleaner.register_time(time.time().clone());
                        if let Some(m) = TimeMessage::read(time.time(), data.flat_map(|d| d.drain(..))) {
                            named.name_range(m.lo, m.hi);
                            time_notifier.notify_at(time.delayed(&TimePoint(m.hi), 0));
                            obs_seq.name(&m);

                            let relevant_range = step_selector(&m);
                            betas.for_each_mut(|tup, sats| {
                                let (old_min, old_max, old_n) = sats.min_max_len();
                                let vals = sats.update(&mut obs_seq, relevant_range.clone());
                                let (new_min, new_max, new_n) = sats.min_max_len();
                                state_cleaner
                                    .update_range(old_min, old_max, new_min, new_max, old_n, new_n);
                                if !vals.is_empty() {
                                    results.push_ranges(tup.clone(), vals);
                                }
                            });
                        }

                        if in_cycle {
                            // Exactly at the lowest time point, under the held
                            // capability; with none held the batch is dropped.
                            if let Some(capas) = cap.as_mut() {
                                results.flush_scalar(
                                    |lo| capas.delayed(&TimePoint(lo)),
                                    |emit_cap, part| output.session(emit_cap).give_container(part),
                                );
                            } else {
                                results.clear();
                            }
                        } else {
                            results.flush_partitioned(&caps, |emit_cap, part| output.session(emit_cap).give_container(part));
                        }
                    });

                    data_input.for_each_time(|time, data| {
                        if time.time().bounds().is_some() {
                            state_cleaner.register_time(time.time().clone());
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                let vals = betas.upsert(&tuple, || init_overlap_free_past_prev(interval), |pseq, _| {
                                    let (old_min, old_max, old_n) = pseq.min_max_len();
                                    let vals = pseq.insert_betas(&sats, &mut obs_seq);

                                    let (new_min, new_max, new_n) = pseq.min_max_len();
                                    state_cleaner
                                        .update_range(old_min, old_max, new_min, new_max, old_n, new_n);
                                    vals
                                });

                                if !vals.is_empty() {
                                    results.push_ranges(tuple, vals);
                                }
                            }
                        }

                        if in_cycle {
                            // Under the INPUT capability: output at p derives
                            // from data at p-1, so the derived time respects
                            // the By(1) summary and this is the exact scalar
                            // behaviour the cycle needs.
                            results.flush_scalar(
                                |lo| time.delayed(&TimePoint(lo), 0),
                                |emit_cap, part| output.session(emit_cap).give_container(part),
                            );
                        } else {
                            results.flush_partitioned(&caps, |emit_cap, part| output.session(emit_cap).give_container(part));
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
                        // Gapped: output t is final once the input is settled at
                        // t - 1 and the time input at t, which gives t its
                        // timestamp first. Position 0, the empty PREVIOUS, is
                        // final once the time input and the data input are both
                        // settled at 0: a settled stretch from 0 keeps its start.
                        // So prev's settled OUTPUT stretches are the input's
                        // shifted up by one, each without its top while the time
                        // point above the input's stretch is live on the time
                        // input. Owed = complement.
                        time_notifier.for_each(&[&time_frontier], |_, _| {});
                        // the eos comes from the time input
                        time_view.reread([time_frontier.frontier()]);
                        let time = time_view.cut(named.eos());
                        let settled = all.cut(named.eos());
                        let output_settled = settled.settled_stretches().filter_map(|Run { lo, hi }| {
                            let olo = if lo == 0 { 0 } else { lo + 1 };
                            let ohi = if time.is_settled(hi + 1) { hi + 1 } else { hi };
                            (olo <= ohi).then(|| Run::new(olo, ohi))
                        });
                        owed.set_complement(output_settled, None, all.drained());
                        owed.downgrade(&mut caps);
                    }
                }
            },
        );

        (attrs.clone(), output)
    }

    /// ONCE over `interval`, bounded or not: the window decides the time path.
    ///
    /// A bounded window: a timestamp is filed with the due windows before the
    /// sweep; a band from 0 visits every key, one from above 0 the keys the
    /// agenda files in it (keyed at `AgendaSlot::slot`, a time point, never a
    /// timestamp: a later time message can carry a lower timestamp). Under tp =
    /// ts a beta's whole window is known when it arrives and is emitted then,
    /// so a time event cannot add to any key (no window is incomplete, no beta
    /// waits for its timestamp): the per-time-event sweep and the agenda that
    /// steers it are skipped, and the time path keeps the clock, the clean-up
    /// registration and the owed-hull bookkeeping (the downgrade reads the
    /// frontiers, not the sweep); test builds still run the sweep and check
    /// that it would not have changed a key. A bounded ONCE that answers by
    /// arithmetic (tp = ts under a domain cut) answers for the time points
    /// after the trace too; its consumer discards those, and the owed set, cut
    /// at the ceiling, holds no capability for them.
    ///
    /// An unbounded window: every key emits at every time message, so every
    /// key is swept, the store keeps no agenda, and nothing is ever expirable,
    /// so there are no due windows (the note on the expiry agenda below). Its
    /// state's clock moves with every time message (`Once`'s clock bump), and
    /// it reads its timestamps in the trace.
    fn once(
        self,
        time_stream: TimeStream<'scope, TDataTime>,
        attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions,
    ) -> MonitorReturn<'scope, TDataTime> {
        let bounded = !interval.is_infinite();
        let path = if bounded {
            let sweep = if options.tp_eq_ts() { SweepMode::Identity { check: cfg!(test) } } else { SweepMode::Sweep };
            TimePath { dated: DatedOrder::BeforeWalk, sweep, walk: WalkRule::FullAtZero, agenda: !options.tp_eq_ts() }
        } else {
            TimePath { dated: DatedOrder::BeforeWalk, sweep: SweepMode::Sweep, walk: WalkRule::FullAlways, agenda: false }
        };
        let end = EndPath { cut_at_ceiling: bounded, visit: VisitOrder::AfterFlush, eos: EosGate::Never };
        let obs = ObservationSequence::new(if bounded { options.lookup() } else { options.lookup().in_trace() });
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
        let summary = cycle.summary(Input::Data(Port::Alpha));

        let output_stream =
            self.past_binary_frontier(time_stream, Pipeline, Pipeline, "Once", summary, move |capability, _info| {
                let progress = HullsProgress::new(past_window_capability(capability, interval), interval, cycle, &[Port::Alpha], PastHulls::default());
                let due = bounded.then(|| OnceDue::new(interval));
                let mut op = TemporalOp::new("once", Once::new(interval, !bounded), due, path, end, obs, Verdicts, progress);
                move |(time_input, time_frontier), (data_input, data_frontier), output| {
                    time_input.for_each_time(|time, data| {
                        op.on_time(time.time(), TimeMessage::read(time.time(), data.flat_map(|d| d.drain(..))));
                    });
                    data_input.for_each_time(|time, data| {
                        op.on_data(Port::Alpha, &time, data.flat_map(|d| d.drain(..)));
                    });
                    op.end_activation(time_frontier.frontier(), &[data_frontier.frontier()], |cap, part| {
                        output.session(cap).give_container(part)
                    });
                }
            });

        (attrs.clone(), output_stream)
    }

    /// The bounded arm of `once` as it was built apart, kept as its twin
    /// (`operators::twin`).
    #[cfg(test)]
    fn once_finite(
        self,
        time_stream: TimeStream<'scope, TDataTime>,
        attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions,
    ) -> MonitorReturn<'scope, TDataTime> {
        // tp = ts: a beta's whole window is known when it arrives and is emitted
        // then, so a time event cannot add to any key (no window is incomplete,
        // no beta waits for its timestamp). The per-time-event sweep and the
        // agenda that steers it are skipped; the time path keeps the
        // clock, the clean-up registration and the owed-hull bookkeeping (the
        // downgrade reads the frontiers, not the sweep). Test builds still run
        // the sweep and check that it would not have changed a key.
        let sweep = if options.tp_eq_ts() { SweepMode::Identity { check: cfg!(test) } } else { SweepMode::Sweep };
        // A timestamp is filed with the due windows before the sweep; a band
        // from 0 visits every key, one from above 0 the keys the agenda files
        // in it (keyed at `AgendaSlot::slot`, a time point, never a timestamp:
        // a later time message can carry a lower timestamp).
        let path = TimePath { dated: DatedOrder::BeforeWalk, sweep, walk: WalkRule::FullAtZero, agenda: !options.tp_eq_ts() };
        // A bounded ONCE that answers by arithmetic (tp = ts under a domain
        // cut) answers for the time points after the trace too; its consumer
        // discards those, and the owed set, cut at the ceiling, holds no
        // capability for them.
        let end = EndPath { cut_at_ceiling: true, visit: VisitOrder::AfterFlush, eos: EosGate::Never };
        let obs = ObservationSequence::new(options.lookup());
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
        let summary = cycle.summary(Input::Data(Port::Alpha));

        let output_stream =
            self.past_binary_frontier(time_stream, Pipeline, Pipeline, "Once finite", summary, move |capability, _info| {
                let progress = HullsProgress::new(past_window_capability(capability, interval), interval, cycle, &[Port::Alpha], PastHulls::default());
                let due = Some(OnceDue::new(interval));
                let mut op = TemporalOp::new("once_finite", Once::new(interval, false), due, path, end, obs, Verdicts, progress);
                move |(time_input, time_frontier), (data_input, data_frontier), output| {
                    time_input.for_each_time(|time, data| {
                        op.on_time(time.time(), TimeMessage::read(time.time(), data.flat_map(|d| d.drain(..))));
                    });
                    data_input.for_each_time(|time, data| {
                        op.on_data(Port::Alpha, &time, data.flat_map(|d| d.drain(..)));
                    });
                    op.end_activation(time_frontier.frontier(), &[data_frontier.frontier()], |cap, part| {
                        output.session(cap).give_container(part)
                    });
                }
            });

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
    //    guard), the *Inf variants keep no band of their own (filed at
    //    the top slot, they never reject: `unbanded`), and their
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
    //    as verdicts. once_infinite is in exactly that class: it stages
    //    materialised ranges in its `OutputStage` (`push_ranges`). Going lazy
    //    here requires the DOWNSTREAM TRANSMISSION PROTOCOL to accept an
    //    open-ended "[lo, inf) until revoked" verdict -- a protocol redesign,
    //    outside the agenda programme, needing its own sponsor. Note also that
    //    [a,*) has no lazy analogue at all (BetaSatisfactionAInf is still
    //    eager on the merged path).
    /// The unbounded arm of `once` as it was built apart, kept as its twin
    /// (`operators::twin`).
    #[cfg(test)]
    fn once_infinite(
        self,
        time_stream: TimeStream<'scope, TDataTime>,
        attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions,
    ) -> MonitorReturn<'scope, TDataTime> {
        // Every key emits at every time message (the note above), so every key
        // is swept and the store keeps no agenda; nothing is ever expirable,
        // so there are no due windows.
        let path = TimePath { dated: DatedOrder::BeforeWalk, sweep: SweepMode::Sweep, walk: WalkRule::FullAlways, agenda: false };
        let end = EndPath { cut_at_ceiling: false, visit: VisitOrder::AfterFlush, eos: EosGate::Never };
        let obs = ObservationSequence::new(options.lookup().in_trace());
        // The summary of each input and the role of the data port; see
        // `once`.
        let cycle = CycleInputs::new(
            CycleOperator::Once { starts_at_zero: interval.get_start() == 0 },
            InputSet::TIME.union(InputSet::ALPHA),
            options.cycle_ports(),
        );
        let summary = cycle.summary(Input::Data(Port::Alpha));

        let output_stream =
            self.past_binary_frontier(time_stream, Pipeline, Pipeline, "Once infinite", summary, move |capability, _info| {
                let progress = HullsProgress::new(past_window_capability(capability, interval), interval, cycle, &[Port::Alpha], PastHulls::default());
                let mut op = TemporalOp::new("once_infinite", Once::new(interval, true), None, path, end, obs, Verdicts, progress);
                move |(time_input, time_frontier), (data_input, data_frontier), output| {
                    time_input.for_each_time(|time, data| {
                        op.on_time(time.time(), TimeMessage::read(time.time(), data.flat_map(|d| d.drain(..))));
                    });
                    data_input.for_each_time(|time, data| {
                        op.on_data(Port::Alpha, &time, data.flat_map(|d| d.drain(..)));
                    });
                    op.end_activation(time_frontier.frontier(), &[data_frontier.frontier()], |cap, part| {
                        output.session(cap).give_container(part)
                    });
                }
            });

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
        // Every key is swept at every time message, and the store keeps no
        // agenda. EXPIRY AGENDA: EXCLUDED (Wave 3, by measurement). This
        // operator bumps every receiving key's ceiling to the GLOBAL highest
        // time point (`Once`'s clock bump), so the agenda's band predicate
        // (`lower > max_tp`) is VACUOUS by construction: instrumented on Nokia
        // 250K it skipped 0 keys out of 235,216,840 key-visits, and the index
        // maintenance alone made the operator 2.7x SLOWER (22.6s -> 61.8s).
        // Re-open only if that contract changes.
        let path = TimePath { dated: DatedOrder::AfterWalk, sweep: SweepMode::Sweep, walk: WalkRule::FullAlways, agenda: false };
        let end = EndPath { cut_at_ceiling: false, visit: VisitOrder::AfterFlush, eos: EosGate::Never };
        let obs = ObservationSequence::new(options.lookup().in_trace());

        let group_by_indices = get_group_by_indices(&attrs, &group_by);
        let term_index = get_term_index(&attrs, term.clone()).unwrap();
        let mut new_attrs = split_keys(attrs.clone(), &group_by_indices).0;
        new_attrs.insert(0, result_var);
        // The group of a tuple: its group-by columns, in the order of
        // `group_by`; a position past the tuple panics.
        let group_key = Projection::new(group_by_indices, attrs.len(), OutOfRange::Panic);
        // ISLANDS-AWARE RELEASE: an aggregate parked at position p is final
        // when its whole WINDOW is settled, not when p is (the erosion dual of
        // the hulls' dilation), anchored where `PastHulls::owed` dilates from
        // (`erosion_anchor_ts`), or a position is neither released here nor
        // claimed there. An infinite window reaches back forever, so nothing
        // above a live time point is ever final.
        let erosion = (!interval.is_infinite())
            .then(|| Erosion::Past { b: interval.get_raw_end(), anchor: erosion_anchor_ts });

        let output_stream = self.binary_frontier(time_stream, Pipeline, Pipeline, "Once infinite", move |capability, _info| {
            // The owed hulls (aggregation plane), with the lowest parked
            // aggregate kept owed: the hulls describe what pending input can
            // still cause, not what parked state will still emit. Off every
            // cycle: the data port joins the open tail.
            let cycle = CycleInputs::new(
                CycleOperator::Once { starts_at_zero: interval.get_start() == 0 },
                InputSet::TIME.union(InputSet::ALPHA),
                CyclePorts::NONE,
            );
            let progress = HullsProgress::new(capability, interval, cycle, &[], PastHulls::default());
            // Clean-up through due windows, for finite windows only (an
            // infinite ONCE keeps its earliest satisfactions for good).
            let due = (!interval.is_infinite()).then(|| OnceDue::new(interval));
            // A sweep reaches many keys of a group: their terms are merged once
            // per group at its end.
            let sink = Aggregate::new(agg_f, group_key, term_index, AggregateWindow::Past { erosion }, true, None);
            let mut op = TemporalOp::new("once_agg", Once::new(interval, true), due, path, end, obs, sink, progress);
            move |(data_input, data_frontier), (time_input, time_frontier), output| {
                time_input.for_each_time(|time, data| {
                    op.on_time(time.time(), TimeMessage::read(time.time(), data.flat_map(|d| d.drain(..))));
                });
                data_input.for_each_time(|time, data| {
                    op.on_data(Port::Alpha, &time, data.flat_map(|d| d.drain(..)));
                });
                op.end_activation(time_frontier.frontier(), &[data_frontier.frontier()], |cap, part| {
                    output.session(cap).give_container(part)
                });
            }
        });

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
        let mut obs_seq = ObservationSequence::new(options.lookup().in_trace());

        let group_by_indices = get_group_by_indices(&attrs, &group_by);
        let term_index = get_term_index(&attrs, term.clone()).unwrap();
        let mut aggreg = AggregationTable::new(agg_f);

        let mut results = OutputStage::with_capacity(8);
        // Every key's state, in a store without an agenda.
        let mut betas: KeyedStore<Vec<Constant>, Box<dyn OverlapFreeSequencesPast>> =
            KeyedStore::new(false);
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
        // The group of a tuple: its group-by columns, in the order of
        // `group_by`; a position past the tuple panics.
        let group_key = Projection::new(group_by_indices, attrs.len(), OutOfRange::Panic);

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
                // The time points the time messages named.
                let mut named = HighWater::<TimeInput>::default();
                // The time and data frontiers, read once per activation.
                let mut all = TimedView::new();

                move |(time_input, time_frontier), (data_input, data_frontier), output| {
                    // What this operator has published, before this
                    // activation's arrivals mint (`CycleInputs::loop_busy`).
                    let published = published_floor(&caps);
                    time_input.for_each_time(|time, data| {
                        state_cleaner.register_time(time.time().clone());
                        if let Some(m) = TimeMessage::read(time.time(), data.flat_map(|d| d.drain(..))) {
                            // End-of-stream flush needs the highest registered tp
                            // (see since_agg): unregistered => releases up to 0 only.
                            notifier.register_time_points(m.lo, m.hi);

                            named.name_range(m.lo, m.hi);
                            obs_seq.name(&m);

                            if let Some(relevant_range) = once_message_selector_in_letpast(&m, interval, &mut obs_seq) {
                                betas.for_each_mut(|tuple, beta| {
                                    let (old_min, old_max, old_n) = beta.min_max_len();
                                    let vals = beta.update(&mut obs_seq, relevant_range.clone());
                                    let (new_min, new_max, new_n) = beta.min_max_len();
                                    state_cleaner.update_range(
                                        old_min, old_max, new_min, new_max, old_n, new_n,
                                    );
                                    if !vals.is_empty() {
                                        aggreg.insert(group_key.gather(tuple), tuple[term_index].clone(), vals);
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
                                let vals = betas.upsert(&tuple, || init_overlap_free_past_once(interval), |beta, _| {
                                    beta.set_max_tp(max(named.highest().unwrap_or(0), get_last_elem(&sats)));
                                    let (old_min, old_max, old_n) = beta.min_max_len();
                                    let vals = insert_once_record(beta.as_mut(), interval, &sats, &mut obs_seq);

                                    let (new_min, new_max, new_n) = beta.min_max_len();
                                    state_cleaner
                                        .update_range(old_min, old_max, new_min, new_max, old_n, new_n);
                                    vals
                                });

                                if !vals.is_empty() {
                                    aggreg.insert(group_key.gather(&tuple), tuple[term_index].clone(), vals);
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
                    // still goes through the single cover
                    // (`OutputStage::flush_single_cover`), whose owed set keeps an
                    // open tail, so the extra releases are covered by the
                    // existing clamp waiver.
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
                    let parked_before = aggreg.lowest_pending();

                    // the erosion's cut has no end of stream
                    all.reread(fr, InputSet::ALPHA);
                    if !interval.is_infinite() && !on_cycle {
                        aggreg.release_eroded(
                            all.cut(EOS_UNBOUNDED).settled_stretches(),
                            Erosion::Past { b: interval.get_raw_end(), anchor: resolved_ts },
                            &mut obs_seq,
                            &mut results,
                            |_| {},
                        );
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
                        aggreg.release(tp, &mut results);

                        // Emission from the owed set: the open capability a
                        // feedback arrival mints (`CycleInputs::mint`) covers
                        // every time point the arrival can cause, so a
                        // re-surfaced round's batch goes out under it
                        // unclamped; otherwise the single cover clamps to the
                        // tail in release builds (the old `.max(floor)`
                        // terminal-emission waiver), and debug and checks builds
                        // refuse the clamp, as they refuse a drop for want of
                        // any capability.
                        if !results.flush_single_cover(&caps, |emit_cap, part| output.session(emit_cap).give_container(part)) {
                            assert!(!EMISSION_CHECKS, "once_agg_let_past: emission from an empty owed set");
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
                    let parked_after = aggreg.lowest_pending();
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
        let (_, rhs_index_location) = get_common_variables(lhs_attrs.clone(), rhs_attrs.clone());
        let rhs_key = Projection::new(rhs_index_location, rhs_attrs.len(), OutOfRange::Skip);
        // No sweep: the pending betas are resolved after every activation's
        // input, through the agenda (`NotSince::resolve`). A timestamp is filed
        // with the due windows as it is named. tp = ts: the identity answers
        // every timestamp, and the verdicts end at the highest time point any
        // input named, within the trace.
        let path = TimePath { dated: DatedOrder::BeforeWalk, sweep: SweepMode::Sweep, walk: WalkRule::FullAtZero, agenda: true };
        let end = EndPath { cut_at_ceiling: false, visit: VisitOrder::AfterFlush, eos: EosGate::Never };
        let obs = ObservationSequence::new(options.lookup());
        // The summary of each input and the role of each port, from where the
        // plan puts the LETPAST feedback; see the note on `once`. Off
        // the cycle every input joins the owed open tail, which covers each
        // arrival and makes the `Never` summary of a window starting at 1 or
        // later safe. On it, a right operand that reads the feedback is kept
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
        let summaries = cycle.summaries();

        let output_stream = self.past_ternary_frontier(
            rhs_stream,
            time_stream,
            Pipeline,
            Pipeline,
            Pipeline,
            "Negative Since",
            summaries,
            move |capability, _| {
                // The owed hulls over all three inputs. A bounded window's
                // verdict at a time point without a timestamp waits for the next
                // timestamp, which can come after the time input has passed it
                // (`PastHulls::holding_undated`). Sound only because the resolve
                // defers per record: an emission held back by stretch [p,q] comes
                // from an entry whose anchor is at or below q, so its timestamp is
                // at most ts(q) and the dilation of [p,q] bounds it.
                let progress =
                    HullsProgress::new(past_window_capability(capability, interval), interval, cycle, &[Port::Beta], PastHulls::holding_undated());
                // Clean-up: every key filed under its due window, paced by one
                // timestamp, since the resolve walks every pending beta at every
                // activation.
                let due = SinceDue::swept(interval);
                let family = NotSince::new(interval, rhs_key);
                let mut op = TemporalOp::new("neg_since", family, due, path, end, obs, Verdicts, progress);
                move |(time_input, time_frontier), (lhs_input, lhs_frontier), (rhs_input, rhs_frontier), output| {
                    time_input.for_each_time(|time, data| {
                        op.on_time(time.time(), TimeMessage::read(time.time(), data.flat_map(|d| d.drain(..))));
                    });
                    lhs_input.for_each_time(|time, data| {
                        op.on_data(Port::Alpha, &time, data.flat_map(|d| d.drain(..)));
                    });
                    rhs_input.for_each_time(|time, data| {
                        op.on_data(Port::Beta, &time, data.flat_map(|d| d.drain(..)));
                    });
                    op.end_activation(
                        time_frontier.frontier(),
                        &[lhs_frontier.frontier(), rhs_frontier.frontier()],
                        |cap, part| output.session(cap).give_container(part),
                    );
                }
            },
        );

        (rhs_attrs.clone(), output_stream)
    }
}

/// The time-domain ceiling as `PastHulls::owed` and the two LETPAST
/// aggregations read it before `progress::frontiers::time_domain_ceiling`,
/// frozen: the oracle of its test.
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

#[cfg(test)]
mod tests {
    use super::PastHulls;
    use crate::progress::frontier_domain::antichains;
    use crate::types::TDataTime;

    /// The view of the time input and the tail ports reads what was read off
    /// their elements: the owed open floor is the lowest `lo` of an open
    /// element among them, raised to the output floor, and the live
    /// stretches claimed are their bounded elements, each as often as the
    /// inputs hold it. Over every pair of a time frontier and one tail port
    /// of at most two elements on 0..=6 (the empty one and `{Top}` included),
    /// for both output floors.
    #[test]
    fn the_tail_view_reads_the_open_floor_and_the_stretches_off_the_elements() {
        let frontiers = antichains(6, 2);
        let mut hulls = PastHulls::default();
        for time in &frontiers {
            for port in &frontiers {
                let ports = [port.borrow()];
                let bounds = || time.iter().chain(port.iter()).filter_map(TDataTime::bounds);
                let mut want_stretches: Vec<(usize, usize)> = bounds().filter(|(_, hi)| *hi != usize::MAX).collect();
                want_stretches.sort_unstable();
                for out_floor in [0, 1] {
                    let want = bounds().filter(|(_, hi)| *hi == usize::MAX).map(|(lo, _)| lo.max(out_floor)).min();
                    let got = hulls.reread_tail(time.borrow(), ports.iter(), out_floor);
                    assert_eq!(got, want, "{time:?} {port:?}, output floor {out_floor}");
                    let stretches: Vec<(usize, usize)> = hulls.tail.stretch_elements().map(|r| (r.lo, r.hi)).collect();
                    assert_eq!(stretches, want_stretches, "{time:?} {port:?}");
                }
            }
        }
    }
}
