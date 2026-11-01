use std::ops::Range;

use crate::building_blocks::state_cleaner_data_structures::temporal_state_cleaner::TemporalStateCleanerSpecial;
use crate::dataflow_constructor::dataflow_constructor::{MonitorReturn, MonitorStream, TimeStream};
use crate::parser::formula_syntax_tree::{AggFunc, Constant};
use crate::timeunits::TimeInterval;
use crate::types::TDataTime::TimePoint;
use crate::types::{get_first_and_last, OperatorOptions, TDataTime, TransmissionRange, TransmissionType};
use timely::dataflow::channels::pact::Pipeline;
use timely::container::CapacityContainerBuilder;
use timely::dataflow::operators::generic::builder_rc::OperatorBuilder;
use timely::dataflow::operators::generic::OutputBuilder;
use timely::dataflow::operators::{Capability, Exchange, FrontierNotificator, Operator};
use timely::progress::operate::FrontierInterest;

use crate::building_blocks::fast_hash::fast_hash_columns;
use crate::operators::non_temporal_shared_functions::indices_of;
use crate::operators::support::support_operators::route_broadcast_all;
use timely::progress::frontier::AntichainRef;
use timely::progress::Timestamp;

use crate::operators::aggregation::aggregation::{get_group_by_indices, get_term_index};
use crate::operators::data_structures::observation_sequence::{ObservationSequence, TimeSeq};
use crate::operators::data_structures::overlap_free_sequences::past_once::overlap_free_sequence::{init_overlap_free_past_prev, OverlapFreeSequencesPast};
use crate::operators::data_structures::types::CleanUp::Keep;
use crate::operators::non_temporal_shared_functions::{get_common_variables, split_keys};
use crate::operators::operator_templates::past_operators_template::PastOperatorsTemplate;
use crate::operators::framework::holding_probe;
use crate::operators::framework::{
    past_window_capability, Aggregate, DatedOrder, Erosion, EndPath, EosGate, Family, HoldingAggregate, HoldingProbe, HullsProgress, LetPastProgress, PastAggregationProgress, PendingWindow, Progress, Sink, SweepMode, TailProgress, TemporalOp, TimePath, Verdicts, VisitOrder, WalkRule,
};
use crate::operators::past_temporal::once_family::{Once, OnceKeys};
use crate::operators::past_temporal::not_since_family::{MembershipDue, NotSince, NotSinceDue};
use crate::operators::past_temporal::since_family::Since;
use crate::operators::past_temporal::since_due::SinceDue;
use crate::operators::temporal_shared_functions::step_selector;
use crate::core::high_water::{HighWater, TimeInput};
use crate::core::projection::{OutOfRange, Projection};
use crate::core::run::Run;
use crate::progress::cycle::{CycleInputs, CycleOperator, CyclePorts};
use crate::progress::frontiers::{time_domain_ceiling, Frontiers, Input, InputSet, Port};
use crate::progress::output::OutputStage;
use crate::progress::owed::OwedSet;
use crate::progress::settled::{SettledView, TimedView, TopRule};
use crate::progress::time_message::TimeMessage;
use crate::state::store::KeyedStore;

/// The time path of ONCE and of the ONCE aggregation with a window without an
/// end. Every key whose output runs emits at every sweep, so the sweep visits
/// it: once per activation over the hull of its messages' bands, or under
/// `--tp-eq-ts` (`tp_eq_ts`) once per time message. With [a,*), a > 0, a key
/// whose window cannot open before a timestamp reaches its opening leaves the
/// agenda, and a timestamp that reaches it brings it back before the sweep
/// that follows the timestamp (`OnceKeys::Waiting`); [0,*) keeps no agenda.
fn once_unbounded_path(interval: TimeInterval, tp_eq_ts: bool) -> TimePath {
    let waits = interval.get_start() > 0;
    let walk = if waits { WalkRule::Filed } else { WalkRule::FullAlways };
    let sweep = if tp_eq_ts { SweepMode::Sweep } else { SweepMode::Activation };
    TimePath { dated: DatedOrder::BeforeWalk, sweep, walk, agenda: waits }
}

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
    /// floor of the time input and `tail_frontiers`. `named` holds the time
    /// points the time messages named.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn owed<'a, 'f: 'a>(
        &mut self,
        time_frontier: AntichainRef<'f, TDataTime>,
        tail_frontiers: impl Iterator<Item = &'a AntichainRef<'f, TDataTime>>,
        feedback_frontiers: impl Iterator<Item = &'a AntichainRef<'f, TDataTime>>,
        named: &HighWater<TimeInput>,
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
        // loses nothing and breaks the recurrence. The ceiling reads the time
        // points the time messages named, which every operator names: a NOT
        // SINCE over [0,*) reads no timestamps and leaves its observation
        // sequence empty, so a ceiling read there never closed, and with the
        // left operand on the cycle the tail chased itself after the input
        // ended.
        let ceiling: Option<usize> = time_domain_ceiling(time_frontier, || named.highest());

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

    fn neg_since(
        self,
        rhs_stream: MonitorStream<'scope, T>,
        time_stream: TimeStream<'scope, T>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions,
    ) -> MonitorReturn<'scope, T>;

    /// `result_var <- agg_f term; group_by ((NOT self) SINCE_interval rhs)`,
    /// NOT SINCE's family read for where each valuation of
    /// the right operand holds, into a `HoldingAggregate`. The operands come
    /// partitioned as for the other grouped temporal aggregations
    /// (`distribute_agg`).
    #[allow(clippy::too_many_arguments)]
    fn neg_since_agg(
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

    /// `B AND ((NOT self) SINCE_interval rhs)`, attributes of the right operand
    /// among B's and of `self` among the right operand's (the dataflow
    /// constructor checks this): NOT SINCE's family read for where each
    /// valuation of the right operand holds, asked by B's facts at their own
    /// time points (`HoldingProbe`). Returns B's facts that satisfy the SINCE,
    /// in `out_attrs` order (a permutation of B's attributes). The operands
    /// are partitioned here.
    #[allow(clippy::too_many_arguments)]
    fn neg_since_join(
        self,
        rhs_stream: MonitorStream<'scope, T>,
        b_stream: MonitorStream<'scope, T>,
        time_stream: TimeStream<'scope, T>,
        lhs_attrs: &[String],
        rhs_attrs: &[String],
        b_attrs: &[String],
        out_attrs: &[String],
        interval: TimeInterval,
        options: OperatorOptions,
    ) -> MonitorStream<'scope, T>;

    /// `asker AND ONCE_interval self` (`keep` = `Holding`) or `asker AND NOT
    /// ONCE_interval self` (`NotHolding`), `self`'s attributes among the
    /// asker's (the dataflow constructor checks this): ONCE's family asked by
    /// the asker's facts at their own time points (`HoldingProbe`). Returns
    /// the asker's facts the join keeps, in `out_attrs` order (a permutation
    /// of the asker's attributes). The operands are partitioned here.
    #[allow(clippy::too_many_arguments)]
    fn once_join(
        self,
        asker: MonitorStream<'scope, T>,
        time_stream: TimeStream<'scope, T>,
        beta_attrs: &[String],
        asker_attrs: &[String],
        out_attrs: &[String],
        interval: TimeInterval,
        keep: holding_probe::Keep,
        options: OperatorOptions,
    ) -> MonitorStream<'scope, T>;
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

    /// The SINCE aggregation, either window, off the LETPAST cycle or on it:
    /// on it when an operand reads the loop's feedback. A band from 0 visits
    /// every key, one above it the keys the agenda files there; many keys
    /// fold into one group's aggregate, so SUM and AVG visit every key in the
    /// map's order (`Aggregate::order_sensitive`). The terms are merged as
    /// they come. The place decides:
    /// - the progress: off the cycle the owed hulls with the lowest parked
    ///   aggregate kept owed, all three inputs in the open tail (the operator
    ///   parks no arrival mints, and dropping the capability once only time
    ///   and lhs had closed discarded the whole unreleased tail when rhs
    ///   closed later); on it the LETPAST progress (`LetPastProgress`), mints
    ///   on either operand, from `open(1)` when the window starts above 0;
    /// - the release: off the cycle the sink's own, the erosion as
    ///   `once_agg`'s over the settled set of all three inputs for a bounded
    ///   window, the prefix for an unbounded one; on it the progress's gate
    ///   (`PendingWindow::Cycle`);
    /// - the summaries: off the cycle by the window alone (it used to carry a
    ///   `&& group_by.is_empty()` conjunct, which forced `By(1)` on every
    ///   grouped aggregation and pinned a straggler's gap at 1); on it the
    ///   cycle's, per port;
    /// - tp = ts: off the cycle the per-time-message sweep and the agenda that
    ///   steers it are skipped (see `skipped_sweep`; test builds still run the
    ///   sweep and check that it would not have changed a key); on it they
    ///   run. A window without an end rejects no band and keeps no agenda.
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
        let on_cycle = !options.cycle_ports().on_cycle().is_empty();
        let (_, rhs_index_location) = get_common_variables(lhs_attrs.clone(), rhs_attrs.clone());
        let rhs_key = Projection::new(rhs_index_location, rhs_attrs.len(), OutOfRange::Skip);
        let skips = options.tp_eq_ts() && !on_cycle;
        let sweep = if skips { SweepMode::Identity { check: cfg!(test) } } else { SweepMode::Sweep };
        let agenda = !interval.is_infinite() && !skips;
        let path = TimePath { dated: DatedOrder::AfterWalk, sweep, walk: WalkRule::FullAtZero, agenda };
        let end = EndPath { cut_at_ceiling: false, visit: VisitOrder::AfterFlush, eos: EosGate::Never };
        let obs = ObservationSequence::new(if on_cycle { options.lookup().in_trace() } else { options.lookup() });

        let group_by_indices = get_group_by_indices(&rhs_attrs, &group_by);
        let term_index = get_term_index(&rhs_attrs, term.clone()).unwrap();
        let mut new_attrs = split_keys(rhs_attrs.clone(), &group_by_indices).0;
        new_attrs.insert(0, result_var);
        // The group of a tuple: its group-by columns, in the order of
        // `group_by`; a position past the tuple panics.
        let group_key = Projection::new(group_by_indices, rhs_attrs.len(), OutOfRange::Panic);
        let window = if on_cycle {
            PendingWindow::Cycle
        } else {
            let erosion = (!interval.is_infinite())
                .then(|| Erosion::Past { b: interval.get_raw_end(), anchor: erosion_anchor_ts });
            PendingWindow::Past { erosion, own_timestamp: false }
        };
        let sink = Aggregate::new(agg_f, group_key, term_index, window, false, None);
        let starts_at_zero = interval.get_start() == 0;
        let (cycle, summaries) = if on_cycle {
            // The deadlock-safe inputs and those on the cycle, the summary of
            // each input and the role of each port.
            let cycle = CycleInputs::new(CycleOperator::SinceAggregation { starts_at_zero }, InputSet::ALL, options.cycle_ports());
            let summaries = cycle.summaries();
            (cycle, summaries)
        } else {
            let summary = if starts_at_zero { crate::types::TpOffset::By(0) } else { crate::types::TpOffset::By(1) };
            (CycleInputs::new(CycleOperator::Since { starts_at_zero }, InputSet::ALL, CyclePorts::NONE), [summary; 3])
        };

        let output_stream = self.past_ternary_frontier(
            rhs_stream,
            time_stream,
            Pipeline,
            Pipeline,
            Pipeline,
            "Since Aggregation",
            summaries,
            move |capability, _| {
                let progress = if on_cycle {
                    PastAggregationProgress::LetPast(LetPastProgress::new("since_agg", past_window_capability(capability, interval), cycle))
                } else {
                    PastAggregationProgress::Hulls(HullsProgress::new(capability, interval, cycle, &[], PastHulls::default()))
                };
                let family = Since::new(interval, rhs_key);
                let due = SinceDue::new(interval);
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

    // EXPIRY AGENDA FOR AN UNBOUNDED WINDOW: none for a key whose output
    // runs. No skip predicate can help there, because the per-tp per-key work
    // IS the output. The cost is emission/transmission-protocol-bound, not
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
    // 2. The one exception is an [a,*) key whose output has not started. Its
    //    update only raises its clock (`betas.set_max_tp(relevant_tp.end)`,
    //    ahead of the `!betas.initialized` bail) until a timestamp reaches
    //    its opening, its earliest beta's timestamp plus a. A key whose
    //    opening lies beyond every timestamp known waits out of the agenda
    //    (`OnceKeys::Waiting`), and the message that brings it back names a
    //    time point above every one it missed, so its update raises the clock
    //    as far as theirs would have. A key whose window opens stays in for
    //    good: `init` is a monotone latch.
    //
    // 3. Structural corroboration. This operator constructs no state cleaner
    //    at all, its sweep is unconditional (`tp..tp`, no relevant_range
    //    guard), the *Inf variants keep no band of their own (filed at the top
    //    slot, they never reject: `unbanded`; an [a,*) key leaves only while
    //    it waits), and their clean_up is an unconditional Keep. Nothing is
    //    ever expirable, so there is no band to reject against and no GC
    //    cadence to preserve.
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
    //    eager on the merged path). Where ONCE is the negated or joined side
    //    of an operand free of temporal operators (`A AND NOT ONCE B`), the
    //    plan avoids this sweep without a new protocol: A's facts ask ONCE's
    //    family at their own time points (`once_join`).
    /// ONCE over `interval`, bounded or not: the window decides the time path.
    /// Outside tp = ts the time messages of an activation are swept once, over
    /// the hull of their bands, after all of them named their timestamps
    /// (`SweepMode::Activation`).
    ///
    /// A bounded window: the activation's highest timestamp is filed with the
    /// due windows before the sweep; a band from 0 visits every key, one from
    /// above 0 the keys the agenda files in it (keyed at `AgendaSlot::slot`, a
    /// time point, never a timestamp: a later time message can carry a lower
    /// timestamp). Under tp = ts a beta's whole window is known when it
    /// arrives and is emitted then, so a time event cannot add to any key (no
    /// window is incomplete, no beta waits for its timestamp): the sweep and
    /// the agenda that steers it are skipped, and the time path keeps the
    /// clock, the clean-up registration and the owed-hull bookkeeping (the
    /// downgrade reads the frontiers, not the sweep); test builds still run the
    /// sweep of each time message and check that it would not have changed a
    /// key. A bounded ONCE that answers by
    /// arithmetic (tp = ts under a domain cut) answers for the time points
    /// after the trace too; its consumer discards those, and the owed set, cut
    /// at the ceiling, holds no capability for them.
    ///
    /// An unbounded window: every key whose output runs emits at every sweep,
    /// so it is swept, and nothing is ever expirable, so there are no due
    /// windows (the note on the expiry agenda above). [0,*) keeps no
    /// agenda; [a,*), a > 0, keeps one that leaves out the keys waiting for a
    /// timestamp to open their window (`once_unbounded_path`). Its state's
    /// clock moves with every time message (`Once`'s clock bump), and it reads
    /// its timestamps in the trace.
    fn once(
        self,
        time_stream: TimeStream<'scope, TDataTime>,
        attrs: &Vec<String>,
        interval: TimeInterval,
        options: OperatorOptions,
    ) -> MonitorReturn<'scope, TDataTime> {
        let bounded = !interval.is_infinite();
        let path = if bounded {
            let sweep = if options.tp_eq_ts() { SweepMode::Identity { check: cfg!(test) } } else { SweepMode::Activation };
            TimePath { dated: DatedOrder::BeforeWalk, sweep, walk: WalkRule::FullAtZero, agenda: !options.tp_eq_ts() }
        } else {
            once_unbounded_path(interval, options.tp_eq_ts())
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
                let mut op = TemporalOp::new("once", Once::new(interval, !bounded), OnceKeys::of(interval), path, end, obs, Verdicts, progress);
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

    /// The ONCE aggregation, either window, off the LETPAST cycle or on it:
    /// on it when the operand reads the loop's feedback. Every key is swept
    /// once per activation over the hull of its time messages' bands (under
    /// tp = ts at every time message), and a bounded window's store keeps no
    /// agenda
    /// (by measurement: the operator bumps every receiving key's ceiling to
    /// the GLOBAL highest time point, `Once`'s clock bump, so the agenda's
    /// band predicate `lower > max_tp` is VACUOUS by construction;
    /// instrumented on Nokia 250K it skipped 0 keys out of 235,216,840
    /// key-visits, and the index maintenance alone made the operator 2.7x
    /// SLOWER, 22.6s -> 61.8s; re-open only if that contract changes). An
    /// unbounded window takes ONCE's time path (`once_unbounded_path`): with
    /// [a,*), a > 0, a key waiting for a timestamp to open its window is left
    /// out, and a sink that takes its terms in order (SUM, AVG) still sees the
    /// others in the map's order. A bounded window's keys are cleaned through
    /// due windows; an unbounded ONCE keeps its earliest satisfactions for
    /// good. The place decides:
    /// - the progress: off the cycle the owed hulls, which describe what
    ///   pending input can still cause, with the lowest parked aggregate kept
    ///   owed, the data port in the open tail; on it the LETPAST progress
    ///   (`LetPastProgress`), from `open(1)` when the window starts above 0;
    /// - the release: off the cycle the sink's own (ISLANDS-AWARE: an aggregate
    ///   parked at position p is final when its whole WINDOW is settled, not
    ///   when p is, the erosion dual of the hulls' dilation, anchored where
    ///   `PastHulls::owed` dilates from, `erosion_anchor_ts`; an infinite
    ///   window reaches back forever, so nothing above a live time point is
    ///   ever final); on it the progress's gate (`PendingWindow::Cycle`);
    /// - how a group's terms merge: off the cycle once per group at a sweep's
    ///   end, a sweep reaching many keys of a group; on it as they come;
    /// - the template: off the cycle the plain binary operator, the data input
    ///   first; on it the past template with the cycle's summary.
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
        let on_cycle = !options.cycle_ports().on_cycle().is_empty();
        let sweep = if options.tp_eq_ts() { SweepMode::Sweep } else { SweepMode::Activation };
        let path = if interval.is_infinite() {
            once_unbounded_path(interval, options.tp_eq_ts())
        } else {
            TimePath { dated: DatedOrder::AfterWalk, sweep, walk: WalkRule::FullAlways, agenda: false }
        };
        let end = EndPath { cut_at_ceiling: false, visit: VisitOrder::AfterFlush, eos: EosGate::Never };
        let obs = ObservationSequence::new(options.lookup().in_trace());

        let group_by_indices = get_group_by_indices(&attrs, &group_by);
        let term_index = get_term_index(&attrs, term.clone()).unwrap();
        let mut new_attrs = split_keys(attrs.clone(), &group_by_indices).0;
        new_attrs.insert(0, result_var);
        // The group of a tuple: its group-by columns, in the order of
        // `group_by`; a position past the tuple panics.
        let group_key = Projection::new(group_by_indices, attrs.len(), OutOfRange::Panic);
        let window = if on_cycle {
            PendingWindow::Cycle
        } else {
            let erosion = (!interval.is_infinite())
                .then(|| Erosion::Past { b: interval.get_raw_end(), anchor: erosion_anchor_ts });
            PendingWindow::Past { erosion, own_timestamp: false }
        };
        let sink = Aggregate::new(agg_f, group_key, term_index, window, !on_cycle, None);
        let family = Once::new(interval, true);
        let due = OnceKeys::of(interval);
        let starts_at_zero = interval.get_start() == 0;

        let output_stream = if on_cycle {
            // The time input is safe; the data port carries the feedback. Its
            // summary and role follow from where the window starts.
            let cycle = CycleInputs::new(
                CycleOperator::OnceAggregation { starts_at_zero },
                InputSet::TIME.union(InputSet::ALPHA),
                options.cycle_ports(),
            );
            let summary = cycle.summary(Input::Data(Port::Alpha));
            self.past_binary_frontier(time_stream, Pipeline, Pipeline, "Once Aggregation", summary, move |capability, _info| {
                let progress = LetPastProgress::new("once_agg", past_window_capability(capability, interval), cycle);
                let progress = PastAggregationProgress::LetPast(progress);
                let mut op = TemporalOp::new("once_agg", family, due, path, end, obs, sink, progress);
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
            })
        } else {
            self.binary_frontier(time_stream, Pipeline, Pipeline, "Once Aggregation", move |capability, _info| {
                let cycle = CycleInputs::new(
                    CycleOperator::Once { starts_at_zero },
                    InputSet::TIME.union(InputSet::ALPHA),
                    CyclePorts::NONE,
                );
                let progress = HullsProgress::new(capability, interval, cycle, &[], PastHulls::default());
                let progress = PastAggregationProgress::Hulls(progress);
                let mut op = TemporalOp::new("once_agg", family, due, path, end, obs, sink, progress);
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
            })
        };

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
        // Clean-up: every key filed under its due window, paced by one
        // timestamp, since the resolve walks every pending beta at every
        // activation.
        let due = NotSinceDue::swept(interval);
        let family = NotSince::new(interval, rhs_key);
        // The owed hulls over all three inputs. A bounded window's verdict at
        // a time point without a timestamp waits for the next timestamp, which
        // can come after the time input has passed it
        // (`PastHulls::holding_undated`). Sound only because the resolve
        // defers per record: an emission held back by stretch [p,q] comes
        // from an entry whose anchor is at or below q, so its timestamp is at
        // most ts(q) and the dilation of [p,q] bounds it.
        let progress = move |capability, cycle| {
            HullsProgress::new(past_window_capability(capability, interval), interval, cycle, &[Port::Beta], PastHulls::holding_undated())
        };
        let names = ("Negative Since", "neg_since");
        let stream = not_since_stream(self, rhs_stream, time_stream, interval, &options, names, family, due, Verdicts, progress);
        (rhs_attrs.clone(), stream)
    }

    fn neg_since_agg(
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
        let group_by_indices = get_group_by_indices(rhs_attrs, &group_by);
        let term_index = get_term_index(rhs_attrs, term).expect("the term is a variable of the right operand");
        let mut attrs = split_keys(rhs_attrs.clone(), &group_by_indices).0;
        attrs.insert(0, result_var);
        let group_key = Projection::new(group_by_indices, rhs_attrs.len(), OutOfRange::Panic);
        // A window with an end, or one starting above 0, reads timestamps for
        // where a valuation stops or starts.
        let dated = !interval.is_infinite() || interval.get_start() > 0;
        let sink = HoldingAggregate::new(agg_f, group_key, term_index, dated);
        let due = NotSinceDue::Membership(MembershipDue::default());
        let family = NotSince::membership(interval, rhs_key);
        let names = ("Negative Since Aggregation", "neg_since_agg");
        // Every aggregate still to come lies at or above what the sink
        // released: the open tail from there is owed.
        let progress = |capability, _| TailProgress::new(capability);
        (attrs, not_since_stream(self, rhs_stream, time_stream, interval, &options, names, family, due, sink, progress))
    }

    fn neg_since_join(
        self,
        rhs_stream: MonitorStream<'scope, TDataTime>,
        b_stream: MonitorStream<'scope, TDataTime>,
        time_stream: TimeStream<'scope, TDataTime>,
        lhs_attrs: &[String],
        rhs_attrs: &[String],
        b_attrs: &[String],
        out_attrs: &[String],
        interval: TimeInterval,
        options: OperatorOptions,
    ) -> MonitorStream<'scope, TDataTime> {
        let key_in_beta = indices_of(lhs_attrs, rhs_attrs);
        let key_in_b = indices_of(lhs_attrs, b_attrs);
        let beta_in_b = indices_of(rhs_attrs, b_attrs);
        let out_in_b = indices_of(out_attrs, b_attrs);
        let out_is_b = out_in_b.iter().enumerate().all(|(n, &i)| n == i);

        // Partitioned by the key, A's variables (C binds them all); without
        // key variables, C and B by C's valuation and A everywhere.
        let peers = time_stream.scope().peers();
        let (alpha_stream, beta_stream, b_stream) = if lhs_attrs.is_empty() {
            let all_of_beta: Vec<usize> = (0..rhs_attrs.len()).collect();
            let beta_in_b = beta_in_b.clone();
            (
                route_broadcast_all(self, peers),
                rhs_stream.exchange(move |(t, _): &TransmissionType| fast_hash_columns(t, &all_of_beta)),
                b_stream.exchange(move |(t, _): &TransmissionType| fast_hash_columns(t, &beta_in_b)),
            )
        } else {
            let all_of_alpha: Vec<usize> = (0..lhs_attrs.len()).collect();
            let key_in_beta = key_in_beta.clone();
            (
                self.exchange(move |(t, _): &TransmissionType| fast_hash_columns(t, &all_of_alpha)),
                rhs_stream.exchange(move |(t, _): &TransmissionType| fast_hash_columns(t, &key_in_beta)),
                b_stream.exchange(move |(t, _): &TransmissionType| fast_hash_columns(t, &key_in_b)),
            )
        };
        let rhs_key = Projection::new(key_in_beta, rhs_attrs.len(), OutOfRange::Skip);
        let beta_in_b = Projection::new(beta_in_b, b_attrs.len(), OutOfRange::Panic);
        let out_in_b = (!out_is_b).then(|| Projection::new(out_in_b, b_attrs.len(), OutOfRange::Panic));

        // As NOT SINCE's operator (`not_since_stream`), with B as a fourth
        // input that only the sink reads.
        let path = TimePath { dated: DatedOrder::BeforeWalk, sweep: SweepMode::Sweep, walk: WalkRule::FullAtZero, agenda: true };
        let end = EndPath { cut_at_ceiling: false, visit: VisitOrder::AfterFlush, eos: EosGate::Never };
        let obs = ObservationSequence::new(options.lookup());
        // A window with an end, or one starting above 0, reads the question's
        // own timestamp.
        let own_timestamp = !interval.is_infinite() || interval.get_start() > 0;
        let sink = HoldingProbe::new(beta_in_b, out_in_b, holding_probe::Keep::Holding, PendingWindow::Past { erosion: None, own_timestamp });
        let due = NotSinceDue::Membership(MembershipDue::default());
        let family = NotSince::asked(interval, rhs_key);
        let data = [(Port::Alpha, alpha_stream), (Port::Beta, beta_stream)];
        asked_operator(("Negative Since Join", "neg_since_join"), time_stream, data, b_stream, family, due, path, end, obs, sink)
    }

    /// ONCE's family asked by the asker's facts (`Once::asked`): a key keeps
    /// its betas' time points, no time message sweeps it, and a question at t
    /// is answered once t is final for ONCE (`FinalRule`) and settled on the
    /// asker. The rule: the prefix of the time input and the operand, and for
    /// a bounded window over a covering operand (`get_settled_set_release`,
    /// the anti-join's own gate) also the erosion above a live time point, as
    /// the ONCE aggregation releases. A window that reads timestamps (all but
    /// [0,*)) answers only at a time point with its own timestamp.
    ///
    /// The operand goes by all its columns, in its attribute order; the
    /// asker by its columns at the operand's attributes, in the same order:
    /// a question and every beta of its valuation meet on one worker. An
    /// operand without variables goes to one worker. Under tp = ts the window
    /// is arithmetic: it measures between the question's time point (a
    /// fact's, in the trace) and the witness's, and no witness holds below
    /// the trace's start.
    fn once_join(
        self,
        asker: MonitorStream<'scope, TDataTime>,
        time_stream: TimeStream<'scope, TDataTime>,
        beta_attrs: &[String],
        asker_attrs: &[String],
        out_attrs: &[String],
        interval: TimeInterval,
        keep: holding_probe::Keep,
        options: OperatorOptions,
    ) -> MonitorStream<'scope, TDataTime> {
        let beta_in_asker = indices_of(beta_attrs, asker_attrs);
        let out_in_asker = indices_of(out_attrs, asker_attrs);
        let out_is_asker = out_in_asker.len() == asker_attrs.len() && out_in_asker.iter().enumerate().all(|(n, &i)| n == i);
        let all_of_beta: Vec<usize> = (0..beta_attrs.len()).collect();
        let key = beta_in_asker.clone();
        let beta_stream = self.exchange(move |(t, _): &TransmissionType| fast_hash_columns(t, &all_of_beta));
        let asker_stream = asker.exchange(move |(t, _): &TransmissionType| fast_hash_columns(t, &key));
        let asked_in_asker = Projection::new(beta_in_asker, asker_attrs.len(), OutOfRange::Panic);
        let out_in_asker = (!out_is_asker).then(|| Projection::new(out_in_asker, asker_attrs.len(), OutOfRange::Panic));

        let window = asked_once_window(interval, options.get_settled_set_release());
        let sink = HoldingProbe::new(asked_in_asker, out_in_asker, keep, window);
        // No sweep: an asked key names no band. A timestamp is filed with the
        // due windows as it is named.
        let path = TimePath { dated: DatedOrder::BeforeWalk, sweep: SweepMode::Sweep, walk: WalkRule::FullAtZero, agenda: false };
        let end = EndPath { cut_at_ceiling: false, visit: VisitOrder::AfterFlush, eos: EosGate::Never };
        let obs = ObservationSequence::new(options.lookup());
        let data = [(Port::Alpha, beta_stream)];
        asked_operator(("Once Join", "once_join"), time_stream, data, asker_stream, Once::asked(interval), OnceKeys::of(interval), path, end, obs, sink)
    }
}

/// When an asked ONCE's answer at a time point is final: by the prefix, and
/// for a bounded window over a `covering` operand also by the erosion above a
/// live time point, as the ONCE aggregation releases (an unbounded window
/// reaches back forever and does not erode). Every window but [0,*) reads the
/// question's own timestamp.
fn asked_once_window(interval: TimeInterval, covering: bool) -> PendingWindow {
    let bounded = !interval.is_infinite();
    let erosion = (bounded && covering).then(|| Erosion::Past { b: interval.get_raw_end(), anchor: erosion_anchor_ts });
    PendingWindow::Past { erosion, own_timestamp: bounded || interval.get_start() > 0 }
}

/// The operator of a family asked by another operand's facts
/// (`neg_since_join`, `once_join`): the time input, the family's data inputs
/// on their ports, and the asker's input, which only the sink reads
/// (`TemporalOp::on_probe`). `names` are the operator's and the one its
/// checks report. One batch goes out per answered time point, stamped there:
/// a consumer released by time-point notifications (an aggregation) is
/// notified at a time point without a timestamp only by a stamp at it. The
/// progress owes the sink's owed set (`HoldingProbe`): where the asker is
/// still live and where a question waits, kept to a few stretches
/// (`OWED_STRETCHES`).
#[allow(clippy::too_many_arguments)]
fn asked_operator<'scope, F: Family + 'static, const N: usize>(
    names: (&'static str, &'static str),
    time_stream: TimeStream<'scope, TDataTime>,
    data: [(Port, MonitorStream<'scope, TDataTime>); N],
    asker: MonitorStream<'scope, TDataTime>,
    family: F,
    due: F::Due,
    path: TimePath,
    end: EndPath,
    obs: ObservationSequence,
    sink: HoldingProbe,
) -> MonitorStream<'scope, TDataTime>
where
    F::Due: 'static,
{
    let (name, check_name) = names;
    let mut builder = OperatorBuilder::new(name.to_owned(), time_stream.scope());
    let (output, output_stream) = builder.new_output();
    let mut output = OutputBuilder::<TDataTime, CapacityContainerBuilder<Vec<TransmissionType>>>::from(output);
    let mut time_input = builder.new_input(time_stream, Pipeline);
    let mut data_inputs: Vec<_> = data.into_iter().map(|(port, stream)| (port, builder.new_input(stream, Pipeline))).collect();
    let mut asker_input = builder.new_input(asker, Pipeline);
    for input in 0..N + 2 {
        builder.set_notify_for(input, FrontierInterest::IfCapability);
    }
    builder.build(move |mut capabilities| {
        let progress = TailProgress::per_point(capabilities.pop().unwrap());
        let mut op = TemporalOp::new(check_name, family, due, path, end, obs, sink, progress);
        move |frontiers| {
            let mut output = output.activate();
            time_input.for_each(|time, data| op.on_time(time.time(), TimeMessage::read(time.time(), data.drain(..))));
            for (port, input) in data_inputs.iter_mut() {
                let port = *port;
                input.for_each(|time, data| op.on_data(port, &time, data.drain(..)));
            }
            asker_input.for_each(|time, data| op.on_probe(&time, data.drain(..)));
            op.probe_frontier(frontiers[N + 1].frontier());
            let data: [AntichainRef<'_, TDataTime>; N] = std::array::from_fn(|i| frontiers[i + 1].frontier());
            op.end_activation(frontiers[0].frontier(), &data, |cap, part| output.session(cap).give_container(part));
        }
    });
    output_stream
}

/// NOT SINCE's operator over `alpha`, `beta` and the time stream, for the
/// family, its due windows, the sink and the progress given (`neg_since`,
/// `neg_since_agg`); `names` are the operator's and the one its checks
/// report. `progress` gets the operator's capability and where its inputs
/// lie towards the LETPAST cycle.
#[allow(clippy::too_many_arguments)]
fn not_since_stream<'scope, K: Sink + 'static, P: Progress + 'static>(
    alpha: MonitorStream<'scope, TDataTime>,
    beta: MonitorStream<'scope, TDataTime>,
    time_stream: TimeStream<'scope, TDataTime>,
    interval: TimeInterval,
    options: &OperatorOptions,
    names: (&'static str, &'static str),
    family: NotSince,
    due: NotSinceDue,
    sink: K,
    progress: impl FnOnce(Capability<TDataTime>, CycleInputs) -> P + 'static,
) -> MonitorStream<'scope, TDataTime> {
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
    let (name, check_name) = names;

    alpha.past_ternary_frontier(
        beta,
        time_stream,
        Pipeline,
        Pipeline,
        Pipeline,
        name,
        summaries,
        move |capability, _| {
            let progress = progress(capability, cycle);
            let mut op = TemporalOp::new(check_name, family, due, path, end, obs, sink, progress);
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
    )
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
    /// An asked ONCE erodes exactly when its window is bounded and its
    /// operand covering; every window but [0,*) reads the question's own
    /// timestamp.
    #[test]
    fn the_asked_once_erodes_only_a_bounded_window_over_a_covering_operand() {
        use super::asked_once_window;
        use crate::operators::framework::PendingWindow;
        use crate::timeunits::{TimeInterval, TS};
        for (interval, erodes, own) in [
            (TimeInterval::new(0, TS::new(5)), true, true),
            (TimeInterval::new(2, TS::new(5)), true, true),
            (TimeInterval::new(0, TS::INFINITY), false, false),
            (TimeInterval::new(2, TS::INFINITY), false, true),
        ] {
            for covering in [false, true] {
                let PendingWindow::Past { erosion, own_timestamp } = asked_once_window(interval, covering) else {
                    panic!("a past window");
                };
                assert_eq!(erosion.is_some(), erodes && covering, "{interval:?}, covering {covering}");
                assert_eq!(own_timestamp, own, "{interval:?}");
            }
        }
    }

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
