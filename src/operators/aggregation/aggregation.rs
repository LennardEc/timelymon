use std::collections::BTreeMap;
use timely::dataflow::{operators::Operator};
use timely::dataflow::channels::pact::Pipeline;
use timely::dataflow::operators::generic::FrontierNotificator;
use timely::dataflow::operators::{Capability, Exchange, InputCapability};
use timely::order::PartialOrder as _;
use timely::progress::frontier::MutableAntichain;
use timely::progress::Timestamp;
use crate::core::projection::{OutOfRange, Projection};
use crate::core::run::{Run, RunSet};
use crate::progress::output::OutputStage;
use crate::progress::settled::{SettledDelta, SettledView};
use crate::progress::time_message::TimeMessage;
use crate::progress::trace_domain::TraceDomain;
use crate::dataflow_constructor::dataflow_constructor::{MonitorReturn, MonitorStream, TimeStream};
use crate::operators::aggregation::table::AggregationTable;
use crate::operators::data_structures::aggregations::aggregation_sequences::group_aggregations_sequence::GroupAggregationSeqs;
use crate::operators::non_temporal_shared_functions::{split_keys};
use crate::operators::support::support_operators::{
    owned_ranges, time_segment_length, SupportOperators,
};
use crate::parser::formula_syntax_tree::{AggFunc, Constant};
use crate::types::DistributeSide::RHS;
use crate::types::{OperatorOptions, TDataTime, TransmissionRange, TransmissionType, Valuation};

/// Bucket size of the time-segment partitioning of the ungrouped aggregation,
/// see `ungrouped`.
const TIME_SEGMENT_BUCKET: usize = 25;

/// What an aggregation keeps of its operand: the contributions so far, from
/// which it releases the aggregates of settled time points.
trait AggregationState {
    /// One record of the operand: `tuple` holds at `ranges`.
    fn insert(&mut self, tuple: Valuation, ranges: Vec<TransmissionRange>);

    /// Stages the aggregates at the time points `lo..=hi` in `res`; they are
    /// not released again.
    fn release_range(&mut self, lo: usize, hi: usize, res: &mut OutputStage);
}

/// A grouped aggregation: one aggregation sequence of the term per group, in
/// the table the temporal aggregations keep their groups in. A group keeps
/// the time points it has released until a release leaves it empty and drops
/// it: until then release builds clip an operand verdict there away, and
/// debug and checks builds refuse it. A group created again starts without
/// them, so nothing clips or refuses its verdicts there; in contract none
/// comes, as a time point is released only once it is settled.
struct Grouped {
    table: AggregationTable,
    /// A tuple's group: its group-by columns, in the group-by order.
    group_by: Projection,
    term_index: usize,
}

impl Grouped {
    fn new(agg_f: AggFunc, group_by: Projection, term_index: usize) -> Self {
        Grouped { table: AggregationTable::new(agg_f), group_by, term_index }
    }
}

impl AggregationState for Grouped {
    fn insert(&mut self, tuple: Valuation, ranges: Vec<TransmissionRange>) {
        let term = tuple[self.term_index].clone();
        self.table.insert_ranges(self.group_by.gather(&tuple), term, ranges);
    }

    fn release_range(&mut self, lo: usize, hi: usize, res: &mut OutputStage) {
        self.table.release_range(lo, hi, res);
    }
}

/// An ungrouped aggregation: the aggregation sequence of the term as one
/// group without columns, and the default value where nothing holds. Its
/// released time points are final: release builds clip an operand verdict
/// there away, and debug and checks builds refuse it.
struct Ungrouped {
    seqs: GroupAggregationSeqs,
    default: Constant,
    term_index: usize,
}

impl Ungrouped {
    fn new(agg_f: AggFunc, default: Constant, term_index: usize) -> Self {
        Ungrouped { seqs: GroupAggregationSeqs::init(agg_f), default, term_index }
    }
}

impl AggregationState for Ungrouped {
    fn insert(&mut self, tuple: Valuation, ranges: Vec<TransmissionRange>) {
        for range in &ranges {
            self.seqs.check_unreleased(&[], range.start(), range.end());
        }
        self.seqs.range_insert(tuple[self.term_index].clone(), ranges);
    }

    fn release_range(&mut self, lo: usize, hi: usize, res: &mut OutputStage) {
        self.seqs.release_range_or_default(lo, hi, &self.default, res);
    }
}

/// Without `--tp-eq-ts` an aggregation releases each time point at a
/// notification there, which the time message of a time point with a
/// timestamp gives. A time point without one gets no time message, so the
/// operand's batches give it: `notify` is called at each time point of
/// `tps` the stamp `time` holds, other than the stamp itself, which the
/// caller notifies. The operand sends a verdict at such a time point under a
/// stamp that holds it, often a wider one; its aggregate was never released.
fn notify_at_time_points(time: &InputCapability<TDataTime>, tps: &mut Vec<usize>, mut notify: impl FnMut(Capability<TDataTime>)) {
    tps.sort_unstable();
    tps.dedup();
    for tp in tps.drain(..) {
        let at = TDataTime::TimePoint(tp);
        if time.time().covers(tp) && *time.time() != at {
            notify(time.delayed(&at, 0));
        }
    }
}

/// The time points a held capability stands for.
fn piece_of(cap: &Capability<TDataTime>) -> Run {
    let (lo, hi) = cap.time().bounds().expect("a held time message names time points");
    Run { lo, hi }
}

/// The time messages an aggregation holds, cut to the time points it has not
/// released yet: one capability per piece, keyed by the piece's first time
/// point. Time messages name disjoint ranges and a cut keeps the pieces
/// disjoint, so the pieces a range of time points meets are found by one
/// lookup, and a time message touched by nothing is not touched at all.
/// Pieces are never merged: distinct time points are incomparable, so no
/// capability could stand for two of them.
#[derive(Default)]
struct HeldTimeMessages {
    pieces: BTreeMap<usize, Capability<TDataTime>>,
}

impl HeldTimeMessages {
    /// Holds the time message `time` for its time points not in `released`.
    fn hold(&mut self, time: &InputCapability<TDataTime>, released: &RunSet) {
        let Some((lo, hi)) = time.time().bounds() else {
            return;
        };
        debug_assert!(hi < usize::MAX, "a time message names the open element's stamp");
        for piece in released.gaps_in(lo, hi + 1) {
            debug_assert!(self.meeting(piece).next().is_none(), "time message {piece:?} overlaps a held one");
            self.pieces.insert(piece.lo, time.delayed(&TDataTime::covering(piece.lo, piece.hi), 0));
        }
    }

    /// The held pieces that share a time point with `range`, in increasing
    /// order, by their keys.
    fn meeting(&self, range: Run) -> impl Iterator<Item = (usize, &Capability<TDataTime>)> + '_ {
        // of the pieces starting at or below `range.lo`, only the last can reach it
        let from = match self.pieces.range(..=range.lo).next_back() {
            Some((&lo, cap)) if piece_of(cap).hi >= range.lo => lo,
            _ => range.lo,
        };
        self.pieces.range(from..=range.hi).map(|(&lo, cap)| (lo, cap))
    }

    /// Whether one held piece holds the stamp `time`, that is, covers all of
    /// its time points. Pieces are disjoint, so only the last one starting at
    /// or below the stamp's first time point can.
    fn holds(&self, time: &TDataTime) -> bool {
        let Some((lo, _)) = time.bounds() else {
            return false;
        };
        self.pieces.range(..=lo).next_back().is_some_and(|(_, cap)| cap.time().less_equal(time))
    }

    /// Sends `aggregates`, which lie inside the released `runs`, under the
    /// pieces that hold their time points, then cuts `runs` out of the pieces.
    /// One batch per piece, in increasing order, stamped with the span of its
    /// records; a valuation's ranges inside one piece stay one record.
    fn release(
        &mut self,
        runs: &RunSet,
        aggregates: impl IntoIterator<Item = TransmissionType>,
        mut send: impl FnMut(&Capability<TDataTime>, &mut Vec<TransmissionType>),
    ) {
        let mut batches: BTreeMap<usize, PieceBatch> = BTreeMap::new();
        for (valuation, ranges) in aggregates {
            for range in ranges {
                let range = Run::new(range.start(), range.end());
                let mut uncovered = range.hi - range.lo + 1;
                for (key, cap) in self.meeting(range) {
                    let piece = piece_of(cap);
                    let part = Run::new(range.lo.max(piece.lo), range.hi.min(piece.hi));
                    uncovered -= part.hi - part.lo + 1;
                    batches.entry(key).or_insert_with(|| PieceBatch::new(part)).push(&valuation, part);
                }
                // Every released time point lies in the trace, so a time message
                // named it, and it is released once: a held piece covers it.
                debug_assert_eq!(uncovered, 0, "aggregates at {range:?} outside every held time message");
            }
        }
        for (key, mut batch) in batches {
            let held = &self.pieces[&key];
            let stamp = TDataTime::covering(batch.span.lo, batch.span.hi);
            if *held.time() == stamp {
                send(held, &mut batch.records);
            } else {
                send(&held.delayed(&stamp), &mut batch.records);
            }
        }
        for &run in runs.as_slice() {
            self.cut(run);
        }
    }

    /// Cuts the released `run` out of the pieces: a piece across one of its
    /// ends keeps what lies outside it.
    fn cut(&mut self, run: Run) {
        loop {
            let Some(key) = self.meeting(run).next().map(|(key, _)| key) else {
                return;
            };
            let cap = self.pieces.remove(&key).expect("a piece met is held");
            let piece = piece_of(&cap);
            if piece.lo < run.lo {
                self.pieces.insert(piece.lo, cap.delayed(&TDataTime::covering(piece.lo, run.lo - 1)));
            }
            if piece.hi > run.hi {
                self.pieces.insert(run.hi + 1, cap.delayed(&TDataTime::covering(run.hi + 1, piece.hi)));
            }
        }
    }
}

/// What one release sends under one held piece: its records, and the time
/// points they span.
struct PieceBatch {
    span: Run,
    records: Vec<TransmissionType>,
}

impl PieceBatch {
    fn new(span: Run) -> Self {
        PieceBatch { span, records: Vec::new() }
    }

    /// `valuation` at the time points `part`. The ranges of one valuation
    /// come in one after the other, so they join its last record.
    fn push(&mut self, valuation: &Valuation, part: Run) {
        self.span = Run::new(self.span.lo.min(part.lo), self.span.hi.max(part.hi));
        let range = if part.lo == part.hi {
            TransmissionRange::Single(part.lo)
        } else {
            TransmissionRange::Multiple(part.lo, part.hi)
        };
        match self.records.last_mut() {
            Some((last, ranges)) if last == valuation => ranges.push(range),
            _ => self.records.push((valuation.clone(), vec![range])),
        }
    }
}

/// Under `--tp-eq-ts` an aggregation releases, run by run, the time points of
/// the trace both its inputs have settled ([`SettledDelta`]), under the time
/// messages that named them ([`HeldTimeMessages`]). A time message names a
/// range of time points, and every one of them gets its aggregate, the
/// ungrouped one its default value where nothing holds. An activation that
/// settles nothing new touches no held time message. Without the flag each
/// time message names one time point, and the aggregation releases it at its
/// own notification.
struct TraceRelease {
    /// The time points the time messages named.
    trace: TraceDomain,
    released: SettledDelta,
    held: HeldTimeMessages,
    /// The operand's messages, each held at its stamp until neither input can
    /// still deliver there, as the notification path held them. An operand
    /// that holds its verdicts back sends them under one stamp that covers
    /// the time messages held for them. Holding that stamp until they are
    /// released keeps the progress tracker reading one element there: the
    /// time messages' time points are incomparable, and read on their own,
    /// every change to one of them costs the tracker a pass over all of them.
    ///
    /// A stamp that a held piece holds already is not held again: every
    /// activation sorts all pending stamps, and the progress tracker keeps
    /// each one, so one stamp per time point under a time message that names
    /// a range costs every step a pass over all of them. The piece holds the
    /// stamp for as long as the operand's hold would: a piece is cut only
    /// where a run is released, and once a time point of the stamp is
    /// released, neither input can still deliver at the stamp, so its hold
    /// would end in that activation too.
    operand: FrontierNotificator<TDataTime>,
    /// The time and the data frontiers, read once per activation.
    view: SettledView,
}

impl TraceRelease {
    fn new() -> Self {
        TraceRelease {
            trace: TraceDomain::default(),
            released: SettledDelta::new(),
            held: HeldTimeMessages::default(),
            operand: FrontierNotificator::default(),
            view: SettledView::new(),
        }
    }

    /// A time message: its time points join the trace, and it is held for
    /// them.
    fn hear(&mut self, time: &InputCapability<TDataTime>, payload: impl IntoIterator<Item = usize>) {
        if let Some(m) = TimeMessage::read(time.time(), payload) {
            self.trace.name_range(m.lo, m.hi);
            self.held.hold(time, self.released.released());
        }
    }

    /// An operand message: held at its stamp, unless a held piece holds it
    /// already (see `operand`).
    fn hold_operand(&mut self, time: &InputCapability<TDataTime>) {
        if !self.held.holds(time.time()) {
            self.operand.notify_at(time.retain(0));
        }
    }

    /// Releases from `state` the runs both inputs settled in the trace that
    /// were not released before, and sends their aggregates through `send`;
    /// then lets go of the operand messages neither input can still deliver
    /// at.
    fn release(
        &mut self,
        time: &MutableAntichain<TDataTime>,
        data: &MutableAntichain<TDataTime>,
        state: &mut impl AggregationState,
        send: impl FnMut(&Capability<TDataTime>, &mut Vec<TransmissionType>),
    ) {
        self.view.reread([time.frontier(), data.frontier()]);
        let runs = self.released.take_in_trace(&self.view, &self.trace);
        if !runs.is_empty() {
            let mut aggregates = OutputStage::default();
            for &Run { lo, hi } in runs.as_slice() {
                state.release_range(lo, hi, &mut aggregates);
            }
            self.held.release(&runs, aggregates.drain(), send);
        }
        while self.operand.next(&[data, time]).is_some() {}
    }
}

/// Under `--tp-eq-ts`: the aggregation `state` of `operand`, released by runs
/// ([`TraceRelease`]). A worker that does not `release` only takes its share
/// of the operand in and holds no capability.
fn release_by_runs<'scope, A: AggregationState + 'static>(
    operand: MonitorStream<'scope, TDataTime>,
    time_stream: TimeStream<'scope, TDataTime>,
    name: &str,
    releases: bool,
    mut state: A,
) -> MonitorStream<'scope, TDataTime> {
    operand.binary_frontier(time_stream, Pipeline, Pipeline, name, move |_cap, _info| {
        let mut release = releases.then(TraceRelease::new);
        move |(input, input_frontier), (time_input, time_frontier), output| {
            time_input.for_each_time(|time, data| {
                if let Some(release) = release.as_mut() {
                    release.hear(&time, data.flat_map(|d| d.drain(..)));
                }
            });
            input.for_each_time(|time, data| {
                if let Some(release) = release.as_mut() {
                    release.hold_operand(&time);
                }
                for (tuple, ranges) in data.flat_map(|d| d.drain(..)) {
                    state.insert(tuple, ranges);
                }
            });
            if let Some(release) = release.as_mut() {
                release.release(time_frontier, input_frontier, &mut state, |cap, batch| {
                    output.session(cap).give_container(batch)
                });
            }
        }
    })
}

pub trait AggregationOperators<'scope, T: Timestamp> {
    /// `var <- agg_f term; group_by` over the stream: grouped, or with no
    /// group-by one aggregate per time point, `default` where nothing holds.
    fn aggregation(
        self,
        time_stream: TimeStream<'scope, T>,
        attrs: Vec<String>,
        var: String,
        agg_f: AggFunc,
        term: String,
        group_by: Vec<String>,
        default: Constant,
        options: &OperatorOptions,
    ) -> MonitorReturn<'scope, T>;
}

impl<'scope> AggregationOperators<'scope, TDataTime> for MonitorStream<'scope, TDataTime> {
    fn aggregation(
        self,
        time_stream: TimeStream<'scope, TDataTime>,
        attrs: Vec<String>,
        var: String,
        agg_f: AggFunc,
        term: String,
        group_by: Vec<String>,
        default: Constant,
        options: &OperatorOptions,
    ) -> MonitorReturn<'scope, TDataTime> {
        let term_index = get_term_index(&attrs, term).unwrap();
        if group_by.is_empty() {
            return (vec![var], ungrouped(self, time_stream, agg_f, term_index, default, options));
        }
        let group_by_indices = get_group_by_indices(&attrs, &group_by);
        let group = Projection::new(group_by_indices.clone(), attrs.len(), OutOfRange::Panic);
        let input = self.distribute_agg(RHS, &vec![], &attrs, &group_by);
        let mut new_attrs = split_keys(attrs, &group_by_indices).0;
        new_attrs.insert(0, var);

        let state = Grouped::new(agg_f, group, term_index);
        // Under --tp-eq-ts every worker releases its groups.
        if options.lookup().tp_eq_ts() {
            return (new_attrs, release_by_runs(input, time_stream, "Aggregation", true, state));
        }
        (new_attrs, release_by_notifications(input, time_stream, "Aggregation", state, None))
    }
}

/// The aggregation with no group-by: one aggregate per time point, `default`
/// where nothing holds.
///
/// An ungrouped aggregate at time-point i depends only on the satisfactions
/// at i, so the operator partitions on TIME rather than pinning everything to
/// one worker: `partition_hashing` deals global time-point segments out
/// round-robin, and the owner of a segment receives every contribution to it
/// and computes its aggregates whole. No partial results and no combine step,
/// for every function, MED included. The time stream must be the broadcast
/// one: every worker needs a notification at every time-point, or a segment
/// without contributions would never release its default values.
fn ungrouped<'scope>(
    operand: MonitorStream<'scope, TDataTime>,
    time_stream: TimeStream<'scope, TDataTime>,
    agg_f: AggFunc,
    term_index: usize,
    default: Constant,
    options: &OperatorOptions,
) -> MonitorStream<'scope, TDataTime> {
    let state = Ungrouped::new(agg_f, default, term_index);
    let peers = operand.scope().peers();
    let index = operand.scope().index();

    // Under --tp-eq-ts one worker owns the whole aggregation: it receives
    // every contribution and releases every time point of the trace, its
    // default value included, by runs; the others release nothing.
    if options.lookup().tp_eq_ts() {
        let input = if peers > 1 { operand.exchange(|_| 0) } else { operand };
        return release_by_runs(input, time_stream, "Aggregation Special", index == 0, state);
    }

    // A single worker owns every segment: skip the routing stage and the
    // ownership filter, which would only cost a per-tuple allocation.
    if peers == 1 {
        return release_by_notifications(operand, time_stream, "Aggregation Special", state, None);
    }
    let owner = Owner { segment_length: time_segment_length(TIME_SEGMENT_BUCKET), peers, index };
    release_by_notifications(operand.partition_hashing(TIME_SEGMENT_BUCKET), time_stream, "Aggregation Special", state, Some(owner))
}

/// The time segments a worker owns, of the time partitioning of the
/// ungrouped aggregation.
struct Owner {
    segment_length: usize,
    peers: usize,
    index: usize,
}

/// Without `--tp-eq-ts`: the aggregation `state` of `operand`, releasing EACH
/// settled time-point at its OWN capability, at a notification there (the
/// time message of a time point, or the operand's batches for one without a
/// timestamp, `notify_at_time_points`). With `owner`, only the parts of the
/// aggregates in the time segments the worker owns go out.
///
/// A notification at `tp` fires when nothing in the frontier is
/// `<= TimePoint(tp)`, and under the interval order that is a claim about
/// `tp` ALONE: distinct time-points are incomparable, so a frontier of
/// `{TimePoint(3), TimePoint(7)}` delivers a notification at 5 while 3 is
/// still live. Every delivered `tp` is therefore settled, ISLANDS INCLUDED.
///
/// The old code took the highest delivered notification, clamped it to the
/// scalar frontier FLOOR, and released a prefix up to there, which dropped
/// every settled island above a straggler (a bare aggregation withheld all
/// its verdicts above a gap, forever); the ungrouped one also consumed every
/// delivered notification and, with the floor at 0, released nothing at all
/// (measured on the streamed straggler fixture: 1 verdict line against 73 in
/// dense mode). The clamp existed to stop a prefix release from sweeping in a
/// live intermediate time-point. `release_range(tp, tp)` touches only the
/// one settled point, never a range, so a live tp is never swept. This keeps
/// the per-TIME-POINT semantics -- unlike routing through `ONCE [0,0]`, which
/// is a TIMESTAMP window and over-counts on ts ties.
fn release_by_notifications<'scope, A: AggregationState + 'static>(
    operand: MonitorStream<'scope, TDataTime>,
    time_stream: TimeStream<'scope, TDataTime>,
    name: &str,
    mut state: A,
    owner: Option<Owner>,
) -> MonitorStream<'scope, TDataTime> {
    // The time points of an operand message (`notify_at_time_points`).
    let mut tps: Vec<usize> = Vec::new();
    operand.binary_notify(time_stream, Pipeline, Pipeline, name, None, move |input, time_input, output, notificator| {
        time_input.for_each(|time, _| {
            notificator.notify_at(time.delayed(&time.time(), 0));
        });

        input.for_each(|time, data| {
            for (tuple, ranges) in data.drain(..) {
                tps.extend(ranges.iter().flat_map(|r| r.start()..=r.end()));
                state.insert(tuple, ranges);
            }
            notificator.notify_at(time.delayed(&time.time(), 0));
            notify_at_time_points(&time, &mut tps, |cap| notificator.notify_at(cap));
        });

        while let Some((cap, _)) = notificator.next() {
            if let TDataTime::TimePoint(tp) = cap.time().clone() {
                let mut res = OutputStage::default();
                state.release_range(tp, tp, &mut res);
                // Every worker is notified at every time-point, since the time
                // stream is broadcast, and releases it to evict its state; but
                // contributions only ever reach a time-point's owner. Emit only
                // the owned part, or every other worker would report its
                // default beside the owner's value.
                let mut send_result: Vec<TransmissionType> = match &owner {
                    None => res.drain().collect(),
                    Some(Owner { segment_length, peers, index }) => res
                        .drain()
                        .filter_map(|(val, ranges)| {
                            let owned = owned_ranges(ranges, *segment_length, *peers, *index);
                            (!owned.is_empty()).then_some((val, owned))
                        })
                        .collect(),
                };
                if !send_result.is_empty() {
                    output.session(&cap).give_container(&mut send_result);
                }
            }
        }
    })
}

pub(crate) fn get_group_by_indices(attrs: &Vec<String>, group_by: &Vec<String>) -> Vec<usize> {
    let mut indices = vec![];
    for g in group_by {
        for (i, a) in attrs.iter().enumerate() {
            if *g == *a {
                indices.push(i);
            }
        }
    }
    indices
}

pub(crate) fn get_term_index(attrs: &Vec<String>, term: String) -> Option<usize> {
    attrs.iter().position(|x| *x == term)
}

#[cfg(test)]
mod tests {
    use super::{AggregationState, Grouped, Ungrouped};
    use crate::core::projection::{OutOfRange, Projection};
    use crate::parser::formula_syntax_tree::AggFunc;
    use crate::parser::formula_syntax_tree::Constant::Int;
    use crate::progress::output::{OutputStage, EMISSION_CHECKS};
    use crate::types::TransmissionRange;
    use crate::types::TransmissionRange::{Multiple, Single};
    use itertools::Itertools;
    use std::panic::{catch_unwind, AssertUnwindSafe};

    /// Every `(time point, value)` a stage holds, sorted, taken from it.
    fn pairs(res: &mut OutputStage) -> Vec<(usize, i64)> {
        let mut out = Vec::new();
        for (val, ranges) in res.drain() {
            let Some(Int(v)) = val.first() else { panic!("unexpected valuation {val:?}") };
            for r in ranges {
                out.extend((r.start()..=r.end()).map(|tp| (tp, *v)));
            }
        }
        out.sort_unstable();
        out
    }

    /// `value` at each time point of `lo..=hi`.
    fn at(lo: usize, hi: usize, value: i64) -> Vec<(usize, i64)> {
        (lo..=hi).map(|tp| (tp, value)).collect()
    }

    /// An operand verdict at a time point below the released prefix: release
    /// builds clip it away, debug and checks builds refuse it. Either way the
    /// time points released later get one value each.
    #[test]
    fn an_insert_at_a_released_time_point_is_clipped_or_refused() {
        let mut state = Ungrouped::new(AggFunc::Sum, Int(0), 0);
        state.insert(vec![Int(1)], vec![Multiple(0, 5)]);
        let mut first = OutputStage::default();
        state.release_range(0, 4, &mut first);
        assert_eq!(pairs(&mut first), at(0, 4, 1));

        let late = catch_unwind(AssertUnwindSafe(|| state.insert(vec![Int(7)], vec![Single(2)])));
        match late {
            Err(e) => {
                assert!(EMISSION_CHECKS, "release builds refuse nothing");
                let message = e.downcast_ref::<String>().cloned().unwrap_or_default();
                assert!(message.starts_with("an aggregation got its operand's verdict at time point 2 of group []"), "{message}");
            }
            Ok(()) => assert!(!EMISSION_CHECKS, "debug and checks builds refuse the insert at 2"),
        }
        let mut later = OutputStage::default();
        state.release_range(6, 10, &mut later);
        state.release_range(5, 5, &mut later);
        assert_eq!(pairs(&mut later), [at(5, 5, 1), at(6, 10, 0)].concat());
    }

    /// The grouped aggregation alike, while the group holds an aggregate: an
    /// operand verdict at a time point the group has released is clipped away
    /// in release builds and refused in debug and checks builds. Either way
    /// the group gets one value at each time point.
    #[test]
    fn a_grouped_insert_at_a_released_time_point_is_clipped_or_refused() {
        // the term in column 0, the group in column 1
        let mut state = Grouped::new(AggFunc::Sum, Projection::new(vec![1], 2, OutOfRange::Panic), 0);
        state.insert(vec![Int(1), Int(9)], vec![Multiple(0, 5)]);
        let mut first = OutputStage::default();
        state.release_range(0, 4, &mut first);
        assert_eq!(pairs(&mut first), at(0, 4, 1));

        let late = catch_unwind(AssertUnwindSafe(|| state.insert(vec![Int(7), Int(9)], vec![Single(2)])));
        match late {
            Err(e) => {
                assert!(EMISSION_CHECKS, "release builds refuse nothing");
                let message = e.downcast_ref::<String>().cloned().unwrap_or_default();
                assert!(message.starts_with("an aggregation got its operand's verdict at time point 2 of group [Int(9)]"), "{message}");
            }
            Ok(()) => assert!(!EMISSION_CHECKS, "debug and checks builds refuse the insert at 2"),
        }
        let mut later = OutputStage::default();
        state.release_range(2, 2, &mut later);
        state.release_range(5, 5, &mut later);
        assert_eq!(pairs(&mut later), at(5, 5, 1));
    }

    /// A settled stretch above a live gap is released when it settles, and the
    /// gap later, each time point once.
    #[test]
    fn a_stretch_above_a_gap_and_the_gap_are_released_once_each() {
        let mut state = Ungrouped::new(AggFunc::Sum, Int(0), 0);
        state.insert(vec![Int(5)], vec![Multiple(0, 5)]);
        let mut stretch = OutputStage::default();
        state.release_range(3, 5, &mut stretch);
        assert_eq!(pairs(&mut stretch), at(3, 5, 5));

        let mut gap = OutputStage::default();
        state.release_range(0, 5, &mut gap);
        assert_eq!(pairs(&mut gap), at(0, 2, 5), "only the time points not released before");

        let mut again = OutputStage::default();
        state.release_range(0, 9, &mut again);
        assert_eq!(pairs(&mut again), at(6, 9, 0));
    }

    /// The ungrouped aggregate has a value at every time point: the default
    /// where nothing holds.
    #[test]
    fn untouched_time_points_get_the_default() {
        let mut state = Ungrouped::new(AggFunc::Sum, Int(0), 0);
        state.insert(vec![Int(7)], vec![Single(5)]);
        let mut res = OutputStage::default();
        state.release_range(0, 6, &mut res);
        assert_eq!(pairs(&mut res), [at(0, 4, 0), at(5, 5, 7), at(6, 6, 0)].concat());
    }

    /// The records in every order give the same aggregates, released in one
    /// window or in two whose upper one goes first.
    #[test]
    fn the_aggregates_do_not_depend_on_the_order_of_the_records() {
        let records: Vec<(i64, Vec<TransmissionRange>)> = vec![
            (10, vec![Multiple(3, 9), Multiple(20, 24)]),
            (5, vec![Multiple(3, 9), Multiple(20, 24)]),
            (20, vec![Single(5)]),
            (100, vec![Single(13)]),
            (30, vec![Multiple(15, 22)]),
        ];
        let expected = [
            at(0, 2, 0),
            at(3, 4, 15),
            at(5, 5, 35),
            at(6, 9, 15),
            at(10, 12, 0),
            at(13, 13, 100),
            at(14, 14, 0),
            at(15, 19, 30),
            at(20, 22, 45),
            at(23, 24, 15),
            at(25, 25, 0),
        ]
        .concat();
        for order in records.iter().permutations(records.len()) {
            for split in [None, Some(10)] {
                let mut state = Ungrouped::new(AggFunc::Sum, Int(0), 0);
                for (value, ranges) in order.iter() {
                    state.insert(vec![Int(*value)], ranges.clone());
                }
                let mut res = OutputStage::default();
                if let Some(split) = split {
                    state.release_range(split, 25, &mut res);
                }
                state.release_range(0, 25, &mut res);
                assert_eq!(pairs(&mut res), expected, "order {order:?}, first released from {split:?}");
            }
        }
    }
}
