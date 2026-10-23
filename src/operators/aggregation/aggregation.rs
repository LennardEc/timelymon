use crate::building_blocks::fast_hash::FastMap as HashMap;

use std::collections::BTreeMap;
use timely::dataflow::{operators::Operator};
use timely::dataflow::channels::pact::Pipeline;
use timely::dataflow::operators::generic::FrontierNotificator;
use timely::dataflow::operators::{Capability, Exchange, InputCapability};
use timely::progress::frontier::MutableAntichain;
use timely::progress::Timestamp;
use crate::core::projection::{OutOfRange, Projection};
use crate::core::run::{Run, RunSet};
use crate::progress::output::OutputStage;
use crate::progress::settled::{SettledDelta, SettledView};
use crate::progress::time_message::TimeMessage;
use crate::progress::trace_domain::TraceDomain;
use crate::dataflow_constructor::dataflow_constructor::{MonitorReturn, MonitorStream, TimeStream};
use crate::operators::data_structures::aggregations::aggregation_sequences::group_aggregations_sequence::GroupAggregationSeqs;
use crate::operators::data_structures::aggregations::aggregation_sequences::no_group_aggregation_sequence::NoGroupAggregationSeqs;
use crate::operators::data_structures::types::CleanUp;
use crate::operators::non_temporal_shared_functions::{split_keys};
use crate::operators::support::support_operators::{
    owned_ranges, time_segment_length, SupportOperators,
};
use crate::parser::formula_syntax_tree::{AggFunc, Constant};
use crate::types::{OperatorOptions, TDataTime, TransmissionRange, TransmissionType, Valuation};

/// Bucket size of the time-segment partitioning of the ungrouped aggregation,
/// see `aggregation_special`.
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

/// A grouped aggregation: one aggregation sequence of the term per group.
struct Grouped {
    groups: HashMap<Valuation, GroupAggregationSeqs>,
    agg_f: AggFunc,
    /// A tuple's group: its group-by columns, in the group-by order.
    group_by: Projection,
    term_index: usize,
}

impl Grouped {
    fn new(agg_f: AggFunc, group_by: Projection, term_index: usize) -> Self {
        Grouped {
            groups: HashMap::from_iter([(vec![], GroupAggregationSeqs::init(agg_f))]),
            agg_f,
            group_by,
            term_index,
        }
    }
}

impl AggregationState for Grouped {
    fn insert(&mut self, tuple: Valuation, ranges: Vec<TransmissionRange>) {
        let group = self.group_by.gather(&tuple);
        let term = tuple[self.term_index].clone();
        let agg_f = self.agg_f;
        self.groups.entry(group).or_insert_with(|| GroupAggregationSeqs::init(agg_f)).range_insert(term, ranges);
    }

    fn release_range(&mut self, lo: usize, hi: usize, res: &mut OutputStage) {
        self.groups.retain(|group, agg| CleanUp::Keep == agg.release_range(lo, hi, group.clone(), res));
    }
}

/// An ungrouped aggregation: one aggregation sequence of the term, with the
/// default value where nothing holds.
struct Ungrouped {
    seqs: NoGroupAggregationSeqs,
    term_index: usize,
}

impl AggregationState for Ungrouped {
    fn insert(&mut self, tuple: Valuation, ranges: Vec<TransmissionRange>) {
        self.seqs.insert(tuple[self.term_index].clone(), ranges);
    }

    fn release_range(&mut self, lo: usize, hi: usize, res: &mut OutputStage) {
        self.seqs.release_range(lo, hi, res);
    }
}

/// The time points a held capability stands for.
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

    /// An operand message: held at its stamp (see `operand`).
    fn hold_operand(&mut self, time: &InputCapability<TDataTime>) {
        self.operand.notify_at(time.retain(0));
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
    fn aggregation(
        self,
        time_stream: TimeStream<'scope, T>,
        attrs: Vec<String>,
        var: String,
        agg_f: AggFunc,
        term: String,
        group_by: Vec<String>,
        options: &OperatorOptions,
    ) -> MonitorReturn<'scope, T>;
    fn aggregation_special(
        self,
        time_stream: TimeStream<'scope, T>,
        attrs: Vec<String>,
        var: String,
        agg_f: AggFunc,
        term: String,
        term_type: Constant,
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
        options: &OperatorOptions,
    ) -> MonitorReturn<'scope, TDataTime> {
        let group_by_indices = get_group_by_indices(&attrs, &group_by);
        let term_index = get_term_index(&attrs, term).unwrap();
        let group = Projection::new(group_by_indices.clone(), attrs.len(), OutOfRange::Panic);

        let mut new_attrs = split_keys(attrs, &group_by_indices).0;
        new_attrs.insert(0, var);

        let mut state = Grouped::new(agg_f, group, term_index);
        // Under --tp-eq-ts every worker releases its groups.
        if options.lookup().tp_eq_ts() {
            return (new_attrs, release_by_runs(self, time_stream, "Aggregation", true, state));
        }

        // The time points of an operand message (`notify_at_time_points`).
        let mut tps: Vec<usize> = Vec::new();
        let output = self.binary_notify(
            time_stream,
            Pipeline,
            Pipeline,
            "Aggregation",
            None,
            move |input, time_input, output, notificator| {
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

                // The settled PREFIX, which is not what the notifications say.
                //
                // Release EACH settled time-point at its OWN capability. A
                // FrontierNotificator delivers a notification exactly when the
                // frontier passes that time, so every delivered `tp` is settled
                // -- INCLUDING an island above a still-live gap. The old code
                // took the highest delivered notification, clamped it to the
                // scalar frontier FLOOR, and released a prefix up to there,
                // which dropped every settled island above a straggler (a bare
                // aggregation withheld all its verdicts above a gap, forever).
                //
                // The clamp existed to stop a prefix release from sweeping in a
                // live intermediate time-point (the interval order makes
                // distinct tps incomparable, so a notification at 5 can arrive
                // while 3 is live). Releasing per delivered tp with
                // `release_range(tp, tp)` removes that hazard at the source: it
                // touches only the one settled point, never a range, so a live
                // tp is never swept. This keeps the per-TIME-POINT semantics --
                // unlike routing through `ONCE [0,0]`, which is a TIMESTAMP
                // window and over-counts on ts ties.
                while let Some((cap, _)) = notificator.next() {
                    if let TDataTime::TimePoint(tp) = cap.time().clone() {
                        let mut res = OutputStage::default();
                        state.release_range(tp, tp, &mut res);
                        if !res.is_empty() {
                            let mut send_result = res
                                .drain()
                                .collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                            output.session(&cap).give_container(&mut send_result);
                        }
                    }
                }
            },
        );
        (new_attrs, output)
    }

    fn aggregation_special(
        self,
        time_stream: TimeStream<'scope, TDataTime>,
        attrs: Vec<String>,
        var: String,
        agg_f: AggFunc,
        term: String,
        default: Constant,
        options: &OperatorOptions,
    ) -> MonitorReturn<'scope, TDataTime> {
        let term_index = get_term_index(&attrs, term.clone()).unwrap();
        let mut state = Ungrouped { seqs: NoGroupAggregationSeqs::init(default, agg_f.clone()), term_index };

        // An ungrouped aggregate at time-point i depends only on the
        // satisfactions at i, so the operator partitions on TIME rather than
        // pinning everything to one worker: `partition_hashing` deals global
        // time-point segments out round-robin, and the owner of a segment
        // receives every contribution to it and computes its aggregates whole.
        // No partial results and no combine step, for every function, MED
        // included. The time stream must be the broadcast one: every worker
        // needs a notification at every time-point, or a segment without
        // contributions would never release its default values.
        let peers = self.scope().peers();
        let index = self.scope().index();

        // Under --tp-eq-ts one worker owns the whole aggregation: it receives
        // every contribution and releases every time point of the trace, its
        // default value included, by runs; the others release nothing.
        if options.lookup().tp_eq_ts() {
            let input = if peers > 1 { self.exchange(|_| 0) } else { self };
            return (vec![var], release_by_runs(input, time_stream, "Aggregation Special", index == 0, state));
        }

        let segment_length = time_segment_length(TIME_SEGMENT_BUCKET);
        // A single worker owns every segment: skip the routing stage and the
        // ownership filter, which would only cost a per-tuple allocation.
        let input = if peers > 1 {
            self.partition_hashing(TIME_SEGMENT_BUCKET)
        } else {
            self
        };

        // The time points of an operand message (`notify_at_time_points`).
        let mut tps: Vec<usize> = Vec::new();
        let output = input.binary_notify(
            time_stream,
            Pipeline,
            Pipeline,
            "Aggregation Special",
            None,
            move |input, time_input, output, notificator| {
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

                // Release EACH settled time-point at its OWN capability, the same
                // rule the grouped twin uses.
                //
                // A notification at `tp` fires when nothing in the frontier is
                // `<= TimePoint(tp)`, and under the interval order that is a claim
                // about `tp` ALONE: distinct time-points are incomparable, so a
                // frontier of `{TimePoint(3), TimePoint(7)}` delivers a
                // notification at 5 while 3 is still live. Every delivered `tp` is
                // therefore settled, ISLANDS INCLUDED.
                //
                // The previous code took the highest delivered notification and
                // clamped it to the scalar frontier floor, then prefix-released.
                // Three faults compounded: `highest_tp` was per-activation, the
                // `next()` loop CONSUMED every delivered notification, and the
                // clamp collapsed to `None` whenever the floor sat at 0
                // (`0usize.checked_sub(1)` is `None`), so the consumed
                // notifications were destroyed and nothing was released -- with no
                // EOS branch behind it, permanently. Measured on the streamed
                // straggler fixture: 1 verdict line against 73 in dense mode.
                //
                // `release_range(tp, tp)` touches only the one settled point, never
                // a range, so a live intermediate tp is never swept -- which is the
                // hazard the clamp existed to prevent.
                while let Some((cap, _)) = notificator.next() {
                    if let TDataTime::TimePoint(tp) = cap.time().clone() {
                        let mut res = OutputStage::default();
                        state.release_range(tp, tp, &mut res);
                        // Every worker is notified at every time-point, since the
                        // time stream is broadcast, and releases it to evict its
                        // state; but contributions only ever reach a time-point's
                        // owner. Emit only the owned part, or every other worker
                        // would report its default beside the owner's value.
                        let mut send_result = res
                            .drain()
                            .filter_map(|(val, ranges)| {
                                if peers == 1 {
                                    return Some((val, ranges));
                                }
                                let owned = owned_ranges(ranges, segment_length, peers, index);
                                (!owned.is_empty()).then_some((val, owned))
                            })
                            .collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                        if !send_result.is_empty() {
                            output.session(&cap).give_container(&mut send_result);
                        }
                    }
                }
            },
        );
        (vec![var], output)
    }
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
