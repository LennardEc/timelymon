use crate::types::FrontierScalar;
#[cfg(test)]
use timely::progress::frontier::AntichainRef;
#[cfg(test)]
use crate::types::Intervals;
#[cfg(test)]
use crate::types::Intervals::{Interval, Literal};
use crate::building_blocks::state_cleaner_data_structures::relational_state_cleaner::RelationalStateCleaner;
use crate::dataflow_constructor::dataflow_constructor::{MonitorStream, TimeStream};
#[cfg(test)]
use crate::operators::operator_templates::past_operators_template::PastOperatorsTemplate;
use crate::operators::data_structures::satisfaction_sequence::anti_satisfaction_sequence::{
    init_anti_satisfaction_sequence_alpha, init_anti_satisfaction_sequence_beta,
    AntiSatisfactionSequenceAlpha, AntiSatisfactionSequenceBeta,
};
use crate::operators::data_structures::satisfaction_sequence::satisfaction_sequence::{
    init_satisfaction_sequence, SatisfactionSequence,
};
use crate::operators::data_structures::satisfaction_sequence::types::BetaFrontierInfo;
use crate::operators::data_structures::satisfaction_sequence::types::BetaFrontierInfo::{
    AllElapsed, ElapsedUpTo, NoneElapsed,
};
use crate::operators::data_structures::types::CleanUp;
use crate::operators::relational::cross_product::{cross_product_let_past_stream, cross_product_stream};
use crate::operators::relational::anti_join::{anti_join_let_past_stream, anti_join_stream, KeyedHalves, PairedHalves};
use crate::operators::relational::parked_alphas::ParkedAlphas;
use crate::operators::relational::relational_operators::JoinWithSide::{Lhs, Rhs};
use crate::parser::formula_syntax_tree::Constant;
use crate::types::TDataTime::{TimePoint, Top};
use crate::types::{OperatorOptions, TDataTime, TransmissionRange, Valuation};
use std::cmp::min;
use std::collections::hash_map::Entry;
use crate::building_blocks::fast_hash::FastMap as HashMap;
#[cfg(test)]
use crate::building_blocks::progress_data_structures::tp_notifier::StampNotifier;
#[cfg(test)]
use crate::core::high_water::{EmittedHighs, HighWater, StampLows, TimeInput};
use crate::core::projection::{KeySplit, OutOfRange, Projection};
#[cfg(test)]
use crate::core::tp_stash::TpStash;
use crate::core::run::{Run, RunSet};
#[cfg(test)]
use crate::progress::cycle::{published_floor, CycleInputs, CycleOperator};
#[cfg(test)]
use crate::progress::frontiers::{time_domain_ceiling, Frontiers, InputSet, Port};
#[cfg(test)]
use crate::progress::output::OutputStage;
use crate::progress::owed::OwedSet;
use crate::progress::settled::{SettledView, TopRule};
#[cfg(test)]
use crate::progress::time_message::TimeMessage;
use timely::dataflow::channels::pact::Pipeline;
use timely::dataflow::operators::Operator;
use timely::progress::Timestamp;

pub trait RelationalOperators<'scope, T: Timestamp> {
    fn join(
        self,
        rhs_stream: MonitorStream<'scope, T>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
        option: OperatorOptions,
    ) -> (Vec<String>, MonitorStream<'scope, T>);

    fn join_equal_attrs(
        self,
        rhs_stream: MonitorStream<'scope, T>,
        attrs: &Vec<String>,
        option: OperatorOptions,
    ) -> (Vec<String>, MonitorStream<'scope, T>);

    fn union(
        self,
        rhs_stream: MonitorStream<'scope, T>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
        option: OperatorOptions,
    ) -> (Vec<String>, MonitorStream<'scope, T>);

    fn union_equal_attrs(
        self,
        rhs_stream: MonitorStream<'scope, T>,
        attrs: &Vec<String>,
        option: OperatorOptions,
    ) -> (Vec<String>, MonitorStream<'scope, T>);

    fn anti_join(
        self,
        rhs_stream: MonitorStream<'scope, T>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
        option: OperatorOptions,
    ) -> (Vec<String>, MonitorStream<'scope, T>);

    #[cfg(test)]
    fn anti_join_legacy(
        self,
        rhs_stream: MonitorStream<'scope, T>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
        option: OperatorOptions,
    ) -> (Vec<String>, MonitorStream<'scope, T>);

    fn anti_join_equal_attrs(
        self,
        rhs_stream: MonitorStream<'scope, T>,
        attrs: &Vec<String>,
        option: OperatorOptions,
    ) -> (Vec<String>, MonitorStream<'scope, T>);

    #[cfg(test)]
    fn anti_join_equal_attrs_legacy(
        self,
        rhs_stream: MonitorStream<'scope, T>,
        attrs: &Vec<String>,
        option: OperatorOptions,
    ) -> (Vec<String>, MonitorStream<'scope, T>);

    /// LETPAST twin. Takes the time stream, which the off-cycle version has no
    /// use for: it is the only non-circular source of the domain bound that
    /// ends the owed-tail ratchet. See `time_domain_ceiling`.
    fn anti_join_let_past(
        self,
        rhs_stream: MonitorStream<'scope, T>,
        time_stream: TimeStream<'scope, T>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
        option: OperatorOptions,
    ) -> (Vec<String>, MonitorStream<'scope, T>);

    #[cfg(test)]
    fn anti_join_let_past_legacy(
        self,
        rhs_stream: MonitorStream<'scope, T>,
        time_stream: TimeStream<'scope, T>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
        option: OperatorOptions,
    ) -> (Vec<String>, MonitorStream<'scope, T>);

    /// LETPAST twin; see `anti_join_let_past`.
    fn anti_join_equal_attrs_let_past(
        self,
        rhs_stream: MonitorStream<'scope, T>,
        time_stream: TimeStream<'scope, T>,
        attrs: &Vec<String>,
        option: OperatorOptions,
    ) -> (Vec<String>, MonitorStream<'scope, T>);

    #[cfg(test)]
    fn anti_join_equal_attrs_let_past_legacy(
        self,
        rhs_stream: MonitorStream<'scope, T>,
        time_stream: TimeStream<'scope, T>,
        attrs: &Vec<String>,
        option: OperatorOptions,
    ) -> (Vec<String>, MonitorStream<'scope, T>);

    fn cross_product(
        self,
        rhs_stream: MonitorStream<'scope, T>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
    ) -> (Vec<String>, MonitorStream<'scope, T>);

    #[cfg(test)]
    fn cross_product_legacy(
        self,
        rhs_stream: MonitorStream<'scope, T>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
    ) -> (Vec<String>, MonitorStream<'scope, T>);

    /// LETPAST twin; see `anti_join_let_past`. A cross product parks nothing,
    /// so the domain bound is the whole of what it needs.
    fn cross_product_let_past(
        self,
        rhs_stream: MonitorStream<'scope, T>,
        time_stream: TimeStream<'scope, T>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
    ) -> (Vec<String>, MonitorStream<'scope, T>);

    #[cfg(test)]
    fn cross_product_let_past_legacy(
        self,
        rhs_stream: MonitorStream<'scope, T>,
        time_stream: TimeStream<'scope, T>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
    ) -> (Vec<String>, MonitorStream<'scope, T>);
}

/// The owed set of an off-cycle two-input relational operator (`anti_join`,
/// `anti_join_equal_attrs`, `cross_product`), written into `owed`: every
/// time-point it may still emit for, published as the last statement of an
/// activation.
///
/// A relational operator has no window, so this is the formal rule
/// `compl_set (AntiJoin a b) = compl_set a INTER compl_set b` read as live
/// sets: whatever either input still holds. Below the lowest open tail that is
/// the gaps between the settled stretches of `data`, the view of both inputs,
/// plus one open element at the tail. It is empty once both inputs have
/// drained (strictly: an input at `{Top}` is not drained).
///
/// WITHOUT AN OPEN TAIL (end of input, or at several workers while messages
/// are still in flight after it) the open element is not a live tail but the
/// `eos` fallback: the operator's highest delivered stamp (anti-joins) or
/// emitted time-point (cross product), plus one. Every island at or above it
/// is folded into it, and `eos` can lie BELOW the open element the capability
/// set already holds, since it only counts what has been delivered. At the
/// transition the set is the previous activation's gaps plus
/// `open(previous tail)`; `OwedSet::downgrade` clips `open(eos)` to the one
/// held element that covers its top, the open one, and the islands between
/// `eos` and that element, held until then under their own bounded elements,
/// lose their claim although an input still holds them. Example (t11_rand,
/// `A AND NOT B`, 4 workers): eos 293, rhs islands {293, 294, 297..299}, caps
/// {[293,294], open(296)} became {open(296)}. A later unpark or arrival at 293
/// then has no capability; the send under the owed set (`OutputStage`)
/// relabels it upward (its waiver bucket), and a consumer behind an exchange
/// can settle and clean 293 before the relabelled batch arrives:
/// `EXISTS x0. EXISTS x1. (A(x0,x1) AND NOT B(x0,x1))` printed a verdict twice.
///
/// So without a tail every maximal run of input islands at or above the open
/// element is claimed as an element of its own: the view's live
/// stretches, already merged; the runs below it already are the gaps (the
/// time point below the open element is settled, so no live stretch reaches
/// across it). Each run lies inside one element the set holds, because input
/// frontiers only shrink and the previous activation claimed every maximal run
/// of the then live set (or covered it with its open element), so the clip
/// keeps it whole. With a tail nothing changes: the islands above it are
/// inside `open(tail)`, which the held open element always hosts, because a
/// tail never returns once gone and the lowest tail only rises.
///
/// An anti-join also owes every time point at which it still holds a parked
/// alpha (`parked_at`, from `parked_time_points`; a cross product parks
/// nothing), however far both inputs have got: a parked alpha goes out when
/// the negated side moves, and one at a time point the set no longer covers
/// would be relabelled upward. Where an input is still live the complement
/// owes it already; the parked time points both inputs have settled are
/// claimed on top. An alpha is parked only at a time point its input had not
/// settled, which the set owed then, and the time point stays owed until the
/// alpha is released, so every parked time point lies under a capability the
/// operator holds (`held`, their bounds).
///
/// With a tail, nothing parked is declared settled: the set is the complement
/// of the settled time points no parked alpha holds, its elements the maximal
/// stretches of what is owed, the last one open, as a LETPAST loop's
/// (`letpast_owed`). Each lies inside one element the set already holds, as
/// there: the settled sets only grow, an alpha is parked only where the set
/// owed, and the previous activation claimed every maximal stretch of what
/// was owed then. So the set has as many elements as what is owed has
/// stretches, however long a parked stretch grows under a negated side that
/// stays live below it. Without a tail the elements are no longer the
/// maximal stretches (the live stretches above the open element are claimed
/// apart), so each parked stretch both inputs have settled is claimed cut
/// along the held capabilities, a piece inside one, so that the downgrade
/// keeps every piece whole: a stretch claimed as one element could span two
/// capabilities, a bounded one at 4 and the open one from 5 say, and be
/// clipped to one of them.
pub(crate) fn relational_owed(
    data: &SettledView,
    eos: usize,
    parked_at: &RunSet,
    held: impl IntoIterator<Item = (usize, usize)>,
    owed: &mut OwedSet,
) {
    if data.has_tail() && !parked_at.is_empty() {
        let mut declared = RunSet::new();
        declared.extend_sorted(data.cut(eos).settled_stretches());
        let settled = std::mem::take(&mut declared);
        settled.subtract_into(parked_at, &mut declared);
        owed.set_complement(declared.as_slice().iter().copied(), None, false);
        return;
    }
    let drained = data.drained();
    let end = owed.set_complement(data.cut(eos).settled_stretches(), None, drained);
    if drained {
        return;
    }
    if !parked_at.is_empty() {
        // the parked time points the complement gives up: those settled on both inputs
        let mut settled = RunSet::new();
        settled.extend_sorted(data.cut(eos).settled_stretches());
        let (mut live, mut given_up) = (RunSet::new(), RunSet::new());
        parked_at.subtract_into(&settled, &mut live);
        parked_at.subtract_into(&live, &mut given_up);
        if !given_up.is_empty() {
            let held: Vec<(usize, usize)> = held.into_iter().collect();
            for run in given_up.as_slice() {
                claim_under_held(*run, &held, owed);
            }
        }
    }
    if data.has_tail() {
        return;
    }
    for run in data.live_stretches().as_slice().iter().filter(|run| run.lo >= end) {
        owed.push_guaranteed(TDataTime::covering(run.lo, run.hi));
    }
}

/// Claims `run` in `owed` as pieces each inside one of the capabilities
/// `held` (their bounds), from its first time point on: each piece runs to the
/// end of the held capability that holds its first time point and reaches
/// furthest. A time point under none is not claimed; the operator's check
/// reports it (`check_parked_held`).
fn claim_under_held(run: Run, held: &[(usize, usize)], owed: &mut OwedSet) {
    let mut lo = run.lo;
    loop {
        let reach = held.iter().filter(|(a, b)| *a <= lo && lo <= *b).map(|(_, b)| *b).max();
        match reach {
            Some(b) => {
                let cut = b.min(run.hi);
                owed.push_guaranteed(TDataTime::covering(lo, cut));
                if cut == run.hi {
                    return;
                }
                lo = cut + 1;
            }
            None => match held.iter().map(|(a, _)| *a).filter(|a| *a > lo && *a <= run.hi).min() {
                Some(a) => lo = a,
                None => return,
            },
        }
    }
}

/// Test, debug and checks builds: every time point a relational operator
/// holds a parked alpha at (`parked`, its alpha halves) lies under a
/// capability it holds after its downgrade, so the alpha can still go out
/// under one that covers it. `who` names the operator in the message.
#[cfg(any(test, debug_assertions, feature = "checks"))]
pub(crate) fn check_parked_held<'a>(
    caps: &timely::dataflow::operators::CapabilitySet<TDataTime>,
    parked: impl IntoIterator<Item = &'a dyn AntiSatisfactionSequenceAlpha>,
    who: &str,
) {
    let mut held = RunSet::new();
    collect_parked(parked, usize::MAX, &mut held);
    let mut covered = RunSet::new();
    for (lo, hi) in caps.iter().filter_map(|c| c.time().bounds()) {
        covered.insert(Run::new(lo, hi));
    }
    assert!(
        held.is_subset_of(&covered),
        "{who} gave up time points it holds parked alphas at: parked {:?}, owed {:?}",
        held.as_slice(),
        caps.iter().map(|c| c.time().clone()).collect::<Vec<_>>()
    );
}

/// The end of an activation of a LETPAST relational operator (the two
/// anti-joins and the cross product on the loop): its owed set `owed` becomes
/// what it still owes, or empty once it is `finished`, and `caps` is
/// downgraded to it.
///
/// An emptied set stays empty: the operator then holds no capability to emit
/// under, so it owes nothing more, whatever `finished` reads later. The
/// anti-joins' end-of-input test can read false again after it emptied the
/// set: with nothing published, `CycleInputs::loop_busy` counts the
/// operator's own capability still coming back on the feedback input as
/// something else still to come.
///
/// It owes every time point that is not settled on both inputs (`data`, the
/// view of both inputs, cut at the operator's end of stream `eos`) and every
/// time point at which it still holds a parked alpha (`parked`, the alpha
/// halves of an anti-join; a cross product parks nothing). Never declare
/// settled what is still parked: a parked alpha is emitted when the negated
/// side moves, however far both inputs have got, and an emission at a time
/// point the set no longer covers is relabelled upward, to a time above its
/// own. The LETPAST aggregations follow the same rule in tail form: they
/// publish the lower of their safe floor and their lowest parked position.
/// Nothing above the time domain's `ceiling` is owed, since an operator emits
/// only at time points that exist.
///
/// The elements are the maximal stretches of what is owed, the last one open.
/// Each lies inside one element the set already holds, so the downgrade keeps
/// it whole: the inputs' settled sets only grow, an alpha is parked only at a
/// time point its input had not settled yet, and the previous activation
/// claimed every maximal stretch of what was owed then. Without a tail the
/// settled stretches end at `eos`, which can lie below time points the set
/// already gave up, so the open element can start below them and is clipped
/// to the one held element that covers its top; what is owed above its start
/// is then claimed apart (`letpast_owed_above`), as `relational_owed` does.
///
/// Holding a parked time point cannot hold the loop for ever. When the
/// negated side reads the feedback, every element the operator holds starts
/// at or above its lowest owed time point `s` and comes back to the negated
/// side raised by at least one guard (VeriMon's condition), so nothing of the
/// operator's own keeps the negated side live at `s`; once the negated side
/// settles `s`, the alpha parked there is released and the lowest owed time
/// point rises. When the negated side does not read the feedback, it settles
/// whatever the loop holds and at the latest drains, which releases every
/// parked alpha.
pub(crate) fn downgrade_letpast_relational<'a, P>(
    caps: &mut timely::dataflow::operators::CapabilitySet<TDataTime>,
    owed: &mut OwedSet,
    data: &SettledView,
    eos: usize,
    parked: P,
    ceiling: Option<usize>,
    finished: bool,
) where
    P: IntoIterator<Item = &'a dyn AntiSatisfactionSequenceAlpha> + Clone,
{
    if finished || caps.is_empty() {
        owed.clear();
    } else {
        let held: Vec<(usize, usize)> = caps.iter().filter_map(|c| c.time().bounds()).collect();
        letpast_owed_set(data, eos, parked.clone(), ceiling, &held, owed);
    }
    owed.downgrade(caps);
    #[cfg(any(test, debug_assertions, feature = "checks"))]
    check_parked_held(caps, parked, "a LETPAST relational operator");
}

/// The owed set of [`downgrade_letpast_relational`] against the capabilities
/// it holds (`held`, their bounds), written into `owed` before the downgrade.
fn letpast_owed_set<'a, P>(
    data: &SettledView,
    eos: usize,
    parked: P,
    ceiling: Option<usize>,
    held: &[(usize, usize)],
    owed: &mut OwedSet,
) where
    P: IntoIterator<Item = &'a dyn AntiSatisfactionSequenceAlpha> + Clone,
{
    let end = letpast_owed(data.cut(eos).settled_stretches(), parked.clone(), ceiling, owed);
    if !data.has_tail() {
        letpast_owed_above(data, end, parked, ceiling, held, owed);
    }
}

/// The complement of what is declared settled, up to the time domain's
/// `ceiling` (`OwedSet::set_complement`), written into `owed`. Returns where
/// its open element starts.
fn letpast_owed<'a>(
    settled: impl IntoIterator<Item = Run>,
    parked: impl IntoIterator<Item = &'a dyn AntiSatisfactionSequenceAlpha>,
    ceiling: Option<usize>,
    owed: &mut OwedSet,
) -> usize {
    let mut declared = RunSet::new();
    declared.extend_sorted(settled);
    // Only a parked time point inside a settled stretch changes anything.
    if let Some(top) = declared.end().checked_sub(1) {
        let mut held = RunSet::new();
        collect_parked(parked, top, &mut held);
        if !held.is_empty() {
            let settled = std::mem::take(&mut declared);
            settled.subtract_into(&held, &mut declared);
        }
    }
    owed.set_complement(declared.as_slice().iter().copied(), ceiling, false)
}

/// Without a tail, what is owed at or above `end`, where the open element of
/// `letpast_owed` starts, up to the time domain's `ceiling`: each live
/// stretch of `data` as an element of its own, and each parked stretch both
/// inputs have settled cut along the capabilities `held` (`claim_under_held`).
///
/// The open element is clipped to the one held element that covers its top,
/// so without these claims the downgrade gives up what lies below that
/// element. Example (the twin harness, `x AND NOT x` on a LETPAST operator
/// off a loop, four workers): the alpha input drained while the negated side
/// still held 5, where an alpha was parked; with `eos` at 4 the settled
/// stretches ended at 3, and `open(4)` on the held {5, open(7)} became
/// {open(7)}. Each claim lies inside one held element, by the argument of
/// `relational_owed`.
fn letpast_owed_above<'a>(
    data: &SettledView,
    end: usize,
    parked: impl IntoIterator<Item = &'a dyn AntiSatisfactionSequenceAlpha>,
    ceiling: Option<usize>,
    held: &[(usize, usize)],
    owed: &mut OwedSet,
) {
    let top = ceiling.unwrap_or(usize::MAX - 1);
    if end > top {
        return;
    }
    let live = data.live_stretches();
    for run in live.as_slice().iter().filter(|run| run.lo >= end && run.lo <= top) {
        owed.push_guaranteed(TDataTime::covering(run.lo, run.hi.min(top)));
    }
    let mut stretches = RunSet::new();
    collect_parked(parked, top, &mut stretches);
    let mut outside = RunSet::new();
    if end > 0 {
        outside.insert(Run::new(0, end - 1));
    }
    outside.insert(Run::new(top + 1, usize::MAX));
    let (mut inside, mut given_up) = (RunSet::new(), RunSet::new());
    stretches.subtract_into(&outside, &mut inside);
    inside.subtract_into(live, &mut given_up);
    for run in given_up.as_slice() {
        claim_under_held(*run, held, owed);
    }
}

/// `out` becomes the union of the parked stretches of `alphas` that start at
/// or below `top`, gathered and sorted once, not inserted one by one.
pub(super) fn collect_parked<'a>(
    alphas: impl IntoIterator<Item = &'a dyn AntiSatisfactionSequenceAlpha>,
    top: usize,
    out: &mut RunSet,
) {
    let mut stretches: Vec<Run> = alphas
        .into_iter()
        .flat_map(|alpha| alpha.parked_starting_in(0, top))
        .map(|stretch| {
            let (lo, hi) = stretch.flatten();
            Run::new(lo, hi)
        })
        .collect();
    stretches.sort_unstable_by_key(|run| run.lo);
    out.clear();
    out.extend_sorted(stretches);
}

impl<'scope> RelationalOperators<'scope, TDataTime> for MonitorStream<'scope, TDataTime> {
    fn join(
        self,
        rhs_stream: MonitorStream<'scope, TDataTime>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
        option: OperatorOptions,
    ) -> (Vec<String>, MonitorStream<'scope, TDataTime>) {
        // data structures
        let (new_attrs, lhs_key_indices, rhs_key_indices) =
            common_bound_variables(lhs_attrs.clone(), rhs_attrs.clone());
        // Each side's tuples split into the shared key and the other columns.
        let lhs_split = Projection::new(lhs_key_indices.clone(), lhs_attrs.len(), OutOfRange::Skip);
        let rhs_split = Projection::new(rhs_key_indices, rhs_attrs.len(), OutOfRange::Skip);
        // shared-key -> non-key -> SatisfactionSequence
        let mut lhs_stash: HashMap<Valuation, HashMap<Valuation, Box<dyn SatisfactionSequence>>> =
            HashMap::with_capacity_and_hasher(8, Default::default());
        let mut rhs_stash: HashMap<Valuation, HashMap<Valuation, Box<dyn SatisfactionSequence>>> =
            HashMap::with_capacity_and_hasher(8, Default::default());

        let output_stream = self.binary_frontier(rhs_stream, Pipeline, Pipeline, "Join", |_, _| {
            let mut lhs_state_cleaner = RelationalStateCleaner::init(
                option.get_relational_clean_up(),
                option.get_clean_up_step(),
            );
            let mut rhs_state_cleaner = RelationalStateCleaner::init(
                option.get_relational_clean_up(),
                option.get_clean_up_step(),
            );
            // The lhs and rhs frontiers, read once per activation.
            let mut data = SettledView::new();

            move |(lhs_input, lhs_frontier), (rhs_input, rhs_frontier), output| {
                lhs_input.for_each_time(|time, data| {
                    for (lhs_key, ranges) in data.flat_map(|d| d.drain(..)) {
                        let (key, non_key) = lhs_split.split(&lhs_key);
                        let tmp_res = insert_into_nested_stash(
                            key.clone(),
                            non_key.clone(),
                            ranges,
                            &mut lhs_stash,
                            &mut lhs_state_cleaner,
                        );
                        if tmp_res.is_empty() {
                            continue;
                        }
                        let mut join_res = join_with_stash(
                            key,
                            non_key,
                            tmp_res,
                            &lhs_key_indices,
                            Lhs,
                            &mut rhs_stash,
                        );
                        if !join_res.is_empty() {
                            output.session(&time).give_container(&mut join_res);
                        }
                    }
                    lhs_state_cleaner.register_time(time.time().clone());
                });
                data.reread([lhs_frontier.frontier(), rhs_frontier.frontier()]);

                if let Some(tp) = lhs_state_cleaner.highest_tp_to_clean_up(data.prefix(TopRule::Block)) {
                    lhs_stash.retain(|_, inner_map| {
                        inner_map.retain(|_, inner| {
                            CleanUp::Keep == inner.clean_up_to(tp, &mut lhs_state_cleaner)
                        });
                        !inner_map.is_empty()
                    });
                    lhs_state_cleaner.dynamic_adapting();
                }

                rhs_input.for_each_time(|time, data| {
                    for (rhs_key, ranges) in data.flat_map(|d| d.drain(..)) {
                        let (key, non_key) = rhs_split.split(&rhs_key);
                        let tmp_res = insert_into_nested_stash(
                            key.clone(),
                            non_key.clone(),
                            ranges,
                            &mut rhs_stash,
                            &mut rhs_state_cleaner,
                        );
                        if tmp_res.is_empty() {
                            continue;
                        }
                        let mut join_res = join_with_stash(
                            key,
                            non_key,
                            tmp_res,
                            &lhs_key_indices,
                            Rhs,
                            &mut lhs_stash,
                        );
                        if !join_res.is_empty() {
                            output.session(&time).give_container(&mut join_res);
                        }
                    }
                    rhs_state_cleaner.register_time(time.time().clone());
                });

                if let Some(tp) = rhs_state_cleaner.highest_tp_to_clean_up(data.prefix(TopRule::Block)) {
                    rhs_stash.retain(|_, inner_map| {
                        inner_map.retain(|_, inner| {
                            CleanUp::Keep == inner.clean_up_to(tp, &mut rhs_state_cleaner)
                        });
                        !inner_map.is_empty()
                    });
                    rhs_state_cleaner.dynamic_adapting();
                }
            }
        });
        (new_attrs, output_stream)
    }

    fn join_equal_attrs(
        self,
        rhs_stream: MonitorStream<'scope, TDataTime>,
        attrs: &Vec<String>,
        option: OperatorOptions,
    ) -> (Vec<String>, MonitorStream<'scope, TDataTime>) {
        let mut lhs_stash: HashMap<Valuation, Box<dyn SatisfactionSequence>> =
            HashMap::with_capacity_and_hasher(8, Default::default());
        let mut rhs_stash: HashMap<Valuation, Box<dyn SatisfactionSequence>> =
            HashMap::with_capacity_and_hasher(8, Default::default());

        let output_stream = self.binary_frontier(
            rhs_stream,
            Pipeline,
            Pipeline,
            "Equal Attributes Join",
            |_, _| {
                let mut lhs_state_cleaner = RelationalStateCleaner::init(
                    option.get_relational_clean_up(),
                    option.get_clean_up_step(),
                );
                let mut rhs_state_cleaner = RelationalStateCleaner::init(
                    option.get_relational_clean_up(),
                    option.get_clean_up_step(),
                );
                // The lhs and rhs frontiers, read once per activation.
                let mut data = SettledView::new();
                move |(lhs_input, lhs_frontier), (rhs_input, rhs_frontier), output| {
                    lhs_input.for_each_time(|time, data| {
                        for (key, sats) in data.flat_map(|d| d.drain(..)) {
                            //println!("\n\nLHS key {key:?}");
                            let tmp_res = insert_into_shallow_stash(key.clone(), sats, &mut lhs_stash, &mut lhs_state_cleaner);
                            let mut join_res =
                                join_with_stash_equal_key(key, tmp_res, &mut rhs_stash);
                            if !join_res.is_empty() {
                                output.session(&time).give_container(&mut join_res);
                            }
                        }
                        lhs_state_cleaner.register_time(time.time().clone());
                    });
                    data.reread([lhs_frontier.frontier(), rhs_frontier.frontier()]);

                    if let Some(tp) = lhs_state_cleaner.highest_tp_to_clean_up(data.prefix(TopRule::Block)) {
                        lhs_stash.retain(|_, inner| {
                            CleanUp::Keep == inner.clean_up_to(tp, &mut lhs_state_cleaner)
                        });
                        lhs_state_cleaner.dynamic_adapting();
                    }

                    rhs_input.for_each_time(|time, data| {
                        for (key, sats) in data.flat_map(|d| d.drain(..)) {
                            //println!("\n\nRHS key {key:?}");
                            let tmp_res = insert_into_shallow_stash(key.clone(), sats, &mut rhs_stash, &mut rhs_state_cleaner);
                            let mut join_res =
                                join_with_stash_equal_key(key, tmp_res, &mut lhs_stash);
                            if !join_res.is_empty() {
                                output.session(&time).give_container(&mut join_res);
                            }
                        }
                        rhs_state_cleaner.register_time(time.time().clone());
                    });

                    if let Some(tp) = rhs_state_cleaner.highest_tp_to_clean_up(data.prefix(TopRule::Block)) {
                        rhs_stash.retain(|_, inner| {
                            CleanUp::Keep == inner.clean_up_to(tp, &mut rhs_state_cleaner)
                        });
                        rhs_state_cleaner.dynamic_adapting();
                    }
                }
            },
        );

        (attrs.clone(), output_stream)
    }

    fn union(
        self,
        rhs_stream: MonitorStream<'scope, TDataTime>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
        option: OperatorOptions,
    ) -> (Vec<String>, MonitorStream<'scope, TDataTime>) {
        let rhs_key_indices = common_bound_variables(lhs_attrs.clone(), rhs_attrs.clone()).2;
        // The right operand's tuples in the left operand's column order.
        let to_lhs_order = Projection::new(rhs_key_indices, rhs_attrs.len(), OutOfRange::Panic);
        let mut stash: HashMap<Valuation, Box<dyn SatisfactionSequence>> =
            HashMap::with_capacity_and_hasher(8, Default::default());

        let output_stream =
            self.binary_frontier(rhs_stream, Pipeline, Pipeline, "Union", |_, _| {
                let mut state_cleaner = RelationalStateCleaner::init(
                    option.get_relational_clean_up(),
                    option.get_clean_up_step(),
                );
                // The lhs and rhs frontiers, read once per activation.
                let mut data = SettledView::new();
                move |(lhs_input, lhs_frontier), (rhs_input, rhs_frontier), output| {
                    lhs_input.for_each_time(|time, data| {
                        for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                            let res = insert_into_shallow_stash(
                                tuple.clone(),
                                sats,
                                &mut stash,
                                &mut state_cleaner,
                            );
                            if !res.is_empty() {
                                output.session(&time).give((tuple, res))
                            }
                        }
                        state_cleaner.register_time(time.time().clone());
                    });

                    rhs_input.for_each_time(|time, data| {
                        for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                            let ordered_tuple = to_lhs_order.gather(&tuple);
                            let res = insert_into_shallow_stash(
                                ordered_tuple.clone(),
                                sats,
                                &mut stash,
                                &mut state_cleaner,
                            );
                            if !res.is_empty() {
                                output.session(&time).give((ordered_tuple, res))
                            }
                        }
                        state_cleaner.register_time(time.time().clone());
                    });

                    data.reread([lhs_frontier.frontier(), rhs_frontier.frontier()]);
                    if let Some(tp) = state_cleaner.highest_tp_to_clean_up(data.prefix(TopRule::Block)) {
                        stash.retain(|_, inner| {
                            CleanUp::Keep == inner.clean_up_to(tp, &mut state_cleaner)
                        });
                        state_cleaner.dynamic_adapting();
                    }
                }
            });

        (lhs_attrs.clone(), output_stream)
    }

    fn union_equal_attrs(
        self,
        rhs_stream: MonitorStream<'scope, TDataTime>,
        attrs: &Vec<String>,
        option: OperatorOptions,
    ) -> (Vec<String>, MonitorStream<'scope, TDataTime>) {
        let mut stash: HashMap<Valuation, Box<dyn SatisfactionSequence>> =
            HashMap::with_capacity_and_hasher(8, Default::default());

        let output_stream = self.binary_frontier(
            rhs_stream,
            Pipeline,
            Pipeline,
            "Equal Attributes Union",
            |_, _| {
                let mut state_cleaner = RelationalStateCleaner::init(
                    option.get_relational_clean_up(),
                    option.get_clean_up_step(),
                );
                // The lhs and rhs frontiers, read once per activation.
                let mut data = SettledView::new();
                move |(lhs_input, lhs_frontier), (rhs_input, rhs_frontier), output| {
                    lhs_input.for_each_time(|time, data| {
                        for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                            let res = insert_into_shallow_stash(
                                tuple.clone(),
                                sats,
                                &mut stash,
                                &mut state_cleaner,
                            );
                            if !res.is_empty() {
                                output.session(&time).give((tuple, res))
                            }
                        }
                        state_cleaner.register_time(time.time().clone());
                    });

                    rhs_input.for_each_time(|time, data| {
                        for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                            let res = insert_into_shallow_stash(
                                tuple.clone(),
                                sats,
                                &mut stash,
                                &mut state_cleaner,
                            );
                            if !res.is_empty() {
                                output.session(&time).give((tuple, res))
                            }
                        }
                        state_cleaner.register_time(time.time().clone());
                    });

                    data.reread([lhs_frontier.frontier(), rhs_frontier.frontier()]);
                    if let Some(tp) = state_cleaner.highest_tp_to_clean_up(data.prefix(TopRule::Block)) {
                        stash.retain(|_, inner| {
                            CleanUp::Keep == inner.clean_up_to(tp, &mut state_cleaner)
                        });
                        state_cleaner.dynamic_adapting();
                    }
                }
            },
        );

        (attrs.clone(), output_stream)
    }

    fn anti_join(
        self,
        rhs_stream: MonitorStream<'scope, TDataTime>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
        option: OperatorOptions,
    ) -> (Vec<String>, MonitorStream<'scope, TDataTime>) {
        let (_, lhs_key_indices, rhs_key_indices) =
            common_bound_variables(lhs_attrs.clone(), rhs_attrs.clone());
        // An alpha's key in the beta map (see `KeyedHalves`).
        let splitter = KeySplit::new(
            Projection::new(lhs_key_indices, lhs_attrs.len(), OutOfRange::Skip),
            rhs_key_indices,
        );
        (lhs_attrs.clone(), anti_join_stream(self, rhs_stream, KeyedHalves::new(splitter), option))
    }

    /// The closure `anti_join` replaced, kept as its twin (`operators::twin`).
    #[cfg(test)]
    fn anti_join_legacy(
        self,
        rhs_stream: MonitorStream<'scope, TDataTime>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
        option: OperatorOptions,
    ) -> (Vec<String>, MonitorStream<'scope, TDataTime>) {
        let (_, lhs_key_indices, rhs_key_indices) =
            common_bound_variables(lhs_attrs.clone(), rhs_attrs.clone());
        // An alpha's key in the beta stash, which keeps the right operand's
        // tuples in their own column order: the alpha's key columns, scattered
        // to their positions there. A gather would read them in the inverse
        // order, which differs under a cycle of three or more shared
        // variables, as in `A(x0,x1,x2) AND NOT B(x1,x2,x0)`, and the negation
        // would miss.
        let splitter = KeySplit::new(
            Projection::new(lhs_key_indices, lhs_attrs.len(), OutOfRange::Skip),
            rhs_key_indices,
        );

        let mut alpha_stash: HashMap<Valuation, Box<dyn AntiSatisfactionSequenceAlpha>> =
            HashMap::default();
        let mut beta_stash: HashMap<Valuation, Box<dyn AntiSatisfactionSequenceBeta>> =
            HashMap::default();

        let set_release = option.get_settled_set_release();

        let output_stream = self.binary_frontier(
            rhs_stream,
            Pipeline,
            Pipeline,
            "Anti Join",
            move |capability, _| {
                let mut lhs_state_cleaner = RelationalStateCleaner::init(
                    option.get_relational_clean_up(),
                    option.get_clean_up_step(),
                );
                let mut rhs_state_cleaner = RelationalStateCleaner::init(
                    option.get_relational_clean_up(),
                    option.get_clean_up_step(),
                );
                // Stamps whose lowest time point feeds `rel_max_tp` once no
                // input frontier is at or below them, delivered as timely's
                // notificator delivered them but without a capability per
                // request (see StampNotifier). The anti-join emits only through
                // its owed set `caps`, and a pending request lies inside an input
                // frontier element, which the operator's By(0) summary already
                // carries to the output. Each held capability was a progress
                // pointstamp, and every activation re-sorted all of them.
                let mut notifier = StampNotifier::default();
                // The lhs and rhs frontiers, read once per activation, and
                // what the operator still owes (`relational_owed`), with the
                // time points it holds parked alphas at where the inputs
                // have settled (`parked_time_points`).
                let mut data = SettledView::new();
                let mut owed = OwedSet::default();
                let mut parked_at = RunSet::new();
                // The rhs frontier alone, read once per activation when the
                // alphas are released against its settled set, and that set
                // in the `Intervals` spelling the alpha halves read.
                let mut beta_view = SettledView::new();
                let mut beta_settled: Vec<Intervals> = Vec::new();
                // The keys with parked alphas by their parked intervals, so an
                // advance of the beta side visits only the keys it releases
                // (`ParkedAlphas`).
                let mut parked = ParkedAlphas::new(set_release);

                let mut caps = timely::dataflow::operators::CapabilitySet::from_elem(capability);
                // Sends each tuple's verdicts as they are computed, unstaged:
                // staging would merge a tuple's adjacent ranges into one.
                let mut stage = OutputStage::default();
                let mut rel_max_tp: HighWater<StampLows> = HighWater::default();

                move |(lhs_input, lhs_frontier), (rhs_input, rhs_frontier), output| {
                    // The settled set is the COMPLEMENT of the frontier, so it
                    // carries the gaps that `scalar()` throws away.
                    if set_release {
                        beta_view.reread([rhs_frontier.frontier()]);
                        beta_view.intervals_into(&mut beta_settled);
                    }
                    let settled_set = beta_settled.as_slice();
                    let tmp_beta_frontier = if set_release {
                        BetaFrontierInfo::Elapsed(settled_set)
                    } else {
                        beta_frontier_to_info(rhs_frontier.frontier().scalar())
                    };
                    lhs_input.for_each_time(|time, data| {
                        for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                            // todo if beta for this alpha is disqualifying the alpha (does insert_into_alpha_stash stores alphas below frontier??)
                            let tmp_res = insert_into_alpha_stash(
                                tuple.clone(),
                                sats,
                                &mut alpha_stash,
                                &mut lhs_state_cleaner,
                                Some(&mut parked),
                                tmp_beta_frontier,
                            );
                            if tmp_res.is_empty() {
                                continue;
                            }

                            let beta_key = splitter.split(&tuple);
                            if let Some(anti_sats_beta) = beta_stash.get_mut(&beta_key) {
                                let join_res = anti_sats_beta.anti_join(tmp_res);
                                if !join_res.is_empty() {
                                    stage.send_now(&caps, [(tuple, join_res)], |emit_cap, part| {
                                        output.session(emit_cap).give_container(part)
                                    });
                                }
                            } else {
                                stage.send_now(&caps, [(tuple, tmp_res)], |emit_cap, part| {
                                    output.session(emit_cap).give_container(part)
                                });
                            }
                        }

                        notifier.notify_at(time.time());
                        lhs_state_cleaner.register_time(time.time().clone());
                    });

                    rhs_input.for_each_time(|time, data| {
                        // todo filer alphas on new beta arrival
                        for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                            let _ = insert_into_beta_stash(
                                tuple,
                                sats,
                                &mut beta_stash,
                                &mut rhs_state_cleaner,
                            );
                        }

                        notifier.notify_at(time.time());
                        rhs_state_cleaner.register_time(time.time().clone());
                    });
                    data.reread([lhs_frontier.frontier(), rhs_frontier.frontier()]);

                    let beta_advanced = parked.advance(settled_set, rhs_frontier.frontier().scalar());
                    if beta_advanced {
                        // Only the keys with an alpha parked inside a region
                        // the change newly settles have anything to release.
                        // The index takes those, plus the keys parked lower in
                        // the same unsettled stretch (see `released_ranges`);
                        // a live island in a stretch of its own is never taken.
                        parked.release(
                            settled_set,
                            &mut alpha_stash,
                            |alpha_key, _, tmp_res| {
                                let beta_key = splitter.split(&alpha_key);
                                let join_res =
                                    if let Some(anti_sats_beta) = beta_stash.get_mut(&beta_key) {
                                        anti_sats_beta.anti_join(tmp_res)
                                    } else {
                                        tmp_res
                                    };

                                if join_res.is_empty() {
                                    return;
                                }
                                stage.send_now(&caps, [(alpha_key, join_res)], |emit_cap, part| {
                                    output.session(emit_cap).give_container(part)
                                });
                            },
                        );
                    }

                    let lhs_opt = lhs_state_cleaner.highest_tp_to_clean_up(data.prefix(TopRule::Block));
                    let rhs_opt = rhs_state_cleaner.highest_tp_to_clean_up(data.prefix(TopRule::Block));
                    // Each side at its own cut: a trigger that fires has reset its statistics.
                    if let Some(tp) = lhs_opt {
                        alpha_stash.retain(|_, inner| CleanUp::Keep == inner.clean_up_to(tp, &mut lhs_state_cleaner));
                        lhs_state_cleaner.dynamic_adapting();
                    }
                    if let Some(tp) = rhs_opt {
                        beta_stash.retain(|_, inner| CleanUp::Keep == inner.clean_up_to(tp, &mut rhs_state_cleaner));
                        rhs_state_cleaner.dynamic_adapting();
                    }

                    notifier.for_each(&data, |lo| {
                        rel_max_tp.observe(lo);
                    });

                    if data.at_top() {
                        for (alpha_key, anti_sats_alpha) in alpha_stash.iter_mut() {
                            let tmp_res = anti_sats_alpha.unpark_stashed_alphas(parked.release_info(settled_set));
                            if tmp_res.is_empty() {
                                continue;
                            }

                            let beta_key = splitter.split(&alpha_key);
                            let join_res =
                                if let Some(anti_sats_beta) = beta_stash.get_mut(&beta_key) {
                                    anti_sats_beta.anti_join(tmp_res)
                                } else {
                                    tmp_res
                                };

                            if join_res.is_empty() {
                                continue;
                            }
                            stage.send_now(&caps, [(alpha_key.clone(), join_res)], |emit_cap, part| {
                                output.session(emit_cap).give_container(part)
                            });
                        }
                    }

                    // Published as the LAST statement, so every emission above
                    // minted from the pre-downgrade set. With both inputs
                    // drained the owed set is empty and the capability set
                    // empties itself -- which is what replaces the `cap = None`
                    // latch.
                    parked.parked_time_points(&alpha_stash, &mut parked_at);
                    let held = caps.iter().filter_map(|c| c.time().bounds());
                    relational_owed(&data, rel_max_tp.eos(), &parked_at, held, &mut owed);
                    owed.downgrade(&mut caps);
                    #[cfg(any(test, debug_assertions, feature = "checks"))]
                    check_parked_held(&caps, alpha_stash.values().map(|alpha| &**alpha), "an anti-join");
                }
            },
        );

        (lhs_attrs.clone(), output_stream)
    }

    fn anti_join_equal_attrs(
        self,
        rhs_stream: MonitorStream<'scope, TDataTime>,
        attrs: &Vec<String>,
        option: OperatorOptions,
    ) -> (Vec<String>, MonitorStream<'scope, TDataTime>) {
        // The variant the battery formulas route to, since
        // `A(x0,x1) AND NOT phi(x0,x1)` has matching attributes.
        (attrs.clone(), anti_join_stream(self, rhs_stream, PairedHalves::new(), option))
    }

    /// The closure `anti_join_equal_attrs` replaced, kept as its twin
    /// (`operators::twin`).
    #[cfg(test)]
    fn anti_join_equal_attrs_legacy(
        self,
        rhs_stream: MonitorStream<'scope, TDataTime>,
        attrs: &Vec<String>,
        option: OperatorOptions,
    ) -> (Vec<String>, MonitorStream<'scope, TDataTime>) {
        let mut stash: HashMap<
            Valuation,
            (
                Box<dyn AntiSatisfactionSequenceAlpha>,
                Box<dyn AntiSatisfactionSequenceBeta>,
            ),
        > = HashMap::default();
        // Pilot: release against the settled SET instead of the prefix. Sound only
        // where the negated side's payload is covered by its stamp, which holds for
        // a base predicate (the source emits `Single(tp)` under `TimePoint(tp)`, and
        // `distribute` preserves both). `prev_settled` replaces `new_frontier`'s
        // scalar monotonicity check: the set is not totally ordered, so "did it
        // advance" becomes "did it change".
        let set_release = option.get_settled_set_release();

        let output_stream = self.binary_frontier(
            rhs_stream,
            Pipeline,
            Pipeline,
            "Anti Join",
            move |capability, _| {
                // See `anti_join`: no capability per request.
                let mut notificator = StampNotifier::default();
                // The lhs and rhs frontiers, read once per activation, and
                // what the operator still owes; see `anti_join`.
                let mut data = SettledView::new();
                let mut owed = OwedSet::default();
                let mut parked_at = RunSet::new();
                // The rhs frontier alone and its settled set; see `anti_join`.
                let mut beta_view = SettledView::new();
                let mut beta_settled: Vec<Intervals> = Vec::new();
                let mut lhs_state_cleaner = RelationalStateCleaner::init(
                    option.get_relational_clean_up(),
                    option.get_clean_up_step(),
                );
                let mut rhs_state_cleaner = RelationalStateCleaner::init(
                    option.get_relational_clean_up(),
                    option.get_clean_up_step(),
                );
                // See `anti_join`.
                let mut parked = ParkedAlphas::new(set_release);
                // Gapped publication; see `anti_join` for the argument. This
                // is the variant the battery formulas route to, since
                // `A(x0,x1) AND NOT phi(x0,x1)` has matching attributes.
                let mut caps =
                    timely::dataflow::operators::CapabilitySet::from_elem(capability);
                // See `anti_join`.
                let mut stage = OutputStage::default();
                let mut rel_max_tp: HighWater<StampLows> = HighWater::default();

                move |(lhs_input, lhs_frontier), (rhs_input, rhs_frontier), output| {
                    // The settled set is the COMPLEMENT of the frontier, so it
                    // carries the gaps that `scalar()` throws away.
                    if set_release {
                        beta_view.reread([rhs_frontier.frontier()]);
                        beta_view.intervals_into(&mut beta_settled);
                    }
                    let settled_set = beta_settled.as_slice();
                    let tmp_beta_frontier = if set_release {
                        BetaFrontierInfo::Elapsed(settled_set)
                    } else {
                        beta_frontier_to_info(rhs_frontier.frontier().scalar())
                    };
                    lhs_input.for_each_time(|time, data| {
                        for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                            let new_key = !stash.contains_key(&tuple);
                            let (alpha, beta) = stash.entry(tuple.clone()).or_insert_with(|| {
                                (
                                    init_anti_satisfaction_sequence_alpha(),
                                    init_anti_satisfaction_sequence_beta(),
                                )
                            });
                            let (old_min, old_max, old_n) = alpha.min_max_len();
                            let span = span_of(&sats);
                            let tmp_res = alpha.insert_alpha(sats, tmp_beta_frontier);
                            let (new_min, new_max, new_n) = alpha.min_max_len();
                            if new_key {
                                lhs_state_cleaner.insert_range(new_min, new_max, new_n);
                                } else {
                                    lhs_state_cleaner.update_range(old_min, old_max, new_min, new_max, old_n, new_n);
                                }
                            if let Some((lo, hi)) = span {
                                parked.file_inserted(&tuple, &**alpha, lo, hi, tmp_beta_frontier);
                            }
                            if tmp_res.is_empty() {
                                continue;
                            }

                            let join_res = beta.anti_join(tmp_res);
                            if !join_res.is_empty() {
                                stage.send_now(&caps, [(tuple, join_res)], |emit_cap, part| {
                                    output.session(emit_cap).give_container(part)
                                });
                            }
                        }

                        lhs_state_cleaner.register_time(time.time().clone());
                        notificator.notify_at(time.time());
                    });

                    rhs_input.for_each_time(|time, data| {
                        for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                            let new_key = !stash.contains_key(&tuple);
                            let (_, beta) = stash.entry(tuple.clone()).or_insert_with(|| {
                                (
                                    init_anti_satisfaction_sequence_alpha(),
                                    init_anti_satisfaction_sequence_beta(),
                                )
                            });
                            let (old_min, old_max, old_n) = beta.min_max_len();
                            let _ = beta.insert_beta(sats);
                            let (new_min, new_max, new_n) = beta.min_max_len();
                            if new_key {
                                rhs_state_cleaner.insert_range(new_min, new_max, new_n);
                                } else {
                                    rhs_state_cleaner.update_range(old_min, old_max, new_min, new_max, old_n, new_n);
                                }
                        }

                        rhs_state_cleaner.register_time(time.time().clone());
                        notificator.notify_at(time.time());
                    });
                    data.reread([lhs_frontier.frontier(), rhs_frontier.frontier()]);

                    let beta_advanced = parked.advance(settled_set, rhs_frontier.frontier().scalar());
                    if beta_advanced {
                        // Only the keys with an alpha parked inside a region
                        // the change newly settles have anything to release.
                        // The index takes those, plus the keys parked lower in
                        // the same unsettled stretch (see `released_ranges`);
                        // a live island in a stretch of its own is never taken.
                        parked.release(
                            settled_set,
                            &mut stash,
                            |alpha_key, (_, beta), tmp_res| {
                                let join_res = beta.anti_join(tmp_res);
                                if !join_res.is_empty() {
                                    stage.send_now(&caps, [(alpha_key, join_res)], |emit_cap, part| {
                                        output.session(emit_cap).give_container(part)
                                    });
                                }
                            },
                        );
                    }

                    // GC. Cut-off = min(open frontiers) - 1 (highest_tp_to_clean_up):
                    // alpha satisfactions at or below it are dedup-only state that can
                    // never be queried again (no payload below the frontiers can arrive),
                    // betas there can never overlap a future anti-join query (fresh and
                    // unparked alphas are strictly above it), and parked alphas are
                    // protected by the stash-aware clean_up_to. Runs after the unpark
                    // block, so the stash holds only positions above the rhs frontier.
                    let lhs_opt = lhs_state_cleaner.highest_tp_to_clean_up(data.prefix(TopRule::Block));
                    let rhs_opt = rhs_state_cleaner.highest_tp_to_clean_up(data.prefix(TopRule::Block));
                    // Each side at its own cut: a trigger that fires has reset its statistics.
                    // An entry goes once both sides are cleaned out in one pass.
                    if lhs_opt.is_some() || rhs_opt.is_some() {
                        stash.retain(|_, (alpha, beta)| {
                            let alpha_out = lhs_opt.is_some_and(|tp| alpha.clean_up_to(tp, &mut lhs_state_cleaner) == CleanUp::CleanUp);
                            let beta_out = rhs_opt.is_some_and(|tp| beta.clean_up_to(tp, &mut rhs_state_cleaner) == CleanUp::CleanUp);
                            !(alpha_out && beta_out)
                        });
                        if lhs_opt.is_some() {
                            lhs_state_cleaner.dynamic_adapting();
                        }
                        if rhs_opt.is_some() {
                            rhs_state_cleaner.dynamic_adapting();
                        }
                    }

                    notificator.for_each(&data, |lo| {
                        rel_max_tp.observe(lo);
                    });

                    if data.at_top() {
                        for (alpha_key, (alpha, beta)) in stash.iter_mut() {
                            let tmp_res = alpha.unpark_stashed_alphas(parked.release_info(settled_set));
                            if tmp_res.is_empty() {
                                continue;
                            }

                            let join_res = beta.anti_join(tmp_res);
                            if !join_res.is_empty() {
                                stage.send_now(&caps, [(alpha_key.clone(), join_res)], |emit_cap, part| {
                                    output.session(emit_cap).give_container(part)
                                });
                            }
                        }

                    }

                    // Owed = complement of the settled INTERSECTION, less
                    // the parked alphas (see `relational_owed`); last
                    // statement, so every emission above minted from the
                    // pre-downgrade set.
                    parked.parked_time_points(&stash, &mut parked_at);
                    let held = caps.iter().filter_map(|c| c.time().bounds());
                    relational_owed(&data, rel_max_tp.eos(), &parked_at, held, &mut owed);
                    owed.downgrade(&mut caps);
                    #[cfg(any(test, debug_assertions, feature = "checks"))]
                    check_parked_held(&caps, stash.values().map(|(alpha, _)| &**alpha), "an anti-join");
                }
            },
        );

        (attrs.clone(), output_stream)
    }

    fn cross_product(
        self,
        rhs_stream: MonitorStream<'scope, TDataTime>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
    ) -> (Vec<String>, MonitorStream<'scope, TDataTime>) {
        let mut new_attrs = lhs_attrs.clone();
        new_attrs.append(&mut rhs_attrs.clone());
        (new_attrs, cross_product_stream(self, rhs_stream))
    }

    /// The closure `cross_product` replaced, kept as its twin
    /// (`operators::twin`).
    #[cfg(test)]
    fn cross_product_legacy(
        self,
        rhs_stream: MonitorStream<'scope, TDataTime>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
    ) -> (Vec<String>, MonitorStream<'scope, TDataTime>) {
        let mut new_attrs = lhs_attrs.clone();
        new_attrs.append(&mut rhs_attrs.clone());

        let mut lhs_stash: TpStash<Valuation> = TpStash::new(0);
        let mut rhs_stash: TpStash<Valuation> = TpStash::new(0);

        let mut results = OutputStage::with_capacity(8);

        let output_stream = self.binary_frontier(
            rhs_stream,
            Pipeline,
            Pipeline,
            "Cartesian Product",
            |capability, _| {
                // The owed-islands capability set, tail-only form: the set IS the
                // declaration of what this operator still owes. It starts as the
                // root capability (open at `Timestamp::minimum()`) and is
                // downgraded, as the LAST statement of every activation, to the
                // open tail at the inputs' settled floor -- or emptied once no
                // input has a floor left, which closes the output frontier. That
                // replaces the single held capability, the message-capability
                // retainer, AND the post-EOS fallback emission: "results
                // derivable but no capability" is unrepresentable, not guarded.
                let mut caps =
                    timely::dataflow::operators::CapabilitySet::from_elem(capability);
                let mut cleaned_up_to = 0usize;
                let mut cp_max_tp: HighWater<EmittedHighs> = HighWater::default();
                // The lhs and rhs frontiers, read once per activation, and
                // what the operator still owes (`relational_owed`).
                let mut data = SettledView::new();
                let mut owed = OwedSet::default();
                move |(lhs_input, _lhs_frontier), (rhs_input, _rhs_frontier), output| {
                    lhs_input.for_each_time(|_time, data| {
                        for (lhs_key, ranges) in data.flat_map(|d| d.drain(..)) {
                            for tp in ranges.iter().flat_map(TransmissionRange::points) {
                                if lhs_stash.insert(tp, lhs_key.clone()) {
                                    if let Some(rhs_vals) = rhs_stash.get(tp) {
                                        for rhs in rhs_vals {
                                            let mut x = lhs_key.clone();
                                            x.append(&mut rhs.clone());
                                            results.push_point_unmerged(x, tp);
                                        }
                                    }
                                }
                            }
                        }

                    });

                    rhs_input.for_each_time(|_time, data| {
                        for (rhs_key, ranges) in data.flat_map(|d| d.drain(..)) {
                            for tp in ranges.iter().flat_map(TransmissionRange::points) {
                                if rhs_stash.insert(tp, rhs_key.clone()) {
                                    if let Some(lhs_vals) = lhs_stash.get(tp) {
                                        for lhs in lhs_vals {
                                            let mut x = lhs.clone();
                                            x.append(&mut rhs_key.clone());
                                            results.push_point_unmerged(x, tp);
                                        }
                                    }
                                }
                            }
                        }
                    });
                    data.reread([_lhs_frontier.frontier(), _rhs_frontier.frontier()]);

                    // The time points joined in this activation, sorted and
                    // merged per valuation, go out under the owed set.
                    if !results.is_empty() {
                        results.coalesce_all();
                        cp_max_tp.observe(results.highest().unwrap());
                        // PARTITIONED, not a single cover. Once the owed set
                        // below has gaps, a batch spanning its lowest and
                        // highest time point can straddle one, and a single
                        // cover would then clamp it under the tail --
                        // relabelling the batch and detaching its time from
                        // its contents, the defect that broke `prev`.
                        if caps.is_empty() {
                            debug_assert!(false, "cross_product: emission from an empty owed set");
                        }
                        results.flush_partitioned(&caps, |emit_cap, part| output.session(emit_cap).give_container(part));
                    }

                    // GC: an entry at time-point tp is only read, or dedup-written,
                    // by messages whose payload contains tp, and a message's timely
                    // time is the minimum tp of its payload. Once both input
                    // frontiers have passed `bound`, no message can carry any
                    // tp < bound, so entries strictly below it are dead. Entries at
                    // exactly the frontier stay: data at that time can still arrive.
                    let frontier_bound = cross_stash_bound(_lhs_frontier.frontier(), _rhs_frontier.frontier());
                    if let Some(bound) = frontier_bound {
                        if bound > cleaned_up_to {
                            lhs_stash.retain_from(bound);
                            rhs_stash.retain_from(bound);
                            cleaned_up_to = bound;
                        }
                    }

                    // Last statement on purpose: every emission above minted
                    // from the pre-downgrade set.
                    // Owed = complement of the settled INTERSECTION of both
                    // inputs, the same rule as the anti-joins
                    // (`compl_set (Join a b) = compl_set a INTER compl_set b`;
                    // a cross product is a join on no shared variables, and
                    // parks nothing); see `relational_owed`.
                    relational_owed(&data, cp_max_tp.eos(), &RunSet::new(), std::iter::empty(), &mut owed);
                    owed.downgrade(&mut caps);
                }
            },
        );

        (new_attrs, output_stream)
    }
    fn cross_product_let_past(
        self,
        rhs_stream: MonitorStream<'scope, TDataTime>,
        time_stream: TimeStream<'scope, TDataTime>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
    ) -> (Vec<String>, MonitorStream<'scope, TDataTime>) {
        let mut new_attrs = lhs_attrs.clone();
        new_attrs.append(&mut rhs_attrs.clone());
        (new_attrs, cross_product_let_past_stream(self, rhs_stream, time_stream))
    }

    /// The closure `cross_product_let_past` replaced, kept as its twin
    /// (`operators::twin`).
    #[cfg(test)]
    fn cross_product_let_past_legacy(
        self,
        rhs_stream: MonitorStream<'scope, TDataTime>,
        time_stream: TimeStream<'scope, TDataTime>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
    ) -> (Vec<String>, MonitorStream<'scope, TDataTime>) {
        let mut new_attrs = lhs_attrs.clone();
        new_attrs.append(&mut rhs_attrs.clone());

        let mut lhs_stash: TpStash<Valuation> = TpStash::new(0);
        let mut rhs_stash: TpStash<Valuation> = TpStash::new(0);

        let mut results = OutputStage::with_capacity(8);

        let output_stream = self.past_ternary_frontier(
            rhs_stream,
            time_stream,
            Pipeline,
            Pipeline,
            Pipeline,
            "Cartesian Product",
            [crate::types::TpOffset::By(0); 3],
            |capability, _| {
                // The owed-islands capability set, tail-only form: the set IS the
                // declaration of what this operator still owes. It starts as the
                // root capability (open at `Timestamp::minimum()`) and is
                // downgraded, as the LAST statement of every activation, to the
                // open tail at the inputs' settled floor -- or emptied once no
                // input has a floor left, which closes the output frontier. That
                // replaces the single held capability, the message-capability
                // retainer, AND the post-EOS fallback emission: "results
                // derivable but no capability" is unrepresentable, not guarded.
                let mut caps =
                    timely::dataflow::operators::CapabilitySet::from_elem(capability);
                let mut cleaned_up_to = 0usize;
                let mut cp_max_tp: HighWater<EmittedHighs> = HighWater::default();
                // Highest time-point DELIVERED on the time input.
                let mut named: HighWater<TimeInput> = HighWater::default();
                // The lhs and rhs frontiers, read once per activation, and
                // what the operator still owes (`downgrade_letpast_relational`).
                let mut data = SettledView::new();
                let mut owed = OwedSet::default();
                move |(time_input, time_frontier),
                      (lhs_input, _lhs_frontier),
                      (rhs_input, _rhs_frontier),
                      output| {
                    // The domain bound. Drained every activation so the time
                    // frontier keeps advancing; the timestamps are irrelevant
                    // here, only WHICH time-points exist.
                    time_input.for_each_time(|time, data| {
                        if let Some(m) = TimeMessage::read(time.time(), data.flat_map(|d| d.drain(..))) {
                            named.name_range(m.lo, m.hi);
                        }
                    });
                    lhs_input.for_each_time(|_time, data| {
                        for (lhs_key, ranges) in data.flat_map(|d| d.drain(..)) {
                            for tp in ranges.iter().flat_map(TransmissionRange::points) {
                                if lhs_stash.insert(tp, lhs_key.clone()) {
                                    if let Some(rhs_vals) = rhs_stash.get(tp) {
                                        for rhs in rhs_vals {
                                            let mut x = lhs_key.clone();
                                            x.append(&mut rhs.clone());
                                            results.push_point_unmerged(x, tp);
                                        }
                                    }
                                }
                            }
                        }

                    });

                    rhs_input.for_each_time(|_time, data| {
                        for (rhs_key, ranges) in data.flat_map(|d| d.drain(..)) {
                            for tp in ranges.iter().flat_map(TransmissionRange::points) {
                                if rhs_stash.insert(tp, rhs_key.clone()) {
                                    if let Some(lhs_vals) = lhs_stash.get(tp) {
                                        for lhs in lhs_vals {
                                            let mut x = lhs.clone();
                                            x.append(&mut rhs_key.clone());
                                            results.push_point_unmerged(x, tp);
                                        }
                                    }
                                }
                            }
                        }
                    });

                    // The time points joined in this activation, sorted and
                    // merged per valuation, go out under the owed set.
                    if !results.is_empty() {
                        results.coalesce_all();
                        cp_max_tp.observe(results.highest().unwrap());
                        // PARTITIONED, not a single cover. Once the owed set
                        // below has gaps, a batch spanning its lowest and
                        // highest time point can straddle one, and a single
                        // cover would then clamp it under the tail --
                        // relabelling the batch and detaching its time from
                        // its contents, the defect that broke `prev`.
                        if caps.is_empty() {
                            debug_assert!(false, "cross_product: emission from an empty owed set");
                        }
                        results.flush_partitioned(&caps, |emit_cap, part| output.session(emit_cap).give_container(part));
                    }

                    // GC: an entry at time-point tp is only read, or dedup-written,
                    // by messages whose payload contains tp, and a message's timely
                    // time is the minimum tp of its payload. Once both input
                    // frontiers have passed `bound`, no message can carry any
                    // tp < bound, so entries strictly below it are dead. Entries at
                    // exactly the frontier stay: data at that time can still arrive.
                    let frontier_bound = cross_stash_bound(_lhs_frontier.frontier(), _rhs_frontier.frontier());
                    if let Some(bound) = frontier_bound {
                        if bound > cleaned_up_to {
                            lhs_stash.retain_from(bound);
                            rhs_stash.retain_from(bound);
                            cleaned_up_to = bound;
                        }
                    }

                    // Last statement on purpose: every emission above minted
                    // from the pre-downgrade set.
                    // Owed = complement of the settled INTERSECTION of both
                    // inputs, the same rule as the anti-joins
                    // (`compl_set (Join a b) = compl_set a INTER compl_set b`;
                    // a cross product is a join on no shared variables).
                    data.reread([_lhs_frontier.frontier(), _rhs_frontier.frontier()]);
                    let drained = data.drained();
                    // Inside a LETPAST cycle a feedback input never drains --
                    // its floor includes this operator's own published
                    // capability reflected back and raised by the guards on
                    // the loop -- so `drained` alone leaves the tail chasing
                    // itself for ever. The time input is the non-circular
                    // authority that ends it.
                    let ceiling =
                        time_domain_ceiling(time_frontier.frontier(), || named.highest());
                    downgrade_letpast_relational(
                        &mut caps,
                        &mut owed,
                        &data,
                        cp_max_tp.eos(),
                        std::iter::empty::<&dyn AntiSatisfactionSequenceAlpha>(),
                        ceiling,
                        drained,
                    );
                }
            },
        );

        (new_attrs, output_stream)
    }
    fn anti_join_let_past(
        self,
        rhs_stream: MonitorStream<'scope, TDataTime>,
        time_stream: TimeStream<'scope, TDataTime>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
        option: OperatorOptions,
    ) -> (Vec<String>, MonitorStream<'scope, TDataTime>) {
        let (_, lhs_key_indices, rhs_key_indices) =
            common_bound_variables(lhs_attrs.clone(), rhs_attrs.clone());
        // An alpha's key in the beta map (see `KeyedHalves`).
        let splitter = KeySplit::new(
            Projection::new(lhs_key_indices, lhs_attrs.len(), OutOfRange::Skip),
            rhs_key_indices,
        );
        let stash = KeyedHalves::new(splitter);
        (lhs_attrs.clone(), anti_join_let_past_stream(self, rhs_stream, time_stream, stash, option))
    }

    /// The closure `anti_join_let_past` replaced, kept as its twin
    /// (`operators::twin`).
    #[cfg(test)]
    fn anti_join_let_past_legacy(
        self,
        rhs_stream: MonitorStream<'scope, TDataTime>,
        time_stream: TimeStream<'scope, TDataTime>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
        option: OperatorOptions,
    ) -> (Vec<String>, MonitorStream<'scope, TDataTime>) {
        let (_, lhs_key_indices, rhs_key_indices) =
            common_bound_variables(lhs_attrs.clone(), rhs_attrs.clone());
        // See `anti_join`.
        let splitter = KeySplit::new(
            Projection::new(lhs_key_indices, lhs_attrs.len(), OutOfRange::Skip),
            rhs_key_indices,
        );

        let mut alpha_stash: HashMap<Valuation, Box<dyn AntiSatisfactionSequenceAlpha>> =
            HashMap::default();
        let mut beta_stash: HashMap<Valuation, Box<dyn AntiSatisfactionSequenceBeta>> =
            HashMap::default();

        let mut beta_frontier = NoneElapsed;
        let set_release = option.get_settled_set_release();
        let mut prev_settled: Vec<Intervals> = Vec::new();

        let output_stream = self.past_ternary_frontier(
            rhs_stream,
            time_stream,
            Pipeline,
            Pipeline,
            Pipeline,
            "Anti Join",
            [crate::types::TpOffset::By(0); 3],
            move |capability, _| {
                let mut lhs_state_cleaner = RelationalStateCleaner::init(
                    option.get_relational_clean_up(),
                    option.get_clean_up_step(),
                );
                let mut rhs_state_cleaner = RelationalStateCleaner::init(
                    option.get_relational_clean_up(),
                    option.get_clean_up_step(),
                );
                let mut notifier = StampNotifier::default();
                // The lhs and rhs frontiers, read once per activation, and
                // what the operator still owes (`downgrade_letpast_relational`).
                let mut data = SettledView::new();
                let mut owed = OwedSet::default();
                // The rhs frontier alone and its settled set; see `anti_join`.
                let mut beta_view = SettledView::new();
                let mut beta_settled: Vec<Intervals> = Vec::new();
                // The deadlock-safe operands and those the plan puts on the cycle.
                let mut cycle = CycleInputs::new(CycleOperator::Pointwise, InputSet::DATA, option.cycle_ports());

                let mut caps = timely::dataflow::operators::CapabilitySet::from_elem(capability);
                // See `anti_join`.
                let mut stage = OutputStage::default();
                let mut rel_max_tp: HighWater<StampLows> = HighWater::default();
                // Highest time-point DELIVERED on the time input.
                let mut named: HighWater<TimeInput> = HighWater::default();

                move |(time_input, time_frontier),
                      (lhs_input, lhs_frontier),
                      (rhs_input, rhs_frontier),
                      output| {
                    // What this operator has published, which comes back on
                    // a feedback input (`CycleInputs::loop_busy`).
                    let published = published_floor(&caps);
                    // The domain bound. Drained every activation so the time
                    // frontier keeps advancing; the timestamps are irrelevant
                    // here, only WHICH time-points exist.
                    time_input.for_each_time(|time, data| {
                        if let Some(m) = TimeMessage::read(time.time(), data.flat_map(|d| d.drain(..))) {
                            named.name_range(m.lo, m.hi);
                        }
                    });
                    // The settled set is the COMPLEMENT of the frontier, so it
                    // carries the gaps that `scalar()` throws away.
                    if set_release {
                        beta_view.reread([rhs_frontier.frontier()]);
                        beta_view.intervals_into(&mut beta_settled);
                    }
                    let settled_set = beta_settled.as_slice();
                    let tmp_beta_frontier = if set_release {
                        BetaFrontierInfo::Elapsed(settled_set)
                    } else {
                        beta_frontier_to_info(rhs_frontier.frontier().scalar())
                    };
                    lhs_input.for_each_time(|time, data| {
                        for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                            // todo if beta for this alpha is disqualifying the alpha (does insert_into_alpha_stash stores alphas below frontier??)
                            let tmp_res = insert_into_alpha_stash(
                                tuple.clone(),
                                sats,
                                &mut alpha_stash,
                                &mut lhs_state_cleaner,
                                None,
                                tmp_beta_frontier,
                            );
                            if tmp_res.is_empty() {
                                continue;
                            }

                            let beta_key = splitter.split(&tuple);
                            if let Some(anti_sats_beta) = beta_stash.get_mut(&beta_key) {
                                let join_res = anti_sats_beta.anti_join(tmp_res);
                                if !join_res.is_empty() {
                                    stage.send_now(&caps, [(tuple, join_res)], |emit_cap, part| {
                                        output.session(emit_cap).give_container(part)
                                    });
                                }
                            } else {
                                stage.send_now(&caps, [(tuple, tmp_res)], |emit_cap, part| {
                                    output.session(emit_cap).give_container(part)
                                });
                            }
                        }

                        notifier.notify_at(time.time());
                        lhs_state_cleaner.register_time(time.time().clone());
                    });

                    rhs_input.for_each_time(|time, data| {
                        // todo filer alphas on new beta arrival
                        for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                            let _ = insert_into_beta_stash(
                                tuple,
                                sats,
                                &mut beta_stash,
                                &mut rhs_state_cleaner,
                            );
                        }

                        notifier.notify_at(time.time());
                        rhs_state_cleaner.register_time(time.time().clone());
                    });
                    data.reread([lhs_frontier.frontier(), rhs_frontier.frontier()]);

                    let beta_advanced = if set_release {
                        let changed = settled_set != prev_settled.as_slice();
                        if changed {
                            prev_settled = settled_set.to_vec();
                        }
                        changed
                    } else {
                        new_frontier(&mut beta_frontier, rhs_frontier.frontier().scalar())
                    };
                    if beta_advanced {
                        for (alpha_key, anti_sats_alpha) in alpha_stash.iter_mut() {
                            let tmp_res = anti_sats_alpha.unpark_stashed_alphas(if set_release {
                                BetaFrontierInfo::Elapsed(settled_set)
                            } else {
                                beta_frontier
                            });
                            if tmp_res.is_empty() {
                                continue;
                            }
                            let beta_key = splitter.split(&alpha_key);
                            let join_res =
                                if let Some(anti_sats_beta) = beta_stash.get_mut(&beta_key) {
                                    anti_sats_beta.anti_join(tmp_res)
                                } else {
                                    tmp_res
                                };

                            if join_res.is_empty() {
                                continue;
                            }
                            stage.send_now(&caps, [(alpha_key.clone(), join_res)], |emit_cap, part| {
                                output.session(emit_cap).give_container(part)
                            });
                        }
                    }

                    let lhs_opt = lhs_state_cleaner.highest_tp_to_clean_up(data.prefix(TopRule::Block));
                    let rhs_opt = rhs_state_cleaner.highest_tp_to_clean_up(data.prefix(TopRule::Block));
                    // Each side at its own cut: a trigger that fires has reset its statistics.
                    if let Some(tp) = lhs_opt {
                        alpha_stash.retain(|_, inner| CleanUp::Keep == inner.clean_up_to(tp, &mut lhs_state_cleaner));
                        lhs_state_cleaner.dynamic_adapting();
                    }
                    if let Some(tp) = rhs_opt {
                        beta_stash.retain(|_, inner| CleanUp::Keep == inner.clean_up_to(tp, &mut rhs_state_cleaner));
                        rhs_state_cleaner.dynamic_adapting();
                    }

                    notifier.for_each(&data, |lo| {
                        rel_max_tp.observe(lo);
                    });

                    if data.at_top() {
                        for (alpha_key, anti_sats_alpha) in alpha_stash.iter_mut() {
                            let tmp_res = anti_sats_alpha.unpark_stashed_alphas(if set_release {
                                BetaFrontierInfo::Elapsed(settled_set)
                            } else {
                                beta_frontier
                            });
                            if tmp_res.is_empty() {
                                continue;
                            }

                            let beta_key = splitter.split(&alpha_key);
                            let join_res =
                                if let Some(anti_sats_beta) = beta_stash.get_mut(&beta_key) {
                                    anti_sats_beta.anti_join(tmp_res)
                                } else {
                                    tmp_res
                                };

                            if join_res.is_empty() {
                                continue;
                            }
                            stage.send_now(&caps, [(alpha_key.clone(), join_res)], |emit_cap, part| {
                                output.session(emit_cap).give_container(part)
                            });
                        }
                    }

                    // Published as the LAST statement, so every emission above
                    // minted from the pre-downgrade set. With both inputs
                    // drained, `drained` holds and `downgrade_letpast_relational`
                    // empties the set -- which is what replaces the
                    // `cap = None` latch.
                    //
                    // LETPAST twin. The settled stretches are still those of
                    // `data`, BOTH inputs: a position is settled for an
                    // anti-join only when settled on both, so dropping the
                    // feedback input from the view enlarges the settled set
                    // and over-claims (measured: one verdict lost against the
                    // oracle).
                    //
                    // What is added is an honest end-of-input signal. An
                    // off-cycle operand is non-circular: once it drains no
                    // further alpha can arrive and no further verdict is
                    // possible, whatever the loop edge still claims. The loop
                    // edge cannot serve, because its floor includes this
                    // operator's own published capability reflected back
                    // through `connect_loop` and raised by the guards on the
                    // loop: publish `open(c)`, receive `open(c+1)`. That
                    // ratchet needs no message -- 2.9M SETTLED lines on a
                    // 24-tp trace while every verdict stayed complete and
                    // correct.
                    let ports = [lhs_frontier.frontier(), rhs_frontier.frontier()];
                    cycle.reread(Frontiers { time: time_frontier.frontier(), data: &ports }, published);
                    // What lies on a feedback input below the own capability
                    // coming back is still to come there, bounded or open: a
                    // round, a live stretch, another operator's capability or
                    // claim (`CycleInputs::loop_busy`). Parked alphas are what
                    // no frontier describes, so they gate teardown too. Only
                    // the ALPHA side can be concluded from: draining the
                    // negated side says nothing about termination when the
                    // loop feeds alpha, because more alphas keep arriving and
                    // each may still emit (measured: reverse delivery lost 30
                    // verdicts that way). So require the emitting side to be
                    // off-cycle and drained. That, with nothing parked, is
                    // what makes emptying the owed set sound; the feedback
                    // test only keeps the set while the loop still runs.
                    //
                    // Quiescence is the FAST path, not the only one. It does
                    // not fire when the loop feeds alpha, and with both
                    // operands on the cycle the safe set is empty so it
                    // cannot fire at all. Those two shapes are closed instead by the
                    // domain bound below, which needs no input to be drained.
                    let quiescent = !cycle.reads_feedback(Port::Alpha)
                        && !cycle.safe_inputs().is_empty()
                        && cycle.safe().floor().is_none()
                        && !cycle.loop_busy()
                        && alpha_stash
                            .values()
                            .filter_map(|a| a.lowest_stashed_tp())
                            .min()
                            .is_none();
                    let drained = data.drained();
                    // The domain bound closes the two shapes quiescence
                    // cannot reach: the loop feeding the ALPHA side, and both
                    // operands on the cycle (where the safe set is empty and
                    // quiescence can never fire at all).
                    let ceiling =
                        time_domain_ceiling(time_frontier.frontier(), || named.highest());
                    downgrade_letpast_relational(
                        &mut caps,
                        &mut owed,
                        &data,
                        rel_max_tp.eos(),
                        alpha_stash.values().map(|a| &**a),
                        ceiling,
                        drained || quiescent,
                    );
                }
            },
        );

        (lhs_attrs.clone(), output_stream)
    }


    fn anti_join_equal_attrs_let_past(
        self,
        rhs_stream: MonitorStream<'scope, TDataTime>,
        time_stream: TimeStream<'scope, TDataTime>,
        attrs: &Vec<String>,
        option: OperatorOptions,
    ) -> (Vec<String>, MonitorStream<'scope, TDataTime>) {
        (attrs.clone(), anti_join_let_past_stream(self, rhs_stream, time_stream, PairedHalves::new(), option))
    }

    /// The closure `anti_join_equal_attrs_let_past` replaced, kept as its
    /// twin (`operators::twin`).
    #[cfg(test)]
    fn anti_join_equal_attrs_let_past_legacy(
        self,
        rhs_stream: MonitorStream<'scope, TDataTime>,
        time_stream: TimeStream<'scope, TDataTime>,
        attrs: &Vec<String>,
        option: OperatorOptions,
    ) -> (Vec<String>, MonitorStream<'scope, TDataTime>) {
        let mut stash: HashMap<
            Valuation,
            (
                Box<dyn AntiSatisfactionSequenceAlpha>,
                Box<dyn AntiSatisfactionSequenceBeta>,
            ),
        > = HashMap::default();
        let mut beta_frontier = NoneElapsed;
        // Pilot: release against the settled SET instead of the prefix. Sound only
        // where the negated side's payload is covered by its stamp, which holds for
        // a base predicate (the source emits `Single(tp)` under `TimePoint(tp)`, and
        // `distribute` preserves both). `prev_settled` replaces `new_frontier`'s
        // scalar monotonicity check: the set is not totally ordered, so "did it
        // advance" becomes "did it change".
        let set_release = option.get_settled_set_release();
        let mut prev_settled: Vec<Intervals> = Vec::new();

        let output_stream = self.past_ternary_frontier(
            rhs_stream,
            time_stream,
            Pipeline,
            Pipeline,
            Pipeline,
            "Anti Join",
            [crate::types::TpOffset::By(0); 3],
            move |capability, _| {
                let mut notificator = StampNotifier::default();
                let mut lhs_state_cleaner = RelationalStateCleaner::init(
                    option.get_relational_clean_up(),
                    option.get_clean_up_step(),
                );
                let mut rhs_state_cleaner = RelationalStateCleaner::init(
                    option.get_relational_clean_up(),
                    option.get_clean_up_step(),
                );
                // Gapped publication; see `anti_join` for the argument. This
                // is the variant the battery formulas route to, since
                // `A(x0,x1) AND NOT phi(x0,x1)` has matching attributes.
                let mut caps =
                    timely::dataflow::operators::CapabilitySet::from_elem(capability);
                // See `anti_join`.
                let mut stage = OutputStage::default();
                let mut rel_max_tp: HighWater<StampLows> = HighWater::default();
                // Highest time-point DELIVERED on the time input.
                let mut named: HighWater<TimeInput> = HighWater::default();
                // The lhs and rhs frontiers, read once per activation, and
                // what the operator still owes (`downgrade_letpast_relational`).
                let mut data = SettledView::new();
                let mut owed = OwedSet::default();
                // The rhs frontier alone and its settled set; see `anti_join`.
                let mut beta_view = SettledView::new();
                let mut beta_settled: Vec<Intervals> = Vec::new();
                // The deadlock-safe operands and those the plan puts on the cycle.
                let mut cycle = CycleInputs::new(CycleOperator::Pointwise, InputSet::DATA, option.cycle_ports());

                move |(time_input, time_frontier),
                      (lhs_input, lhs_frontier),
                      (rhs_input, rhs_frontier),
                      output| {
                    // What this operator has published, which comes back on
                    // a feedback input (`CycleInputs::loop_busy`).
                    let published = published_floor(&caps);
                    // The domain bound. Drained every activation so the time
                    // frontier keeps advancing; the timestamps are irrelevant
                    // here, only WHICH time-points exist.
                    time_input.for_each_time(|time, data| {
                        if let Some(m) = TimeMessage::read(time.time(), data.flat_map(|d| d.drain(..))) {
                            named.name_range(m.lo, m.hi);
                        }
                    });
                    // The settled set is the COMPLEMENT of the frontier, so it
                    // carries the gaps that `scalar()` throws away.
                    if set_release {
                        beta_view.reread([rhs_frontier.frontier()]);
                        beta_view.intervals_into(&mut beta_settled);
                    }
                    let settled_set = beta_settled.as_slice();
                    let tmp_beta_frontier = if set_release {
                        BetaFrontierInfo::Elapsed(settled_set)
                    } else {
                        beta_frontier_to_info(rhs_frontier.frontier().scalar())
                    };
                    lhs_input.for_each_time(|time, data| {
                        for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                            let new_key = !stash.contains_key(&tuple);
                            let (alpha, beta) = stash.entry(tuple.clone()).or_insert_with(|| {
                                (
                                    init_anti_satisfaction_sequence_alpha(),
                                    init_anti_satisfaction_sequence_beta(),
                                )
                            });
                            let (old_min, old_max, old_n) = alpha.min_max_len();
                            let tmp_res = alpha.insert_alpha(sats, tmp_beta_frontier);
                            let (new_min, new_max, new_n) = alpha.min_max_len();
                            if new_key {
                                lhs_state_cleaner.insert_range(new_min, new_max, new_n);
                                } else {
                                    lhs_state_cleaner.update_range(old_min, old_max, new_min, new_max, old_n, new_n);
                                }
                            if tmp_res.is_empty() {
                                continue;
                            }

                            let join_res = beta.anti_join(tmp_res);
                            if !join_res.is_empty() {
                                stage.send_now(&caps, [(tuple, join_res)], |emit_cap, part| {
                                    output.session(emit_cap).give_container(part)
                                });
                            }
                        }

                        lhs_state_cleaner.register_time(time.time().clone());
                        notificator.notify_at(time.time());
                    });

                    rhs_input.for_each_time(|time, data| {
                        for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                            let new_key = !stash.contains_key(&tuple);
                            let (_, beta) = stash.entry(tuple.clone()).or_insert_with(|| {
                                (
                                    init_anti_satisfaction_sequence_alpha(),
                                    init_anti_satisfaction_sequence_beta(),
                                )
                            });
                            let (old_min, old_max, old_n) = beta.min_max_len();
                            let _ = beta.insert_beta(sats);
                            let (new_min, new_max, new_n) = beta.min_max_len();
                            if new_key {
                                rhs_state_cleaner.insert_range(new_min, new_max, new_n);
                                } else {
                                    rhs_state_cleaner.update_range(old_min, old_max, new_min, new_max, old_n, new_n);
                                }
                        }

                        rhs_state_cleaner.register_time(time.time().clone());
                        notificator.notify_at(time.time());
                    });
                    data.reread([lhs_frontier.frontier(), rhs_frontier.frontier()]);

                    let beta_advanced = if set_release {
                        let changed = settled_set != prev_settled.as_slice();
                        if changed {
                            prev_settled = settled_set.to_vec();
                        }
                        changed
                    } else {
                        new_frontier(&mut beta_frontier, rhs_frontier.frontier().scalar())
                    };
                    if beta_advanced {
                        for (alpha_key, (alpha, beta)) in stash.iter_mut() {
                            let tmp_res = alpha.unpark_stashed_alphas(if set_release {
                                BetaFrontierInfo::Elapsed(settled_set)
                            } else {
                                beta_frontier
                            });
                            if tmp_res.is_empty() {
                                continue;
                            }

                            let join_res = beta.anti_join(tmp_res);
                            if !join_res.is_empty() {
                                stage.send_now(&caps, [(alpha_key.clone(), join_res)], |emit_cap, part| {
                                    output.session(emit_cap).give_container(part)
                                });
                            }
                        }
                    }

                    // GC. Cut-off = min(open frontiers) - 1 (highest_tp_to_clean_up):
                    // alpha satisfactions at or below it are dedup-only state that can
                    // never be queried again (no payload below the frontiers can arrive),
                    // betas there can never overlap a future anti-join query (fresh and
                    // unparked alphas are strictly above it), and parked alphas are
                    // protected by the stash-aware clean_up_to. Runs after the unpark
                    // block, so the stash holds only positions above the rhs frontier.
                    let lhs_opt = lhs_state_cleaner.highest_tp_to_clean_up(data.prefix(TopRule::Block));
                    let rhs_opt = rhs_state_cleaner.highest_tp_to_clean_up(data.prefix(TopRule::Block));
                    // Each side at its own cut: a trigger that fires has reset its statistics.
                    // An entry goes once both sides are cleaned out in one pass.
                    if lhs_opt.is_some() || rhs_opt.is_some() {
                        stash.retain(|_, (alpha, beta)| {
                            let alpha_out = lhs_opt.is_some_and(|tp| alpha.clean_up_to(tp, &mut lhs_state_cleaner) == CleanUp::CleanUp);
                            let beta_out = rhs_opt.is_some_and(|tp| beta.clean_up_to(tp, &mut rhs_state_cleaner) == CleanUp::CleanUp);
                            !(alpha_out && beta_out)
                        });
                        if lhs_opt.is_some() {
                            lhs_state_cleaner.dynamic_adapting();
                        }
                        if rhs_opt.is_some() {
                            rhs_state_cleaner.dynamic_adapting();
                        }
                    }

                    notificator.for_each(&data, |lo| {
                        rel_max_tp.observe(lo);
                    });

                    if data.at_top() {
                        for (alpha_key, (alpha, beta)) in stash.iter_mut() {
                            let tmp_res = alpha.unpark_stashed_alphas(if set_release {
                                BetaFrontierInfo::Elapsed(settled_set)
                            } else {
                                beta_frontier
                            });
                            if tmp_res.is_empty() {
                                continue;
                            }

                            let join_res = beta.anti_join(tmp_res);
                            if !join_res.is_empty() {
                                stage.send_now(&caps, [(alpha_key.clone(), join_res)], |emit_cap, part| {
                                    output.session(emit_cap).give_container(part)
                                });
                            }
                        }

                    }

                    // Owed = complement of the settled INTERSECTION; last
                    // statement, so every emission above minted from the
                    // pre-downgrade set.
                    //
                    // LETPAST twin. The settled stretches are still those of
                    // `data`, BOTH inputs: a position is settled for an
                    // anti-join only when settled on both, so dropping the
                    // feedback input from the view enlarges the settled set
                    // and over-claims (measured: one verdict lost against the
                    // oracle).
                    //
                    // What is added is an honest end-of-input signal. An
                    // off-cycle operand is non-circular: once it drains no
                    // further alpha can arrive and no further verdict is
                    // possible, whatever the loop edge still claims. The loop
                    // edge cannot serve, because its floor includes this
                    // operator's own published capability reflected back
                    // through `connect_loop` and raised by the guards on the
                    // loop: publish `open(c)`, receive `open(c+1)`. That
                    // ratchet needs no message -- 2.9M SETTLED lines on a
                    // 24-tp trace while every verdict stayed complete and
                    // correct.
                    let ports = [lhs_frontier.frontier(), rhs_frontier.frontier()];
                    cycle.reread(Frontiers { time: time_frontier.frontier(), data: &ports }, published);
                    // What lies on a feedback input below the own capability
                    // coming back is still to come there, bounded or open: a
                    // round, a live stretch, another operator's capability or
                    // claim (`CycleInputs::loop_busy`). Parked alphas are what
                    // no frontier describes, so they gate teardown too. Only
                    // the ALPHA side can be concluded from: draining the
                    // negated side says nothing about termination when the
                    // loop feeds alpha, because more alphas keep arriving and
                    // each may still emit (measured: reverse delivery lost 30
                    // verdicts that way). So require the emitting side to be
                    // off-cycle and drained. That, with nothing parked, is
                    // what makes emptying the owed set sound; the feedback
                    // test only keeps the set while the loop still runs.
                    //
                    // Quiescence is the FAST path, not the only one. It does
                    // not fire when the loop feeds alpha, and with both
                    // operands on the cycle the safe set is empty so it
                    // cannot fire at all. Those two shapes are closed instead by the
                    // domain bound below, which needs no input to be drained.
                    let quiescent = !cycle.reads_feedback(Port::Alpha)
                        && !cycle.safe_inputs().is_empty()
                        && cycle.safe().floor().is_none()
                        && !cycle.loop_busy()
                        && stash
                            .values()
                            .filter_map(|(a, _)| a.lowest_stashed_tp())
                            .min()
                            .is_none();
                    let drained = data.drained();
                    // The domain bound closes the two shapes quiescence
                    // cannot reach: the loop feeding the ALPHA side, and both
                    // operands on the cycle (where the safe set is empty and
                    // quiescence can never fire at all).
                    let ceiling =
                        time_domain_ceiling(time_frontier.frontier(), || named.highest());
                    downgrade_letpast_relational(
                        &mut caps,
                        &mut owed,
                        &data,
                        rel_max_tp.eos(),
                        stash.values().map(|(a, _)| &**a),
                        ceiling,
                        drained || quiescent,
                    );
                }
            },
        );

        (attrs.clone(), output_stream)
    }


}

pub fn join_matching_tuples<D: Eq + Clone>(
    lhs_keys: &Vec<D>,
    lhs_non_keys: &Vec<D>,
    key_indices: &[usize],
    rhs_non_keys: &Vec<D>,
) -> Vec<D> {
    let mut tup = Vec::with_capacity(lhs_keys.len() + lhs_non_keys.len() + rhs_non_keys.len());
    tup.extend_from_slice(lhs_non_keys);
    for (val, &index) in lhs_keys.iter().zip(key_indices) {
        tup.insert(index, val.clone())
    }
    tup.extend_from_slice(rhs_non_keys);
    tup
}

pub fn common_bound_variables(
    fst: Vec<String>,
    snd: Vec<String>,
) -> (Vec<String>, Vec<usize>, Vec<usize>) {
    let mut new_var_name_order = fst.clone();
    let mut lhs_key_indices = Vec::new();
    let mut rhs_key_indices = Vec::new();

    fst.into_iter().enumerate().for_each(|(i, var_name)| {
        snd.clone()
            .into_iter()
            .enumerate()
            .for_each(|(j, var_name2)| {
                if var_name == var_name2 {
                    // First columns will be the common ones
                    lhs_key_indices.push(i);
                    rhs_key_indices.push(j);
                }
            })
    });

    for s in snd {
        if !new_var_name_order.contains(&s) {
            new_var_name_order.push(s)
        }
    }

    (new_var_name_order, lhs_key_indices, rhs_key_indices)
}

pub fn reorder_attributes(tuple: Vec<Constant>, indices: &Vec<usize>) -> Vec<Constant> {
    indices.iter().map(|i| tuple[*i].clone()).collect()
}

#[derive(PartialEq, Debug)]
pub enum JoinWithSide {
    Lhs,
    Rhs,
}

pub fn insert_into_nested_stash(
    key: Vec<Constant>,
    non_key: Vec<Constant>,
    input_ranges: Vec<TransmissionRange>,
    stash: &mut HashMap<Valuation, HashMap<Valuation, Box<dyn SatisfactionSequence>>>,
    stats: &mut RelationalStateCleaner,
) -> Vec<TransmissionRange> {
    let inner_map = stash.entry(key).or_insert_with(HashMap::default);
    insert_into_shallow_stash(non_key, input_ranges, inner_map, stats)
}

fn insert_into_shallow_stash(
    key: Vec<Constant>,
    input_ranges: Vec<TransmissionRange>,
    stash: &mut HashMap<Valuation, Box<dyn SatisfactionSequence>>,
    stats: &mut RelationalStateCleaner,
) -> Vec<TransmissionRange> {
    match stash.entry(key) {
        Entry::Occupied(mut entry) => {
            let inner = entry.get_mut();
            let (old_min, old_max, old_n) = inner.min_max_len();
            let res = inner.insert(input_ranges);
            let (new_min, new_max, new_n) = inner.min_max_len();
            stats.update_range(old_min, old_max, new_min, new_max, old_n, new_n);
            res
        }
        Entry::Vacant(entry) => {
            let mut val = init_satisfaction_sequence();
            let res = val.insert(input_ranges);
            let (new_min, new_old, n) = val.min_max_len();
            stats.insert_range(new_min, new_old, n);
            entry.insert(val);
            res
        }
    }
}

pub(crate) fn insert_into_beta_stash(
    key: Vec<Constant>,
    input_ranges: Vec<TransmissionRange>,
    stash: &mut HashMap<Valuation, Box<dyn AntiSatisfactionSequenceBeta>>,
    stats: &mut RelationalStateCleaner,
) {
    match stash.entry(key) {
        Entry::Occupied(mut entry) => {
            let inner = entry.get_mut();
            let (old_min, old_max, old_n) = inner.min_max_len();
            let _ = inner.insert_beta(input_ranges);
            let (new_min, new_max, new_n) = inner.min_max_len();
            stats.update_range(old_min, old_max, new_min, new_max, old_n, new_n);
        }
        Entry::Vacant(entry) => {
            let mut val = init_anti_satisfaction_sequence_beta();
            let _ = val.insert_beta(input_ranges);
            let (new_min, new_old, n) = val.min_max_len();
            stats.insert_range(new_min, new_old, n);
            entry.insert(val);
        }
    }
}

/// Insert alpha ranges for `key`: the part the beta side has settled is
/// decided and returned, the rest is parked. With the operator's parked alphas,
/// files the key there (`ParkedAlphas::file_inserted`).
pub(crate) fn insert_into_alpha_stash(
    key: Vec<Constant>,
    input_ranges: Vec<TransmissionRange>,
    stash: &mut HashMap<Valuation, Box<dyn AntiSatisfactionSequenceAlpha>>,
    stats: &mut RelationalStateCleaner,
    parked: Option<&mut ParkedAlphas>,
    beta_frontier: BetaFrontierInfo,
) -> Vec<TransmissionRange> {
    let span = parked.is_some().then(|| span_of(&input_ranges)).flatten();
    match stash.entry(key) {
        Entry::Occupied(mut entry) => {
            let inner = entry.get_mut();
            let (old_min, old_max, old_n) = inner.min_max_len();
            let res = inner.insert_alpha(input_ranges, beta_frontier);
            let (new_min, new_max, new_n) = inner.min_max_len();
            stats.update_range(old_min, old_max, new_min, new_max, old_n, new_n);
            if let (Some(parked), Some((lo, hi))) = (parked, span) {
                parked.file_inserted(entry.key(), &**entry.get(), lo, hi, beta_frontier);
            }
            res
        }
        Entry::Vacant(entry) => {
            let mut val = init_anti_satisfaction_sequence_alpha();
            let res = val.insert_alpha(input_ranges, beta_frontier);
            let (new_min, new_old, n) = val.min_max_len();
            stats.insert_range(new_min, new_old, n);
            if let (Some(parked), Some((lo, hi))) = (parked, span) {
                parked.file_inserted(entry.key(), &*val, lo, hi, beta_frontier);
            }
            entry.insert(val);
            res
        }
    }
}

/// The first and the last time point of a batch of ranges.
pub(crate) fn span_of(ranges: &[TransmissionRange]) -> Option<(usize, usize)> {
    let lo = ranges.iter().map(|r| r.start()).min()?;
    let hi = ranges.iter().map(|r| r.end()).max()?;
    Some((lo, hi))
}

fn join_with_stash(
    key: Vec<Constant>,
    non_key: Vec<Constant>,
    input_ranges: Vec<TransmissionRange>,
    key_indices: &[usize],
    join_with: JoinWithSide,
    stash: &mut HashMap<Valuation, HashMap<Valuation, Box<dyn SatisfactionSequence>>>,
) -> Vec<(Valuation, Vec<TransmissionRange>)> {
    if let Some(inner) = stash.get_mut(&key) {
        let mut res = Vec::new();
        for (ohs_non_key, sats_seq) in inner {
            let sub_res = sats_seq.join(&input_ranges);
            if !sub_res.is_empty() {
                let (v1, v2) = if join_with == Lhs {
                    (&non_key, ohs_non_key)
                } else {
                    (ohs_non_key, &non_key)
                };
                let key = join_matching_tuples(&key, v1, key_indices, v2);
                res.push((key, sub_res))
            }
        }
        res
    } else {
        vec![]
    }
}

/// The time point below which a cross product's stashes are dead: an entry
/// at tp is read, or dedup-written, only by a message whose payload holds tp,
/// and a message's time is the least time point of its payload. The lesser
/// of the two frontiers' floors (`FrontierScalar::scalar`). A drained input
/// carries nothing more and bounds nothing, so the other's frontier alone
/// does, and once both have drained every entry is dead (`usize::MAX`).
/// `None` while a frontier holds only `Top`.
pub(crate) fn cross_stash_bound(
    lhs: timely::progress::frontier::AntichainRef<'_, TDataTime>,
    rhs: timely::progress::frontier::AntichainRef<'_, TDataTime>,
) -> Option<usize> {
    let passed = |f: timely::progress::frontier::AntichainRef<'_, TDataTime>| {
        if f.is_empty() {
            return Some(usize::MAX);
        }
        match f.scalar() {
            Some(TimePoint(tp)) => Some(tp.clone()),
            _ => None,
        }
    };
    Some(min(passed(lhs)?, passed(rhs)?))
}

#[cfg(test)]
mod cross_stash_bound_tests {
    use super::cross_stash_bound;
    use crate::types::TDataTime::{self, Interval, TimePoint, Top};
    use timely::progress::Antichain;

    fn bound(lhs: &[TDataTime], rhs: &[TDataTime]) -> Option<usize> {
        let (lhs, rhs) = (Antichain::from(lhs.to_vec()), Antichain::from(rhs.to_vec()));
        cross_stash_bound(lhs.borrow(), rhs.borrow())
    }

    /// Two frontiers bound at the lesser floor (an interval at its first time
    /// point); a drained input leaves the other to bound alone, and two
    /// drained inputs bound nothing below the top of the domain. Before, a
    /// drained input stopped every clean-up of both stashes for good. A
    /// frontier of `Top` alone bounds nothing, as before.
    #[test]
    fn a_drained_input_leaves_the_other_to_bound_the_stashes() {
        assert_eq!(bound(&[TimePoint(7)], &[TimePoint(4)]), Some(4));
        assert_eq!(bound(&[], &[TimePoint(4)]), Some(4));
        assert_eq!(bound(&[TimePoint(7)], &[]), Some(7));
        assert_eq!(bound(&[], &[]), Some(usize::MAX));
        assert_eq!(bound(&[Top], &[TimePoint(4)]), None);
        assert_eq!(bound(&[Interval(3, 5)], &[TimePoint(4)]), Some(3));
        assert_eq!(bound(&[], &[Top]), None);
    }
}

fn join_with_stash_equal_key(
    key: Vec<Constant>,
    input_ranges: Vec<TransmissionRange>,
    stash: &mut HashMap<Valuation, Box<dyn SatisfactionSequence>>,
) -> Vec<(Valuation, Vec<TransmissionRange>)> {
    if input_ranges.is_empty() || !stash.contains_key(&key) {
        return vec![];
    }
    let result = stash.get_mut(&key).unwrap().join(&input_ranges);
    if !result.is_empty() {
        vec![(key, result)]
    } else {
        vec![]
    }
}

pub fn beta_frontier_to_info(frontier: Option<TDataTime>) -> BetaFrontierInfo<'static> {
    match frontier {
        None => AllElapsed,
        Some(TimePoint(0)) => NoneElapsed,
        Some(TimePoint(tp)) => ElapsedUpTo(tp - 1),
        // Conservative: an island starting at `lo` settles everything below it,
        // and whatever gaps lie above are simply not claimed here. Callers that
        // want the gaps read them from a view of the frontier
        // (`SettledView::intervals_into`).
        Some(TDataTime::Interval(0, _)) => NoneElapsed,
        Some(TDataTime::Interval(lo, _)) => ElapsedUpTo(lo - 1),
        Some(Top) => AllElapsed,
    }
}

/// The settled set of an input, as the COMPLEMENT of its frontier antichain.
///
/// Settledness is transported on the progress plane, not on a side channel: an
/// input's frontier is the set of times still possible, so the settled set is
/// its complement, computed once per activation and lent to every key.
///
/// Written against the ANTICHAIN rather than `as_option()` on purpose. Over a
/// totally ordered timestamp an antichain holds at most one element and this
/// reproduces [`beta_frontier_to_info`] exactly, which the tests below assert.
/// Over an order whose antichains can hold several incomparable elements, the
/// same function yields a settled set WITH GAPS and no operator changes.
///
/// Replaced by `SettledView::intervals_into`, which every reader of a settled
/// set in this spelling now uses (the anti-joins, the SETTLED printer, verify).
/// It compiles for the tests only: as the oracle the view is checked against,
/// and as the helper that builds settled sets for the tests of the parked
/// releases and of the SETTLED announcer.
#[cfg(test)]
pub fn settled_set_of(frontier: AntichainRef<'_, TDataTime>) -> Vec<Intervals> {
    // live = the up-set of the antichain, which under the interval order is the
    // UNION of the elements' own ranges: nothing above `Interval(lo, hi)` reaches
    // outside `[lo, hi]`, and a bare `TimePoint(k)` reaches only `k`. `Top` is
    // above no time-point at all and so contributes nothing.
    let mut live: Vec<(usize, usize)> = frontier.iter().filter_map(|t| t.bounds()).collect();
    if live.is_empty() {
        // nothing outstanding: everything observed is settled
        return vec![Interval(0, usize::MAX)];
    }
    live.sort_unstable();

    // settled = the complement of `live`, as the gaps between merged islands
    let mut settled = Vec::new();
    let mut next = 0usize; // lowest time-point not yet accounted for
    for (lo, hi) in live {
        if lo > next {
            settled.push(if lo - 1 == next {
                Literal(next)
            } else {
                Interval(next, lo - 1)
            });
        }
        next = next.max(hi.saturating_add(1));
        if hi == usize::MAX {
            return settled;
        }
    }
    settled.push(if next == usize::MAX {
        Literal(usize::MAX)
    } else {
        Interval(next, usize::MAX)
    });
    settled
}

pub fn new_frontier(
    prev_frontier: &mut BetaFrontierInfo<'static>,
    curr_frontier: Option<TDataTime>,
) -> bool {
    match prev_frontier {
        AllElapsed => false,
        // a settled SET never arrives through the scalar frontier path
        BetaFrontierInfo::Elapsed(_) => false,
        NoneElapsed => match curr_frontier {
            None => {
                *prev_frontier = AllElapsed;
                true
            }
            // by the FLOOR, so an island reports the prefix below it and any
            // gaps above stay unclaimed on this scalar path
            Some(curr_td) => match curr_td.bounds() {
                Some((curr_tp, _)) => {
                    if curr_tp == 0 {
                        false
                    } else {
                        *prev_frontier = ElapsedUpTo(curr_tp - 1);
                        true
                    }
                }
                None => {
                    *prev_frontier = AllElapsed;
                    true
                }
            },
        },
        ElapsedUpTo(prev_tp) => match curr_frontier {
            None => {
                *prev_frontier = AllElapsed;
                true
            }
            Some(curr_td) => match curr_td.bounds() {
                Some((curr_tp, _)) => {
                    if curr_tp <= *prev_tp {
                        false
                    } else {
                        *prev_frontier = ElapsedUpTo(curr_tp - 1);
                        true
                    }
                }
                None => {
                    *prev_frontier = AllElapsed;
                    true
                }
            },
        },
    }
}

#[cfg(test)]
mod settled_set_from_frontier {
    use super::*;
    use timely::progress::Antichain;

    /// The set plane must REFINE the scalar plane, never contradict it: whatever
    /// `beta_frontier_to_info` calls settled has to be settled in the set too.
    /// The converse fails by design once the frontier carries islands, which is
    /// the whole point: an OPEN island `Interval(f, MAX)` agrees exactly, while a
    /// bare `TimePoint(f)` says only `f` is live and the set correctly settles the
    /// tail above it as well.
    fn refines(a: Antichain<TDataTime>) {
        let fr = a.borrow();
        let scalar = beta_frontier_to_info(fr.scalar());
        let set: Vec<(usize, usize)> = settled_set_of(fr).iter().map(|i| i.flatten()).collect();
        let covered = |tp: usize| set.iter().any(|(lo, hi)| *lo <= tp && tp <= *hi);
        match scalar {
            AllElapsed => assert_eq!(set, vec![(0, usize::MAX)], "AllElapsed mismatch"),
            NoneElapsed => {}
            ElapsedUpTo(c) => {
                for tp in 0..=c {
                    assert!(covered(tp), "scalar settled {tp} but the set did not: {set:?}");
                }
            }
            BetaFrontierInfo::Elapsed(_) => unreachable!("scalar path never yields a set"),
        }
    }

    #[test]
    fn the_set_refines_the_scalar_conversion_everywhere() {
        refines(Antichain::new()); // drained input: everything settled
        refines(Antichain::from_elem(TDataTime::Top));
        for f in 0..64usize {
            refines(Antichain::from_elem(TimePoint(f)));
            refines(Antichain::from_elem(TDataTime::open(f)));
        }
    }

    /// An OPEN island is the conservative reading, so it must settle exactly the
    /// prefix below it and nothing else.
    #[test]
    fn an_open_island_settles_exactly_its_prefix() {
        for f in 1..64usize {
            let a = Antichain::from_elem(TDataTime::open(f));
            let set: Vec<(usize, usize)> =
                settled_set_of(a.borrow()).iter().map(|i| i.flatten()).collect();
            assert_eq!(set, vec![(0, f - 1)], "open island at {f}");
        }
        let a = Antichain::from_elem(TDataTime::open(0));
        assert!(settled_set_of(a.borrow()).is_empty(), "open at 0 settles nothing");
    }

    /// The gap case, which is what the whole swap is for: two live islands leave
    /// a settled hole between them, and a settled tail above the upper one.
    #[test]
    fn incomparable_islands_leave_a_gap() {
        let mut a = Antichain::new();
        a.insert(TimePoint(3));
        a.insert(TDataTime::Interval(7, 9));
        assert_eq!(a.len(), 2, "distinct time-points are incomparable, both survive");
        let set: Vec<(usize, usize)> =
            settled_set_of(a.borrow()).iter().map(|i| i.flatten()).collect();
        assert_eq!(set, vec![(0, 2), (4, 6), (10, usize::MAX)]);
    }
}

#[cfg(test)]
mod settled_set_pilot {
    use crate::types::OperatorOptions;

    /// The covering subtree is now the SOLE gate (the `--settled-set-antijoin`
    /// flag was removed 2026-08-02 and set-shaped release made standard). A
    /// covering negated side releases against the settled set; a non-covering
    /// one (a LETPAST binding) against the prefix. See
    /// OPERATOR_PROGRESS_STRATEGY.md.
    #[test]
    fn the_gate_is_the_covering_subtree() {
        let mut o = OperatorOptions::new();
        assert!(
            !o.get_settled_set_release(),
            "a bare option carries no covering info, so it stays on the safe prefix path"
        );

        o.set_rhs_is_covering(true);
        assert!(
            o.get_settled_set_release(),
            "a covering negated side enables set-shaped release, with no flag"
        );

        o.set_rhs_is_covering(false);
        assert!(
            !o.get_settled_set_release(),
            "a non-covering negated side falls back to the prefix"
        );
    }
}

/// Frozen byte for byte, the oracles of the tests: `relational_owed` as it
/// read both input frontiers itself (a legacy `SettledCut` for the gaps, an
/// open-element probe over the raw elements, and its own sort and merge of
/// the raw islands into runs), the oracle of `relational_owed_set`; and the
/// LETPAST twins' time-domain ceiling before
/// `progress::frontiers::time_domain_ceiling`.
#[cfg(test)]
pub(crate) mod legacy {
    use crate::types::TDataTime;
    use timely::progress::frontier::AntichainRef;

    pub(crate) fn time_domain_ceiling(
        time_frontier: AntichainRef<'_, TDataTime>,
        highest_time_tp: Option<usize>,
    ) -> Option<usize> {
        let mut pending_hi: Option<usize> = None;
        for (_, hi) in time_frontier.iter().filter_map(|el| el.bounds()) {
            if hi == usize::MAX {
                return None; // domain still open
            }
            pending_hi = Some(pending_hi.map_or(hi, |p: usize| p.max(hi)));
        }
        highest_time_tp.into_iter().chain(pending_hi).max()
    }

    pub(crate) fn relational_owed(
        lhs: AntichainRef<'_, TDataTime>,
        rhs: AntichainRef<'_, TDataTime>,
        eos: usize,
    ) -> Vec<TDataTime> {
        if lhs.is_empty() && rhs.is_empty() {
            return Vec::new();
        }
        let rc = crate::types::SettledCut::from_frontiers(&[lhs, rhs], eos);
        let mut owed: Vec<TDataTime> = Vec::new();
        let mut cursor = 0usize;
        for (lo, hi) in rc.settled_regions() {
            if lo > cursor {
                owed.push(TDataTime::covering(cursor, lo - 1));
            }
            cursor = cursor.max(hi.saturating_add(1));
        }
        owed.push(TDataTime::open(cursor));
        let bounds = || lhs.iter().chain(rhs.iter()).filter_map(|el| el.bounds());
        if bounds().any(|(_, hi)| hi == usize::MAX) {
            return owed;
        }
        let mut islands: Vec<(usize, usize)> = bounds().filter(|(lo, _)| *lo >= cursor).collect();
        islands.sort_unstable();
        let mut run: Option<(usize, usize)> = None;
        for (lo, hi) in islands {
            run = match run {
                Some((a, b)) if lo <= b.saturating_add(1) => Some((a, b.max(hi))),
                Some((a, b)) => {
                    owed.push(TDataTime::covering(a, b));
                    Some((lo, hi))
                }
                None => Some((lo, hi)),
            };
        }
        if let Some((a, b)) = run {
            owed.push(TDataTime::covering(a, b));
        }
        owed
    }
}

#[cfg(test)]
mod relational_owed_set {
    use super::legacy;
    use crate::core::run::{Run, RunSet};
    use crate::progress::frontier_domain::antichains;
    use crate::progress::owed::OwedSet;
    use crate::progress::settled::SettledView;
    use crate::types::TDataTime::{self, TimePoint};
    use timely::progress::Antichain;
    const MAX: usize = usize::MAX;

    /// The owed set of the two inputs `lhs` and `rhs`, nothing parked.
    fn relational_owed(lhs: &Antichain<TDataTime>, rhs: &Antichain<TDataTime>, eos: usize) -> Vec<TDataTime> {
        let mut owed = OwedSet::default();
        super::relational_owed(&SettledView::read(&[lhs.borrow(), rhs.borrow()]), eos, &RunSet::new(), std::iter::empty(), &mut owed);
        owed.guaranteed().to_vec()
    }

    /// The pre-fix owed set: gaps between the settled regions plus one open
    /// element, every island at or above it folded in.
    fn folded(lhs: &Antichain<TDataTime>, rhs: &Antichain<TDataTime>, eos: usize) -> Vec<TDataTime> {
        if lhs.is_empty() && rhs.is_empty() {
            return Vec::new();
        }
        let rc = crate::types::SettledCut::from_frontiers(&[lhs.borrow(), rhs.borrow()], eos);
        let mut o = Vec::new();
        let mut cursor = 0usize;
        for (lo, hi) in rc.settled_regions() {
            if lo > cursor {
                o.push(TDataTime::covering(cursor, lo - 1));
            }
            cursor = cursor.max(hi.saturating_add(1));
        }
        o.push(TDataTime::open(cursor));
        o
    }

    fn chain(els: &[TDataTime]) -> Antichain<TDataTime> {
        let mut a = Antichain::new();
        for el in els {
            a.insert(el.clone());
        }
        a
    }

    /// The traced t11_rand transition (anti_join_equal_attrs, 4 workers): both
    /// tails gone, nothing delivered past 292. The fold alone is `open(293)`,
    /// which the held `{[293,294], open(296)}` can host only as `open(296)`;
    /// the runs of islands are claimed on their own.
    #[test]
    fn the_traced_transition_claims_every_run_of_islands() {
        let lhs = chain(&[TimePoint(296), TimePoint(297), TimePoint(298), TimePoint(299)]);
        let rhs = chain(&[
            TimePoint(293),
            TimePoint(294),
            TimePoint(297),
            TimePoint(298),
            TimePoint(299),
        ]);
        assert_eq!(folded(&lhs, &rhs, 293), vec![TDataTime::open(293)]);
        assert_eq!(
            relational_owed(&lhs, &rhs, 293),
            vec![
                TDataTime::open(293),
                TDataTime::covering(293, 294),
                TDataTime::covering(296, 299),
            ]
        );
    }

    /// Runs below the open element are the gaps already; only the ones at or
    /// above it are added. With `eos` 9 inside nothing, the run [7,8] next to
    /// it still starts the open element (the last settled region is [4,6]).
    #[test]
    fn runs_below_the_open_element_are_not_repeated() {
        let lhs = chain(&[TimePoint(2), TDataTime::covering(7, 8)]);
        let rhs = chain(&[TimePoint(3), TimePoint(12)]);
        assert_eq!(
            relational_owed(&lhs, &rhs, 9),
            vec![
                TDataTime::covering(2, 3),
                TDataTime::open(7),
                TDataTime::covering(7, 8),
                TimePoint(12),
            ]
        );
    }

    /// Drained inputs owe nothing, with or without a delivered stamp.
    #[test]
    fn drained_inputs_owe_nothing() {
        let empty = Antichain::new();
        assert!(relational_owed(&empty, &empty, 0).is_empty());
        assert!(relational_owed(&empty, &empty, 40).is_empty());
    }

    /// Exhaustive over small frontiers: with an open tail on either input the
    /// owed set is the pre-fix one, element for element; without one it
    /// extends the pre-fix set, and every time-point an input still holds
    /// lies in a BOUNDED owed element, which is what survives the clip.
    #[test]
    fn a_tail_changes_nothing_and_without_one_every_island_is_bounded_claimed() {
        // xorshift64*: deterministic, no seed from the environment.
        let mut s: u64 = 0x6f77_6564_5f69_736c;
        let mut next = move |n: u64| {
            s ^= s >> 12;
            s ^= s << 25;
            s ^= s >> 27;
            s.wrapping_mul(0x2545_F491_4F6C_DD1D) % n
        };
        for _ in 0..20_000 {
            let mut sides = [Antichain::new(), Antichain::new()];
            let mut held: Vec<(usize, usize)> = Vec::new();
            for side in sides.iter_mut() {
                for _ in 0..next(4) {
                    let lo = next(16) as usize;
                    let hi = lo + if next(3) == 0 { next(3) as usize } else { 0 };
                    side.insert(TDataTime::covering(lo, hi));
                }
                if next(3) == 0 {
                    side.insert(TDataTime::open(next(20) as usize));
                }
            }
            for side in sides.iter() {
                held.extend(side.iter().filter_map(|el| el.bounds()));
            }
            let [lhs, rhs] = sides;
            let eos = next(20) as usize;
            let old = folded(&lhs, &rhs, eos);
            let new = relational_owed(&lhs, &rhs, eos);
            let ctx = format!("lhs={lhs:?} rhs={rhs:?} eos={eos}");
            if held.iter().any(|(_, hi)| *hi == MAX) {
                assert_eq!(new, old, "{ctx}");
                continue;
            }
            assert_eq!(new[..old.len()], old[..], "{ctx}");
            for (lo, hi) in held {
                for tp in lo..=hi {
                    assert!(
                        new.iter()
                            .filter_map(|el| el.bounds())
                            .any(|(a, b)| b != MAX && a <= tp && tp <= b),
                        "{ctx}: held tp {tp} has no bounded claim in {new:?}"
                    );
                }
            }
        }
    }

    /// The view's owed set is the frozen one element for element, order
    /// included (`try_downgrade` keeps target order): every pair of the 204
    /// antichains of at most two elements on 0..=5, `{Top}` and the empty one
    /// included, at every eos in 0..=7 and at `MAX` (374,544 calls). One view
    /// is reread and one owed set rebuilt throughout.
    #[test]
    fn the_view_owes_what_the_frozen_reader_owed() {
        let all = antichains(5, 2);
        let mut view = SettledView::new();
        let mut owed = OwedSet::default();
        let mut calls = 0;
        for lhs in &all {
            for rhs in &all {
                view.reread([lhs.borrow(), rhs.borrow()]);
                for eos in (0..=7).chain([MAX]) {
                    super::relational_owed(&view, eos, &RunSet::new(), std::iter::empty(), &mut owed);
                    assert_eq!(
                        owed.guaranteed(),
                        legacy::relational_owed(lhs.borrow(), rhs.borrow(), eos),
                        "lhs={lhs:?} rhs={rhs:?} eos={eos}"
                    );
                    calls += 1;
                }
            }
        }
        assert_eq!((all.len(), calls), (204, 374_544));
    }

    /// An anti-join owes the time points it holds parked alphas at, however
    /// far both inputs have got. With both inputs settled below their tail
    /// at 10, alphas parked at 3 to 5 are owed as the stretch `[3, 5]` beside
    /// `open(10)`, and alphas parked at 8 and 9 join the open element,
    /// `open(8)`, whatever the capabilities held. Without a tail (an lhs
    /// stretch at 15 left, the rhs drained, `eos` 13), one parked at 12 is
    /// owed cut along the capabilities held, as an element of its own beside
    /// the fallback open element, as the live stretch is.
    #[test]
    fn a_parked_alpha_is_owed_where_both_inputs_settled() {
        let parked = |lo: usize, hi: usize| {
            let mut parked_at = RunSet::new();
            parked_at.insert(Run::new(lo, hi));
            parked_at
        };
        let mut owed = OwedSet::default();
        let tail = Antichain::from_elem(TDataTime::open(10));
        let both = SettledView::read(&[tail.borrow(), tail.borrow()]);
        super::relational_owed(&both, 10, &parked(3, 5), [(3, 3), (4, MAX)], &mut owed);
        assert_eq!(owed.guaranteed(), [TDataTime::Interval(3, 5), TDataTime::open(10)]);
        super::relational_owed(&both, 10, &parked(8, 9), [(0, MAX)], &mut owed);
        assert_eq!(owed.guaranteed(), [TDataTime::open(8)]);
        let (live, drained) = (Antichain::from_elem(TimePoint(15)), Antichain::new());
        let view = SettledView::read(&[live.borrow(), drained.borrow()]);
        super::relational_owed(&view, 13, &parked(12, 12), [(0, MAX)], &mut owed);
        let bounded: Vec<_> = owed.guaranteed().iter().filter_map(|el| el.bounds()).filter(|(_, hi)| *hi != MAX).collect();
        assert!(bounded.contains(&(12, 12)) && bounded.contains(&(15, 15)), "{:?}", owed.guaranteed());
    }

    /// The same at the top of the domain and over wider inputs: 20,000
    /// seeded pairs of up to four elements on 0..30, some reaching `MAX - 1`
    /// or `MAX`, at random and edge eos values.
    #[test]
    fn the_view_owes_what_the_frozen_reader_owed_at_the_top_of_the_domain() {
        let mut s: u64 = 0x0b11_0bed_5e7f_1a2b;
        let mut next = move |n: usize| {
            s ^= s << 13;
            s ^= s >> 7;
            s ^= s << 17;
            (s % n as u64) as usize
        };
        let mut view = SettledView::new();
        let mut owed = OwedSet::default();
        for _ in 0..20_000 {
            let mut sides = [Antichain::new(), Antichain::new()];
            for side in sides.iter_mut() {
                for _ in 0..next(5) {
                    let lo = next(30);
                    side.insert(match next(8) {
                        0 => TDataTime::open(lo),
                        1 => TDataTime::Interval(lo, MAX - 1),
                        2 => TimePoint(MAX - 1),
                        3 => TimePoint(MAX),
                        4 => TDataTime::Top,
                        5 => TimePoint(lo),
                        _ => TDataTime::covering(lo, lo + 1 + next(5)),
                    });
                }
            }
            let [lhs, rhs] = sides;
            view.reread([lhs.borrow(), rhs.borrow()]);
            let eos = [0, 9, 31, MAX - 1, MAX, next(40)][next(6)];
            super::relational_owed(&view, eos, &RunSet::new(), std::iter::empty(), &mut owed);
            assert_eq!(
                owed.guaranteed(),
                legacy::relational_owed(lhs.borrow(), rhs.borrow(), eos),
                "lhs={lhs:?} rhs={rhs:?} eos={eos}"
            );
        }
    }
}

#[cfg(test)]
mod letpast_owed_set {
    //! The owed set of the LETPAST relational operators: what is not settled
    //! on both inputs, and every time point at which an alpha is still parked.
    use super::{downgrade_letpast_relational, letpast_owed, letpast_owed_set};
    use crate::core::run::Run;
    use crate::progress::settled::SettledView;
    use timely::progress::Antichain;
    use crate::operators::data_structures::satisfaction_sequence::anti_satisfaction_sequence::{
        init_anti_satisfaction_sequence_alpha, AntiSatisfactionSequenceAlpha,
    };
    use crate::operators::data_structures::satisfaction_sequence::types::BetaFrontierInfo::NoneElapsed;
    use crate::progress::owed::OwedSet;
    use crate::types::TDataTime::{self, TimePoint};
    use crate::types::TransmissionRange::{self, Multiple, Single};
    use timely::dataflow::operators::CapabilitySet;
    use timely::order::PartialOrder;

    /// An alpha half with `stretches` parked: nothing of the negated side is
    /// settled, so every arriving stretch is parked.
    fn parked(stretches: &[(usize, usize)]) -> Box<dyn AntiSatisfactionSequenceAlpha> {
        let mut alpha = init_anti_satisfaction_sequence_alpha();
        let ranges: Vec<TransmissionRange> =
            stretches.iter().map(|&(lo, hi)| if lo == hi { Single(lo) } else { Multiple(lo, hi) }).collect();
        assert!(alpha.insert_alpha(ranges, NoneElapsed).is_empty());
        alpha
    }

    fn owed(settled: &[(usize, usize)], alphas: &[Box<dyn AntiSatisfactionSequenceAlpha>], ceiling: Option<usize>) -> Vec<TDataTime> {
        let mut set = OwedSet::default();
        letpast_owed(settled.iter().map(|&(lo, hi)| Run::new(lo, hi)), alphas.iter().map(|a| &**a), ceiling, &mut set);
        set.guaranteed().to_vec()
    }

    /// With nothing parked the set is the gaps between the settled stretches
    /// and the open element above them, cut at the time domain's ceiling;
    /// the open element stays while it starts at the ceiling.
    #[test]
    fn nothing_parked_owes_what_is_not_settled_up_to_the_ceiling() {
        let settled = [(0, 2), (5, 9)];
        let both = vec![TDataTime::covering(3, 4), TDataTime::open(10)];
        assert_eq!(owed(&settled, &[], None), both);
        assert_eq!(owed(&settled, &[], Some(12)), both);
        assert_eq!(owed(&settled, &[], Some(10)), both);
        assert_eq!(owed(&settled, &[], Some(9)), vec![TDataTime::covering(3, 4)]);
        assert_eq!(owed(&settled, &[], Some(3)), vec![TimePoint(3)]);
        assert_eq!(owed(&[], &[], None), vec![TDataTime::open(0)]);
    }

    /// The traced cell (lp-1, ooo-epoch/shuffled/watermark, one worker): both
    /// inputs settled up to 18 while two keys still held alphas parked at 8
    /// and above. Owing only what is not settled published `open(19)`, and
    /// the later release of [8,12] and [8,11] was relabelled to 19.
    #[test]
    fn the_traced_cell_keeps_its_parked_alphas_owed() {
        let alphas = vec![parked(&[(8, 12), (19, 22)]), parked(&[(8, 11), (17, 18), (20, 20)])];
        assert_eq!(owed(&[(0, 18)], &[], None), vec![TDataTime::open(19)]);
        assert_eq!(
            owed(&[(0, 18)], &alphas, None),
            vec![TDataTime::covering(8, 12), TDataTime::open(17)]
        );
    }

    /// The traced activation (`LETPAST rec(x0,x1) = (ONCE [1,3] A(x0,x1)) AND
    /// NOT PREVIOUS [1,1] rec(x0,x1) IN rec(x0,x1)`, one worker): the
    /// anti-join's end-of-input test emptied the set with both inputs settled
    /// up to 30 and the time domain closed at 35. In the next activation the
    /// feedback input still held `open(31)`, the operator's own `open(30)`
    /// coming back raised by PREVIOUS before the loop retracted it, which with
    /// nothing published counts as still to come: the test read false and the
    /// set was asked for `open(31)`. An emptied set stays empty.
    ///
    /// An empty capability set cannot hold anything in any build, so what
    /// fails without the rule is the lost-claim check of
    /// `OwedSet::downgrade`, which debug and checks builds run: the test runs
    /// in those builds only. The premise, that the set would have owed
    /// `open(31)`, holds in every build.
    #[test]
    #[cfg_attr(
        not(any(debug_assertions, feature = "checks")),
        ignore = "what it guards is the lost-claim check of debug and checks builds in OwedSet::downgrade"
    )]
    fn an_emptied_owed_set_stays_empty() {
        assert_eq!(owed(&[(0, 30)], &[], Some(35)), vec![TDataTime::open(31)]);
        let mut caps = CapabilitySet::<TDataTime>::new();
        let nothing_parked = std::iter::empty::<&dyn AntiSatisfactionSequenceAlpha>();
        let mut set = OwedSet::default();
        let open = Antichain::from_elem(TDataTime::open(31));
        let data = SettledView::read(&[open.borrow(), open.borrow()]);
        downgrade_letpast_relational(&mut caps, &mut set, &data, 31, nothing_parked, Some(35), false);
        assert!(caps.is_empty(), "{caps:?}");
    }

    /// A parked stretch that starts in a live stretch and reaches into the
    /// settled stretch above it keeps its part there owed.
    #[test]
    fn a_parked_stretch_reaching_into_a_settled_stretch_stays_owed() {
        let alphas = vec![parked(&[(3, 6)])];
        assert_eq!(
            owed(&[(5, 9)], &alphas, None),
            vec![TDataTime::covering(0, 6), TDataTime::open(10)]
        );
    }

    /// Every settled set and parked set on the time points 0..6, the tail at
    /// 6, each ceiling: a time point up to the ceiling is owed exactly when it
    /// is not settled or an alpha is parked there, and the elements are the
    /// maximal stretches of that, so no two of them touch. The parked set is
    /// spread over two alphas, so the stretches of several keys are joined.
    #[test]
    fn a_time_point_is_owed_when_it_is_not_settled_or_parked() {
        const N: usize = 6;
        for settled_bits in 0u32..(1 << N) {
            let settled = stretches(settled_bits);
            for parked_bits in 0u32..(1 << N) {
                let alphas = split(parked_bits);
                for ceiling in [None, Some(0), Some(3), Some(N - 1), Some(N), Some(N + 2)] {
                    let els = owed(&settled, &alphas, ceiling);
                    for tp in 0..N + 3 {
                        if ceiling.is_some_and(|c| tp > c) {
                            continue;
                        }
                        let expected = tp >= N || settled_bits & (1 << tp) == 0 || parked_bits & (1 << tp) != 0;
                        let covered = els.iter().any(|e| e.bounds().is_some_and(|(lo, hi)| lo <= tp && tp <= hi));
                        assert_eq!(
                            covered, expected,
                            "tp {tp}: settled {settled:?}, parked {parked_bits:b}, ceiling {ceiling:?}: {els:?}"
                        );
                    }
                    for pair in els.windows(2) {
                        let (_, hi) = pair[0].bounds().unwrap();
                        let (lo, _) = pair[1].bounds().unwrap();
                        assert!(hi + 1 < lo, "{els:?} has touching elements");
                    }
                }
            }
        }
    }

    /// The downgrade keeps every element whole: from one activation to the
    /// next the inputs settle more and an alpha is parked only at a time point
    /// its input had not settled, and then every new element lies inside an
    /// element of the previous set, also when the time domain closes between
    /// the two. Every such pair on the time points 0..5.
    #[test]
    fn every_element_lies_inside_one_the_set_held() {
        const N: usize = 5;
        let all = (1u32 << N) - 1;
        for before in 0u32..(1 << N) {
            for after in (0u32..(1 << N)).filter(|after| after & before == before) {
                for parked_before in 0u32..(1 << N) {
                    // released, kept, or parked anew where nothing was settled
                    let may_park = parked_before | (all & !before);
                    for parked_after in (0u32..(1 << N)).filter(|p| p & may_park == *p) {
                        for (ceiling_before, ceiling_after) in [(None, None), (None, Some(3)), (Some(3), Some(3))] {
                            let held = owed(&stretches(before), &split(parked_before), ceiling_before);
                            let next = owed(&stretches(after), &split(parked_after), ceiling_after);
                            for el in &next {
                                assert!(
                                    held.iter().any(|h| h.less_equal(el)),
                                    "{el:?} lies inside nothing of {held:?} (settled {before:b} -> {after:b}, parked {parked_before:b} -> {parked_after:b})"
                                );
                            }
                        }
                    }
                }
            }
        }
    }

    /// The maximal stretches of the set bits of `bits`.
    fn stretches(bits: u32) -> Vec<(usize, usize)> {
        let mut out: Vec<(usize, usize)> = Vec::new();
        for tp in (0..32).filter(|tp| bits & (1 << tp) != 0) {
            match out.last_mut() {
                Some((_, hi)) if *hi + 1 == tp => *hi = tp,
                _ => out.push((tp, tp)),
            }
        }
        out
    }

    /// The stretches of `bits` parked alternately on two alphas.
    fn split(bits: u32) -> Vec<Box<dyn AntiSatisfactionSequenceAlpha>> {
        let runs = stretches(bits);
        let (even, odd): (Vec<_>, Vec<_>) = runs.iter().enumerate().partition(|(i, _)| i % 2 == 0);
        let pick = |v: Vec<(usize, &(usize, usize))>| v.into_iter().map(|(_, r)| *r).collect::<Vec<_>>();
        vec![parked(&pick(even)), parked(&pick(odd))]
    }

    /// An input frontier holding the stretches of `bits`, and `open(tail)`.
    fn frontier(bits: u32, tail: Option<usize>) -> Antichain<TDataTime> {
        let mut elements = Antichain::new();
        for (lo, hi) in stretches(bits) {
            elements.insert(TDataTime::covering(lo, hi));
        }
        if let Some(tail) = tail {
            elements.insert(TDataTime::open(tail));
        }
        elements
    }

    /// The times a LETPAST operator holding the capability times `current`
    /// downgrades to, with its inputs at `lhs` and `rhs`, and how many owed
    /// elements nothing held covers.
    fn downgraded(
        lhs: &Antichain<TDataTime>,
        rhs: &Antichain<TDataTime>,
        eos: usize,
        alphas: &[Box<dyn AntiSatisfactionSequenceAlpha>],
        ceiling: Option<usize>,
        current: &[TDataTime],
    ) -> (Vec<TDataTime>, usize) {
        let data = SettledView::read(&[lhs.borrow(), rhs.borrow()]);
        let held: Vec<(usize, usize)> = current.iter().filter_map(|c| c.bounds()).collect();
        let mut set = OwedSet::default();
        letpast_owed_set(&data, eos, alphas.iter().map(|a| &**a), ceiling, &held, &mut set);
        let (target, lost) = set.target(current);
        (target.to_vec(), lost)
    }

    fn holds(times: &[TDataTime], tp: usize) -> bool {
        times.iter().any(|t| t.bounds().is_some_and(|(lo, hi)| lo <= tp && tp <= hi))
    }

    /// The traced activation (the twin harness, `x AND NOT x` on a LETPAST
    /// operator off a loop, four workers): the alpha input drained while the
    /// negated side still held 5, where an alpha was parked, with `eos` at 4
    /// and the time domain closed at 6. The settled stretches ended at 3, and
    /// `open(4)` on the held {5, open(7)} became {open(7)}: the time point of
    /// the parked alpha was given up.
    #[test]
    fn a_parked_alpha_keeps_its_time_point_when_the_tail_goes() {
        let current = [TimePoint(5), TDataTime::open(7)];
        let (target, lost) =
            downgraded(&Antichain::new(), &frontier(1 << 5, None), 4, &[parked(&[(5, 5)])], Some(6), &current);
        assert_eq!(lost, 0, "{target:?}");
        assert!(holds(&target, 5), "{target:?}");
    }

    /// The tail goes. One activation with both inputs' tails at N, then one
    /// with the alpha input drained and the negated side down to islands:
    /// every live set before and after (after within before and the two time
    /// points above the tail), every parked set before and after (after
    /// within before), the ends of stream rising, both ceilings. After the
    /// second downgrade every time point up to the ceiling that is still live
    /// or parked lies under a capability.
    #[test]
    fn what_is_live_or_parked_stays_held_when_the_tail_goes() {
        const N: usize = 4;
        let tail = Antichain::from_elem(TDataTime::open(N));
        for live_before in 0u32..(1 << N) {
            let unsettled = live_before | (0b11 << N);
            let rhs_before = frontier(live_before, Some(N));
            for parked_before in (0u32..(1 << (N + 2))).filter(|p| p & unsettled == *p) {
                let alphas_before = split(parked_before);
                for ceiling in [None, Some(N + 1)] {
                    for eos_before in 0..=N {
                        let start = [TDataTime::open(0)];
                        let (current, _) = downgraded(&tail, &rhs_before, eos_before, &alphas_before, ceiling, &start);
                        for live_after in (1u32..(1 << (N + 2))).filter(|l| l & unsettled == *l) {
                            let rhs_after = frontier(live_after, None);
                            for parked_after in (0u32..(1 << (N + 2))).filter(|p| p & parked_before == *p) {
                                let alphas_after = split(parked_after);
                                for eos_after in eos_before..=N + 1 {
                                    let (target, _) =
                                        downgraded(&Antichain::new(), &rhs_after, eos_after, &alphas_after, ceiling, &current);
                                    for tp in (0..N + 2).filter(|tp| (live_after | parked_after) & (1 << tp) != 0) {
                                        if ceiling.is_some_and(|c| tp > c) {
                                            continue;
                                        }
                                        assert!(
                                            holds(&target, tp),
                                            "tp {tp}: live {live_before:b} -> {live_after:b}, parked {parked_before:b} -> {parked_after:b}, eos {eos_before} -> {eos_after}, ceiling {ceiling:?}: {current:?} -> {target:?}"
                                        );
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod park_index_release {
    //! The anti-joins release parked alphas through the park index instead of
    //! a walk over every alpha key at each advance of the beta side. These
    //! tests drive both, side by side, over random beta frontiers whose
    //! islands settle in any order (regions settled above a live time point,
    //! islands cut in two or settled from either end, the tail advancing past
    //! stragglers) with alphas arriving as single time points and as ranges,
    //! settled or not, duplicates included, and keys dropped by the clean-up.
    //! After every step the releases, the parked intervals and the index
    //! entries must agree: every parked interval of a key is filed at its
    //! start, and nothing parked is settled.
    use super::{beta_frontier_to_info, insert_into_alpha_stash, settled_set_of};
    use crate::building_blocks::fast_hash::FastMap as HashMap;
    use crate::building_blocks::state_cleaner_data_structures::relational_state_cleaner::RelationalStateCleaner;
    use crate::operators::data_structures::satisfaction_sequence::anti_satisfaction_sequence::{
        init_anti_satisfaction_sequence_alpha, AntiSatisfactionSequenceAlpha,
    };
    use crate::operators::data_structures::satisfaction_sequence::types::BetaFrontierInfo;
    use crate::operators::relational::parked_alphas::ParkedAlphas;
    use crate::parser::formula_syntax_tree::Constant::Int;
    use crate::types::TransmissionRange::{Multiple, Single};
    use crate::types::{FrontierScalar, TDataTime, TransmissionRange, Valuation};
    use std::collections::{BTreeMap, BTreeSet};
    use timely::progress::Antichain;

    const MAX: usize = usize::MAX;

    /// xorshift64*: deterministic, no seed from the environment.
    struct Rng(u64);
    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 >> 12;
            self.0 ^= self.0 << 25;
            self.0 ^= self.0 >> 27;
            self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
        }
        fn below(&mut self, n: u64) -> u64 {
            self.next() % n
        }
    }

    type Store = HashMap<Valuation, Box<dyn AntiSatisfactionSequenceAlpha>>;
    type Released = BTreeMap<Valuation, BTreeSet<usize>>;

    fn record(out: &mut Released, key: &Valuation, ranges: &[TransmissionRange]) {
        if ranges.is_empty() {
            return;
        }
        let tps = out.entry(key.clone()).or_default();
        for r in ranges {
            for tp in r.start()..=r.end() {
                assert!(tps.insert(tp), "{key:?} released {tp} twice");
            }
        }
    }

    fn frontier_of(live: &[(usize, usize)]) -> Antichain<TDataTime> {
        let mut a = Antichain::new();
        for &(lo, hi) in live {
            a.insert(TDataTime::covering(lo, hi));
        }
        a
    }

    /// One step of the beta side: the live islands only shrink, as a
    /// frontier only advances.
    fn advance_live(rng: &mut Rng, live: &mut Vec<(usize, usize)>) {
        let i = rng.below(live.len() as u64) as usize;
        let (lo, hi) = live[i];
        if hi == MAX {
            // the tail moves on and may leave stragglers behind
            let to = lo + rng.below(5) as usize;
            let mut kept: Vec<(usize, usize)> = Vec::new();
            for tp in lo..to {
                if rng.below(6) == 0 {
                    match kept.last_mut() {
                        Some((_, h)) if *h + 1 == tp => *h = tp,
                        _ => kept.push((tp, tp)),
                    }
                }
            }
            kept.push((to, MAX));
            live.splice(i..=i, kept);
            return;
        }
        match rng.below(4) {
            // settles whole
            0 => {
                live.remove(i);
            }
            // from below, or from above
            1 if lo < hi => live[i] = (lo + 1 + rng.below((hi - lo) as u64) as usize, hi),
            2 if lo < hi => live[i] = (lo, hi - 1 - rng.below((hi - lo) as u64) as usize),
            // cut in two by a region in its middle
            _ if hi - lo >= 2 => {
                let a = lo + rng.below((hi - lo - 1) as u64) as usize;
                let b = a + 2 + rng.below((hi - a - 1) as u64) as usize;
                live.splice(i..=i, [(lo, a), (b.min(hi), hi)]);
                if b > hi {
                    live.remove(i + 1);
                }
            }
            _ => {
                live.remove(i);
            }
        }
    }

    /// Up to three sorted disjoint ranges around the live tail.
    fn alphas(rng: &mut Rng, tail: usize) -> Vec<TransmissionRange> {
        let mut at = tail.saturating_sub(8) + rng.below(6) as usize;
        let mut out = Vec::new();
        for _ in 0..1 + rng.below(3) {
            let len = if rng.below(2) == 0 { 0 } else { rng.below(5) as usize };
            out.push(if len == 0 { Single(at) } else { Multiple(at, at + len) });
            at += len + 1 + rng.below(4) as usize;
        }
        out
    }

    fn run(seed: u64, set_release: bool) {
        let mut rng = Rng(seed);
        let keys: Vec<Valuation> = (0..5).map(|k| vec![Int(k)]).collect();
        let mut walked: Store = HashMap::default();
        let mut indexed: Store = HashMap::default();
        let mut stats = RelationalStateCleaner::init(0.5, 0.1);
        let mut parked = ParkedAlphas::new(set_release);
        let mut live: Vec<(usize, usize)> = vec![(0, MAX)];
        let steps = 30 + rng.below(30);
        for step in 0..=steps {
            let ctx = format!("seed {seed} set_release={set_release} step {step} live {live:?}");
            if step == steps {
                live.clear();
            } else if step > 0 {
                for _ in 0..1 + rng.below(2) {
                    advance_live(&mut rng, &mut live);
                }
            }
            let frontier = frontier_of(&live);
            let settled_set = settled_set_of(frontier.borrow());
            let info = if set_release {
                BetaFrontierInfo::Elapsed(&settled_set)
            } else {
                beta_frontier_to_info(frontier.borrow().scalar())
            };
            // alphas arrive
            let tail = live.last().map_or(0, |&(lo, _)| lo);
            for _ in 0..rng.below(4) {
                let key = keys[rng.below(keys.len() as u64) as usize].clone();
                let sats = alphas(&mut rng, tail);
                let mut a = Released::new();
                let mut b = Released::new();
                let res = walked
                    .entry(key.clone())
                    .or_insert_with(init_anti_satisfaction_sequence_alpha)
                    .insert_alpha(sats.clone(), info);
                record(&mut a, &key, &res);
                let res = insert_into_alpha_stash(
                    key.clone(),
                    sats.clone(),
                    &mut indexed,
                    &mut stats,
                    Some(&mut parked),
                    info,
                );
                record(&mut b, &key, &res);
                assert_eq!(a, b, "{ctx}: insert of {sats:?} for {key:?}");
            }
            // the beta side advanced: the walk visits every key, the index
            // only the keys it has filed in the released ranges
            let prev_before = parked.prev_settled().to_vec();
            let advanced = parked.advance(&settled_set, frontier.borrow().scalar());
            let release_info = parked.release_info(&settled_set);
            let (mut a, mut b) = (Released::new(), Released::new());
            if advanced {
                for (key, alpha) in walked.iter_mut() {
                    let res = alpha.unpark_stashed_alphas(release_info);
                    if !res.is_empty() {
                        record(&mut a, key, &res);
                    }
                }
                parked.release(
                    &settled_set,
                    &mut indexed,
                    |key, _, res| record(&mut b, &key, &res),
                );
            }
            let ranges = parked.ranges().to_vec();
            assert_eq!(
                a, b,
                "{ctx}: released (walk, index), ranges {ranges:?}, settled {prev_before:?} -> {settled_set:?}"
            );
            // the same parked intervals, each filed at its start or kept for
            // a revisit that files it; after an advance none is settled (an
            // insert on the prefix path can park a settled time point, see
            // `ParkedAlphas::file_inserted`, and
            // a later insert's unpark can cut it before the advance)
            assert_eq!(walked.len(), indexed.len(), "{ctx}");
            for (key, alpha) in indexed.iter() {
                let mine = alpha.parked_starting_in(0, MAX);
                assert_eq!(mine, walked[key].parked_starting_in(0, MAX), "{ctx}: {key:?}");
                for interval in mine {
                    let (lo, hi) = interval.flatten();
                    assert!(
                        parked.index().is_filed(lo, key) || (!advanced && parked.index().is_revisited(lo, key)),
                        "{ctx}: {key:?} parked {lo}..={hi} not filed"
                    );
                    if !advanced {
                        continue;
                    }
                    let settled = if set_release {
                        settled_set.iter().any(|s| s.minimum_of() <= hi && lo <= s.maximum_of())
                    } else {
                        match parked.beta_frontier() {
                            BetaFrontierInfo::ElapsedUpTo(upto) => lo <= upto,
                            BetaFrontierInfo::AllElapsed => true,
                            _ => false,
                        }
                    };
                    assert!(!settled, "{ctx}: {key:?} parked {lo}..={hi} is settled");
                }
            }
            // the clean-up drops keys with nothing parked; their entries go stale
            if rng.below(5) == 0 {
                let gone: Vec<Valuation> = indexed
                    .iter()
                    .filter(|(_, alpha)| alpha.lowest_stashed_tp().is_none())
                    .map(|(key, _)| key.clone())
                    .collect();
                for key in gone {
                    indexed.remove(&key);
                    walked.remove(&key);
                }
            }
        }
        for (key, alpha) in indexed.iter() {
            assert!(alpha.lowest_stashed_tp().is_none(), "seed {seed}: {key:?} still parked at the end");
        }
        // every entry lies where something was still unsettled, so the last
        // change, which settles everything, takes them all
        assert_eq!(parked.index().len(), 0, "seed {seed} set_release={set_release}: entries left behind");
    }

    #[test]
    fn the_index_releases_what_the_walk_released() {
        for seed in 1..=600u64 {
            run(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15), true);
            run(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15), false);
        }
    }

    /// The case the earliest-parked filing of development misses: a region
    /// settles above a straggler and releases a key's later alpha while its
    /// alpha at the straggler stays parked; and an interval straddling the
    /// region is cut and filed anew above it.
    #[test]
    fn a_region_above_a_straggler_releases_the_later_alphas() {
        let mut stats = RelationalStateCleaner::init(0.5, 0.1);
        let mut parked = ParkedAlphas::new(true);
        let mut store: Store = HashMap::default();
        let (a, b) = (vec![Int(1)], vec![Int(2)]);
        let mut step = |live: &[(usize, usize)],
                        inserts: Vec<(Valuation, Vec<TransmissionRange>)>,
                        store: &mut Store|
         -> Released {
            let frontier = frontier_of(live);
            let settled_set = settled_set_of(frontier.borrow());
            let mut out = Released::new();
            for (key, sats) in inserts {
                let info = BetaFrontierInfo::Elapsed(&settled_set);
                let res = insert_into_alpha_stash(
                    key.clone(),
                    sats,
                    store,
                    &mut stats,
                    Some(&mut parked),
                    info,
                );
                record(&mut out, &key, &res);
            }
            if parked.advance(&settled_set, frontier.borrow().scalar()) {
                parked.release(
                    &settled_set,
                    store,
                    |key, _, res| record(&mut out, &key, &res),
                );
            }
            out
        };
        // a parks 3 and 8, b parks 4..=9; nothing is settled
        let out = step(
            &[(0, MAX)],
            vec![(a.clone(), vec![Single(3), Single(8)]), (b.clone(), vec![Multiple(4, 9)])],
            &mut store,
        );
        assert!(out.is_empty(), "{out:?}");
        // 3 is a straggler; 0..=2 and 4..=7 settle
        let out = step(&[(3, 3), (8, MAX)], vec![], &mut store);
        assert_eq!(out, BTreeMap::from([(b.clone(), (4..=7).collect())]));
        // the tail passes 8 and 9, the straggler stays
        let out = step(&[(3, 3), (10, MAX)], vec![], &mut store);
        assert_eq!(
            out,
            BTreeMap::from([(a.clone(), BTreeSet::from([8])), (b.clone(), (8..=9).collect())])
        );
        // the straggler settles
        let out = step(&[(10, MAX)], vec![], &mut store);
        assert_eq!(out, BTreeMap::from([(a.clone(), BTreeSet::from([3]))]));
        // a range followed by a later single time point, inserted between two
        // advances: its settled 10 and 11 go out at the insert, whatever order
        // the ranges came in
        let out = step(&[(12, 12), (14, MAX)], vec![], &mut store);
        assert!(out.is_empty(), "{out:?}");
        let out = step(
            &[(12, 12), (14, MAX)],
            vec![(a.clone(), vec![Multiple(10, 12), Single(15)])],
            &mut store,
        );
        assert_eq!(out, BTreeMap::from([(a.clone(), BTreeSet::from([10, 11]))]));
        let out = step(&[(12, 12), (15, MAX)], vec![], &mut store);
        assert!(out.is_empty(), "{out:?}");
        let out = step(&[(16, MAX)], vec![], &mut store);
        assert_eq!(out, BTreeMap::from([(a.clone(), BTreeSet::from([12, 15]))]));
    }

    /// A live island persists below the settled regions: tp 2 stays live until
    /// the end while the tail moves on one time point per step, and a fresh key
    /// parks an alpha at each new time point (as a single time point or, every
    /// third step, as a range reaching back to the island). Every alpha above
    /// the island is released when its own time point settles, as the walk
    /// releases it, and the index holds only the entries of what is still
    /// parked (the island and the newest key), however long the island lives.
    #[test]
    fn a_live_island_below_holds_back_nothing_above_it() {
        let mut stats = RelationalStateCleaner::init(0.5, 0.1);
        let mut parked = ParkedAlphas::new(true);
        let mut indexed: Store = HashMap::default();
        let mut walked: Store = HashMap::default();
        let island = vec![Int(-1)];
        const END: usize = 400;
        let mut island_released: Vec<usize> = Vec::new();
        for t in 2..=END {
            let live: Vec<(usize, usize)> = match t {
                2 => vec![(2, MAX)],
                END => vec![],
                _ => vec![(2, 2), (t, MAX)],
            };
            let frontier = frontier_of(&live);
            let settled_set = settled_set_of(frontier.borrow());
            let info = BetaFrontierInfo::Elapsed(&settled_set);
            let inserts: Vec<(Valuation, Vec<TransmissionRange>)> = if t == 2 {
                vec![(island.clone(), vec![Single(2)])]
            } else if t == END {
                vec![]
            } else if t % 3 == 0 {
                // 2..t-1 are settled or the island: only t parks
                vec![(vec![Int(t as i64)], vec![Multiple(3, t)])]
            } else {
                vec![(vec![Int(t as i64)], vec![Single(t)])]
            };
            let (mut a, mut b) = (Released::new(), Released::new());
            for (key, sats) in inserts {
                let res = walked
                    .entry(key.clone())
                    .or_insert_with(init_anti_satisfaction_sequence_alpha)
                    .insert_alpha(sats.clone(), info);
                record(&mut a, &key, &res);
                let res = insert_into_alpha_stash(
                    key.clone(),
                    sats,
                    &mut indexed,
                    &mut stats,
                    Some(&mut parked),
                    info,
                );
                record(&mut b, &key, &res);
            }
            if parked.advance(&settled_set, frontier.borrow().scalar()) {
                for (key, alpha) in walked.iter_mut() {
                    record(&mut a, key, &alpha.unpark_stashed_alphas(info));
                }
                parked.release(
                    &settled_set,
                    &mut indexed,
                    |key, _, res| record(&mut b, &key, &res),
                );
            }
            assert_eq!(a, b, "step {t}: released (walk, index)");
            if let Some(tps) = b.get(&island) {
                island_released.extend(tps);
            }
            if t > 3 && t < END {
                // the key of t - 1 was released at its own time point
                let prev_key = vec![Int(t as i64 - 1)];
                assert_eq!(b.get(&prev_key), Some(&BTreeSet::from([t - 1])), "step {t}");
                // only the island and the newest key are parked and filed
                let parked_keys: Vec<&Valuation> = indexed
                    .iter()
                    .filter(|(_, alpha)| alpha.lowest_stashed_tp().is_some())
                    .map(|(key, _)| key)
                    .collect();
                assert_eq!(parked_keys.len(), 2, "step {t}: {parked_keys:?}");
                assert!(parked.index().is_filed(2, &island) && parked.index().is_filed(t, &vec![Int(t as i64)]), "step {t}");
                assert_eq!(parked.index().len(), 2, "step {t}: index entries");
            }
        }
        // the island settles last and releases its own alpha
        assert_eq!(island_released, vec![2]);
        assert_eq!(parked.index().len(), 0);
    }
}
