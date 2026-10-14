use crate::types::FrontierScalar;
use timely::progress::frontier::AntichainRef;
use crate::types::Intervals;
use crate::types::Intervals::{Interval, Literal};
use crate::building_blocks::state_cleaner_data_structures::relational_state_cleaner::RelationalStateCleaner;
use crate::dataflow_constructor::dataflow_constructor::{MonitorStream, TimeStream};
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
use crate::operators::non_temporal_shared_functions::split_keys;
use crate::operators::relational::relational_operators::JoinWithSide::{Lhs, Rhs};
use crate::parser::formula_syntax_tree::Constant;
use crate::types::TDataTime::{TimePoint, Top};
use crate::types::TransmissionRange::Single;
use crate::types::{
    flatten_transmission_ranges, OperatorOptions, TDataTime, TransmissionRange, Valuation,
};
use std::cmp::min;
use std::collections::hash_map::Entry;
use crate::building_blocks::fast_hash::{FastMap as HashMap, FastSet as HashSet};
use crate::building_blocks::progress_data_structures::tp_notifier::StampNotifier;
use timely::dataflow::channels::pact::Pipeline;
use timely::dataflow::operators::{FrontierNotificator, Operator};
use timely::progress::{Antichain, Timestamp};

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

    fn anti_join_equal_attrs(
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

    /// LETPAST twin; see `anti_join_let_past`.
    fn anti_join_equal_attrs_let_past(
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

    /// LETPAST twin; see `anti_join_let_past`. A cross product parks nothing,
    /// so the domain bound is the whole of what it needs.
    fn cross_product_let_past(
        self,
        rhs_stream: MonitorStream<'scope, T>,
        time_stream: TimeStream<'scope, T>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
    ) -> (Vec<String>, MonitorStream<'scope, T>);
}

/// The highest time-point the trace can still contain, or `None` while the
/// domain is still open.
///
/// The bound has to come from the TIME input. A data-derived one terminates
/// too, but it caps far too early: a frontier legitimately runs ahead of every
/// message delivered, so the operator stops publishing while alphas are still
/// parked (measured with `rel_max_tp` standing in as the bound: 2 verdicts
/// survived where the ratcheting run produced 92). The time input cannot fire
/// early by construction -- while any element of its frontier is OPEN the
/// domain may still grow, the answer is `None`, and nothing is capped.
///
/// It is also the only NON-CIRCULAR authority available inside a LETPAST
/// cycle. A feedback edge's floor is this operator's own published capability
/// coming back through `connect_loop` raised by the guard's `By(1)`: publish
/// `open(c)`, receive `open(c+1)`. Reading that as evidence makes the owed tail
/// chase itself one time-point per activation without bound -- 2.9M `SETTLED`
/// lines on a 24-time-point trace, with every verdict still correct.
///
/// A claim lying wholly above the ceiling is vacuous: the time input is the
/// sole authority on which time-points exist, and a relational operator only
/// emits at time-points carrying data. Dropping such a claim loses nothing and
/// breaks the recurrence. `Top` carries no bounds and so contributes nothing,
/// matching `SettledCut::from_frontier`'s treatment of it.
fn time_domain_ceiling(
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

/// The owed set of an off-cycle two-input relational operator (`anti_join`,
/// `anti_join_equal_attrs`, `cross_product`): every time-point it may still
/// emit for, published as the last statement of an activation.
///
/// A relational operator has no window, so this is the formal rule
/// `compl_set (AntiJoin a b) = compl_set a INTER compl_set b` read as live
/// sets: whatever either input still holds. Below the lowest open tail that is
/// the gaps between the settled regions of `SettledCut::from_frontiers`, plus
/// one open element at the tail. It is empty once both inputs have drained.
///
/// WITHOUT AN OPEN TAIL (end of input, or at several workers while messages
/// are still in flight after it) the open element is not a live tail but the
/// `eos` fallback: the operator's highest delivered stamp (anti-joins) or
/// emitted time-point (cross product), plus one. Every island at or above it
/// is folded into it, and `eos` can lie BELOW the open element the capability
/// set already holds, since it only counts what has been delivered. At the
/// transition the set is the previous activation's gaps plus
/// `open(previous tail)`; `downgrade_owed_hulls` clips `open(eos)` to the one
/// held element that covers its top, the open one, and the islands between
/// `eos` and that element, held until then under their own bounded elements,
/// lose their claim although an input still holds them. Example (t11_rand,
/// `A AND NOT B`, 4 workers): eos 293, rhs islands {293, 294, 297..299}, caps
/// {[293,294], open(296)} became {open(296)}. A later unpark or arrival at 293
/// then has no capability; `emit_cover_partitioned` relabels it upward (the
/// waiver), and a consumer behind an exchange can settle and clean 293 before
/// the relabelled batch arrives: `EXISTS x0. EXISTS x1. (A(x0,x1) AND NOT
/// B(x0,x1))` printed a verdict twice.
///
/// So without a tail every maximal run of input islands at or above the open
/// element is claimed as an element of its own; the runs below it already are
/// the gaps. Each run lies inside one element the set holds, because input
/// frontiers only shrink and the previous activation claimed every maximal run
/// of the then live set (or covered it with its open element), so the clip
/// keeps it whole. With a tail nothing changes: the islands above it are
/// inside `open(tail)`, which the held open element always hosts, because a
/// tail never returns once gone and the lowest tail only rises.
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

            move |(lhs_input, lhs_frontier), (rhs_input, rhs_frontier), output| {
                lhs_input.for_each_time(|time, data| {
                    for (lhs_key, ranges) in data.flat_map(|d| d.drain(..)) {
                        let (key, non_key) = split_keys(lhs_key.clone(), &lhs_key_indices);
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

                if let Some(tp) = lhs_state_cleaner.highest_tp_to_clean_up(vec![
                    lhs_frontier.frontier().scalar(),
                    rhs_frontier.frontier().scalar(),
                ]) {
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
                        let (key, non_key) = split_keys(rhs_key.clone(), &rhs_key_indices);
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

                if let Some(tp) = rhs_state_cleaner.highest_tp_to_clean_up(vec![
                    lhs_frontier.frontier().scalar(),
                    rhs_frontier.frontier().scalar(),
                ]) {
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
                move |(lhs_input, lhs_frontier), (rhs_input, rhs_frontier), output| {
                    lhs_input.for_each_time(|time, data| {
                        for (key, sats) in data.flat_map(|d| d.drain(..)) {
                            //println!("\n\nLHS key {key:?}");
                            let tmp_res = lhs_stash
                                .entry(key.clone())
                                .or_insert_with(|| init_satisfaction_sequence())
                                .insert(sats);
                            let mut join_res =
                                join_with_stash_equal_key(key, tmp_res, &mut rhs_stash);
                            if !join_res.is_empty() {
                                output.session(&time).give_container(&mut join_res);
                            }
                        }
                        lhs_state_cleaner.register_time(time.time().clone());
                    });

                    if let Some(tp) = lhs_state_cleaner.highest_tp_to_clean_up(vec![
                        lhs_frontier.frontier().scalar(),
                        rhs_frontier.frontier().scalar(),
                    ]) {
                        lhs_stash.retain(|_, inner| {
                            CleanUp::Keep == inner.clean_up_to(tp, &mut lhs_state_cleaner)
                        });
                        lhs_state_cleaner.dynamic_adapting();
                    }

                    rhs_input.for_each_time(|time, data| {
                        for (key, sats) in data.flat_map(|d| d.drain(..)) {
                            //println!("\n\nRHS key {key:?}");
                            let tmp_res = rhs_stash
                                .entry(key.clone())
                                .or_insert_with(|| init_satisfaction_sequence())
                                .insert(sats);
                            let mut join_res =
                                join_with_stash_equal_key(key, tmp_res, &mut lhs_stash);
                            if !join_res.is_empty() {
                                output.session(&time).give_container(&mut join_res);
                            }
                        }
                        rhs_state_cleaner.register_time(time.time().clone());
                    });

                    if let Some(tp) = rhs_state_cleaner.highest_tp_to_clean_up(vec![
                        lhs_frontier.frontier().scalar(),
                        rhs_frontier.frontier().scalar(),
                    ]) {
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
        let mut stash: HashMap<Valuation, Box<dyn SatisfactionSequence>> =
            HashMap::with_capacity_and_hasher(8, Default::default());

        let output_stream =
            self.binary_frontier(rhs_stream, Pipeline, Pipeline, "Union", |_, _| {
                let mut state_cleaner = RelationalStateCleaner::init(
                    option.get_relational_clean_up(),
                    option.get_clean_up_step(),
                );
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
                            let ordered_tuple = reorder_attributes(tuple, &rhs_key_indices);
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

                    if let Some(tp) = state_cleaner.highest_tp_to_clean_up(vec![
                        lhs_frontier.frontier().scalar(),
                        rhs_frontier.frontier().scalar(),
                    ]) {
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

                    if let Some(tp) = state_cleaner.highest_tp_to_clean_up(vec![
                        lhs_frontier.frontier().scalar(),
                        rhs_frontier.frontier().scalar(),
                    ]) {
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

        let mut alpha_stash: HashMap<Valuation, Box<dyn AntiSatisfactionSequenceAlpha>> =
            HashMap::default();
        let mut beta_stash: HashMap<Valuation, Box<dyn AntiSatisfactionSequenceBeta>> =
            HashMap::default();

        let top_chain = Antichain::from_elem(Top);
        let mut beta_frontier = NoneElapsed;
        let set_release = option.get_settled_set_release();
        let mut prev_settled: Vec<Intervals> = Vec::new();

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

                let mut caps = timely::dataflow::operators::CapabilitySet::from_elem(capability);
                let mut rel_max_tp: Option<usize> = None;
                let lhs_idx = lhs_key_indices.clone();

                let is_sorted = rhs_key_indices.is_sorted();
                let rhs_indices = rhs_key_indices.clone();
                let splitter: Box<dyn Fn(&Valuation, &Vec<usize>) -> Valuation> = if is_sorted {
                    Box::new(|val: &Valuation, indices: &Vec<usize>| {
                        split_keys(val.clone(), indices).0
                    })
                } else {
                    Box::new(move |val: &Valuation, indices: &Vec<usize>| {
                        let k = split_keys(val.clone(), indices).0;
                        scatter_attributes(k, &rhs_indices)
                    })
                };

                move |(lhs_input, lhs_frontier), (rhs_input, rhs_frontier), output| {
                    // The settled set is the COMPLEMENT of the frontier, so it
                    // carries the gaps that `scalar()` throws away.
                    let settled_set: Vec<Intervals> = if set_release {
                        settled_set_of(rhs_frontier.frontier())
                    } else {
                        Vec::new()
                    };
                    let tmp_beta_frontier = if set_release {
                        BetaFrontierInfo::Elapsed(&settled_set)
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
                                tmp_beta_frontier,
                            );
                            if tmp_res.is_empty() {
                                continue;
                            }

                            let beta_key = splitter(&tuple, &lhs_idx);
                            if let Some(anti_sats_beta) = beta_stash.get_mut(&beta_key) {
                                let join_res = anti_sats_beta.anti_join(tmp_res);
                                if !join_res.is_empty() {
                                    for (emit_cap, mut part) in
                                crate::types::emit_cover_partitioned(&caps, vec![(tuple, join_res)])
                            {
                                output.session(&emit_cap).give_container(&mut part);
                            }
                                }
                            } else {
                                for (emit_cap, mut part) in
                                crate::types::emit_cover_partitioned(&caps, vec![(tuple, tmp_res)])
                            {
                                output.session(&emit_cap).give_container(&mut part);
                            }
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

                    let beta_advanced = if set_release {
                        let changed = settled_set != prev_settled;
                        if changed {
                            prev_settled = settled_set.clone();
                        }
                        changed
                    } else {
                        new_frontier(&mut beta_frontier, rhs_frontier.frontier().scalar())
                    };
                    if beta_advanced {
                        for (alpha_key, anti_sats_alpha) in alpha_stash.iter_mut() {
                            let tmp_res = anti_sats_alpha.unpark_stashed_alphas(if set_release {
                                BetaFrontierInfo::Elapsed(&settled_set)
                            } else {
                                beta_frontier
                            });
                            if tmp_res.is_empty() {
                                continue;
                            }
                            let beta_key = splitter(&alpha_key, &lhs_idx);
                            let join_res =
                                if let Some(anti_sats_beta) = beta_stash.get_mut(&beta_key) {
                                    anti_sats_beta.anti_join(tmp_res)
                                } else {
                                    tmp_res
                                };

                            if join_res.is_empty() {
                                continue;
                            }
                            for (emit_cap, mut part) in
                                crate::types::emit_cover_partitioned(&caps, vec![(alpha_key.clone(), join_res)])
                            {
                                output.session(&emit_cap).give_container(&mut part);
                            }
                        }
                    }

                    let lhs_opt = lhs_state_cleaner.highest_tp_to_clean_up(vec![
                        lhs_frontier.frontier().scalar(),
                        rhs_frontier.frontier().scalar(),
                    ]);
                    let rhs_opt = rhs_state_cleaner.highest_tp_to_clean_up(vec![
                        lhs_frontier.frontier().scalar(),
                        rhs_frontier.frontier().scalar(),
                    ]);
                    match (lhs_opt, rhs_opt) {
                        (Some(lhs_tp), Some(rhs_tp)) => {
                            let tp = min(lhs_tp, rhs_tp);
                            alpha_stash.retain(|_, inner| {
                                CleanUp::Keep == inner.clean_up_to(tp, &mut lhs_state_cleaner)
                            });
                            beta_stash.retain(|_, inner| {
                                CleanUp::Keep == inner.clean_up_to(tp, &mut rhs_state_cleaner)
                            });
                            lhs_state_cleaner.dynamic_adapting();
                            rhs_state_cleaner.dynamic_adapting();
                        }
                        _ => {}
                    }

                    notifier.for_each(&[&lhs_frontier, &rhs_frontier], |lo| {
                        rel_max_tp = Some(rel_max_tp.map_or(lo, |m: usize| m.max(lo)));
                    });

                    if [&lhs_frontier, &rhs_frontier]
                        .iter()
                        .all(|f| !f.less_equal(&Top) || f.frontier() == top_chain.borrow())
                    {
                        for (alpha_key, anti_sats_alpha) in alpha_stash.iter_mut() {
                            let tmp_res = anti_sats_alpha.unpark_stashed_alphas(if set_release {
                                BetaFrontierInfo::Elapsed(&settled_set)
                            } else {
                                beta_frontier
                            });
                            if tmp_res.is_empty() {
                                continue;
                            }

                            let beta_key = splitter(&alpha_key, &lhs_idx);
                            let join_res =
                                if let Some(anti_sats_beta) = beta_stash.get_mut(&beta_key) {
                                    anti_sats_beta.anti_join(tmp_res)
                                } else {
                                    tmp_res
                                };

                            if join_res.is_empty() {
                                continue;
                            }
                            for (emit_cap, mut part) in
                                crate::types::emit_cover_partitioned(&caps, vec![(alpha_key.clone(), join_res)])
                            {
                                output.session(&emit_cap).give_container(&mut part);
                            }
                        }
                    }

                    // Published as the LAST statement, so every emission above
                    // minted from the pre-downgrade set. With both inputs
                    // drained the owed set is empty and the capability set
                    // empties itself -- which is what replaces the `cap = None`
                    // latch.
                    let owed = relational_owed(
                        lhs_frontier.frontier(),
                        rhs_frontier.frontier(),
                        rel_max_tp.map_or(0, |m| m + 1),
                    );
                    crate::types::downgrade_owed_hulls(&mut caps, (owed, Vec::new()));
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
        let mut stash: HashMap<
            Valuation,
            (
                Box<dyn AntiSatisfactionSequenceAlpha>,
                Box<dyn AntiSatisfactionSequenceBeta>,
            ),
        > = HashMap::default();
        let top_chain = Antichain::from_elem(Top);
        let mut beta_frontier = NoneElapsed;
        // Pilot: release against the settled SET instead of the prefix. Sound only
        // where the negated side's payload is covered by its stamp, which holds for
        // a base predicate (the source emits `Single(tp)` under `TimePoint(tp)`, and
        // `distribute` preserves both). `prev_settled` replaces `new_frontier`'s
        // scalar monotonicity check: the set is not totally ordered, so "did it
        // advance" becomes "did it change".
        let set_release = option.get_settled_set_release();
        let mut prev_settled: Vec<Intervals> = Vec::new();

        let output_stream = self.binary_frontier(
            rhs_stream,
            Pipeline,
            Pipeline,
            "Anti Join",
            move |capability, _| {
                // See `anti_join`: no capability per request.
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
                let mut rel_max_tp: Option<usize> = None;

                move |(lhs_input, lhs_frontier), (rhs_input, rhs_frontier), output| {
                    // The settled set is the COMPLEMENT of the frontier, so it
                    // carries the gaps that `scalar()` throws away.
                    let settled_set: Vec<Intervals> = if set_release {
                        settled_set_of(rhs_frontier.frontier())
                    } else {
                        Vec::new()
                    };
                    let tmp_beta_frontier = if set_release {
                        BetaFrontierInfo::Elapsed(&settled_set)
                    } else {
                        beta_frontier_to_info(rhs_frontier.frontier().scalar())
                    };
                    lhs_input.for_each_time(|time, data| {
                        for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                            let (alpha, beta) = stash.entry(tuple.clone()).or_insert_with(|| {
                                (
                                    init_anti_satisfaction_sequence_alpha(),
                                    init_anti_satisfaction_sequence_beta(),
                                )
                            });
                            let (old_min, old_max, old_n) = alpha.min_max_len();
                            let tmp_res = alpha.insert_alpha(sats, tmp_beta_frontier);
                            let (new_min, new_max, new_n) = alpha.min_max_len();
                            lhs_state_cleaner
                                .update_range(old_min, old_max, new_min, new_max, old_n, new_n);
                            if tmp_res.is_empty() {
                                continue;
                            }

                            let join_res = beta.anti_join(tmp_res);
                            if !join_res.is_empty() {
                                for (emit_cap, mut part) in
                                    crate::types::emit_cover_partitioned(&caps, vec![(tuple, join_res)])
                                {
                                    output.session(&emit_cap).give_container(&mut part);
                                }
                            }
                        }

                        lhs_state_cleaner.register_time(time.time().clone());
                        notificator.notify_at(time.time());
                    });

                    rhs_input.for_each_time(|time, data| {
                        for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                            let (_, beta) = stash.entry(tuple.clone()).or_insert_with(|| {
                                (
                                    init_anti_satisfaction_sequence_alpha(),
                                    init_anti_satisfaction_sequence_beta(),
                                )
                            });
                            let (old_min, old_max, old_n) = beta.min_max_len();
                            let _ = beta.insert_beta(sats);
                            let (new_min, new_max, new_n) = beta.min_max_len();
                            rhs_state_cleaner
                                .update_range(old_min, old_max, new_min, new_max, old_n, new_n);
                        }

                        rhs_state_cleaner.register_time(time.time().clone());
                        notificator.notify_at(time.time());
                    });

                    let beta_advanced = if set_release {
                        let changed = settled_set != prev_settled;
                        if changed {
                            prev_settled = settled_set.clone();
                        }
                        changed
                    } else {
                        new_frontier(&mut beta_frontier, rhs_frontier.frontier().scalar())
                    };
                    if beta_advanced {
                        for (alpha_key, (alpha, beta)) in stash.iter_mut() {
                            let tmp_res = alpha.unpark_stashed_alphas(if set_release {
                                BetaFrontierInfo::Elapsed(&settled_set)
                            } else {
                                beta_frontier
                            });
                            if tmp_res.is_empty() {
                                continue;
                            }

                            let join_res = beta.anti_join(tmp_res);
                            if !join_res.is_empty() {
                                for (emit_cap, mut part) in
                                    crate::types::emit_cover_partitioned(&caps, vec![(alpha_key.clone(), join_res)])
                                {
                                    output.session(&emit_cap).give_container(&mut part);
                                }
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
                    let lhs_opt = lhs_state_cleaner.highest_tp_to_clean_up(vec![
                        lhs_frontier.frontier().scalar(),
                        rhs_frontier.frontier().scalar(),
                    ]);
                    let rhs_opt = rhs_state_cleaner.highest_tp_to_clean_up(vec![
                        lhs_frontier.frontier().scalar(),
                        rhs_frontier.frontier().scalar(),
                    ]);
                    match (lhs_opt, rhs_opt) {
                        (Some(lhs_tp), Some(rhs_tp)) => {
                            let tp = min(lhs_tp, rhs_tp);
                            stash.retain(|_, (alpha, beta)| {
                                let alpha_keep = alpha.clean_up_to(tp, &mut lhs_state_cleaner);
                                let beta_keep = beta.clean_up_to(tp, &mut rhs_state_cleaner);
                                !(alpha_keep == CleanUp::CleanUp && beta_keep == CleanUp::CleanUp)
                            });
                            lhs_state_cleaner.dynamic_adapting();
                            rhs_state_cleaner.dynamic_adapting();
                        }
                        _ => {}
                    }

                    notificator.for_each(&[&lhs_frontier, &rhs_frontier], |lo| {
                        rel_max_tp = Some(rel_max_tp.map_or(lo, |m: usize| m.max(lo)));
                    });

                    if [&lhs_frontier, &rhs_frontier]
                        .iter()
                        .all(|f| !f.less_equal(&Top) || f.frontier() == top_chain.borrow())
                    {
                        for (alpha_key, (alpha, beta)) in stash.iter_mut() {
                            let tmp_res = alpha.unpark_stashed_alphas(if set_release {
                                BetaFrontierInfo::Elapsed(&settled_set)
                            } else {
                                beta_frontier
                            });
                            if tmp_res.is_empty() {
                                continue;
                            }

                            let join_res = beta.anti_join(tmp_res);
                            if !join_res.is_empty() {
                                for (emit_cap, mut part) in
                                    crate::types::emit_cover_partitioned(&caps, vec![(alpha_key.clone(), join_res)])
                                {
                                    output.session(&emit_cap).give_container(&mut part);
                                }
                            }
                        }

                    }

                    // Owed = complement of the settled INTERSECTION (see
                    // `relational_owed`); last statement, so every emission
                    // above minted from the pre-downgrade set.
                    let owed = relational_owed(
                        lhs_frontier.frontier(),
                        rhs_frontier.frontier(),
                        rel_max_tp.map_or(0, |m| m + 1),
                    );
                    crate::types::downgrade_owed_hulls(&mut caps, (owed, Vec::new()));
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

        let mut lhs_stash: HashMap<usize, HashSet<Valuation>> = HashMap::default();
        let mut rhs_stash: HashMap<usize, HashSet<Valuation>> = HashMap::default();

        let mut results: HashMap<Valuation, Vec<TransmissionRange>> = HashMap::with_capacity_and_hasher(8, Default::default());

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
                let mut cp_max_tp: Option<usize> = None;
                move |(lhs_input, _lhs_frontier), (rhs_input, _rhs_frontier), output| {
                    lhs_input.for_each_time(|_time, data| {
                        for (lhs_key, ranges) in data.flat_map(|d| d.drain(..)) {
                            for tp in flatten_transmission_ranges(ranges) {
                                if lhs_stash
                                    .entry(tp)
                                    .or_insert_with(|| HashSet::default())
                                    .insert(lhs_key.clone())
                                {
                                    if let Some(rhs_vals) = rhs_stash.get(&tp) {
                                        let mut res = Vec::with_capacity(rhs_vals.len());
                                        for rhs in rhs_vals {
                                            let mut x = lhs_key.clone();
                                            x.append(&mut rhs.clone());
                                            res.push(x)
                                        }

                                        relational_ranges_to_result_unsorted_unmerged(
                                            res,
                                            tp,
                                            &mut results,
                                        );
                                    }
                                }
                            }
                        }

                    });

                    rhs_input.for_each_time(|_time, data| {
                        for (rhs_key, ranges) in data.flat_map(|d| d.drain(..)) {
                            for tp in flatten_transmission_ranges(ranges) {
                                if rhs_stash
                                    .entry(tp)
                                    .or_insert_with(|| HashSet::default())
                                    .insert(rhs_key.clone())
                                {
                                    if let Some(lhs_vals) = lhs_stash.get(&tp) {
                                        let mut res = Vec::with_capacity(lhs_vals.len());
                                        for lhs in lhs_vals {
                                            let mut x = lhs.clone();
                                            x.append(&mut rhs_key.clone());
                                            res.push(x)
                                        }
                                        relational_ranges_to_result_unsorted_unmerged(
                                            res,
                                            tp,
                                            &mut results,
                                        );
                                    }
                                }
                            }
                        }
                    });

                    // drain results use cap
                    if !results.is_empty() {
                        rational_sorted_merged_ranges(&mut results);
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
                            .map(|(tup, data)| (tup, data))
                            .collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                        cp_max_tp = Some(cp_max_tp.map_or(highest_tp, |m: usize| m.max(highest_tp)));
                        // PARTITIONED, not a single cover. Once the owed set
                        // below has gaps, a batch spanning [lowest, highest]
                        // can straddle one, and `emit_cover_from_set` would
                        // then clamp it under the tail -- relabelling the batch
                        // and detaching its time from its contents, the defect
                        // that broke `prev`. `lowest_tp`/`highest_tp` are kept
                        // only for the emptiness assert.
                        let _ = (lowest_tp, highest_tp);
                        if caps.is_empty() {
                            debug_assert!(false, "cross_product: emission from an empty owed set");
                        }
                        for (emit_cap, mut part) in
                            crate::types::emit_cover_partitioned(&caps, send_result)
                        {
                            output.session(&emit_cap).give_container(&mut part);
                        }
                    }

                    // GC: an entry at time-point tp is only read, or dedup-written,
                    // by messages whose payload contains tp, and a message's timely
                    // time is the minimum tp of its payload. Once both input
                    // frontiers have passed `bound`, no message can carry any
                    // tp < bound, so entries strictly below it are dead. Entries at
                    // exactly the frontier stay: data at that time can still arrive.
                    let frontier_bound = match (
                        _lhs_frontier.frontier().scalar(),
                        _rhs_frontier.frontier().scalar(),
                    ) {
                        (Some(TimePoint(lhs_tp)), Some(TimePoint(rhs_tp))) => {
                            Some(min(lhs_tp, rhs_tp))
                        }
                        _ => None,
                    };
                    if let Some(bound) = frontier_bound {
                        if bound > cleaned_up_to {
                            lhs_stash.retain(|stash_tp, _| *stash_tp >= bound);
                            rhs_stash.retain(|stash_tp, _| *stash_tp >= bound);
                            cleaned_up_to = bound;
                        }
                    }

                    // Last statement on purpose: every emission above minted
                    // from the pre-downgrade set.
                    // Owed = complement of the settled INTERSECTION of both
                    // inputs, the same rule as the anti-joins
                    // (`compl_set (Join a b) = compl_set a INTER compl_set b`;
                    // a cross product is a join on no shared variables); see
                    // `relational_owed`.
                    let owed = relational_owed(
                        _lhs_frontier.frontier(),
                        _rhs_frontier.frontier(),
                        cp_max_tp.map_or(0, |m| m + 1),
                    );
                    crate::types::downgrade_owed_hulls(&mut caps, (owed, Vec::new()));
                }
            },
        );

        (new_attrs, output_stream)
    }
    /// LETPAST twin of `cross_product`; see `anti_join_let_past`. The only
    /// difference is the time input and the domain bound it carries: a cross
    /// product parks nothing, so the bound is the whole of what it needs to
    /// stop the owed-tail ratchet.
    fn cross_product_let_past(
        self,
        rhs_stream: MonitorStream<'scope, TDataTime>,
        time_stream: TimeStream<'scope, TDataTime>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
    ) -> (Vec<String>, MonitorStream<'scope, TDataTime>) {
        let mut new_attrs = lhs_attrs.clone();
        new_attrs.append(&mut rhs_attrs.clone());

        let mut lhs_stash: HashMap<usize, HashSet<Valuation>> = HashMap::default();
        let mut rhs_stash: HashMap<usize, HashSet<Valuation>> = HashMap::default();

        let mut results: HashMap<Valuation, Vec<TransmissionRange>> = HashMap::with_capacity_and_hasher(8, Default::default());

        let output_stream = self.past_ternary_frontier(
            rhs_stream,
            time_stream,
            Pipeline,
            Pipeline,
            Pipeline,
            "Cartesian Product",
            crate::types::TpOffset::By(0),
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
                let mut cp_max_tp: Option<usize> = None;
                // Highest time-point DELIVERED on the time input.
                let mut highest_time_tp: Option<usize> = None;
                move |(time_input, time_frontier),
                      (lhs_input, _lhs_frontier),
                      (rhs_input, _rhs_frontier),
                      output| {
                    // The domain bound. Drained every activation so the time
                    // frontier keeps advancing; the timestamps are irrelevant
                    // here, only WHICH time-points exist.
                    time_input.for_each_time(|time, data| {
                        if let Some((tp, _)) = time.time().bounds() {
                            highest_time_tp =
                                Some(highest_time_tp.map_or(tp, |m: usize| m.max(tp)));
                        }
                        for _ in data.flat_map(|d| d.drain(..)) {}
                    });
                    lhs_input.for_each_time(|_time, data| {
                        for (lhs_key, ranges) in data.flat_map(|d| d.drain(..)) {
                            for tp in flatten_transmission_ranges(ranges) {
                                if lhs_stash
                                    .entry(tp)
                                    .or_insert_with(|| HashSet::default())
                                    .insert(lhs_key.clone())
                                {
                                    if let Some(rhs_vals) = rhs_stash.get(&tp) {
                                        let mut res = Vec::with_capacity(rhs_vals.len());
                                        for rhs in rhs_vals {
                                            let mut x = lhs_key.clone();
                                            x.append(&mut rhs.clone());
                                            res.push(x)
                                        }

                                        relational_ranges_to_result_unsorted_unmerged(
                                            res,
                                            tp,
                                            &mut results,
                                        );
                                    }
                                }
                            }
                        }

                    });

                    rhs_input.for_each_time(|_time, data| {
                        for (rhs_key, ranges) in data.flat_map(|d| d.drain(..)) {
                            for tp in flatten_transmission_ranges(ranges) {
                                if rhs_stash
                                    .entry(tp)
                                    .or_insert_with(|| HashSet::default())
                                    .insert(rhs_key.clone())
                                {
                                    if let Some(lhs_vals) = lhs_stash.get(&tp) {
                                        let mut res = Vec::with_capacity(lhs_vals.len());
                                        for lhs in lhs_vals {
                                            let mut x = lhs.clone();
                                            x.append(&mut rhs_key.clone());
                                            res.push(x)
                                        }
                                        relational_ranges_to_result_unsorted_unmerged(
                                            res,
                                            tp,
                                            &mut results,
                                        );
                                    }
                                }
                            }
                        }
                    });

                    // drain results use cap
                    if !results.is_empty() {
                        rational_sorted_merged_ranges(&mut results);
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
                            .map(|(tup, data)| (tup, data))
                            .collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                        cp_max_tp = Some(cp_max_tp.map_or(highest_tp, |m: usize| m.max(highest_tp)));
                        // PARTITIONED, not a single cover. Once the owed set
                        // below has gaps, a batch spanning [lowest, highest]
                        // can straddle one, and `emit_cover_from_set` would
                        // then clamp it under the tail -- relabelling the batch
                        // and detaching its time from its contents, the defect
                        // that broke `prev`. `lowest_tp`/`highest_tp` are kept
                        // only for the emptiness assert.
                        let _ = (lowest_tp, highest_tp);
                        if caps.is_empty() {
                            debug_assert!(false, "cross_product: emission from an empty owed set");
                        }
                        for (emit_cap, mut part) in
                            crate::types::emit_cover_partitioned(&caps, send_result)
                        {
                            output.session(&emit_cap).give_container(&mut part);
                        }
                    }

                    // GC: an entry at time-point tp is only read, or dedup-written,
                    // by messages whose payload contains tp, and a message's timely
                    // time is the minimum tp of its payload. Once both input
                    // frontiers have passed `bound`, no message can carry any
                    // tp < bound, so entries strictly below it are dead. Entries at
                    // exactly the frontier stay: data at that time can still arrive.
                    let frontier_bound = match (
                        _lhs_frontier.frontier().scalar(),
                        _rhs_frontier.frontier().scalar(),
                    ) {
                        (Some(TimePoint(lhs_tp)), Some(TimePoint(rhs_tp))) => {
                            Some(min(lhs_tp, rhs_tp))
                        }
                        _ => None,
                    };
                    if let Some(bound) = frontier_bound {
                        if bound > cleaned_up_to {
                            lhs_stash.retain(|stash_tp, _| *stash_tp >= bound);
                            rhs_stash.retain(|stash_tp, _| *stash_tp >= bound);
                            cleaned_up_to = bound;
                        }
                    }

                    // Last statement on purpose: every emission above minted
                    // from the pre-downgrade set.
                    // Owed = complement of the settled INTERSECTION of both
                    // inputs, the same rule as the anti-joins
                    // (`compl_set (Join a b) = compl_set a INTER compl_set b`;
                    // a cross product is a join on no shared variables).
                    let rc = crate::types::SettledCut::from_frontiers(
                        &[_lhs_frontier.frontier(), _rhs_frontier.frontier()],
                        cp_max_tp.map_or(0, |m| m + 1),
                    );
                    let drained = _lhs_frontier.frontier().is_empty()
                        && _rhs_frontier.frontier().is_empty();
                    // Inside a LETPAST cycle a feedback input never drains --
                    // its floor is this operator's own published capability
                    // reflected back and raised by `By(1)` -- so `drained`
                    // alone leaves the tail chasing itself for ever. The time
                    // input is the non-circular authority that ends it.
                    let ceiling =
                        time_domain_ceiling(time_frontier.frontier(), highest_time_tp);
                    let owed = if drained {
                        Vec::new()
                    } else {
                        let mut o: Vec<TDataTime> = Vec::new();
                        let mut cursor = 0usize;
                        for (lo, hi) in rc.settled_regions() {
                            if lo > cursor {
                                // Only ever SHRINKS a claim, so it stays
                                // parentable; same clamp as `owed_hulls`.
                                let end = ceiling.map_or(lo - 1, |c| (lo - 1).min(c));
                                if cursor <= end {
                                    o.push(TDataTime::covering(cursor, end));
                                }
                            }
                            cursor = cursor.max(hi.saturating_add(1));
                        }
                        // STRICTLY greater; see `anti_join_let_past`.
                        if ceiling.map_or(true, |c| cursor <= c) {
                            o.push(TDataTime::open(cursor));
                        }
                        o
                    };
                    crate::types::downgrade_owed_hulls(&mut caps, (owed, Vec::new()));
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

        let mut alpha_stash: HashMap<Valuation, Box<dyn AntiSatisfactionSequenceAlpha>> =
            HashMap::default();
        let mut beta_stash: HashMap<Valuation, Box<dyn AntiSatisfactionSequenceBeta>> =
            HashMap::default();

        let top_chain = Antichain::from_elem(Top);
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
            crate::types::TpOffset::By(0),
            move |capability, _| {
                let mut lhs_state_cleaner = RelationalStateCleaner::init(
                    option.get_relational_clean_up(),
                    option.get_clean_up_step(),
                );
                let mut rhs_state_cleaner = RelationalStateCleaner::init(
                    option.get_relational_clean_up(),
                    option.get_clean_up_step(),
                );
                let mut notifier: FrontierNotificator<TDataTime> = FrontierNotificator::default();

                let mut caps = timely::dataflow::operators::CapabilitySet::from_elem(capability);
                let mut rel_max_tp: Option<usize> = None;
                // Highest time-point DELIVERED on the time input.
                let mut highest_time_tp: Option<usize> = None;
                let lhs_idx = lhs_key_indices.clone();

                let is_sorted = rhs_key_indices.is_sorted();
                let rhs_indices = rhs_key_indices.clone();
                let splitter: Box<dyn Fn(&Valuation, &Vec<usize>) -> Valuation> = if is_sorted {
                    Box::new(|val: &Valuation, indices: &Vec<usize>| {
                        split_keys(val.clone(), indices).0
                    })
                } else {
                    Box::new(move |val: &Valuation, indices: &Vec<usize>| {
                        let k = split_keys(val.clone(), indices).0;
                        scatter_attributes(k, &rhs_indices)
                    })
                };

                move |(time_input, time_frontier),
                      (lhs_input, lhs_frontier),
                      (rhs_input, rhs_frontier),
                      output| {
                    // The domain bound. Drained every activation so the time
                    // frontier keeps advancing; the timestamps are irrelevant
                    // here, only WHICH time-points exist.
                    time_input.for_each_time(|time, data| {
                        if let Some((tp, _)) = time.time().bounds() {
                            highest_time_tp =
                                Some(highest_time_tp.map_or(tp, |m: usize| m.max(tp)));
                        }
                        for _ in data.flat_map(|d| d.drain(..)) {}
                    });
                    // The settled set is the COMPLEMENT of the frontier, so it
                    // carries the gaps that `scalar()` throws away.
                    let settled_set: Vec<Intervals> = if set_release {
                        settled_set_of(rhs_frontier.frontier())
                    } else {
                        Vec::new()
                    };
                    let tmp_beta_frontier = if set_release {
                        BetaFrontierInfo::Elapsed(&settled_set)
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
                                tmp_beta_frontier,
                            );
                            if tmp_res.is_empty() {
                                continue;
                            }

                            let beta_key = splitter(&tuple, &lhs_idx);
                            if let Some(anti_sats_beta) = beta_stash.get_mut(&beta_key) {
                                let join_res = anti_sats_beta.anti_join(tmp_res);
                                if !join_res.is_empty() {
                                    for (emit_cap, mut part) in
                                crate::types::emit_cover_partitioned(&caps, vec![(tuple, join_res)])
                            {
                                output.session(&emit_cap).give_container(&mut part);
                            }
                                }
                            } else {
                                for (emit_cap, mut part) in
                                crate::types::emit_cover_partitioned(&caps, vec![(tuple, tmp_res)])
                            {
                                output.session(&emit_cap).give_container(&mut part);
                            }
                            }
                        }

                        notifier.notify_at(time.delayed(&time, 0));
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

                        notifier.notify_at(time.delayed(&time, 0));
                        rhs_state_cleaner.register_time(time.time().clone());
                    });

                    let beta_advanced = if set_release {
                        let changed = settled_set != prev_settled;
                        if changed {
                            prev_settled = settled_set.clone();
                        }
                        changed
                    } else {
                        new_frontier(&mut beta_frontier, rhs_frontier.frontier().scalar())
                    };
                    if beta_advanced {
                        for (alpha_key, anti_sats_alpha) in alpha_stash.iter_mut() {
                            let tmp_res = anti_sats_alpha.unpark_stashed_alphas(if set_release {
                                BetaFrontierInfo::Elapsed(&settled_set)
                            } else {
                                beta_frontier
                            });
                            if tmp_res.is_empty() {
                                continue;
                            }
                            let beta_key = splitter(&alpha_key, &lhs_idx);
                            let join_res =
                                if let Some(anti_sats_beta) = beta_stash.get_mut(&beta_key) {
                                    anti_sats_beta.anti_join(tmp_res)
                                } else {
                                    tmp_res
                                };

                            if join_res.is_empty() {
                                continue;
                            }
                            for (emit_cap, mut part) in
                                crate::types::emit_cover_partitioned(&caps, vec![(alpha_key.clone(), join_res)])
                            {
                                output.session(&emit_cap).give_container(&mut part);
                            }
                        }
                    }

                    let lhs_opt = lhs_state_cleaner.highest_tp_to_clean_up(vec![
                        lhs_frontier.frontier().scalar(),
                        rhs_frontier.frontier().scalar(),
                    ]);
                    let rhs_opt = rhs_state_cleaner.highest_tp_to_clean_up(vec![
                        lhs_frontier.frontier().scalar(),
                        rhs_frontier.frontier().scalar(),
                    ]);
                    match (lhs_opt, rhs_opt) {
                        (Some(lhs_tp), Some(rhs_tp)) => {
                            let tp = min(lhs_tp, rhs_tp);
                            alpha_stash.retain(|_, inner| {
                                CleanUp::Keep == inner.clean_up_to(tp, &mut lhs_state_cleaner)
                            });
                            beta_stash.retain(|_, inner| {
                                CleanUp::Keep == inner.clean_up_to(tp, &mut rhs_state_cleaner)
                            });
                            lhs_state_cleaner.dynamic_adapting();
                            rhs_state_cleaner.dynamic_adapting();
                        }
                        _ => {}
                    }

                    notifier.for_each(&[&lhs_frontier, &rhs_frontier], |time, _| {
                        if let Some((lo, _)) = time.time().bounds() {
                            rel_max_tp = Some(rel_max_tp.map_or(lo, |m: usize| m.max(lo)));
                        }
                    });

                    if [&lhs_frontier, &rhs_frontier]
                        .iter()
                        .all(|f| !f.less_equal(&Top) || f.frontier() == top_chain.borrow())
                    {
                        for (alpha_key, anti_sats_alpha) in alpha_stash.iter_mut() {
                            let tmp_res = anti_sats_alpha.unpark_stashed_alphas(if set_release {
                                BetaFrontierInfo::Elapsed(&settled_set)
                            } else {
                                beta_frontier
                            });
                            if tmp_res.is_empty() {
                                continue;
                            }

                            let beta_key = splitter(&alpha_key, &lhs_idx);
                            let join_res =
                                if let Some(anti_sats_beta) = beta_stash.get_mut(&beta_key) {
                                    anti_sats_beta.anti_join(tmp_res)
                                } else {
                                    tmp_res
                                };

                            if join_res.is_empty() {
                                continue;
                            }
                            for (emit_cap, mut part) in
                                crate::types::emit_cover_partitioned(&caps, vec![(alpha_key.clone(), join_res)])
                            {
                                output.session(&emit_cap).give_container(&mut part);
                            }
                        }
                    }

                    // Published as the LAST statement, so every emission above
                    // minted from the pre-downgrade set. With both inputs
                    // drained the regions cover everything, the complement is
                    // empty, and the set empties itself -- which is what
                    // replaces the `cap = None` latch.
                    let rc = crate::types::SettledCut::from_frontiers(
                        &[lhs_frontier.frontier(), rhs_frontier.frontier()],
                        rel_max_tp.map_or(0, |m| m + 1),
                    );
                    // LETPAST twin. The regions are UNCHANGED: a position is
                    // settled for an anti-join only when settled on BOTH
                    // inputs, so dropping the feedback input from the cut
                    // enlarges the settled set and over-claims (measured: one
                    // verdict lost against the oracle).
                    //
                    // What is added is an honest end-of-input signal. An
                    // off-cycle operand is non-circular: once it drains no
                    // further alpha can arrive and no further verdict is
                    // possible, whatever the loop edge still claims. The loop
                    // edge cannot serve, because its floor is this operator's
                    // own published capability reflected back through
                    // `connect_loop` and raised by the guard's `By(1)`:
                    // publish `open(c)`, receive `open(c+1)`. That ratchet
                    // needs no message -- 2.9M SETTLED lines on a 24-tp trace
                    // while every verdict stayed complete and correct.
                    let mut safe_fs = Vec::new();
                    let mut feedback_fs = Vec::new();
                    if option.get_lhs_on_cycle() {
                        feedback_fs.push(lhs_frontier.frontier());
                    } else {
                        safe_fs.push(lhs_frontier.frontier());
                    }
                    if option.get_rhs_on_cycle() {
                        feedback_fs.push(rhs_frontier.frontier());
                    } else {
                        safe_fs.push(rhs_frontier.frontier());
                    }
                    // A BOUNDED element on a feedback edge is a round still
                    // travelling; an OPEN one is our own declaration coming
                    // back. Parked alphas are what no frontier describes, so
                    // they gate teardown too. Only the ALPHA side can be
                    // concluded from: draining the negated side says nothing
                    // about termination when the loop feeds alpha, because
                    // more alphas keep arriving and each may still emit
                    // (measured: reverse delivery lost 30 verdicts that way).
                    // So require the emitting side to be off-cycle and drained.
                    //
                    // Quiescence is the FAST path, not the only one. It does
                    // not fire when the loop feeds alpha, and with both
                    // operands on the cycle `safe_fs` is empty so it cannot
                    // fire at all. Those two shapes are closed instead by the
                    // domain bound below, which needs no input to be drained.
                    let quiescent = !option.get_lhs_on_cycle()
                        && !safe_fs.is_empty()
                        && crate::types::settled_floor(safe_fs.iter().copied()).is_none()
                        && !feedback_fs.iter().any(|f| {
                            f.iter()
                                .filter_map(|el| el.bounds())
                                .any(|(_, hi)| hi != usize::MAX)
                        })
                        && alpha_stash
                            .values()
                            .filter_map(|a| a.lowest_stashed_tp())
                            .min()
                            .is_none();
                    let drained = lhs_frontier.frontier().is_empty()
                        && rhs_frontier.frontier().is_empty();
                    // The domain bound closes the two shapes quiescence
                    // cannot reach: the loop feeding the ALPHA side, and both
                    // operands on the cycle (where `safe_fs` is empty and
                    // quiescence can never fire at all).
                    let ceiling =
                        time_domain_ceiling(time_frontier.frontier(), highest_time_tp);
                    let owed = if drained || quiescent {
                        Vec::new()
                    } else {
                        let mut o: Vec<TDataTime> = Vec::new();
                        let mut cursor = 0usize;
                        for (lo, hi) in rc.settled_regions() {
                            if lo > cursor {
                                // The same clamp `owed_hulls` applies to a
                                // bounded claim: it only ever SHRINKS one, so
                                // a claim stays parentable.
                                let end = ceiling.map_or(lo - 1, |c| (lo - 1).min(c));
                                if cursor <= end {
                                    o.push(TDataTime::covering(cursor, end));
                                }
                            }
                            cursor = cursor.max(hi.saturating_add(1));
                        }
                        // STRICTLY greater, and that is load-bearing. At
                        // `cursor == ceiling` the tail is still published, so
                        // the reflection returns `open(ceiling + 1)` and the
                        // alphas at the last time-point keep a parent for one
                        // more round. `>=` here drops every verdict at that
                        // time-point, and drops it silently in release.
                        if ceiling.map_or(true, |c| cursor <= c) {
                            o.push(TDataTime::open(cursor));
                        }
                        o
                    };
                    crate::types::downgrade_owed_hulls(&mut caps, (owed, Vec::new()));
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
        let mut stash: HashMap<
            Valuation,
            (
                Box<dyn AntiSatisfactionSequenceAlpha>,
                Box<dyn AntiSatisfactionSequenceBeta>,
            ),
        > = HashMap::default();
        let top_chain = Antichain::from_elem(Top);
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
            crate::types::TpOffset::By(0),
            move |capability, _| {
                let mut notificator: FrontierNotificator<TDataTime> =
                    FrontierNotificator::default();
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
                let mut rel_max_tp: Option<usize> = None;
                // Highest time-point DELIVERED on the time input.
                let mut highest_time_tp: Option<usize> = None;

                move |(time_input, time_frontier),
                      (lhs_input, lhs_frontier),
                      (rhs_input, rhs_frontier),
                      output| {
                    // The domain bound. Drained every activation so the time
                    // frontier keeps advancing; the timestamps are irrelevant
                    // here, only WHICH time-points exist.
                    time_input.for_each_time(|time, data| {
                        if let Some((tp, _)) = time.time().bounds() {
                            highest_time_tp =
                                Some(highest_time_tp.map_or(tp, |m: usize| m.max(tp)));
                        }
                        for _ in data.flat_map(|d| d.drain(..)) {}
                    });
                    // The settled set is the COMPLEMENT of the frontier, so it
                    // carries the gaps that `scalar()` throws away.
                    let settled_set: Vec<Intervals> = if set_release {
                        settled_set_of(rhs_frontier.frontier())
                    } else {
                        Vec::new()
                    };
                    let tmp_beta_frontier = if set_release {
                        BetaFrontierInfo::Elapsed(&settled_set)
                    } else {
                        beta_frontier_to_info(rhs_frontier.frontier().scalar())
                    };
                    lhs_input.for_each_time(|time, data| {
                        for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                            let (alpha, beta) = stash.entry(tuple.clone()).or_insert_with(|| {
                                (
                                    init_anti_satisfaction_sequence_alpha(),
                                    init_anti_satisfaction_sequence_beta(),
                                )
                            });
                            let (old_min, old_max, old_n) = alpha.min_max_len();
                            let tmp_res = alpha.insert_alpha(sats, tmp_beta_frontier);
                            let (new_min, new_max, new_n) = alpha.min_max_len();
                            lhs_state_cleaner
                                .update_range(old_min, old_max, new_min, new_max, old_n, new_n);
                            if tmp_res.is_empty() {
                                continue;
                            }

                            let join_res = beta.anti_join(tmp_res);
                            if !join_res.is_empty() {
                                for (emit_cap, mut part) in
                                    crate::types::emit_cover_partitioned(&caps, vec![(tuple, join_res)])
                                {
                                    output.session(&emit_cap).give_container(&mut part);
                                }
                            }
                        }

                        lhs_state_cleaner.register_time(time.time().clone());
                        notificator.notify_at(time.delayed(&time.time(), 0));
                    });

                    rhs_input.for_each_time(|time, data| {
                        for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                            let (_, beta) = stash.entry(tuple.clone()).or_insert_with(|| {
                                (
                                    init_anti_satisfaction_sequence_alpha(),
                                    init_anti_satisfaction_sequence_beta(),
                                )
                            });
                            let (old_min, old_max, old_n) = beta.min_max_len();
                            let _ = beta.insert_beta(sats);
                            let (new_min, new_max, new_n) = beta.min_max_len();
                            rhs_state_cleaner
                                .update_range(old_min, old_max, new_min, new_max, old_n, new_n);
                        }

                        rhs_state_cleaner.register_time(time.time().clone());
                        notificator.notify_at(time.delayed(&time.time(), 0));
                    });

                    let beta_advanced = if set_release {
                        let changed = settled_set != prev_settled;
                        if changed {
                            prev_settled = settled_set.clone();
                        }
                        changed
                    } else {
                        new_frontier(&mut beta_frontier, rhs_frontier.frontier().scalar())
                    };
                    if beta_advanced {
                        for (alpha_key, (alpha, beta)) in stash.iter_mut() {
                            let tmp_res = alpha.unpark_stashed_alphas(if set_release {
                                BetaFrontierInfo::Elapsed(&settled_set)
                            } else {
                                beta_frontier
                            });
                            if tmp_res.is_empty() {
                                continue;
                            }

                            let join_res = beta.anti_join(tmp_res);
                            if !join_res.is_empty() {
                                for (emit_cap, mut part) in
                                    crate::types::emit_cover_partitioned(&caps, vec![(alpha_key.clone(), join_res)])
                                {
                                    output.session(&emit_cap).give_container(&mut part);
                                }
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
                    let lhs_opt = lhs_state_cleaner.highest_tp_to_clean_up(vec![
                        lhs_frontier.frontier().scalar(),
                        rhs_frontier.frontier().scalar(),
                    ]);
                    let rhs_opt = rhs_state_cleaner.highest_tp_to_clean_up(vec![
                        lhs_frontier.frontier().scalar(),
                        rhs_frontier.frontier().scalar(),
                    ]);
                    match (lhs_opt, rhs_opt) {
                        (Some(lhs_tp), Some(rhs_tp)) => {
                            let tp = min(lhs_tp, rhs_tp);
                            stash.retain(|_, (alpha, beta)| {
                                let alpha_keep = alpha.clean_up_to(tp, &mut lhs_state_cleaner);
                                let beta_keep = beta.clean_up_to(tp, &mut rhs_state_cleaner);
                                !(alpha_keep == CleanUp::CleanUp && beta_keep == CleanUp::CleanUp)
                            });
                            lhs_state_cleaner.dynamic_adapting();
                            rhs_state_cleaner.dynamic_adapting();
                        }
                        _ => {}
                    }

                    notificator.for_each(&[&lhs_frontier, &rhs_frontier], |time, _| {
                        if let Some((lo, _)) = time.time().bounds() {
                            rel_max_tp = Some(rel_max_tp.map_or(lo, |m: usize| m.max(lo)));
                        }
                    });

                    if [&lhs_frontier, &rhs_frontier]
                        .iter()
                        .all(|f| !f.less_equal(&Top) || f.frontier() == top_chain.borrow())
                    {
                        for (alpha_key, (alpha, beta)) in stash.iter_mut() {
                            let tmp_res = alpha.unpark_stashed_alphas(if set_release {
                                BetaFrontierInfo::Elapsed(&settled_set)
                            } else {
                                beta_frontier
                            });
                            if tmp_res.is_empty() {
                                continue;
                            }

                            let join_res = beta.anti_join(tmp_res);
                            if !join_res.is_empty() {
                                for (emit_cap, mut part) in
                                    crate::types::emit_cover_partitioned(&caps, vec![(alpha_key.clone(), join_res)])
                                {
                                    output.session(&emit_cap).give_container(&mut part);
                                }
                            }
                        }

                    }

                    // Owed = complement of the settled INTERSECTION; last
                    // statement, so every emission above minted from the
                    // pre-downgrade set.
                    let rc = crate::types::SettledCut::from_frontiers(
                        &[lhs_frontier.frontier(), rhs_frontier.frontier()],
                        rel_max_tp.map_or(0, |m| m + 1),
                    );
                    // LETPAST twin. The regions are UNCHANGED: a position is
                    // settled for an anti-join only when settled on BOTH
                    // inputs, so dropping the feedback input from the cut
                    // enlarges the settled set and over-claims (measured: one
                    // verdict lost against the oracle).
                    //
                    // What is added is an honest end-of-input signal. An
                    // off-cycle operand is non-circular: once it drains no
                    // further alpha can arrive and no further verdict is
                    // possible, whatever the loop edge still claims. The loop
                    // edge cannot serve, because its floor is this operator's
                    // own published capability reflected back through
                    // `connect_loop` and raised by the guard's `By(1)`:
                    // publish `open(c)`, receive `open(c+1)`. That ratchet
                    // needs no message -- 2.9M SETTLED lines on a 24-tp trace
                    // while every verdict stayed complete and correct.
                    let mut safe_fs = Vec::new();
                    let mut feedback_fs = Vec::new();
                    if option.get_lhs_on_cycle() {
                        feedback_fs.push(lhs_frontier.frontier());
                    } else {
                        safe_fs.push(lhs_frontier.frontier());
                    }
                    if option.get_rhs_on_cycle() {
                        feedback_fs.push(rhs_frontier.frontier());
                    } else {
                        safe_fs.push(rhs_frontier.frontier());
                    }
                    // A BOUNDED element on a feedback edge is a round still
                    // travelling; an OPEN one is our own declaration coming
                    // back. Parked alphas are what no frontier describes, so
                    // they gate teardown too. Only the ALPHA side can be
                    // concluded from: draining the negated side says nothing
                    // about termination when the loop feeds alpha, because
                    // more alphas keep arriving and each may still emit
                    // (measured: reverse delivery lost 30 verdicts that way).
                    // So require the emitting side to be off-cycle and drained.
                    //
                    // Quiescence is the FAST path, not the only one. It does
                    // not fire when the loop feeds alpha, and with both
                    // operands on the cycle `safe_fs` is empty so it cannot
                    // fire at all. Those two shapes are closed instead by the
                    // domain bound below, which needs no input to be drained.
                    let quiescent = !option.get_lhs_on_cycle()
                        && !safe_fs.is_empty()
                        && crate::types::settled_floor(safe_fs.iter().copied()).is_none()
                        && !feedback_fs.iter().any(|f| {
                            f.iter()
                                .filter_map(|el| el.bounds())
                                .any(|(_, hi)| hi != usize::MAX)
                        })
                        && stash
                            .values()
                            .filter_map(|(a, _)| a.lowest_stashed_tp())
                            .min()
                            .is_none();
                    let drained = lhs_frontier.frontier().is_empty()
                        && rhs_frontier.frontier().is_empty();
                    // The domain bound closes the two shapes quiescence
                    // cannot reach: the loop feeding the ALPHA side, and both
                    // operands on the cycle (where `safe_fs` is empty and
                    // quiescence can never fire at all).
                    let ceiling =
                        time_domain_ceiling(time_frontier.frontier(), highest_time_tp);
                    let owed = if drained || quiescent {
                        Vec::new()
                    } else {
                        let mut o: Vec<TDataTime> = Vec::new();
                        let mut cursor = 0usize;
                        for (lo, hi) in rc.settled_regions() {
                            if lo > cursor {
                                // The same clamp `owed_hulls` applies to a
                                // bounded claim: it only ever SHRINKS one, so
                                // a claim stays parentable.
                                let end = ceiling.map_or(lo - 1, |c| (lo - 1).min(c));
                                if cursor <= end {
                                    o.push(TDataTime::covering(cursor, end));
                                }
                            }
                            cursor = cursor.max(hi.saturating_add(1));
                        }
                        // STRICTLY greater, and that is load-bearing. At
                        // `cursor == ceiling` the tail is still published, so
                        // the reflection returns `open(ceiling + 1)` and the
                        // alphas at the last time-point keep a parent for one
                        // more round. `>=` here drops every verdict at that
                        // time-point, and drops it silently in release.
                        if ceiling.map_or(true, |c| cursor <= c) {
                            o.push(TDataTime::open(cursor));
                        }
                        o
                    };
                    crate::types::downgrade_owed_hulls(&mut caps, (owed, Vec::new()));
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

/// Reconstruct a tuple in the attribute order named by `indices` by SCATTERING:
/// the value `tuple[m]` is placed at output position `indices[m]`. This is the
/// inverse of `reorder_attributes`, which GATHERS (`out[m] = tuple[indices[m]]`).
/// The two coincide only when `indices` is an involution (the identity, or a
/// product of disjoint transpositions); for a shared-variable permutation that
/// contains a cycle of length >= 3 they differ. The anti-join stores its RHS
/// side as a raw RHS-native-order tuple, so the LHS lookup key must be scattered
/// back into that native order: e.g. `A(x0,x1,x2) AND NOT B(x1,x2,x0)` has RHS
/// order [2,0,1] (a 3-cycle), where a gather produces the wrong key and the
/// negation silently misses (the A-tuple is then wrongly emitted as satisfied).
/// The bounds check keeps a non-permutation `indices` (pathological repeated-var
/// shapes) from panicking a worker; it degrades to a lookup miss instead.
pub fn scatter_attributes(tuple: Vec<Constant>, indices: &Vec<usize>) -> Vec<Constant> {
    let mut out = tuple.clone();
    for (m, &j) in indices.iter().enumerate() {
        if j < out.len() {
            out[j] = tuple[m].clone();
        }
    }
    out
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

/// Did an insert move the earliest stored range's end forward in time?
pub(crate) fn ends_sooner(before: Option<usize>, after: Option<usize>) -> bool {
    match (before, after) {
        (Some(b), Some(a)) => a < b,
        (None, Some(_)) => true,
        _ => false,
    }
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

fn insert_into_beta_stash(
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

fn insert_into_alpha_stash(
    key: Vec<Constant>,
    input_ranges: Vec<TransmissionRange>,
    stash: &mut HashMap<Valuation, Box<dyn AntiSatisfactionSequenceAlpha>>,
    stats: &mut RelationalStateCleaner,
    beta_frontier: BetaFrontierInfo,
) -> Vec<TransmissionRange> {
    match stash.entry(key) {
        Entry::Occupied(mut entry) => {
            let inner = entry.get_mut();
            let (old_min, old_max, old_n) = inner.min_max_len();
            let res = inner.insert_alpha(input_ranges, beta_frontier);
            let (new_min, new_max, new_n) = inner.min_max_len();
            stats.update_range(old_min, old_max, new_min, new_max, old_n, new_n);
            res
        }
        Entry::Vacant(entry) => {
            let mut val = init_anti_satisfaction_sequence_alpha();
            let res = val.insert_alpha(input_ranges, beta_frontier);
            let (new_min, new_old, n) = val.min_max_len();
            stats.insert_range(new_min, new_old, n);
            entry.insert(val);
            res
        }
    }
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
        // want the gaps use `settled_set_of`.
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

fn relational_ranges_to_result_unsorted_unmerged(
    tups: Vec<Valuation>,
    tps: usize,
    results: &mut HashMap<Valuation, Vec<TransmissionRange>>,
) {
    for tup in tups {
        results
            .entry(tup)
            .or_insert_with(|| Vec::new())
            .push(Single(tps))
    }
}

fn rational_sorted_merged_ranges(results: &mut HashMap<Valuation, Vec<TransmissionRange>>) {
    for (_, vecs) in results.iter_mut() {
        merge_and_sort_ranges(vecs);
    }
}

fn merge_and_sort_ranges(ranges: &mut Vec<TransmissionRange>) {
    // Step 1: Sort the ranges by their start value
    ranges.sort_unstable_by(|a, b| a.start().cmp(&b.start()));

    // Step 2: Merge overlapping or bordering ranges
    let initial_capacity = (ranges.len() / 2).max(1);
    let mut merged_ranges: Vec<TransmissionRange> = Vec::with_capacity(initial_capacity);
    for range in ranges.clone() {
        if let Some(last) = merged_ranges.last_mut() {
            if range.start() <= last.end() + 1 {
                // Merge the ranges by updating the end value
                let new_end = last.end().max(range.end());
                last.set_range(last.start(), new_end);
            } else {
                // No overlap or adjacency, add the current range as a new entry
                merged_ranges.push(range);
            }
        } else {
            // First range, just add it
            merged_ranges.push(range);
        }
    }

    *ranges = merged_ranges;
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

#[cfg(test)]
mod relational_owed_set {
    use super::relational_owed;
    use crate::types::TDataTime::{self, TimePoint};
    use timely::progress::Antichain;
    const MAX: usize = usize::MAX;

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
            relational_owed(lhs.borrow(), rhs.borrow(), 293),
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
            relational_owed(lhs.borrow(), rhs.borrow(), 9),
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
        assert!(relational_owed(empty.borrow(), empty.borrow(), 0).is_empty());
        assert!(relational_owed(empty.borrow(), empty.borrow(), 40).is_empty());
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
            let new = relational_owed(lhs.borrow(), rhs.borrow(), eos);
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
}
