//! A grouped aggregation over a negated SINCE, `r <- f t; g ((NOT A) SINCE_I C)`,
//! from the SINCE's changes.
//!
//! Evaluated as an aggregation over the SINCE's verdicts, every live valuation
//! of C contributes a range for every completed time point, and the
//! aggregation splits its group's sequence for each (blocked users per wiki:
//! one range per blocked pair per time point). Here the SINCE is followed by
//! its changes (`NegSinceChanges`): where a valuation of C starts or stops
//! holding. Each group keeps the multiset of the terms of its holding
//! valuations, and a step from one floor to the next emits, per group, one
//! range per run of the same aggregate. Work: the changes plus the groups
//! with a value, per step.
//!
//! The aggregate is the plain aggregation's (`AggregationLogic`) over the
//! multiset, read in value order: SUM and AVG over floating-point terms may
//! round differently from a sum in arrival order.
//!
//! Completeness is the settled PREFIX, as in the lazy negated SINCE join: an
//! input is complete below its view's floor, whatever gaps it has above it.
//! The output capability set owes the open tail from the next time point to
//! visit; a step's verdicts lie at or above it.
//!
//! A, C and the time stream are partitioned as for the other grouped temporal
//! aggregations (`distribute_agg`): C by its group, A by its group when it
//! binds every group variable and to every worker otherwise.

use timely::container::CapacityContainerBuilder;
use timely::dataflow::channels::pact::Pipeline;
use timely::dataflow::operators::generic::builder_rc::OperatorBuilder;
use timely::dataflow::operators::generic::OutputBuilder;
use timely::dataflow::operators::CapabilitySet;
use timely::progress::operate::FrontierInterest;

use crate::building_blocks::fast_hash::FastMap as HashMap;
use crate::core::high_water::min_present;
use crate::core::projection::{OutOfRange, Projection};
use crate::dataflow_constructor::dataflow_constructor::{MonitorReturn, MonitorStream, TimeStream};
use crate::operators::aggregation::aggregation::{get_group_by_indices, get_term_index};
use crate::operators::aggregation::group_terms::{emit_step, GroupTerms};
use crate::operators::non_temporal_shared_functions::split_keys;
use crate::operators::past_temporal::neg_since_changes::NegSinceChanges;
use crate::operators::non_temporal_shared_functions::indices_of;
use crate::operators::past_temporal::neg_since_state::Window;
use crate::operators::support::support_operators::SupportOperators;
use crate::parser::formula_syntax_tree::AggFunc;
use crate::progress::output::OutputStage;
use crate::progress::settled::SettledView;
use crate::progress::time_message::TimeMessage;
use crate::timeunits::TimeInterval;
use crate::types::DistributeSide::{LHS, RHS};
use crate::types::{downgrade_owed, OperatorOptions, TDataTime, TransmissionRange, TransmissionType, Valuation};

/// `result_var <- agg_f term; group_by ((NOT A) SINCE_I C)` with group_by not
/// empty, A's attributes among C's and term and group_by among C's (the
/// dataflow constructor checks this). Attributes: result_var, then group_by.
pub fn neg_since_agg<'scope>(
    alpha_stream: MonitorStream<'scope, TDataTime>,
    beta_stream: MonitorStream<'scope, TDataTime>,
    time_stream: TimeStream<'scope, TDataTime>,
    alpha_attrs: &Vec<String>,
    beta_attrs: &Vec<String>,
    interval: TimeInterval,
    options: &OperatorOptions,
    agg_f: AggFunc,
    result_var: String,
    term: String,
    group_by: Vec<String>,
) -> MonitorReturn<'scope, TDataTime> {
    let window = Window { a: interval.get_start(), b: interval.get_end(), tp_eq_ts: options.tp_eq_ts() };
    let key_in_beta = Projection::new(indices_of(alpha_attrs, beta_attrs), beta_attrs.len(), OutOfRange::Panic);
    let group_by_indices = get_group_by_indices(beta_attrs, &group_by);
    let term_index = get_term_index(beta_attrs, term).expect("the term is a variable of C");
    let mut attrs = split_keys(beta_attrs.clone(), &group_by_indices).0;
    attrs.insert(0, result_var);
    // The group of a valuation of C: its group-by columns, in the order of
    // `group_by`.
    let group_key = Projection::new(group_by_indices, beta_attrs.len(), OutOfRange::Panic);

    let alpha_stream = alpha_stream.distribute_agg(LHS, alpha_attrs, beta_attrs, &group_by);
    let beta_stream = beta_stream.distribute_agg(RHS, alpha_attrs, beta_attrs, &group_by);

    let mut builder = OperatorBuilder::new("Negative Since Aggregation".to_owned(), time_stream.scope());
    let (output, output_stream) = builder.new_output();
    let mut output = OutputBuilder::<TDataTime, CapacityContainerBuilder<Vec<TransmissionType>>>::from(output);
    let mut time_input = builder.new_input(time_stream, Pipeline);
    let mut alpha_input = builder.new_input(alpha_stream, Pipeline);
    let mut beta_input = builder.new_input(beta_stream, Pipeline);
    for input in 0..3 {
        builder.set_notify_for(input, FrontierInterest::IfCapability);
    }

    builder.build(move |mut capabilities| {
        // The owed set, the open tail from the next time point to visit: every
        // aggregate to come is there or later.
        let mut caps = CapabilitySet::from_elem(capabilities.pop().unwrap());
        let mut stage = OutputStage::default();
        let mut changes_of = NegSinceChanges::new(window, key_in_beta);
        let mut groups: HashMap<Valuation, GroupTerms> = HashMap::default();
        let mut changes: Vec<(usize, Valuation, bool)> = Vec::new();
        // Each input's frontier on its own, in input order (time, A, C), read
        // once per activation for its floor.
        let mut inputs: [SettledView; 3] = Default::default();

        move |frontiers| {
            let mut output = output.activate();
            // A timestamp is stamped at its own time point; facts' stamps cover
            // their payloads, so their time points are read off the payload.
            // Only Top carries none.
            time_input.for_each(|time, data| {
                if let Some(m) = TimeMessage::read(time.time(), data.drain(..)) {
                    for tp in m.lo..=m.hi {
                        changes_of.insert_time(tp, if m.lo == m.hi { m.ts } else { tp });
                    }
                }
            });
            alpha_input.for_each(|time, data| {
                if time.time().bounds().is_none() {
                    data.clear();
                    return;
                }
                for (tuple, ranges) in data.drain(..) {
                    for tp in ranges.iter().flat_map(TransmissionRange::points) {
                        changes_of.insert_alpha(tuple.clone(), tp);
                    }
                }
            });
            beta_input.for_each(|time, data| {
                if time.time().bounds().is_none() {
                    data.clear();
                    return;
                }
                for (tuple, ranges) in data.drain(..) {
                    for tp in ranges.iter().flat_map(TransmissionRange::points) {
                        changes_of.insert_beta(tuple.clone(), tp);
                    }
                }
            });

            for (view, input) in inputs.iter_mut().zip(frontiers.iter()) {
                view.reread([input.frontier()]);
            }
            let [time_floor, alpha_floor, beta_floor] = inputs.each_ref().map(SettledView::floor);
            let mut complete = min_present(alpha_floor, beta_floor);
            if window.dated() {
                complete = min_present(complete, time_floor);
            }
            let from = changes_of.visited();
            let seen = [time_floor, alpha_floor, beta_floor].into_iter().flatten().max();
            let end = changes_of.advance(complete, beta_floor, seen, time_floor.is_none(), &mut changes);

            if end > from {
                let group_of = |beta: &Valuation| (group_key.gather(beta), beta[term_index].clone());
                emit_step(&mut groups, changes.drain(..), from, end, agg_f, group_of, |verdict, range| {
                    stage.push_ranges(verdict, vec![range])
                });
                stage.flush_partitioned(&caps, |emit_cap, part| output.session(emit_cap).give_container(part));
            }

            // Nothing is left once every input is closed and every time point
            // visited.
            let all_closed = time_floor.is_none() && alpha_floor.is_none() && beta_floor.is_none();
            if all_closed && changes_of.max_tp().map_or(true, |m| end > m) {
                downgrade_owed(&mut caps, None);
            } else {
                downgrade_owed(&mut caps, Some(end));
            }
        }
    });

    (attrs, output_stream)
}
