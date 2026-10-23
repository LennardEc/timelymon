//! The negated SINCE under a join, evaluated lazily: `B AND ((NOT A) SINCE_I C)`
//! where B binds every variable of C.
//!
//! Evaluated on its own, the negated SINCE holds for a valuation of C from each C
//! on until the next A or the end of the window, so it emits, for every valuation
//! with a live C, the range of every completed time point, and the join throws
//! nearly all of it away when B holds at a few time points only. With many live
//! C's and few A's (blocked users that are rarely unblocked) that is
//! O(live valuations x time points) work for a handful of joined verdicts.
//!
//! Here the SINCE is not evaluated for its own sake. A, C and B are partitioned by
//! A's variables (the key; C binds them all), each worker keeps the state of
//! neg_since_state, and every fact of B asks once, at its own time point i, when
//! A, B and C are complete at i (and the timestamps, where the window needs
//! them); see neg_since_state for the answer and the clean-up. Under
//! `--tp-eq-ts` the window is arithmetic and nothing waits for the time
//! stream.
//!
//! Questions come at time points >= P, the probe floor (B's frontier, or a B
//! still waiting below it). Keys are pruned for it when touched and in a sweep
//! over all keys once the work since the last sweep reaches the number of keys.
//!
//! Completeness is the settled PREFIX: an input is complete below the lowest
//! time point its frontier still holds (its view's floor), whatever gaps it
//! has above it. Under WATERMARK claims that is everything settled. Under ELAPSED claims a
//! B above a live island waits until the island settles, so its verdict can come
//! later than the plain negated SINCE's, but the verdicts are the same. The
//! output capability set owes the open tail from the probe floor.

use std::collections::BTreeMap;

use timely::container::CapacityContainerBuilder;
use timely::dataflow::channels::pact::Pipeline;
use timely::dataflow::operators::generic::builder_rc::OperatorBuilder;
use timely::dataflow::operators::generic::OutputBuilder;
use timely::dataflow::operators::{CapabilitySet, Exchange};
use timely::progress::operate::FrontierInterest;

use crate::building_blocks::fast_hash::{fast_hash_columns, FastMap as HashMap};
use crate::core::high_water::min_present;
use crate::core::projection::{OutOfRange, Projection};
use crate::dataflow_constructor::dataflow_constructor::{MonitorStream, TimeStream};
use crate::operators::past_temporal::neg_since_state::{
    holds, indices_of, prune_key, Dates, KeyState, Window,
};
use crate::operators::support::support_operators::route_broadcast_all;
use crate::progress::output::OutputStage;
use crate::progress::settled::SettledView;
use crate::progress::time_message::TimeMessage;
use crate::timeunits::TimeInterval;
use crate::types::TransmissionRange::Single;
use crate::types::{
    downgrade_owed, OperatorOptions, TDataTime, TransmissionRange, TransmissionType, Valuation,
};

/// `B AND ((NOT A) SINCE_I C)`, attributes of C among B's and of A among C's
/// (the dataflow constructor checks this). Returns B's facts that satisfy the
/// SINCE, in `out_attrs` order (a permutation of B's attributes).
pub fn lazy_neg_since_join<'scope>(
    b_stream: MonitorStream<'scope, TDataTime>,
    alpha_stream: MonitorStream<'scope, TDataTime>,
    beta_stream: MonitorStream<'scope, TDataTime>,
    time_stream: TimeStream<'scope, TDataTime>,
    b_attrs: &[String],
    alpha_attrs: &[String],
    beta_attrs: &[String],
    out_attrs: &[String],
    interval: TimeInterval,
    options: &OperatorOptions,
) -> MonitorStream<'scope, TDataTime> {
    let window = Window {
        a: interval.get_start(),
        b: interval.get_end(),
        tp_eq_ts: options.tp_eq_ts(),
    };
    let key_in_beta = indices_of(alpha_attrs, beta_attrs);
    let key_in_b = indices_of(alpha_attrs, b_attrs);
    let beta_in_b = indices_of(beta_attrs, b_attrs);
    let out_in_b = indices_of(out_attrs, b_attrs);
    let out_is_b = out_in_b.iter().enumerate().all(|(n, &i)| n == i);

    // Partitioned by the key; without key variables, C and B by C's valuation
    // and A everywhere.
    let peers = time_stream.scope().peers();
    let (alpha_stream, beta_stream, b_stream) = if alpha_attrs.is_empty() {
        let all_of_beta: Vec<usize> = (0..beta_attrs.len()).collect();
        let beta_in_b = beta_in_b.clone();
        (
            route_broadcast_all(alpha_stream, peers),
            beta_stream.exchange(move |(t, _): &TransmissionType| fast_hash_columns(t, &all_of_beta)),
            b_stream.exchange(move |(t, _): &TransmissionType| fast_hash_columns(t, &beta_in_b)),
        )
    } else {
        let all_of_alpha: Vec<usize> = (0..alpha_attrs.len()).collect();
        let key_in_beta = key_in_beta.clone();
        let key_in_b = key_in_b.clone();
        (
            alpha_stream.exchange(move |(t, _): &TransmissionType| fast_hash_columns(t, &all_of_alpha)),
            beta_stream.exchange(move |(t, _): &TransmissionType| fast_hash_columns(t, &key_in_beta)),
            b_stream.exchange(move |(t, _): &TransmissionType| fast_hash_columns(t, &key_in_b)),
        )
    };
    // The columns the operator reads: C's key off C's tuples, and the key, the
    // valuation of C and the output off B's.
    let key_in_beta = Projection::new(key_in_beta, beta_attrs.len(), OutOfRange::Panic);
    let key_in_b = Projection::new(key_in_b, b_attrs.len(), OutOfRange::Panic);
    let beta_in_b = Projection::new(beta_in_b, b_attrs.len(), OutOfRange::Panic);
    let out_in_b = Projection::new(out_in_b, b_attrs.len(), OutOfRange::Panic);

    let mut builder = OperatorBuilder::new("Lazy Negative Since Join".to_owned(), time_stream.scope());
    let (output, output_stream) = builder.new_output();
    let mut output = OutputBuilder::<TDataTime, CapacityContainerBuilder<Vec<TransmissionType>>>::from(output);
    let mut time_input = builder.new_input(time_stream, Pipeline);
    let mut b_input = builder.new_input(b_stream, Pipeline);
    let mut alpha_input = builder.new_input(alpha_stream, Pipeline);
    let mut beta_input = builder.new_input(beta_stream, Pipeline);
    for input in 0..4 {
        builder.set_notify_for(input, FrontierInterest::IfCapability);
    }

    builder.build(move |mut capabilities| {
        // The owed set, the open tail from the probe floor: every verdict to
        // come is at a waiting B's time point or at one B can still deliver.
        let mut caps = CapabilitySet::from_elem(capabilities.pop().unwrap());
        // Sends each time point's verdicts as they are answered, unstaged.
        let mut stage = OutputStage::default();
        let mut keys: HashMap<Valuation, KeyState> = HashMap::default();
        let mut dates = Dates::default();
        // B's facts by time point, until A, B and C are complete there.
        let mut waiting: BTreeMap<usize, Vec<Valuation>> = BTreeMap::new();
        let mut touched: Vec<Valuation> = Vec::new();
        let mut work_since_sweep = 0usize;
        // Each input's frontier on its own, in input order (time, B, A, C),
        // read once per activation for its floor.
        let mut inputs: [SettledView; 4] = Default::default();

        move |frontiers| {
            let mut output = output.activate();

            // A timestamp is stamped at its own time point. The facts' stamps
            // cover their payloads, an interval stamp several time points, so
            // their time points are read off the payload; only Top carries none.
            time_input.for_each(|time, data| {
                if !window.dated() {
                    data.clear();
                } else if let Some(m) = TimeMessage::read(time.time(), data.drain(..)) {
                    debug_assert_eq!(m.lo, m.hi, "the lazy join reads one timestamp per message");
                    dates.insert(m.lo, m.ts);
                }
            });
            alpha_input.for_each(|time, data| {
                if time.time().bounds().is_none() {
                    data.clear();
                    return;
                }
                for (tuple, ranges) in data.drain(..) {
                    let state = keys.entry(tuple.clone()).or_default();
                    state.alphas.extend(ranges.iter().flat_map(TransmissionRange::points));
                    touched.push(tuple);
                    work_since_sweep += 1;
                }
            });
            beta_input.for_each(|time, data| {
                if time.time().bounds().is_none() {
                    data.clear();
                    return;
                }
                for (tuple, ranges) in data.drain(..) {
                    let key = key_in_beta.gather(&tuple);
                    let state = keys.entry(key.clone()).or_default();
                    state
                        .betas
                        .entry(tuple)
                        .or_default()
                        .extend(ranges.iter().flat_map(TransmissionRange::points));
                    touched.push(key);
                    work_since_sweep += 1;
                }
            });
            b_input.for_each(|time, data| {
                if time.time().bounds().is_none() {
                    data.clear();
                    return;
                }
                for (tuple, ranges) in data.drain(..) {
                    for tp in ranges.iter().flat_map(TransmissionRange::points) {
                        waiting.entry(tp).or_default().push(tuple.clone());
                    }
                }
            });

            for (view, input) in inputs.iter_mut().zip(frontiers.iter()) {
                view.reread([input.frontier()]);
            }
            let [time_floor, b_floor, alpha_floor, beta_floor] = inputs.each_ref().map(SettledView::floor);

            // Time points below `complete` have all of A, B and C (and their
            // timestamps where the window reads them).
            let mut complete = min_present(min_present(alpha_floor, beta_floor), b_floor);
            if window.dated() {
                complete = min_present(complete, time_floor);
            }
            let ready = match complete {
                Some(c) => {
                    let later = waiting.split_off(&c);
                    std::mem::replace(&mut waiting, later)
                }
                None => std::mem::take(&mut waiting),
            };
            for (i, mut tuples) in ready {
                tuples.sort_unstable();
                tuples.dedup();
                // An undated time point waits until its greatest possible
                // timestamp is final (the nearest dated time point after it,
                // with none still to come in between, or the end): read
                // earlier, a nearer date still to come would lower it, and
                // the window would miss a C it reaches.
                if window.dated() && window.b.is_some() && !dates.upper_is_final(i, time_floor) {
                    waiting.insert(i, tuples);
                    continue;
                }
                let mut verdicts: Vec<TransmissionType> = Vec::new();
                for tuple in tuples {
                    work_since_sweep += 1;
                    let Some(state) = keys.get(&key_in_b.gather(&tuple)) else {
                        continue;
                    };
                    if holds(state, &beta_in_b.gather(&tuple), i, &window, &dates) {
                        let out = if out_is_b { tuple } else { out_in_b.gather(&tuple) };
                        verdicts.push((out, vec![Single(i)]));
                    }
                }
                // One batch per time point, stamped exactly there: the answered
                // time point is at or above the probe floor the set was last
                // downgraded to, so the open tail covers it. A batch over
                // several time points would be stamped with their hull, and a
                // consumer released by time-point notifications (the
                // aggregation) is notified at an undated time point only by
                // a stamp at it.
                if !verdicts.is_empty() {
                    stage.send_now(&caps, verdicts, |emit_cap, part| output.session(emit_cap).give_container(part));
                }
            }

            // Questions to come are at time points from the probe floor on.
            let probe_floor = min_present(b_floor, waiting.keys().next().copied());
            match probe_floor {
                Some(floor) => {
                    for key in touched.drain(..) {
                        if let Some(state) = keys.get_mut(&key) {
                            if prune_key(state, floor, beta_floor, &window, &dates) {
                                keys.remove(&key);
                            }
                        }
                    }
                    if work_since_sweep >= keys.len().max(1024) {
                        work_since_sweep = 0;
                        keys.retain(|_, state| !prune_key(state, floor, beta_floor, &window, &dates));
                        if window.dated() {
                            // Timestamps a question or a kept C can still read.
                            let lowest_beta = keys
                                .values()
                                .flat_map(|s| s.betas.values().filter_map(|tps| tps.first().copied()))
                                .min();
                            let bound = min_present(min_present(lowest_beta, beta_floor), Some(floor)).unwrap();
                            dates.prune_below(bound);
                        }
                    }
                    downgrade_owed(&mut caps, Some(floor));
                }
                None => {
                    // B is closed and every one of its facts answered.
                    touched.clear();
                    keys.clear();
                    dates = Dates::default();
                    downgrade_owed(&mut caps, None);
                }
            }
        }
    });

    output_stream
}
