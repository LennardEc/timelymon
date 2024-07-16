use std::cmp::{max, min};
use std::collections::{HashMap, HashSet};
use std::iter::zip;
use timely::dataflow::{Scope, Stream};
use timely::dataflow::channels::pact::Pipeline;
use timely::dataflow::operators::{FrontierNotificator, Operator};
use timely::progress::Antichain;
use timely::dataflow::channels::pact::Exchange;
use crate::operators::operator_templates::ternary_frontier;
use crate::parser::formula_syntax_tree::Constant;
use crate::types::{Conjunction, Valuation, TDataTime, Temporal};
use crate::types::TDataTime::{TimePoint, Top};
use crate::constants::calculate_hash;
use crate::operators::data_structures::observation_sequence::{InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::data_structures::observation_sequence::InfinityIntervalsReturn::Literal;
use crate::operators::non_temporal_shared_functions::{split_keys, split_keys_ref};
use crate::operators::temporal_shared_functions::{process_interval, process_literal};
use crate::timeunits::TimeInterval;
use crate::types::Temporal::{EVENTUALLY, ONCE};


pub trait TemporalJoin<G: Scope<Timestamp = TDataTime>> {
    fn temporal_temporal_connective(self, data_stream: Stream<G, Valuation>, time_stream: Stream<G, usize>, lhs_attrs: &Vec<String>, rhs_attrs: &Vec<String>, lhs_interval: TimeInterval, rhs_interval: TimeInterval, lhs_temporal: Temporal, rhs_temporal: Temporal, conjunction: Conjunction) -> (Vec<String>, Stream<G, Valuation>);
    fn lhs_logic(self, time_stream: Stream<G, usize>, lhs_attrs: &Vec<String>, lhs_interval: TimeInterval, lhs_temporal: Temporal) -> (Vec<String>, Stream<G, Valuation>);
    fn rhs_logic(self, time_stream: Stream<G, usize>, lhs_attrs: &Vec<String>, lhs_interval: TimeInterval, lhs_temporal: Temporal) -> (Vec<String>, Stream<G, Valuation>);
    fn base_join_once(self, data_stream: Stream<G, Valuation>, cycle: Stream<G, usize>, lhs_attrs: &Vec<String>, rhs_attrs: &Vec<String>) -> (Vec<String>, Stream<G, Valuation>);
    fn temporal_base_join(self, data_stream: Stream<G, Valuation>, time_stream: Stream<G, usize>, lhs_attrs: &Vec<String>, rhs_attrs: &Vec<String>, interval: TimeInterval, temporal: Temporal) -> (Vec<String>, Stream<G, Valuation>);
}

impl<G: Scope<Timestamp = TDataTime>> TemporalJoin<G> for Stream<G, Valuation> {
    fn temporal_temporal_connective(self, data_stream: Stream<G, Valuation>, time_stream: Stream<G, usize>, lhs_attrs: &Vec<String>, rhs_attrs: &Vec<String>, lhs_interval: TimeInterval, rhs_interval: TimeInterval, lhs_temporal: Temporal, rhs_temporal: Temporal, _conjunction: Conjunction) -> (Vec<String>, Stream<G, Valuation>) {
        println!("Temp Temp");
        let top_chain = Antichain::from_elem(Top);
        let mut obs_seq = ObservationSequence::init();

        let (new_attrs, lhs_key_indices, rhs_key_indices) = common_bound_variables(lhs_attrs.clone(), rhs_attrs.clone());

        // bundle time_input logic of both operators into functions
        let process_time = if lhs_temporal == ONCE && rhs_temporal == ONCE {includes_past} else {includes_future};

        let lhs_fn_relevant_tps = if lhs_temporal == ONCE {once_compute_relevant_tp} else {eventually_compute_relevant_tp};
        let rhs_fn_relevant_tps = if rhs_temporal == ONCE {once_compute_relevant_tp} else {eventually_compute_relevant_tp};

        let lhs_fn_process_time = if lhs_temporal == ONCE {once_process_time} else {eventually_process_time};
        let rhs_fn_process_time = if rhs_temporal == ONCE {once_process_time} else {eventually_process_time};

        // bundle data_input functions of both operators
        let lhs_fn_process_data = if lhs_temporal == ONCE {once_fn_process_data} else {eventually_fn_process_data};
        let rhs_fn_process_data = if rhs_temporal == ONCE {once_fn_process_data} else {eventually_fn_process_data};

        // start tp -> sub_key -> full key -> range
        let mut lhs_stash = HashMap::new();
        let mut rhs_stash = HashMap::new();

        let mut tp_to_ts: HashMap<usize, usize> = HashMap::with_capacity(8);
        let mut ts_to_tp: HashMap<usize, (usize, usize)> = HashMap::with_capacity(8);

        let mut received = false;
        let mut lowest_tp_ts = 0;
        let mut highest_tp_ts = 0;

        let mut results: HashMap<usize, Vec<Valuation>> = HashMap::with_capacity(8);

        let output_stream = ternary_frontier(self, data_stream, time_stream, "base_join_once", Pipeline, Pipeline, Pipeline, move |capability, _| {
            let mut time_vec = Vec::new();
            let mut lhs_vec = Vec::new();
            let mut rhs_vec = Vec::new();
            let mut cap = Some(capability);
            let mut notificator = FrontierNotificator::new();

            move |time_input, lhs_input,  rhs_input, output| {
                time_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        notificator.notify_at(time.delayed(&TimePoint(tp)));

                        let mut relevant_tp_lhs = HashSet::with_capacity(4);
                        let mut relevant_tp_rhs = HashSet::with_capacity(4);

                        data.swap(&mut time_vec);
                        for ts in time_vec.drain(..) {
                            // update obs
                            process_time(&mut tp_to_ts, &mut ts_to_tp, &mut obs_seq, tp, ts, &mut received, &mut lowest_tp_ts, &mut highest_tp_ts);

                            // compute relevant tps
                            relevant_tp_lhs = lhs_fn_relevant_tps(lhs_interval, ts, highest_tp_ts, &mut obs_seq);
                            relevant_tp_rhs = rhs_fn_relevant_tps(rhs_interval, ts, highest_tp_ts, &mut obs_seq);
                        }

                        // process both
                        let lhs_res_local = lhs_fn_process_time(&mut lhs_stash, &mut obs_seq, highest_tp_ts, relevant_tp_lhs, lhs_interval);
                        /*for (tp, mut vals) in lhs_fn_process_time(&mut lhs_stash, &mut obs_seq, highest_tp_ts, relevant_tp_lhs, lhs_interval) {
                            let x = lhs_res.entry(tp).or_insert_with(|| HashSet::new());
                            for v in vals {
                                x.insert(v);
                            }
                        }*/

                        for (tp, vals) in lhs_res_local.clone() {
                            println!("TIME lhs {tp}: {:?}", vals);
                        }

                        let rhs_res_local = rhs_fn_process_time(&mut rhs_stash, &mut obs_seq, highest_tp_ts, relevant_tp_rhs, rhs_interval);
                        /*for (tp, mut vals) in rhs_fn_process_time(&mut rhs_stash, &mut obs_seq, highest_tp_ts, relevant_tp_rhs, rhs_interval) {
                            let x = rhs_res.entry(tp).or_insert_with(|| HashSet::new());
                            for v in vals {
                                x.insert(v);
                            }
                        }*/
                        for (tp, vals) in rhs_res_local.clone() {
                            println!("TIME rhs {tp}: {:?}", vals);
                        }

                        // given new ts update the structures
                        // attempt join
                        join_operation(&mut rhs_stash, lhs_res_local, &mut results, lhs_key_indices.clone(), rhs_temporal, rhs_interval, false);
                        join_operation(&mut lhs_stash, rhs_res_local, &mut results, rhs_key_indices.clone(), lhs_temporal, lhs_interval, true);
                    } else {
                        output.session(&time).give(vec![]);
                    }
                });

                lhs_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        notificator.notify_at(time.delayed(&TimePoint(tp)));
                        data.swap(&mut lhs_vec);

                        let mut lhs_res = HashMap::new();
                        // process lhs
                        for lhs_tup in lhs_vec.drain(..) {
                            // update data structure
                                // add new tuple
                                // get the range of registered tp
                            for tmp_tp in  lhs_fn_process_data(lhs_tup.clone(), lhs_key_indices.clone(), tp, highest_tp_ts, lhs_interval, &mut lhs_stash, &mut obs_seq) {
                                lhs_res.entry(tmp_tp).or_insert_with(|| HashSet::new()).insert(lhs_tup.clone());
                            }
                        }
                        for (tp, vals) in lhs_res.clone() {
                            println!("DATA lhs {tp}: {:?}", vals);
                        }
                        // return updated values and attempt join with rhs stash
                        join_operation(&mut rhs_stash, lhs_res, &mut results, lhs_key_indices.clone(), rhs_temporal, rhs_interval, false);
                    } else {
                        output.session(&time).give(vec![]);
                    }
                });

                rhs_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        notificator.notify_at(time.delayed(&TimePoint(tp)));
                        data.swap(&mut rhs_vec);
                        let mut rhs_res = HashMap::new();
                        // process rhs
                        for rhs_tup in rhs_vec.drain(..) {
                            // update data structure
                                // add new tuple
                            for tmp_tp in rhs_fn_process_data(rhs_tup.clone(), rhs_key_indices.clone(), tp, highest_tp_ts, rhs_interval, &mut rhs_stash, &mut obs_seq) {
                                rhs_res.entry(tmp_tp).or_insert_with(|| HashSet::new()).insert(rhs_tup.clone());
                            }
                        }
                        for (tp, vals) in rhs_res.clone() {
                            println!("DATA rhs {tp}: {:?}", vals);
                        }
                        // return updated values and attempt join with lhs stash
                        join_operation(&mut lhs_stash, rhs_res, &mut results, rhs_key_indices.clone(), lhs_temporal, lhs_interval, true);
                    } else {
                        output.session(&time).give(vec![]);
                    }
                });

                if let Some(capas) = cap.as_mut() {
                    results.retain(|send_tp, v| {
                        output.session(&capas.delayed(&TimePoint(*send_tp))).give_iterator(v.drain(..));
                        false
                    });
                }

                notificator.for_each(&[time_input.frontier(), lhs_input.frontier(), rhs_input.frontier()], |time, _| {
                    if let TimePoint(_tp) = time.time().clone() {
                        /*match (lhs_temporal, rhs_temporal) {
                            (ONCE, ONCE) => {
                                // downgrade on step
                                if !lhs_interval.is_infinite() {
                                    once_clean_up(&mut tp_to_ts, tp, &mut lhs_stash, lhs_interval);
                                }

                                if !rhs_interval.is_infinite() {
                                    once_clean_up(&mut tp_to_ts, tp, &mut rhs_stash, rhs_interval);
                                }

                                if let Some(cap) = cap.as_mut() {
                                    cap.downgrade(&TimePoint(tp + 1));
                                }
                            }
                            (EVENTUALLY, EVENTUALLY) => {
                                // if not infinite use maximum upper bound else no advancement
                                let has_ts = tp_to_ts.contains_key(&tp);
                                // never release capability if infinite
                                if !lhs_interval.is_infinite() && has_ts {
                                    eventually_clean_up(&mut tp_to_ts, &mut ts_to_tp, tp, lowest_tp_ts, &mut lhs_stash, lhs_interval)
                                }

                                if !rhs_interval.is_infinite() && has_ts {
                                    eventually_clean_up(&mut tp_to_ts, &mut ts_to_tp, tp, lowest_tp_ts, &mut rhs_stash, rhs_interval)
                                }

                                if !lhs_interval.is_infinite() && !rhs_interval.is_infinite() && has_ts {
                                    for t in eventually_clean_up_time(lhs_interval, rhs_interval, &mut tp_to_ts, &mut ts_to_tp, tp, lowest_tp_ts) {
                                        if let Some(cap) = cap.as_mut() {
                                            cap.downgrade(&TimePoint(t + 1));
                                            lowest_tp_ts = t + 1;
                                        }
                                    }
                                }
                            }
                            (EVENTUALLY, ONCE) => {
                                let has_ts = tp_to_ts.contains_key(&tp);
                                if !lhs_interval.is_infinite() && has_ts {
                                    let to_remove = eventually_clean_up_time(lhs_interval, lhs_interval, &mut tp_to_ts, &mut ts_to_tp, tp, lowest_tp_ts);

                                    if !lhs_interval.is_infinite()  {
                                        for t in to_remove.clone() {
                                            lhs_stash.remove(&t);
                                            if let Some(cap) = cap.as_mut() {
                                                cap.downgrade(&TimePoint(t + 1));
                                                lowest_tp_ts = t + 1;
                                            }
                                        }
                                    }

                                    if !rhs_interval.is_infinite() && has_ts {
                                        for t in to_remove {
                                            rhs_stash.remove(&t);
                                        }
                                    }
                                }
                            }
                            (ONCE, EVENTUALLY) => {
                                let has_ts = tp_to_ts.contains_key(&tp);
                                if !rhs_interval.is_infinite() && has_ts {
                                    let to_remove = eventually_clean_up_time(lhs_interval, lhs_interval, &mut tp_to_ts, &mut ts_to_tp, tp, lowest_tp_ts);

                                    if !lhs_interval.is_infinite() {
                                        for t in to_remove.clone() {
                                            rhs_stash.remove(&t);
                                        }
                                    }

                                    if !rhs_interval.is_infinite() && has_ts {
                                        for t in to_remove {
                                            rhs_stash.remove(&t);
                                            if let Some(cap) = cap.as_mut() {
                                                cap.downgrade(&TimePoint(t + 1));
                                                lowest_tp_ts = t + 1;
                                            }
                                        }
                                    }
                                }
                            }
                        }*/
                    }
                });

                if [lhs_input.frontier(), rhs_input.frontier(), time_input.frontier()].iter().all(|f| !f.less_equal(&Top) || f.frontier() == top_chain.borrow()) {
                    println!("----------------------- OBS: {:?}", obs_seq.observations);
                    cap = None;
                }
            }
        });

        (new_attrs, output_stream)
    }

    fn lhs_logic(self, time_stream: Stream<G, usize>, lhs_attrs: &Vec<String>, lhs_interval: TimeInterval, lhs_temporal: Temporal) -> (Vec<String>, Stream<G, Valuation>) {
        println!("LHS logic");
        let top_chain = Antichain::from_elem(Top);
        let mut obs_seq = ObservationSequence::init();

        let (new_attrs, lhs_key_indices, _rhs_key_indices) = common_bound_variables(lhs_attrs.clone(), lhs_attrs.clone());

        // bundle time_input logic of both operators into functions
        let process_time = if lhs_temporal == ONCE  {includes_past} else {includes_future};

        let lhs_fn_relevant_tps = if lhs_temporal == ONCE {once_compute_relevant_tp} else {eventually_compute_relevant_tp};

        let lhs_fn_process_time = if lhs_temporal == ONCE {once_process_time} else {eventually_process_time};

        // bundle data_input functions of both operators
        let lhs_fn_process_data = if lhs_temporal == ONCE {once_fn_process_data} else {eventually_fn_process_data};

        // start tp -> sub_key -> full key -> range
        let mut lhs_stash = HashMap::new();


        let mut tp_to_ts: HashMap<usize, usize> = HashMap::with_capacity(8);
        let mut ts_to_tp: HashMap<usize, (usize, usize)> = HashMap::with_capacity(8);

        let mut received = false;
        let mut lowest_tp_ts = 0;
        let mut highest_tp_ts = 0;

        let mut lhs_stash_count = 0;

        let mut results: HashMap<usize, Vec<Valuation>> = HashMap::with_capacity(8);

        let output_stream = self.binary_frontier(&time_stream, Pipeline, Pipeline, "base_join_once", move |capability, _| {
            let mut time_vec = Vec::new();
            let mut lhs_vec = Vec::new();
            //let mut rhs_vec = Vec::new();
            let mut cap = Some(capability);
            let mut notificator = FrontierNotificator::new();

            move |lhs_input, time_input,  output| {
                time_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        notificator.notify_at(time.delayed(&TimePoint(tp)));

                        let mut relevant_tp_lhs = HashSet::with_capacity(4);
                        //let mut relevant_tp_rhs = HashSet::with_capacity(4);

                        data.swap(&mut time_vec);
                        for ts in time_vec.drain(..) {
                            // update obs
                            process_time(&mut tp_to_ts, &mut ts_to_tp, &mut obs_seq, tp, ts, &mut received, &mut lowest_tp_ts, &mut highest_tp_ts);

                            // compute relevant tps
                            relevant_tp_lhs = lhs_fn_relevant_tps(lhs_interval, ts, highest_tp_ts, &mut obs_seq);
                            //relevant_tp_rhs = rhs_fn_relevant_tps(rhs_interval, ts, highest_tp_ts, &mut obs_seq);
                        }
                        // process both
                        let lhs_res = lhs_fn_process_time(&mut lhs_stash, &mut obs_seq, highest_tp_ts, relevant_tp_lhs, lhs_interval);
                        //let rhs_res = rhs_fn_process_time(&mut rhs_stash, &mut obs_seq, highest_tp_ts, relevant_tp_rhs, rhs_interval);

                        // given new ts update the structures
                        // attempt join
                        //join_operation(&mut rhs_stash, lhs_res, &mut results, rhs_key_indices.clone(), lhs_temporal, false);
                        //join_operation(&mut lhs_stash, rhs_res, &mut results, lhs_key_indices.clone(), rhs_temporal, true);
                        for (t, res) in lhs_res {
                            let mut tmp_vec = Vec::with_capacity(res.len());
                            for t in res {
                                tmp_vec.push(t);
                            }
                            results.entry(t).or_insert_with(|| Vec::new()).append(&mut tmp_vec)
                        }
                    } else {
                        output.session(&time).give(vec![]);
                    }
                });

                lhs_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        notificator.notify_at(time.delayed(&TimePoint(tp)));
                        data.swap(&mut lhs_vec);
                        let mut lhs_res = HashMap::new();
                        // process lhs
                        for lhs_tup in lhs_vec.drain(..) {
                            // update data structure
                            // add new tuple
                            // get the range of registered tp


                            if lhs_stash.contains_key(&tp) {
                                let t = lhs_stash.get(&tp).unwrap();
                                let sub_key = split_keys_ref(&lhs_tup, &lhs_key_indices);
                                if !t.contains_key(&sub_key) {
                                    lhs_stash_count += 1;
                                } else {
                                    let tt = t.get(&sub_key).unwrap();
                                    if !tt.contains_key(&lhs_tup) {
                                        lhs_stash_count += 1;
                                    }
                                }
                            } else {
                                lhs_stash_count += 1;
                            }

                            for tmp_tp in  lhs_fn_process_data(lhs_tup.clone(), lhs_key_indices.clone(), tp, highest_tp_ts, lhs_interval, &mut lhs_stash, &mut obs_seq) {
                                lhs_res.entry(tmp_tp).or_insert_with(|| HashSet::new()).insert(lhs_tup.clone());
                            }
                        }
                        // return updated values and attempt join with rhs stash
                        //join_operation(&mut rhs_stash, lhs_res, &mut results, rhs_key_indices.clone(), lhs_temporal, false);
                        for (t, res) in lhs_res {
                            let mut tmp_vec = Vec::with_capacity(res.len());
                            for t in res {
                                tmp_vec.push(t);
                            }
                            results.entry(t).or_insert_with(|| Vec::new()).append(&mut tmp_vec);
                        }
                    } else {
                        output.session(&time).give(vec![]);
                    }
                });

                if let Some(capas) = cap.as_mut() {
                    results.retain(|send_tp, v| {
                        output.session(&capas.delayed(&TimePoint(*send_tp))).give_iterator(v.drain(..));
                        false
                    });
                }

                notificator.for_each(&[time_input.frontier(), lhs_input.frontier(),], |time, _| {
                    if let TimePoint(_tp) = time.time().clone() {
                    }
                });

                if [lhs_input.frontier(), time_input.frontier()].iter().all(|f| !f.less_equal(&Top) || f.frontier() == top_chain.borrow()) {
                    println!("LHS: {:?}", lhs_stash_count);
                    cap = None;
                }
            }
        });

        (new_attrs, output_stream)
    }

    fn rhs_logic(self, time_stream: Stream<G, usize>, lhs_attrs: &Vec<String>, rhs_interval: TimeInterval, rhs_temporal: Temporal) -> (Vec<String>, Stream<G, Valuation>) {
        println!("rhs logic");
        let top_chain = Antichain::from_elem(Top);
        let mut obs_seq = ObservationSequence::init();
        let (new_attrs, _lhs_key_indices, rhs_key_indices) = common_bound_variables(lhs_attrs.clone(), lhs_attrs.clone());

        // bundle time_input logic of both operators into functions
        let process_time = if rhs_temporal == ONCE {includes_past} else {includes_future};

        let rhs_fn_relevant_tps = if rhs_temporal == ONCE {once_compute_relevant_tp} else {eventually_compute_relevant_tp};
        let rhs_fn_process_time = if rhs_temporal == ONCE {once_process_time} else {eventually_process_time};
        // bundle data_input functions of both operators
        let rhs_fn_process_data = if rhs_temporal == ONCE {once_fn_process_data} else {eventually_fn_process_data};

        // start tp -> sub_key -> full key -> range
        let mut rhs_stash = HashMap::new();

        let mut tp_to_ts: HashMap<usize, usize> = HashMap::with_capacity(8);
        let mut ts_to_tp: HashMap<usize, (usize, usize)> = HashMap::with_capacity(8);

        let mut received = false;
        let mut lowest_tp_ts = 0;
        let mut highest_tp_ts = 0;

        let mut rhs_stash_count = 0;

        let mut results: HashMap<usize, Vec<Valuation>> = HashMap::with_capacity(8);

        let output_stream = self.binary_frontier( &time_stream, Pipeline, Pipeline, "rhs_logic", move |capability, _| {
            let mut time_vec = Vec::new();
            let mut rhs_vec = Vec::new();
            let mut cap = Some(capability);
            let mut notificator = FrontierNotificator::new();

            move |rhs_input, time_input, output| {
                time_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        notificator.notify_at(time.delayed(&TimePoint(tp)));

                        let mut relevant_tp_rhs = HashSet::with_capacity(4);

                        data.swap(&mut time_vec);
                        for ts in time_vec.drain(..) {
                            // update obs
                            process_time(&mut tp_to_ts, &mut ts_to_tp, &mut obs_seq, tp, ts, &mut received, &mut lowest_tp_ts, &mut highest_tp_ts);

                            // compute relevant tps
                            relevant_tp_rhs = rhs_fn_relevant_tps(rhs_interval, ts, highest_tp_ts, &mut obs_seq);
                        }
                        // process both
                        let rhs_res = rhs_fn_process_time(&mut rhs_stash, &mut obs_seq, highest_tp_ts, relevant_tp_rhs, rhs_interval);

                        // given new ts update the structures
                        // attempt join
                        for (t, res) in rhs_res {
                            let mut tmp_vec = Vec::with_capacity(res.len());
                            for t in res {
                                tmp_vec.push(t);
                            }
                            results.entry(t).or_insert_with(|| Vec::new()).append(&mut tmp_vec);
                        }
                    } else {
                        output.session(&time).give(vec![]);
                    }
                });

                rhs_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        notificator.notify_at(time.delayed(&TimePoint(tp)));
                        data.swap(&mut rhs_vec);
                        let mut rhs_res = HashMap::new();
                        // process rhs
                        for rhs_tup in rhs_vec.drain(..) {
                            // update data structure
                            // add new tuple

                            if rhs_stash.contains_key(&tp) {
                                let t = rhs_stash.get(&tp).unwrap();
                                let sub_key = split_keys_ref(&rhs_tup, &rhs_key_indices);
                                if !t.contains_key(&sub_key) {
                                    rhs_stash_count += 1;
                                } else {
                                    let tt = t.get(&sub_key).unwrap();
                                    if !tt.contains_key(&rhs_tup) {
                                        rhs_stash_count += 1;
                                    }
                                }
                            } else {
                                rhs_stash_count += 1;
                            }

                            for tmp_tp in rhs_fn_process_data(rhs_tup.clone(), rhs_key_indices.clone(), tp, highest_tp_ts, rhs_interval, &mut rhs_stash, &mut obs_seq) {
                                rhs_res.entry(tmp_tp).or_insert_with(|| HashSet::new()).insert(rhs_tup.clone());
                            }
                        }

                        for (t, res) in rhs_res {
                            let mut tmp_vec = Vec::with_capacity(res.len());
                            for t in res {
                                tmp_vec.push(t);
                            }
                            results.entry(t).or_insert_with(|| Vec::new()).append(&mut tmp_vec);
                        }
                    } else {
                        output.session(&time).give(vec![]);
                    }
                });

                if let Some(capas) = cap.as_mut() {
                    results.retain(|send_tp, v| {
                        output.session(&capas.delayed(&TimePoint(*send_tp))).give_iterator(v.drain(..));
                        false
                    });
                }

                notificator.for_each(&[time_input.frontier(), rhs_input.frontier()], |time, _| {
                    if let TimePoint(_tp) = time.time().clone() {

                    }
                });

                if [rhs_input.frontier(), time_input.frontier()].iter().all(|f| !f.less_equal(&Top) || f.frontier() == top_chain.borrow()) {
                    println!("RHS: {:?}", rhs_stash_count);
                    cap = None;
                }
            }
        });

        (new_attrs, output_stream)
    }

    fn base_join_once(self, data_stream: Stream<G, Valuation>, time_stream: Stream<G, usize>, lhs_attrs: &Vec<String>, rhs_attrs: &Vec<String>) -> (Vec<String>, Stream<G, Valuation>) {
        let (new_attrs, lhs_key_indices, rhs_key_indices) = common_bound_variables(lhs_attrs.clone(), rhs_attrs.clone());
        let mut max_tp = 0;
        let top_chain = Antichain::from_elem(Top);

        // structure is not join compatible
        let mut betas : HashMap<Vec<Constant>, HashMap<Vec<Constant>, (usize, usize)>> = HashMap::new();
        let mut lhs_stash : HashMap<usize, HashMap<Vec<Constant>, Vec<Vec<Constant>>>> = HashMap::new();

        let mut results = HashMap::new();

        let lhs_pact = key_exchange_non_temporal!(lhs_key_indices.clone());
        let rhs_pact = key_exchange_non_temporal!(rhs_key_indices.clone());

        let output_stream = ternary_frontier(self, data_stream, time_stream, "base_join_once", lhs_pact, rhs_pact, Pipeline, move |capability, _| {
            let mut time_vec = Vec::new();
            let mut lhs_vec = Vec::new();
            let mut rhs_vec = Vec::new();
            let mut cap = Some(capability);
            let mut notificator = FrontierNotificator::new();

            move |time_input, lhs_input,  rhs_input, output| {
                time_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        notificator.notify_at(time.delayed(&TimePoint(tp)));
                        data.swap(&mut time_vec);
                        for _ in time_vec.drain(..) {
                            if tp >= max_tp {
                                // update max_tp reference
                                max_tp = tp;

                                if lhs_stash.contains_key(&tp) {
                                    let lhs = lhs_stash.get_mut(&tp).unwrap();
                                    for (lhs_key, lhs_non_keys) in lhs.iter() {
                                        if let Some(tmp) = betas.get(lhs_key) {
                                            let mut res = Vec::with_capacity(tmp.len());
                                            for lhs_non_key in lhs_non_keys {
                                                for rhs_key in tmp.keys() {
                                                    let x = join_matching_tuples(&lhs_key, lhs_non_key, lhs_key_indices.clone(), &split_keys(rhs_key.clone(), &rhs_key_indices).1);
                                                    res.push(x);
                                                }
                                            }
                                            results.entry(tp).or_insert(Vec::new()).append(&mut res);
                                        }
                                    }
                                }
                            }
                        };
                    } else {
                        output.session(&time).give(vec![]);
                    }
                });

                // stash the left hand side data and query for join results
                lhs_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time() {
                        data.swap(&mut lhs_vec);
                        max_tp = max(max_tp, *tp);
                        for tuple in lhs_vec.drain(..) {
                            let (key, non_key) = split_keys(tuple.clone(), &lhs_key_indices);
                            save_keyed_tuple(&key, &non_key, *tp, &mut lhs_stash);

                            // join with rhs
                            if let Some(tmp) = betas.get(&key) {
                                for (rhs_key, (low, _)) in tmp {
                                    if tp >= low && tp <= &max_tp {
                                        let res = join_matching_tuples(&key, &non_key, lhs_key_indices.clone(), &split_keys(rhs_key.clone(), &rhs_key_indices).1);
                                        results.entry(*tp).or_insert(Vec::new()).push(res);
                                    }
                                }
                            }
                        };
                        notificator.notify_at(time.delayed(&time.time()));
                    } else {
                        output.session(&time).give(vec![]);
                    }
                });

                // only update betas without sending results
                rhs_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        notificator.notify_at(time.delayed(&TimePoint(tp)));
                        data.swap(&mut rhs_vec);
                        for tuple in rhs_vec.drain(..) {
                            if tp > max_tp {
                                for tmp_tp in max_tp+1..tp+1 {
                                    if let Some(lhs_res) = lhs_stash.get(&tmp_tp) {
                                        for (lhs_key, lhs_non_keys) in lhs_res {
                                            if let Some(beta) = betas.get(lhs_key) {
                                                let mut res = Vec::with_capacity(lhs_non_keys.len());
                                                for (rhs_key, tup) in beta {
                                                    if tup.1.clone() < tmp_tp {
                                                        for lhs_non_key in lhs_non_keys {
                                                            let x = join_matching_tuples(&lhs_key, lhs_non_key, lhs_key_indices.clone(),
                                                                                         &split_keys(rhs_key.clone(), &rhs_key_indices).1);
                                                            res.push(x);
                                                        }
                                                    }
                                                }
                                                results.entry(tp).or_insert(Vec::new()).append(&mut res);
                                            }
                                        }
                                    }
                                }
                            }

                            max_tp = max(max_tp, tp);
                            let (key, non_keys) = split_keys(tuple.clone(), &rhs_key_indices);
                            let range = if let Some(tmp) = betas.get_mut(&key) {
                                if let Some(tup) = tmp.get_mut(&tuple) {
                                    if tp < tup.0 {
                                        tup.0 = tp;
                                        Some(tp..tup.0)
                                    } else {
                                        None
                                    }
                                } else {
                                    None
                                }
                            } else {
                                betas.insert(key.clone(), HashMap::from([(tuple.clone(), (tp, max_tp))]));
                                Some(tp..max_tp+1)
                            };

                            // join with lhs
                            if let Some(ran) = range {
                                for i in ran {
                                    if let Some(tmp_res) = lhs_stash.get(&i) {
                                        if let Some(tmp) = tmp_res.get(&key) {
                                            let mut res = Vec::with_capacity(tmp.len());
                                            for lhs_non_key in tmp {
                                                let x = join_matching_tuples(&key, lhs_non_key, lhs_key_indices.clone(), &non_keys);
                                                res.push(x);
                                            }
                                            results.entry(tp).or_insert(Vec::new()).append(&mut res);
                                        }
                                    }
                                }
                            }
                        }
                    } else {
                        output.session(&time).give(vec![]);
                    }
                });

                if let Some(capas) = cap.as_mut() {
                    results.retain(|send_tp, v| {
                        output.session(&capas.delayed(&TimePoint(*send_tp))).give_iterator(v.drain(..));
                        false
                    });
                }

                notificator.for_each(&[time_input.frontier(), lhs_input.frontier(), rhs_input.frontier()], |time, _| {
                    if let TimePoint(tp) = time.time().clone() {
                        // clean stash
                        if let Some(cap) = cap.as_mut() {
                            cap.downgrade(&TimePoint(tp + 1));
                        }
                        lhs_stash.remove(&tp);
                    }
                });

                if [rhs_input.frontier(), rhs_input.frontier(), time_input.frontier()].iter().all(|f| !f.less_equal(&Top) || f.frontier() == top_chain.borrow()) {
                    cap = None;
                }
            }
        });

        (new_attrs, output_stream)
    }

    fn temporal_base_join(self, data_stream: Stream<G, Valuation>, time_stream: Stream<G, usize>, lhs_attrs: &Vec<String>, rhs_attrs: &Vec<String>, interval: TimeInterval, temporal: Temporal) -> (Vec<String>, Stream<G, Valuation>) {
        println!("temporal base join");
        let (new_attrs, lhs_key_indices, rhs_key_indices) = common_bound_variables(lhs_attrs.clone(), rhs_attrs.clone());
        let mut obs_seq = ObservationSequence::init();
        let top_chain = Antichain::from_elem(Top);

        let process_time = if temporal == ONCE {includes_past} else {includes_future};

        let lhs_fn_relevant_tps = if temporal == ONCE {once_compute_relevant_tp} else {eventually_compute_relevant_tp};
        let lhs_fn_process_time = if temporal == ONCE {once_process_time} else {eventually_process_time};
        // bundle data_input functions of both operators
        let lhs_fn_process_data = if temporal == ONCE {once_fn_process_data} else {eventually_fn_process_data};

        let between = if temporal == ONCE {once_between} else {eventually_between};
        let key_range = if temporal == ONCE {find_relevant_key_range_once} else {find_relevant_key_range_eventually};


        // Sub_key -> usize -> key -> (usize, usize, usize, bool)
        let mut temporal_stash : HashMap<usize, HashMap<Vec<Constant>, HashMap<Vec<Constant>, (usize, usize, usize, bool)>>>  = HashMap::new();
        let mut base_stash : HashMap<usize, HashMap<Vec<Constant>, Vec<Vec<Constant>>>> = HashMap::new();

        let mut tp_to_ts: HashMap<usize, usize> = HashMap::with_capacity(8);
        let mut ts_to_tp: HashMap<usize, (usize, usize)> = HashMap::with_capacity(8);

        let mut received = false;
        let mut lowest_tp_ts = 0;
        let mut highest_tp_ts = 0;

        let mut results = HashMap::new();

        let lhs_pact = key_exchange_non_temporal!(lhs_key_indices.clone());
        let rhs_pact = key_exchange_non_temporal!(rhs_key_indices.clone());

        let output_stream = ternary_frontier( self, data_stream, time_stream, "Temporal_Base_Connective", lhs_pact, rhs_pact, Pipeline, move |capability, _| {
            let mut time_vec = Vec::new();
            let mut lhs_vec = Vec::new();
            let mut rhs_vec = Vec::new();
            let mut cap = Some(capability);
            let mut notificator = FrontierNotificator::new();

            move |time_input, lhs_input, rhs_input, output| {
                time_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        notificator.notify_at(time.delayed(&TimePoint(tp)));
                        let mut relevant_tp_rhs = HashSet::with_capacity(4);

                        data.swap(&mut time_vec);
                        for ts in time_vec.drain(..) {
                            // update obs
                            process_time(&mut tp_to_ts, &mut ts_to_tp, &mut obs_seq, tp, ts, &mut received, &mut lowest_tp_ts, &mut highest_tp_ts);

                            // compute relevant tps
                            relevant_tp_rhs = lhs_fn_relevant_tps(interval, ts, highest_tp_ts, &mut obs_seq);
                        }
                        let rhs_res = lhs_fn_process_time(&mut temporal_stash, &mut obs_seq, highest_tp_ts, relevant_tp_rhs, interval);

                        // given new ts update the structures
                        // attempt join
                        for (tps, vals) in rhs_res {
                            if let Some(tp_base_stash) = base_stash.get(&tps) {
                                let mut res = Vec::new();
                                for val in vals {
                                    let (tmp_key, tmp_non_key) = split_keys(val, &lhs_key_indices);
                                    if let Some(key_base_stash) = tp_base_stash.get(&tmp_key) {
                                        for base_key in key_base_stash {
                                            let mut join_tup = tmp_non_key.clone();
                                            join_tup.append(&mut base_key.clone());
                                            res.push(join_tup);
                                        }
                                    }
                                }
                                results.entry(tp).or_insert_with(|| Vec::new()).append(&mut res);
                            }
                        }
                    } else {
                        output.session(&time).give(vec![]);
                    }
                });

                lhs_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        notificator.notify_at(time.delayed(&TimePoint(tp)));
                        data.swap(&mut lhs_vec);
                        let mut lhs_res = HashMap::new();
                        // process rhs
                        for lhs_tup in lhs_vec.drain(..) {
                            for tmp_tp in lhs_fn_process_data(lhs_tup.clone(), lhs_key_indices.clone(), tp, highest_tp_ts, interval, &mut temporal_stash, &mut obs_seq) {
                                lhs_res.entry(tmp_tp).or_insert_with(|| HashSet::new()).insert(lhs_tup.clone());
                            }
                        }

                        // join
                        for (tps, vals) in lhs_res {
                            if let Some(tp_base_stash) = base_stash.get(&tps) {
                                let mut res = Vec::new();
                                for val in vals {
                                    let (tmp_key, tmp_non_key) = split_keys(val, &lhs_key_indices);
                                    if let Some(key_base_stash) = tp_base_stash.get(&tmp_key) {
                                        for base_key in key_base_stash {
                                            let mut join_tup = tmp_non_key.clone();
                                            join_tup.append(&mut base_key.clone());
                                            res.push(join_tup);
                                        }
                                    }
                                }
                                results.entry(tp).or_insert_with(|| Vec::new()).append(&mut res);
                            }
                        }
                    }
                });

                rhs_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        notificator.notify_at(time.delayed(&TimePoint(tp)));
                        data.swap(&mut rhs_vec);
                        // process rhs
                        for rhs_tup in rhs_vec.drain(..) {
                            let (key, non_key) = split_keys(rhs_tup.clone(), &rhs_key_indices);
                            save_keyed_tuple(&key, &non_key, tp, &mut base_stash);
                            // get relevant
                            // todo since there is an interval it has to go back to the earliest to hit all, key range is not returning a range
                            let k : Vec<&usize> = temporal_stash.keys().collect();
                            if let Some(relevant_tp) = key_range(k, tp) {
                                if let Some(tp_tmp_stash) = temporal_stash.get(&relevant_tp) {
                                    if let Some(keys_tmp_stash) = tp_tmp_stash.get(&key) {
                                        let mut res = Vec::new();
                                        for (tmp_key, tup) in keys_tmp_stash.iter() {
                                            //println!("{:?} -> {:?}", tmp_key, tup);
                                            if tup.3 && between(tup.1, tup.2, tp, interval.is_infinite()) {
                                                let mut join_tup = tmp_key.clone();
                                                join_tup.append(&mut non_key.clone());
                                                res.push(join_tup);
                                            }
                                        }
                                        results.entry(tp).or_insert_with(|| Vec::new()).append(&mut res);
                                    }
                                }
                            }
                        }

                        for (tps, xs) in temporal_stash.clone() {
                            println!("{:?}", tps);
                            for (sub_key, key) in xs.clone() {
                                println!("   {:?}", sub_key);
                                for (full_key, tup) in key.clone() {
                                    println!("     {:?} -> {:?}", full_key, tup);
                                }
                            }
                        }
                    } else {
                        output.session(&time).give(vec![]);
                    }
                });

                if let Some(capas) = cap.as_mut() {
                    results.retain(|send_tp, v| {
                        output.session(&capas.delayed(&TimePoint(*send_tp))).give_iterator(v.drain(..));
                        false
                    });
                }

                notificator.for_each(&[time_input.frontier(), rhs_input.frontier()], |time, _| {
                    if let TimePoint(tp) = time.time().clone() {
                        // connective dictates clean up
                        match temporal {
                            ONCE => {
                                once_clean_up(&mut tp_to_ts, tp, &mut temporal_stash, interval);
                                base_stash.remove(&tp);

                                if let Some(cap) = cap.as_mut() {
                                    cap.downgrade(&TimePoint(tp + 1));
                                }
                            }
                            EVENTUALLY => {
                                let has_ts = tp_to_ts.contains_key(&tp);
                                if !interval.is_infinite() && has_ts {
                                   // eventually_clean_up(&mut tp_to_ts, &mut ts_to_tp, tp, lowest_tp_ts, &mut lhs_stash, lhs_interval)
                                }
                            }
                        }
                    }
                });

                if [lhs_input.frontier(), rhs_input.frontier(), time_input.frontier()].iter().all(|f| !f.less_equal(&Top) || f.frontier() == top_chain.borrow()) {
                    cap = None;
                }
            }
        });

        (new_attrs, output_stream)
    }
}

fn common_bound_variables(fst: Vec<String>, snd: Vec<String>, ) -> (Vec<String>, Vec<usize>, Vec<usize>) {
    let mut new_var_name_order = fst.clone();
    let mut lhs_key_indices = Vec::new();
    let mut rhs_key_indices = Vec::new();

    fst.clone().into_iter().enumerate()
        .for_each(|(i, var_name)| {
            snd.clone().into_iter().enumerate()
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

fn save_keyed_tuple(key: &Vec<Constant>, non_key: &Vec<Constant>, time: usize, stash: &mut HashMap<usize, HashMap<Vec<Constant>, Vec<Vec<Constant>>>>, ) {
    stash.entry(time).or_insert_with(|| HashMap::with_capacity(16)).entry(key.clone())
        .or_insert_with(|| Vec::with_capacity(8)).push(non_key.clone());
}

fn join_matching_tuples<D: Eq + Clone>(lhs_keys: &Vec<D>, lhs_non_keys: &Vec<D>, key_indices : Vec<usize>, rhs_non_keys: &Vec<D>) -> Vec<D> {
    let length = lhs_keys.len() + lhs_non_keys.len() + rhs_non_keys.len();
    let mut tup = Vec::with_capacity(length);

    for k in lhs_non_keys { tup.push(k.clone()) }
    for (val, index) in zip(lhs_keys, key_indices) { tup.insert(index, val.clone()) }
    for k in rhs_non_keys { tup.push(k.clone())}

    tup
}

fn eventually_compute_relevant_tp(interval: TimeInterval, ts: usize, highest_tp_ts: usize, obs_seq: &mut ObservationSequence) -> HashSet<usize> {
    let mut relevant_tp = HashSet::with_capacity(4);
    let lower = interval.get_raw_start() + ts;
    if interval.is_infinite() {
        match obs_seq.associated_upper_bound_ts(lower) {
            Literal(a) => { for i in a..highest_tp_ts + 1 { relevant_tp.insert(i); } }
            InfinityIntervalsReturn::Interval(a, _) => { for i in a..highest_tp_ts + 1 { relevant_tp.insert(i); } }
            _ => {}
        };
    } else {
        let upper = interval.get_raw_end() + ts;
        match obs_seq.associated_interval_ts_exact(lower, upper) {
            Literal(a) => {
                for i in a..highest_tp_ts + 1 { relevant_tp.insert(i); }
            }
            InfinityIntervalsReturn::Interval(a, b) => {
                for i in a..b + 1 { relevant_tp.insert(i); }
            }
            _ => {}
        };
    }

    relevant_tp
}

fn once_compute_relevant_tp(interval: TimeInterval, ts: usize, _dummy: usize, obs_seq: &mut ObservationSequence) -> HashSet<usize> {
    let mut relevant_tp = HashSet::with_capacity(4);
    let a = interval.get_raw_start();
    let lower = if a > ts { None } else { Some(ts - a) };
    if interval.is_infinite() {
        if lower.is_some() {
            match obs_seq.associated_upper_bound_ts(lower.unwrap()) {
                Literal(a) => {
                    for i in 0..a + 1 {
                        relevant_tp.insert(i);
                    }
                }
                InfinityIntervalsReturn::Interval(a, b) => {
                    for i in a..b + 1 { relevant_tp.insert(i); }
                }
                _ => {}
            };
        }
    } else {
        let b = interval.get_raw_end();
        let upper = if b > ts { None } else { Some(ts - b) };

        if lower.is_some() && upper.is_some() {
            //println!("   Search space {}   {}", upper.unwrap(), lower.unwrap());
            match obs_seq.associated_interval_ts_exact(upper.unwrap(), lower.unwrap()) {
                Literal(a) => { relevant_tp.insert(a); }
                InfinityIntervalsReturn::Interval(a, b) => {
                    for i in a..b + 1 { relevant_tp.insert(i); }
                }
                _ => {}
            };
        } else if lower.is_some() {
            //println!("   Search space {}", lower.unwrap());
            match obs_seq.associated_upper_bound_ts(lower.unwrap()) {
                Literal(a) => {
                    for i in 0..a + 1 {
                        relevant_tp.insert(i);
                    }
                }
                InfinityIntervalsReturn::Interval(a, b) => {
                    for i in a..b + 1 { relevant_tp.insert(i); }
                }
                _ => {}
            };
        }
    }

    relevant_tp
}

fn once_process_time(new_beta: &mut HashMap<usize, HashMap<Vec<Constant>, HashMap<Vec<Constant>, (usize, usize, usize, bool)>>>, obs_seq: &mut ObservationSequence, highest_tp_ts: usize, relevant_tp: HashSet<usize>, interval: TimeInterval) ->  HashMap<usize, HashSet<Vec<Constant>>> {
    let mut res = HashMap::new();
    if interval.is_infinite() {
        for (val, range) in process_once_time_infinite_join(new_beta, obs_seq, interval, highest_tp_ts, relevant_tp) {
            for r in range {
                res.entry(r).or_insert_with(|| HashSet::new()).insert(val.clone());
            }
        }
    } else {
        for (val, range) in process_once_time_finite_join(new_beta, obs_seq, interval, relevant_tp) {
            for r in range {
                res.entry(r).or_insert_with(|| HashSet::new()).insert(val.clone());
            }
        }
    }
    res
}

fn eventually_process_time(new_beta: &mut HashMap<usize, HashMap<Vec<Constant>, HashMap<Vec<Constant>, (usize, usize, usize, bool)>>>, obs_seq: &mut ObservationSequence, _highest_tp_ts: usize, relevant_tp: HashSet<usize>, interval: TimeInterval) ->  HashMap<usize, HashSet<Vec<Constant>>> {
    let mut res = HashMap::new();
    if interval.is_infinite() {
        for (val, range) in process_eventually_time_infinite_join(new_beta, obs_seq, interval, relevant_tp) {
            for r in range {
                res.entry(r).or_insert_with(|| HashSet::new()).insert(val.clone());
            }
        }
    } else {
        for (val, range) in process_eventually_time_finite_join(new_beta, obs_seq, interval, relevant_tp) {
            for r in range {
                res.entry(r).or_insert_with(|| HashSet::new()).insert(val.clone());
            }
        }
    }

    res
}

fn includes_future(tp_to_ts: &mut HashMap<usize, usize>, ts_to_tp: &mut HashMap<usize, (usize, usize)>, obs_seq: &mut ObservationSequence, tp: usize, ts: usize, received: &mut bool, lowest_tp_ts: &mut usize, highest_tp_ts: &mut usize) {
    tp_to_ts.entry(tp).or_insert_with(|| ts);
    obs_seq.insert(tp, ts);
    if !*received {
        *lowest_tp_ts = tp;
        *highest_tp_ts = tp;
        *received = true;
        ts_to_tp.entry(ts).or_insert_with(|| (tp, tp));
    } else {
        *lowest_tp_ts = min(*lowest_tp_ts, tp);
        *highest_tp_ts = max(*highest_tp_ts, tp);

        if ts_to_tp.contains_key(&ts) {
            if let Some(tup) = ts_to_tp.get_mut(&ts) {
                tup.0 = min(tup.0, tp);
                tup.1 = max(tup.1, tp);
            }
        } else {
            ts_to_tp.entry(ts).or_insert_with(|| (tp, tp));
        }
    }
}

fn includes_past(tp_to_ts: &mut HashMap<usize, usize>, _ts_to_tp: &mut HashMap<usize, (usize, usize)>, obs_seq: &mut ObservationSequence, tp: usize, ts: usize, received: &mut bool, _lowest_tp_ts: &mut usize, highest_tp_ts: &mut usize) {
    tp_to_ts.entry(tp).or_insert_with(|| ts);
    obs_seq.insert(tp, ts);
    if !*received {
        *highest_tp_ts = tp;
        *received = true;
    } else {
        *highest_tp_ts = max(*highest_tp_ts, tp);
    }
}

fn process_once_time_finite_join(betas : &mut HashMap<usize, HashMap<Vec<Constant>, HashMap<Vec<Constant>, (usize, usize, usize, bool)>>>, obs_seq : &mut ObservationSequence, interval: TimeInterval, relevant_tps : HashSet<usize>) -> HashMap<Vec<Constant>, HashSet<usize>> {
    let mut res : HashMap<Vec<Constant>, HashSet<usize>> = HashMap::with_capacity(8);
    //println!("     relevant tps {:?}", relevant_tps);
    for relevant_tp in relevant_tps {
        if let Some(beta) = betas.get_mut(&relevant_tp) {
            for (_, vals) in beta.iter_mut() {
                for (rec, val) in vals.iter_mut() {
                    let beta_tp = val.0;
                    //println!("     rec {:?}\n     Obs {:?}", rec.clone(), obs_seq.observations);
                    //println!("{beta_tp}  relevant {relevant_tp}");
                    match obs_seq.associated_interval_tp(beta_tp) {
                        Literal(beta_ts) => {
                            //println!("          Literal case {:?}", rec);
                            let lower_bound_ts = beta_ts + interval.get_raw_start();
                            let upper_bound_ts = beta_ts + interval.get_raw_end();

                            //println!("              low {} upper {}", lower_bound_ts, upper_bound_ts);
                            match obs_seq.associated_interval_ts_exact(lower_bound_ts, upper_bound_ts) {
                                Literal(b) => {
                                    //println!("         Literal");
                                    if interval.get_raw_start() == 0 {
                                        //println!("            Literal case {} {}", beta_tp, b);
                                        let x = process_interval(val, beta_tp, b);
                                        if !x.is_empty() {
                                            //println!("        @{beta_tp} {:?}  {:?}", rec.clone(), x.clone());
                                            for n in x {
                                                res.entry(rec.clone()).or_insert_with(|| HashSet::new()).insert(n);
                                            }
                                        }
                                    } else {
                                        let x = process_literal(val, b);
                                        if !x.is_empty() {
                                            //println!("        @{beta_tp} {:?}  {:?}", rec.clone(), x.clone());
                                            for n in x {
                                                res.entry(rec.clone()).or_insert_with(|| HashSet::new()).insert(n);
                                            }
                                        }
                                    }
                                }
                                InfinityIntervalsReturn::Interval(a, b) => {
                                    let low = if interval.get_raw_start() == 0 { beta_tp } else { a };
                                    let x = process_interval(val, low, b);
                                    if !x.is_empty() {
                                        //println!("        @{beta_tp} {:?}  {:?}", rec.clone(), x.clone());
                                        for n in x {
                                            res.entry(rec.clone()).or_insert_with(|| HashSet::new()).insert(n);
                                        }
                                    }
                                }
                                _ => {}
                            }
                        }
                        InfinityIntervalsReturn::Interval(low_ts, up_ts) => {
                            //println!("          Interval case {:?}", rec);
                            let snd_lower_bound_ts = up_ts + interval.get_raw_start();
                            let fst_upper_bound_ts = low_ts + interval.get_raw_end();

                            match obs_seq.associated_interval_ts_inexact(snd_lower_bound_ts, fst_upper_bound_ts) {
                                Literal(b) => {
                                    //println!("              Literal case {} {}", beta_tp, b);
                                    if interval.get_raw_start() == 0 {
                                        let x = process_interval(val, beta_tp, b);
                                        if !x.is_empty() {
                                            //println!("        @{beta_tp} {:?}  {:?}", rec.clone(), x.clone());
                                            for n in x {
                                                res.entry(rec.clone()).or_insert_with(|| HashSet::new()).insert(n);
                                            }
                                        }
                                    } else {
                                        //println!("              process Literal");
                                        let x = process_literal(val, b);
                                        if !x.is_empty() {
                                            //println!("        @{beta_tp} {:?}  {:?}", rec.clone(), x.clone());
                                            for n in x {
                                                res.entry(rec.clone()).or_insert_with(|| HashSet::new()).insert(n);
                                            }
                                        }
                                    }
                                }
                                InfinityIntervalsReturn::Interval(a, b) => {
                                    //println!("              Interval @{}  {} {}\n", beta_tp, a, b);
                                    let low = if interval.get_raw_start() == 0 { beta_tp } else { a };
                                    let x = process_interval(val, low, b);
                                    if !x.is_empty() {
                                        //println!("        @{beta_tp} {:?}  {:?}", rec.clone(), x.clone());
                                        for n in x {
                                            res.entry(rec.clone()).or_insert_with(|| HashSet::new()).insert(n);
                                        }
                                    }
                                }
                                _ => {}
                            }
                        }
                        _ => {}
                    }
                }
            }
        }
    }
    res
}

fn process_once_time_infinite_join(betas : &mut HashMap<usize, HashMap<Vec<Constant>, HashMap<Vec<Constant>, (usize, usize, usize, bool)>>>, obs_seq : &mut ObservationSequence, interval: TimeInterval, highest_tp: usize, relevant_tps : HashSet<usize>) -> HashMap<Vec<Constant>, HashSet<usize>> {
    let mut res : HashMap<Vec<Constant>, HashSet<usize>> = HashMap::with_capacity(8);
    for relevant_tp in relevant_tps {
        if let Some(beta) = betas.get_mut(&relevant_tp) {
            for (_, vals) in beta.iter_mut() {
                for (rec, val) in vals.iter_mut() {
                    let beta_tp = val.0;
                    match obs_seq.associated_interval_tp(beta_tp) {
                        Literal(beta_ts) => {
                            //println!("Literal case");
                            let lower_bound_ts = beta_ts + interval.get_raw_start();
                            match obs_seq.associated_lower_bound_ts(lower_bound_ts) {
                                Literal(a) => {
                                    if interval.get_raw_start() == 0 {
                                        //println!("  0 Literal low {beta_tp} highest {}", highest_tp);
                                        //println!("Val before {:?}", val);
                                        let x = process_interval(val, beta_tp, highest_tp);
                                        // println!("        @{beta_tp} {:?}  {:?}", rec.clone(), x.clone());
                                        if !x.is_empty() {
                                            for n in x {
                                                res.entry(rec.clone()).or_insert_with(|| HashSet::new()).insert(n);
                                            }
                                        }
                                        //println!("Val after {:?}", val);
                                    } else {
                                        //println!("  Literal low {a} highest {}", highest_tp);
                                        let x = process_interval(val, a, highest_tp);
                                        if !x.is_empty() {
                                            //println!("        @{beta_tp} {:?}  {:?}", rec.clone(), x.clone());
                                            for n in x {
                                                res.entry(rec.clone()).or_insert_with(|| HashSet::new()).insert(n);
                                            }
                                        }
                                    }
                                }
                                InfinityIntervalsReturn::Interval(a, b) => {
                                    //println!("  Interval");
                                    let low = if interval.get_raw_start() == 0 { beta_tp } else { a };
                                    let high = if highest_tp > b { highest_tp } else { b };
                                    let x = process_interval(val, low, high);
                                    if !x.is_empty() {
                                        //println!("        @{beta_tp} {:?}  {:?}", rec.clone(), x.clone());
                                        for n in x {
                                            res.entry(rec.clone()).or_insert_with(|| HashSet::new()).insert(n);
                                        }
                                    }
                                }
                                _ => {
                                    if highest_tp >= beta_tp {
                                        if interval.get_raw_start() == 0 {
                                            let x = process_interval(val, beta_tp, highest_tp);
                                            if !x.is_empty() {
                                                //println!("        @{beta_tp} {:?}  {:?}", rec.clone(), x.clone());
                                                for n in x {
                                                    res.entry(rec.clone()).or_insert_with(|| HashSet::new()).insert(n);
                                                }
                                            }
                                        }
                                    }
                                    //println!("   Empty {}", beta_tp);
                                }
                            }
                        }
                        // compute two intervals and get the ts of the overlapping interval and query for tps given the timepoints
                        InfinityIntervalsReturn::Interval(_low_ts, up_ts) => {
                            //println!("Interval case");
                            let snd_lower_bound_ts = up_ts + interval.get_raw_start();
                            // compute potential intersection
                            match obs_seq.associated_lower_bound_ts(snd_lower_bound_ts) {
                                Literal(a) => {
                                    //println!("  Literal");
                                    let low = if interval.get_raw_start() == 0 { beta_tp } else { a };
                                    let x = process_interval(val, low, highest_tp);
                                    if !x.is_empty() {
                                        //println!("        @{beta_tp} {:?}  {:?}", rec.clone(), x.clone());
                                        for n in x {
                                            res.entry(rec.clone()).or_insert_with(|| HashSet::new()).insert(n);
                                        }
                                    }
                                }
                                InfinityIntervalsReturn::Interval(a, b) => {
                                    //println!("  Interval");
                                    let low = if interval.get_raw_start() == 0 { beta_tp } else { a };
                                    let high = if highest_tp > b { highest_tp } else { b };
                                    let x = process_interval(val, low, high);
                                    if !x.is_empty() {
                                        //println!("        @{beta_tp} {:?}  {:?}", rec.clone(), x.clone());
                                        for n in x {
                                            res.entry(rec.clone()).or_insert_with(|| HashSet::new()).insert(n);
                                        }
                                    }
                                }
                                _ => {
                                    if highest_tp >= beta_tp {
                                        if interval.get_raw_start() == 0 {
                                            let x = process_interval(val, beta_tp, highest_tp);
                                            if !x.is_empty() {
                                                //println!("        @{beta_tp} {:?}  {:?}", rec.clone(), x.clone());
                                                for n in x {
                                                    res.entry(rec.clone()).or_insert_with(|| HashSet::new()).insert(n);
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                        }
                        _ => {}
                    }
                }
            }
        }
    }
    //println!("");
    return res
}

fn process_eventually_time_infinite_join(betas : &mut HashMap<usize, HashMap<Vec<Constant>, HashMap<Vec<Constant>, (usize, usize, usize, bool)>>>, obs_seq : &mut ObservationSequence, interval: TimeInterval, relevant_tps : HashSet<usize>) -> HashMap<Vec<Constant>, HashSet<usize>> {
    //println!("Process Alpha Eventually infinite");
    let mut res : HashMap<Vec<Constant>, HashSet<usize>> = HashMap::with_capacity(8);
    for relevant_tp in relevant_tps {
        if let Some(beta) = betas.get_mut(&relevant_tp) {
            for (_, vals) in beta.iter_mut() {
                for (rec, val) in vals.iter_mut() {
                    let beta_tp = val.0;
                    match obs_seq.associated_interval_tp(beta_tp) {
                        Literal(beta_ts) => {
                            //println!("          Literal case @{}", beta_tp);
                            let upper_bound_ts = if beta_ts >= interval.get_raw_start() { beta_ts - interval.get_raw_start() } else { 0 };
                            let out_of_bounds = interval.get_raw_start() > beta_ts;
                            //println!("              low {}      {} {} = {}", upper_bound_ts, beta_ts, interval.get_raw_start(), out_of_bounds);

                            if !out_of_bounds {
                                match obs_seq.associated_upper_bound_ts(upper_bound_ts) {
                                    Literal(b) => {
                                        //println!("              Literal case @{} {}", beta_tp, b);
                                        let up = if interval.get_raw_start() == 0 { beta_ts } else { b };
                                        let x = process_interval(val, 0, up);
                                        //println!("@{} {:?}",beta_tp, x);
                                        if !x.is_empty() {
                                            for n in x {
                                                res.entry(rec.clone()).or_insert_with(|| HashSet::new()).insert(n);
                                            }
                                        }
                                    }
                                    InfinityIntervalsReturn::Interval(_a, b) => {
                                        //println!("              Interval case @{} a{} b{}", beta_tp, a, b);
                                        let up = if interval.get_raw_start() == 0 { beta_tp } else { b };
                                        let x = process_interval(val, 0, up);
                                        //println!("@{} {:?}",beta_tp, x);
                                        if !x.is_empty() {
                                            for n in x {
                                                res.entry(rec.clone()).or_insert_with(|| HashSet::new()).insert(n);
                                            }
                                        }
                                    }
                                    _ => {
                                        if interval.get_raw_start() == 0 {
                                            let x = process_interval(val, 0, beta_tp);
                                            if !x.is_empty() {
                                                //println!("        @{beta_tp} {:?}  {:?}", rec.clone(), x.clone());
                                                for n in x {
                                                    res.entry(rec.clone()).or_insert_with(|| HashSet::new()).insert(n);
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                        }
                        InfinityIntervalsReturn::Interval(low_ts, _up_ts) => {
                            //println!("          Interval case @{}  {} {}", beta_tp, low_ts, up_ts);
                            let higher = if low_ts >= interval.get_raw_start() { low_ts - interval.get_raw_start() } else { 0 };
                            let out_of_bounds = interval.get_raw_start() > low_ts;
                            //println!("           {} {} = {}", low_ts, interval.get_raw_start(), out_of_bounds);

                            if !out_of_bounds {
                                match obs_seq.associated_upper_bound_ts(higher) {
                                    Literal(b) => {
                                        //println!("              Literal case @{} {}", beta_tp, b);
                                        let up = if interval.get_raw_start() == 0 { beta_tp } else { b };
                                        let x = process_interval(val, 0, up);
                                        //println!("@{} {:?}",beta_tp, x);
                                        if !x.is_empty() {
                                            for n in x {
                                                res.entry(rec.clone()).or_insert_with(|| HashSet::new()).insert(n);
                                            }
                                        }
                                    }
                                    InfinityIntervalsReturn::Interval(_a, b) => {
                                        //println!("              Interval @{}  a{} b{}\n", beta_tp, a, b);
                                        let up = if interval.get_raw_start() == 0 { beta_tp } else { b };
                                        let x = process_interval(val, 0, up);
                                        //println!("@{} {:?}",beta_tp, x);
                                        if !x.is_empty() {
                                            for n in x {
                                                res.entry(rec.clone()).or_insert_with(|| HashSet::new()).insert(n);
                                            }
                                        }
                                    }
                                    _ => {
                                        if interval.get_raw_start() == 0 {
                                            let x = process_interval(val, 0, beta_tp);
                                            if !x.is_empty() {
                                                //println!("        @{beta_tp} {:?}  {:?}", rec.clone(), x.clone());
                                                for n in x {
                                                    res.entry(rec.clone()).or_insert_with(|| HashSet::new()).insert(n);
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                        }
                        _ => {}
                    }
                }
            }
        }
    }
    res
}

fn process_eventually_time_finite_join(betas : &mut HashMap<usize, HashMap<Vec<Constant>, HashMap<Vec<Constant>, (usize, usize, usize, bool)>>>, obs_seq : &mut ObservationSequence, interval: TimeInterval, relevant_tps : HashSet<usize>) -> HashMap<Vec<Constant>, HashSet<usize>> {
    //println!("Process Alpha Eventually finite");
    let mut res : HashMap<Vec<Constant>, HashSet<usize>> = HashMap::with_capacity(8);
    for relevant_tp in relevant_tps {
        if let Some(beta) = betas.get_mut(&relevant_tp) {
            for (_, vals) in beta.iter_mut() {
                for (rec, val) in vals.iter_mut() {
                    let beta_tp = val.0;

                    match obs_seq.associated_interval_tp(beta_tp) {
                        Literal(beta_ts) => {
                            //println!("          Literal case");
                            let lower_bound_ts = if beta_ts >= interval.get_raw_end() { beta_ts - interval.get_raw_end() } else { 0 };
                            let upper_bound_ts = if beta_ts >= interval.get_raw_start() { beta_ts - interval.get_raw_start() } else { 0 };
                            let out_of_bounds_negative = interval.get_raw_start() > beta_ts;
                            let zero_ts_satisfied = match obs_seq.zero_ts() {
                                None => { false }
                                Some(low_ts) => {
                                    if !out_of_bounds_negative {
                                        beta_ts - interval.get_raw_start() >= low_ts
                                    } else {
                                        false
                                    }
                                }
                            };
                            let lowest_ts_satisfied = match obs_seq.lowest_ts() {
                                None => { false }
                                Some(lowest_ts) => {
                                    if !out_of_bounds_negative {
                                        lower_bound_ts >= lowest_ts
                                    } else {
                                        false
                                    }
                                }
                            };

                            let lowest_satisfied = (zero_ts_satisfied || lowest_ts_satisfied) && !out_of_bounds_negative;

                            if lowest_satisfied {
                                match obs_seq.associated_interval_ts_exact(lower_bound_ts, upper_bound_ts) {
                                    Literal(b) => {
                                        //println!("              Literal case @{} {}", beta_tp, b);
                                        if interval.get_raw_start() == 0 {
                                            let x = process_interval(val, b, beta_tp);
                                            //println!("{:?}", x);
                                            if !x.is_empty() {
                                                //println!("        @{beta_tp} {:?}  {:?}", rec.clone(), x.clone());
                                                for n in x {
                                                    res.entry(rec.clone()).or_insert_with(|| HashSet::new()).insert(n);
                                                }
                                            }
                                        } else {
                                            let x = process_literal(val, b);
                                            //println!("{:?}", x);
                                            if !x.is_empty() {
                                                //println!("        @{beta_tp} {:?}  {:?}", rec.clone(), x.clone());
                                                for n in x {
                                                    res.entry(rec.clone()).or_insert_with(|| HashSet::new()).insert(n);
                                                }
                                            }
                                        }
                                    }
                                    InfinityIntervalsReturn::Interval(a, b) => {
                                        //println!("              Interval case @{}  a{} b{}", beta_tp, a, b);
                                        let up = if interval.get_raw_start() == 0 { beta_tp } else { b };
                                        let x = process_interval(val, a, up);
                                        //println!("{:?}", x);
                                        if !x.is_empty() {
                                            //println!("        @{beta_tp} {:?}  {:?}", rec.clone(), x.clone());
                                            for n in x {
                                                res.entry(rec.clone()).or_insert_with(|| HashSet::new()).insert(n);
                                            }
                                        }
                                    }
                                    _ => {}
                                }
                            }
                        }
                        InfinityIntervalsReturn::Interval(low_ts, up_ts) => {
                            let lower = if low_ts >= interval.get_raw_end() { low_ts - interval.get_raw_end() } else { 0 };
                            let out_of_bounds_low = interval.get_raw_end() > low_ts;
                            let higher = if up_ts >= interval.get_raw_start() { up_ts - interval.get_raw_start() } else { 0 };
                            let out_of_bounds_higher = interval.get_raw_start() > up_ts;
                            let out_of_bounds_negative = !out_of_bounds_low || !out_of_bounds_higher;

                            let zero_ts_satisfied = match obs_seq.zero_ts() {
                                None => { false }
                                Some(lowest_ts) => {
                                    if !out_of_bounds_low {
                                        low_ts - interval.get_raw_end() >= lowest_ts
                                    } else {
                                        false
                                    }
                                }
                            };
                            let lowest_ts_satisfied = match obs_seq.lowest_ts() {
                                None => { false }
                                Some(lowest_ts) => {
                                    if !out_of_bounds_low {
                                        lower >= lowest_ts
                                    } else {
                                        false
                                    }
                                }
                            };

                            let lowest_satisfied = (zero_ts_satisfied || lowest_ts_satisfied) && !out_of_bounds_negative;
                            //println!("              {:?}  low {} upper {}    {} {} {}", rec, lower, higher, lowest_satisfied, zero_ts_satisfied, lowest_ts_satisfied);
                            if lowest_satisfied {
                                match obs_seq.associated_interval_ts_inexact(lower, higher) {
                                    Literal(b) => {
                                        //println!("              Literal case @{} {}", beta_tp, b);
                                        if interval.get_raw_start() == 0 {
                                            let x = process_interval(val, b, beta_tp);
                                            //println!("{:?}", x);
                                            if !x.is_empty() {
                                                //println!("        @{beta_tp} {:?}  {:?}", rec.clone(), x.clone());
                                                for n in x {
                                                    res.entry(rec.clone()).or_insert_with(|| HashSet::new()).insert(n);
                                                }
                                            }
                                        } else {
                                            let x = process_literal(val, b);
                                            //println!("{:?}", x);
                                            if !x.is_empty() {
                                                //println!("        @{beta_tp} {:?}  {:?}", rec.clone(), x.clone());
                                                for n in x {
                                                    res.entry(rec.clone()).or_insert_with(|| HashSet::new()).insert(n);
                                                }
                                            }
                                        }
                                    }
                                    InfinityIntervalsReturn::Interval(a, b) => {
                                        //println!("              Interval @{}  a{} b{}\n", beta_tp, a, b);
                                        let up = if interval.get_raw_start() == 0 { beta_tp } else { b };
                                        let x = process_interval(val, a, up);
                                        if !x.is_empty() {
                                            //println!("        @{beta_tp} {:?}  {:?}", rec.clone(), x.clone());
                                            for n in x {
                                                res.entry(rec.clone()).or_insert_with(|| HashSet::new()).insert(n);
                                            }
                                        }
                                    }
                                    _ => {}
                                }
                            }
                        }
                        _ => {}
                    }
                }
            }
        }
    }
    res
}

// todo consider infinite
fn join_operation(stash: &mut HashMap<usize, HashMap<Vec<Constant>, HashMap<Vec<Constant>, (usize, usize, usize, bool)>>>, table: HashMap<usize, HashSet<Vec<Constant>>>, result: &mut HashMap<usize, Vec<Valuation>>, table_key_indices: Vec<usize>, stash_temporal: Temporal, interval: TimeInterval, stash_is_lhs: bool) {
    let between = if stash_temporal == ONCE {once_between} else {eventually_between};
    let key_range = if stash_temporal == ONCE {find_relevant_key_range_once} else {find_relevant_key_range_eventually};

    for (tp, vals) in table {
        let k : Vec<&usize> = stash.keys().collect();
        //println!("{:?}  {:?}", k, tp);
        if let Some(relevant_tp) = key_range(k, tp) {
            //println!("      {:?}", relevant_tp);
            if let Some(tmp_stash) = stash.get(&relevant_tp) {
                for val in vals.iter() {
                    //println!("@{tp} lhs {:?}   val: {:?}", stash_is_lhs, val);
                    let (sub_key, non_keys) = split_keys(val.clone(), &table_key_indices);
                    //println!("  subkey {:?}   non_keys {:?}", sub_key, non_keys);
                    if let Some(stash_keys) = tmp_stash.get(&sub_key) {
                        for (stash_key, tup) in stash_keys.iter() {
                            //println!("       stast key: {:?}   {:?}", stash_key, tup);
                            if tup.3 && between(tup.1, tup.2, tp, interval.is_infinite()) {
                                let join_tup = if stash_is_lhs {
                                    // stash_key + non_keys
                                    let mut r = stash_key.clone();
                                    r.append(&mut non_keys.clone());
                                    r
                                } else {
                                    // non_keys + stash_key
                                    let mut r = non_keys.clone();
                                    r.append(&mut stash_key.clone());
                                    r
                                };
                                result.entry(tp).or_insert_with(|| Vec::new()).push(join_tup);
                            }
                        }
                    }
                }

            }
        }
    }
}

fn once_between(low: usize, high: usize, tp: usize, is_inf: bool) -> bool {
    if is_inf {
        low <= tp
    } else {
        low <= tp && tp <= high
    }
}

fn eventually_between(low: usize, high: usize, tp: usize, is_inf: bool) -> bool {
    if is_inf {
        high >= tp
    } else {
        high >= tp && tp >= low
    }
}

fn find_relevant_key_range_once(keys: Vec<&usize>, key: usize) -> Option<usize> {
    let mut keys: Vec<usize> = keys.iter().map(|v| **v).filter(|&k| k <= key).collect();
    keys.sort();
    match keys.last() {
        None => None,
        Some(x) => {Some(*x)}
    }
}

fn find_relevant_key_range_eventually(keys: Vec<&usize>, key: usize) -> Option<usize> {
    let mut keys: Vec<usize> = keys.iter().map(|v| **v).filter(|&k| k >= key).collect();
    keys.sort();
    match keys.first() {
        None => None,
        Some(x) => {Some(*x)}
    }
}


fn process_once_data_infinite_join(tuple: Vec<Constant>, key_indices: Vec<usize>, tp: usize, highest_tp_ts: usize, interval: TimeInterval, betas: &mut HashMap<usize, HashMap<Vec<Constant>, HashMap<Vec<Constant>, (usize, usize, usize, bool)>>>, obs_seq : &mut ObservationSequence) ->  Vec<usize> {
    //println!("Beta infinite in @{}  {:?}", tp, tuple);
    let sub_key = split_keys_ref(&tuple, &key_indices);
    return match obs_seq.associated_interval_tp(tp) {
        Literal(beta_ts) => {
            //println!("Literal Case");
            let lower_bound_ts = beta_ts + interval.get_raw_start();
            //println!("Lower bound {}", lower_bound_ts);
            match obs_seq.associated_lower_bound_ts(lower_bound_ts) {
                Literal(a) => {
                    let low = if interval.get_raw_start() == 0 {tp} else {a};
                    let vals : Vec<usize> = (low..highest_tp_ts+1).collect();
                    //println!("  Literal tp@{}  a{}", low, highest_tp_ts);
                    //println!("  {:?}", (tp, low, highest_tp_ts, true));
                    betas.entry(tp).or_insert_with(|| HashMap::new())
                         .entry(sub_key).or_insert_with(|| HashMap::new())
                         .insert(tuple, (tp, low, highest_tp_ts, true));
                    vals
                }
                InfinityIntervalsReturn::Interval(a, b) => {
                    let low = if interval.get_raw_start() == 0 {tp} else {a};
                    let up = if highest_tp_ts > b {highest_tp_ts} else {b};
                    let vals: Vec<usize> = (low..up+1).collect();
                    //println!("  Interval tp@{}  low {} up {}", tp, low, up);
                    betas.entry(tp).or_insert_with(|| HashMap::new())
                        .entry(sub_key).or_insert_with(|| HashMap::new())
                        .insert(tuple, (tp, low, up, true));
                    vals
                }
                InfinityIntervalsReturn::Empty => {
                    //println!("  Empty");
                    if interval.get_raw_start() == 0 {
                        let vals : Vec<usize> = (tp..highest_tp_ts+1).collect();
                        betas.entry(tp).or_insert_with(|| HashMap::new())
                            .entry(sub_key).or_insert_with(|| HashMap::new())
                            .insert(tuple, (tp, tp, highest_tp_ts, true));
                        //println!("  Empty tp@{}  low {} up {}", tp, tp, highest_tp_ts);
                        vals
                    } else {
                        betas.entry(tp).or_insert_with(|| HashMap::new())
                            .entry(sub_key).or_insert_with(|| HashMap::new())
                            .insert(tuple, (tp, 0, 0, false));
                        vec![]
                    }
                }
            }
        }
        // compute two intervals and get the ts of the overlapping interval and query for tps given the timepoints
        InfinityIntervalsReturn::Interval(_low_ts, up_ts) => {
            //println!("Interval Case");
            let snd_lower_bound_ts = up_ts + interval.get_raw_start();
            // compute potential intersection
            match obs_seq.associated_lower_bound_ts(snd_lower_bound_ts) {
                Literal(a) => {
                    //println!("  Literal tp@{}  a{}", tp, a);
                    let low = if interval.get_raw_start() == 0 {tp} else {a};
                    let vals : Vec<usize> = (low..highest_tp_ts+1).collect();
                    //println!("  Literal tp@{}  low {} up {}", tp, low, highest_tp_ts);
                    betas.entry(tp).or_insert_with(|| HashMap::new())
                        .entry(sub_key).or_insert_with(|| HashMap::new())
                        .insert(tuple, (tp, low, highest_tp_ts, true));
                    vals
                }
                InfinityIntervalsReturn::Interval(a, b) => {
                    //println!("  Interval tp@{}  a{} b{}", tp, a, b);
                    let low = if interval.get_raw_start() == 0 {tp} else {a};
                    let up= if highest_tp_ts > b {highest_tp_ts} else {b};
                    let vals: Vec<usize> = (low..up+1).collect();
                    //println!("  Interval tp@{}  low {} up {}", tp, low, up);
                    betas.entry(tp).or_insert_with(|| HashMap::new())
                        .entry(sub_key).or_insert_with(|| HashMap::new())
                        .insert(tuple, (tp, low, up, true));
                    vals
                }
                _ => {
                    //println!("  Empty");
                    betas.entry(tp).or_insert_with(|| HashMap::new())
                        .entry(sub_key).or_insert_with(|| HashMap::new())
                        .insert(tuple, (tp, 0, 0, false));
                    vec![]
                }
            }
        }
        _ => {
            //println!("Infinity Case");
            if interval.get_raw_start() == 0 {
                betas.entry(tp).or_insert_with(|| HashMap::new())
                    .entry(sub_key).or_insert_with(|| HashMap::new())
                    .insert(tuple, (tp, tp, tp, true));
                vec![tp]
            } else {
                betas.entry(tp).or_insert_with(|| HashMap::new())
                    .entry(sub_key).or_insert_with(|| HashMap::new())
                    .insert(tuple, (tp, 0, 0, false));
                vec![]
            }
        }
    };
}

fn process_once_data_finite_join(tuple: Vec<Constant>, key_indices: Vec<usize>, tp: usize, interval: TimeInterval, betas: &mut HashMap<usize, HashMap<Vec<Constant>, HashMap<Vec<Constant>, (usize, usize, usize, bool)>>>, obs_seq : &mut ObservationSequence) ->  Vec<usize> {
    //println!("      Process Beta Finite");
    //println!("      Rec {:?}     OBS: {:?}", tuple.clone(), obs_seq.observations);
    let sub_key = split_keys_ref(&tuple, &key_indices);
    return match obs_seq.associated_interval_tp(tp) {
        Literal(beta_ts) => {
            //println!("          Literal case {:?}", tuple);
            let lower_bound_ts = beta_ts + interval.get_raw_start();
            let upper_bound_ts = beta_ts + interval.get_raw_end();

            match obs_seq.associated_interval_ts_exact(lower_bound_ts, upper_bound_ts) {
                Literal(b) => {
                    //println!("              Literal @{}  b{}\n", tp, b);
                    if interval.get_raw_start() == 0 {
                        let vals : Vec<usize> = (tp..b+1).collect();
                        betas.entry(tp).or_insert_with(|| HashMap::new())
                            .entry(sub_key).or_insert_with(|| HashMap::new())
                            .insert(tuple, (tp, tp, b, true));
                        vals
                    } else {
                        betas.entry(tp).or_insert_with(|| HashMap::new())
                            .entry(sub_key).or_insert_with(|| HashMap::new())
                            .insert(tuple, (tp, b, b, true));
                        vec![b]
                    }
                }
                InfinityIntervalsReturn::Interval(a, b) => {
                    //println!("              Interval @{}  a{} b{}\n", tp, a, b);
                    if interval.get_raw_start() == 0 {
                        let vals : Vec<usize> = (tp..b+1).collect();
                        betas.entry(tp).or_insert_with(|| HashMap::new())
                            .entry(sub_key).or_insert_with(|| HashMap::new())
                            .insert(tuple, (tp, tp, b, true));
                        vals
                    } else {
                        let vals : Vec<usize> = (a..b+1).collect();
                        betas.entry(tp).or_insert_with(|| HashMap::new())
                            .entry(sub_key).or_insert_with(|| HashMap::new())
                            .insert(tuple, (tp, a, b, true));
                        vals
                    }
                }
                _ => {
                    //println!("              Interval Empty @{}\n", tp);
                    if interval.get_raw_start() == 0 {
                        betas.entry(tp).or_insert_with(|| HashMap::new())
                            .entry(sub_key).or_insert_with(|| HashMap::new())
                            .insert(tuple, (tp, tp, tp, true));
                        vec![tp]
                    } else {
                        betas.entry(tp).or_insert_with(|| HashMap::new())
                            .entry(sub_key).or_insert_with(|| HashMap::new())
                            .insert(tuple, (tp, 0, 0, false));
                        vec![]
                    }
                }
            }
        }
        // compute two intervals and get the ts of the overlapping interval and query for tps given the timepoints
        InfinityIntervalsReturn::Interval(low_ts, up_ts) => {
            //println!("          Interval case {} {} {:?}", low_ts, up_ts, tuple);
            let snd_lower_bound_ts = up_ts + interval.get_raw_start();
            let fst_upper_bound_ts = low_ts + interval.get_raw_end();

            // the interval upper bound is not certain hence it cannot include the literal to the right
            //println!("{:?}", obs_seq.observations);
            match obs_seq.associated_interval_ts_inexact(snd_lower_bound_ts, fst_upper_bound_ts) {
                Literal(b) => {
                    //println!("              Literal @{}  {} a{} b{}\n", tp, b, snd_lower_bound_ts, fst_upper_bound_ts);
                    if interval.get_raw_start() == 0 {
                        let vals : Vec<usize> = (tp..b+1).collect();
                        betas.entry(tp).or_insert_with(|| HashMap::new())
                            .entry(sub_key).or_insert_with(|| HashMap::new())
                            .insert(tuple, (tp, tp, b, true));
                        vals
                    } else {
                        betas.entry(tp).or_insert_with(|| HashMap::new())
                            .entry(sub_key).or_insert_with(|| HashMap::new())
                            .insert(tuple, (tp, b, b, true));
                        vec![b]
                    }
                }
                InfinityIntervalsReturn::Interval(a, b) => {
                    //println!("              Interval @{}  a{} b{}\n", tp, a, b);
                    if interval.get_raw_start() == 0 {
                        let vals : Vec<usize> = (tp..b+1).collect();
                        betas.entry(tp).or_insert_with(|| HashMap::new())
                            .entry(sub_key).or_insert_with(|| HashMap::new())
                            .insert(tuple, (tp, tp, b, true));
                        vals
                    } else {
                        let vals : Vec<usize> = (a..b+1).collect();
                        betas.entry(tp).or_insert_with(|| HashMap::new())
                            .entry(sub_key).or_insert_with(|| HashMap::new())
                            .insert(tuple, (tp, a, b, true));
                        vals
                    }
                }
                _ => {
                    // println!("              Interval Empty @{}\n", tp);
                    if interval.get_raw_start() == 0 {
                        betas.entry(tp).or_insert_with(|| HashMap::new())
                            .entry(sub_key).or_insert_with(|| HashMap::new())
                            .insert(tuple, (tp, tp, tp, true));
                        vec![tp]
                    } else {
                        betas.entry(tp).or_insert_with(|| HashMap::new())
                            .entry(sub_key).or_insert_with(|| HashMap::new())
                            .insert(tuple, (tp, 0, 0, false));
                        vec![]
                    }
                }
            }
        }
        _ => {
            //println!("              Match Empty @{}", tp);
            if interval.get_raw_start() == 0 {
                betas.entry(tp).or_insert_with(|| HashMap::new())
                    .entry(sub_key).or_insert_with(|| HashMap::new())
                    .insert(tuple, (tp, tp, tp, true));
                vec![tp]
            } else {
                betas.entry(tp).or_insert_with(|| HashMap::new())
                    .entry(sub_key).or_insert_with(|| HashMap::new())
                    .insert(tuple, (tp, 0, 0, false));
                vec![]
            }
        }
    }
}


fn process_eventually_data_infinite_join(tuple: Vec<Constant>, key_indices: Vec<usize>, tp: usize, interval: TimeInterval, betas: &mut HashMap<usize, HashMap<Vec<Constant>, HashMap<Vec<Constant>, (usize, usize, usize, bool)>>>, obs_seq : &mut ObservationSequence) ->  Vec<usize> {
    //println!("      Process Beta Eventually infinite");
    let sub_key = split_keys_ref(&tuple, &key_indices);
    return match obs_seq.associated_interval_tp(tp) {
        Literal(beta_ts) => {
            //println!("          Literal case");
            let upper_bound_ts = if beta_ts >= interval.get_raw_start() {beta_ts - interval.get_raw_start()} else {0};
            let out_of_bounds = interval.get_raw_start() > beta_ts;
            //println!("          @{} [{}]", tp, upper_bound_ts);
            if !out_of_bounds {
                match obs_seq.associated_interval_ts_exact(upper_bound_ts, upper_bound_ts) {
                    Literal(b) => {
                        //println!("              Literal @{}  b{}\n", tp, b);
                        let irrelevant = tp == 0 && interval.get_raw_start() != 0;
                        if !irrelevant {
                            let up = if interval.get_raw_start() == 0 {tp} else {b};
                            let vals : Vec<usize> = (0..up+1).collect();
                            betas.entry(tp).or_insert_with(|| HashMap::new())
                                .entry(sub_key).or_insert_with(|| HashMap::new())
                                .insert(tuple, (tp, 0, up, true));
                            vals
                        } else {
                            vec![]
                        }
                    }
                    InfinityIntervalsReturn::Interval(_a, b) => {
                        //println!("              Interval @{}  a{} b{}\n", tp, a, b);
                        let up = if interval.get_raw_start() == 0 {tp} else {b};
                        let vals : Vec<usize> = (0..up+1).collect();
                        betas.entry(tp).or_insert_with(|| HashMap::new())
                            .entry(sub_key).or_insert_with(|| HashMap::new())
                            .insert(tuple, (tp, 0, up, true));
                        vals
                    }
                    InfinityIntervalsReturn::Empty => {
                        //println!("              Interval Empty @{}\n", tp);
                        if interval.get_raw_start() == 0 {
                            betas.entry(tp).or_insert_with(|| HashMap::new())
                                .entry(sub_key).or_insert_with(|| HashMap::new())
                                .insert(tuple, (tp, 0, tp, true));
                            vec![tp]
                        } else {
                            betas.entry(tp).or_insert_with(|| HashMap::new())
                                .entry(sub_key).or_insert_with(|| HashMap::new())
                                .insert(tuple, (tp, 0, 0, false));
                            vec![]
                        }
                    }
                }
            } else {
                betas.entry(tp).or_insert_with(|| HashMap::new())
                    .entry(sub_key).or_insert_with(|| HashMap::new())
                    .insert(tuple, (tp, 0, 0, false));
                vec![]
            }
        }
        // compute two intervals and get the ts of the overlapping interval and query for tps given the timepoints
        InfinityIntervalsReturn::Interval(low_ts, _up_ts) => {
            //println!("          Interval case {} {}", low_ts, up_ts);
            //let lower = if up_ts >= interval.get_raw_end() {up_ts - interval.get_raw_end()} else {0};
            //println!("          up_ts {} - b{} == {}", up_ts, interval.get_raw_end(), (up_ts as i64 - interval.get_raw_end() as i64));
            let higher = if low_ts >= interval.get_raw_start() {low_ts - interval.get_raw_start()} else {0};
            let out_of_bounds = interval.get_raw_start() > low_ts;
            //println!("          low_ts {} - a{} == {}", low_ts, interval.get_raw_start(), (low_ts as i64 - interval.get_raw_start() as i64));

            if !out_of_bounds {
                match obs_seq.associated_lower_bound_ts(higher) {
                    Literal(b) => {
                        //println!("              Literal @{}  {} a{}\n", tp, b, higher);
                        let up = if interval.get_raw_start() == 0 {tp} else {b};
                        let vals : Vec<usize> = (0..up+1).collect();
                        betas.entry(tp).or_insert_with(|| HashMap::new())
                            .entry(sub_key).or_insert_with(|| HashMap::new())
                            .insert(tuple, (tp, 0, up, true));
                        vals
                    }
                    InfinityIntervalsReturn::Interval(_a, b) => {
                        //println!("              Interval @{}  a{} b{}\n", tp, a, b);
                        let up = if interval.get_raw_start() == 0 {tp} else {b};
                        let vals : Vec<usize> = (0..up+1).collect();
                        betas.entry(tp).or_insert_with(|| HashMap::new())
                            .entry(sub_key).or_insert_with(|| HashMap::new())
                            .insert(tuple, (tp, 0, up, true));
                        vals
                    }
                    InfinityIntervalsReturn::Empty => {
                        //println!("              Interval Empty @{}\n", tp);
                        if interval.get_raw_start() == 0 {
                            let vals : Vec<usize> = (0..tp+1).collect();
                            betas.entry(tp).or_insert_with(|| HashMap::new())
                                .entry(sub_key).or_insert_with(|| HashMap::new())
                                .insert(tuple, (tp, 0, tp, true));
                            vals
                        } else {
                            betas.entry(tp).or_insert_with(|| HashMap::new())
                                .entry(sub_key).or_insert_with(|| HashMap::new())
                                .insert(tuple, (tp, 0, 0, false));
                            vec![]
                        }
                    }
                }
            } else {
                betas.entry(tp).or_insert_with(|| HashMap::new())
                    .entry(sub_key).or_insert_with(|| HashMap::new())
                    .insert(tuple, (tp, 0, 0, false));
                vec![]
            }
        }
        _ => {
            //println!("              Match Empty @{}", tp);
            if interval.get_raw_start() == 0 {
                let vals : Vec<usize> = (0..tp+1).collect();
                betas.entry(tp).or_insert_with(|| HashMap::new())
                    .entry(sub_key).or_insert_with(|| HashMap::new())
                    .insert(tuple, (tp, 0, tp, true));
                vals
            } else {
                betas.entry(tp).or_insert_with(|| HashMap::new())
                    .entry(sub_key).or_insert_with(|| HashMap::new())
                    .insert(tuple, (tp, 0, 0, false));
                vec![]
            }
        }
    }
}

fn process_eventually_data_finite_join(tuple: Vec<Constant>, key_indices: Vec<usize>, tp: usize, interval: TimeInterval, betas: &mut HashMap<usize,HashMap<Vec<Constant>, HashMap<Vec<Constant>, (usize, usize, usize, bool)>>>, obs_seq : &mut ObservationSequence) ->  Vec<usize> {
    //println!("      Process Beta Eventually Finite");
    let sub_key = split_keys_ref(&tuple, &key_indices);
    return match obs_seq.associated_interval_tp(tp) {
        Literal(beta_ts) => {
            //println!("          Literal case");
            let lower_bound_ts = if beta_ts >= interval.get_raw_end() {beta_ts - interval.get_raw_end()} else {0};
            let upper_bound_ts = if beta_ts >= interval.get_raw_start() {beta_ts - interval.get_raw_start()} else {0};
            let out_of_bounds_negative = interval.get_raw_start() > beta_ts;
            // check if lower_bound_ts exists or lowest exists
            let zero_ts_satisfied = match obs_seq.zero_ts() {
                None => {false}
                Some(low_ts) => {
                    if !out_of_bounds_negative {
                        beta_ts - interval.get_raw_start() >= low_ts
                    } else {
                        false
                    }
                }
            };
            let lowest_ts_satisfied = match obs_seq.lowest_ts() {
                None => {false}
                Some(lowest_ts) => {
                    if !out_of_bounds_negative {
                        lower_bound_ts >= lowest_ts
                    } else {
                        false
                    }
                }
            };

            let lowest_satisfied = (zero_ts_satisfied || lowest_ts_satisfied ) && !out_of_bounds_negative;
            //println!("              {:?}   low {} upper {}    {}", tuple, lower_bound_ts, upper_bound_ts, lowest_satisfied);
            if lowest_satisfied {
                match obs_seq.associated_interval_ts_exact(lower_bound_ts, upper_bound_ts) {
                    Literal(b) => {
                        //println!("              Literal @{}  b{}\n", tp, b);
                        let irrelevant = tp == 0 && interval.get_raw_start() != 0;
                        if !irrelevant {
                            let up = if interval.get_raw_start() == 0 {tp} else {b};
                            let vals : Vec<usize> = (b..up+1).collect();
                            betas.entry(tp).or_insert_with(|| HashMap::new())
                                .entry(sub_key).or_insert_with(|| HashMap::new())
                                .insert(tuple, (tp, b, up, true));
                            vals
                        } else {
                            vec![]
                        }
                    }
                    InfinityIntervalsReturn::Interval(a, b) => {
                        //println!("              Interval @{}  a{} b{}\n", tp, a, b);
                        let up = if interval.get_raw_start() == 0 {tp} else {b};
                        let vals : Vec<usize> = (a..up+1).collect();
                        betas.entry(tp).or_insert_with(|| HashMap::new())
                            .entry(sub_key).or_insert_with(|| HashMap::new())
                            .insert(tuple, (tp, a, up, true));
                        vals
                    }
                    InfinityIntervalsReturn::Empty => {
                        //println!("              Literal Empty @{}\n", tp);
                        if interval.get_raw_start() == 0 {
                            betas.entry(tp).or_insert_with(|| HashMap::new())
                                .entry(sub_key).or_insert_with(|| HashMap::new())
                                .insert(tuple, (tp, tp, tp, true));
                            vec![tp]
                        } else {
                            betas.entry(tp).or_insert_with(|| HashMap::new())
                                .entry(sub_key).or_insert_with(|| HashMap::new())
                                .insert(tuple, (tp, 0, 0, false));
                            vec![]
                        }
                    }
                }
            } else {
                if interval.get_raw_start() == 0 {
                    betas.entry(tp).or_insert_with(|| HashMap::new())
                        .entry(sub_key).or_insert_with(|| HashMap::new())
                        .insert(tuple, (tp, tp, tp, true));
                    vec![tp]
                } else {
                    betas.entry(tp).or_insert_with(|| HashMap::new())
                        .entry(sub_key).or_insert_with(|| HashMap::new())
                        .insert(tuple, (tp, 0, 0, false));
                    vec![]
                }
            }
        }
        // compute two intervals and get the ts of the overlapping interval and query for tps given the timepoints
        InfinityIntervalsReturn::Interval(low_ts, up_ts) => {
            //println!("          Interval case {} {}", low_ts, up_ts);
            let lower = if low_ts >= interval.get_raw_end() {low_ts - interval.get_raw_end()} else {0};
            let out_of_bounds_low = interval.get_raw_end() > low_ts;

            let higher = if up_ts >= interval.get_raw_start() {up_ts - interval.get_raw_start()} else {0};
            let out_of_bounds_higher = interval.get_raw_start() > up_ts;

            let out_of_bounds_negative = !out_of_bounds_low || !out_of_bounds_higher;

            let zero_ts_satisfied = match obs_seq.zero_ts() {
                None => {false}
                Some(lowest_ts) => {
                    if !out_of_bounds_low {
                        low_ts - interval.get_raw_end() >= lowest_ts
                    } else {
                        false
                    }
                }
            };
            let lowest_ts_satisfied = match obs_seq.lowest_ts() {
                None => {false}
                Some(lowest_ts) => {
                    if !out_of_bounds_low {
                        lower >= lowest_ts
                    } else {
                        false
                    }
                }
            };

            let lowest_satisfied = (zero_ts_satisfied || lowest_ts_satisfied ) && !out_of_bounds_negative;
            //println!("          low_ts {} - a{} == {}", low_ts, interval.get_raw_start(), (low_ts as i64 - interval.get_raw_start() as i64));
            //println!("              {:?}  low {} upper {}    {}", tuple, lower, higher, lowest_satisfied);
            if lowest_satisfied {
                match obs_seq.associated_interval_ts_inexact(lower, higher) {
                    Literal(b) => {
                        //println!("              Literal @{}  {} a{} b{}\n", tp, b, lower, higher);
                        let up = if interval.get_raw_start() == 0 {tp} else {b};
                        let vals : Vec<usize> = (b..up+1).collect();
                        betas.entry(tp).or_insert_with(|| HashMap::new())
                            .entry(sub_key).or_insert_with(|| HashMap::new())
                            .insert(tuple, (tp, b, up, true));
                        vals
                    }
                    InfinityIntervalsReturn::Interval(a, b) => {
                        //println!("              Interval @{}  a{} b{}\n", tp, a, b);
                        let up = if interval.get_raw_start() == 0 {tp} else {b};
                        let vals : Vec<usize> = (a..up+1).collect();
                        betas.entry(tp).or_insert_with(|| HashMap::new())
                            .entry(sub_key).or_insert_with(|| HashMap::new())
                            .insert(tuple, (tp, a, up, true));
                        //println!("{:?}", vals);
                        vals
                    }
                    InfinityIntervalsReturn::Empty => {
                        //println!("              Interval Empty @{}\n", tp);
                        if interval.get_raw_start() == 0 {
                            betas.entry(tp).or_insert_with(|| HashMap::new())
                                .entry(sub_key).or_insert_with(|| HashMap::new())
                                .insert(tuple, (tp, tp, tp, true));
                            vec![tp]
                        } else {
                            betas.entry(tp).or_insert_with(|| HashMap::new())
                                .entry(sub_key).or_insert_with(|| HashMap::new())
                                .insert(tuple, (tp, 0, 0, false));
                            vec![]
                        }
                    }
                }
            } else {
                if interval.get_raw_start() == 0 {
                    betas.entry(tp).or_insert_with(|| HashMap::new())
                        .entry(sub_key).or_insert_with(|| HashMap::new())
                        .insert(tuple, (tp, tp, tp, true));
                    vec![tp]
                } else {
                    betas.entry(tp).or_insert_with(|| HashMap::new())
                        .entry(sub_key).or_insert_with(|| HashMap::new())
                        .insert(tuple, (tp, 0, 0, false));
                    vec![]
                }
            }
        }
        _ => {
            //println!("              Match Empty @{}", tp);
            if interval.get_raw_start() == 0 {
                betas.entry(tp).or_insert_with(|| HashMap::new())
                    .entry(sub_key).or_insert_with(|| HashMap::new())
                    .insert(tuple, (tp, tp, tp, true));
                vec![tp]
            } else {
                betas.entry(tp).or_insert_with(|| HashMap::new())
                    .entry(sub_key).or_insert_with(|| HashMap::new())
                    .insert(tuple, (tp, 0, 0, false));
                vec![]
            }
        }
    }
}

fn once_fn_process_data(tuple: Vec<Constant>, key_indices: Vec<usize>, tp: usize, highest_tp_ts: usize, interval: TimeInterval, beta: &mut HashMap<usize, HashMap<Vec<Constant>, HashMap<Vec<Constant>, (usize, usize, usize, bool)>>>, obs_seq: &mut ObservationSequence) -> Vec<usize> {
    if interval.is_infinite() {
        // infinite interval
        process_once_data_infinite_join(tuple, key_indices, tp, highest_tp_ts, interval, beta, obs_seq)
    } else {
        // finite interval
        process_once_data_finite_join(tuple, key_indices, tp, interval, beta, obs_seq)
    }
}

fn eventually_fn_process_data(tuple: Vec<Constant>, key_indices: Vec<usize>, tp: usize, _highest_tp_ts: usize, interval: TimeInterval, beta: &mut HashMap<usize, HashMap<Vec<Constant>, HashMap<Vec<Constant>, (usize, usize, usize, bool)>>>, obs_seq: &mut ObservationSequence) -> Vec<usize> {
    if interval.is_infinite() {
        // infinite interval
        process_eventually_data_infinite_join(tuple.clone(), key_indices, tp, interval, beta, obs_seq)
    } else {
        // finite interval
        process_eventually_data_finite_join(tuple.clone(), key_indices, tp, interval, beta, obs_seq)
    }
}

fn once_clean_up(tp_to_ts: &mut HashMap<usize, usize>, tp: usize, stash: &mut HashMap<usize, HashMap<Vec<Constant>, HashMap<Vec<Constant>, (usize, usize, usize, bool)>>>, interval: TimeInterval) {
    if let Some(frontier_ts) = tp_to_ts.get(&tp) {
        // compute highest tp
        let highest_ts = *frontier_ts;
        stash.retain(|k, _v| {
            // the output is the problem
            if let Some(beta_ts) = tp_to_ts.get(k) {
                let beta_high = beta_ts + interval.get_raw_end();
                !(highest_ts > beta_high)
            } else {
                true
            }
        });
    }
}

fn eventually_clean_up(tp_to_ts: &mut HashMap<usize, usize>, ts_to_tp: &mut HashMap<usize, (usize, usize)>, tp: usize, lowest_tp_ts: usize, stash: &mut HashMap<usize, HashMap<Vec<Constant>, HashMap<Vec<Constant>, (usize, usize, usize, bool)>>>, interval: TimeInterval) {
    let b = interval.get_raw_end();
    // get the ts of the frontier tp
    let current_ts = *tp_to_ts.entry(tp).or_default();
    // get all tps for this ts and below
    if !(b > current_ts) {
        let cut_off = current_ts - b;
        let mut to_remove = Vec::new();
        if let Some((_low, up)) = ts_to_tp.get_mut(&cut_off) {
            let range: Vec<usize> = (lowest_tp_ts..(*up + 1)).collect();
            to_remove = range;
        }
        for t in to_remove {
            stash.remove(&t);
        }
    }
}

fn eventually_clean_up_time(lhs_interval: TimeInterval, rhs_interval: TimeInterval, tp_to_ts: &mut HashMap<usize, usize>, ts_to_tp: &mut HashMap<usize, (usize, usize)>, tp: usize, lowest_tp_ts: usize) -> Vec<usize> {
    let b = max(lhs_interval.get_raw_end(), rhs_interval.get_raw_end());
    // get the ts of the frontier tp
    let current_ts = *tp_to_ts.entry(tp).or_default();
    // get all tps for this ts and below
    if !(b > current_ts) {
        let cut_off = current_ts - b;
        let mut to_remove = Vec::new();
        if let Some((_low, up)) = ts_to_tp.get_mut(&cut_off) {
            let range: Vec<usize> = (lowest_tp_ts..(*up + 1)).collect();
            to_remove = range;
        }
        to_remove
    } else {
        vec![]
    }
}

#[cfg(test)]
mod tests {
    use crate::operators::merged_operators::merged_operator::{eventually_between, find_relevant_key_range_eventually, find_relevant_key_range_once, once_between};

    #[test]
    fn find_relevant_once() {
        let keys = vec![&1usize,&2usize,&5usize,&6usize,&8usize,&12usize];
        assert_eq!(12, find_relevant_key_range_once(keys.clone(), 12).unwrap());
        assert_eq!(8, find_relevant_key_range_once(keys.clone(), 11).unwrap());
        assert_eq!(6, find_relevant_key_range_once(keys.clone(), 6).unwrap());
        assert_eq!(6, find_relevant_key_range_once(keys.clone(), 7).unwrap());
        assert_eq!(1, find_relevant_key_range_once(keys.clone(), 1).unwrap());
        assert_eq!(None, find_relevant_key_range_once(keys, 0));
    }

    #[test]
    fn find_relevant_eventually() {
        let keys = vec![&1usize,&2usize,&5usize,&6usize,&8usize,&12usize];
        assert_eq!(12, find_relevant_key_range_eventually(keys.clone(), 11).unwrap());
        assert_eq!(6, find_relevant_key_range_eventually(keys.clone(), 6).unwrap());
        assert_eq!(1, find_relevant_key_range_eventually(keys.clone(), 1).unwrap());
        assert_eq!(1, find_relevant_key_range_eventually(keys, 0).unwrap());
        assert_eq!(None, find_relevant_key_range_eventually(vec![], 6));
    }

    #[test]
    fn between_once() {
        assert_eq!(once_between(10, 12, 11, false), true);
        assert_eq!(once_between(10, 12, 13, false), false);
        assert_eq!(once_between(10, 12, 8, false), false);

        assert_eq!(once_between(10, 12, 11, true), true);
        assert_eq!(once_between(10, 12, 13, true), true);
        assert_eq!(once_between(10, 12, 8, true), false);
    }

    #[test]
    fn between_eventually() {
        assert_eq!(eventually_between(10, 12, 11, false), true);
        assert_eq!(eventually_between(10, 12, 13, false), false);
        assert_eq!(eventually_between(10, 12, 8, false), false);

        assert_eq!(eventually_between(10, 12, 11, true), true);
        assert_eq!(eventually_between(10, 12, 13, true), false);
        assert_eq!(eventually_between(10, 12, 8, true), true);
    }
}