use std::collections::HashMap;
use timely::dataflow::{Scope, Stream};
use timely::dataflow::channels::pact::Pipeline;
use timely::dataflow::operators::{Exchange, Filter, Operator};
use crate::constants::calculate_hash;
use crate::operators::non_temporal_shared_functions::{find_common_bound_variables, split_keys_ref};
use crate::types::{OperatorOptions, Valuation, TDataTime};
use crate::types::TDataTime::TimePoint;
use crate::parser::formula_syntax_tree::Constant;
use timely::dataflow::operators::Map;

pub trait SupportOperators<G: Scope<Timestamp = TDataTime>> {
    fn distribute(&self, visitor: &mut usize, side: bool, lhs_attrs: &Vec<String>, rhs_attrs: &Vec<String>) -> Stream<G, Valuation>;

    fn exhaust(&self, visitor: &mut usize, time_stream: Stream<G, usize>, options: OperatorOptions) -> Stream<G, Valuation>;

    fn filter_top(&self) -> Stream<G, Valuation>;
}

impl<G: Scope<Timestamp = TDataTime>> SupportOperators<G> for Stream<G, Valuation> {
    // // has to be used before temporal operators to ensure that each worker receives all necessary metadata
    fn distribute(&self, visitor: &mut usize, side: bool, lhs_attrs: &Vec<String>, rhs_attrs: &Vec<String>) -> Stream<G, Valuation> {
        *visitor = visitor.clone() + 1;
        let peers = self.scope().peers() as u64;
        let (_, lhs_key_indices, rhs_key_indices) =
            find_common_bound_variables(lhs_attrs.clone(), rhs_attrs.clone());

        let key_indices = if side {
            lhs_key_indices
        } else {
            if rhs_key_indices.is_empty() {
                let mut tmp = Vec::with_capacity(rhs_attrs.len());
                for i in 0..rhs_attrs.len() {
                    tmp.push(i);
                }
                tmp
            } else {
                rhs_key_indices
            }
        };

        let output = self
            .flat_map(move |data| {
                let range =
                    // empty vectors on the right hand side should be processed on one worker
                    if !data.is_empty() || !side {
                        let k1 = split_keys_ref(&data, &key_indices);
                        let hash = calculate_hash(&k1);
                        let index = hash % peers;
                        index..index + 1
                    } else {
                        0..peers
                    };
                range.map(move |i| (i, data.clone()))
            })
            .exchange(|ix| ix.0)
            .map(|i| i.1);

        output
    }

    fn exhaust(&self, visitor: &mut usize, time_stream: Stream<G, usize>, options: OperatorOptions) -> Stream<G, Valuation> {
        *visitor = visitor.clone() + 1;
        let mut vector1 = Vec::new();
        let mut vector2 = Vec::new();


        let out_stream = match options.get_output_mode() {
            0 => {//write to file at the end
                self.unary(Pipeline, "Exhaust", |_,_| {
                    move |input, output| {
                        input.for_each(|time, data| {
                            if let TimePoint(_) = time.time() {
                                data.swap(&mut vector1);
                                output.session(&time).give_iterator(vector1.drain(..))
                            }
                        });
                    }
                })
            },
            1 => {//print to stdin
                let mut stash : Vec<(usize, Vec<Constant>)> = Vec::with_capacity(8);
                let mut tp_to_ts = HashMap::with_capacity(8);
                self.binary(&time_stream, Pipeline, Pipeline, "Stdout", move |_,_| move |data_input, time_input, _output| {
                    time_input.for_each(|t, data| {
                        if let TimePoint(tp) = t.time() {
                            data.swap(&mut vector2);
                            for rec in vector2.drain(..) {
                                tp_to_ts.entry(*tp).or_insert(rec);
                            }

                            if !stash.is_empty() {
                                stash.retain(|(tp, arg)| {
                                    if let Some(ts) = tp_to_ts.get(tp) {
                                        println!("@{ts} (time point {}): {}", tp, format_record(arg.clone()));
                                        false
                                    } else {
                                        true
                                    }
                                });
                            }
                        }
                    });

                    data_input.for_each(|time, data| {
                        if let TimePoint(tp) = time.time() {
                            data.swap(&mut vector1);
                            for rec in vector1.drain(..) {
                                if let Some(ts) = tp_to_ts.get(tp) {
                                    println!("@{ts} (time point {}): {}", time.time(), format_record(rec));
                                } else {
                                    stash.push((*tp, rec))
                                }
                            }
                        }
                    });
                })
            },
            2 => { // continues file write
                let batch_size = options.get_output_batch();
                let mut stash : HashMap<usize, Vec<Valuation>> = HashMap::with_capacity(8);
                let mut out_stash : String = "".to_string();
                let mut counter = 0;
                let mut tp_to_ts = HashMap::with_capacity(8);
                self.binary(&time_stream, Pipeline, Pipeline, "Stdout", move |_,_| move |data_input, time_input, _output| {
                    time_input.for_each(|t, data| {
                        data.swap(&mut vector2);
                        if let TimePoint(tp) = t.time() {
                            for rec in vector2.drain(..) {
                                tp_to_ts.entry(*tp).or_insert(rec);
                            }
                        } else {
                            stash.retain(|tp, args| {
                                if let Some(ts) = tp_to_ts.get(tp) {
                                    for arg in args.into_iter() {
                                        out_stash.push_str(&format!("@{} (time point {}): {}\n", ts, tp, format_record(arg.clone())));
                                    }
                                    false
                                } else {
                                    true
                                }
                            });

                            println!("{}", out_stash);
                            out_stash = "".to_string();
                        }
                    });

                    data_input.for_each(|time, data| {
                        if let TimePoint(tp) = time.time() {
                            data.swap(&mut vector1);
                            if let Some(ts) = tp_to_ts.get(tp) {
                                for rec in vector1.drain(..) {
                                    counter += 1;
                                    out_stash.push_str(&format!("@{} (time point {}): {}\n", ts, tp, format_record(rec)));
                                }
                            } else {
                                stash.entry(*tp).or_insert_with(|| Vec::new()).append(&mut vector1)
                            }

                            if counter >= 10000 {
                                println!("{}", out_stash);
                                counter = 0;
                                out_stash = "".to_string();
                            }
                        } else {
                            stash.retain(|tp, args| {
                                if let Some(ts) = tp_to_ts.get(tp) {
                                    for arg in args.into_iter() {
                                        out_stash.push_str(&format!("@{} (time point {}): {}\n", ts, tp, format_record(arg.clone())));
                                    }
                                    false
                                } else {
                                    true
                                }
                            });

                            println!("{}", out_stash);
                            out_stash = "".to_string();
                        }
                    });
                })
            }
            _ => {
                //disregard output
                Filter::filter(self, move |_| false)
            }
        };

        out_stream
    }

    fn filter_top(&self) -> Stream<G, Valuation> {
        let out = self.unary(Pipeline, "Filter Top", |_,_| {
            let mut eos_seen = false;
            let mut vector = Vec::new();

            move |input, output| {
                input.for_each(|time, data| {
                    data.swap(&mut vector);
                    if let TimePoint(_) = time.time() {
                        //println!("Data\n {:?}", vector);
                        output.session(&time).give_iterator(vector.drain(..))
                    } else {
                        //println!("Filter top");
                        if !eos_seen {
                            //println!("  Inside");
                            eos_seen = true;
                            output.session(&time).give(vec![])
                        }
                        //println!("Data {:?}", vector);
                        //vector.clear();
                    }
                });
            }
        });

        out
    }
}

fn format_record(rec: Vec<Constant>) -> String {
    let res = if rec.is_empty() {
        let res = "()".to_string();
        res
    } else if rec.len() == 1 {
        let mut res = "(".to_string();
        res += &*format!("{:?}", rec[0]).to_string();
        res = res + &*")".to_string();
        res
    } else if rec.len() == 2 {
        let mut res = "(".to_string();
        res += &*format!("{:?},", rec[0]).to_string();
        res += &*format!("{:?}", rec[1]).to_string();
        res = res + &*")".to_string();
        res
    } else {
        let mut res = "(".to_string();
        for arg in rec {
            res += &*format!("{},", arg).to_string()
        }
        res.pop();
        res = res + &*")".to_string();
        res
    };

    return res
}