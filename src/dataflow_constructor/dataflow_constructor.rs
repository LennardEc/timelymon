#![allow(dead_code)]

use std::collections::{HashMap, HashSet};
use std::iter::{zip};

use timely::dataflow::channels::pact::{Pipeline};
use timely::dataflow::operators::{Feedback, Map};
use timely::dataflow::operators::ConnectLoop;
use timely::dataflow::operators::{Broadcast, Operator};
use timely::dataflow::{Stream, Scope};

use crate::parse_formula;
use crate::dataflow_constructor::evaluation_plan_generator::{generate_evaluation_plan, optimize_evaluation_plan};
use crate::types::{OperatorOptions, TDataTime, TransmissionType, Valuation};

use crate::dataflow_constructor::evaluation_plan_generator::Expr::*;
use crate::dataflow_constructor::evaluation_plan_generator::*;
use crate::operators::buffer::data_buffer::DataBuffers;

use crate::parser::formula_syntax_tree::Arg::*;
use crate::parser::formula_syntax_tree::*;

use crate::operators::buffer::time_buffer::TimeBuffers;
use crate::operators::let_stream::let_stream::{LetBase, reorder_attributes};
use crate::operators::filter::filters::FilterOperators;
use crate::operators::future_temporal::future_operators::FutureOperators;
use crate::operators::past_temporal::past_operators::PastOperators;
use crate::operators::quantifiers::quantifier_operator::QuantifierOperators;
use crate::operators::relational::relational_operators::RelationalOperators;
use crate::operators::source::source::extract_base_blue_prints;
use crate::operators::source::source::SourceBase;
use crate::types::TDataTime::{TimePoint, Top};
use crate::operators::support::support_operators::SupportOperators;
use crate::parser::formula_syntax_tree::Constant::Str;
use crate::types::DistributeOperator::{Relational, Temporal};
use crate::types::DistributeSide::{LHS, RHS};
use crate::types::FlowControl::Controlled;
use crate::types::FlowControlSetting::{Advanced, Medium, Simple};
use crate::types::TransmissionRange::Single;

pub type MonitorStream<G> = Stream<G, TransmissionType>;
type DataStream<G> = Stream<G, Formula>;
pub type TimeStream<G> = Stream<G, usize>;

struct DataflowConstructor<G: Scope<Timestamp = TDataTime>> {
    data_stream: Stream<G, Formula>,
    stream_map: HashMap<Expr, (Vec<String>, MonitorStream<G>)>,
    time_stream: Stream<G, usize>,
    expr_to_base: HashMap<Expr, MonitorStream<G>>,
}

pub fn create_dataflow<G: Scope<Timestamp = TDataTime>>(policy: Formula, data_stream: DataStream<G>, time_stream: TimeStream<G>, options: OperatorOptions) -> (Vec<String>, Stream<G, Valuation>) {
    let plan = generate_evaluation_plan(&policy.clone());
    //println!("Plan {:?}", plan);
    let optimized_plan = optimize_evaluation_plan(plan.clone());
    //println!("Optimized Plan {:?}", optimized_plan);

    let blue_prints = extract_base_blue_prints(optimized_plan.clone());
    let mapping = SourceBase::source_base(&data_stream, blue_prints);
    let output_time_steam = time_stream.clone();

    let mut dataflow_constructor = DataflowConstructor {
        data_stream,
        stream_map: HashMap::new(),
        time_stream,
        expr_to_base: mapping,
    };
    let mut visitor = 1;
    dataflow_constructor.create_stream(&mut visitor, optimized_plan.clone(), options.clone());

    if dataflow_constructor.stream_exists(optimized_plan.clone()) {
        let (tmp_str, tmp_stream) = dataflow_constructor.get_stream(optimized_plan.clone());
        return (tmp_str.clone(), tmp_stream.exhaust(&mut 0, output_time_steam.broadcast(), options));
    }

    panic!("Error - output stream missing");
}


impl<'a, G: Scope<Timestamp = TDataTime>> DataflowConstructor<G> {
    fn create_let_stream(&mut self, visitor: &mut usize, f: &Expr, pred_args: &mut Vec<Arg>, alpha_attrs: &Vec<String>, stream: MonitorStream<G>) -> MonitorStream<G> {
        *visitor = visitor.clone() + 1;
        let (_, mut f_args) = new_split_fact(f);

        let indices = get_reordered_indices(pred_args, alpha_attrs);
        f_args = indices.into_iter().map(|i| f_args[i].clone()).collect();

        let flat_map_output = stream.flat_map(move |transmission_type| {
            let mut res = Vec::new();
            for (tuple, ranges) in transmission_type {
                if let Some(new_tuple) = assign_d_vars(f_args.clone(), tuple.clone()) {
                    res.push((new_tuple, ranges.clone()));
                }
            }
            if res.is_empty() { None } else { Some(res) }
        });
        flat_map_output
    }

    fn create_true_stream(&mut self, visitor: &mut usize) -> (Vec<String>, MonitorStream<G>) {
        *visitor = visitor.clone() + 1;

        let output = self.time_stream
            .unary(Pipeline, "True Stream", move |_cap, _info| {
                move |input, output| {
                    while let Some((time, data)) = input.next() {
                        data.iter().for_each(|_| {
                            output.session(&time).give(vec![]);
                        });
                    }
                }
            });
        self.stream_map.insert(FULL, (vec![].clone(), output.clone()));
        (vec![], output)
    }

    fn create_value_stream(&mut self, visitor: &mut usize, f: String, value: Arg) -> (Vec<String>, MonitorStream<G>) {
        *visitor = visitor.clone() + 1;
        let f_vars = vec![f.clone()];

        let val = match value {
            Cst(x) => {x}
            Var(x) => {Str(x)}
        };

        let output = self.time_stream
            .unary(Pipeline, "Fixed Value Stream", move |_cap, _info| {
                move |input, output| {
                    while let Some((time, _)) = input.next() {
                        if let TimePoint(tp) = time.time() {
                            output.session(&time).give(vec![(vec![val.clone()], vec![Single(*tp)])]);
                        }
                    }
                }
            });

        let plan = generate_evaluation_plan(&parse_formula("VALUE"));
        self.stream_map.insert(plan, (f_vars.clone(), output.clone()));

        (f_vars, output)
    }

    fn create_false_stream(&mut self, visitor: &mut usize) -> (Vec<String>, MonitorStream<G>) {
        *visitor = visitor.clone() + 1;

        let output = self.time_stream
            .unary(Pipeline, "False Stream", move |_cap, _info| {
                move |input, output| {
                    while let Some((time, _data)) = input.next() {
                        if let Top = time.time() { output.session(&time).give(vec![]); }
                    }
                }
            });
        self.stream_map.insert(EMPTY, (vec![].clone(), output.clone()));
        (vec![], output)
    }

    fn create_stream(&mut self, visitor: &mut usize, plan: Expr, options: OperatorOptions) {
        self.create_stream_from_evaluation_plan(visitor, plan, options, &mut HashMap::new());
    }

    fn create_stream_from_evaluation_plan(&mut self, visitor: &mut usize, plan: Expr, mut options: OperatorOptions, let_map: &mut HashMap<(String, usize), MonitorStream<G>>) -> (Vec<String>, MonitorStream<G>) {
        /*if self.stream_map.contains_key(&plan) {
            return self.stream_map.get(&plan).unwrap().clone();
        }*/
        let out = match plan.clone() {
            FULL => {
                self.create_true_stream(visitor)
            }
            EMPTY => {
                self.create_false_stream(visitor)
            }
            VarEquals(var, arg) => {
                self.create_value_stream(visitor, var.clone(), arg)
            }
            Equals(var, arg) => {
                self.create_value_stream(visitor, var.clone(), *arg)
            }
            LetPast(pred, pred_args, alpha, beta) => {
                let mut scope = self.data_stream.scope();
                let (handle, stream) = scope.feedback(TimePoint(0));
                let_map.insert((pred.clone(), pred_args.len()), stream);
                let (alpha_attrs, alpha_stream) = self.create_stream_from_evaluation_plan(visitor, *alpha, options.clone(), let_map);
                let reorder_alpha_to_pred = get_reordered_indices(&mut pred_args.clone(), &alpha_attrs);
                let ordered_alpha = alpha_stream.map(move |mut valuation| {
                    reorder_attributes(&mut valuation, &reorder_alpha_to_pred);
                    valuation
                });
                ordered_alpha.connect_loop(handle);
                let_map.insert((pred.clone(), pred_args.len()), ordered_alpha);
                let (beta_attrs, beta_stream) = self.create_stream_from_evaluation_plan(visitor, *beta.clone(), options.clone(), let_map);
                (beta_attrs, beta_stream)
            }
            LetSimple(pred, pred_args, alpha, beta) => {
                let (alpha_attrs, alpha_stream) = self.create_stream_from_evaluation_plan(visitor, *alpha.clone(), options.clone(), let_map);
                let reorder_alpha_to_pred = get_reordered_indices(&mut pred_args.clone(), &alpha_attrs);
                let ordered_alpha = alpha_stream.map(move |mut valuation| {
                    reorder_attributes(&mut valuation, &reorder_alpha_to_pred);
                    valuation
                });
                let_map.insert((pred.clone(), alpha_attrs.len()), ordered_alpha);
                self.create_stream_from_evaluation_plan(visitor, *beta.clone(), options.clone(), let_map)
            }
            Fact(f_name, f_args) => {
                if let Some(let_stream) = let_map.get(&(f_name, f_args.len())) {
                    return <Stream<G, TransmissionType> as LetBase<G>>::let_base(let_stream, plan)
                }

                if let Some(output) = self.expr_to_base.get(&plan) {
                    let mut new_attrs = Vec::new();
                    let mut has_seen = HashSet::new();
                    for arg in f_args {
                        if let Var(a) = arg {
                            if has_seen.insert(a.clone()) { new_attrs.push(a.clone()); }
                        }
                    }
                    (new_attrs, output.clone())
                } else {
                    panic!("Output stream for {:?} is missing", plan)
                }
            }
            Join(e1, e2) => {
                let (at, lhs) = self.create_stream_from_evaluation_plan(visitor, *e1.clone(), options.clone(), let_map);
                let (at1, rhs) = self.create_stream_from_evaluation_plan(visitor, *e2.clone(), options, let_map);

                let set1: HashSet<_> = at.iter().cloned().collect();
                let set2: HashSet<_> = at1.iter().cloned().collect();

                // Check if the sets are disjoint
                if set1.is_disjoint(&set2) {
                    // range size could be a variable at some point
                    let segment_size = 25usize;
                    lhs.partition_hashing(&mut 0, segment_size).cross_product(&mut 0, &rhs.partition_hashing(&mut 0, segment_size), &at, &at1)
                } else if at == at1 {
                    (at.clone(), lhs.distribute(&mut 0, LHS, Relational, &at, &at1)
                        .join_equal_attrs(visitor, &rhs.distribute(&mut 0, RHS, Relational,&at, &at1), &at).1)
                } else {
                    (merge_variables_string(at.clone(), at1.clone()), lhs.distribute(&mut 0, LHS, Relational,&at, &at1)
                        .join(visitor, &rhs.distribute(&mut 0, RHS, Relational,&at, &at1), &at, &at1).1)
                }
            }
            Next(e1, interval) =>{
                let (at, stream) = self.create_stream_from_evaluation_plan(visitor, *e1.clone(), options, let_map);
                (at.clone(), stream.distribute(&mut 0, RHS, Temporal, &vec![], &at).
                    next(visitor, &self.time_stream.broadcast(), &at, interval).1)
            }
            Prev(e1, interval) =>{
                let (at, stream) = self.create_stream_from_evaluation_plan(visitor, *e1.clone(), options, let_map);
                (at.clone(), stream.distribute(&mut 0, RHS, Temporal, &vec![], &at).
                    prev(visitor, &self.time_stream.broadcast(),&at, interval).1)
            }
            Once(e1, interval) =>{
                let (at, stream) = self.create_stream_from_evaluation_plan(visitor, *e1.clone(), options.clone(), let_map);
                if false {//options.get_flow_control() == Controlled {
                    if options.get_advanced_flow_control() {
                        let mut scope = stream.scope();
                        options.set_past_flow_control_level(Advanced);
                        let (loop_time_handle, loop_time_stream) = scope.feedback(TimePoint(1));
                        let (loop_data_handle, loop_data_stream) = scope.feedback(TimePoint(1));
                        let buffer_input_stream = &self.time_stream.broadcast().time_buffer(&loop_time_stream);

                        let (_, output, output_time, output_data) =
                            if interval.is_infinite() {
                                stream
                                    .distribute(&mut 0, RHS, Temporal, &vec![], &at)
                                    .data_buffer(&loop_data_stream, options.get_flow_control_batches())
                                    .once_infinite(visitor, buffer_input_stream, &at, interval, options)
                            } else {
                                stream
                                    .distribute(&mut 0, RHS, Temporal, &vec![], &at)
                                    .data_buffer(&loop_data_stream, options.get_flow_control_batches())
                                    .once_finite(&mut 0, buffer_input_stream, &at, interval, options)
                            };

                        output_time.connect_loop(loop_time_handle);
                        output_data.connect_loop(loop_data_handle);

                        (at.clone(), output)
                    } else {
                        let mut scope = stream.scope();
                        let (loop_handle, loop_stream) = scope.feedback(TimePoint(1));
                        if interval.is_infinite() {
                            options.set_past_flow_control_level(Medium);
                            let (_, output, _, output_data) = stream
                                .distribute(&mut 0, RHS, Temporal, &vec![], &at)
                                .data_buffer(&loop_stream, options.get_flow_control_batches())
                                .once_infinite(visitor, &self.time_stream.broadcast(), &at, interval, options);
                            output_data.connect_loop(loop_handle);

                            (at.clone(), output)
                        } else {
                            options.set_past_flow_control_level(Simple);
                            let buffer_input_stream = &self.time_stream.broadcast().time_buffer(&loop_stream);
                            let (_, output, output_time, _) = stream
                                .distribute(&mut 0, RHS, Temporal, &vec![], &at)
                                .once_finite(&mut 0, buffer_input_stream, &at, interval, options);
                            output_time.connect_loop(loop_handle);

                            (at.clone(), output)
                        }
                    }
                } else {
                    if interval.is_infinite() {
                        (at.clone(), stream.distribute(&mut 0, RHS, Temporal, &vec![], &at).
                            once_infinite(visitor, &self.time_stream.broadcast(), &at, interval, options).1)
                    } else {
                        (at.clone(), stream.distribute(&mut 0, RHS, Temporal, &vec![], &at).
                            once_finite(visitor, &self.time_stream.broadcast(), &at, interval, options).1)
                    }
                }
            }
            Eventually(e1, interval) =>{
                let (at, stream) = self.create_stream_from_evaluation_plan(visitor, *e1.clone(), options.clone(), let_map);
                if options.get_flow_control() == Controlled {
                    if options.get_advanced_flow_control() {
                        //println!(" Advanced flow");
                        let mut scope = stream.scope();
                        options.set_future_flow_control_level(Advanced);
                        let (loop_time_handle, loop_time_stream) = scope.feedback(Top);
                        let (loop_data_handle, loop_data_stream) = scope.feedback(Top);
                        let buffer_input_stream = &self.time_stream.broadcast().time_buffer(&loop_time_stream);
                        let (_, output, output_time, output_data) =
                            if interval.is_infinite() {
                                stream
                                    .distribute(&mut 0, RHS, Temporal, &vec![], &at)
                                    .data_buffer(&loop_data_stream, options.get_flow_control_batches())
                                    .eventually_infinite(visitor, &buffer_input_stream,&at, interval, options)
                            } else {
                                stream
                                    .distribute(&mut 0, RHS, Temporal, &vec![], &at)
                                    .data_buffer(&loop_data_stream, options.get_flow_control_batches())
                                    .eventually_finite(visitor, &buffer_input_stream,&at, interval, options)
                            };
                        output_time.connect_loop(loop_time_handle);
                        output_data.connect_loop(loop_data_handle);

                        (at.clone(), output)
                    } else {
                        //println!(" Simple flow");
                        let mut scope = stream.scope();
                        options.set_future_flow_control_level(Simple);
                        let (loop_handle, loop_stream) = scope.feedback(Top);
                        let (_, output, _, output_data) =
                            if interval.is_infinite() {
                                stream
                                    .distribute(&mut 0, RHS, Temporal, &vec![], &at)
                                    .data_buffer(&loop_stream, options.get_flow_control_batches())
                                    .eventually_infinite(visitor, &self.time_stream.broadcast(), &at, interval, options)
                            } else {
                                stream
                                    .distribute(&mut 0, RHS, Temporal, &vec![], &at)
                                    .data_buffer(&loop_stream, options.get_flow_control_batches())
                                    .eventually_finite(visitor, &self.time_stream.broadcast(), &at, interval, options)
                            };
                        output_data.connect_loop(loop_handle);

                        (at.clone(), output)
                    }
                } else {
                    if interval.is_infinite() {
                        (at.clone(), stream.distribute(&mut 0, RHS, Temporal, &vec![], &at).
                            eventually_infinite(visitor, &self.time_stream.broadcast(), &at, interval, options).1)
                    } else {
                        (at.clone(), stream.distribute(&mut 0, RHS, Temporal, &vec![], &at).
                            eventually_finite(visitor, &self.time_stream.broadcast(), &at, interval, options).1)
                    }
                }

            }
            Since(e1, e2, interval) => {
                let (at, alpha_stream) = self.create_stream_from_evaluation_plan(visitor, *e1.clone(), options.clone(), let_map);
                let (at1, beta_stream) = self.create_stream_from_evaluation_plan(visitor, *e2.clone(), options.clone(), let_map);
                if interval.is_infinite() {
                    if options.get_flow_control() == Controlled {
                        if options.get_advanced_flow_control() {
                            options.set_past_flow_control_level(Advanced);
                            let (loop_time_handle, loop_time_stream) = self.time_stream.scope().feedback(TimePoint(1));
                            let (loop_alpha_handle, loop_alpha_stream) = alpha_stream.scope().feedback(TimePoint(1));
                            let (loop_beta_handle, loop_beta_stream) = beta_stream.scope().feedback(TimePoint(1));
                            let buffer_input_stream = self.time_stream.broadcast().time_buffer(&loop_time_stream);
                            let (_, output, alpha_output, beta_output, time_output) = alpha_stream
                                .distribute(&mut 0, LHS, Temporal, &at, &at1)
                                .data_buffer(&loop_alpha_stream, options.get_flow_control_batches())
                                .since_infinite(visitor,
                                              beta_stream
                                                  .distribute(&mut 0, RHS, Temporal, &at, &at1)
                                                  .data_buffer(&loop_beta_stream, options.get_flow_control_batches()),
                                              buffer_input_stream, &at, &at1, interval, options);

                            time_output.connect_loop(loop_time_handle);
                            beta_output.connect_loop(loop_beta_handle);
                            alpha_output.connect_loop(loop_alpha_handle);

                            (at1.clone(), output)
                        } else {
                            options.set_past_flow_control_level(Simple);

                            let (loop_time_handle, loop_time_stream) = self.time_stream.scope().feedback(TimePoint(1));
                            let (loop_alpha_handle, loop_alpha_stream) = alpha_stream.scope().feedback(TimePoint(1));
                            let buffer_input_stream = self.time_stream.broadcast().time_buffer(&loop_time_stream);

                            let (_, output, alpha_output, _beta_output, time_output) = alpha_stream
                                .distribute(&mut 0, LHS, Temporal, &at, &at1)
                                .data_buffer(&loop_alpha_stream, options.get_flow_control_batches())
                                .since_infinite(visitor, beta_stream.distribute(&mut 0, RHS, Temporal, &at, &at1),
                                              buffer_input_stream, &at, &at1, interval, options);

                            time_output.connect_loop(loop_time_handle);
                            alpha_output.connect_loop(loop_alpha_handle);

                            (at1.clone(), output)
                        }
                    } else {
                        let (_, output, _,_,_) = alpha_stream.distribute(&mut 0, LHS, Temporal, &at, &at1)
                            .since_infinite(visitor, beta_stream.distribute(&mut 0, RHS, Temporal, &at, &at1),
                                          self.time_stream.broadcast(), &at, &at1, interval, options);
                        (at1.clone(), output)
                    }
                } else {
                    if options.get_flow_control() == Controlled {
                        if options.get_advanced_flow_control() {
                            //println!("Case 1");
                            options.set_past_flow_control_level(Advanced);

                            let (loop_time_handle, loop_time_stream) = self.time_stream.scope().feedback(TimePoint(1));
                            let (loop_alpha_handle, loop_alpha_stream) = alpha_stream.scope().feedback(TimePoint(1));
                            let (loop_beta_handle, loop_beta_stream) = beta_stream.scope().feedback(TimePoint(1));
                            let buffer_input_stream = self.time_stream.broadcast().time_buffer(&loop_time_stream);


                            let (_, output, alpha_output, beta_output, time_output) = alpha_stream
                                .distribute(&mut 0, LHS, Temporal, &at, &at1)
                                .data_buffer(&loop_alpha_stream, options.get_flow_control_batches())
                                .since_finite(visitor,
                                              beta_stream
                                                           .distribute(&mut 0, RHS, Temporal, &at, &at1)
                                                           .data_buffer(&loop_beta_stream, options.get_flow_control_batches()),
                                              buffer_input_stream, &at, &at1, interval, options);

                            time_output.connect_loop(loop_time_handle);
                            beta_output.connect_loop(loop_beta_handle);
                            alpha_output.connect_loop(loop_alpha_handle);

                            (at1.clone(), output)
                        } else {
                            //println!("Case 2");
                            options.set_past_flow_control_level(Simple);

                            let (loop_time_handle, loop_time_stream) = self.time_stream.scope().feedback(TimePoint(1));
                            let (loop_alpha_handle, loop_alpha_stream) = alpha_stream.scope().feedback(TimePoint(1));
                            let buffer_input_stream = self.time_stream.broadcast().time_buffer(&loop_time_stream);

                            let (_, output, alpha_output, _beta_output, time_output) = alpha_stream
                                .distribute(&mut 0, LHS, Temporal, &at, &at1)
                                .data_buffer(&loop_alpha_stream, options.get_flow_control_batches())
                                .since_finite(visitor, beta_stream.distribute(&mut 0, RHS, Temporal,&at, &at1),
                                              buffer_input_stream, &at, &at1, interval, options);

                            time_output.connect_loop(loop_time_handle);
                            alpha_output.connect_loop(loop_alpha_handle);

                            (at1.clone(), output)
                        }
                    } else {
                        //println!("Case 3");
                        let (_, output, _,_,_) = alpha_stream.distribute(&mut 0, LHS, Temporal, &at, &at1)
                            .since_finite(visitor, beta_stream.distribute(&mut 0, RHS, Temporal, &at, &at1),
                                          self.time_stream.broadcast(), &at, &at1, interval, options);
                        (at1.clone(), output)
                    }
                }
            }
            Until(e1, e2, interval) => {
                let (at, lhs) = self.create_stream_from_evaluation_plan(visitor, *e1.clone(), options.clone(), let_map);
                let (at1, rhs) = self.create_stream_from_evaluation_plan(visitor, *e2.clone(), options.clone(), let_map);

                options.set_future_flow_control_level(Advanced);

                let (loop_time_handle, loop_time_stream) = self.time_stream.scope().feedback(Top);
                let (loop_alpha_handle, loop_alpha_stream) = lhs.scope().feedback(Top);
                let (loop_beta_handle, loop_beta_stream) = rhs.scope().feedback(Top);
                let buffer_input_stream = self.time_stream.broadcast().time_buffer(&loop_time_stream);

                let (attrs, out, alpha_output, beta_output, time_output) = if interval.is_infinite() {
                        lhs.distribute(&mut 0, LHS, Temporal,&at, &at1)
                            .data_buffer(&loop_alpha_stream, options.get_flow_control_batches())
                            .until_infinite(visitor,
                                          rhs
                                              .distribute(&mut 0, RHS, Temporal, &at, &at1)
                                              .data_buffer(&loop_beta_stream, options.get_flow_control_batches()),
                                          buffer_input_stream, &at, &at1, interval, options)
                } else {
                    lhs.distribute(&mut 0, LHS, Temporal, &at, &at1)
                        .data_buffer(&loop_alpha_stream, options.get_flow_control_batches())
                        .until_finite(visitor,
                                      rhs
                                          .distribute(&mut 0, RHS, Temporal,&at, &at1)
                                          .data_buffer(&loop_beta_stream, options.get_flow_control_batches()),
                                      buffer_input_stream, &at, &at1, interval, options)
                };

                time_output.connect_loop(loop_time_handle);
                beta_output.connect_loop(loop_beta_handle);
                alpha_output.connect_loop(loop_alpha_handle);

                (attrs, out)
            }
            NegSince(e1, e2, interval) => {
                let (at, lhs) = self.create_stream_from_evaluation_plan(visitor, *e1.clone(), options.clone(), let_map);
                let (at1, rhs) = self.create_stream_from_evaluation_plan(visitor, *e2.clone(), options.clone(), let_map);

                lhs.distribute(&mut 0, LHS, Temporal, &at, &at1).neg_since(
                    visitor, rhs.distribute(&mut 0, RHS, Temporal, &at, &at1),
                    self.time_stream.broadcast().clone(), &at, &at1, interval)
            }
            NegUntil(e1, e2, interval) => {
                let (at, lhs) = self.create_stream_from_evaluation_plan(visitor, *e1.clone(), options.clone(), let_map);
                let (at1, rhs) = self.create_stream_from_evaluation_plan(visitor, *e2.clone(), options.clone(), let_map);
                lhs.distribute(&mut 0, LHS, Temporal,&at, &at1).neg_until(
                    visitor, rhs.distribute(&mut 0, RHS, Temporal,&at, &at1),
                    self.time_stream.broadcast().clone(), &at, &at1, interval, options.clone()
                )
            }
            UnionJoin(e1, e2) => {
                let (at, lhs) = self.create_stream_from_evaluation_plan(visitor, *e1.clone(), options.clone(), let_map);
                let (at1, rhs) = self.create_stream_from_evaluation_plan(visitor, *e2.clone(), options.clone(), let_map);
                if at == at1 {
                    (at.clone(), lhs.distribute(&mut 0, LHS, Relational,&at, &at1)
                        .union_equal_attrs(visitor, &rhs.distribute(&mut 0, RHS, Relational, &at, &at1), &at).1)
                } else {
                    (at.clone(), lhs.distribute(&mut 0, LHS, Relational, &at, &at1)
                        .union(visitor, &rhs.distribute(&mut 0, RHS, Relational, &at, &at1), &at, &at1).1)
                }
            }
            Antijoin(e1, e2) => {
                let (at, lhs) = self.create_stream_from_evaluation_plan(visitor, *e1.clone(), options.clone(), let_map);
                let (at1, rhs) = self.create_stream_from_evaluation_plan(visitor, *e2.clone(), options.clone(), let_map);
                if at == at1 {
                    lhs.distribute(&mut 0, LHS, Relational,&at, &at1)
                        .anti_join_equal_attrs(visitor, &rhs.distribute(&mut 0, RHS, Relational,&at, &at1), &at)
                } else {
                    lhs.distribute(&mut 0, LHS, Relational,&at, &at1)
                        .anti_join(visitor, &rhs.distribute(&mut 0, RHS, Relational,&at, &at1), &at, &at1)
                }
            }
            Project(vars, expr) => {
                let (at, stream) = self.create_stream_from_evaluation_plan(visitor, *expr.clone(), options, let_map);
                stream.projection(visitor, &at, &vars)
            }
            Extend(var1, var2, expr) => {
                let (at, stream) = self.create_stream_from_evaluation_plan(visitor, *expr.clone(), options, let_map);
                stream.equality(visitor, &at, &var1, &var2)
            }
            Filter(var, val, expr) => {
                let (at, stream) = self.create_stream_from_evaluation_plan(visitor, *expr.clone(), options, let_map);
                println!("Filter");
                stream.stream_filter(visitor, at.clone(), var, val)
            }
            NegFilter(var, val, expr) => {
                let (at, stream) = self.create_stream_from_evaluation_plan(visitor, *expr.clone(), options, let_map);
                stream.stream_filter_neg(visitor, at.clone(), var, val)
            }
            Error(m) => {
                panic!("{:?}", m);
            }
            _ => panic!("Evaluation operator not recognised: {:?}", plan),
        };

        self.stream_map.insert(plan, out.clone());
        out
    }

    fn stream_exists(&self, plan: Expr) -> bool {
        self.stream_map.contains_key(&plan)
    }

    fn get_stream(&self, plan: Expr) -> (Vec<String>, MonitorStream<G>) {
        if !self.stream_exists(plan.clone()) {
            panic!("Attempting to use an uninitialised stream for {:?}", plan.clone())
        }
        self.stream_map.get(&plan.clone()).unwrap().clone()
    }
}

fn fv(args : Vec<Arg>) -> Vec<String> {
    let mut free_vars = Vec::with_capacity(args.len());
    for arg in args {
        if let Var(x) = arg {
            free_vars.push(x)
        }
    }
    return free_vars.clone()
}


//True for Predicate without constants and without duplicates
pub fn is_simple_mode(args : Vec<Arg>) -> bool {
    let mut duplicates = HashSet::with_capacity(args.len());
    let mut no_duplicate = true;
    let mut no_constant = true;

    for arg in args {
        match arg {
            Cst(_) => {no_constant = false}
            Var(x) => {
                if duplicates.contains(&x) {
                    no_duplicate = false;
                } else {
                    duplicates.insert(x);
                }
            }
        }
    }

    return no_duplicate && no_constant
}

pub fn new_split_fact(f: &Expr) -> (String, Vec<Arg>) {
    let mut name = String::new();
    let mut args = Vec::new();

    if let Fact(n, v) = f {
        name = n.clone(); args = v.clone();
    }

    (name, args)
}

pub fn match_vars(ts : Vec<Arg>, ds : Vec<Arg>) -> Option<HashMap<Arg, Arg>> {
    let mut tmp : HashMap<Arg, Arg> = HashMap::with_capacity(ds.len());
    return match match_vars_internal_iter(ts, ds, &mut tmp) {
        None => None,
        Some(res) => Some(res.clone())
    }
}

fn match_vars_internal_iter(ts : Vec<Arg>, ds : Vec<Arg>, mapping : &mut HashMap<Arg, Arg>) -> Option<&mut HashMap<Arg, Arg>>{
    println!("ts {:?}\nds {:?}", ts, ds);
    for i in 0..ds.len() {
        let t = ts[i].clone();
        let d = ds[i].clone();

        match t {
            Var(xt) => {
                match mapping.get(&Var(xt.clone())) {
                    None => { mapping.insert(Var(xt), d); }
                    Some(v) => {
                        if v.clone() != d {
                            return None;
                        }
                    }
                }
            }
            Cst(_) => {
                if t.clone() != d {
                    return None;
                }
            }
        }
    }

    return Some(mapping)
}

pub fn assign_d_vars(f_args: Vec<Arg>, d_args: Vec<Constant>) -> Option<Vec<Constant>> {
    let mut assignment: HashMap<String, Constant> = HashMap::new();
    let mut new_d_vars = vec![];
    for (f_arg, d_arg) in zip(f_args.iter(), d_args.iter()) {
        match f_arg {
            Var(var_name) => {
                match assignment.get(var_name) {
                    None => {
                        assignment.insert(var_name.to_string(), d_arg.clone());
                        new_d_vars.push(d_arg.clone())
                    }
                    Some(v) => {
                        if v!= d_arg {
                            return None
                        }
                    }
                }
            }
            Cst(v) => {
                if v != d_arg {
                    return None
                }
            }
        }
    }

    Some(new_d_vars)
}

fn get_f_vars(f_args: Vec<Arg>) -> Vec<String> {
    let mut f_vars = vec![];
    for arg in f_args {
        if let Var(a) = arg {
            f_vars.push(a)
        }
    }
    f_vars
}

pub fn get_reordered_indices(pred_args: &mut Vec<Arg>, alpha_attrs: &Vec<String>) -> Vec<usize> {
    let mut indices = vec![];
    let alpha_args: Vec<Arg> = alpha_attrs.iter().map(|attr| Var(attr.to_string())).collect();
    for arg in alpha_args {
        let index = pred_args.iter().position(|a| arg == *a).unwrap();
        indices.push(index)
    }
    return indices
}