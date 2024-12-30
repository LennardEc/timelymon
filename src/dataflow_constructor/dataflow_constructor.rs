#![allow(dead_code)]

use std::collections::{HashMap, HashSet};
use std::iter::{zip};

use timely::dataflow::channels::pact::{Pipeline};
use timely::dataflow::operators::{Feedback, Inspect, Map};
use timely::dataflow::operators::ConnectLoop;
use timely::dataflow::operators::{Broadcast, Operator};
use timely::dataflow::{Stream, Scope};

use crate::parse_formula;
use crate::dataflow_constructor::evaluation_plan_generator::{generate_evaluation_plan, optimize_evaluation_plan};
use crate::types::{OperatorOptions, TDataTime, Valuation};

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
use crate::types::FlowControl::Controlled;
use crate::types::FlowControlSetting::{Advanced, Medium, Simple};

pub type MonitorStream<G> = Stream<G, Valuation>;
type DataStream<G> = Stream<G, Formula>;
pub type TimeStream<G> = Stream<G, usize>;

struct DataflowConstructor<G: Scope<Timestamp = TDataTime>> {
    data_stream: Stream<G, Formula>,
    stream_map: HashMap<Expr, (Vec<String>, MonitorStream<G>)>,
    time_stream: Stream<G, usize>,
    expr_to_base: HashMap<Expr, Stream<G, Valuation>>,
}

pub fn create_dataflow<G: Scope<Timestamp = TDataTime>>(policy: Formula, data_stream: DataStream<G>, time_stream: TimeStream<G>, options: OperatorOptions) -> (Vec<String>, MonitorStream<G>) {
    let plan = generate_evaluation_plan(&policy.clone());
    let optimized_plan = plan;//optimize_evaluation_plan(plan.clone());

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

        let flat_map_output = stream.flat_map(move |tuple| {
            return assign_d_vars(f_args.clone(), tuple)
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
                    while let Some((time, data)) = input.next() {
                        data.iter().for_each(|_| {
                            output.session(&time).give(vec![val.clone()]);
                        });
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
        if self.stream_map.contains_key(&plan) {
            return self.stream_map.get(&plan).unwrap().clone();
        }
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
                /*let stream = stream.inspect_time(|c, v| {
                    println!("initial @{:?} {:?}", c, v);
                });*/
                let_map.insert((pred.clone(), pred_args.len()), stream);
                let (alpha_attrs, alpha_stream) = self.create_stream_from_evaluation_plan(visitor, *alpha, options.clone(), let_map);
                let reorder_alpha_to_pred = get_reordered_indices(&mut pred_args.clone(), &alpha_attrs);
                let ordered_alpha = alpha_stream.map(move |valuation| {
                    //println!("rec {:?}", valuation);
                    reorder_attributes(&valuation, &reorder_alpha_to_pred)
                });
                ordered_alpha.connect_loop(handle);
                let_map.insert((pred.clone(), pred_args.len()), ordered_alpha);
                let (beta_attrs, beta_stream) = self.create_stream_from_evaluation_plan(visitor, *beta.clone(), options.clone(), let_map);
                (beta_attrs, beta_stream)
            }
            LetSimple(pred, pred_args, alpha, beta) => {
                let (alpha_attrs, alpha_stream) = self.create_stream_from_evaluation_plan(visitor, *alpha.clone(), options.clone(), let_map);
                let reorder_alpha_to_pred = get_reordered_indices(&mut pred_args.clone(), &alpha_attrs);
                let ordered_alpha = alpha_stream.map(move |valuation| {
                    reorder_attributes(&valuation, &reorder_alpha_to_pred)
                });
                let_map.insert((pred.clone(), alpha_attrs.len()), ordered_alpha);
                self.create_stream_from_evaluation_plan(visitor, *beta.clone(), options.clone(), let_map)
            }
            Fact(f_name, f_args) => {
                if let Some(let_stream) = let_map.get(&(f_name, f_args.len())) {
                    return <Stream<G, Vec<Constant>> as LetBase<G>>::let_base(let_stream, plan)
                }

                if let Some(output) = self.expr_to_base.get(&plan) {
                    let mut new_attrs = Vec::new();
                    let mut has_seen = HashSet::new();
                    for arg in f_args {
                        if let Var(a) = arg {
                            if has_seen.insert(a.clone()) { new_attrs.push(a.clone()); }
                        }
                    }
                    //let output = output.inspect(|c| { println!("Base {:?}", c); });
                    (new_attrs, output.clone())
                } else {
                    panic!("Output stream for {:?} is missing", plan)
                }
            }
            Join(e1, e2) => {
                let (at, lhs) = self.create_stream_from_evaluation_plan(visitor, *e1.clone(), options.clone(), let_map);
                let (at1, rhs) = self.create_stream_from_evaluation_plan(visitor, *e2.clone(), options, let_map);
                if at == at1 {
                    (at.clone(), lhs.join_equal_attrs(visitor, &rhs, &at).1)
                } else {
                    (merge_variables_string(at.clone(), at1.clone()), lhs.join(visitor, &rhs, &at, &at1).1)
                }
            }
            Next(e1, interval) =>{
                let (at, stream) = self.create_stream_from_evaluation_plan(visitor, *e1.clone(), options, let_map);
                if interval.get_start() == Some(0) && interval.is_infinite() {
                    stream.distribute(&mut 0, true, &at, &vec![]).
                        next_zero_inf(visitor, &at)
                } else {
                    (at.clone(), stream.distribute(&mut 0, false, &vec![], &at).
                        next(visitor, &self.time_stream.broadcast(), &at, interval).1)
                }
            }
            Prev(e1, interval) =>{
                let (at, stream) = self.create_stream_from_evaluation_plan(visitor, *e1.clone(), options, let_map);
                (at.clone(), stream.distribute(&mut 0, false, &vec![], &at).
                    prev(visitor, &self.time_stream.broadcast(),&at, interval).1)
            }
            Once(e1, interval) =>{
                let (at, stream) = self.create_stream_from_evaluation_plan(visitor, *e1.clone(), options.clone(), let_map);
                if false {//options.get_flow_control() == Controlled {
                    if options.get_advanced_flow_control() {
                        if interval.is_infinite() {
                            let mut scope = stream.scope();
                            options.set_past_flow_control_level(Advanced);
                            let (loop_handle, loop_stream) = scope.feedback(TimePoint(1));
                            let (loop_handle1, loop_stream1) = scope.feedback(TimePoint(1));
                            let buffer_input_stream = &self.time_stream.broadcast().time_buffer(&loop_stream);
                            let (_, output, output_time, output_data) = stream
                                .distribute(&mut 0, false, &vec![], &at)
                                .data_buffer(&loop_stream1, options.get_flow_control_batches())
                                .once_infinite(visitor, buffer_input_stream, &at, interval, options);
                            output_time.connect_loop(loop_handle);
                            output_data.connect_loop(loop_handle1);

                            (at.clone(), output)
                        } else {
                            let mut scope = stream.scope();
                            options.set_past_flow_control_level(Advanced);
                            let (loop_time_handle, loop_time_stream) = scope.feedback(TimePoint(1));
                            let (loop_data_handle, loop_data_stream) = scope.feedback(TimePoint(1));
                            let buffer_input_stream = &self.time_stream.broadcast().time_buffer(&loop_time_stream);
                            let (_, output, output_time, output_data) = stream
                                .distribute(&mut 0, false, &vec![], &at)
                                .data_buffer(&loop_data_stream, options.get_flow_control_batches())
                                .once_finite(&mut 0, buffer_input_stream, &at, interval, options);
                            output_time.connect_loop(loop_time_handle);
                            output_data.connect_loop(loop_data_handle);

                            (at.clone(), output)
                        }
                    } else {
                        if interval.is_infinite() {
                            let mut scope = stream.scope();
                            options.set_past_flow_control_level(Medium);
                            let (loop_handle, loop_stream) = scope.feedback(TimePoint(1));
                            let (_, output, _, output_data) = stream
                                .distribute(&mut 0, false, &vec![], &at)
                                .data_buffer(&loop_stream, options.get_flow_control_batches())
                                .once_infinite(visitor, &self.time_stream.broadcast(), &at, interval, options);
                            output_data.connect_loop(loop_handle);

                            (at.clone(), output)
                        } else {
                            let mut scope = stream.scope();
                            options.set_past_flow_control_level(Simple);
                            let (loop_handle, loop_stream) = scope.feedback(TimePoint(1));
                            let buffer_input_stream = &self.time_stream.broadcast().time_buffer(&loop_stream);
                            let (_, output, output_time, _) = stream
                                .distribute(&mut 0, false, &vec![], &at)
                                .once_finite(&mut 0, buffer_input_stream, &at, interval, options);
                            output_time.connect_loop(loop_handle);

                            (at.clone(), output)
                        }
                    }
                } else {
                    if interval.is_infinite() {
                        (at.clone(), stream.distribute(&mut 0, false, &vec![], &at).
                            once_infinite(visitor, &self.time_stream.broadcast(), &at, interval, options).1)
                    } else {
                        (at.clone(), stream.distribute(&mut 0, false, &vec![], &at).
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
                                    .distribute(&mut 0, false, &vec![], &at)
                                    .data_buffer(&loop_data_stream, options.get_flow_control_batches())
                                    .eventually_infinite(visitor, &buffer_input_stream,&at, interval, options)
                            } else {
                                stream
                                    .distribute(&mut 0, false, &vec![], &at)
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
                                    .distribute(&mut 0, false, &vec![], &at)
                                    .data_buffer(&loop_stream, options.get_flow_control_batches())
                                    .eventually_infinite(visitor, &self.time_stream.broadcast(), &at, interval, options)
                            } else {
                                stream
                                    .distribute(&mut 0, false, &vec![], &at)
                                    .data_buffer(&loop_stream, options.get_flow_control_batches())
                                    .eventually_finite(visitor, &self.time_stream.broadcast(), &at, interval, options)
                            };
                        output_data.connect_loop(loop_handle);

                        (at.clone(), output)
                    }
                } else {
                    if interval.is_infinite() {
                        (at.clone(), stream.distribute(&mut 0, false, &vec![], &at).
                            eventually_infinite(visitor, &self.time_stream.broadcast(), &at, interval, options).1)
                    } else {
                        (at.clone(), stream.distribute(&mut 0, false, &vec![], &at).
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
                                .distribute(&mut 0, true, &at, &at1)
                                .data_buffer(&loop_alpha_stream, options.get_flow_control_batches())
                                .since_infinite(visitor,
                                              beta_stream
                                                  .distribute(&mut 0, false, &at, &at1)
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
                                .distribute(&mut 0, true, &at, &at1)
                                .data_buffer(&loop_alpha_stream, options.get_flow_control_batches())
                                .since_infinite(visitor, beta_stream.distribute(&mut 0, false, &at, &at1),
                                              buffer_input_stream, &at, &at1, interval, options);

                            time_output.connect_loop(loop_time_handle);
                            alpha_output.connect_loop(loop_alpha_handle);

                            (at1.clone(), output)
                        }
                    } else {
                        let (_, output, _,_,_) = alpha_stream.distribute(&mut 0, true, &at, &at1)
                            .since_infinite(visitor, beta_stream.distribute(&mut 0, false, &at, &at1),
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
                                .distribute(&mut 0, true, &at, &at1)
                                .data_buffer(&loop_alpha_stream, options.get_flow_control_batches())
                                .since_finite(visitor,
                                              beta_stream
                                                           .distribute(&mut 0, false, &at, &at1)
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
                                .distribute(&mut 0, true, &at, &at1)
                                .data_buffer(&loop_alpha_stream, options.get_flow_control_batches())
                                .since_finite(visitor, beta_stream.distribute(&mut 0, false, &at, &at1),
                                              buffer_input_stream, &at, &at1, interval, options);

                            time_output.connect_loop(loop_time_handle);
                            alpha_output.connect_loop(loop_alpha_handle);

                            (at1.clone(), output)
                        }
                    } else {
                        //println!("Case 3");
                        let (_, output, _,_,_) = alpha_stream.distribute(&mut 0, true, &at, &at1)
                            .since_finite(visitor, beta_stream.distribute(&mut 0, false, &at, &at1),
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
                        lhs.distribute(&mut 0, true, &at, &at1)
                            .data_buffer(&loop_alpha_stream, options.get_flow_control_batches())
                            .until_infinite(visitor,
                                          rhs
                                              .distribute(&mut 0, false, &at, &at1)
                                              .data_buffer(&loop_beta_stream, options.get_flow_control_batches()),
                                          buffer_input_stream, &at, &at1, interval, options)
                } else {
                    lhs.distribute(&mut 0, true, &at, &at1)
                        .data_buffer(&loop_alpha_stream, options.get_flow_control_batches())
                        .until_finite(visitor,
                                      rhs
                                          .distribute(&mut 0, false, &at, &at1)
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
                lhs.distribute(&mut 0, true, &at, &at1).neg_since(
                    visitor, rhs.distribute(&mut 0, false, &at, &at1),
                    self.time_stream.broadcast().clone(), &at, &at1, interval, options.get_deduplication())
            }
            NegUntil(e1, e2, interval) => {
                let (at, lhs) = self.create_stream_from_evaluation_plan(visitor, *e1.clone(), options.clone(), let_map);
                let (at1, rhs) = self.create_stream_from_evaluation_plan(visitor, *e2.clone(), options.clone(), let_map);
                lhs.distribute(&mut 0, true, &at, &at1).neg_until(
                    visitor, rhs.distribute(&mut 0, false, &at, &at1),
                    self.time_stream.broadcast().clone(), &at, &at1, interval, options.get_deduplication()
                )
            }
            UnionJoin(e1, e2) => {
                let (at, lhs) = self.create_stream_from_evaluation_plan(visitor, *e1.clone(), options.clone(), let_map);
                let (at1, rhs) = self.create_stream_from_evaluation_plan(visitor, *e2.clone(), options.clone(), let_map);
                if at == at1 {
                    (at.clone(), lhs.union_equal_attrs(visitor, &rhs, &at).1)
                } else {
                    (at.clone(), lhs.union(visitor, &rhs, &at, &at1).1)
                }
            }
            Antijoin(e1, e2) => {
                let (at, lhs) = self.create_stream_from_evaluation_plan(visitor, *e1.clone(), options.clone(), let_map);
                let (at1, rhs) = self.create_stream_from_evaluation_plan(visitor, *e2.clone(), options.clone(), let_map);
                lhs.anti_join(visitor, &rhs, &at, &at1)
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    use ::{timely};
    use timely::dataflow::operators::capture::extract::Extract;
    use timely::dataflow::operators::Capture;
    use timely::dataflow::operators::Input;
    use timely::dataflow::operators::{Probe, UnorderedInput};

    use crate::{TS};
    use crate::parser::formula_parser::parse_formula_fact;
    use crate::types::default_options;

    use crate::parser::formula_syntax_tree::Constant::{Int, Str};
    use crate::timeunits::TimeInterval;

    const NUM_WORKERS: usize = 1;

    #[test]
    fn let_simple_same_vars() {
        let data = vec![
            vec!["P(5,2,5,42)"],
            vec!["P(5,2,2,42)"],
            vec!["P(5,2,2,20)"],
        ];

        let times = vec![(0,0), (1,1), (2,2), (3,3)];
        let policy = "LET P(a,b,c) = P(a,b,c,42) IN P(x,y,x)".to_string();
        let expected = vec! [(0, vec![vec![Int(5), Int(2)]])];

        test_dataflow(policy, data, times, expected);
    }

    #[test]
    fn let_simple_same_vars_anti_conj() {
        let data = vec![
            vec!["P(5,2,5,42)", "Q(5,3)"],
            vec!["P(5,2,5,42)", "Q(5,2)"],
            vec!["P(5,2,2,42)", "Q(5,2)"],
            vec!["P(5,2,2,20)", "Q(5,2)"],
        ];

        let times = vec![(0,0), (1,1), (2,2), (3,3), (4,4)];

        let policy = "LET P(a,b,c) = P(a,b,c,42) IN P(x,y,x) AND NOT Q(x,y)".to_string();
        let expected = vec! [(0, vec![vec![Int(5), Int(2)]])];
        test_dataflow(policy, data, times, expected);
    }

    #[test]
    fn let_simple_exists() {
        let data = vec![
            vec!["P(1, 2, 1, 1)"],
            vec!["P(1,0,1,1)"],
            vec!["P(5, 42, 5, 1)"],
        ];

        let times = vec![(0,0), (1,1), (2,2), (3,3)];

        let policy = "LET P(b) = EXISTS y. P(1,b,1,y) IN P(2)".to_string();
        let expected = vec! [(0, vec![vec![]])];

        test_dataflow(policy, data, times, expected);
    }

    #[test]
    fn let_simple_value() {
        let data = vec![
            vec!["P(42, 2)", "Q(3)"],
            vec!["P(1, 1)", "Q(0)"],
        ];

        let times = vec![(0,0), (1,1), (2,2)];
        let policy = "LET P(x) = EXISTS y. P(x,y) IN P(42)".to_string();
        let expected = vec! [(0, vec![vec![]])];

        test_dataflow_unordered(policy, data, times, expected);
    }

    #[test]
    fn let_simple_report_example() {
        let data = vec![
            vec!["P(1, 2, 3, 1)"],
            vec!["P(2, 3, 1, 2)"],
        ];

        let times = vec![(0,0), (1,1)];

        let policy = "LET S(a,b,c) = P(b,c,a,b) IN S(x,2,y)".to_string();
        let expected = vec! [(1, vec![vec![Int(1), Int(3)]])];

        test_dataflow_unordered(policy, data, times, expected);
    }

    #[test]
    fn let_simple_report_example2() {
        let data = vec![vec!["P(4,2)"]];
        let times = vec![(0,0)];
        let policy = "LET S(a,b) = P(b,a) IN S(2,y)".to_string();
        let expected = vec! [(0, vec![vec![Int(4)]])];

        test_dataflow_unordered(policy, data, times, expected);
    }

    #[test]
    fn let_simple_value_and_var() {
        let data = vec![
            vec!["P(42, 2, 4)", "Q(2)"],
            vec!["P(42, 2, 4)", "Q(3)"],
            vec!["P(1, 1, 4)", "Q(0)"],
        ];

        let times = vec![(0,0), (1,1), (2,2)];
        let policy = "LET P(a,b) = EXISTS z. P(a,b,z) IN P(42, x) AND Q(x)".to_string();
        let expected = vec! [(0, vec![vec![Int(2)]])];

        test_dataflow_unordered(policy, data, times, expected);
    }

    #[test]
    fn let_simple_nested_references() {
        let data = vec![
            vec!["P(42, 2)", "Q(3)"],
            vec!["P(1, 1)", "Q(0)"],
            vec!["P(42, 2)", "Q(42)"],
        ];

        let times = vec![(0,0), (1,1), (2,2), (3,3)];

        let policy = "LET P(x) = EXISTS y. P(x,y) IN P(42) AND LET P(x) = Q(x) AND NOT P(x) IN P(x)".to_string();
        let expected = vec! [(0, vec![vec![Int(3)]])];

        test_dataflow(policy, data, times, expected);
    }

    #[test]
    fn let_simple_nested_shadowing() {
        let data = vec![
            vec!["P(0)", "Q(1,2)", "S(1)"],
            vec!["P(1)", "Q(1,3)", "S(1)"],
        ];
        let times = vec![(0,0), (1,1)];
        let policy = "LET P(x) = P(x) AND EXISTS y. Q(x,y) IN ONCE [0,2] (P(y) AND (LET P(y) = S(y) IN P(x)))".to_string();
        let expected = vec![(1, vec![vec![Int(1), Int(1)]])];
        test_dataflow_unordered(policy, data, times, expected);
    }

    #[test]
    fn let_simple_complex() {
        let data = vec![
            vec!["A(4,20)", "B(20,1)", "C(1,4)"],
            vec!["A(3,20)", "B(20,8)", "C(8,9)"],
        ];

        let times = vec![(0, 0), (1, 1), (2, 2)];
        let policy = "LET S(y, z, x)=B(y,z) AND C(z,x) IN
                    LET T(a, b, c)=S(a,b,c) AND A(c,a) IN
                    T(y,z,x)".to_string();
        let expected = vec![(0, vec![vec![Int(20), Int(1), Int(4)]]), ];

        // Check that the result matches the expected output
        test_dataflow(policy, data, times, expected);
    }

    #[test]
    fn let_simple_x_twice() {
        let data = vec![
            vec!["P(3,3,42)"],
            vec!["P(1,3,42)"],
            vec!["P(42,1,42)"]
        ];
        let times = vec![(0,0), (1,1), (2,2), (3,3)];
        let policy = "LET P(x) = P(x,x,42) IN P(x)".to_string();
        let expected = vec![(0, vec![vec![Int(3)]])];
        //check that both return the same result
        test_dataflow(policy, data, times, expected);
    }

    #[test]
    fn let_simple_alpha_used_twice() {
        let data = vec![
            vec!["P(5,3,2)"],
            vec!["P(20,42,4)"],
            vec!["P(20,4,42)"],
        ];
        let times = vec![(0, 0), (1, 1), (2, 2), (3,3)];

        let policy = "LET P(a,b) = EXISTS z.P(a,b,z) IN P(x,y) AND NOT P(x,42)".to_string();

        let expected = vec![
            (
                0,
                vec![vec![Int(5), Int(3)]],
            ),
            (
                2,
                vec![vec![Int(20), Int(4)]],
            ),
        ];
        test_dataflow(policy, data, times, expected);
    }

    #[test]
    fn let_simple_in_context() {
        let data = vec![
            vec!["P(4,5)", "Q(4)"],
            vec!["P(4,5)", "Q(5)"],
            vec!["P(4,1)", "Q(4)"],
        ];
        let times = vec![(0, 0), (1, 1), (2, 2), (3,3)];

        let policy = "Q(x) AND LET P(a) = P(a,5) IN P(x)".to_string();

        let expected = vec![
            (
                0,
                vec![vec![Int(4)]],
            ),
        ];
        test_dataflow(policy, data, times, expected);
    }

    #[test]
    fn conj_and_let_simple() {
        let data = vec![
            vec!["P(2)", "Q(1)"],
            vec!["P(0)", "Q(0)"]
        ];

        let times = vec![(0,0), (1,1), (2,2)];
        let policy = "Q(x) AND LET P(y) = P(y) IN P(y)".to_string();
        let expected = vec![
            (0, vec![vec![Int(1), Int(2)]]),
            (1, vec![vec![Int(0), Int(0)]]),
        ];
        test_dataflow(policy, data, times, expected);
    }

    #[test]
    fn let_past_prev2() {
        let data = vec![
            vec!["a(2)"],
            vec!["a(3)"]
        ];

        let times = vec![(0,0), (1,1)];
        let policy = "LETPAST rec(x) = PREVIOUS [1,1] (a(x) OR rec(x)) IN rec(x)".to_string();
        let expected = vec![(1, vec![ vec![Int(2)]])];
        test_dataflow_unordered(policy, data, times, expected);
    }

    #[test]
    fn let_past_prev() {
        let data = vec![
            vec!["a(2)", "b(2)"],
            vec!["a(4)"],
            vec!["a(3)", "b(4)"]
        ];

        let times = vec![(0,0), (1,1), (2,2)];
        let policy = "LETPAST rec(x) = a(x) OR PREVIOUS [0,*) rec(x) IN rec(x) AND b(x)".to_string();
        let expected = vec![(0, vec![ vec![Int(2)]]), (2, vec![vec![Int(4)]])];
        test_dataflow_unordered(policy, data, times, expected);
    }

    #[test]
    fn let_past_prev_almost_same_1() {
        let data = vec![
            vec!["a(4)"],
            vec!["a(3)", "b(4)"]
        ];

        let times = vec![(0,0), (1,1)];
        let policy = "LETPAST rec(x) = (a(x) OR ONCE [1,10) rec(x)) IN rec(x) AND b(x)".to_string();
        let expected = vec![(1, vec![vec![Int(4)]]), ];
        test_dataflow_unordered(policy, data, times, expected);
    }
    #[test]
    fn let_past_prev_almost_same_2() {
        let data = vec![
            vec!["a(4)"],
            vec!["b(4)"]
        ];

        let times = vec![(0,0), (1,1)];
        let policy = "LETPAST rec(x) = a(x) OR PREVIOUS [0,*) rec(x) IN rec(x) AND b(x)".to_string();
        let expected = vec![(1, vec![vec![Int(4)], ]), ];
        test_dataflow_unordered(policy, data, times, expected);
    }

    #[test]
    fn let_past_understand() {
        let data = vec![
            vec!["a(4)"],
            vec!["b(4)"],
            vec!["a(9)"],
            vec!["b(4)"],
            vec!["a(10)"],
        ];

        let times = vec![(0,0), (1,1), (2,2), (3,3), (4,4)];
        let policy = "LETPAST rec(x) = a(x) OR PREVIOUS [0,*) rec(x) IN rec(x)".to_string();
        let expected = vec![
            (0, vec![vec![Int(4)]]),
            (1, vec![vec![Int(4)]]),
            (2, vec![vec![Int(4)], vec![Int(9)]]),
            (3, vec![vec![Int(4)], vec![Int(9)]]),
            (4, vec![vec![Int(4)], vec![Int(9)], vec![Int(10)]]),
        ];
        test_dataflow_unordered(policy, data, times, expected);
    }

    #[test]
    fn let_past_understand2() {
        let data = vec![
            vec!["a(10)"],
            vec!["a(20)"],
            vec!["b(5)"],
        ];

        let times = vec![(0,0), (1,1), (2,2)];
        let policy = "LETPAST rec(x) = a(x) OR PREVIOUS[0,*) rec(x) IN rec(x)".to_string();
        let expected = vec![
            (0, vec![vec![Int(10)]]),
            (1, vec![vec![Int(10)], vec![Int(20)], ]),
            (2, vec![vec![Int(10)], vec![Int(20)]]),
        ];
        test_dataflow_unordered(policy, data, times, expected);
    }

    #[test]
    fn let_past_understand3() {
        let data = vec![
            vec!["a(10)", "b(50)"],
            vec!["a(20)"],
        ];

        let times = vec![(0,0), (1,1)];
        let policy = "LETPAST rec(x,y) = (a(x) AND b(y)) OR PREVIOUS[0,*) rec(x,y) IN rec(x,y)".to_string();
        let expected = vec![
            (0, vec![vec![Int(10), Int(50)]]),
            (1, vec![vec![Int(10), Int(50)]]),
        ];
        test_dataflow_unordered(policy, data, times, expected);
    }

    #[test]
    fn let_past_prev_almost_same_more_data2() {
        let data = vec![
            vec!["b(1)", "b(8)"],
            vec!["a(4)", "a(7)", "a(9)"],
            vec!["b(4)", "b(9)"]
        ];

        let times = vec![(0,0), (1,1), (2,2)];
        let policy = "LETPAST rec(x) = (a(x) OR PREVIOUS [0,*) rec(x)) IN rec(x) AND b(x)".to_string();
        let expected = vec![(2, vec![vec![Int(4)], vec![Int(9)]]), ];
        test_dataflow_unordered(policy, data, times, expected);
    }

    #[test]
    fn let_past_tainted_inspired() {
        let data = vec![
            vec!["a(2)"],
            vec!["b(5)"],
            vec!["b(2)"],
        ];

        let times = vec![
            (0,0),
            (1,1),
            (2,2),
        ];
        let policy = "LETPAST rec(x) = a(x) OR PREVIOUS [0,*) rec(x) IN rec(x) AND b(x)".to_string();

        println!("parsed policy: {:?}", parse_formula(&policy));
        let expected = vec![(2, vec![vec![Int(2)]])];
        test_dataflow_unordered(policy, data, times, expected);
    }

    #[test]
    fn let_past_prev_simple() {
        let data = vec![
            vec!["a(3)"],
            vec!["a(2)"],
        ];

        let times = vec![(0,0), (1,1)];
        let policy = "LETPAST rec() = a(2) OR PREVIOUS [1,1] rec() IN rec()".to_string();
        let expected = vec![(1, vec![vec![]])];
        test_dataflow_unordered(policy, data, times, expected);
    }


    #[test]
    fn let_past_prev_no_data() {
        let data = vec![
        ];

        let times = vec![(0,0)];
        let policy = "LETPAST rec(x) = a(x) OR PREVIOUS [1,1] rec(x) IN rec(x) AND b(x)".to_string();
        let expected = vec![];
        test_dataflow_unordered(policy, data, times, expected);
    }





    #[test]
    fn let_simple_super_duper_simple() {
        let data = vec![
            vec!["A(4,20)", "B(20,1)"],
            vec!["A(4,20)", "B(20,1)"],
        ];

        let times = vec![(0,0), (1,1), (2,2)];
        let policy = "LET S(y,z)=B(y,z) IN S(y,z)".to_string();

        let expected = vec![
            (0, vec![vec![Int(20), Int(1)]]),
            (1, vec![vec![Int(20), Int(1)]]),
        ];
        test_dataflow(policy, data, times, expected);
    }

    #[test]
    fn let_simple_beta_more() {
        let data = vec![
            vec!["A(4,20)", "B(20,1)"],
        ];

        let times = vec![(0,0), (1,1)];
        let policy = "LET S(y,z) = B(y,z) IN A(x,y) AND S(y,z)".to_string();

        let expected = vec![(0, vec![vec![Int(4), Int(20), Int(1)]]), ];
        test_dataflow(policy, data, times, expected);
    }

    #[test]
    fn let_simple_alpha_more() {
        let data = vec![
            vec!["A(4,20)", "B(20,1)", "C(1,4)"],
            vec!["A(3,20)", "B(20,8)", "C(8,9)"],
        ];

        let times = vec![(0,0), (1,1), (2,2)];

        // this policy should actually not be allowed, since x not an argument of S
        let policy = "LET S(y,z,x)=B(y,z) AND C(z,x) IN S(y,z,x)".to_string();

        let expected = vec![
            (0, vec![vec![Int(20), Int(1), Int(4)]]),
            (1, vec![vec![Int(20), Int(8), Int(9)]]),
        ];
        //check that both return the same result
        test_dataflow(policy, data, times, expected);
    }

    #[test]
    fn let_simple_exists_alpha() {
        let data = vec![
            vec!["A(4,20)", "B(20,1)", "C(1,4)"],
            vec!["A(3,20)", "B(20,8)", "C(9,9)"],
            vec!["A(3,20)", "B(20,8)", "C(8,3)"]
        ];
        let times = vec![(0,0), (1,1), (2,2), (3,3)];

        let policy = "LET S(y,z) = (EXISTS x. (A(x,y) AND B(y,z))) IN C(z,x) AND S(y,z)".to_string();

        let expected = vec![
            (0, vec![vec![Int(1), Int(4), Int(20)]]),
            (2, vec![vec![Int(8), Int(3), Int(20)]]),
        ];
        //check that both return the same result
        test_dataflow(policy, data, times, expected);
    }

    #[test]
    fn let_simple_exists_alpha1() {
        let data = vec![
            vec!["A(4,20)", "B(20,1,1)", "C(1,4)"],
            vec!["A(3,20)", "B(20,8,8)", "C(9,9)"],
            vec!["A(3,20)", "B(20,8,8)", "C(8,3)"]
        ];
        let times = vec![(0,0), (1,1), (2,2), (3,3)];

        let policy = "LET S(y,z) = (EXISTS x. (A(x,y) AND B(y,z,z))) IN C(z,x) AND S(y,z)".to_string();

        let expected = vec![
            (0, vec![vec![Int(1), Int(4), Int(20)]]),
            (2, vec![vec![Int(8), Int(3), Int(20)]]),
        ];
        //check that both return the same result
        test_dataflow(policy, data, times, expected);
    }

    #[test]
    fn let_simple() {
        let data = vec![
            vec!["A(4,20)", "B(20,1)", "C(1,4)"],
            vec!["A(3,20)", "B(20,8)", "C(9,9)"],
            vec!["A(3,20)", "B(20,8)", "C(8,3)"]
        ];

        let times = vec![(0,0), (1,1), (2,2), (3,3)];
        let policy = "LET S(x,y,z) = B(y,z) AND C(z,x) IN A(x,y) AND S(x,y,z)".to_string();
        let expected = vec![
            (0, vec![vec![Int(4), Int(20), Int(1)]]),
            (2, vec![vec![Int(3), Int(20), Int(8)]]),
        ];
        //check that both return the same result
        test_dataflow(policy, data, times, expected);
    }

    #[test]
    fn let_simple_simple_nested() {
        let data = vec![
            vec!["P(0)", "Q(1)"]
        ];
        let times = vec![(0,0), (1,1)];

        let policy = "LET A(x) = P(x) IN LET A(x) = Q(x) IN A(x) AND A(x)".to_string();
        let expected = vec![
            (0, vec![vec![Int(1)]])
        ];
        test_dataflow(policy, data, times, expected);
    }

    #[test]
    fn let_simple_nested_alpha() {
        let data = vec![
            vec!["A(4)"],
            vec!["A(3)"]
        ];
        let times = vec![(0,0), (1,1), (2,2)];

        let policy = "LET P(x) = (LET Q(y) = A(y) IN Q(x)) IN P(3)".to_string();

        let expected = vec![
            (1, vec![vec![]])
        ];
        test_dataflow(policy, data, times, expected);
    }

    #[test]
    fn let_simple_simple_nested_2() {
        let data = vec![
            vec!["P(0)", "Q(1)"],
            vec!["P(1)", "Q(1)"],
        ];
        let times = vec![(0,0), (1,1), (2,2)];

        let policy = "LET A(x) = P(x) IN LET B(x) = Q(x) IN A(x) AND B(x)".to_string();

        let expected = vec![
            (1, vec![vec![Int(1)]])
        ];
        test_dataflow(policy, data, times, expected);
    }

    #[test]
    fn let_simple_alpha_two_occurrences() {
        let data = vec![
            vec!["P(0)", "Q(1)"],
            vec!["P(1)", "Q(1)"],
        ];
        let times = vec![(0,0), (1,1), (2,2)];

        let policy = "LET A(x) = P(x) IN A(x) AND NOT (A(x) AND Q(x))".to_string();

        let expected = vec![
            (0, vec![vec![Int(0)]]),
        ];
        test_dataflow(policy, data, times, expected);
    }

    #[test]
    fn let_simple_shadowing() {
        let data = vec![
            vec!["P(0)", "Q(1,2)"],
            vec!["P(1)", "Q(1,3)"],
        ];
        let times = vec![(0,0), (1,1), (2,2)];
        let policy = "LET P(x) = P(x) AND EXISTS y. Q(x,y) IN P(y)".to_string();
        let expected = vec![
            (1, vec![vec![Int(1)]]),
        ];
        test_dataflow(policy, data, times, expected);
    }

    #[test]
    fn let_simple_shadowing_more_beta() {
        let data = vec![
            vec!["P(0)", "Q(20,1)", "S(1,4)"],
            vec!["P(1)", "Q(1,8)", "S(9,9)"],
            vec!["P(2)", "Q(2,8)", "S(2,3)"]
        ];
        let times = vec![(0,0), (1,1), (2,2), (3,3)];

        let policy = "LET P(x) = P(x) AND EXISTS y. Q(x,y) IN P(y) AND S(y,z)".to_string();
        let expected = vec![(2, vec![vec![Int(2), Int(3)]]), ];
        test_dataflow(policy, data, times, expected);
    }

    #[test]
    fn let_simple_3() {
        let data = vec![
            vec!["P(0)", "Q(20,1)", "S(1,4)"],
            vec!["P(1)", "Q(1,8)", "S(9,9)"],
            vec!["P(2)", "Q(2,8)", "S(2,3)"],
            vec!["P(2)", "Q(2,8)", "S(2,3)"],
        ];
        let times = vec![(0,0), (1,1), (2,3), (3,6)];

        let policy = "LET P(x) = P(x) AND EXISTS y. Q(x,y) IN EVENTUALLY [0,2] (P(y) AND S(y,z))".to_string();
        let expected = vec![
            (1, vec![vec![Int(2), Int(3)]]),
            (2, vec![vec![Int(2), Int(3)]]),
            (3, vec![vec![Int(2), Int(3)]]),
        ];
        test_dataflow_unordered(policy, data, times, expected);
    }



    #[test]
    fn inspect_expression() {
        let policy = "(P0(x2,x1) AND (NOT ((NOT P1()) UNTIL[0,21) ((P2() AND (NOT ((33 = 13) AND (NOT P1())))) AND (NOT (25 = 0))))))".to_string();
        let times = vec![(0, 0), (1, 1), (2,2)];

        let data = vec![
            vec![]
        ];

        println!("{:?}", parse_formula(&policy));
        let expected = vec![];
        test_dataflow_unordered(policy, data.clone(), times.clone(), expected);
    }

    #[test]
    fn rand_formula() {
        let times = vec![(0, 0), (1, 1), (2,2)];
        let policy = "(NOT (x2 = 24)) UNTIL(0,2) P1(x1,x2)".to_string();

        let data = vec![
            vec!["P3()"],
            vec!["P1(1,1)"],
            vec!["P1(1,2)", "P1(1,24)", "P1(1,23)"]
        ];

        println!("{:?}", parse_formula(&policy));
        let expected = vec![
            (0, vec![vec![Int(1), Int(1)]]),
            (1, vec![vec![Int(1), Int(2)], vec![Int(1), Int(23)]])
        ];
        test_dataflow_unordered(policy, data.clone(), times.clone(), expected);

    }

    #[test]
    fn negated_equals() {
        let policy = "((NOT (NEXT(0,434] (((NOT (42 = 23)) UNTIL[0,312] (ONCE(0,*) (ONCE[0,*) (EVENTUALLY[0,23) ((NOT (ONCE(0,*) ((EXISTS y1. (((NOT ((EVENTUALLY[0,25) P0(y1)) AND P1(y1))) SINCE(0,*) P0(y1)) AND ((NOT P2(y1)) UNTIL[0,178) (y1 = 6)))) AND ((21 = 3) SINCE[0,*) (PREVIOUS[0,*) ((PREVIOUS(0,40) P3()) AND (NOT (15 = 30)))))))) SINCE[0,408] ((EVENTUALLY(0,478] P4()) AND (P3() AND (NOT (15 = 32))))))))) AND (ONCE[0,133] (ONCE[0,425] (NEXT(0,73] P4())))))) SINCE[0,94] (NEXT[0,292) (P5(x1,x3,x4,x2) OR (P6(x4,x3,x1) SINCE[0,*) (P7(x1,x3) SINCE[0,*) P8(x4,x3,x1,x2))))))".to_string();

        println!("{:?}", parse_formula(&policy));


        let times = vec![(0, 0), (1, 1), (2,2), (3,3)];
        let policy = "(NOT (15 = 30)) SINCE(0,*) q(x,y)".to_string();

        let data = vec![
            vec!["p()"],
            vec!["q(1,1)"],
            vec!["p()"]
        ];

        println!("{:?}", parse_formula(&policy));
        let expected = vec![(2, vec![vec![Int(1), Int(1)]])];
        test_dataflow(policy, data.clone(), times.clone(), expected);


        let times = vec![(0, 0), (1, 1), (2,2), (3,3)];
        let policy = "(P3() AND (NOT (15 = 32)))".to_string();

        let data = vec![
            vec!["P3()"],
            vec!["P3()"],
            vec!["P3()"]
        ];

        println!("{:?}", parse_formula(&policy));
        let expected = vec![
            (0, vec![vec![]]),
            (1, vec![vec![]]),
            (2, vec![vec![]])
        ];
        test_dataflow(policy, data.clone(), times.clone(), expected);

    }


    #[test]
    fn base_stream_test() {
        let data = vec![
            vec!["p(4, 3)"],
            vec!["p(6, 5)"],
            vec!["p(8, 7)"],
            vec!["p(5, 3)"],
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3), (4,4)];
        let policy = "p(x, x)".to_string();

        println!("{:?}", parse_formula(&policy));

        let expected = vec![];

        test_dataflow(policy, data.clone(), times.clone(), expected);
    }

    #[test]
    fn base_stream_test1() {
        let data = vec![
            vec!["p(4, 4)"],
            vec!["p(6, 5)"],
            vec!["p(8, 7)"],
            vec!["p(5, 5)"],
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3), (4,4)];

        let policy = "p(x, x)".to_string();

        println!("{}", parse_formula(&policy));

        let expected = vec![
            (0, vec![vec![Int(4)]]),
            (3, vec![vec![Int(5)]]),
        ];

        test_dataflow(policy, data.clone(), times.clone(), expected);
    }

    #[test]
    fn base_stream_test2() {
        let data = vec![
            vec!["p(4, 5, 4)"],
            vec!["p(6, 5, 6)"],
            vec!["p(7, 5, 8)"],
            vec!["p(5, 5, 4)"],
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3)];

        let policy = "p(x, 5, x)".to_string();

        println!("{:?}", parse_formula(&policy));

        let expected = vec![
            (0, vec![vec![Int(4)]]),
            (1, vec![vec![Int(6)]]),
        ];

        test_dataflow(policy, data.clone(), times.clone(), expected);
    }

    #[test]
    fn merged_ops() {
        let data = vec![
            vec!["p(4, 3)", "q(3,6)"],
            vec!["p(6, 5)", "q(5,7)"],
            vec!["p(8, 7)", "q(5,5)"],
            vec!["p(5, 3)", "q(7,7)"],
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3)];

        let policy = "ONCE [0, *) p(x,y)".to_string();

        println!("{}", parse_formula(&policy));

        let expected = vec![
            (0, vec![vec![(Int(4)), (Int(3))]]),
            (1, vec![vec![(Int(4)), (Int(3))], vec![Int(6), Int(5)]]),
            (2, vec![vec![(Int(4)), (Int(3))], vec![Int(6), Int(5)], vec![Int(8), Int(7)]]),
            (3, vec![vec![(Int(4)), (Int(3))], vec![Int(6), Int(5)], vec![Int(8), Int(7)], vec![Int(5), Int(3)]]),
        ];

        test_dataflow_unordered(policy, data.clone(), times.clone(), expected);

        let data = vec![
            vec!["p(4, 3)", "q(3,6)"],
            vec!["p(6, 5)", "q(5,7)"],
            vec!["p(8, 7)", "q(5,5)"],
            vec!["p(5, 3)", "q(7,7)"],
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3)];

        let policy = "EVENTUALLY [0, *) q(y,z)".to_string();

        println!("{}", parse_formula(&policy));

        let expected = vec![
            (0, vec![vec![Int(7), Int(7)], vec![Int(5), Int(5)], vec![Int(5), Int(7)], vec![Int(3), Int(6)]]),
            (1, vec![vec![Int(7), Int(7)], vec![Int(5), Int(5)], vec![Int(5), Int(7)]]),
            (2, vec![vec![Int(7), Int(7)], vec![Int(5), Int(5)]]),
            (3, vec![vec![Int(7), Int(7)]]),
        ];

        test_dataflow_unordered(policy, data.clone(), times.clone(), expected);



        let data = vec![
            vec!["p(4, 3)", "q(3,6)"],
            vec!["p(6, 5)", "q(5,7)"],
            vec!["p(8, 7)", "q(5,5)"],
            vec!["p(5, 3)", "q(7,7)"],
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3)];

        let policy = "ONCE [0, *) p(x,y) AND EVENTUALLY [0, *) q(y,z)".to_string();

        println!("{}", parse_formula(&policy));

        let expected = vec![
            (0, vec![vec![Int(4), Int(3), Int(6)]]),
            (1, vec![vec![Int(6), Int(5), Int(5)], vec![Int(6), Int(5), Int(7)]]),
            (2, vec![vec![Int(8), Int(7), Int(7)], vec![Int(6), Int(5), Int(5)]]),
            (3, vec![vec![Int(8), Int(7), Int(7)]])
        ];

        test_dataflow_unordered(policy, data.clone(), times.clone(), expected);
    }

    #[test]
    fn filter_test_value() {
        let data = vec![
            vec!["p(4, 3)"],
            vec!["p(6, 5)"],
            vec!["p(8, 7)"],
            vec!["p(5, 3)"],
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3), (4,4)];

        let policy = "p(y, x) AND (x = 3)".to_string();

        println!("{}", parse_formula(&policy));

        let expected = vec![
            (0, vec![vec![(Int(4)), (Int(3))]]),
            (3, vec![vec![(Int(5)), (Int(3))]]),
        ];

        test_dataflow(policy, data.clone(), times.clone(), expected);

        let policy = "p(y, x) AND NOT (x=3)".to_string();

        //println!("{}", parse_formula(&policy));

        let expected = vec![
            (1, vec![vec![Int(6), Int(5)]]),
            (2, vec![vec![Int(8), Int(7)]]),
        ];

        test_dataflow(policy, data, times, expected);
    }

    #[test]
    fn optimized_join() {
        let data = vec![
            vec!["p(4, 3)", "q(4, 3)"],
            vec!["p(6, 5)", "q(6, 5)"],
            vec!["p(8, 7)", "q(8, 7)"],
            vec!["p(5, 3)", "q(5, 3)"],
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3), (4,4)];

        let policy = "p(x,y) AND q(x,y)".to_string();

        println!("{}", parse_formula(&policy));

        let expected = vec![
            (0, vec![vec![(Int(4)), (Int(3))]]),
            (1, vec![vec![(Int(6)), (Int(5))]]),
            (2, vec![vec![(Int(8)), (Int(7))]]),
            (3, vec![vec![(Int(5)), (Int(3))]]),
        ];

        test_dataflow(policy, data.clone(), times.clone(), expected);
    }

    #[test]
    fn exists_test() {
        let data = vec![
            vec!["p(4, 3)"],
            vec!["p(6, 5)"],
            vec!["p(8, 7)"],
            vec!["p(5, 3)"],
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3), (4,4)];

        let policy = "EXISTSy.p(y, x)".to_string();

        println!("{}", parse_formula(&policy));
        let expected = vec![
            (0, vec![vec![(Int(3))]]),
            (1, vec![vec![(Int(5))]]),
            (2, vec![vec![(Int(7))]]),
            (3, vec![vec![(Int(3))]]),
        ];

        test_dataflow(policy, data.clone(), times.clone(), expected);

        let data = vec![
            vec!["p(1, 4, 3)"],
            vec!["p(1, 6, 5)"],
            vec!["p(1, 8, 7)"],
            vec!["p(1, 5, 3)"],
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3), (4,4)];

        let policy = "EXISTSy,x.p(z,y, x)".to_string();

        println!("{}", parse_formula(&policy));
        let expected = vec![
            (0, vec![vec![(Int(1))]]),
            (1, vec![vec![(Int(1))]]),
            (2, vec![vec![(Int(1))]]),
            (3, vec![vec![(Int(1))]]),
        ];

        test_dataflow(policy, data.clone(), times.clone(), expected);
    }

    #[test]
    fn equals_test() {
        let data = vec![
            vec!["p(4, 3)"],
            vec!["p(6, 5)"],
            vec!["p(8, 7)"],
            vec!["p(5, 3)"],
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3), (4,4)];

        let policy = "p(x,y) AND (x=5)".to_string();

        println!("{}", parse_formula(&policy));
        let expected = vec![
            //(2, vec![Data(true, vec![Int(8), Int(7)])]),
            (3, vec![vec![Int(5), Int(3)]]),
        ];

        test_dataflow(policy, data.clone(), times.clone(), expected);

        let data = vec![
            vec!["p(4, 3)"],
            vec!["p(6, 5)"],
            vec!["p(8, 7)"],
            vec!["p(5, 3)"],
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3), (4,4)];

        let policy = "p(x,y) AND NOT (x=5)".to_string();

        //println!("{}", parse_formula(&policy));
        let expected = vec![
            (0, vec![vec![Int(4), Int(3)]]),
            (1, vec![vec![Int(6), Int(5)]]),
            (2, vec![vec![Int(8), Int(7)]]),
        ];

        test_dataflow(policy, data.clone(), times.clone(), expected);
    }

    #[test]
    fn neg_temp_test() {
        let data = vec![
            vec!["p(4)", "q(5)"],
            vec!["p(6)", "q(8)"],
            vec!["p(8)"],
            vec!["p(5)"]
        ];

        let times = vec![(0,0), (1,1), (2,2), (3,3), (4,4)];
        let policy = "NOT p(x) SINCE [0,*) q(x)".to_string();
        println!("{:?}", parse_formula(&policy.clone()));
        let expected = vec![
            (0, vec![vec![Int(5)]]),
            (1, vec![vec![Int(5)], vec![Int(8)]]),
            (2, vec![vec![Int(5)]]),
        ];
        test_dataflow_unordered(policy, data, times, expected);
    }

    #[test]
    fn random_formula_3() {
        let data = vec![
            vec!["P3()"],
            vec!["P3()"],
            vec!["P3()"]
        ];

        let times = vec![(0,0), (1,1), (2,2)];
        let policy = "(PREVIOUS(0,40) P3()) AND (NOT (15 = 30))".to_string();
        let expected = vec![
            (1, vec![vec![]]),
            (2, vec![vec![]]),
        ];
        test_dataflow_unordered(policy, data.clone(), times, expected);

        let times = vec![(0,0), (1,1), (2,2), (3,3)];
        let policy = "(PREVIOUS[0,*) ((PREVIOUS(0,40) P3()) AND (NOT (15 = 30))))".to_string();
        let expected = vec![
            (2, vec![vec![]]),
            (3, vec![vec![]]),
        ];
        test_dataflow_unordered(policy, data, times, expected);
    }

    #[test]
    fn random_formula_3_1() {
        let data = vec![
            vec!["P3()"],
            vec!["P3()"],
            vec!["P3()"]
        ];

        let times = vec![(0,0), (1,1), (2,2)];
        let policy = "P3() AND NOT (15 = 30)".to_string();
        let expected = vec![
            (0, vec![vec![]]),
            (1, vec![vec![]]),
            (2, vec![vec![]]),
        ];
        test_dataflow_unordered(policy, data.clone(), times, expected);
    }

    #[test]
    fn random_formula_3_2() {
        let data = vec![
            vec!["P7(1,1)", "P8(1,1,1,1)", "P5(1,1,1,1)", "P6(1,1,1)"],
            vec!["P7(1,1)", "P8(1,1,1,1)", "P5(1,1,1,1)", "P6(1,1,1)", "P7(2,2)", "P8(2,2,2,2)", "P5(2,2,1,2)", "P6(2,1,1)"],
            vec!["P5(1,1,1,1)", "P5(2,2,2,2)", "P5(3,3,3,3)"]
        ];

        let times = vec![(0,0), (1,1), (2,2), (3,3)];
        let policy = "(P5(x1,x3,x4,x2) OR ( P6(x4,x3,x1) SINCE[0,*) (P7(x1,x3) SINCE[0,*) P8(x4,x3,x1,x2))))".to_string();
        let expected = vec![
            (0, vec![vec![Int(1), Int(1), Int(1), Int(1)]]),
            (1, vec![vec![Int(1), Int(1), Int(1), Int(1)],
                     vec![Int(2), Int(2), Int(1), Int(2)],
                     vec![Int(2), Int(2), Int(2), Int(2)]]),
            (2, vec![vec![Int(1), Int(1), Int(1), Int(1)],
                     vec![Int(2), Int(2), Int(2), Int(2)],
                     vec![Int(3), Int(3), Int(3), Int(3)]]),
        ];
        test_dataflow_unordered(policy, data.clone(), times.clone(), expected);

        let policy = "(NEXT[0,292) P5(x1,x3,x4,x2))".to_string();
        let expected = vec![
            (0, vec![vec![Int(1), Int(1), Int(1), Int(1)],
                     vec![Int(2), Int(2), Int(1), Int(2)]]),
            (1, vec![vec![Int(1), Int(1), Int(1), Int(1)],
                     vec![Int(2), Int(2), Int(2), Int(2)],
                     vec![Int(3), Int(3), Int(3), Int(3)]]),
        ];
        test_dataflow_unordered(policy, data.clone(), times, expected);


        let times = vec![(0,0), (1,1), (2,2), (3,3)];
        let policy = "(NEXT[0,292) (P5(x1,x3,x4,x2) OR ( P6(x4,x3,x1) SINCE[0,*) (P7(x1,x3) SINCE[0,*) P8(x4,x3,x1,x2) ))))".to_string();
        let expected = vec![
            (0, vec![vec![Int(1), Int(1), Int(1), Int(1)],
                     vec![Int(2), Int(2), Int(1), Int(2)],
                     vec![Int(2), Int(2), Int(2), Int(2)]]),
            (1, vec![vec![Int(1), Int(1), Int(1), Int(1)],
                     vec![Int(2), Int(2), Int(2), Int(2)],
                     vec![Int(3), Int(3), Int(3), Int(3)]]),
        ];
        test_dataflow_unordered(policy, data.clone(), times, expected);
    }

    #[test]
    fn prev_test_our() {
        let data = vec![
            vec!["a(2)", "b(2)"],
            vec!["a(4)"],
            vec!["a(3)", "b(4)"]
        ];

        let times = vec![(0,9), (1,10), (2,11)];
        let policy = "PREVIOUS [1,1] (a(x) AND b(x))".to_string();
        let expected = vec![(1, vec![vec![Int(2)]])];
        test_dataflow_unordered(policy, data, times, expected);
    }
    #[test]
    fn prev_test_our2() {
        let data = vec![
            vec!["a(2)", "b(2)"],
            vec!["a(4)"],
            vec!["a(3)", "b(4)"]
        ];

        let times = vec![(0,0), (1,1), (2,2), (3,3)];
        let policy = "PREVIOUS [0,*) a(x) AND b(x)".to_string();
        let expected = vec![(2, vec![vec![Int(4)]])];
        test_dataflow_unordered(policy, data, times, expected);
    }

    #[test]
    fn empty_join() {
        let data = vec![
            vec!["a()", "b()"],
            vec!["a()"],
            vec!["a()", "b()"]
        ];

        let times = vec![(0,0), (1,1), (2,2), (3,3)];
        let policy = "a() AND b()".to_string();
        let expected = vec![
            (0,vec![vec![]]),
            (2,vec![vec![]]),
        ];
        test_dataflow_unordered(policy, data, times, expected);
    }

    #[test]
    fn empty_join_1() {
        let data = vec![
            vec!["a()", "b()"],
            vec!["a()", "b()"],
            vec!["a()", "b()"],
            vec!["a()", "b()"],
            vec!["a()", "b()"],
            vec!["a()", "b()"],
            vec!["a()", "b()"],
            vec!["a()", "b()"],
            vec!["a()", "b()"],
            vec!["a()", "b()"],
        ];

        let times = vec![(0,0), (1,1), (2,2), (3,3), (4,4), (5,5), (6,6), (7,7), (8,8), (9,9)];
        let policy = "a() AND b()".to_string();
        let expected = vec![
            (0, vec![vec![]]),
            (1, vec![vec![]]),
            (2, vec![vec![]]),
            (3, vec![vec![]]),
            (4, vec![vec![]]),
            (5, vec![vec![]]),
            (6, vec![vec![]]),
            (7, vec![vec![]]),
            (8, vec![vec![]]),
            (9, vec![vec![]]),
        ];
        test_dataflow_unordered(policy, data.clone(), times.clone(), expected.clone());

        let policy = "(ONCE[0,312] ((a() AND b())))".to_string();
        let expected = vec![
            (0, vec![vec![]]),
            (1, vec![vec![]]),
            (2, vec![vec![]]),
            (3, vec![vec![]]),
            (4, vec![vec![]]),
            (5, vec![vec![]]),
            (6, vec![vec![]]),
            (7, vec![vec![]]),
            (8, vec![vec![]]),
            (9, vec![vec![]]),
        ];

        println!("{:?}", parse_formula(&policy));

        test_dataflow_unordered(policy, data.clone(), times.clone(), expected.clone());

        /*let data = vec![
            vec!["a()", "b()", "c(1,1)"],
            vec!["a()", "b()", "c(2,2)"],
            vec!["d()"],
            vec!["a()", "b()"],
            vec!["c(3,3)"],
        ];

        let policy = "((NOT (ONCE[0,312] (a() AND b()))) SINCE[0,301) c(x2,x1))".to_string();
        let times = vec![(0,0), (1,1), (2,2), (3,3), (4,4)];
        let expected = vec![
            (0,vec![vec![Int(1), Int(1)]]),
            (1,vec![vec![Int(2), Int(2)]]),
            (4,vec![vec![Int(3), Int(3)]]),
        ];

        test_dataflow_unordered(policy, data.clone(), times.clone(), expected.clone());

        let policy = "(ONCE(0,177) ((NOT (ONCE[0,312] (a() AND b()))) SINCE[0,301) c(x2,x1)))".to_string();
        let times = vec![(0,0), (1,1), (2,2), (3,3), (4,4)];
        let expected = vec![
            (1,vec![vec![Int(1), Int(1)]]),
            (2,vec![vec![Int(1), Int(1)], vec![Int(2), Int(2)]]),
            (3,vec![vec![Int(1), Int(1)], vec![Int(2), Int(2)]]),
            (4,vec![vec![Int(1), Int(1)], vec![Int(2), Int(2)]]),
        ];

        test_dataflow_unordered(policy, data.clone(), times.clone(), expected.clone());*/
    }

    #[test]
    fn tmp() {
        let data = vec![
            vec!["c(1,1)"],
            vec!["c(2,2)"],
            vec!["a()"],
            vec!["a()"],
            vec!["c(3,3)"],
        ];

        let policy = "(ONCE(0,177) c(x2,x1))".to_string();
        let times = vec![(0,0), (1,1), (2,2), (3,3), (4,4)];
        let expected = vec![
            (1,vec![vec![Int(1), Int(1)]]),
            (2,vec![vec![Int(1), Int(1)], vec![Int(2), Int(2)]]),
            (3,vec![vec![Int(1), Int(1)], vec![Int(2), Int(2)]]),
            (4,vec![vec![Int(1), Int(1)], vec![Int(2), Int(2)]]),
        ];

        test_dataflow_unordered(policy, data.clone(), times.clone(), expected.clone());
    }

    #[test]
    fn tmp1() {
        let data = vec![
            vec!["c(1,1)"],
            vec!["c(2,2)"],
            vec!["a()"],
            vec!["a()"],
            vec!["c(3,3)"],
        ];

        let policy = "(ONCE[0,*) c(x2,x1))".to_string();
        let times = vec![(0,0), (1,1), (2,2), (3,3), (4,4)];
        let expected = vec![
            (0,vec![vec![Int(1), Int(1)]]),
            (1,vec![vec![Int(1), Int(1)], vec![Int(2), Int(2)]]),
            (2,vec![vec![Int(1), Int(1)], vec![Int(2), Int(2)]]),
            (3,vec![vec![Int(1), Int(1)], vec![Int(2), Int(2)]]),
            (4,vec![vec![Int(1), Int(1)], vec![Int(2), Int(2)], vec![Int(3), Int(3)]]),
        ];

        test_dataflow_unordered(policy, data.clone(), times.clone(), expected.clone());
    }


    #[test]
    fn prev_test_our_3() {
        let data = vec![
            vec!["a(2)", "b(2)"],
            vec!["a(4)"],
            vec!["a(3)", "b(4)"],
            vec!["a(5)", "b(5)"],
            vec!["a(1)", "b(7)"]
        ];

        let times = vec![(0,9), (1,10), (2,11), (3,12), (4,13)];
        let policy = "PREVIOUS [1,1] (a(x) AND b(x))".to_string();
        let expected = vec![
            (1, vec![vec![Int(2)]]),
            (4, vec![vec![Int(5)]]),
        ];
        test_dataflow_unordered(policy, data, times, expected);
    }

    #[test]
    fn  nested_eventually() {
        let data = vec![
            vec!["P(1)"],
            vec!["P(2)"],
            vec!["P(3)"]
        ];

        let times = vec![(0,0), (1,1), (2,2)];
        let policy = "EVENTUALLY [0,1] EVENTUALLY [0,1] P(x)".to_string();
        let expected = vec![
            (0, vec![vec![Int(1)], vec![Int(2)], vec![Int(3)]]),
            (1, vec![vec![Int(2)], vec![Int(3)]]),
            (2, vec![vec![Int(3)]]),
        ];
        test_dataflow_unordered(policy, data, times, expected);
    }

    #[test]
    fn prev_test_our4() {
        let data = vec![
            vec!["a(2)", "b(2)"],
            vec!["a(4)"],
            vec!["a(3)", "b(4)"]
        ];

        let times = vec![(0,0), (1,1), (2,2)];
        let policy = "PREVIOUS [0,*) a(x)".to_string();
        let expected = vec![
            (1, vec![vec![Int(2)]]),
            (2, vec![vec![Int(4)]]),
        ];
        test_dataflow_unordered(policy, data, times, expected);
    }

    #[test]
    fn prev_no_interval_multiple() {
        let data = vec![vec!["b(2)"], vec!["b(5)"], vec!["a(2)"], ];
        let times = vec![(0,0), (1,1), (2,2)];
        let policy = "PREVIOUS [0,*) b(x)".to_string();

        let expected = vec![
            (1, vec![vec![Int(2)]]),
            (2, vec![vec![Int(5)]]),
        ];
        test_dataflow_unordered(policy, data, times, expected);
    }



    #[test]
    fn filter_test_value_1() {
        let data = vec![
            vec!["p(4, 5)"],
            vec!["p(6, 4)"],
            vec!["p(8, 7)"],
            vec!["p(5, 6)"],
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3), (4,4)];

        let policy = "p(y, x) AND (x = 3)".to_string();

        println!("{}", parse_formula(&policy));

        let expected = vec![];

        test_dataflow(policy, data.clone(), times.clone(), expected);

        let policy = "p(y, x) AND NOT (x = 3)".to_string();

        //println!("{}", parse_formula(&policy));

        let expected = vec![
            (0, vec![vec![(Int(4)), (Int(5))]]),
            (1, vec![vec![(Int(6)), (Int(4))]]),
            (2, vec![vec![(Int(8)), (Int(7))]]),
            (3, vec![vec![(Int(5)), (Int(6))]]),
        ];

        test_dataflow(policy, data.clone(), times.clone(), expected);
    }

    #[test]
    fn filter_test_value_2() {
        let data = vec![
            vec!["p(4, 4)"],
            vec!["p(3, 3)"],
            vec!["p(8, 8)"],
            vec!["p(6, 6)"],
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3), (4,4)];

        let policy = "p(x, x) AND (x = 3)".to_string();

        println!("{}", parse_formula(&policy));

        let expected = vec![
            (1, vec![vec![Int(3)]]),
        ];

        test_dataflow(policy, data.clone(), times.clone(), expected);

        let policy = "p(x, x) AND NOT (x=3)".to_string();

        //println!("{}", parse_formula(&policy));

        let expected = vec![
            (0, vec![vec![Int(4)]]),
            (2, vec![vec![Int(8)]]),
            (3, vec![vec![Int(6)]]),
        ];

        test_dataflow(policy, data, times, expected);
    }

    #[test]
    fn filter_test_variable() {
        let data = vec![
            vec!["p(4, 3)"],
            vec!["p(6, 5)"],
            vec!["p(8, 7)"],
            vec!["p(5, 3)"],
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3), (4,4)];

        let policy = "p(x, y) AND (x = y)".to_string();

        println!("{:?}", parse_formula(&policy));

        let expected = vec![];

        test_dataflow(policy, data.clone(), times.clone(), expected);

        let policy = "p(x, y) AND NOT (x = y)".to_string();

        //println!("{}", parse_formula(&policy));

        let expected = vec![
            (0, vec![vec![(Int(4)), (Int(3))]]),
            (1, vec![vec![(Int(6)), (Int(5))]]),
            (2, vec![vec![(Int(8)), (Int(7))]]),
            (3, vec![vec![(Int(5)), (Int(3))]]),
        ];

        test_dataflow(policy, data, times, expected);
    }

    #[test]
    fn match_vars_test() {
        //working example with constant and variable
        let ts = vec![Var("x".to_string())];
        let tuple = vec![Cst(Int(12))];
        assert_eq!(Some(HashMap::from([(Var("x".to_string()), Cst(Int(12)))])), match_vars(ts, tuple));

        // two variables that match
        let ts = vec![Var("x".to_string()), Var("x".to_string())];
        let tuple = vec![Cst(Int(12)), Cst(Int(12))];
        assert_eq!(Some(HashMap::from([(Var("x".to_string()), Cst(Int(12)))])), match_vars(ts, tuple));

        // two unmatching variables
        let ts = vec![Var("x".to_string()), Var("x".to_string())];
        let tuple = vec![Cst(Int(12)), Cst(Int(11))];
        assert_eq!(None, match_vars(ts, tuple));

        // two vaiables that match
        let ts = vec![Var("x".to_string()), Var("x".to_string())];
        let tuple = vec![Cst(Str("xx".to_string())), Cst(Str("xx".to_string()))];
        assert_eq!(Some(HashMap::from([(Var("x".to_string()), Cst(Str("xx".to_string())))])), match_vars(ts, tuple));


        let ts = vec![Var("y".to_string()), Var("x".to_string()), Var("x".to_string()), Var("y".to_string())];
        let tuple = vec![Cst(Str("ypsilon".to_string())), Cst(Int(12)), Cst(Int(12)), Cst(Str("ypsilon".to_string()))];
        assert_eq!(Some(HashMap::from([(Var("y".to_string()), Cst(Str("ypsilon".to_string()))), (Var("x".to_string()), Cst(Int(12)))])), match_vars(ts, tuple));
    }

    fn test_dataflow(
        policy: String,
        datas: Vec<Vec<&str>>,
        times: Vec<(usize, usize)>,
        mut expected: Vec<(usize, Vec<Valuation>)>,
    ) {
        let (send, recv) = std::sync::mpsc::channel();
        let send = std::sync::Arc::new(std::sync::Mutex::new(send));

        let input_data: Vec<Vec<Formula>> = datas
            .clone()
            .into_iter()
            .map(|data| data.into_iter().map(|d| parse_formula_fact(d)).collect())
            .collect();

        timely::execute(timely::Config::process(NUM_WORKERS), move |worker| {
            let send = send.lock().unwrap().clone();

            let (mut input, mut time_input, probe) = worker.dataflow::<TDataTime, _, _>(|scope| {
                let (time_input, time_stream) = scope.new_input::<usize>();
                let (input, stream) = scope.new_input::<Formula>();

                let options = default_options();
                let (_attrs, output) = create_dataflow(parse_formula(&policy), stream, time_stream, options);

                let probe = output.probe();
                output.capture_into(send);

                (input, time_input,  probe)
            });


            let next_epoch = times[0].0;
            input.advance_to(TimePoint(next_epoch));
            worker.step_while(|| probe.less_than(input.time()));
            // Send data and step the workers
            for round in 0usize..times.len() - 1 {
                let next_epoch = times[round + 1].0;
                if worker.index() == 0 {
                    time_input.send(times[round + 1].1);
                    let mut data = input_data.get(round).unwrap_or(&Vec::new()).clone();
                    input.send_batch(&mut data);
                }
                time_input.advance_to(TimePoint(next_epoch));
                input.advance_to(TimePoint(next_epoch));
                worker.step_while(|| probe.less_than(input.time()));
            }

            time_input.close();
            input.close();
            worker.step();
        }).unwrap();

        // Vector holding a tuple (timepoint, vector with data for each timestamp)
        let mut actual_res: Vec<_> = recv
            .extract()
            .iter()
            .cloned()
            .map(|(time, tuples)| (time, tuples))
            .collect();

        println!("\nExpected:");
        print_operator_result_exp(&expected);
        println!("\nActual:");
        print_operator_result(&actual_res);

        assert!(set_equality(&mut expected, &mut actual_res));
    }

    fn set_equality(
        res: &mut Vec<(usize, Vec<Valuation>)>,
        res1: &mut Vec<(TDataTime, Vec<Valuation>)>,
    ) -> bool {
        if res.len() != res1.len() {
            return false;
        }

        res.sort();
        res1.sort();

        for i in 0..res.len() {
            let (tmp_tp, tmp_res) = res[i].clone();
            let (tmp_tp1, tmp_res1) = res1[i].clone();
            let (is_lhs, tp_lhs) = if let TimePoint(tmp) = tmp_tp1 { (true, tmp) } else { (false, 0) };

            let set1: HashSet<Valuation> = tmp_res.clone().into_iter().collect();
            let set2: HashSet<Valuation> = tmp_res1.clone().into_iter().collect();

            if set1 != set2 || !is_lhs || tmp_tp != tp_lhs {
                return false
            }
        }

        return true;
    }

    fn print_operator_result(res: &Vec<(TDataTime, Vec<Valuation>)>) {
        res.iter().for_each(|(time, tuples)| {
            if let TDataTime::TimePoint(x) = time {
                println!("Tp {}: ", x.to_string());
            }

            for tuple in tuples {
                print!("    ");
                for v in tuple {
                    print!(" {}  ", v.to_string())
                };
                println!();
            }
        });
    }

    fn print_operator_result_exp(res: &Vec<(usize, Vec<Valuation>)>) {
        res.iter().for_each(|(time, tuples)| {
            println!("Tp {}: ", time.to_string());
            for tuple in tuples {
                print!("    ");
                for v in tuple {
                    print!(" {}  ", v.to_string())
                }
                println!();
            }
        });
    }

    fn test_dataflow_unordered(
        policy: String,
        datas: Vec<Vec<&str>>,
        times: Vec<(usize, usize)>,
        mut expected: Vec<(usize, Vec<Valuation>)>,
    ) {
        let (send, recv) = std::sync::mpsc::channel();
        let send = std::sync::Arc::new(std::sync::Mutex::new(send));

        let input_data: Vec<Vec<Formula>> = datas
            .clone()
            .into_iter()
            .map(|data| data.into_iter().map(|d| parse_formula_fact(d)).collect())
            .collect();

        timely::execute(timely::Config::process(NUM_WORKERS), move |worker| {
            let send = send.lock().unwrap().clone();
            let (mut input, cap, mut time_input, _time_cap, _probe) = worker.dataflow::<TDataTime, _, _>(|scope| {
                let ((time_input, time_cap), time_stream) = scope.new_unordered_input::<usize>();
                let ((input, input_cap), stream) = scope.new_unordered_input::<Formula>();
                let (_attrs, output) = create_dataflow(parse_formula(&policy), stream, time_stream, default_options());

                let probe = output.probe();
                output.capture_into(send);

                (input, input_cap, time_input, time_cap, probe)
            });

            for round in 0usize..times.len() {
                let next_epoch = times[round].0;

                if worker.index() == 0 {
                    time_input.session(cap.delayed(&TimePoint(next_epoch))).give(times[round].1);
                    let data = input_data.get(round).unwrap_or(&Vec::new()).clone();
                    input.session(cap.delayed(&TimePoint(next_epoch))).give_iterator(data.into_iter());
                }
                worker.step();
            }
            worker.step();
        }).unwrap();

        // Vector holding a tuple (timepoint, vector with data for each timestamp)
        let mut actual_res: Vec<_> = recv.extract().iter().cloned()
            .map(|(time, tuples)| (time, tuples)).collect();

        // Printing results:
        println!("\nExpected:");
        print_operator_result_exp(&expected);
        println!("\nActual:");
        print_operator_result(&actual_res);

        assert!(set_equality(&mut expected, &mut actual_res));
    }

    #[test]
    fn fact() {
        let data = vec![vec!["p(4)"], vec!["p(5)"], vec!["p(6)"]];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3)];

        let policy = "p(x)".to_string();

        let expected = vec![
            (0, vec![vec![(Int(4))]]),
            (1, vec![vec![(Int(5))]]),
            (2, vec![vec![(Int(6))]]),
        ];

        test_dataflow(policy, data, times, expected);
    }

    #[test]
    fn fact_multiple_args() {
        let data = vec![vec!["p(3, 4)"], vec!["p(5, 6)"], vec!["p(7, 8)"]];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3)];

        let policy = "p(x, y)".to_string();

        let expected = vec![
            (0, vec![vec![(Int(3)), (Int(4))]]),
            (1, vec![vec![(Int(5)), (Int(6))]]),
            (2, vec![vec![(Int(7)), (Int(8))]]),
        ];

        test_dataflow(policy, data, times, expected);
    }

    #[test]
    fn fact_different_types_or_arguments() {
        let data = vec![
            vec!["p(3, 'foo')"],
            vec!["p(5, 'bar')"],
            vec!["p(7, 'blah')"],
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3)];

        let policy = "p(x, y)".to_string();

        let expected = vec![
            (0, vec![vec![Int(3), Str("foo".to_string())]]),
            (1, vec![vec![Int(5), Str("bar".to_string())]]),
            (2, vec![vec![Int(7), Str("blah".to_string())]]),
        ];

        test_dataflow(policy, data, times, expected);
    }

    #[test]
    fn conj_simple() {
        let data = vec![
            vec!["p(3)", "q(3)"],
            vec!["p(5)", "q(5)"],
            vec!["p(7)", "q(8)"],
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3)];

        let policy = "p(x) AND q(x)".to_string();

        let expected = vec![
            (0, vec![vec![Int(3)]]),
            (1, vec![vec![Int(5)]]),
        ];

        test_dataflow(policy, data, times, expected);
    }

    #[test]
    fn conj_with_join() {
        let data = vec![
            vec!["p(3, 4)", "q(3, 5)"],
            vec!["p(5, 6)", "q(5, 7)"],
            vec!["p(7, 8)", "q(8, 8)"],
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3)];

        let policy = "p(x, y) AND q(x, z)".to_string();

        let expected = vec![
            (0, vec![vec![(Int(3)), (Int(4)), (Int(5))]]),
            (1, vec![vec![(Int(5)), (Int(6)), (Int(7))]]),
        ];

        test_dataflow(policy, data, times, expected);
    }

    #[test]
    fn conj_neg_antijoin() {
        let data = vec![
            vec!["p(3)", "q(3)"],
            vec!["p(5)", "q(5)"],
            vec!["p(7)", "q(8)"],
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3)];

        let policy = "p(x) AND NOT q(x)".to_string();

        let expected = vec![(2, vec![vec![(Int(7))]])];

        test_dataflow(policy, data, times, expected);
    }

    #[test]
    fn exists_conj_with_join() {
        let data = vec![
            vec!["p(3, 4)", "q(3, 5)"],
            vec!["p(5, 6)", "q(5, 7)"],
            vec!["p(7, 8)", "q(8, 8)"],
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3)];

        let policy = "EXISTSx.(p(x, y) AND q(x, z))".to_string();
        //let policy = "p(x, y)&&q(x, z)".to_string();

        let expected = vec![
            (0, vec![vec![Int(4), Int(5)]]),
            (1, vec![vec![Int(6), Int(7)]]),
        ];

        test_dataflow(policy, data, times, expected);
    }

    #[test]
    fn random_formula() {
        let data = vec![
            vec!["p(3, 4)", "q(3, 5)"],
            vec!["p(5, 6)", "q(5, 7)"],
            vec!["p(7, 8)", "q(8, 8)"],
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3,3)];

        let policy = "x2 = 40".to_string();

        println!("{}", parse_formula(&policy));

        let expected = vec![
            (0, vec![vec![Int(40)]]),
            (1, vec![vec![Int(40)]]),
            (2, vec![vec![Int(40)]]),
        ];

        test_dataflow(policy.clone(), data, times.clone(), expected);
    }

    #[test]
    fn random_formula2() {
        let policy = "(((NOT (ONCE(0,*) (ONCE(0,*) P0(x8,x4,x5,x6)))) UNTIL(0,279) P1(x4,x7,x6,x3,x2,x8,x5,x1)) AND (x2 = 40))".to_string();

        let data = vec![
            vec!["P0(1,1,1,1)", "P0(2,2,2,2)", "P1(1,1,1,1,40,1,1,1)"],
            vec!["P0(3,3,3,3)"],
            vec!["P0(4,4,4,4)", "P0(5,5,5,5)"],
            vec!["P0(6,6,6,6)"],
            vec!["P1(1,1,1,1,40,1,1,1)"]
        ];
        let times = vec![(0, 0), (1, 1), (2, 2), (3,3), (4,4)];
        let expected = vec![];

        test_dataflow_unordered(policy, data, times.clone(), expected);
    }




    #[test]
    fn exists_conj_with_join_1() {
        let data = vec![
            vec!["p(4, 3)", "q(3, 5)"],
            vec!["p(6, 5)", "q(5, 7)"],
            vec!["p(8, 7)", "q(8, 8)"],
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3)];

        let policy = "EXISTSx.(p(y, x) AND q(x, z))".to_string();

        println!("{}", parse_formula(&policy));

        let expected = vec![
            (0, vec![vec![Int(4), Int(5)]]),
            (1, vec![vec![Int(6), Int(7)]]),
        ];

        test_dataflow(policy, data, times, expected);
    }

    #[test]
    fn eventually_test() {
        // EOS is missing
        let data = vec![vec!["q(3, 5)"], vec!["q(5, 7)"], vec!["q(8, 8)"]];

        let times = vec![(0, 0), (1, 1), (2, 2)];

        let policy = "TRUE UNTIL [0, 1] q(x,y)".to_string();

        let expected = vec![
            (0, vec![vec![Int(3), Int(5)], vec![Int(5), Int(7)]]),
            (1, vec![vec![Int(5), Int(7)], vec![Int(8), Int(8)]]),
            (2, vec![vec![Int(8), Int(8)]]),
        ];

        test_dataflow_unordered(policy, data.clone(), times.clone(), expected);

        let policy = "TRUE UNTIL [10, 20] q(x,y)".to_string();

        let times = vec![(0, 10), (1, 20), (2, 30)];
        let expected = vec![
            (0, vec![vec![Int(5), Int(7)], vec![Int(8), Int(8)]]),
            (1, vec![vec![Int(8), Int(8)]]),
        ];

        test_dataflow_unordered(policy, data, times, expected);
    }

    #[test]
    fn benchmark_test() {
        // EOS is missing
        let times = vec![(0, 0), (1, 1), (2, 2)];

        let data = vec![
            vec!["A(1, 1)", "B(1, 2)"],
            vec!["A(1, 2)", "B(2, 1)"],
            vec!["B(2, 2)", "A(2, 2)", "C(1,1)"],
        ];

        // join A && B
        let policy = "A(a,b) AND B(b,c)".to_string();

        let expected = vec![
            (0, vec![vec![Int(1), Int(1), Int(2)]]),
            (1, vec![vec![Int(1), Int(2), Int(1)]]),
            (2, vec![vec![Int(2), Int(2), Int(2)]]),
        ];

        test_dataflow_unordered(policy, data.clone(), times.clone(), expected);

        // once and join
        println!("--------------------- Once and Join");
        let policy = "ONCE [0, 7] (A(a,b) AND B(b,c))".to_string();
        let expected = vec![
            (0, vec![vec![Int(1), Int(1), Int(2)]]),
            (1, vec![vec![Int(1), Int(1), Int(2)], vec![Int(1), Int(2), Int(1)]]),
            (2, vec![vec![Int(1), Int(1), Int(2)], vec![Int(1), Int(2), Int(1)], vec![Int(2), Int(2), Int(2)]]),
        ];

        test_dataflow_unordered(policy, data.clone(), times.clone(), expected);

        // eventually
        let policy = "EVENTUALLY [0, 7] C(z, x)".to_string();
        let expected = vec![
            (0, vec![vec![Int(1), Int(1)]]),
            (1, vec![vec![Int(1), Int(1)]]),
            (2, vec![vec![Int(1), Int(1)]]),
        ];

        test_dataflow_unordered(policy, data.clone(), times.clone(), expected);

        // anti join
        println!("----------------- Anti Join -----------------");
        let data1 = vec![
            vec!["A(1, 1, 2)", "C(1, 1)"],
            vec!["A(1, 1, 2)", "A(1, 2, 1)", "C(1, 1)"],
            vec!["A(1, 1, 2)", "A(1, 2, 1)", "A(2, 2, 2)", "C(1, 1)"],
        ];
        let policy = "A(x, y, z) AND NOT C(z, x)".to_string();
        let expected = vec![
            (0, vec![vec![Int(1), Int(1), Int(2)]]),
            (1, vec![vec![Int(1), Int(1), Int(2)]]),
            (2, vec![vec![Int(1), Int(1), Int(2)], vec![Int(2), Int(2), Int(2)]]),
        ];

        test_dataflow_unordered(policy, data1.clone(), times.clone(), expected);
    }

    #[test]
    fn benchmark_full() {
        let times = vec![(0, 0), (1, 1), (2, 2)];

        let data = vec![
            vec!["A(1, 1)", "B(1, 2)"],
            vec!["A(1, 2)", "B(2, 1)"],
            vec!["B(2, 2)", "A(2, 2)", "C(1,1)"],
        ];
        let policy = "(ONCE[0, 7] (A(x,y) AND B(y,z))) AND NOT (EVENTUALLY[0, 7] C(z, x))".to_string();
        let expected = vec![
            (0, vec![vec![Int(1), Int(1), Int(2)]]),
            (1, vec![vec![Int(1), Int(1), Int(2)]]),
            (2, vec![vec![Int(1), Int(1), Int(2)], vec![Int(2), Int(2), Int(2)]]),
        ];

        test_dataflow_unordered(policy, data.clone(), times.clone(), expected);
    }

    #[test]
    fn benchmark_full1() {
        let times = vec![(0, 0), (1, 1), (2, 2), (3,3)];

        let data = vec![
            vec!["A(1, 1)"],
            vec!["A(1, 2)"],
            vec!["A(2, 2)"],
        ];
        let policy = "EVENTUALLY[0, *) A(z, x)".to_string();
        let expected = vec![
            (0, vec![vec![Int(1), Int(1)], vec![Int(1), Int(2)], vec![Int(2), Int(2)]]),
            (1, vec![vec![Int(1), Int(2)], vec![Int(2), Int(2)]]),
            (2, vec![vec![Int(2), Int(2)]]),
        ];

        test_dataflow_unordered(policy, data.clone(), times.clone(), expected);
    }

    #[test]
    fn benchmark_full12() {
        let times = vec![(0, 0), (1, 1), (2, 2)];

        let data = vec![
            vec!["A(1, 1)", "B(1, 2)"],
            vec!["A(1, 2)", "B(2, 1)"],
            vec!["B(2, 2)", "A(2, 2)", "C(1,1)"],
        ];
        let policy = "ONCE[0, 7] A(x,y)".to_string();
        let expected = vec![
            (0, vec![vec![Int(1), Int(1)]]),
            (1, vec![vec![Int(1), Int(1)], vec![Int(1), Int(2)]]),
            (2, vec![vec![Int(1), Int(1)], vec![Int(1), Int(2)], vec![Int(2), Int(2)]]),
        ];

        test_dataflow_unordered(policy, data.clone(), times.clone(), expected);
    }

    #[test]
    fn test_union() {
        let data = vec![
            vec!["a(10, 20)", "b(20, 2)"],
            vec!["a(1, 2)", "b(2, 1)"],
            vec!["a(2, 2)", "b(4, 5)"],
        ];

        let times = vec![(0,9), (1,10), (2,11)];
        let policy = "(a(a,b) OR b(b,a))".to_string();
        let expected = vec![
            (0, vec![vec![Int(2), Int(20)], vec![Int(10), Int(20)]]),
            (1, vec![vec![Int(1), Int(2)]]),
            (2, vec![vec![Int(2), Int(2)], vec![Int(5), Int(4)]]),
        ];
        test_dataflow_unordered(policy, data, times, expected);
    }

    #[test]
    fn test_union1() {
        let data = vec![
            vec!["a(10, 20)", "b(20, 2)"],
            vec!["a(1, 2)", "b(2, 1)"],
            vec!["a(2, 2)", "b(4, 5)"],
        ];

        let times = vec![(0,9), (1,10), (2,11)];
        let policy = "(a(a,b) OR b(a,b))".to_string();
        let expected = vec![
            (0, vec![vec![Int(10), Int(20)], vec![Int(20), Int(2)]]),
            (1, vec![vec![Int(1), Int(2)], vec![Int(2), Int(1)]]),
            (2, vec![vec![Int(2), Int(2)], vec![Int(4), Int(5)]]),
        ];
        test_dataflow_unordered(policy, data, times, expected);
    }

    #[test]
    fn test() {
        let mut v: Vec<String> = Vec::new();
        v.push("a".to_string());
        v.push("c".to_string());
        v.push("b".to_string());

        for x in v.clone() {
            print!(" {} ", x);
        }

        println!();

        v.sort_by(|a, b| a.to_lowercase().cmp(&b.to_lowercase()));

        for x in v.clone() {
            print!(" {} ", x);
        }
    }

    #[test]
    fn wikipedia_case_study() {
        let x = "edit(user,0) AND ONCE[1,3] (edit(user,0) AND ONCE[1,3] edit(user,0))".to_string();
        let graph = parse_formula(&x); //generate_evaluation_plan(&parse_formula(&x));
        let exp = build_conj(build_fact("edit", vec!["user", "0"]),
                build_once(build_conj(
                    build_fact("edit", vec!["user", "0"]),
                    build_once(
                        build_fact("edit", vec!["user", "0"]),
                        TimeInterval::new(TS::FINITE(1), TS::FINITE(3)))
                ), TimeInterval::new(TS::FINITE(1), TS::FINITE(3))
            )
        );
        assert_eq!(graph, exp);
        println!("{}", graph)
    }


    fn test_dataflow_unordered_timed(
        policy: String,
        datas: Vec<Vec<String>>,
        times: Vec<(usize, usize)>,
        expected: &mut BTreeMap<usize, Vec<Vec<Constant>>>,
    ) {
        let (send, recv) = std::sync::mpsc::channel();
        let send = std::sync::Arc::new(std::sync::Mutex::new(send));

        let input_data: Vec<Vec<Formula>> = datas
            .clone()
            .into_iter()
            .map(|data| data.into_iter().map(|d| parse_formula_fact(&d)).collect())
            .collect();

        //let graph = build_dependency_graph(&parse_formula(&policy));
        //let time_execute = Instant::now();
        timely::execute(timely::Config::process(4), move |worker| {
            let send = send.lock().unwrap().clone();
            let (mut input, cap, mut time_input, time_cap, _probe) = worker.dataflow::<TDataTime, _, _>(|scope| {
                let ((time_input, time_cap), time_stream) = scope.new_unordered_input::<usize>();
                let ((input, input_cap), stream) = scope.new_unordered_input::<Formula>();
                let options = default_options();
                let (_attrs, output) = create_dataflow(parse_formula(&policy), stream, time_stream, options);

                let probe = output.probe();
                output.capture_into(send);

                (input, input_cap, time_input, time_cap, probe)
            });

            if worker.index() == 0 {
                for round in 0usize..times.len() {
                    let next_epoch = times[round].0;
                    time_input.session(time_cap.delayed(&TDataTime::TimePoint(next_epoch))).give(times[round].1);
                    let data = input_data.get(round).unwrap_or(&Vec::new()).clone();
                    input.session(cap.delayed(&TDataTime::TimePoint(next_epoch))).give_iterator(data.into_iter());
                    worker.step();
                }
            }

        }).unwrap();

        let actual_res: Vec<_> = recv
            .extract()
            .iter()
            .cloned()
            .map(|(time, tuples)| (time, tuples))
            .collect();

        let mut btree_res = BTreeMap::new();
        actual_res.iter().for_each(|(tp, data)| {
            let mut tmp_vec = Vec::new();
            data.iter().for_each(|rec| tmp_vec.push(rec.clone()));

            btree_res.insert(tp.clone(), tmp_vec);
        });

        let verdict = verify_results(btree_res, expected.clone());
        assert!(verdict);
        println!("-------------------- finsihed -------------------");
    }

    fn verify_results(
        actual: BTreeMap<TDataTime, Vec<Vec<Constant>>>,
        expected: BTreeMap<usize, Vec<Vec<Constant>>>,
    ) -> bool {
        if actual.len() != expected.len() {
            println!("Unequal length");
            return false;
        }

        for (k, values) in actual {
            if let TDataTime::TimePoint(key) = k {
                if let Some(exp_values) = expected.get(&key) {
                    if values.len() != exp_values.len() {
                        println!(
                            "Unequal number of records at Keys: ({})",
                            key.clone()
                        );
                        return false;
                    }

                    for i in 0..values.len() {
                        let act_val = values[i].clone();
                        let exp_val = exp_values[i].clone();

                        if act_val != exp_val {
                            println!(
                                "Value miss match at Keys: ({}) and index {}",
                                key.clone(),
                                i
                            );
                            return false;
                        }
                    }
                } else {
                    println!("Miss matching Keys: ({})", key.clone());
                    return false;
                }
            } else {
                println!("Key is not a usize");
                return false;
            }
        }
        println!("Results Verified succesfully");
        return true;
    }
}
