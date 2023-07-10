#![allow(unused_imports)]
#![allow(dead_code)]

use std::collections::{HashMap, HashSet};
use std::time::Instant;
use timely::dataflow::channels::pact::{Exchange, Pipeline};
use timely::dataflow::operators::feedback::ConnectLoop;
use timely::dataflow::operators::generic::source;
use timely::dataflow::operators::Delay;
use timely::dataflow::operators::Operator;
use timely::dataflow::operators::{FrontierNotificator, ToStream};
use timely::dataflow::operators::{Inspect, LoopVariable};
use timely::dataflow::scopes::Child;
use timely::dataflow::scopes::Root;
use timely::dataflow::scopes::ScopeParent;
use timely::dataflow::Stream;
use timely::progress::timestamp::RootTimestamp;
use timely::Allocate;
use timely_communication::allocator::Generic;
use {parse_formula, std};

use constants::calculate_hash;
use dataflow_constructor::dataflow_constructor::FlowValues::{Data, MetaData};
use dataflow_constructor::operators::Profiling;
use dependency_graph_generator::dependency_graph::DependencyGraph;
use dependency_graph_generator::dependency_graph_generator::build_dependency_graph;
use evaluation_plan_generator::evaluation_plan_generator::Expr::*;
use evaluation_plan_generator::evaluation_plan_generator::*;
use parser::csv_parser::*;
use parser::formula_syntax_tree::Arg::*;
use parser::formula_syntax_tree::Formula::*;
use parser::formula_syntax_tree::*;
use parser::parser::*;
use timeunits::TP::{CURR, PREV};
use timeunits::{TP, TS};

use dataflow_constructor::operators::Operators;

#[derive(Abomonation, Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum FlowValues {
    Data(bool, Vec<Arg>),
    // meta data is bool, bool; first indicates if it is a timestamp (true) or end of stream (false),
    // second bool is either true for True stream or false for False false stream
    MetaData(bool, bool),
}

pub type Record = FlowValues;
type MonitorStream<'a, A> = Stream<Child<'a, Root<A>, usize>, (usize, Record)>;
type DataStream<'a, A> = Stream<Child<'a, Root<A>, usize>, (usize, String)>;

struct DataflowConstructor<'a, A: Allocate> {
    data_stream: Stream<Child<'a, Root<A>, usize>, (usize, String)>,
    stream_map: HashMap<Expr, (Vec<String>, MonitorStream<'a, A>)>,
}

pub fn create_dataflow<'a, A: Allocate>(
    graph: DependencyGraph,
    data_stream: DataStream<'a, A>,
) -> (Vec<String>, MonitorStream<'a, A>) {
    eprintln!("Initializing dataflow...");

    let mut dataflow_constructor = DataflowConstructor {
        data_stream,
        stream_map: HashMap::new(),
    };

    let mut todo = graph.get_base_formulas();
    todo.sort();
    let mut new_todo = Vec::new();
    let mut visitor = 0;

    eprintln!(
        "Starting to build {} base dataflow operators...",
        todo.len()
    );
    while todo.len() != 0 {
        todo.retain(|f| {
            let dependencies = graph.get_formula_dependencies(&f);

            if !dataflow_constructor.all_child_streams_exist(&f, &dependencies) {
                return true;
            }

            dataflow_constructor.create_stream(&mut visitor, &f);

            let dependants = graph.get_formula_dependants(&f);
            dependants.into_iter().for_each(|dependant| {
                if !dataflow_constructor.stream_exists(&dependant) && !new_todo.contains(&dependant)
                {
                    new_todo.push(dependant);
                }
            });

            false
        });

        new_todo.retain(|f| !todo.contains(&f));
        new_todo.sort();
        todo.append(&mut new_todo);
    }

    eprintln!("Initialised {} operators...", visitor);

    let policy = graph.get_policy_formula();
    if dataflow_constructor.stream_exists(&policy) {
        eprintln!("Dataflow ready...");
        let (tmp_str, tmp_stream) = dataflow_constructor.get_stream(&policy);
        // add exhaust operator to filter all metadata before pushing data to output
        return (tmp_str.clone(), tmp_stream.exhaust(&mut 0).1.clone());
    }

    panic!("Error - output stream missing");
}

impl<'a, A: Allocate> DataflowConstructor<'a, A> {
    fn create_base_stream(
        &mut self,
        visitor: &mut usize,
        f: &Formula,
    ) -> (Vec<String>, MonitorStream<'a, A>) {
        *visitor = visitor.clone() + 1;
        let (f_name, (var_indices, f_vars), (val_indices, f_vals)) = split_fact(f);

        let exchange = Exchange::new(move |event: &(usize, String)| calculate_hash(&event.1));

        let output =
            self.data_stream
                .unary_frontier(exchange, "Base Stream", move |_cap, _info| {
                    let mut notifier = FrontierNotificator::new();
                    let mut stash: HashMap<(usize, usize), HashSet<String>> = HashMap::new();
                    move |input, output| {
                        while let Some((time, data)) = input.next() {
                            if data.len() == 0 {
                                return;
                            }

                            let tp = time.inner;

                            let name_copy = f_name.clone();
                            let var_indices_copy = var_indices.clone();
                            let val_indices_copy = val_indices.clone();
                            let vals_copy = f_vals.clone();

                            data.iter().for_each(|(ts, d)| {
                                let f = parse_formula(&d);
                                match f.clone() {
                                    Fact(_, vec) => {
                                        if vec.is_empty() {
                                            output
                                                .session(&time)
                                                .give((ts.clone(), MetaData(true, true)));
                                        } else {
                                            let (name, vars, vals) = split_vars_from_vals(
                                                &f,
                                                &var_indices_copy,
                                                &val_indices_copy,
                                            );
                                            if name == name_copy && vals == vals_copy {
                                                //output.session(&time).give((*ts, Data(true, vars.clone())));
                                                if stash.contains_key(&(tp, *ts)) {
                                                    if !stash
                                                        .entry((tp, *ts))
                                                        .or_default()
                                                        .contains(d)
                                                    {
                                                        stash
                                                            .entry((tp, *ts))
                                                            .or_default()
                                                            .insert(d.clone());
                                                        output
                                                            .session(&time)
                                                            .give((*ts, Data(true, vars.clone())));
                                                    }
                                                } else {
                                                    let mut tmp = HashSet::new();
                                                    tmp.insert(d.clone());
                                                    stash.insert((tp, *ts), tmp);

                                                    output
                                                        .session(&time)
                                                        .give((*ts, Data(true, vars.clone())));
                                                }
                                            }
                                        }
                                    }
                                    Eos => {
                                        output
                                            .session(&time)
                                            .give((ts.clone(), MetaData(false, false)));
                                    }
                                    _ => {}
                                };
                            })
                        }

                        notifier.for_each(&[input.frontier()], |time, _inf| {
                            // todo not able to deal with tp != ts cases for now
                            stash.remove(&(time.inner, time.inner));
                        });
                    }
                });

        let plan = generate_evaluation_plan(f);
        self.stream_map
            .insert(plan, (f_vars.clone(), output.clone()));

        (vec![], output)
    }

    fn create_true_stream(
        &mut self,
        visitor: &mut usize,
        f: &Formula,
    ) -> (Vec<String>, MonitorStream<'a, A>) {
        *visitor = visitor.clone() + 1;
        let (_, (_, f_vars), (_, _)) = split_fact(f);
        let mut stash: HashSet<usize> = HashSet::new();

        let output = self
            .data_stream
            .unary(Pipeline, "True Stream", move |_cap, _info| {
                move |input, output| {
                    while let Some((time, data)) = input.next() {
                        if data.len() == 0 {
                            return;
                        }
                        let (ts, str) = data[0].clone();
                        match parse_formula(&str) {
                            Eos => output
                                .session(&time)
                                .give((ts.clone(), MetaData(false, false))),
                            _ => {
                                let tp = time.inner.clone();
                                if !stash.contains(&tp) {
                                    output
                                        .session(&time)
                                        .give((ts.clone(), MetaData(true, true)));
                                    stash.insert(tp.clone());
                                }
                            }
                        };
                    }
                }
            });

        let plan = generate_evaluation_plan(f);
        self.stream_map
            .insert(plan, (f_vars.clone(), output.clone()));

        (vec![], output)
    }

    fn create_false_stream(
        &mut self,
        visitor: &mut usize,
        f: &Formula,
    ) -> (Vec<String>, MonitorStream<'a, A>) {
        *visitor = visitor.clone() + 1;
        let (_, (_, f_vars), (_, _)) = split_fact(f);
        let mut stash: HashSet<usize> = HashSet::new();

        let output = self
            .data_stream
            .unary(Pipeline, "False Stream", move |_cap, _info| {
                move |input, output| {
                    while let Some((time, data)) = input.next() {
                        if data.len() == 0 {
                            return;
                        }
                        let (ts, str) = data[0].clone();
                        match parse_formula(&str) {
                            Eos => output
                                .session(&time)
                                .give((ts.clone(), MetaData(false, false))),
                            _ => {
                                let tp = time.inner.clone();
                                if !stash.contains(&tp) {
                                    output
                                        .session(&time)
                                        .give((ts.clone(), MetaData(true, false)));
                                    stash.insert(tp.clone());
                                }
                            }
                        };
                    }
                }
            });

        let plan = generate_evaluation_plan(f);
        self.stream_map
            .insert(plan, (f_vars.clone(), output.clone()));

        (vec![], output)
    }

    fn create_stream(&mut self, visitor: &mut usize, f: &Formula) {
        if self.stream_exists(f) {
            return;
        }

        match f.clone() {
            Fact(_, _) => {
                self.create_base_stream(visitor, f);
            }
            True => {
                self.create_true_stream(visitor, f);
            }
            False => {
                self.create_false_stream(visitor, f);
            }
            _ => {
                let plan = generate_evaluation_plan(f);
                self.create_stream_from_evaluation_plan(visitor, plan);
            }
        };
    }

    fn create_stream_from_evaluation_plan(
        &mut self,
        visitor: &mut usize,
        plan: Expr,
    ) -> (Vec<String>, MonitorStream<'a, A>) {
        if self.stream_map.contains_key(&plan) {
            return self.stream_map.get(&plan).unwrap().clone();
        }
        let out = match plan.clone() {
            EMPTY => {
                let empty_stream = source(&self.data_stream.scope(), "Empty stream", |_| |_| {});
                (Vec::new(), empty_stream)
            }
            Assign(tp, f) => {
                let (attrs, stream) = self.get_stream(&*f);
                if let PREV = tp {
                    *visitor = visitor.clone() + 1;
                    (
                        attrs,
                        stream.delay(|_d, tp| RootTimestamp::new(tp.inner.clone() + 1)),
                    )
                } else {
                    (attrs, stream)
                }
            }
            Join(e1, e2) => {
                let (attrs1, lhs) = self.create_stream_from_evaluation_plan(visitor, *e1);
                let (attrs2, rhs) = self.create_stream_from_evaluation_plan(visitor, *e2);

                lhs.join(visitor, &rhs, &attrs1, &attrs2)
            }
            Expr::Since(e1, e2, interval) => {
                let (attrs1, lhs) = self.create_stream_from_evaluation_plan(visitor, *e1);
                let (attrs2, rhs) = self.create_stream_from_evaluation_plan(visitor, *e2);
                lhs.distribute(&mut 0, true, &attrs1, &attrs2).1.since(
                    visitor,
                    &rhs.distribute(&mut 0, false, &attrs1, &attrs2).1,
                    &attrs1,
                    &attrs2,
                    interval,
                )
            }
            Expr::Until(e1, e2, interval) => {
                let (attrs1, lhs) = self.create_stream_from_evaluation_plan(visitor, *e1);
                let (attrs2, rhs) = self.create_stream_from_evaluation_plan(visitor, *e2);
                lhs.distribute(&mut 0, true, &attrs1, &attrs2).1.until(
                    visitor,
                    &rhs.distribute(&mut 0, false, &attrs1, &attrs2).1,
                    &attrs1,
                    &attrs2,
                    interval,
                )
            }
            UnionJoin(e1, e2) => {
                let (attrs1, lhs) = self.create_stream_from_evaluation_plan(visitor, *e1);
                let (attrs2, rhs) = self.create_stream_from_evaluation_plan(visitor, *e2);

                lhs.union(visitor, &rhs, &attrs1, &attrs2)
            }
            Antijoin(e1, e2) => {
                let (attrs1, lhs) = self.create_stream_from_evaluation_plan(visitor, *e1);
                let (attrs2, rhs) = self.create_stream_from_evaluation_plan(visitor, *e2);

                lhs.anti_join(visitor, &rhs, &attrs1, &attrs2)
            }
            Project(var, expr) => {
                let (attrs, stream) = self.create_stream_from_evaluation_plan(visitor, *expr);

                stream.projection(visitor, &attrs, &vec![var])
            }
            Extend(var1, var2, expr) => {
                let (attrs, stream) = self.create_stream_from_evaluation_plan(visitor, *expr);

                stream.equality(visitor, &attrs, &var1, &var2)
            }
            Filter(var, val, expr) => {
                let (attrs, stream) = self.create_stream_from_evaluation_plan(visitor, *expr);

                stream.filter(visitor, attrs.clone(), var, val)
            }
            NegFilter(var, val, expr) => {
                let (attrs, stream) = self.create_stream_from_evaluation_plan(visitor, *expr);

                stream.neg_filter(visitor, attrs.clone(), var, val)
            }
            Error(m) => {
                eprintln!("{:?}", m);
                panic!();
            }
            _ => panic!("Evaluation operator not recognised: {:?}", plan),
        };

        self.stream_map.insert(plan, out.clone());
        out
    }

    fn all_child_streams_exist(&self, f: &Formula, subformulas: &Vec<Formula>) -> bool {
        let mut present = true;

        subformulas.iter().for_each(|subf| {
            if subf == f {
                return;
            }

            if !self.stream_exists(&subf) {
                present = false;
            }
        });

        present
    }

    fn stream_exists(&self, f: &Formula) -> bool {
        let plan = generate_evaluation_plan(f);
        self.stream_map.contains_key(&plan)
    }

    fn get_stream(&self, f: &Formula) -> (Vec<String>, MonitorStream<'a, A>) {
        if !self.stream_exists(f) {
            panic!(
                "Attempting to use an uninitialised stream for {}",
                f.to_string()
            )
        }
        let plan = generate_evaluation_plan(f);
        self.stream_map.get(&plan).unwrap().clone()
    }
}

fn contains_circular_dependency(f: &Formula, plan: &Expr) -> bool {
    match plan {
        Assign(_, subf) => *subf.clone() == f.clone(),
        Project(_, expr) | Extend(_, _, expr) | Filter(_, _, expr) | NegFilter(_, _, expr) => {
            contains_circular_dependency(f, expr)
        }
        UnionJoin(lhs, rhs)
        | Join(lhs, rhs)
        | Antijoin(lhs, rhs)
        | Expr::Since(lhs, rhs, _)
        | Expr::Until(lhs, rhs, _) => {
            contains_circular_dependency(f, &*lhs) || contains_circular_dependency(f, &*rhs)
        }
        EMPTY | FULL | Error(_) => false,
    }
}

fn split_fact(f: &Formula) -> (String, (Vec<usize>, Vec<String>), (Vec<usize>, Vec<Arg>)) {
    let mut name = String::new();
    let mut vars_indices = vec![];
    let mut vars = vec![];
    let mut vals_indices = vec![];
    let mut vals = vec![];

    match f.clone() {
        Fact(n, args) => {
            name = n;
            args.into_iter()
                .enumerate()
                .for_each(|(index, arg)| match arg.clone() {
                    Int(_) | Str(_) => {
                        vals_indices.push(index);
                        vals.push(arg)
                    }
                    Var(v) => {
                        vars_indices.push(index);
                        vars.push(v)
                    }
                });
        }
        _ => (),
    }

    (name, (vars_indices, vars), (vals_indices, vals))
}

fn split_vars_from_vals(
    f: &Formula,
    var_indices: &Vec<usize>,
    val_indices: &Vec<usize>,
) -> (String, Vec<Arg>, Vec<Arg>) {
    let mut name = String::new();
    let mut vars = vec![];
    let mut vals = vec![];

    match f.clone() {
        Fact(n, args) => {
            name = n;
            args.into_iter().enumerate().for_each(|(i, arg)| {
                if var_indices.contains(&i) {
                    vars.push(arg);
                } else if val_indices.contains(&i) {
                    vals.push(arg);
                }
            })
        }
        _ => (),
    }

    (name, vars, vals)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    use std::time::Instant;
    use timely;
    use timely::dataflow::operators::capture::extract::Extract;
    use timely::dataflow::operators::Capture;
    use timely::dataflow::operators::Input;
    use timely::dataflow::operators::{Probe, UnorderedInput};

    use timely::progress::nested::product::Product;

    use parser::formula_syntax_tree::Arg;

    const NUM_WORKERS: usize = 6;

    #[test]
    fn split_vars_from_vals_test() {
        let f = build_fact("p", vec!["x", "2", "y", "4"]);
        let var_indices = vec![0, 2];
        let val_indices = vec![1, 3];

        let (n, vars, vals) = split_vars_from_vals(&f, &var_indices, &val_indices);

        assert_eq!("p".to_string(), n);
        assert_eq!(vec![Var("x".to_string()), Var("y".to_string())], vars);
        assert_eq!(vec![Int(2), Int(4)], vals);
    }

    #[test]
    fn split_fact_test() {
        let f = build_fact("p", vec!["x", "2", "y", "4"]);
        let name = "p".to_string();
        let expected_vars = vec!["x".to_string(), "y".to_string()];
        let expected_vals = vec![Int(2), Int(4)];
        let expected_var_indices = vec![0, 2];
        let expected_val_indices = vec![1, 3];

        let (n, (var_indices, vars), (val_indices, vals)) = split_fact(&f);

        assert_eq!(name, n);
        assert_eq!(expected_vars, vars);
        assert_eq!(expected_vals, vals);
        assert_eq!(expected_var_indices, var_indices);
        assert_eq!(expected_val_indices, val_indices);
    }

    fn test_dataflow(
        policy: String,
        datas: Vec<Vec<&str>>,
        times: Vec<(usize, usize)>,
        mut expected: Vec<(usize, Vec<(usize, Record)>)>,
    ) {
        let (send, recv) = ::std::sync::mpsc::channel();
        let send = ::std::sync::Arc::new(::std::sync::Mutex::new(send));

        let input_data: Vec<Vec<String>> = datas
            .clone()
            .into_iter()
            .map(|data| data.into_iter().map(|d| d.to_string()).collect())
            .collect();

        let graph = build_dependency_graph(&parse_formula(&policy));
        timely::execute(timely::Configuration::Process(NUM_WORKERS), move |worker| {
            let send = send.lock().unwrap().clone();

            let (mut input, probe) = worker.dataflow::<usize, _, _>(|scope| {
                let (input, stream) = scope.new_input::<(usize, String)>();

                let (_attrs, output) = create_dataflow(graph.clone(), stream);

                let probe = output.probe();
                output.capture_into(send);

                (input, probe)
            });

            let next_epoch = times[0].0;
            input.advance_to(next_epoch);

            worker.step_while(|| probe.less_than(input.time()));
            // Send data and step the workers
            for round in 0usize..times.len() - 1 {
                let next_epoch = times[round + 1].0;

                if worker.index() == 0 {
                    let data = input_data.get(round).unwrap_or(&Vec::new()).clone();

                    for d in data {
                        input.send((times[round].1, d));
                    }
                }

                input.advance_to(next_epoch);

                worker.step_while(|| probe.less_than(input.time()));
            }
            input.close();
            worker.step();
            worker.step();
        })
        .unwrap();

        // Vector holding a tuple (timepoint, vector with data for each timestamp)
        let mut actual_res: Vec<_> = recv
            .extract()
            .iter()
            .cloned()
            .map(|(time, tuples)| (time.inner, tuples))
            .collect();

        //sort_operator_result(&mut actual_res);
        //sort_operator_result(&mut expected);

        // Printing results:
        println!("\nExpected:");
        print_operator_result(&expected);
        println!("\nActual:");
        print_operator_result(&actual_res);

        assert!(set_equality(&mut expected, &mut actual_res));
    }

    fn set_equality(
        res: &mut Vec<(usize, Vec<(usize, Record)>)>,
        res1: &mut Vec<(usize, Vec<(usize, Record)>)>,
    ) -> bool {
        if res.len() != res1.len() {
            return false;
        }

        res.sort();
        res1.sort();

        for i in 0..res.len() {
            let (tmp_tp, tmp_res) = res[i].clone();
            let (tmp_tp1, tmp_res1) = res1[i].clone();

            if tmp_tp != tmp_tp1 {
                return false;
            }

            if tmp_res.len() != tmp_res1.len() {
                return false;
            }

            for j in 0..(tmp_res.len()) {
                let (rec_ts, rec) = tmp_res[j].clone();
                let (rec_ts1, rec1) = tmp_res1[j].clone();

                if rec_ts != rec_ts1 {
                    return false;
                }

                let is_in = match rec.clone() {
                    Data(_, val) => {
                        let mut tmp_val = val.clone();
                        match rec1 {
                            Data(_, val1) => {
                                let mut tmp_val1 = val1.clone();
                                tmp_val.sort();
                                tmp_val1.sort();
                                tmp_val == tmp_val1
                            }
                            _ => true,
                        }
                    }
                    _ => true,
                };

                if !is_in {
                    return false;
                }
            }
        }

        return true;
    }

    fn print_operator_result(res: &Vec<(usize, Vec<(usize, Record)>)>) {
        res.iter().for_each(|(time, tuples)| {
            println!("Tp {}: ", time.to_string());
            for (ts, tuple) in tuples {
                print!("    ");
                match tuple.clone() {
                    Data(_, v) => {
                        print!("TS {}:", ts);
                        for v_ in v {
                            print!(" {}  ", v_.to_string())
                        }
                    }
                    _ => {}
                };
                println!();
            }
        });
    }

    fn test_dataflow_unordered(
        policy: String,
        datas: Vec<Vec<&str>>,
        times: Vec<(usize, usize)>,
        mut expected: Vec<(usize, Vec<(usize, Record)>)>,
    ) {
        let (send, recv) = ::std::sync::mpsc::channel();
        let send = ::std::sync::Arc::new(::std::sync::Mutex::new(send));

        let input_data: Vec<Vec<String>> = datas
            .clone()
            .into_iter()
            .map(|data| data.into_iter().map(|d| d.to_string()).collect())
            .collect();

        let graph = build_dependency_graph(&parse_formula(&policy));
        timely::execute(timely::Configuration::Process(NUM_WORKERS), move |worker| {
            let send = send.lock().unwrap().clone();

            let (mut input, cap, _probe) = worker.dataflow::<usize, _, _>(|scope| {
                let ((input, input_cap), stream) = scope.new_unordered_input::<(usize, String)>();

                let (_attrs, output) = create_dataflow(graph.clone(), stream);

                let probe = output.probe();
                output.capture_into(send);

                (input, input_cap, probe)
            });

            let _next_epoch = times[0].0;
            //input.advance_to(next_epoch);

            //worker.step_while(|| probe.less_than(input.time()));
            // Send data and step the workers
            for round in 0usize..times.len() {
                let next_epoch = times[round].0;
                let new_prod = Product::new(cap.outer.clone(), next_epoch);

                if worker.index() == 0 {
                    let data = input_data.get(round).unwrap_or(&Vec::new()).clone();

                    for d in data {
                        input
                            .session(cap.delayed(&new_prod))
                            .give((times[round].1, d));
                    }
                }

                //input.advance_to(next_epoch);

                //worker.step_while(|| probe.less_than(input.time()));
                worker.step();
            }
            let new_prod = Product::new(cap.outer.clone(), times.len());
            input
                .session(cap.delayed(&new_prod))
                .give((1000, "<eos>".parse().unwrap()));
        })
        .unwrap();

        // Vector holding a tuple (timepoint, vector with data for each timestamp)
        let mut actual_res: Vec<_> = recv
            .extract()
            .iter()
            .cloned()
            .map(|(time, tuples)| (time.inner, tuples))
            .collect();

        //sort_operator_result(&mut actual_res);
        //sort_operator_result(&mut expected);

        // Printing results:
        println!("\nExpected:");
        print_operator_result(&expected);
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
            (0, vec![(0, Data(true, vec![Arg::Int(4)]))]),
            (1, vec![(1, Data(true, vec![Arg::Int(5)]))]),
            (2, vec![(2, Data(true, vec![Arg::Int(6)]))]),
        ];

        test_dataflow(policy, data, times, expected);
    }

    #[test]
    fn fact_multiple_args() {
        let data = vec![vec!["p(3, 4)"], vec!["p(5, 6)"], vec!["p(7, 8)"]];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3)];

        let policy = "p(x, y)".to_string();

        let expected = vec![
            (0, vec![(0, Data(true, vec![Arg::Int(3), Arg::Int(4)]))]),
            (1, vec![(1, Data(true, vec![Arg::Int(5), Arg::Int(6)]))]),
            (2, vec![(2, Data(true, vec![Arg::Int(7), Arg::Int(8)]))]),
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
            (
                0,
                vec![(
                    0,
                    Data(true, vec![Arg::Int(3), Arg::Str("foo".to_string())]),
                )],
            ),
            (
                1,
                vec![(
                    1,
                    Data(true, vec![Arg::Int(5), Arg::Str("bar".to_string())]),
                )],
            ),
            (
                2,
                vec![(
                    2,
                    Data(true, vec![Arg::Int(7), Arg::Str("blah".to_string())]),
                )],
            ),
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

        let policy = "p(x)&&q(x)".to_string();

        let expected = vec![
            (0, vec![(0, Data(true, vec![Arg::Int(3)]))]),
            (1, vec![(1, Data(true, vec![Arg::Int(5)]))]),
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

        let policy = "p(x, y)&&q(x, z)".to_string();

        let expected = vec![
            (
                0,
                vec![(0, Data(true, vec![Arg::Int(3), Arg::Int(5), Arg::Int(4)]))],
            ),
            (
                1,
                vec![(1, Data(true, vec![Arg::Int(5), Arg::Int(7), Arg::Int(6)]))],
            ),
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

        let policy = "p(x)&&~q(x)".to_string();

        let expected = vec![(2, vec![(2, Data(true, vec![Arg::Int(7)]))])];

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

        let policy = "Ex.(p(x, y)&&q(x, z))".to_string();
        //let policy = "p(x, y)&&q(x, z)".to_string();

        let expected = vec![
            (0, vec![(0, Data(true, vec![Arg::Int(4), Arg::Int(5)]))]),
            (1, vec![(1, Data(true, vec![Arg::Int(6), Arg::Int(7)]))]),
        ];

        test_dataflow(policy, data, times, expected);
    }

    #[test]
    fn exists_conj_with_join_1() {
        let data = vec![
            vec!["p(4, 3)", "q(3, 5)"],
            vec!["p(6, 5)", "q(5, 7)"],
            vec!["p(8, 7)", "q(8, 8)"],
        ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3)];

        let policy = "Ex.(p(y, x)&&q(x, z))".to_string();
        //let policy = "p(y, x)&&q(x, z)".to_string();

        println!("{}", parse_formula(&policy));

        let expected = vec![
            (0, vec![(0, Data(true, vec![Arg::Int(4), Arg::Int(5)]))]),
            (1, vec![(1, Data(true, vec![Arg::Int(6), Arg::Int(7)]))]),
        ];

        test_dataflow(policy, data, times, expected);
    }

    #[test]
    fn once_test() {
        let data = vec![vec!["q(3, 5)"], vec!["q(5, 7)"], vec!["q(8, 8)", "<eos>"]];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3)];

        let policy = "true <S> [0, 1] q(x,y)".to_string();

        let expected = vec![
            (0, vec![(0, Data(true, vec![Arg::Int(3), Arg::Int(5)]))]),
            (
                1,
                vec![
                    (1, Data(true, vec![Arg::Int(3), Arg::Int(5)])),
                    (1, Data(true, vec![Arg::Int(5), Arg::Int(7)])),
                ],
            ),
            (
                2,
                vec![
                    (2, Data(true, vec![Arg::Int(5), Arg::Int(7)])),
                    (2, Data(true, vec![Arg::Int(8), Arg::Int(8)])),
                ],
            ),
        ];

        test_dataflow(policy, data.clone(), times.clone(), expected);

        let policy = "true <S> [10, 20] q(x,y)".to_string();

        let times = vec![(0, 10), (1, 20), (2, 30), (3, 40)];
        let expected = vec![
            (1, vec![(20, Data(true, vec![Arg::Int(3), Arg::Int(5)]))]),
            (
                2,
                vec![
                    (30, Data(true, vec![Arg::Int(3), Arg::Int(5)])),
                    (30, Data(true, vec![Arg::Int(5), Arg::Int(7)])),
                ],
            ),
        ];

        test_dataflow(policy, data, times, expected);

        let data = vec![vec!["q(3, 5)"], vec!["q(5, 7)"], vec!["q(8, 8)", "<eos>"]];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3)];

        let policy = "Once [0, 1] q(x,y)".to_string();

        let expected = vec![
            (0, vec![(0, Data(true, vec![Arg::Int(3), Arg::Int(5)]))]),
            (
                1,
                vec![
                    (1, Data(true, vec![Arg::Int(3), Arg::Int(5)])),
                    (1, Data(true, vec![Arg::Int(5), Arg::Int(7)])),
                ],
            ),
            (
                2,
                vec![
                    (2, Data(true, vec![Arg::Int(5), Arg::Int(7)])),
                    (2, Data(true, vec![Arg::Int(8), Arg::Int(8)])),
                ],
            ),
        ];

        test_dataflow(policy, data.clone(), times.clone(), expected);

        let policy = "Once [10, 20] q(x,y)".to_string();

        let times = vec![(0, 10), (1, 20), (2, 30), (3, 40)];
        let expected = vec![
            (1, vec![(20, Data(true, vec![Arg::Int(3), Arg::Int(5)]))]),
            (
                2,
                vec![
                    (30, Data(true, vec![Arg::Int(3), Arg::Int(5)])),
                    (30, Data(true, vec![Arg::Int(5), Arg::Int(7)])),
                ],
            ),
        ];

        test_dataflow(policy, data, times, expected);
    }

    #[test]
    fn eventually_test() {
        // EOS is missing
        let data = vec![vec!["q(3, 5)"], vec!["q(5, 7)"], vec!["q(8, 8)"]];

        let times = vec![(0, 0), (1, 1), (2, 2)];

        let policy = "true <U> [0, 1] q(x,y)".to_string();

        let expected = vec![
            (
                0,
                vec![
                    (0, Data(true, vec![Arg::Int(3), Arg::Int(5)])),
                    (0, Data(true, vec![Arg::Int(5), Arg::Int(7)])),
                ],
            ),
            (
                1,
                vec![
                    (1, Data(true, vec![Arg::Int(5), Arg::Int(7)])),
                    (1, Data(true, vec![Arg::Int(8), Arg::Int(8)])),
                ],
            ),
            (2, vec![(2, Data(true, vec![Arg::Int(8), Arg::Int(8)]))]),
        ];

        test_dataflow_unordered(policy, data.clone(), times.clone(), expected);

        let policy = "true <U> [10, 20] q(x,y)".to_string();

        let times = vec![(0, 10), (1, 20), (2, 30)];
        let expected = vec![
            (
                0,
                vec![
                    (10, Data(true, vec![Arg::Int(5), Arg::Int(7)])),
                    (10, Data(true, vec![Arg::Int(8), Arg::Int(8)])),
                ],
            ),
            (1, vec![(20, Data(true, vec![Arg::Int(8), Arg::Int(8)]))]),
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
        let policy = "A(a,b) && B(b,c) ".to_string();

        let expected = vec![
            (
                0,
                vec![(0, Data(true, vec![Arg::Int(1), Arg::Int(1), Arg::Int(2)]))],
            ),
            (
                1,
                vec![(1, Data(true, vec![Arg::Int(1), Arg::Int(2), Arg::Int(1)]))],
            ),
            (
                2,
                vec![(2, Data(true, vec![Arg::Int(2), Arg::Int(2), Arg::Int(2)]))],
            ),
        ];

        test_dataflow_unordered(policy, data.clone(), times.clone(), expected);

        // once and join
        let policy = "Once [0, 7] (A(a,b) && B(b,c)) ".to_string();
        let expected = vec![
            (
                0,
                vec![(0, Data(true, vec![Arg::Int(1), Arg::Int(1), Arg::Int(2)]))],
            ),
            (
                1,
                vec![
                    (1, Data(true, vec![Arg::Int(1), Arg::Int(1), Arg::Int(2)])),
                    (1, Data(true, vec![Arg::Int(1), Arg::Int(2), Arg::Int(1)])),
                ],
            ),
            (
                2,
                vec![
                    (2, Data(true, vec![Arg::Int(1), Arg::Int(1), Arg::Int(2)])),
                    (2, Data(true, vec![Arg::Int(1), Arg::Int(2), Arg::Int(1)])),
                    (2, Data(true, vec![Arg::Int(2), Arg::Int(2), Arg::Int(2)])),
                ],
            ),
        ];

        test_dataflow_unordered(policy, data.clone(), times.clone(), expected);

        // eventually
        let policy = "Eventually [0, 7] C(z, x)".to_string();
        let expected = vec![
            (0, vec![(0, Data(true, vec![Arg::Int(1), Arg::Int(1)]))]),
            (1, vec![(1, Data(true, vec![Arg::Int(1), Arg::Int(1)]))]),
            (2, vec![(2, Data(true, vec![Arg::Int(1), Arg::Int(1)]))]),
        ];

        test_dataflow_unordered(policy, data.clone(), times.clone(), expected);

        // anti join
        println!("----------------- Anti Join -----------------");
        let data1 = vec![
            vec!["A(1, 1, 2)", "C(1, 1)"],
            vec!["A(1, 1, 2)", "A(1, 2, 1)", "C(1, 1)"],
            vec!["A(1, 1, 2)", "A(1, 2, 1)", "A(2, 2, 2)", "C(1, 1)"],
        ];
        let policy = "A(x, y, z) && ~ C(z, x)".to_string();
        let expected = vec![
            (
                0,
                vec![(0, Data(true, vec![Arg::Int(1), Arg::Int(1), Arg::Int(2)]))],
            ),
            (
                1,
                vec![(1, Data(true, vec![Arg::Int(1), Arg::Int(1), Arg::Int(2)]))],
            ),
            (
                2,
                vec![
                    (2, Data(true, vec![Arg::Int(1), Arg::Int(1), Arg::Int(2)])),
                    (2, Data(true, vec![Arg::Int(2), Arg::Int(2), Arg::Int(2)])),
                ],
            ),
        ];

        test_dataflow_unordered(policy, data1.clone(), times.clone(), expected);

        // (ONCE[0, 7] (A(x,y) AND B(y,z))) AND NOT EVENTUALLY [0, 7] C(z,x)
        //let policy = "Once [0, 7] (A(x,y) && B(y,z)) && (~(Eventually [0, 7] C(z, x)))".to_string();
        let policy = "(Once [0, 7] (A(x,y) && B(y,z))) && (~Eventually [0, 7] C(z, x))".to_string();
        let expected = vec![
            (
                0,
                vec![(0, Data(true, vec![Arg::Int(1), Arg::Int(1), Arg::Int(2)]))],
            ),
            (
                1,
                vec![(1, Data(true, vec![Arg::Int(1), Arg::Int(1), Arg::Int(2)]))],
            ),
            (
                2,
                vec![
                    (2, Data(true, vec![Arg::Int(1), Arg::Int(1), Arg::Int(2)])),
                    (2, Data(true, vec![Arg::Int(2), Arg::Int(2), Arg::Int(2)])),
                ],
            ),
        ];

        println!("{}", parse_formula(&policy));
        test_dataflow_unordered(policy, data.clone(), times.clone(), expected);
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

        println!("");

        v.sort_by(|a, b| a.to_lowercase().cmp(&b.to_lowercase()));

        for x in v.clone() {
            print!(" {} ", x);
        }
    }

    #[test]
    fn timed_benchmark() {
        let start = Instant::now();
        let policy = "((Once [0, 7] A(x,y)) && B(y,z)) && (~Eventually [0, 7] C(z, x))".to_string();
        let result = parse_csv_file_to_vec(
            "./data/Benchmark_10K".to_string(),
            "Benchmark_10K".to_string(),
        );

        let mut times = Vec::new();
        let mut datas = Vec::new();

        result.iter().for_each(|((tp, ts), tuples)| {
            times.push((tp.clone(), ts.clone()));
            datas.push(tuples.clone());
        });

        let mut expected = parse_verimon_results("./data/VerimonResults_10K".to_string());
        println!("Time elapsed preparation is: {:?}", start.elapsed());

        test_dataflow_unordered_timed(policy, datas, times, &mut expected);
    }

    fn test_dataflow_unordered_timed(
        policy: String,
        datas: Vec<Vec<String>>,
        times: Vec<(usize, usize)>,
        expected: &mut BTreeMap<(usize, usize), Vec<Vec<Arg>>>,
    ) {
        let start_overhead = Instant::now();
        let (send, recv) = ::std::sync::mpsc::channel();
        let send = ::std::sync::Arc::new(::std::sync::Mutex::new(send));

        let input_data: Vec<Vec<String>> = datas
            .clone()
            .into_iter()
            .map(|data| data.into_iter().map(|d| d.to_string()).collect())
            .collect();

        let graph = build_dependency_graph(&parse_formula(&policy));
        let time_execute = Instant::now();
        timely::execute(timely::Configuration::Process(4), move |worker| {
            let send = send.lock().unwrap().clone();
            let (mut input, cap, _probe) = worker.dataflow::<usize, _, _>(|scope| {
                let ((input, input_cap), stream) = scope.new_unordered_input::<(usize, String)>();

                let (_attrs, output) = create_dataflow(graph.clone(), stream);

                let probe = output.probe();
                output.capture_into(send);

                (input, input_cap, probe)
            });

            println!("Time elapsed for overhead: {:?}", start_overhead.elapsed());
            // Send data and step the workers
            let start_computation = Instant::now();
            if worker.index() == 0 {
                for round in 0usize..times.len() {
                    let next_epoch = times[round].0;
                    let new_prod = Product::new(cap.outer.clone(), next_epoch);

                    let data = input_data.get(round).unwrap_or(&Vec::new()).clone();
                    for d in data {
                        input
                            .session(cap.delayed(&new_prod))
                            .give((times[round].1, d));
                    }

                    worker.step();
                }
                let new_prod = Product::new(cap.outer.clone(), times.len());
                input
                    .session(cap.delayed(&new_prod))
                    .give((10000, "<eos>".parse().unwrap()));
            }

            println!(
                "Time elapsed for computation: {:?}",
                start_computation.elapsed()
            );
        })
        .unwrap();
        println!("Time execute block: {:?}", time_execute.elapsed());

        let start_post = Instant::now();
        // Vector holding a tuple (timepoint, vector with data for each timestamp)
        let actual_res: Vec<_> = recv
            .extract()
            .iter()
            .cloned()
            .map(|(time, tuples)| (time.inner, tuples))
            .collect();

        let mut btree_res = BTreeMap::new();
        actual_res.iter().for_each(|(tp, data)| {
            let mut tmp_vec = Vec::new();
            let ts = data[0].0;
            data.iter().for_each(|(_, rec)| match rec {
                Data(_, rec) => tmp_vec.push(rec.clone()),
                MetaData(_, _) => {}
            });

            btree_res.insert((tp.clone(), ts), tmp_vec);
        });

        let verdict = verify_results(btree_res, expected.clone());
        assert!(verdict);
        println!("-------------------- finsihed -------------------");
        println!(
            "Time elapsed for post-processing and verification: {:?}",
            start_post.elapsed()
        );
    }

    fn verify_results(
        actual: BTreeMap<(usize, usize), Vec<Vec<Arg>>>,
        expected: BTreeMap<(usize, usize), Vec<Vec<Arg>>>,
    ) -> bool {
        if actual.len() != expected.len() {
            println!("Unequal length");
            return false;
        }

        for (key, values) in actual {
            if let Some(exp_values) = expected.get(&key) {
                if values.len() != exp_values.len() {
                    println!(
                        "Unequal number of records at Keys: ({}, {})",
                        key.0.clone(),
                        key.1.clone()
                    );
                    return false;
                }

                //values.sort();
                //exp_values.sort();

                for i in 0..values.len() {
                    let act_val = values[i].clone();
                    let exp_val = exp_values[i].clone();

                    if act_val != exp_val {
                        println!(
                            "Value miss match at Keys: ({}, {}) and index {}",
                            key.0.clone(),
                            key.1.clone(),
                            i
                        );
                        return false;
                    }
                }
            } else {
                println!("Miss matching Keys: ({}, {})", key.0.clone(), key.1.clone());
                return false;
            }
        }
        println!("Results Verified succesfully");
        return true;
    }
}
