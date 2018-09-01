use std;
use std::collections::HashMap;
use timely::Allocate;
use timely::dataflow::Stream;
use timely::dataflow::scopes::ScopeParent;
use timely::dataflow::operators::ToStream;
use timely::dataflow::operators::Operator;
use timely::progress::timestamp::RootTimestamp;
use timely::dataflow::operators::{Inspect, LoopVariable};
use timely::dataflow::operators::generic::source;
use timely::dataflow::channels::pact::Exchange;
use timely::dataflow::operators::feedback::ConnectLoop;
use timely::dataflow::scopes::Child;
use timely::dataflow::scopes::Root;
use timely::dataflow::operators::Delay;

use timeunits::{TS, TP};
use timeunits::TP::{CURR, PREV};
use constants::calculate_hash;
use parser::parser::parse_formula;
use parser::formula_syntax_tree::*;
use parser::formula_syntax_tree::Arg::*;
use parser::formula_syntax_tree::Formula::*;
use dependency_graph_generator::dependency_graph::DependencyGraph;
use dependency_graph_generator::dependency_graph_generator::build_dependency_graph;
use evaluation_plan_generator::evaluation_plan_generator::*;
use evaluation_plan_generator::evaluation_plan_generator::Expr::*;

use dataflow_constructor::operators::{Operators, temporal_join};

pub type Record = Vec<Arg>;
type MonitorStream<'a, A> = Stream<Child<'a, Root<A>, usize>, Record>;
type DataStream<'a, A> = Stream<Child<'a, Root<A>, usize>, String>;
type TimeStream<'a, A> = Stream<Child<'a, Root<A>, usize>, usize>;

struct DataflowConstructor<'a, A: Allocate> {
    data_stream: Stream<Child<'a, Root<A>, usize>, String>,
    stream_map: HashMap<Expr, (Vec<String>, MonitorStream<'a, A>)>,
    time_stream: Stream<Child<'a, Root<A>, usize>, usize>,
}

pub fn create_dataflow<'a, A: Allocate>(graph: DependencyGraph,
                                        data_stream: DataStream<'a, A>,
                                        time_stream: TimeStream<'a, A>)
    -> (Vec<String>, MonitorStream<'a, A>) {
    
    eprintln!("Initializing dataflow...");

    let mut dataflow_constructor = DataflowConstructor {
        data_stream,
        stream_map: HashMap::new(), 
        time_stream
    };

    let mut todo = graph.get_base_formulas();
    todo.sort();
    let mut new_todo = Vec::new();
    let mut visitor = 0;
    
    eprintln!("Starting to build {} base dataflow operators...", todo.len());
    while todo.len() != 0 {
        todo.retain(|f| {
            let dependencies = graph.get_formula_dependencies(&f);

            if !dataflow_constructor.all_child_streams_exist(&f, &dependencies) {return true;}
            
            dataflow_constructor.create_stream(&mut visitor, &f);

            let mut dependants = graph.get_formula_dependants(&f);
            dependants.into_iter().for_each(|dependant| {
                if !dataflow_constructor.stream_exists(&dependant) &&
                    !new_todo.contains(&dependant) {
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
        return dataflow_constructor.get_stream(&policy);
    }

    panic!("Error - output stream missing");
}

impl<'a, A: Allocate> DataflowConstructor<'a, A> {
    fn create_base_stream(&mut self, visitor: &mut usize, f: &Formula) -> (Vec<String>, MonitorStream<'a, A>) {
        *visitor = visitor.clone()+1;
        let (f_name, (var_indices, f_vars), (val_indices, f_vals)) 
            = split_fact(f);

        let var_indices_copy = var_indices.clone();
        let val_indices_copy = val_indices.clone();

        let exchange = Exchange::new(move |event: &String| {
            calculate_hash(&event)
        });

        let output = self.data_stream.unary(exchange, "Base Stream", move |_cap, _info| {
            
            move |input, output| {
                while let Some((time, data)) = input.next() {
                    if data.len() == 0 {
                        return;
                    }
                    
                    let name_copy = f_name.clone();
                    let var_indices_copy = var_indices.clone();
                    let val_indices_copy = val_indices.clone();
                    let vals_copy = f_vals.clone();
                    data.iter().for_each(|d| {
                        let f = parse_formula(&d);
                        let (name, vars, vals) = 
                            split_vars_from_vals(&f, &var_indices_copy, &val_indices_copy);
                        if name == name_copy && vals == vals_copy {
                            output.session(&time).give(vars.clone());
                        }
                    })
                }
            }
        });

        let plan = generate_evaluation_plan(f);
        self.stream_map.insert(plan, (f_vars.clone(), output.clone()));

        (f_vars, output)
    }

    fn create_stream(&mut self, visitor: &mut usize, f: &Formula) {
        if self.stream_exists(f) { return; }

        match f.clone() {
            Fact(_, _) | True => {
                self.create_base_stream(visitor, f);
            },
            Formula::Temporal(_, _) => {
                self.create_temporal_stream(visitor, f);
            },
            _ => {
                let plan = generate_evaluation_plan(f); 
                self.create_stream_from_evaluation_plan(visitor, plan);
            }
        };
    }

    fn create_temporal_stream(&mut self,
                              visitor: &mut usize,
                              f: &Formula)-> (Vec<String>, MonitorStream<'a, A>) {
       
        let plan = generate_evaluation_plan(f);
        if self.stream_map.contains_key(&plan) {
            return self.stream_map.get(&plan).unwrap().clone();
        }

        if let Expr::Temporal(plans) = plan.clone() {
            let mut attr_names = Vec::new();
            let mut circular_dependencies: Vec<(TS, Expr)> = Vec::new();
            let mut streams = Vec::new();

            // Create loop
            let mut scope = self.data_stream.scope();
            let (handle, stream) = scope.loop_variable(std::usize::MAX, 1);
            
            for (ts, expr) in plans.into_iter() {
                if let FULL = plan {
                    continue;
                }

                let (attr, circular_substream) =
                    self.create_stream_with_circular_dependency(visitor, &f, &stream, expr);
                streams.push((ts, circular_substream));
                if attr.len() > 0 {
                    attr_names = attr.clone();
                }
            };

            if streams.len() == 0 {
                panic!("number of streams is 0");
            }
 
            let output = temporal_join(streams, visitor, self.time_stream.clone());
            output.connect_loop(handle);

            self.stream_map.insert(plan, (attr_names.clone(), output.clone()));
            return (attr_names, output);
        }

        panic!("Can't create temporal stream from non-temporal plan: {:?}", plan)
    }
    
    fn create_stream_with_circular_dependency(&mut self, visitor: &mut usize,
            f: &Formula, 
            s: &MonitorStream<'a, A>,
            plan: Expr) 
        -> (Vec<String>, MonitorStream<'a, A>) {
        if self.stream_map.contains_key(&plan) {
            return self.stream_map.get(&plan).unwrap().clone();
        }

        let out = match plan.clone() {
            EMPTY => {
                let empty_stream = source(&self.data_stream.scope(),
                                          "Empty stream",
                                          |_| {|_| {}});
                (Vec::new(), empty_stream)
            },
            Assign(tp, subf) => {
                if *subf == *f {
                    (Vec::new(), s.clone())
                } else {
                    let (attrs, stream) = self.get_stream(&*subf);
                    if let TP::PREV = tp {
                        *visitor = visitor.clone() + 1;
                        (attrs, stream.delay(|d, tp| {
                            RootTimestamp::new(tp.inner.clone() + 1)
                        }))
                    } else {
                        (attrs, stream)
                    }
                }
            },
            Join(e1, e2) => {
                let (attrs1, lhs) = self.create_stream_with_circular_dependency(visitor, f, s, *e1);
                let (attrs2, rhs) = self.create_stream_with_circular_dependency(visitor, f, s, *e2);
                
                if attrs1.len() == 0 {
                    lhs.join(visitor, &rhs, &attrs2, &attrs2)
                } else if attrs2.len() == 0 {
                    lhs.join(visitor, &rhs, &attrs1, &attrs1)
                } else {
                    lhs.join(visitor, &rhs, &attrs1, &attrs2)
                }
            },
            UnionJoin(e1, e2) => {
                let (attrs1, lhs) = self.create_stream_with_circular_dependency(visitor, f, s, *e1);
                let (attrs2, rhs) = self.create_stream_with_circular_dependency(visitor, f, s, *e2);

                if attrs1.len() == 0 {
                    lhs.union(visitor, &rhs, &attrs2, &attrs2)
                } else if attrs2.len() == 0 {
                    lhs.union(visitor, &rhs, &attrs1, &attrs1)
                } else {
                    lhs.union(visitor, &rhs, &attrs1, &attrs2)
                }

            },
            Antijoin(e1, e2) => {
                let (attrs1, lhs) = self.create_stream_with_circular_dependency(visitor, f, s, *e1);
                let (attrs2, rhs) = self.create_stream_with_circular_dependency(visitor, f, s, *e2);
                
                if attrs1.len() == 0 {
                    lhs.anti_join(visitor, &rhs, &attrs2, &attrs2)
                } else if attrs2.len() == 0 {
                    lhs.anti_join(visitor, &rhs, &attrs1, &attrs1)
                } else {
                    lhs.anti_join(visitor, &rhs, &attrs1, &attrs2)
                }
            },
            Filter(var, val, expr) => {
                let (attrs, stream) = self.create_stream_with_circular_dependency(visitor, f, s, *expr);
                stream.filter(visitor, attrs, var, val)
            },
            NegFilter(var, val, expr) => {
                let (attrs, stream) = self.create_stream_with_circular_dependency(visitor, f, s, *expr);
                stream.neg_filter(visitor, attrs, var, val)
            },
            Project(var, expr) => {
                let (attrs, stream) = self.create_stream_with_circular_dependency(visitor, f, s, *expr);

                stream.projection(visitor, &attrs, &vec![var])
            },
            Error(m) => {
                eprintln!("{:?}", m);
                panic!();

            },
            _ => panic!("Evaluation operator not recognised: {:?}", plan)
        };

        self.stream_map.insert(plan, out.clone());
        out
    }

    fn create_stream_from_evaluation_plan(&mut self, visitor: &mut usize, plan: Expr) 
        -> (Vec<String>, MonitorStream<'a, A>) {
        if self.stream_map.contains_key(&plan) {
            return self.stream_map.get(&plan).unwrap().clone();
        }
        let out = match plan.clone() {
            EMPTY => {
                let empty_stream = source(&self.data_stream.scope(),
                                          "Empty stream",
                                          |_| {|_| {}});
                (Vec::new(), empty_stream)
            },
            Assign(tp, f) => {
                let (attrs, stream) = self.get_stream(&*f);
                if let TP::PREV = tp {
                    *visitor = visitor.clone() + 1;
                    (attrs, stream.delay(|d, tp| {
                        RootTimestamp::new(tp.inner.clone() + 1)
                    }))
                } else {
                    (attrs, stream)
                }
            },
            Join(e1, e2) => {
                let (attrs1, lhs) = self.create_stream_from_evaluation_plan(visitor, *e1);
                let (attrs2, rhs) = self.create_stream_from_evaluation_plan(visitor, *e2);
                
                lhs.join(visitor, &rhs, &attrs1, &attrs2)
            },
            UnionJoin(e1, e2) => {
                let (attrs1, lhs) = self.create_stream_from_evaluation_plan(visitor, *e1);
                let (attrs2, rhs) = self.create_stream_from_evaluation_plan(visitor, *e2);
                
                lhs.union(visitor, &rhs, &attrs1, &attrs2)
            },
            Antijoin(e1, e2) => {
                let (attrs1, lhs) = self.create_stream_from_evaluation_plan(visitor, *e1);
                let (attrs2, rhs) = self.create_stream_from_evaluation_plan(visitor, *e2);
                
                lhs.anti_join(visitor, &rhs, &attrs1, &attrs2)
            },
            Project(var, expr) => {
                let (attrs, stream) = self.create_stream_from_evaluation_plan(visitor, *expr);

                stream.projection(visitor, &attrs, &vec![var])
            },
            Filter(var, val, expr) => {
                let (attrs, stream) = self.create_stream_from_evaluation_plan(visitor, *expr);

                stream.filter(visitor, attrs, var, val)
            },
            NegFilter(var, val, expr) => {
                let (attrs, stream) = self.create_stream_from_evaluation_plan(visitor, *expr);

                stream.neg_filter(visitor, attrs, var, val)
            },
            Error(m) => {
                eprintln!("{:?}", m);
                panic!();

            },
            _ => panic!("Evaluation operator not recognised: {:?}", plan)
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
        if !self.stream_exists(f) {panic!("Attempting to use an uninitialised stream for {}", f.to_string())}
        let plan = generate_evaluation_plan(f);
        self.stream_map.get(&plan).unwrap().clone()
    }
}

fn contains_circular_dependency(f: &Formula, plan: &Expr) -> bool {
    match plan {
        Assign(_, subf) => {
            *subf.clone() == f.clone()
        },
        Project(_, expr) | Filter(_, _, expr) | NegFilter(_, _, expr) => {
            contains_circular_dependency(f, expr)
        },
        UnionJoin(lhs, rhs) | Join(lhs, rhs) | Antijoin(lhs, rhs) => {
            contains_circular_dependency(f, &*lhs) ||
                contains_circular_dependency(f, &*rhs)
        },
        Expr::Temporal(plans) => {
            for (ts, p) in plans.clone().into_iter() {
                if contains_circular_dependency(f, &p) {
                    return true;
                }
            }
            false
        },
        EMPTY | FULL | Error(_) => {
            false
        }
    }
}

fn split_fact(f: &Formula) -> (String, 
                               (Vec<usize>, Vec<String>), 
                               (Vec<usize>, Record)) {
    let mut name = String::new();
    let mut vars_indices = vec![];
    let mut vars = vec![];
    let mut vals_indices = vec![];
    let mut vals = vec![];

    match f.clone() {
        Fact(n, args) => {
            name = n;
            args.into_iter().enumerate().for_each(|(index, arg)| {
                match arg.clone() {
                    Int(_) | Str(_)=> {
                        vals_indices.push(index);
                        vals.push(arg)
                    },
                    Var(v) => {
                        vars_indices.push(index);
                        vars.push(v)
                    }
                }
            });
        },
        _ => ()
    }

    (name, (vars_indices, vars), (vals_indices, vals))
}

fn split_vars_from_vals(f: &Formula, 
                        var_indices: &Vec<usize>, 
                        val_indices: &Vec<usize>) -> (String, 
                                                     Record, 
                                                     Record){
    let mut name = String::new();
    let mut vars = vec![];
    let mut vals = vec![];
    
    match f.clone() {
        Fact(n, args) => {
            name = n;
            args.into_iter()
                .enumerate()
                .for_each(|(i, arg)| {
                    if var_indices.contains(&i) {
                        vars.push(arg);
                    } else if val_indices.contains(&i) {
                        vals.push(arg);
                    }
                })
        },
        _ => ()
    }

    (name, vars, vals)
}

#[cfg(test)]
mod tests {
    use super::*;
    use timely::dataflow::operators::Probe;
    use timely::dataflow::operators::Input;
    use timely::dataflow::operators::Capture;
    use timely::dataflow::operators::capture::extract::Extract;
    use timely;
    use parser::formula_syntax_tree::Arg;

    const NUM_WORKERS: usize = 4;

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

        let (n, (var_indices, vars), (val_indices, vals)) 
            = split_fact(&f);

        assert_eq!(name, n);
        assert_eq!(expected_vars, vars);
        assert_eq!(expected_vals, vals);
        assert_eq!(expected_var_indices, var_indices);
        assert_eq!(expected_val_indices, val_indices);
    }

    fn test_dataflow(policy: String,
                     datas: Vec<Vec<&str>>,
                     times: Vec<(usize, usize)>,
                     mut expected: Vec<(usize, Vec<Record>)>) {
        let (send, recv) = ::std::sync::mpsc::channel();
        let send = ::std::sync::Arc::new(::std::sync::Mutex::new(send));

        let input_data: Vec<Vec<String>> = datas.clone().into_iter().map(|data| {
            data.into_iter().map(|d| d.to_string()).collect()
        }).collect();
        
        let graph = build_dependency_graph(&parse_formula(&policy));
        timely::execute(timely::Configuration::Process(NUM_WORKERS), move |worker| {
            let send = send.lock().unwrap().clone();

            let (mut input, mut time_input, probe) =
                worker.dataflow::<usize,_,_>(|scope| {

               let (input, stream) = scope.new_input::<String>();
               let (time_input, time_stream) = scope.new_input::<usize>();
           
               let (attrs, output) = create_dataflow(graph.clone(),
                                            stream,
                                            time_stream);

               let probe = output.probe();
               output.capture_into(send);

               (input, time_input, probe)
            });
            
            let next_epoch = times[0].0;
            input.advance_to(next_epoch);
            time_input.advance_to(next_epoch);

                worker.step_while(|| probe.less_than(input.time()));
            // Send data and step the workers
            for round in 0usize..times.len()-1 {
                let next_epoch = times[round+1].0;
                time_input.send(times[round].1);

                if worker.index() == 0 {
                    let data = input_data.get(round).unwrap_or(&Vec::new()).clone();
                    
                    for d in data {
                        input.send(d);
                    }
    
                }
                
                input.advance_to(next_epoch);
                time_input.advance_to(next_epoch);
                
                worker.step_while(|| probe.less_than(input.time()));
            }
            input.close();
            time_input.close();
            worker.step();
            worker.step();
        }).unwrap();

        let mut actual_res: Vec<_> = recv.extract().iter().cloned()
            .map(|(time, tuples)| (time.inner, tuples))
            .collect();

        sort_operator_result(&mut actual_res);
        sort_operator_result(&mut expected);

        // Printing results:
        println!("\nExpected:");
        print_operator_result(&expected);
        println!("\nActual:");
        print_operator_result(&actual_res);
      
        assert_eq!(expected, actual_res);
    }

    fn print_operator_result(res: &Vec<(usize, Vec<Record>)>) {
        res.iter().for_each(|(time, tuples)| {
            println!("Tp {}: ", time.to_string());
            for tuple in tuples {
                print!("    ");
                tuple.into_iter().for_each(|d| {
                    print!("  {}  ", d.to_string());
                });
                println!();
            }
        });
    }
    
    fn sort_operator_result(res: &mut Vec<(usize, Vec<Record>)>) {
        
        res.sort();
        res.iter().for_each(|(ref mut tp, ref mut tuples)|{
            tuples.sort();
            for mut t in tuples {
                t.sort();
            }
        });
    }

    #[test]
    fn fact() {
        let data = vec![vec!["p(4)"],
                        vec!["p(5)"],
                        vec!["p(6)"]];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3)];

        let policy = "p(x)".to_string();

        let expected = vec![(0, vec![vec![Arg::Int(4)]]),
                            (1, vec![vec![Arg::Int(5)]]),
                            (2, vec![vec![Arg::Int(6)]])];
     
        test_dataflow(policy, data, times, expected);
    }

    #[test]
    fn fact_multiple_args() {
        let data = vec![vec!["p(3, 4)"],
                        vec!["p(5, 6)"],
                        vec!["p(7, 8)"]];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3)];

        let policy = "p(x, y)".to_string();

        let expected = vec![(0, vec![vec![Arg::Int(3), Arg::Int(4)]]),
                            (1, vec![vec![Arg::Int(5), Arg::Int(6)]]),
                            (2, vec![vec![Arg::Int(7), Arg::Int(8)]])];
     
        test_dataflow(policy, data, times, expected);
    }
    
    #[test]
    fn fact_different_types_or_arguments() {
        let data = vec![vec!["p(3, 'foo')"],
                        vec!["p(5, 'bar')"],
                        vec!["p(7, 'blah')"]];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3)];

        let policy = "p(x, y)".to_string();

        let expected = vec![(0, vec![vec![Arg::Int(3), Arg::Str("foo".to_string())]]),
                            (1, vec![vec![Arg::Int(5), Arg::Str("bar".to_string())]]),
                            (2, vec![vec![Arg::Int(7), Arg::Str("blah".to_string())]])];
     
        test_dataflow(policy, data, times, expected);
    }
    
    #[test]
    fn conj_simple() {
        let data = vec![vec!["p(3)", "q(3)"],
                        vec!["p(5)", "q(5)"],
                        vec!["p(7)", "q(8)"]];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3)];

        let policy = "p(x)&&q(x)".to_string();

        let expected = vec![(0, vec![vec![Arg::Int(3)]]),
                            (1, vec![vec![Arg::Int(5)]])];
     
        test_dataflow(policy, data, times, expected);
    }

    #[test]
    fn conj_with_join() {
        let data = vec![vec!["p(3, 4)", "q(3, 5)"],
                        vec!["p(5, 6)", "q(5, 7)"],
                        vec!["p(7, 8)", "q(8, 8)"]];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3)];

        let policy = "p(x, y)&&q(x, z)".to_string();

        let expected = vec![(0, vec![vec![Arg::Int(3), Arg::Int(4), Arg::Int(5)]]),
                            (1, vec![vec![Arg::Int(5), Arg::Int(6), Arg::Int(7)]])];
     
        test_dataflow(policy, data, times, expected);
    }
    
    #[test]
    fn conj_neg_antijoin() {
        let data = vec![vec!["p(3)", "q(3)"],
                        vec!["p(5)", "q(5)"],
                        vec!["p(7)", "q(8)"]];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3)];

        let policy = "p(x)&&~q(x)".to_string();

        let expected = vec![(2, vec![vec![Arg::Int(7)]])];
     
        test_dataflow(policy, data, times, expected);
    }
    
    #[test]
    fn exists_conj_with_join() {
        let data = vec![vec!["p(3, 4)", "q(3, 5)"],
                        vec!["p(5, 6)", "q(5, 7)"],
                        vec!["p(7, 8)", "q(8, 8)"]];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3)];

        let policy = "Ex.(p(x, y)&&q(x, z))".to_string();

        let expected = vec![(0, vec![vec![Arg::Int(4), Arg::Int(5)]]),
                            (1, vec![vec![Arg::Int(6), Arg::Int(7)]])];
     
        test_dataflow(policy, data, times, expected);
    }
    
    #[test]
    fn temporal_eval() {
        let data = vec![vec!["p(3)", "q(4)"],
                        vec!["p(5)", "q(6)"],
                        vec!["p(7)", "q(8)"]];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3)];

        let policy = "<p(x)?|".to_string();

        let expected = vec![(0, vec![vec![Arg::Int(3)]]),
                            (1, vec![vec![Arg::Int(5)]]),
                            (2, vec![vec![Arg::Int(7)]])];
     
        test_dataflow(policy, data, times, expected);
    }
    
    #[test]
    fn temporal_eval_past() {
        let data = vec![vec!["p(3)", "q(4)"],
                        vec!["p(5)", "q(6)"],
                        vec!["p(7)", "q(8)"],
                       ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3)];

        let policy = "<p(x)?.@|".to_string();

        let expected = vec![(1, vec![vec![Arg::Int(3)]]),
                            (2, vec![vec![Arg::Int(5)]]),];
     
        test_dataflow(policy, data, times, expected);
    }
    
    #[test]
    fn temporal_union() {
        let data = [["p(3)", "q(4)"],
                    ["p(5)", "q(6)"],
                    ["p(7)", "q(8)"],
                       ];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3)];

        let policy = "<p(x)?+q(x)?|".to_string();

        let expected = [(0, [[3], [4]]),
                        (1, [[5], [6]]),
                        (2, [[7], [8]]),];
    
        let data_transformed: Vec<Vec<&str>> =
            data.into_iter().map(|events| {
                events.into_iter().map(|event| event.clone()).collect()
            }).collect();
        
        let expected_transoformed: Vec<(usize, Vec<Record>)> =
            expected.into_iter().map(|(tp, tp_data)| {
                let tuples = tp_data.into_iter().map(|tuple| {
                    tuple.into_iter().map(|arg| Arg::Int(arg.clone())).collect()
                }).collect();
                (tp.clone() as usize, tuples)
            }).collect();
        test_dataflow(policy, data_transformed, times, expected_transoformed);
    }
    
    #[test]
    fn temporal_concat() {
        let data = [["p(3)", "q(5)"],
                    ["p(5)", "q(5)"],
                    ["p(7)", "q(7)"]];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3)];

        let policy = "<p(x)?.q(x)?|".to_string();

        let expected = [(1, [[5]]),
                        (2, [[7]]),];
    
        let data_transformed: Vec<Vec<&str>> =
            data.into_iter().map(|events| {
                events.into_iter().map(|event| event.clone()).collect()
            }).collect();
        
        let expected_transoformed: Vec<(usize, Vec<Record>)> =
            expected.into_iter().map(|(tp, tp_data)| {
                let tuples = tp_data.into_iter().map(|tuple| {
                    tuple.into_iter().map(|arg| Arg::Int(arg.clone())).collect()
                }).collect();
                (tp.clone() as usize, tuples)
            }).collect();
        test_dataflow(policy, data_transformed, times, expected_transoformed);
    }
    
    #[test]
    fn temporal_union_past_interval() {
        let data = [["p(3)", "q(4)"],
                    ["p(5)", "q(6)"],
                    ["p(7)", "q(8)"]];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3)];

        let policy = "<(p(x)?+q(x)?).@|[0, 2]".to_string();

        let expected = [(1, [[3], [4]]),
                        (2, [[5], [6]]),];
    
        let data_transformed: Vec<Vec<&str>> =
            data.into_iter().map(|events| {
                events.into_iter().map(|event| event.clone()).collect()
            }).collect();
        
        let expected_transoformed: Vec<(usize, Vec<Record>)> =
            expected.into_iter().map(|(tp, tp_data)| {
                let tuples = tp_data.into_iter().map(|tuple| {
                    tuple.into_iter().map(|arg| Arg::Int(arg.clone())).collect()
                }).collect();
                (tp.clone() as usize, tuples)
            }).collect();
        test_dataflow(policy, data_transformed, times, expected_transoformed);
    }

    #[test]
    fn temporal_union_past_infinity() {
        let data = [["p(3)", "q(4)"],
                    ["p(5)", "q(6)"],
                    ["p(7)", "q(8)"]];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3)];

        let policy = "<(p(x)?+q(x)?).@|".to_string();

        let expected = [(1, [[3], [4]]),
                        (2, [[5], [6]]),];
    
        let data_transformed: Vec<Vec<&str>> =
            data.into_iter().map(|events| {
                events.into_iter().map(|event| event.clone()).collect()
            }).collect();
        
        let expected_transoformed: Vec<(usize, Vec<Record>)> =
            expected.into_iter().map(|(tp, tp_data)| {
                let tuples = tp_data.into_iter().map(|tuple| {
                    tuple.into_iter().map(|arg| Arg::Int(arg.clone())).collect()
                }).collect();
                (tp.clone() as usize, tuples)
            }).collect();
        test_dataflow(policy, data_transformed, times, expected_transoformed);
    }
    
    #[test]
    fn temporal_concat_past_infinity() {
        let data = [["p(3)", "q(3)"],
                    ["p(5)", "q(6)"],
                    ["p(7)", "q(8)"]];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3)];

        let policy = "<(p(x)?.q(x)?).@|".to_string();

        let expected = [(1, [[3]])];
    
        let data_transformed: Vec<Vec<&str>> =
            data.into_iter().map(|events| {
                events.into_iter().map(|event| event.clone()).collect()
            }).collect();
        
        let expected_transoformed: Vec<(usize, Vec<Record>)> =
            expected.into_iter().map(|(tp, tp_data)| {
                let tuples = tp_data.into_iter().map(|tuple| {
                    tuple.into_iter().map(|arg| Arg::Int(arg.clone())).collect()
                }).collect();
                (tp.clone() as usize, tuples)
            }).collect();
        test_dataflow(policy, data_transformed, times, expected_transoformed);
    }
    
    #[test]
    fn temporal_two_steps_past_infinity() {
        let data = [["p(3)", "q(3)"],
                    ["p(5)", "q(6)"],
                    ["p(7)", "q(8)"]];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3)];

        let policy = "<p(x)?.@.@|".to_string();

        let expected = [(2, [[3]])];

    
        let data_transformed: Vec<Vec<&str>> =
            data.into_iter().map(|events| {
                events.into_iter().map(|event| event.clone()).collect()
            }).collect();
        
        let expected_transoformed: Vec<(usize, Vec<Record>)> =
            expected.into_iter().map(|(tp, tp_data)| {
                let tuples = tp_data.into_iter().map(|tuple| {
                    tuple.into_iter().map(|arg| Arg::Int(arg.clone())).collect()
                }).collect();
                (tp.clone() as usize, tuples)
            }).collect();
        test_dataflow(policy, data_transformed, times, expected_transoformed);
    }
    
    #[test]
    fn temporal_two_steps_past_interval() {
        let data = [["p(3)", "q(3)"],
                    ["p(5)", "q(6)"],
                    ["p(7)", "q(8)"]];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3)];

        let policy = "<p(x)?.@.@|[0,2]".to_string();

        let expected = [(2, [[3]])];
    
        let data_transformed: Vec<Vec<&str>> =
            data.into_iter().map(|events| {
                events.into_iter().map(|event| event.clone()).collect()
            }).collect();
        
        let expected_transoformed: Vec<(usize, Vec<Record>)> =
            expected.into_iter().map(|(tp, tp_data)| {
                let tuples = tp_data.into_iter().map(|tuple| {
                    tuple.into_iter().map(|arg| Arg::Int(arg.clone())).collect()
                }).collect();
                (tp.clone() as usize, tuples)
            }).collect();
        test_dataflow(policy, data_transformed, times, expected_transoformed);
    }
    
    #[test]
    fn temporal_three_steps_past_interval() {
        let data = [["p(3)", "q(3)"],
                    ["p(5)", "q(6)"],
                    ["p(7)", "q(8)"],
                    ["p(9)", "q(10)"]];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3), (4, 4)];

        let policy = "<p(x)?.@.@.@|[0,4]".to_string();

        let expected = [(3, [[3]])];
    
        let data_transformed: Vec<Vec<&str>> =
            data.into_iter().map(|events| {
                events.into_iter().map(|event| event.clone()).collect()
            }).collect();
        
        let expected_transoformed: Vec<(usize, Vec<Record>)> =
            expected.into_iter().map(|(tp, tp_data)| {
                let tuples = tp_data.into_iter().map(|tuple| {
                    tuple.into_iter().map(|arg| Arg::Int(arg.clone())).collect()
                }).collect();
                (tp.clone() as usize, tuples)
            }).collect();
        test_dataflow(policy, data_transformed, times, expected_transoformed);
    }
    
    #[test]
    fn several_timepoints_with_the_same_timestamps() {
        let data = [["p(3)", "q(3)"],
                    ["p(5)", "q(6)"],
                    ["p(7)", "q(8)"]];

        let times = vec![(0, 0), (1, 0), (2, 0), (3, 0)];

        let policy = "<p(x)?.@.@|[0,0]".to_string();

        let expected = [(2, [[3]])];
    
        let data_transformed: Vec<Vec<&str>> =
            data.into_iter().map(|events| {
                events.into_iter().map(|event| event.clone()).collect()
            }).collect();
        
        let expected_transoformed: Vec<(usize, Vec<Record>)> =
            expected.into_iter().map(|(tp, tp_data)| {
                let tuples = tp_data.into_iter().map(|tuple| {
                    tuple.into_iter().map(|arg| Arg::Int(arg.clone())).collect()
                }).collect();
                (tp.clone() as usize, tuples)
            }).collect();
        test_dataflow(policy, data_transformed, times, expected_transoformed);
    }

    #[test]
    fn two_timepoints_non_overlapping_intervals() {
        let data = [["p(3)", "q(3)"],
                    ["p(5)", "q(6)"]];

        let times = vec![(0, 0), (1, 2), (2, 3)];

        let policy = "<p(x)?.@|[0,1]".to_string();

        let expected = Vec::new();
    
        let data_transformed: Vec<Vec<&str>> =
            data.into_iter().map(|events| {
                events.into_iter().map(|event| event.clone()).collect()
            }).collect();
        
        test_dataflow(policy, data_transformed, times, expected);
    }
    
    #[test]
    fn past_and_present_infinity() {
        let data = [["p(3)", "q(3)"],
                    ["p(5)", "q(6)"],
                    ["p(7)", "q(8)"]];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3)];

        let policy = "<p(x)?.@.p(y)?|".to_string();

        let expected = [(1, [[3, 5]]),
                        (2, [[5, 7]])];
    
        let data_transformed: Vec<Vec<&str>> =
            data.into_iter().map(|events| {
                events.into_iter().map(|event| event.clone()).collect()
            }).collect();
        
        let expected_transoformed: Vec<(usize, Vec<Record>)> =
            expected.into_iter().map(|(tp, tp_data)| {
                let tuples = tp_data.into_iter().map(|tuple| {
                    tuple.into_iter().map(|arg| Arg::Int(arg.clone())).collect()
                }).collect();
                (tp.clone() as usize, tuples)
            }).collect();
        test_dataflow(policy, data_transformed, times, expected_transoformed);
    }
    
    #[test]
    fn present_fact_past_something_infinity() {
        let data = [["p(3)", "q(3)"],
                    ["p(5)", "q(6)"],
                    ["p(7)", "q(8)"]];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3)];

        let policy = "<@.p(y)?|".to_string();

        let expected = [(1, [[5]]),
                        (2, [[7]])];
    
        let data_transformed: Vec<Vec<&str>> =
            data.into_iter().map(|events| {
                events.into_iter().map(|event| event.clone()).collect()
            }).collect();
        
        let expected_transoformed: Vec<(usize, Vec<Record>)> =
            expected.into_iter().map(|(tp, tp_data)| {
                let tuples = tp_data.into_iter().map(|tuple| {
                    tuple.into_iter().map(|arg| Arg::Int(arg.clone())).collect()
                }).collect();
                (tp.clone() as usize, tuples)
            }).collect();
        test_dataflow(policy, data_transformed, times, expected_transoformed);
    }
    
    #[test]
    fn many_facts_equality() {
        let data = [["p(3)", "q(3)", "r(3)"],
                    ["p(3)", "q(3)", "r(3)"],
                    ["p(7)", "q(8)", "q(2)"]];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3)];

        let policy = "<p(x)?.q(x)?.r(x)?.@.p(x)?|".to_string();

        let expected = [(1, [[3]])];
    
        let data_transformed: Vec<Vec<&str>> =
            data.into_iter().map(|events| {
                events.into_iter().map(|event| event.clone()).collect()
            }).collect();
        
        let expected_transoformed: Vec<(usize, Vec<Record>)> =
            expected.into_iter().map(|(tp, tp_data)| {
                let tuples = tp_data.into_iter().map(|tuple| {
                    tuple.into_iter().map(|arg| Arg::Int(arg.clone())).collect()
                }).collect();
                (tp.clone() as usize, tuples)
            }).collect();
        test_dataflow(policy, data_transformed, times, expected_transoformed);
    }
    
    #[test]
    fn multi_interval() {
        let data = [["p(3)", "q(3)"],
                    ["p(5)", "q(6)"],
                    ["p(7)", "q(8)"]];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3)];

        let policy = "<p(x)?.@*|[0,2]".to_string();

        let expected = vec![(0, vec![vec![3]]),
                            (1, vec![vec![3], vec![5]]),
                            (2, vec![vec![3], vec![5], vec![7]])];
    
        let data_transformed: Vec<Vec<&str>> =
            data.into_iter().map(|events| {
                events.into_iter().map(|event| event.clone()).collect()
            }).collect();
        
        let expected_transoformed: Vec<(usize, Vec<Record>)> =
            expected.into_iter().map(|(tp, tp_data)| {
                let tuples = tp_data.into_iter().map(|tuple| {
                    tuple.into_iter().map(|arg| Arg::Int(arg.clone())).collect()
                }).collect();
                (tp.clone() as usize, tuples)
            }).collect();
        test_dataflow(policy, data_transformed, times, expected_transoformed);
    }
    
    #[test]
    fn multi_interval_long() {
        let data = [["p(1)"],
                    ["p(2)"],
                    ["p(3)"],
                    ["p(4)"],
                    ["p(5)"],
                    ["p(6)"],
                    ["p(7)"],
                    ["p(8)"],
                    ["p(9)"],
                    ["p(10)"],
                    ["p(11)"],
                    ["p(12)"]];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3), (4, 4), (5, 5), (6, 6),
                         (7, 7), (8, 8), (9, 9), (10, 10), (11, 11), (12, 12)];

        let policy = "<p(x)?.@*|[0, 15]".to_string();

        let expected = vec![(0, vec![vec![1]]),
                            (1, vec![vec![1], vec![2]]),
                            (2, vec![vec![1], vec![2], vec![3]]),
                            (3, vec![vec![1], vec![2], vec![3], vec![4]]),
                            (4, vec![vec![1], vec![2], vec![3], vec![4], vec![5]]),
                            (5, vec![vec![1], vec![2], vec![3], vec![4], vec![5],
                                     vec![6]]),
                            (6, vec![vec![1], vec![2], vec![3], vec![4], vec![5],
                                     vec![6], vec![7]]),
                            (7, vec![vec![1], vec![2], vec![3], vec![4], vec![5],
                                     vec![6], vec![7], vec![8]]),
                            (8, vec![vec![1], vec![2], vec![3], vec![4], vec![5],
                                     vec![6], vec![7], vec![8], vec![9]]),
                            (9, vec![vec![1], vec![2], vec![3], vec![4], vec![5],
                                     vec![6], vec![7], vec![8], vec![9], vec![10]]),
                            (10, vec![vec![1], vec![2], vec![3], vec![4], vec![5],
                                     vec![6], vec![7], vec![8], vec![9], vec![10],
                                     vec![11]]),
                            (11, vec![vec![1], vec![2], vec![3], vec![4], vec![5],
                                     vec![6], vec![7], vec![8], vec![9], vec![10],
                                     vec![11], vec![12]])];
    
        let data_transformed: Vec<Vec<&str>> =
            data.into_iter().map(|events| {
                events.into_iter().map(|event| event.clone()).collect()
            }).collect();
        
        let expected_transoformed: Vec<(usize, Vec<Record>)> =
            expected.into_iter().map(|(tp, tp_data)| {
                let tuples = tp_data.into_iter().map(|tuple| {
                    tuple.into_iter().map(|arg| Arg::Int(arg.clone())).collect()
                }).collect();
                (tp.clone() as usize, tuples)
            }).collect();
        test_dataflow(policy, data_transformed, times, expected_transoformed);
    }
    
    #[test]
    fn multi_infinity_long() {
        let data = [["p(1)"],
                    ["p(2)"],
                    ["p(3)"],
                    ["p(4)"],
                    ["p(5)"],
                    ["p(6)"],
                    ["p(7)"],
                    ["p(8)"],
                    ["p(9)"],
                    ["p(10)"],
                    ["p(11)"],
                    ["p(12)"]];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3), (4, 4), (5, 5), (6, 6),
                         (7, 7), (8, 8), (9, 9), (10, 10), (11, 11), (12, 12)];

        let policy = "<p(x)?.@*|".to_string();

        let expected = vec![(0, vec![vec![1]]),
                            (1, vec![vec![1], vec![2]]),
                            (2, vec![vec![1], vec![2], vec![3]]),
                            (3, vec![vec![1], vec![2], vec![3], vec![4]]),
                            (4, vec![vec![1], vec![2], vec![3], vec![4], vec![5]]),
                            (5, vec![vec![1], vec![2], vec![3], vec![4], vec![5],
                                     vec![6]]),
                            (6, vec![vec![1], vec![2], vec![3], vec![4], vec![5],
                                     vec![6], vec![7]]),
                            (7, vec![vec![1], vec![2], vec![3], vec![4], vec![5],
                                     vec![6], vec![7], vec![8]]),
                            (8, vec![vec![1], vec![2], vec![3], vec![4], vec![5],
                                     vec![6], vec![7], vec![8], vec![9]]),
                            (9, vec![vec![1], vec![2], vec![3], vec![4], vec![5],
                                     vec![6], vec![7], vec![8], vec![9], vec![10]]),
                            (10, vec![vec![1], vec![2], vec![3], vec![4], vec![5],
                                     vec![6], vec![7], vec![8], vec![9], vec![10],
                                     vec![11]]),
                            (11, vec![vec![1], vec![2], vec![3], vec![4], vec![5],
                                     vec![6], vec![7], vec![8], vec![9], vec![10],
                                     vec![11], vec![12]])];
    
        let data_transformed: Vec<Vec<&str>> =
            data.into_iter().map(|events| {
                events.into_iter().map(|event| event.clone()).collect()
            }).collect();
        
        let expected_transoformed: Vec<(usize, Vec<Record>)> =
            expected.into_iter().map(|(tp, tp_data)| {
                let tuples = tp_data.into_iter().map(|tuple| {
                    tuple.into_iter().map(|arg| Arg::Int(arg.clone())).collect()
                }).collect();
                (tp.clone() as usize, tuples)
            }).collect();
        test_dataflow(policy, data_transformed, times, expected_transoformed);
    }
    
    #[test]
    fn multi_infinity_long_past_present() {
        let data = [["p(1)", "q(10)", "q(1)"],
                    ["p(2)", "q(20)", "q(20)"],
                    ["p(3)", "q(1)", "q(3)"],
                    ["p(4)", "q(40)", "q(40)"],
                    ["p(5)", "q(4)", "q(1)"]];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)];

        let policy = "<p(x)?.@*.q(x)?|".to_string();

        let expected = vec![(0, vec![vec![1]]),
                            (2, vec![vec![1], vec![3]]),
                            (4, vec![vec![1], vec![4]])];
    
        let data_transformed: Vec<Vec<&str>> =
            data.into_iter().map(|events| {
                events.into_iter().map(|event| event.clone()).collect()
            }).collect();
        
        let expected_transoformed: Vec<(usize, Vec<Record>)> =
            expected.into_iter().map(|(tp, tp_data)| {
                let tuples = tp_data.into_iter().map(|tuple| {
                    tuple.into_iter().map(|arg| Arg::Int(arg.clone())).collect()
                }).collect();
                (tp.clone() as usize, tuples)
            }).collect();
        test_dataflow(policy, data_transformed, times, expected_transoformed);
    }
    
    #[test]
    fn multi_infinity_long_any_time_in_the_past() {
        let data = [["p(1)", "q(10)", "q(1)"],
                    ["p(2)", "q(2)", "q(20)"],
                    ["p(3)", "q(1)", "q(3)"],
                    ["p(4)", "q(40)", "q(40)"],
                    ["p(5)", "q(4)", "q(1)"]];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)];

        let policy = "<p(x)?.@*.q(x)?.@*|".to_string();

        let expected = vec![(0, vec![vec![1]]),
                            (1, vec![vec![1], vec![2]]),
                            (2, vec![vec![1], vec![2], vec![3]]),
                            (3, vec![vec![1], vec![2], vec![3]]),
                            (4, vec![vec![1], vec![2], vec![3], vec![4]])];
    
        let data_transformed: Vec<Vec<&str>> =
            data.into_iter().map(|events| {
                events.into_iter().map(|event| event.clone()).collect()
            }).collect();
        
        let expected_transoformed: Vec<(usize, Vec<Record>)> =
            expected.into_iter().map(|(tp, tp_data)| {
                let tuples = tp_data.into_iter().map(|tuple| {
                    tuple.into_iter().map(|arg| Arg::Int(arg.clone())).collect()
                }).collect();
                (tp.clone() as usize, tuples)
            }).collect();
        test_dataflow(policy, data_transformed, times, expected_transoformed);
    }
}
