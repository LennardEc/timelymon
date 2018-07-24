use timely::dataflow::Stream;
use timely::dataflow::Scope;
use types::*;
use types::Arg::*;
use parser::parse_formula;
use subformula_extractor::build_dependency_graph;
use dependency_graph::DependencyGraph;
use std::collections::HashMap;
use timely::dataflow::operators::ToStream;
use std::collections::HashSet;
use timely::dataflow::channels::pact::Pipeline;
use types::Formula::*;
use timely::dataflow::channels::message::Content;
use timely::dataflow::operators::Operator;
use timely::progress::timestamp::RootTimestamp;
use timely::progress::timestamp::Timestamp;
use timely::dataflow::operators::Inspect;
use evaluation_plan_generator::*;
use evaluation_plan_generator::Expr::*;
use operators::{Join, temporal_join};
use timeunit::TP::{CURR, PREV};
use timeunit::{TS, TP};
use timeunit::TS::FLAG;
use timely::progress::nested::product::Product;
use constants::PING_STREAM_FLAG;
use timely::dataflow::operators::Concat;
use timely::dataflow::operators::LoopVariable;
use timely::dataflow::operators::feedback::ConnectLoop;
use timely::dataflow::scopes::Child;
use timely::dataflow::ScopeParent;
use timely::dataflow::scopes::Root;
use timely::Allocate;
use timely::progress::nested::Summary::Local;
use std;
use constants::calculate_hash;

pub struct Monitor<'a, A: Allocate> {
    stream_map: HashMap<u64, (Vec<String>, Stream<Child<'a, Root<A>, Product<usize, usize>>, Vec<Arg>>)>,
    evaluation_plans_holder: EvaluationPlanHolder,
    graph: DependencyGraph
}

impl<'a, A: Allocate> Monitor<'a, A> {
    fn create_base_stream(&mut self, f: &Formula, input: &Stream<Child<'a, Root<A>, Product<usize, usize>>, String>) -> (Vec<String>, Stream<Child<'a, Root<A>, Product<usize, usize>>, Vec<Arg>>) {
        
        let (f_name, (var_indices, f_vars), (val_indices, f_vals)) 
            = split_fact(f);

        let vars_copy = f_vars.clone();
        let output = input.unary(Pipeline, "DK", move |default_cap, info| {
            
            move |input, output| {
                while let Some((time, data)) = input.next() {
                    if data.len() == 0 {
                        return;
                    }
                    
                    let name_copy = f_name.clone();
                    let var_indices_copy = var_indices.clone();
                    let vars_copy = f_vars.clone();
                    let val_indices_copy = val_indices.clone();
                    let vals_copy = f_vals.clone();
                    data.iter().for_each(|d| {
                        let f = parse_formula(&d);
                        let (name, vars, vals) = 
                            split_vars_from_vals(&f, &var_indices_copy, &val_indices_copy);
                        if (name == name_copy && vals == vals_copy) {
                            output.session(&time).give(vars.clone());
                        }
                    })
                }
            }
        });

        (vars_copy, output)
    }

    fn create_stream(&mut self, initial: &Stream<Child<'a, Root<A>, Product<usize, usize>>, String>, f: &Formula) {
        if self.stream_map.contains_key(&calculate_hash(f)) { return; }

        let (attrs, output) = match f.clone() {
            Fact(_, _) | True | False => {
                self.create_base_stream(f, initial)
            },
            Temporal(_, _) => {
                self.create_temporal_stream(f)
            },
            _ => {
                let plan = self.evaluation_plans_holder.get_boolean_eval_plan(f); 
                self.create_stream_from_evaluation_plan(plan)
            }
        };
        
        self.stream_map.insert(calculate_hash(f), (attrs, output));
    }

    fn create_temporal_stream(&mut self, f: &Formula) -> (Vec<String>, Stream<Child<'a, Root<A>, Product<usize, usize>>, Vec<Arg>>) {
        //println!("Creating temporal stream for: {}", f.to_string());
       
        let plans = self.evaluation_plans_holder
                             .get_plans_for_temporal_formula(f);

        let mut attr_names = Vec::new();

        let mut circular_dependency: Option<(TS, Expr)> = None;
        let mut streams = Vec::new();
        let ping_stream = self.stream_map.get(&PING_STREAM_FLAG).unwrap().1.clone();
        for (ts, plan) in plans  {
            if let FULL = plan {
                continue;
            }
            if let EMPTY = plan {
                continue;
            }
            if contains_circular_dependency(f, &plan) {
                   circular_dependency = Some((ts, plan));
                   continue;
            }

            let (attr, stream) = self.create_stream_from_evaluation_plan(plan);
            let pinged_stream = stream.ping(&ping_stream);
            streams.push((ts.clone(), pinged_stream));
            if attr.len() > 0 {
                attr_names = attr.clone();
            }
        }

        if streams.len() == 0 {
            panic!("number of streams is 0");
        }

        let output = {
            if let Some((ts, expr)) = circular_dependency {
                println!("Creating loop");
                // Create loop
                let (handle, stream) = streams[0].1.scope().loop_variable(Product::new(std::usize::MAX, std::usize::MAX), Local(1));
                self.stream_map.insert(calculate_hash(&f), (attr_names.clone(), stream));
                let (substr_attrs, circular_substream) = self.create_stream_from_evaluation_plan(expr);
                let pinged_loop_stream = circular_substream.ping(&ping_stream);
                streams.push((ts, pinged_loop_stream.clone()));

                let output = temporal_join(streams);
                output.connect_loop(handle);
                output
            } else {
                temporal_join(streams)
            }
        };

        (attr_names, output)
    }

    fn create_stream_from_evaluation_plan(&self, plan: Expr) 
        -> (Vec<String>, Stream<Child<'a, Root<A>, Product<usize, usize>>, Vec<Arg>>) {
        match plan.clone() {
            Assign(tp, f) => {
                //println!("Panicking? - {}", f.to_string());
                let (attrs, stream) = self.stream_map.get(&calculate_hash(&*f))
                    .unwrap();

                let ping_stream = &self.stream_map.get(&PING_STREAM_FLAG).unwrap().1;
                let output_stream = stream.ping(ping_stream).repeat(tp);
                (attrs.clone(), output_stream)
            },
            Join(e1, e2) => {
                let (attrs1, lhs) = self.create_stream_from_evaluation_plan(*e1);
                let (attrs2, rhs) = self.create_stream_from_evaluation_plan(*e2);
                
                lhs.inner_join(&rhs, CURR, CURR, &attrs1, &attrs2)
            },
            UnionJoin(e1, e2) => {
                let (attrs1, lhs) = self.create_stream_from_evaluation_plan(*e1);
                let (attrs2, rhs) = self.create_stream_from_evaluation_plan(*e2);
                
                lhs.union_join(&rhs, CURR, CURR, &attrs1, &attrs2)
            },
            Antijoin(e1, e2) => {
                let (attrs1, lhs) = self.create_stream_from_evaluation_plan(*e1);
                let (attrs2, rhs) = self.create_stream_from_evaluation_plan(*e2);
                
                lhs.anti_join(&rhs, CURR, CURR, &attrs1, &attrs2)
            },
            Project(vars, expr) => {
                let (attrs, stream) = self.create_stream_from_evaluation_plan(*expr);
                let mut keep_attrs = vec![];
                attrs.iter().for_each(|item| {
                    if !vars.contains(item) {
                        keep_attrs.push(item.clone());
                    }
                });

                stream.projection(&attrs, &keep_attrs)
            },
            Error(m) => {
                println!("{:?}", m);
                panic!();

            },
            _ => panic!("Evaluation operator not recognised")
        }
    }

    pub fn init(data_stream: Stream<Child<'a, Root<A>, Product<usize, usize>>, String>, policy: String)
        -> (Vec<String>, Stream <Child<'a, Root<A>, Product<usize, usize>>, Vec<Arg>>) {
        let f = parse_formula(&policy);
        let graph = build_dependency_graph(&f);

        let mut monitor = Monitor {stream_map: HashMap::new(), 
                                   evaluation_plans_holder: 
                EvaluationPlanHolder::init(graph.get_all_subformulas()),
                graph
        };

        let ping_stream: Stream<Child<'a, Root<A>, Product<usize, usize>>, Vec<Arg>> = data_stream.unary_notify(
            Pipeline, "PING", None, move |input, output, notificator| {
                let mut ts_seen: Vec<usize> = Vec::new();
                while let Some((time, data)) = input.next() {
                    let curr_tp = time.time().inner.inner;
                    if !ts_seen.contains(&curr_tp) {
                        output.session(&time).give(Vec::new());
                    }
                    ts_seen.push(curr_tp.clone());
                }
        });

        monitor.stream_map.insert(PING_STREAM_FLAG, (Vec::new(), ping_stream));


        let mut todo = monitor.graph.get_base_formulas();
        let mut new_todo = Vec::new();

        while todo.len() != 0 {
            todo.retain(|f| {
                let subformulas = monitor.graph.get_formula_dependencies(&f);
                if monitor.all_streams_present(&f, &subformulas) {
                    // Create operator.
                    let output_stream = monitor.create_stream(&data_stream, &f);

                    let dependants = monitor.graph.get_formula_dependants(&f);
                    dependants.into_iter().for_each(|dependant| {
                        if !monitor.stream_map.contains_key(&calculate_hash(&dependant)) {
                            new_todo.push(dependant);
                        }
                    });
                    false
                } else {
                    true
                }
            }); 

            todo.append(&mut new_todo);
        }

        if let Some((attrs, output)) = monitor.stream_map.get(&calculate_hash(&f)) {

            return (attrs.clone(), output.repeat(CURR));
        }

        return (vec!["Error - output stream missing".to_string()], 
                vec![vec![Arg::Str("Error - output stream is missing".to_string())]]
                    .to_stream(&mut data_stream.scope().clone()));
    }

    fn all_streams_present(&self, f: &Formula, subformulas: &Vec<Formula>) -> bool {
        let hash = calculate_hash(&f);
        let mut present = true;

        subformulas.iter().for_each(|subf| {
            let subf_hash = calculate_hash(&subf);
            if subf_hash == hash {
                return;
            }

            if !self.stream_map.contains_key(&subf_hash) {
                present = false;
            }
        });
        
        present
    }

}

fn contains_circular_dependency(f: &Formula, plan: &Expr) -> bool {
    match plan {
        Assign(_, subf) => {
            *subf.clone() == f.clone()
        },
        Project(_, expr) => {
            contains_circular_dependency(f, expr)
        },
        UnionJoin(lhs, rhs) | Join(lhs, rhs) | Antijoin(lhs, rhs) => {
            contains_circular_dependency(f, &*lhs) ||
                contains_circular_dependency(f, &*rhs)
        },
        EMPTY | FULL | Error(_) => {
            false
        }
    }
}

fn get_tp_spec(expr: &Expr) -> TP {
    if let Assign(PREV, _f) = expr {
        return PREV;
    }
    CURR
}

fn split_fact(f: &Formula) -> (String, 
                               (Vec<usize>, Vec<String>), 
                               (Vec<usize>, Vec<Arg>)) {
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
                                                     Vec<Arg>, 
                                                     Vec<Arg>){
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
    use types::*;
    use std;
    use timely::dataflow::operators::Probe;
    use timely::dataflow::operators::Input;
    use timely::dataflow::InputHandle;
    use std::collections::{HashMap, HashSet};
    use std::iter::FromIterator;
    use timely::dataflow::operators::Capture;
    use timely::dataflow::scopes::Child;
    use timely::dataflow::operators::ToStream;
    use timely::dataflow::operators::capture::extract::Extract;
    use timely::dataflow::{Stream, Scope};
    use operators::split_keys;
    use timely;
    use timely::dataflow::operators::capture::event::Event::*;
    use std::fmt::Debug;
    use timely::dataflow::channels::pact::Pipeline;
    use timeunit::TP;
    use timeunit::TP::{CURR, PREV};
    use timely::progress::nested::product::Product;
    use types::Arg;
    use types::Arg::*;
    use timely::dataflow::operators::Inspect;

    const NUM_WORKERS: usize = 1;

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
                     mut expected: Vec<(usize, Vec<Vec<Arg>>)>) {
        let (send, recv) = ::std::sync::mpsc::channel();
        let send = ::std::sync::Arc::new(::std::sync::Mutex::new(send));

        let input_data: Vec<Vec<String>> = datas.clone().into_iter().map(|data| {
            data.into_iter().map(|d| d.to_string()).collect()
        }).collect();
        
        timely::execute(timely::Configuration::Process(NUM_WORKERS), move |worker| {
            let send = send.lock().unwrap().clone();

            let (mut input, probe) = worker.dataflow::<Product<usize, usize>,_,_>(|scope| {

               let (input, stream) = scope.new_input::<String>();
           
               let (attrs, output) = Monitor::init(stream, policy.clone());
               output.inspect(|d| println!("Outputting {:?}", d));

               let probe = output.probe();
               output.capture_into(send);

               (input, probe)
            });

            let first_epoch = Product::new(times[0].1, times[0].0);
            input.advance_to(first_epoch);

            // Send data and step the workers
            for round in 0usize..times.len()-1 {
                let next_epoch = Product::new(times[round+1].1, times[round+1].0);

                let data = input_data.get(round).unwrap_or(&Vec::new()).clone();
                
                for d in data {
                    input.send(d);
                }

                input.advance_to(next_epoch);

                worker.step_while(|| probe.less_than(input.time()));
            }
        }).unwrap();

        let mut actual_res: Vec<_> = recv.extract().iter().cloned()
            .map(|(time, tuples)| (time.inner.inner, tuples))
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

    fn print_operator_result(res: &Vec<(usize, Vec<Vec<Arg>>)>) {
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
    
    fn sort_operator_result(res: &mut Vec<(usize, Vec<Vec<Arg>>)>) {
        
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
        
        let expected_transoformed: Vec<(usize, Vec<Vec<Arg>>)> =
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
        
        let expected_transoformed: Vec<(usize, Vec<Vec<Arg>>)> =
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
        
        let expected_transoformed: Vec<(usize, Vec<Vec<Arg>>)> =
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
        
        let expected_transoformed: Vec<(usize, Vec<Vec<Arg>>)> =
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
        
        let expected_transoformed: Vec<(usize, Vec<Vec<Arg>>)> =
            expected.into_iter().map(|(tp, tp_data)| {
                let tuples = tp_data.into_iter().map(|tuple| {
                    tuple.into_iter().map(|arg| Arg::Int(arg.clone())).collect()
                }).collect();
                (tp.clone() as usize, tuples)
            }).collect();
        test_dataflow(policy, data_transformed, times, expected_transoformed);
    }
}
