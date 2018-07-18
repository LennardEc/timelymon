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
use timely::dataflow::operators::Unary;
use timely::dataflow::channels::message::Content;
use timely::dataflow::operators::Operator;
use timely::progress::timestamp::RootTimestamp;
use timely::progress::timestamp::Timestamp;
use timely::dataflow::operators::Inspect;
use evaluation_plan_generator::*;
use evaluation_plan_generator::Expr::*;
use operators::{Join, nary};
use timeunit::TP::{CURR, PREV};
use timeunit::TS;
use timeunit::TS::FLAG;
use timely::progress::nested::product::Product;

pub struct Monitor<S> where S: Scope<Timestamp=Product<RootTimestamp, Product<usize, usize>>> {
    stream_map: HashMap<u64, (Vec<String>, Stream<S, Vec<Arg>>)>,
    evaluation_plans_holder: EvaluationPlanHolder,
    graph: DependencyGraph
}

impl<S> Monitor <S> where S: Scope<Timestamp=Product<RootTimestamp, Product<usize, usize>>> {
    fn create_base_stream(&mut self, f: &Formula, input: &Stream<S, String>) {
        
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

        self.stream_map.insert(calculate_hash(&f), (vars_copy, output));
    }

    fn create_stream(&mut self, initial: &Stream<S, String>, f: &Formula) {
        if self.stream_map.contains_key(&calculate_hash(f)) { return; }
        match f.clone() {
            Fact(_, _) | True | False => {
                self.create_base_stream(f, initial);
            },
            Temporal(_, _) => {
                let stream_entry = self.create_temporal_stream(f);
                self.stream_map.insert(calculate_hash(f), stream_entry);
            },
            _ => {
                let plan = self.evaluation_plans_holder.get_boolean_eval_plan(f); 
                let stream_entry = self.create_stream_from_evaluation_plan(plan);
                self.stream_map.insert(calculate_hash(f), stream_entry);
            }
        }
    }

    fn create_temporal_stream(&mut self, f: &Formula) -> (Vec<String>, Stream<S, Vec<Arg>>) {
        println!("Creating temporal stream for: {}", f.to_string());
       
        let plans = self.evaluation_plans_holder
                             .get_plans_for_temporal_formula(f);

        for p in plans.clone() {
            println!("Plan: {:?},{:?}", p.0.to_string(), p.1.to_string());
        }
        let mut attr_names = Vec::new();

        let mut streams = Vec::new();
        for (ts, plan) in plans  {
            if let FULL = plan {
                continue;
            }
            if let EMPTY = plan {
                continue;
            }
            let (attr, stream) = self.create_stream_from_evaluation_plan(plan);
            streams.push((ts.clone(), stream));
            if attr.len() > 0 {
                attr_names = attr.clone();
            }
        }

        let name = format!("Temporal operators for: {}", f.to_string());
        
        let mut pacts = vec![];
        for i in 0..streams.len() {
            pacts.push(Pipeline);
        }

        if streams.len() == 0 {
            panic!("number of streams is 0");
        }

        let output = nary(streams, pacts, &name, move |cap| {
            
            // map(tp -> map(f -> data))
            //let stash: HashMap<S::Timestamp, HashMap<Formula, Vec<Arg>>> =
            //    HashMap::new();

            // (ts_diff, tp) -> data
            let mut stash: HashMap<(TS, usize), Vec<Vec<Arg>>> = HashMap::new();
            let mut ts_seen: HashMap<usize, usize> = HashMap::new();
            move |inputs, output, notificator| {

                for (ts_diff, input) in inputs {
                    input.for_each(|time, data| {
                        let (tp, ts) = (time.time().inner.outer, time.time().inner.inner);
                        ts_seen.insert(tp, ts);
                        data.drain(..).for_each(|tuple| {
                            stash.entry((*ts_diff, tp)).or_insert_with(Vec::new)
                                .push(tuple);
                        });

                        notificator.notify_at(time.delayed(&time.time()));
                    });
                }

                while let Some(cap) = notificator.next() {
                    let current_tp = cap.0.time().inner.outer.clone();
                    let current_ts = cap.0.time().inner.inner.clone();

                    println!("Got notification for tp {}", current_tp);

                    if current_tp == 0 {
                        let data = stash.get(&(FLAG(1), current_tp)).unwrap().clone();
                        output.session(&cap.0).give_iterator(data.into_iter());
                        continue;
                    }

                    println!("ts_seen {:?}", ts_seen);
                    if let Some(previous_ts) = ts_seen.get(&(current_tp - 1)) {
                        let ts_diff = current_ts - previous_ts;
                        let data = stash.get(&(TS::new(ts_diff), current_tp)).unwrap_or(
                            stash.get(&(TS::infinity(), current_tp)).unwrap_or(
                                stash.get(&(TS::flag(2), current_tp)).unwrap_or(&Vec::new())))
                            .clone();
                        println!("at tp {:?} stash: {:?}", current_tp, stash);
                        output.session(&cap.0).give_iterator(data.into_iter());
                    }
                    //let plan = get_temporal_eval_plan(formula, plans, TS::new(1), (cap.0.time()).clone().inner.outer);
                    // println!("Got plan for time: {:?} - {:?}", cap, plan.to_string());
                    
                };

            }
        });

        (attr_names, output)
    }

    fn create_stream_from_evaluation_plan(&self, plan: Expr) 
        -> (Vec<String>, Stream<S, Vec<Arg>>) {
        match plan.clone() {
            Assign(tp, f) => {
                let (attrs, stream) = self.stream_map.get(&calculate_hash(&*f))
                    .unwrap();
                let out_stream = stream.repeat(CURR);
                (attrs.clone(), out_stream)
            },
            Join(e1, e2) => {
                let (attrs1, lhs) = self.stream_map.get(&get_key_for_expr(&e1))
                    .unwrap();
                let (attrs2, rhs) = self.stream_map.get(&get_key_for_expr(&e2))
                    .unwrap();
                
                let (out_stream, attrs) = lhs.inner_join(&rhs, CURR, CURR, &attrs1, &attrs2);
                (attrs, out_stream)
            },
            UnionJoin(e1, e2) => {
                let (attrs1, lhs) = self.stream_map.get(&get_key_for_expr(&e1))
                    .unwrap();
                let (attrs2, rhs) = self.stream_map.get(&get_key_for_expr(&e2))
                    .unwrap();
                
                let (out_stream, attrs) = lhs.union_join(&rhs, CURR, CURR, &attrs1, &attrs2);
                (attrs, out_stream)
            },
            Antijoin(e1, e2) => {
                let (attrs1, lhs) = self.stream_map.get(&get_key_for_expr(&e1))
                    .unwrap();
                let (attrs2, rhs) = self.stream_map.get(&get_key_for_expr(&e2))
                    .unwrap();
                
                let (out_stream, attrs) = lhs.anti_join(&rhs, CURR, CURR, &attrs1, &attrs2);
                (attrs, out_stream)
            
            },
            Project(vars, expr) => {
                let (attrs, stream) = self.stream_map.get(&get_key_for_expr(&expr))
                    .unwrap();
                let mut keep_attrs = vec![];
                attrs.iter().for_each(|item| {
                    if !vars.contains(item) {
                        keep_attrs.push(item.clone());
                    }
                });

                let (out, new_attrs) = stream.projection(&attrs, keep_attrs);
                (new_attrs, out)
            },
            Error(m) => {
                println!("{:?}", m);
                panic!();

            },
            _ => panic!("Evaluation operator not recognised")
        }
    }

    pub fn init(data_stream: Stream<S, String>, policy: String) {
        let f = parse_formula(&policy);
        let graph = build_dependency_graph(&f);

        let mut monitor = Monitor {stream_map: HashMap::new(), 
                                   evaluation_plans_holder: 
                EvaluationPlanHolder::init(graph.get_all_subformulas()),
                graph
        };


        let mut todo = monitor.graph.get_base_formulas();
        let mut new_todo = Vec::new();

        while todo.len() != 0 {
            todo.retain(|f| {
                if monitor.all_streams_present(
                        &monitor.graph.get_formula_dependencies(&f)) {
                    // Create operator.
                    let output_stream = monitor.create_stream(&data_stream, &f);

                    new_todo.append(&mut monitor.graph.get_formula_dependants(&f));
                    false
                } else {
                    true
                }
            }); 

            todo.append(&mut new_todo);
        }

        if let Some((attrs, output)) = monitor.stream_map.get(&calculate_hash(&f)) {
            attrs.iter().for_each(|name| {
                print!("  {:?}  ", name);
            });
            println!("\n{}", "-------".repeat(attrs.len()));

            output.inspect(|tuple| {
                tuple.into_iter().for_each(|attr| {
                    print!("  {:?}  ", attr.to_string());
                });
                println!("--------");
            });
        }
    }

    fn all_streams_present(&self, formulas: &Vec<Formula>) -> bool {
        let mut present = true;

        formulas.iter().for_each(|f| {
            if !self.stream_map.contains_key(&calculate_hash(f)) {
                present = false;
            }
        });
        
        present
    }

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

fn get_key_for_expr(plan: &Expr) -> u64 {
    match plan.clone() {
        Assign(_, f) => calculate_hash(&f),
        _ => panic!("Tried to get a key for a non-assign expression: {}", 
                    plan.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use types::Arg::*;
    use types::*;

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
}
