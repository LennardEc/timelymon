#[macro_use]

extern crate nom;
extern crate timely;
extern crate abomonation;
extern crate core;

#[macro_use]
mod constants;
pub mod types;
pub mod dependency_graph;
pub mod timeunit;
mod parser;
mod subformula_extractor;
mod dependency;
mod operators;
mod evaluation_plan_generator;
mod monitor;

pub use subformula_extractor::build_dependency_graph;
pub use parser::parse_formula;
pub use timeunit::TimeUnit;
pub use timeunit::{TP, TS};
pub use timeunit::TP::{CURR, PREV};
pub use types::Formula;
pub use evaluation_plan_generator::Expr;
pub use evaluation_plan_generator::EvaluationPlanHolder;
use timely::dataflow::operators::Capture;
use timely::dataflow::operators::ToStream;
use timely::dataflow::operators::capture::Event::Messages;
use timely::dataflow::Stream;
use timely::dataflow::channels::pact::Pipeline;
use timely::dataflow::InputHandle;
use timely::progress::nested::product::Product;
use timely::dataflow::operators::Map;
use timely::dataflow::operators::Inspect;
use types::*;
use std::collections::HashSet;
use monitor::Monitor;
use types::Formula::*;
use timely::dataflow::operators::Input;
use operators::Join;

pub fn main() {
    inner_join_main();
}

pub fn dataflow_main() {
    let formula = "<Ex.(r(x, y, z)&&q(x, y))|";

    let data = vec![["p(1)", "q(1, 11)", "r(1, 11, 101)"],  // Sent at time 0
                    ["p(2)", "q(2, 12)", "r(2, 12, 102)"],  // Sent at time 1
                    ["p(3)", "q(3, 13)", "r(3, 13, 103)"]]; // Send at time 2
    
    timely::execute_from_args(std::env::args().skip(1), move |worker| {
        let mut input: InputHandle<u64, String> = worker.dataflow::<u64,_,_>(|scope| {
            let (input, stream) = scope.new_input::<String>();
            
            let monitor = Monitor::init(stream, formula.to_string());

            input
        });
       
        for round in 0u64..3 {
            data.get(round as usize).unwrap().iter().for_each(|event| {
                input.send(event.to_string().clone());
            });

            input.advance_to(round + 1);
            worker.step();
        }
    }).unwrap();
}

fn assignments_main() {
        let fact = build_fact("open".into(), vec!["file".into()]);
        let f = build_temporal(
            build_concat(build_eval(fact.clone()),
                         build_multi(build_concat(build_stub(),
                                                  build_eval(build_true())))),
            TS::new(2),
            TS::new(3));
        let mut fs = HashSet::new();
        fs.insert(f.clone());
        let holder = EvaluationPlanHolder::init(fs);
        let plans = holder.get_all_plans_for_formula(&f);
       
        println!("Evaluation plans: \n");
        plans.into_iter().for_each(|(ts, expr)| {
            println!("{:?}: {:?}", ts.to_string(), expr.to_string());
        })

}

fn nary_main() {

    let (stream, column_names) = timely::example(|scope| {
        let fst: Stream<_, Vec<i32>> = vec![vec![1, 2],
                       vec![3, 4]].to_stream(scope);

        let snd:Stream<_, Vec<i32>> = vec![vec![5, 6],
                       vec![7, 8]].to_stream(scope);

        let trd = vec![vec![9, 0],
                       vec![10, 11]].to_stream(scope);

        let others = vec![fst.clone(), snd, trd];
        let pacts = vec![Pipeline, Pipeline, Pipeline];

        let stream = fst.nary(others, pacts, "Nary Union", |_cap| {
                |inputs, output| {
                    inputs.into_iter().for_each(|input| {
                        input.for_each(|time, data| {
                            data.drain(..).for_each(|d| {
                                output.session(&time).give(d.clone());
                            });
                        })
                    })
                }
            });


        let column_names = vec!["a".to_owned(), "b".to_owned()];
        let (output, names) = stream.projection(&column_names, vec!["a".to_owned()]);
        (output.capture(), names)
    });


    // =================== Print results ===================
    let raw_data = match stream.recv().unwrap() {
        Messages(_, res) => res,
        _ => Vec::new()
    };

    column_names.iter().for_each(|name| {
        print!(" {:?} ", name);
    });
    println!("\n{}", "-----".repeat(column_names.len()));
    raw_data.into_iter().for_each(|tuple| {
        tuple.into_iter().for_each(|d| {
            print!("  {:?}  ", d);
        });
        println!();
    });
}

fn inner_join_main() {

    let (data, column_names) = timely::example(|scope| {
        let lhs_names = vec!["x".into(), "y".into()];
        let lhs = vec![vec![1, 5],
                       vec![2, 6]];

        let rhs_names = vec!["x".into()];
        let rhs = vec![vec![1],
                       vec![3]];

        let lhs_stream = lhs.to_stream(scope);
        let rhs_stream = rhs.to_stream(scope);

        let (stream1, stream1_names)
            = lhs_stream.inner_join(&rhs_stream, &CURR, &CURR, &lhs_names, &rhs_names);
        
        // (stream1.capture(), stream1_names)

        let stream2_names = vec!["x".into(), "y".into()];
        let stream2 = vec![vec![1, 5],
                           vec![5, 6]]
                               .to_stream(scope);

        let (stream, names) = lhs_stream.anti_join(&stream2, &CURR, &CURR,
                                                 &stream1_names, &stream2_names);
        (stream.capture(), names)
    });

    // =================== Print results ===================
    let raw_data = match data.recv().unwrap() {
        Messages(_, res) => res,
        _ => Vec::new()
    };

    column_names.iter().for_each(|name| {
        print!(" {:?} ", name);
    });
    println!("\n{}", "-----".repeat(column_names.len()));
    raw_data.into_iter().for_each(|tuple| {
        tuple.into_iter().for_each(|d| {
            print!("  {:?}  ", d);
        });
        println!();
    })
}

fn main_subformulas() {
    let input = "<@*.@|[0,2]";
    println!("Building syntax tree for {:?}...", input);
    let tree = parse_formula(input);
    
    println!("{:?}", tree);
    
    let graph = build_dependency_graph(&tree);
    
    println!("\nSubformulas:");
    for f in graph.issue_subformulas_set() {
        println!("{}", f.to_string());
    }
}

