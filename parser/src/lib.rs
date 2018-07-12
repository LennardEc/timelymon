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
pub use timeunit::TS;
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
    timely::execute_from_args(std::env::args().skip(1), move |worker| {
        let mut input: InputHandle<u64, String> = worker.dataflow::<u64,_,_>(|scope| {
            let (input, stream) = scope.new_input::<String>();
            
            let monitor = Monitor::init(stream, "p(x, y, 6)".into());


            input
        });

        for round in 0u64..10 {
            input.send(format!("p({}, {}, {})", round, round, round).to_string());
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
        let plans = holder.get_all_plans_for_formula(f);
       
        println!("Evaluation plans: \n");
        plans.into_iter().for_each(|(ts, expr)| {
            println!("{:?}: {:?}", ts.to_string(), expr.to_string());
        })

}

fn nary_main() {

    let (streams_data, column_names) = timely::example(|scope| {
        let fst: Stream<_, Vec<i32>> = vec![vec![1, 2],
                       vec![3, 4]].to_stream(scope);

        let snd:Stream<_, Vec<i32>> = vec![vec![5, 6],
                       vec![7, 8]].to_stream(scope);

        let trd = vec![vec![9, 0],
                       vec![10, 11]].to_stream(scope);

        let others = vec![fst.clone(), snd, trd];
        let pacts = vec![Pipeline, Pipeline, Pipeline];

        let streams = fst.nary(others, 3, pacts, "Nary Union", |_cap| {
                |inputs, outputs| {
                    inputs.into_iter().for_each(|input| {
                        input.for_each(|time, data| {
                            data.drain(..).for_each(|d| {
                                // Output the data to all outputs
                                outputs.iter_mut().for_each(|output| {
                                    output.session(&time).give(d.clone());
                                });
                            });
                        })
                    })
                }
            });

        let mut stream_outputs = vec![];
        let mut names_output = vec![];

        let column_names = vec!["a".to_owned(), "b".to_owned()];
        streams.into_iter().for_each(|stream| {
            let (s, names) = stream.projection(&column_names, vec!["a".to_owned()]);
            stream_outputs.push(s.capture());
            names_output = names;
        });

        (stream_outputs, names_output)
    });


    let mut i = 0;
    streams_data.into_iter().for_each(|data| {
        println!("Printing output of stream {}", i);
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
        });
        i += 1;
    });
}

fn inner_join_main() {

    let (data, column_names) = timely::example(|scope| {
        let lhs_names = vec!["x".into(), "y".into()];
        let lhs = vec![vec![1, 5],
                       vec![2, 6]];

        let rhs_names = vec!["x".into(), "w".into()];
        let rhs = vec![vec![1, 7],
                       vec![3, 8]];

        let lhs_stream = lhs.to_stream(scope);
        let rhs_stream = rhs.to_stream(scope);

        let (stream1, stream1_names)
            = lhs_stream.inner_join(&rhs_stream, lhs_names, rhs_names);
        
        (stream1.capture(), stream1_names)

//         let stream2_names = vec!["x".into(), "y".into(), "w".into()];
//         let stream2 = vec![vec![1, 2, 3],
//                            vec![5, 6, 7]]
//                                .to_stream(scope);
// 
//         let (stream, names) = stream1.union_join(&stream2, stream1_names, stream2_names);
//         (stream.capture(), names)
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

fn dataflow_main() {
    timely::execute_from_args(std::env::args(), |worker| {

        let mut input = InputHandle::<u64, String>::new();

        // define a new dataflow
        worker.dataflow(|scope| {

            let s = input.to_stream(scope);
            s.map(|x| parse_formula(&x)).inspect(|f| println!("{:?}", f.to_string()));
            s.map(|x| parse_formula(&x)).inspect(|f| println!("i{:?}", f.to_string()));


        });

        let vs: Vec<String> = vec!["p(1)".into(), "p(2)".into(), "p(3)".into(),
                      "p(7)".into(), "q(2)".into(), "q(4)".into(), 
                      "p(5)".into(), "r(9)".into(), "r(1)".into(), "d(5)".into()];

        for round in 0u64..10 {
        
            input.send(vs.get(round as usize).unwrap().clone().to_string());
            input.advance_to(round + 1);
            worker.step();
        }

    }).unwrap();
}
