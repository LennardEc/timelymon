#[macro_use]

extern crate nom;
extern crate timely;
extern crate abomonation;
extern crate core;
extern crate timely_communication;


#[macro_use]
mod constants;
pub mod types;
pub mod dependency_graph;
pub mod timeunit;
pub mod operators;
pub mod monitor;
mod parser;
mod subformula_extractor;
mod evaluation_plan_generator;

pub use subformula_extractor::build_dependency_graph;
pub use parser::parse_formula;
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
use timely::dataflow::operators::Map;
use timely::dataflow::operators::Inspect;
use types::*;
use std::collections::HashSet;
use monitor::Monitor;
use types::Formula::*;
use timely::dataflow::operators::Input;
use operators::Join;
use timely::dataflow::operators::capture::Extract;
use timely::progress::nested::product::Product;
use timely::progress::timestamp::RootTimestamp;
use timely::dataflow::operators::Probe;

pub fn main() {
    dataflow_main();
}

pub fn dataflow_main() {
    let formula = "<p(x)?.@|";

    let data = vec![["p(0)", "q(0, 0)", "r(0, 0, 0)"],
                    ["p(1)", "q(1, 11)", "r(1, 11, 101)"],  // Sent at time 0
                    ["p(2)", "q(2, 12)", "r(1, 12, 102)"],  // Sent at time 1
                    ["p(3)", "q(3, 13)", "r(2, 12, 102)"],  // Sent at time 1
                    ["p(4)", "q(4, 14)", "r(2, 12, 102)"],  // Sent at time 1
                    ["p(5)", "q(5, 15)", "r(2, 12, 102)"],  // Sent at time 1
                    ["p(6)", "q(6, 16)", "r(2, 12, 102)"],  // Sent at time 1
                    ["p(7)", "q(7, 17)", "r(2, 12, 102)"],  // Sent at time 1
                    ["p(8)", "q(8, 18)", "r(2, 12, 102)"],  // Sent at time 1
                    ["p(9)", "q(9, 19)", "r(2, 12, 102)"],  // Sent at time 1
                    ["p(10)", "q(10, 10)", "r(3, 13, 103)"]]; // Send at time 2
    let times = [(1, 1),
                 (2, 2),
                 (3, 3),
                 (4, 4),
                 (5, 5),
                 (6, 6),
                 (7, 7),
                 (8, 8),
                 (9, 9),
                 (10, 10)];
    
    let (send, recv) = ::std::sync::mpsc::channel();
    let send = std::sync::Arc::new(std::sync::Mutex::new(send));
    
    timely::execute_from_args(std::env::args().skip(1), move |worker| {
        let send = send.lock().unwrap().clone();
        
        let (mut input, mut time_input, probe) =
            worker.dataflow::<usize,_,_>(|scope| {
            
                let (input, stream) = scope.new_input::<String>();
           
                let (time_input, time_stream) = scope.new_input::<usize>();
            
                let (attrs, output) = Monitor::init(stream,
                                                    time_stream,
                                                    formula.to_string());
            
            output.capture_into(send);
            (input, time_input, output.probe())
        });
       
        for round in 0usize..10 {
            let next_epoch = times[round+1].0;
            time_input.send(times[round].1);

            data.get(round as usize).unwrap().iter().for_each(|event| {
                input.send(event.to_string().clone());
            });

            input.advance_to(next_epoch);
            time_input.advance_to(next_epoch);

            worker.step_while(|| probe.less_than(input.time()));
        }

        input.close();
        worker.step();
    }).unwrap();
    
    let mut res: Vec<_> = recv.extract().iter().cloned()
        .map(|(time, tuples)| (time.inner, tuples))
        .collect();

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

// fn nary_main() {
// 
//     let (stream, column_names) = timely::example(|scope| {
//         let fst: &Stream<_, Vec<i32>> = &vec![vec![1, 2],
//                        vec![3, 4]].to_stream(scope);
// 
//         let snd: &Stream<_, Vec<i32>> = &vec![vec![5, 6],
//                        vec![7, 8]].to_stream(scope);
// 
//         let trd = &vec![vec![9, 0],
//                        vec![10, 11]].to_stream(scope);
// 
//         let others = vec![fst, snd, trd];
//         let pacts = vec![Pipeline, Pipeline, Pipeline];
// 
//         let stream = fst.nary(others, pacts, "Nary Union", |_cap| {
//                 |inputs, output, notificator| {
//                     inputs.into_iter().for_each(|input| {
//                         input.for_each(|time, data| {
//                             data.drain(..).for_each(|d| {
//                                 output.session(&time).give(d.clone());
//                             });
//                         })
//                     })
//                 }
//             });
// 
// 
//         let names = vec!["a".to_owned(), "b".to_owned()];
//         (stream.capture(), names)
//     });
// 
// 
//     // =================== Print results ===================
//     let raw_data = match stream.recv().unwrap() {
//         Messages(_, res) => res,
//         _ => Vec::new()
//     };
// 
//     column_names.iter().for_each(|name| {
//         print!(" {:?} ", name);
//     });
//     println!("\n{}", "-----".repeat(column_names.len()));
//     raw_data.into_iter().for_each(|tuple| {
//         tuple.into_iter().for_each(|d| {
//             print!("  {:?}  ", d);
//         });
//         println!();
//     });
// }
// 
// fn inner_join_main() {
// 
//     let (data, column_names) = timely::example(|scope| {
//         let lhs_names = vec!["x".into(), "y".into()];
//         let lhs = vec![vec![1, 5],
//                        vec![2, 6]];
// 
//         let rhs_names = vec!["x".into()];
//         let rhs = vec![vec![1],
//                        vec![3]];
// 
//         let lhs_stream = lhs.to_stream(scope);
//         let rhs_stream = rhs.to_stream(scope);
// 
//         let (stream1, stream1_names)
//             = lhs_stream.inner_join(&rhs_stream, &CURR, &CURR, &lhs_names, &rhs_names);
//         
//         // (stream1.capture(), stream1_names)
// 
//         let stream2_names = vec!["x".into(), "y".into()];
//         let stream2 = vec![vec![1, 5],
//                            vec![5, 6]]
//                                .to_stream(scope);
// 
//         let (stream, names) = lhs_stream.anti_join(&stream2, &CURR, &CURR,
//                                                  &stream1_names, &stream2_names);
//         (stream.capture(), names)
//     });
// 
//     // =================== Print results ===================
//     let raw_data = match data.recv().unwrap() {
//         Messages(_, res) => res,
//         _ => Vec::new()
//     };
// 
//     column_names.iter().for_each(|name| {
//         print!(" {:?} ", name);
//     });
//     println!("\n{}", "-----".repeat(column_names.len()));
//     raw_data.into_iter().for_each(|tuple| {
//         tuple.into_iter().for_each(|d| {
//             print!("  {:?}  ", d);
//         });
//         println!();
//     })
// }

fn main_subformulas() {
    let input = "<p(4)?|[0,2]";
    println!("Building syntax tree for {:?}...", input);
    let tree = parse_formula(input);
    
    println!("{:?}", tree);
    
    let graph = build_dependency_graph(&tree);
    
    println!("\nSubformulas:");
    for f in graph.get_all_subformulas() {
        println!("{}", f.to_string());
    }
}

