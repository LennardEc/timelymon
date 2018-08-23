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
pub use evaluation_plan_generator::generate_temporal_evaluation_plans;
pub use evaluation_plan_generator::generate_boolean_evaluation_plan;
use timely::dataflow::operators::Capture;
use monitor::Monitor;
use types::Arg;
use timely::dataflow::operators::Input;
use timely::dataflow::operators::capture::Extract;
use timely::dataflow::operators::Probe;

pub fn main() {
    dataflow_main();
}

pub fn dataflow_main() {
        let data = [["p(3)", "q(3)"],
                    ["p(5)", "q(6)"],
                    ["p(7)", "q(8)"]];

        let times = vec![(0, 0), (1, 1), (2, 2), (3, 3)];

        let policy = "<p(x)?.@.@|".to_string();

        let expected = [(2, [[3]])];

    
        let datas: Vec<Vec<&str>> =
            data.into_iter().map(|events| {
                events.into_iter().map(|event| event.clone()).collect()
            }).collect();
        
        let expected: Vec<(usize, Vec<Vec<Arg>>)> =
            expected.into_iter().map(|(tp, tp_data)| {
                let tuples = tp_data.into_iter().map(|tuple| {
                    tuple.into_iter().map(|arg| Arg::Int(arg.clone())).collect()
                }).collect();
                (tp.clone() as usize, tuples)
            }).collect();
    
        let (send, recv) = ::std::sync::mpsc::channel();
        let send = ::std::sync::Arc::new(::std::sync::Mutex::new(send));

        let input_data: Vec<Vec<String>> = datas.clone().into_iter().map(|data| {
            data.into_iter().map(|d| d.to_string()).collect()
        }).collect();
        
        timely::execute(timely::Configuration::Process(8), move |worker| {
            let send = send.lock().unwrap().clone();

            let (mut input, mut time_input, probe) =
                worker.dataflow::<usize,_,_>(|scope| {

               let (input, stream) = scope.new_input::<String>();
               let (time_input, time_stream) = scope.new_input::<usize>();
           
               let (attrs, output) = Monitor::init(stream,
                                                   time_stream,
                                                   policy.clone());

               let probe = output.probe();
               output.capture_into(send);

               (input, time_input, probe)
            });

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

        actual_res.iter().for_each(|(time, tuples)| {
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

