#[macro_use]

extern crate text_io;
extern crate parser;
extern crate timely;

use std::io;
use std::io::Write;
use std::collections::HashSet;
use parser::*;
use parser::dependency_graph::DependencyGraph;
use parser::TS;
use parser::EvaluationPlanHolder;
use parser::Expr;
use parser::Formula::*;
use parser::Expr::*;
use parser::monitor::Monitor;
use parser::types::Formula;
use std::io::BufReader;
use std::io::BufRead;
use std::fs::File;
use timely::dataflow::operators::Input;
use timely::dataflow::operators::Capture;
use timely::dataflow::operators::ToStream;
use timely::dataflow::operators::capture::Event::Messages;
use timely::dataflow::Stream;
use timely::dataflow::channels::pact::Pipeline;
use timely::dataflow::InputHandle;
use parser::operators::Join;
use timely::dataflow::operators::capture::Extract;
use timely::dataflow::operators::Inspect;
use timely::progress::nested::product::Product;
use timely::progress::timestamp::RootTimestamp;
use timely::dataflow::operators::Probe;

/// This is intended to run an interactive prompt for the MFODL parser. 
/// Writing 'q' exits the prompt.
/// Writing anything else will try to parse it as an MFODL formula and give a result:
///  - The parsed syntax tree, if the formula is correct,
///  - ErrorFormula, otherwise.
fn main() {
    println!("Please enter your query:");
    loop {
        print!("> ");

        // Need to flush because otherwise the commands get buffered and the '>'
        // is not printed until after the user has typed in his input.
        match io::stdout().flush() {
            std::result::Result::Ok(_) => {
                let mut l: String = read!("{}\n");
                
                let mut args: Vec<&str> = l.splitn(2, ' ').collect();
                let command: &str = args.get(0).unwrap();

                if !is_command(command) {
                    let formula_string = args.join("");
                    println!("{}", parse_formula(&formula_string));
                    continue;
                }
               
                if command == "q" {
                    return;
                }
                
                let f = parse_formula(&args.get(1).unwrap_or(&&command.clone()[..]));
                println!("{}", f.to_string());

                match &command[..] {
                    "q" => return,
                    "subf" => {
                        let graph = build_dependency_graph(&f);
                        println!("\nSubformulas:");
                        
                        for f in graph.get_all_subformulas() {
                            println!("{}", f.to_string());
                        }
                    },
                    "graph" => {
                        let graph = build_dependency_graph(&f);
                        
                        println!("\nGraph:\n");
                        println!("{}", graph.to_string());
                    },
                    "allplans" => {
                        let mut fs = vec![f.clone()];
                        let holder = EvaluationPlanHolder::init(fs);
                        let plans = holder.get_all_plans_for_formula(&f);
                       
                        println!("\nAll evaluation plans: \n");
                        plans.into_iter().for_each(|(ts, expr)| {
                            println!("{:?}: {:?}", ts.to_string(), expr.to_string());
                        })
                    
                    },
                    "monitor" => {
                        let (send, recv) = ::std::sync::mpsc::channel();
                        let send = std::sync::Arc::new(std::sync::Mutex::new(send));
    
                        timely::execute_from_args(std::env::args().skip(1), move |worker| {
                            let send = send.lock().unwrap().clone();
                            
                            let (mut input, mut time_input, probe)
                                        = worker.dataflow::<usize,_,_>(|scope| {
                                let (input, stream) = scope.new_input::<String>();
                                let (time_input, time_stream) = scope.new_input::<usize>();
                                
                                let (attrs, output) = Monitor::init(stream,
                                                                    time_stream,
                                                                    f.to_string());
                                
                                output.capture_into(send);
                                (input, time_input, output.probe())
                            });
                           
                            if let Ok(fi) = File::open("./data/one_hour") {
                                println!("Opened file");
                                let mut file = BufReader::new(&fi);
                                for line in file.lines() {
                                    let mut l = line.unwrap();
                                    let args: Vec<&str> = l.splitn(3, ' ').collect();  
                                    let tp = args[0].parse::<usize>().unwrap();
                                    let ts = args[1].parse::<usize>().unwrap();

                                    time_input.advance_to(tp);
                                    time_input.send(ts);
                                    input.advance_to(tp);
                                    worker.step_while(|| probe.less_than(input.time()));
                                    
                                    input.send(args[2].to_string().clone());
                                }
                            } else {
                                println!("Could not open data file.");
                            }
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
                    _ => ()
                }
            },
            std::result::Result::Err(_) => {println!("Something went wrong. Retrying...");}
    
        }
    }
}

fn is_command(s: &str) -> bool {
    match s {
        "q" | "subf" | "graph" | "monitor" | "allplans" => true,
        _ => false
    }
}
