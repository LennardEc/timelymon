/*use std::fs::File;
use std::io::BufRead;
use std::io::BufReader;

use constants::NUM_WORKERS;
use dataflow_constructor::dataflow_constructor::create_dataflow;
use dependency_graph_generator::dependency_graph_generator::build_dependency_graph;
use parser::parser::parse_formula;

use timely;
use timely::dataflow::operators::Input;
use timely::dataflow::operators::Inspect;
use timely::dataflow::operators::Probe;
use timely::Configuration;

pub fn monitor_start(policy: String, filepath: String) {
    let syntax_tree = parse_formula(&policy);
    eprintln!("Recognised formula: {}...", syntax_tree.to_string());
    let dependency_graph = build_dependency_graph(&syntax_tree);

    timely::execute_from_args(::std::env::args(), move |worker| {
        let (mut input, mut time_input, probe) = worker.dataflow::<usize, _, _>(|scope| {
            let (input, data_stream) = scope.new_input::<String>();
            let (time_input, time_stream) = scope.new_input::<usize>();

            let (attrs, output) =
                create_dataflow(dependency_graph.clone(), data_stream, time_stream);

            let mut prev_tp = -1;
            output.inspect_time(move |time, tuple| {
                print_result(tuple, time.inner, &mut prev_tp);
            });

            (input, time_input, output.probe())
        });

        if let Ok(fi) = File::open(&filepath) {
            let mut file = BufReader::new(&fi);
            let mut prev_tp: i32 = -1;
            for line in file.lines() {
                let (tp, ts, event) = extract_data(line);

                if tp as i32 > prev_tp {
                    time_input.advance_to(tp);
                    input.advance_to(tp);
                    worker.step_while(|| probe.less_than(input.time()));
                    prev_tp = tp as i32;
                }

                time_input.send(ts);
                if worker.index() == 0 {
                    input.send(event.to_string().clone());
                }
            }
        } else {
            println!("Could not open data file.");
        }
    })
    .unwrap();
}

fn print_result<T: ToString>(tuple: &Vec<T>, tp: usize, prev_tp: &mut i32) {
    if tp as i32 > *prev_tp {
        println!("Tp {}: ", tp);
        *prev_tp = tp as i32;
    }

    print!("    ");
    for t in tuple {
        print!("  {}  ", t.to_string());
    }
    println!();
}

fn extract_data(line: Result<String, ::std::io::Error>) -> (usize, usize, String) {
    let mut l = line.unwrap();

    let args: Vec<&str> = l.splitn(3, ' ').collect();
    let tp = args[0].parse::<usize>().unwrap();
    let ts = args[1].parse::<usize>().unwrap();
    let event = args[2].to_owned();

    (tp, ts, event)
}*/

use std::fs::File;
use std::io::BufRead;
use std::io::BufReader;

use constants::NUM_WORKERS;
use dataflow_constructor::dataflow_constructor::create_dataflow;
use dependency_graph_generator::dependency_graph_generator::build_dependency_graph;
use parser::new_parser::parse_formula;

use timely;
use timely::dataflow::operators::Input;
use timely::dataflow::operators::Inspect;
use timely::dataflow::operators::Probe;
use timely::Configuration;

pub fn monitor_start(policy: String, filepath: String) {
    let syntax_tree = parse_formula(&policy);
    eprintln!("Recognised formula: {}...", syntax_tree.to_string());
    let dependency_graph = build_dependency_graph(&syntax_tree);

    timely::execute_from_args(::std::env::args(), move |worker| {
        let (mut input, probe) = worker.dataflow::<usize, _, _>(|scope| {
            let (input, data_stream) = scope.new_input::<(usize, String)>();

            let (attrs, output) =
                create_dataflow(dependency_graph.clone(), data_stream);

            let mut prev_tp = -1;
            output.inspect_time(move |time, tuple| {
                print_result(tuple, time.inner, &mut prev_tp);
            });

            (input, output.probe())
        });

        if let Ok(fi) = File::open(&filepath) {
            let mut file = BufReader::new(&fi);
            let mut prev_tp: i32 = -1;
            for line in file.lines() {
                let (tp, ts, event) = extract_data(line);

                if tp as i32 > prev_tp {
                    //time_input.advance_to(tp);
                    input.advance_to(tp);
                    worker.step_while(|| probe.less_than(input.time()));
                    prev_tp = tp as i32;
                }

                //time_input.send(ts);
                if worker.index() == 0 {
                    input.send((ts, event.to_string().clone()));
                }
            }
        } else {
            println!("Could not open data file.");
        }
    })
    .unwrap();
}

fn print_result<T: ToString>(tuple: &Vec<T>, tp: usize, prev_tp: &mut i32) {
    if tp as i32 > *prev_tp {
        println!("Tp {}: ", tp);
        *prev_tp = tp as i32;
    }

    print!("    ");
    for t in tuple {
        print!("  {}  ", t.to_string());
    }
    println!();
}

fn extract_data(line: Result<String, ::std::io::Error>) -> (usize, usize, String) {
    let mut l = line.unwrap();

    let args: Vec<&str> = l.splitn(3, ' ').collect();
    let tp = args[0].parse::<usize>().unwrap();
    let ts = args[1].parse::<usize>().unwrap();
    let event = args[2].to_owned();

    (tp, ts, event)
}
