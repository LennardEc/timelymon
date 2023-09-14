#![allow(dead_code)]

extern crate mfodl_monitor;
extern crate rand;
extern crate structopt;
extern crate timely;

// use nom::IResult::*;
// use nom::{alphanumeric, digit, IResult};
use std::collections::BTreeMap;
use std::fs::File;
use std::io;
use std::io::Write;
use std::{println, result, writeln};

use mfodl_monitor::dataflow_constructor::dataflow_constructor::FlowValues::{Data, MetaData};
use mfodl_monitor::parser::formula_syntax_tree::Arg;
use mfodl_monitor::{build_dependency_graph, create_dataflow, parse_formula};
use std::path::PathBuf;
use std::time::Instant;
use structopt::StructOpt;
use timely::dataflow::operators::capture::Extract;
use timely::dataflow::operators::capture::{Capture, EventWriter};
use timely::dataflow::operators::{Probe, UnorderedInput};
use timely::progress::nested::product::Product;
use timely::progress::timestamp::RootTimestamp;

use mfodl_monitor::parser::csv_parser::{
    parse_csv_file_to_vec, parse_line_to_triple, parser_extended_wrapper, ParserReturn,
};

// const MODE_VALS: &[&str] = &["order", "out_of_order"];

#[derive(Debug, StructOpt)]
#[structopt(
    name = "Timelymon",
    about = "Timelymon is a First-Order Monitoring tool which transparently supports parallel workers."
)]
pub struct ProgArgs {
    /// Policy string. Example: "((Once [0, 7] A(x,y)) && B(y,z)) && (~Eventually [0, 7] C(z, x))"
    policy: String,

    /// Data set file. Example: data/50K50TS.csv. If not set Timelymon will expect a data stream from stdin
    file: Option<PathBuf>,

    //Number of workers
    #[structopt(short, long, default_value = "1")]
    workers: usize,

    /// Save output to file
    #[structopt(short, long)]
    output_file: Option<String>,
}

fn main() {
    let args = ProgArgs::from_args();

    let policy = args.policy;
    let some_path_data = args.file;
    let num_workers = args.workers;
    let output_file = args.output_file;

    // println!("{} {:?}", policy.clone(), path_data.clone());
    let res = if let Some(path_data) = some_path_data {
        execute_from_file(policy.clone(), path_data.clone(), num_workers)
    } else {
        execute_from_stdin(policy.clone(), num_workers)
    };

    if let Some(file_name) = output_file {
        match File::create(file_name) {
            Ok(mut file) => {
                res.iter().for_each(|(tp, flow)| {
                    writeln!(file, "{}: ", tp);
                    flow.iter().for_each(|d| {
                        let ver = d.1.clone();
                        match ver {
                            Data(true, vals) => {
                                vals.iter().for_each(|val| {
                                    write!(file, "{} ", val);
                                });
                                writeln!(file, "");
                            }
                            _ => (),
                        }
                    });
                    writeln!(file, "");
                });
            }
            Err(e) => println!("Error {:?}", e),
        }
    }
}
fn execute_from_stdin(
    policy: String,
    workers: usize,
) -> Vec<(
    usize,
    Vec<(
        usize,
        mfodl_monitor::dataflow_constructor::dataflow_constructor::FlowValues,
    )>,
)> {
    let (send, recv) = ::std::sync::mpsc::channel();
    let send = ::std::sync::Arc::new(::std::sync::Mutex::new(send));

    let graph = build_dependency_graph(&parse_formula(&policy));
    timely::execute(timely::Configuration::Process(workers), move |worker| {
        let mut threshold = 0;
        let send = send.lock().unwrap().clone();
        let (mut input, mut cap, probe) = worker.dataflow::<usize, _, _>(|scope| {
            let ((input, input_cap), stream) = scope.new_unordered_input::<(usize, String)>();

            let (_attrs, output) = create_dataflow(graph.clone(), stream);

            let probe = output.probe();
            output.capture_into(send);

            (input, input_cap, probe)
        });

        if worker.index() == 0 {
            let lines = io::stdin().lines();

            for line in lines {
                let l = line.unwrap();
                let result = parser_extended_wrapper(l);
                match result {
                    ParserReturn::Data(tp, ts, valuation) => {
                        threshold = threshold + 1;

                        input
                            .session(cap.delayed(&RootTimestamp::new(tp)))
                            .give((ts, valuation.to_string()));
                    }
                    ParserReturn::Watermark(wm) => {
                        let t = if wm < 0 { 0 } else { wm as usize };
                        cap = cap.delayed(&RootTimestamp::new(t));
                        while probe.less_than(&RootTimestamp::new(t)) {
                            worker.step();
                        }
                    }
                    ParserReturn::Error(_) => {}
                }

                if threshold == 1000 {
                    worker.step();
                }
            }

            let new_prod = Product::new(cap.outer, 1000);
            input
                .session(cap.delayed(&new_prod))
                .give((10000000, "<eos>".parse().unwrap()));

            // worker.step();
        }

        // eprintln!(
        //     "Time elapsed for computation: {:?}",
        //     start_computation.elapsed()
        // );
    })
    .unwrap();

    // Vector holding a tuple (timepoint, vector with data for each timestamp)
    let res: Vec<_> = recv
        .extract()
        .iter()
        .cloned()
        .map(|(time, tuples)| (time.inner, tuples))
        .collect();

    return res;
}

fn execute_from_file(
    policy: String,
    path_data: PathBuf,
    workers: usize,
) -> Vec<(
    usize,
    Vec<(
        usize,
        mfodl_monitor::dataflow_constructor::dataflow_constructor::FlowValues,
    )>,
)> {
    let start = Instant::now();

    let result = parse_csv_file_to_vec(path_data.clone());

    let mut times = Vec::new();
    let mut datas = Vec::new();

    result.iter().for_each(|((tp, ts), tuples)| {
        times.push((*tp, *ts));
        datas.push(tuples.clone());
    });

    println!("Time elapsed preparation is: {:?}", start.elapsed());

    let _start_overhead = Instant::now();
    let (send, recv) = ::std::sync::mpsc::channel();
    let send = ::std::sync::Arc::new(::std::sync::Mutex::new(send));

    let input_data: Vec<Vec<String>> = datas
        .into_iter()
        .map(|data| data.into_iter().collect())
        .collect();

    let graph = build_dependency_graph(&parse_formula(&policy));
    let time_execute = Instant::now();
    timely::execute(timely::Configuration::Process(workers), move |worker| {
        let send = send.lock().unwrap().clone();
        let (mut input, cap, probe) = worker.dataflow::<usize, _, _>(|scope| {
            let ((input, input_cap), stream) = scope.new_unordered_input::<(usize, String)>();

            let (_attrs, output) = create_dataflow(graph.clone(), stream);

            let probe = output.probe();
            output.capture_into(send);

            (input, input_cap, probe)
        });

        // eprintln!("Time elapsed for overhead: {:?}", start_overhead.elapsed());
        let _start_computation = Instant::now();

        // Send data and step the workers
        if worker.index() == 0 {
            for round in 0usize..times.len() {
                let next_epoch = times[round].0;
                let new_prod = Product::new(cap.outer, next_epoch);

                let data = input_data.get(round).unwrap_or(&Vec::new()).clone();

                let mut send_data = Vec::new();
                for d in data {
                    send_data.push((times[round].1, d));
                }

                input
                    .session(cap.delayed(&new_prod))
                    .give_iterator(send_data.into_iter());
                worker.step();
            }
            let new_prod = Product::new(cap.outer, times.len());
            input
                .session(cap.delayed(&new_prod))
                .give((10000000, "<eos>".parse().unwrap()));
            worker.step();
        }

        // eprintln!(
        //     "Time elapsed for computation: {:?}",
        //     start_computation.elapsed()
        // );
    })
    .unwrap();
    println!("Time execute block: {:?}", time_execute.elapsed());

    // Vector holding a tuple (timepoint, vector with data for each timestamp)
    let res: Vec<_> = recv
        .extract()
        .iter()
        .cloned()
        .map(|(time, tuples)| (time.inner, tuples))
        .collect();

    return res;
}

fn verify_results(
    actual: BTreeMap<(usize, usize), Vec<Vec<Arg>>>,
    expected: BTreeMap<(usize, usize), Vec<Vec<Arg>>>,
) -> bool {
    if actual.len() != expected.len() {
        println!(
            "Unequal length actual {} != expected {}",
            actual.len(),
            expected.len()
        );
        return false;
    }

    for (key, values) in actual {
        if let Some(exp_values) = expected.get(&key) {
            if values.len() != exp_values.len() {
                println!(
                    "Unequal number of records at Keys: ({}, {})   actual {} != expected {}",
                    key.0.clone(),
                    key.1.clone(),
                    values.len(),
                    exp_values.len()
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
    true
}

fn print_operator_result(res: BTreeMap<(usize, usize), Vec<Vec<Arg>>>) {
    res.iter().for_each(|((time, ts), tuples)| {
        println!("Tp {}: ", time);
        for tuple in tuples {
            print!("    ");
            print!("TS {}:", ts);
            for v_ in tuple {
                print!(" {}  ", v_)
            }
            println!();
        }
    });
}
