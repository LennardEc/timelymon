#![allow(dead_code)]

extern crate mfodl_monitor;
extern crate rand;
extern crate structopt;
extern crate timely;

use std::collections::BTreeMap;
use std::fs::File;
use std::io;
use std::io::{BufRead, BufReader, Write};
use std::{println, writeln};

use mfodl_monitor::dataflow_constructor::dataflow_constructor::FlowValues::{Data};
use mfodl_monitor::parser::formula_syntax_tree::Arg;
use mfodl_monitor::{build_dependency_graph, create_dataflow, parse_formula};
use std::path::PathBuf;
use std::time::Instant;

use structopt::StructOpt;
use timely::dataflow::operators::capture::Extract;
use timely::dataflow::operators::capture::{Capture};
use timely::dataflow::operators::{Probe, UnorderedInput};
use timely::progress::nested::product::Product;
use timely::progress::timestamp::RootTimestamp;

use mfodl_monitor::parser::csv_parser::{parse_file_to_segments, parser_extended_wrapper, ParserReturn, Segment};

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

    ///Number of workers
    #[structopt(short, long, default_value = "1")]
    workers: usize,

    /// Save output to file
    #[structopt(short, long)]
    output_file: Option<String>,

    /// write to file (0), print to stdin (1) or disregard input (2)
    #[structopt(short, long, default_value = "0")]
    mode_out_put: usize,

    /// Step size of workers
    #[structopt(short, long, default_value = "1000")]
    step: usize,

    // Duplication: default deduplication (0), or allows for duplicates (1)
    #[structopt(short, long)]
    deduplication: bool,
}

fn main() {
    let args = ProgArgs::from_args();

    let policy = args.policy;
    let some_path_data = args.file;
    let num_workers = args.workers;
    let output_file = args.output_file;
    let out_put_options = args.mode_out_put;
    let step = args.step;
    let dedup = args.deduplication;

    let out_put_mode = match out_put_options {
            0 => 0,
            1 => 1,
            _ => 2,
    };

    // Check if policy is a file
    let new_policy = if let Ok(f) = File::open(policy.clone()) {
        let mut res = "".to_string();
        for line in BufReader::new(&f).lines() {
            res = res + &*line.unwrap()
        }
        res.to_string()
    }else {
        policy
    };

    // println!("{} {:?}", policy.clone(), path_data.clone());
    let res = if let Some(path_data) = some_path_data {
        execute_from_file(new_policy.clone(), path_data.clone(), num_workers, step, out_put_mode, dedup)
    } else {
        execute_from_stdin(new_policy.clone(), num_workers, step, out_put_mode, dedup)
    };

    if let Some(file_name) = output_file {
        match File::create(file_name) {
            Ok(mut file) => {
                res.iter().for_each(|(tp, flow)| {
                    match writeln!(file, "{}: ", tp) {
                        Err(err) => println!("Error writing: {}", err),
                        _ => (),
                    }
                    flow.iter().for_each(|d| {
                        let ver = d.1.clone();
                        match ver {
                            Data(true, vals) => {
                                vals.iter().for_each(|val| {
                                    match write!(file, "{} ", val) {
                                        Err(err) => println!("Error writing: {}", err),
                                        _ => (),
                                    };
                                });
                                match writeln!(file, "") {
                                    Err(err) => println!("Error writing: {}", err),
                                    _ => (),
                                };
                            }
                            _ => (),
                        }
                    });
                    match writeln!(file, "") {
                        Err(err) => println!("Error writing: {}", err),
                        _ => (),
                    };
                });
            }
            Err(e) => println!("Error {:?}", e),
        }
    }
}

fn execute_from_stdin(
    policy: String,
    workers: usize,
    step: usize,
    out: i32,
    dedup: bool,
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
        let (mut input, mut cap, _probe) = worker.dataflow::<usize, _, _>(|scope| {
            let ((input, input_cap), stream) = scope.new_unordered_input::<(usize, String)>();

            let (_attrs, output) = create_dataflow(graph.clone(), stream, out, dedup);

            let probe = output.probe();
            output.capture_into(send);

            (input, input_cap, probe)
        });

        if worker.index() == 0 {
            let mut current = 0;
            let mut current_is_set = false;

            let mut current_segment = Vec::with_capacity(step);
            for line in io::stdin().lines() {
                match parser_extended_wrapper(line.unwrap()) {
                    ParserReturn::Data(tp, ts, val) => {
                        if current_is_set {
                            if tp == current {
                                current_segment.push((ts, val.to_string()))
                            } else {
                                threshold = threshold + current_segment.len();
                                input
                                    .session(cap.delayed(&RootTimestamp::new(current)))
                                    .give_iterator(current_segment.clone().into_iter());

                                current_segment.clear();
                                current = tp;
                                current_segment.push((ts, val.to_string()))
                            }
                        } else {
                            current = tp;
                            current_is_set = true;
                            current_segment.push((ts, val.to_string()))
                        }
                    }
                    ParserReturn::Watermark(wm) => {
                        threshold = threshold + current_segment.len();
                        input
                            .session(cap.delayed(&RootTimestamp::new(current)))
                            .give_iterator(current_segment.clone().into_iter());

                        let t = if wm < 0 { 0 } else { wm as usize };
                        cap = cap.delayed(&RootTimestamp::new(t));
                        worker.step();
                        current_segment.clear();
                    }
                    _ => {}
                }

                if threshold >= step {
                    worker.step();
                    threshold = 0;
                }
            }

            let new_prod = Product::new(cap.outer, current+111);
            input
                .session(cap.delayed(&new_prod))
                .give((10000000, "<eos>".parse().unwrap()));
        }
    })
    .unwrap();

    if out == 0 {
        // Vector holding a tuple (timepoint, vector with data for each timestamp)
        let res: Vec<_> = recv
            .extract()
            .iter()
            .cloned()
            .map(|(time, tuples)| (time.inner, tuples))
            .collect();
        return res;
    }

    return vec![];
}

fn execute_from_file(
    policy: String,
    path_data: PathBuf,
    workers: usize,
    step: usize,
    out: i32,
    dedup: bool,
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
        //let mut counter = 0;
        let send = send.lock().unwrap().clone();
        let (mut input, mut cap, _probe) = worker.dataflow::<usize, _, _>(|scope| {
            let ((input, input_cap), stream) = scope.new_unordered_input::<(usize, String)>();

            let (_attrs, output) = create_dataflow(graph.clone(), stream, out, dedup);

            let probe = output.probe();
            output.capture_into(send);

            (input, input_cap, probe)
        });

        // Send data and step the workers
        if worker.index() == 0 {
            //println!("Start parsing");
            //let now = Instant::now();
            let segments = parse_file_to_segments(path_data.clone());
            //println!("finished parsing {}", now.elapsed().as_secs());
            let mut max_wm = 0;
            for segs in segments {
                match segs {
                    Segment::Epoch(wm) => {
                        let t = if wm < 0 { 0 } else { wm as usize };
                        cap = cap.delayed(&RootTimestamp::new(t));
                        worker.step();
                        max_wm = t
                    }
                    Segment::Seg(tp, val) => {
                        threshold = threshold + val.len();
                        input
                            .session(cap.delayed(&RootTimestamp::new(tp)))
                            .give_iterator(val.into_iter());
                        worker.step();
                    }
                }

                if threshold >= step {
                    worker.step();
                    threshold = 0;
                }
            }

            let new_prod = Product::new(cap.outer, max_wm);
            input
                .session(cap.delayed(&new_prod))
                .give((usize::MAX, "<eos>".parse().unwrap()));
            worker.step();
        }
    })
    .unwrap();

    if out == 0 {
        // Vector holding a tuple (timepoint, vector with data for each timestamp)
        let res: Vec<_> = recv
            .extract()
            .iter()
            .cloned()
            .map(|(time, tuples)| (time.inner, tuples))
            .collect();
        return res;
    }

    return vec![];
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
