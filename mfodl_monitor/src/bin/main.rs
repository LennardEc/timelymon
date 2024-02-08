#![allow(dead_code)]

extern crate mfodl_monitor;
extern crate rand;
extern crate structopt;
extern crate timely;

use std::collections::{BTreeMap, HashMap};
use std::fs::File;
use std::io;
use std::io::{BufRead, BufReader, Write};
use std::{println, writeln};
use std::cmp::max;

use mfodl_monitor::dataflow_constructor::types::FlowValues::{Data};
use mfodl_monitor::parser::formula_syntax_tree::{Arg, Constant};
use mfodl_monitor::{create_dataflow, parse_formula};
use std::path::PathBuf;

use structopt::StructOpt;
use timely::dataflow::operators::capture::Extract;
use timely::dataflow::operators::capture::Capture;
use timely::dataflow::operators::{Probe, UnorderedInput};
use mfodl_monitor::dataflow_constructor::types::TimeFlowValues;
use mfodl_monitor::dataflow_constructor::types::TimeFlowValues::Timestamp;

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

    let mut tp_to_ts : HashMap<usize, usize> = HashMap::with_capacity(8);

    // println!("{} {:?}", policy.clone(), path_data.clone());
    let res = if let Some(path_data) = some_path_data {
        let (r, tpts) = execute_from_file(new_policy.clone(), path_data.clone(), num_workers, step, out_put_mode, dedup);
        tp_to_ts = tpts;
        r
    } else {
        let (r, tpts) = execute_from_stdin(new_policy.clone(), num_workers, step, out_put_mode, dedup);
        tp_to_ts = tpts;
        r
    };

    // support multiple output formats
    if !res.is_empty() {
        if let Some(file_name) = output_file {
            match File::create(file_name) {
                Ok(mut file) => {
                    //println!("{:?}", res);
                    res.iter().for_each(|(tp, flow)| {
                        //println!("@{tp} {:?}\n\n", flow);
                        let mut out = format!("");
                        flow.iter().for_each(|d| {
                            let ver = d.clone();
                            match ver {
                                Data(true, vals) => {
                                    if !vals.is_empty() {
                                        if vals.len() == 1 {
                                            match vals[0] {
                                                Constant::Int(x) => {
                                                    out += &format!(" ({:?}) ", x);
                                                }
                                                _ => {}
                                            }
                                        } else if vals.len() == 2 {
                                            match vals[0] {
                                                Constant::Int(x) => {
                                                    match vals[1] {
                                                        Constant::Int(y) => {
                                                            out += &format!(" ({:?},{:?}) ", x, y);
                                                        }
                                                        _ => {}
                                                    }
                                                }
                                                _ => {}
                                            }
                                        } else {
                                            out += "(";
                                            for v in 0..vals.len()-1 {
                                                match vals[v] {
                                                    Constant::Int(x) => {
                                                        out += &format!("{:?},", x)
                                                    }
                                                    _ => {}
                                                }
                                            }
                                            match vals[vals.len()-1] {
                                                Constant::Int(x) => {
                                                    out += &format!("{:?})", x);
                                                }
                                                Constant::Str(_) => {}
                                            }

                                        }
                                    }
                                }
                                _ => (),
                            }
                        });
                        let ts = *tp_to_ts.entry(*tp).or_default();
                        match writeln!(file, "@{ts} (time point {tp}): {}", out) {
                            Err(err) => println!("Error writing: {}", err),
                            _ => (),
                        };
                    });
                }
                Err(e) => println!("Error {:?}", e),
            }
        }
    }
}

fn execute_from_stdin(policy: String, workers: usize, step: usize, out: i32, dedup: bool, ) -> (Vec<(usize, Vec<mfodl_monitor::dataflow_constructor::types::FlowValues>)>, HashMap<usize, usize>) {
    let (send, recv) = std::sync::mpsc::channel();
    let send = std::sync::Arc::new(std::sync::Mutex::new(send));

    let (tp_send, tp_recv) = std::sync::mpsc::channel();
    let tp_send = std::sync::Arc::new(std::sync::Mutex::new(tp_send));

    timely::execute(timely::Config::process(workers), move |worker| {
        let mut threshold = 0;
        let mut tp_to_ts : HashMap<usize, usize> = HashMap::with_capacity(8);
        let send = send.lock().unwrap().clone();
        let tp_send = tp_send.lock().unwrap().clone();
        let (mut input, mut cap, mut time_input, mut time_cap,_probe) = worker.dataflow::<usize, _, _>(|scope| {
            let ((time_input, time_cap), time_stream) = scope.new_unordered_input::<TimeFlowValues>();
            let ((input, input_cap), stream) = scope.new_unordered_input::<String>();

            let (_attrs, output) = create_dataflow(parse_formula(&policy), stream, time_stream, out, dedup);

            let probe = output.probe();
            output.capture_into(send);

            (input, input_cap, time_input, time_cap, probe)
        });

        if worker.index() == 0 {
            let mut current = 0;
            let mut current_is_set = false;

            let mut current_segment = Vec::with_capacity(step);
            for line in io::stdin().lines() {
                match parser_extended_wrapper(line.unwrap()) {
                    ParserReturn::Data(tp, ts, val) => {
                        tp_to_ts.entry(tp).or_insert(ts);
                        if current_is_set {
                            if tp == current {
                                if step == 1 {
                                    input.session(cap.delayed(&tp)).give(val.to_string());
                                    worker.step();
                                } else {
                                    current_segment.push(val.to_string())
                                }
                            } else {
                                time_input.session(time_cap.delayed(&tp)).give(Timestamp(ts));
                                threshold = threshold + current_segment.len();

                                if step == 1 {
                                    input.session(cap.delayed(&tp)).give(val.to_string());
                                } else {
                                    input.session(cap.delayed(&tp)).give_iterator(current_segment.clone().into_iter());
                                }

                                current_segment.clear();
                                current = tp;
                                current_segment.push(val.to_string());
                                worker.step();
                            }
                        } else {
                            current = tp;
                            current_is_set = true;
                            time_input.session(time_cap.delayed(&current)).give(Timestamp(ts));

                            if step == 1 {
                                input.session(cap.delayed(&tp)).give(val.to_string());
                                worker.step();
                            } else {
                                current_segment.push(val.to_string())
                            }
                        }
                    }
                    ParserReturn::Watermark(wm) => {
                        threshold = threshold + current_segment.len();
                        input.session(cap.delayed(&current)).give_iterator(current_segment.clone().into_iter());
                        let t = if wm < 0 { 0 } else { wm as usize };
                        cap.downgrade(&t);
                        time_cap.downgrade(&t);
                        worker.step();
                        current_segment.clear();
                    }
                    ParserReturn::Error(s) => {
                        println!("Parser Error: {}", s);
                    }
                }

                if threshold >= step {
                    worker.step();
                    threshold = 0;
                }
            }

            let new_prod = current+1;
            time_input.session(cap.delayed(&new_prod)).give(TimeFlowValues::EOS);
            input.session(cap.delayed(&new_prod)).give("<eos>".parse().unwrap());

            for tp_ts in tp_to_ts {
                let _ = tp_send.send(tp_ts);
            }
        }
    }).unwrap();

    if out == 0 {
        let mut tp_to_ts = HashMap::with_capacity(8);
        for (tp, ts) in tp_recv.iter() {
            tp_to_ts.entry(tp).or_insert(ts);
            println!("{:?} {:?}", tp, ts);
        }

        let res: Vec<_> = recv
            .extract()
            .iter()
            .cloned()
            .map(|(time, tuples)| (time, tuples))
            .collect();
        return (res, tp_to_ts.clone());
    }

    return (vec![], HashMap::new());
}

fn execute_from_file(policy: String, path_data: PathBuf, workers: usize, step: usize, out: i32, dedup: bool, ) -> (Vec<(usize, Vec<mfodl_monitor::dataflow_constructor::types::FlowValues>)>, HashMap<usize, usize>) {
    let (send, recv) = std::sync::mpsc::channel();
    let send = std::sync::Arc::new(std::sync::Mutex::new(send));

    let (tp_send, tp_recv) = std::sync::mpsc::channel();
    let tp_send = std::sync::Arc::new(std::sync::Mutex::new(tp_send));

    timely::execute(timely::Config::process(workers), move |worker| {
        let mut threshold = 0;
        let mut tp_to_ts : HashMap<usize, usize> = HashMap::with_capacity(8);
        let send = send.lock().unwrap().clone();
        let tp_send = tp_send.lock().unwrap().clone();

        let (mut input, mut cap, mut time_input, mut time_cap,_probe) = worker.dataflow::<usize, _, _>(|scope| {
            let ((time_input, time_cap), time_stream) = scope.new_unordered_input::<TimeFlowValues>();
            let ((input, input_cap), stream) = scope.new_unordered_input::<String>();

            let (_attrs, output) = create_dataflow(parse_formula(&policy), stream, time_stream, out, dedup);

            let probe = output.probe();
            output.capture_into(send);

            (input, input_cap, time_input, time_cap, probe)
        });

        // Send data and step the workers
        if worker.index() == 0 {
            let segments = parse_file_to_segments(path_data.clone());
            let mut max_wm = 0;
            let mut max_tp = 0;
            for segs in segments {
                match segs {
                    Segment::Epoch(wm) => {
                        let t = if wm < 0 { 0 } else { wm as usize };
                        time_cap.downgrade(&t);
                        cap.downgrade(&t);
                        worker.step();
                        max_wm = t;
                    }
                    Segment::Seg(tp, ts, val) => {
                        tp_to_ts.entry(tp).or_insert(ts);
                        max_tp = max(max_tp, tp);
                        time_input.session(time_cap.delayed(&tp)).give(Timestamp(ts));
                        threshold = threshold + val.len();
                        input.session(cap.delayed(&tp)).give_iterator(val.into_iter());
                        worker.step();
                    }
                }

                if threshold >= step {
                    worker.step();
                    threshold = 0;
                }
            }

            let new_prod = max(max_tp, max_wm) + 1;
            time_input.session(cap.delayed(&new_prod)).give(TimeFlowValues::EOS);
            input.session(cap.delayed(&new_prod)).give("<eos>".parse().unwrap());
            worker.step();

            for tp_ts in tp_to_ts {
                let _ = tp_send.send(tp_ts);
            }
        }
    }).unwrap();

    if out == 0 {
        let mut tp_to_ts = HashMap::with_capacity(8);
        for (tp, ts) in tp_recv.iter() {
            tp_to_ts.entry(tp).or_insert(ts);
            println!("{:?} {:?}", tp, ts);
        }
        // Vector holding a tuple (timepoint, vector with data for each timestamp)
        let res: Vec<_> = recv
            .extract()
            .iter()
            .cloned()
            .map(|(time, tuples)| (time, tuples))
            .collect();
        return (res, tp_to_ts.clone());
    }

    return (vec![], HashMap::new());
}

fn verify_results(
    actual: BTreeMap<usize, Vec<Vec<Arg>>>,
    expected: BTreeMap<usize, Vec<Vec<Arg>>>,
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
                    "Unequal number of records at Keys: ({})   actual {} != expected {}",
                    key,
                    values.len(),
                    exp_values.len()
                );
                return false;
            }

            for i in 0..values.len() {
                let act_val = values[i].clone();
                let exp_val = exp_values[i].clone();

                if act_val != exp_val {
                    println!(
                        "Value miss match at Keys: ({}) and index {}",
                        key,
                        i
                    );
                    return false;
                }
            }
        } else {
            println!("Miss matching Keys: ({})", key);
            return false;
        }
    }
    println!("Results Verified succesfully");
    true
}

fn print_operator_result(res: BTreeMap<usize, Vec<Vec<Arg>>>) {
    res.iter().for_each(|(time, tuples)| {
        println!("Tp {}: ", time);
        for tuple in tuples {
            print!("    ");
            for v_ in tuple {
                print!(" {}  ", v_)
            }
            println!();
        }
    });
}
