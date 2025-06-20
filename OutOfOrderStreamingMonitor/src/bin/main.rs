#![allow(dead_code)]

extern crate ooomonitor;
extern crate rand;
extern crate structopt;
extern crate timely;
extern crate nom;

use std::collections::{HashMap};
use std::fs::File;
use std::{io};
use std::io::{BufRead, BufReader, Write};
use std::{println, writeln};
use std::cmp::max;

use ooomonitor::parser::formula_syntax_tree::{Constant};
use ooomonitor::{create_dataflow, Formula, parse_formula};
use std::path::PathBuf;

use structopt::StructOpt;
use timely::dataflow::operators::capture::Event;
use timely::dataflow::operators::capture::Capture;
use timely::dataflow::operators::{Probe, UnorderedInput};
use ooomonitor::types::{OperatorOptions, Valuation, TDataTime, flatten_transmission_ranges};
use ooomonitor::types::TDataTime::{TimePoint};

use ooomonitor::parser::csv_parser::{parse_file_to_segments, parser_extended_wrapper, ParserReturn, Segment};
use ooomonitor::types::FlowControl::{Controlled, Uncontrolled};

#[derive(Debug, StructOpt)]
#[structopt(name = "Timelymon", about = "Timelymon is a First-Order Monitoring tool which transparently supports parallel workers.")]
pub struct ProgArgs {
    /// Policy string. Example: "((ONCE [0, 7] A(x,y)) AND B(y,z)) AND (NOT EVENTUALLY [0, 7] C(z, x))"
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

    /// Duplication: default deduplication (0), or allows for duplicates (1)
    #[structopt(short, long)]
    deduplication: bool,

    /// Batched output: number of outputs grouped together when -o 2 is set
    #[structopt(short, long, default_value = "1")]
    batch_output: usize,

    /// Batched output: number of outputs grouped together when -o 2 is set
    #[structopt(short, long)]
    flow_control_deactivated: bool,

    #[structopt(short, long, default_value = "0")]
    advanced_flow_control_off: usize,
}

fn main() {
    let args = ProgArgs::from_args();
    let mut options = OperatorOptions::new();

    let policy = args.policy;
    let some_path_data = args.file;

    options.set_workers(args.workers);
    options.set_flow_control(if args.flow_control_deactivated {Uncontrolled} else {Controlled});
    options.set_output_file(args.output_file);
    options.set_step(args.step);
    options.set_output_batch(args.batch_output);
    options.set_deduplication(args.deduplication);

    if args.advanced_flow_control_off == 1 {
        options.set_advanced_flow_control(false);
    } else {
        options.set_advanced_flow_control(true);
    }

    let out_put_mode = match args.mode_out_put {
        0 | 1 | 2 => args.mode_out_put,
        _ => {
            println!("Passed output mode is invalid!");
            3
        },
    };
    options.set_output_mode(out_put_mode);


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

    // todo check if formula is monitorable

    let (res, mut tp_to_ts) = if let Some(path_data) = some_path_data {
        let (r, tpts) = execute_from_file(new_policy.clone(), path_data.clone(), options.clone());
        (r, tpts)
    } else {
        let (r, tpts) = execute_from_stdin(new_policy.clone(), options.clone());
        (r, tpts)
    };

    // support multiple output formats
    if !res.is_empty() {
        if let Some(file_name) = options.get_output_file() {
            match File::create(file_name) {
                Ok(mut file) => {
                    //println!("{:?}", res);
                    res.iter().for_each(|(tp, flow)| {
                        //println!("@{tp} {:?}\n\n", flow);
                        let mut out = format!("");
                        flow.iter().for_each(|vals| {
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
                                        _ => {}
                                    }
                                }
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

fn execute_from_stdin(policy: String, options: OperatorOptions) -> (Vec<(usize, Vec<Valuation>)>, HashMap<usize, usize>) {
    let (send, recv) = std::sync::mpsc::channel();
    let send = std::sync::Arc::new(std::sync::Mutex::new(send));

    let (tp_send, tp_recv) = std::sync::mpsc::channel();
    let tp_send = std::sync::Arc::new(std::sync::Mutex::new(tp_send));

    let output_mode = options.get_output_mode();

    let x = timely::execute(timely::Config::process(options.get_workers()), move |worker| {
        let mut threshold = 0;
        let mut tp_to_ts : HashMap<usize, usize> = HashMap::with_capacity(8);
        let send = send.lock().unwrap().clone();
        let tp_send = tp_send.lock().unwrap().clone();
        let (mut input, mut cap, mut time_input, mut time_cap,_probe) = worker.dataflow::<TDataTime, _, _>(|scope| {
            let ((time_input, time_cap), time_stream) = scope.new_unordered_input::<usize>();
            let ((input, input_cap), stream) = scope.new_unordered_input::<Formula>();

            let (_attrs, output) = create_dataflow(parse_formula(&policy), stream, time_stream, options.clone());

            let probe = output.probe();
            output.capture_into(send);

            (input, input_cap, time_input, time_cap, probe)
        });

        if worker.index() == 0 {
            let mut current = 0;
            let mut current_is_set = false;
            let mut send = false;

            for line_res in io::stdin().lines() {
                if let Ok(line) = line_res {
                    match parser_extended_wrapper(&line) {
                        ParserReturn::Data(tp, ts, val) => {
                            if !tp_to_ts.contains_key(&tp) {
                                tp_to_ts.entry(tp).or_insert(ts);
                                send = true;
                            }

                            if current_is_set {
                                if tp == current {
                                    if options.get_step() == 1 {
                                        input.session(cap.delayed(&TimePoint(tp))).give(val);
                                        worker.step();
                                    } else {
                                        input.session(cap.delayed(&TimePoint(tp))).give(val);
                                        threshold += 1;
                                    }
                                } else {
                                    if send {
                                        time_input.session(time_cap.delayed(&TimePoint(tp))).give(ts);
                                        send = false;
                                    }

                                    if options.get_step() == 1 {
                                        input.session(cap.delayed(&TimePoint(tp))).give(val.clone());
                                    }

                                    current = tp;
                                    worker.step();
                                    threshold += 1;
                                    input.session(cap.delayed(&TimePoint(tp))).give(val);
                                }
                            } else {
                                if send {
                                    time_input.session(time_cap.delayed(&TimePoint(current))).give(ts);
                                    send = false;
                                }
                                current = tp;
                                current_is_set = true;

                                if options.get_step() == 1 {
                                    input.session(cap.delayed(&TimePoint(tp))).give(val);
                                    worker.step();
                                } else {
                                    input.session(cap.delayed(&TimePoint(tp))).give(val);
                                    threshold += 1;
                                }
                            }
                        }
                        ParserReturn::Watermark(wm) => {
                            let t = if wm < 0 { 0 } else { wm as usize };
                            cap.downgrade(&TimePoint(t));
                            time_cap.downgrade(&TimePoint(t));
                            worker.step();
                        }
                        ParserReturn::Error(s) => {
                            println!("Parser Error: {}", s);
                        }
                    }
                }

                if threshold >= options.get_step() {
                    worker.step();
                    threshold = 0;
                }
            }
            worker.step();

            if output_mode == 0 {
                for tp_ts in tp_to_ts {
                    let _ = tp_send.send(tp_ts);
                }
            }
        }
    });

    if output_mode == 0 {
        x.unwrap();
        let mut tp_to_ts = HashMap::with_capacity(8);
        for (tp, ts) in tp_recv.iter() {
            tp_to_ts.entry(tp).or_insert(ts);
        }

        let mut tmp_res : HashMap<usize, Vec<Valuation>> = HashMap::new();
        for event in recv {
            if let Event::Messages(_time, data) = event {
                for dat in data {
                    for (val, tps) in dat {
                        for tp in flatten_transmission_ranges(tps) {
                            tmp_res.entry(tp).or_insert_with(|| Vec::new()).push(val.clone());
                        }
                    }
                }
            }
        }

        let res = tmp_res.iter().map(|(tp, val)| (*tp, val.clone())).collect();

        return (res, tp_to_ts.clone());
    }

    return (vec![], HashMap::new());
}

fn execute_from_file(policy: String, path_data: PathBuf, options: OperatorOptions) -> (Vec<(usize, Vec<Valuation>)>, HashMap<usize, usize>) {
    let (send, recv) = std::sync::mpsc::channel();
    let send = std::sync::Arc::new(std::sync::Mutex::new(send));

    let (tp_send, tp_recv) = std::sync::mpsc::channel();
    let tp_send = std::sync::Arc::new(std::sync::Mutex::new(tp_send));
    let output_mode = options.get_output_mode();

    let x = timely::execute(timely::Config::process(options.get_workers()), move |worker| {
        let mut threshold = 0;
        let mut tp_to_ts : HashMap<usize, usize> = HashMap::with_capacity(8);
        let send = send.lock().unwrap().clone();
        let tp_send = tp_send.lock().unwrap().clone();

        let (mut input, mut cap, mut time_input, mut time_cap,_probe) = worker.dataflow::<TDataTime, _, _>(|scope| {
            let ((time_input, time_cap), time_stream) = scope.new_unordered_input::<usize>();
            let ((input, input_cap), stream) = scope.new_unordered_input::<Formula>();

            let (_attrs, output) = create_dataflow(parse_formula(&policy), stream, time_stream, options.clone());

            let probe = output.probe();
            output.capture_into(send);

            (input, input_cap, time_input, time_cap, probe)
        });

        // Send data and step the workers
        if worker.index() == 0 {
            let segments = parse_file_to_segments(path_data.clone());
            let mut max_tp = 0;
            for segs in segments {
                match segs {
                    Segment::Epoch(wm) => {
                        let t = if wm < 0 { 0 } else { wm as usize };
                        time_cap.downgrade(&TimePoint(t));
                        cap.downgrade(&TimePoint(t));
                        worker.step();
                    }
                    Segment::Seg(tp, ts, val) => {
                        if !tp_to_ts.contains_key(&tp) {
                            time_input.session(time_cap.delayed(&TimePoint(tp))).give(ts);
                            tp_to_ts.entry(tp).or_insert(ts);
                        }
                        max_tp = max(max_tp, tp);
                        threshold = threshold + val.len();
                        input.session(cap.delayed(&TimePoint(tp))).give_iterator(val.into_iter());
                        //worker.step();
                    }
                }

                if threshold >= options.get_step() {
                    worker.step();
                    threshold = 0;
                }
            }

            worker.step();

            if output_mode == 0 {
                for tp_ts in tp_to_ts {
                    let _ = tp_send.send(tp_ts);
                }
            }
        }
    });

    if output_mode == 0 {
        x.unwrap();
        let mut tp_to_ts = HashMap::with_capacity(8);
        for (tp, ts) in tp_recv.iter() {
            tp_to_ts.entry(tp).or_insert(ts);
        }
        // Vector holding a tuple (timepoint, vector with data for each timestamp)
        let mut tmp_res : HashMap<usize, Vec<Valuation>> = HashMap::new();
        for event in recv {
            if let Event::Messages(_time, data) = event {
                for dat in data {
                    for (val, tps) in dat {
                        for tp in flatten_transmission_ranges(tps) {
                            tmp_res.entry(tp).or_insert_with(|| Vec::new()).push(val.clone());
                        }
                    }
                }
            }
        }

        let res = tmp_res.iter().map(|(tp, val)| (*tp, val.clone())).collect();
        return (res, tp_to_ts.clone());
    }

    return (vec![], HashMap::new());
}