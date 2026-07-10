#![allow(dead_code)]

extern crate nom;
extern crate ooomonitor;
extern crate rand;
extern crate structopt;
extern crate timely;

use std::collections::HashMap;
use std::fs::File;
use std::io;
use std::io::{BufWriter, Read, Write};
use std::println;

use ooomonitor::dataflow_constructor::evaluation_plan_generator::variable_ordering;
use ooomonitor::operators::support::support_operators::format_record_ref;
use ooomonitor::types::TDataTime::TimePoint;
use ooomonitor::types::{flatten_transmission_ranges, OperatorOptions, TDataTime, Valuation};
use ooomonitor::{create_dataflow, generate_evaluation_plan, parse_formula, Formula};
use rand::RngExt;
use std::path::PathBuf;
use structopt::StructOpt;
use timely::dataflow::operators::capture::Capture;
use timely::dataflow::operators::capture::Event;
use timely::dataflow::operators::vec::UnorderedInput;
use timely::dataflow::operators::Probe;

use ooomonitor::parser::csv_parser::{
    parse_file_to_segments, parser_extended_wrapper, ParserReturn, Segment,
};

#[derive(Debug, StructOpt)]
#[structopt(
    name = "Timelymon",
    about = "Timelymon is a First-Order Monitoring tool which transparently supports parallel workers."
)]
pub struct ProgArgs {
    /// Policy string. Example: "((ONCE [0, 7] A(x,y)) AND B(y,z)) AND (NOT EVENTUALLY [0, 7] C(z, x))"
    policy: String,

    /// Data set file. Example: data/50K50TS.csv. If not set TimelyMon will expect a data stream from stdin
    file: Option<PathBuf>,

    ///Number of parallel worker
    #[structopt(short = "w", long, default_value = "1")]
    workers: usize,

    /// check the formula and return
    #[structopt(short, long)]
    check: bool,

    ///Signature file
    #[structopt(short = "sig", long)]
    sig_file: Option<String>,

    /// Save output to file
    #[structopt(short = "o", long)]
    output_file: Option<String>,

    /// write to file (0), print to stdin (1), batched print to stdin (2) or disregard input (3)
    #[structopt(short, long, default_value = "0")]
    mode_out_put: usize,

    /// Number of events that cause a computation step
    #[structopt(short = "S", long, default_value = "1000")]
    step: usize,

    /// Batched output: number of outputs grouped together when -o 2 is set
    #[structopt(short = "b", long, default_value = "1")]
    batch_output: usize,

    /// initial clean up threshold Future
    #[structopt(long, default_value = "0.1")]
    future_temporal_clean_up: f64,

    /// initial clean up threshold Past
    #[structopt(long, default_value = "0.1")]
    past_temporal_clean_up: f64,

    /// initial clean up threshold Relational
    #[structopt(long, default_value = "0.1")]
    relational_clean_up: f64,

    /// dynamic update of the clean-up threshold
    #[structopt(long = "clean-up-step", default_value = "0.025")]
    clean_up_step: f64,

    /// inject latency markers (online experiments only)
    #[structopt(short, long)]
    latency_marker: bool,

    #[structopt(short = "B", long)]
    batch_delimiter: Option<String>,

    #[structopt(short = "ts-samples", long)]
    tssamples: Option<usize>,
}

fn main() {
    let args = ProgArgs::from_args();
    let mut options = OperatorOptions::new();

    let policy = args.policy;
    let some_path_data = args.file;
    let sig_file = args.sig_file;

    options.set_signature_file(sig_file);
    options.set_workers(args.workers);
    options.set_output_file(args.output_file);
    options.set_step(args.step);
    options.set_output_batch(args.batch_output);
    options.set_samples(args.tssamples);

    match args.batch_delimiter {
        None => options.set_batch_delimiter("#".to_string()),
        Some(delimiter) => options.set_batch_delimiter(delimiter),
    }

    options.set_future_temporal_clean_up(args.future_temporal_clean_up);
    options.set_past_temporal_clean_up(args.past_temporal_clean_up);
    options.set_relational_clean_up(args.relational_clean_up);
    options.set_clean_up_step(args.clean_up_step);

    let out_put_mode = match args.mode_out_put {
        0 | 1 | 2 => args.mode_out_put,
        _ => {
            println!("Passed output mode is invalid!");
            3
        }
    };
    options.set_output_mode(out_put_mode);

    // Check if policy is a file
    let new_policy = if let Ok(mut f) = File::open(policy.clone()) {
        let mut res = String::with_capacity(8);
        let _ = f.read_to_string(&mut res);
        res
    } else {
        policy
    };

    if args.check {
        let expr = generate_evaluation_plan(&parse_formula(&new_policy.clone()));
        let vars = variable_ordering(expr);
        if vars.is_empty() {
            println!("Order of free variables: ()")
        } else {
            let s = vars.join(", ");
            println!("Order of free variables: ({})", s);
        }
        return;
    }

    // todo check if formula is monitorable

    let (res, tp_to_ts) = if let Some(path_data) = some_path_data {
        let (r, tpts) = execute_from_file(new_policy.clone(), path_data.clone(), options.clone());
        (r, tpts)
    } else {
        let fun = if args.latency_marker {
            execute_with_latency_markers
        } else {
            execute_from_stdin
        };
        let (r, tpts) = fun(new_policy.clone(), options.clone());
        (r, tpts)
    };

    if res.is_empty() {
        return;
    }
    let Some(file_name) = options.get_output_file() else {
        return;
    };
    if let Ok(file) = File::create(file_name) {
        let mut buff = BufWriter::new(file);
        res.iter().for_each(|(tp, flow)| {
            let out = flow
                .iter()
                .flat_map(|val| {
                    if val.is_empty() {
                        None
                    } else {
                        Some(format_record_ref(val))
                    }
                })
                .collect::<Vec<String>>()
                .join(" ");

            let ts = tp_to_ts
                .get(&tp)
                .map(|v| v.to_string())
                .unwrap_or_else(|| "?".to_string());
            let res = format!("@{ts} (time point {tp}): {}\n", out);
            let _ = buff.write(res.as_bytes());
        });
    } else {
        println!("Error file Opening File")
    }
}

fn execute_with_latency_markers(
    policy: String,
    options: OperatorOptions,
) -> (Vec<(usize, Vec<Valuation>)>, HashMap<usize, usize>) {
    let (send, recv) = std::sync::mpsc::channel();
    let send = std::sync::Arc::new(std::sync::Mutex::new(send));

    let (tp_send, tp_recv) = std::sync::mpsc::channel();
    let tp_send = std::sync::Arc::new(std::sync::Mutex::new(tp_send));

    let output_mode = options.get_output_mode();
    let batch_delimiter = options.get_batch_delimiter();

    let x = timely::execute(
        timely::Config::process(options.get_workers()),
        move |worker| {
            let mut event_count = 0usize;
            let mut tp_to_ts: HashMap<usize, usize> = HashMap::with_capacity(8);
            let send = send.lock().unwrap().clone();
            let tp_send = tp_send.lock().unwrap().clone();
            let (mut input, mut cap, mut time_input, mut time_cap, _probe) = worker
                .dataflow::<TDataTime, _, _>(|scope| {
                    let ((time_input, time_cap), time_stream) = scope.new_unordered_input();
                    let ((input, input_cap), stream) = scope.new_unordered_input();

                    let (_attrs, output) = create_dataflow::<TDataTime>(
                        parse_formula(&policy),
                        stream,
                        time_stream,
                        options.clone(),
                    );

                    let (probe, output) = output.probe();
                    output.capture_into(send);

                    (input, input_cap, time_input, time_cap, probe)
                });

            if worker.index() == 0 {
                for line_res in io::stdin().lines() {
                    if let Ok(lines) = line_res {
                        // split lines separated by # here and then call a step after
                        for line in lines.split(&batch_delimiter) {
                            match parser_extended_wrapper(line) {
                                ParserReturn::Data(tp, ts, val) => {
                                    if ts.is_some() {
                                        if !tp_to_ts.contains_key(&tp) {
                                            time_input
                                                .activate()
                                                .session(&time_cap.delayed(&TimePoint(tp)))
                                                .give(ts.unwrap());
                                            tp_to_ts.entry(tp).or_insert(ts.unwrap());
                                        }
                                    }
                                    input
                                        .activate()
                                        .session(&cap.delayed(&TimePoint(tp)))
                                        .give(val);
                                    event_count += 1;
                                }
                                ParserReturn::Watermark(wm) => {
                                    let t = if wm < 0 { 0 } else { wm as usize };
                                    cap.downgrade(&TimePoint(t));
                                    time_cap.downgrade(&TimePoint(t));
                                    event_count += 1;
                                }
                                ParserReturn::Error(_s) => {
                                    event_count += 1;
                                }
                            }
                        }

                        worker.step();
                        println!("Event count {event_count}");
                    }
                }

                if output_mode == 0 {
                    for tp_ts in tp_to_ts {
                        let _ = tp_send.send(tp_ts);
                    }
                }
            }
        },
    );

    if output_mode == 0 {
        x.unwrap();
        let mut tp_to_ts = HashMap::with_capacity(8);
        for (tp, ts) in tp_recv.iter() {
            tp_to_ts.entry(tp).or_insert(ts);
        }

        let mut tmp_res: HashMap<usize, Vec<Valuation>> = HashMap::new();
        for event in recv {
            if let Event::Messages(_time, data) = event {
                for (val, tps) in data {
                    for tp in flatten_transmission_ranges(tps) {
                        tmp_res
                            .entry(tp)
                            .or_insert_with(|| Vec::new())
                            .push(val.clone());
                    }
                }
            }
        }

        let res = tmp_res.into_iter().collect();
        return (res, tp_to_ts.clone());
    }

    (vec![], HashMap::new())
}

fn execute_from_stdin(
    policy: String,
    options: OperatorOptions,
) -> (Vec<(usize, Vec<Valuation>)>, HashMap<usize, usize>) {
    let (send, recv) = std::sync::mpsc::channel();
    let send = std::sync::Arc::new(std::sync::Mutex::new(send));

    let (tp_send, tp_recv) = std::sync::mpsc::channel();
    let tp_send = std::sync::Arc::new(std::sync::Mutex::new(tp_send));

    let output_mode = options.get_output_mode();

    let x = timely::execute(
        timely::Config::process(options.get_workers()),
        move |worker| {
            let mut threshold = 0;
            let mut tp_to_ts: HashMap<usize, usize> = HashMap::with_capacity(8);
            let send = send.lock().unwrap().clone();
            let tp_send = tp_send.lock().unwrap().clone();
            let (mut input, mut cap, mut time_input, mut time_cap, _probe) = worker
                .dataflow::<TDataTime, _, _>(|scope| {
                    let ((time_input, time_cap), time_stream) =
                        scope.new_unordered_input::<usize>();
                    let ((input, input_cap), stream) = scope.new_unordered_input::<Formula>();

                    let (_attrs, output) = create_dataflow::<TDataTime>(
                        parse_formula(&policy),
                        stream,
                        time_stream,
                        options.clone(),
                    );

                    let (probe, output) = output.probe();
                    output.capture_into(send);

                    (input, input_cap, time_input, time_cap, probe)
                });

            if worker.index() == 0 {
                for line_res in io::stdin().lines() {
                    if let Ok(line) = line_res {
                        match parser_extended_wrapper(&line) {
                            ParserReturn::Data(tp, ts, val) => {
                                if ts.is_some() {
                                    if !tp_to_ts.contains_key(&tp) {
                                        time_input
                                            .activate()
                                            .session(&time_cap.delayed(&TimePoint(tp)))
                                            .give(ts.unwrap());
                                        tp_to_ts.entry(tp).or_insert(ts.unwrap());
                                    }
                                }

                                input
                                    .activate()
                                    .session(&cap.delayed(&TimePoint(tp)))
                                    .give(val);
                                if options.get_step() == 1 {
                                    worker.step();
                                } else {
                                    threshold += 1;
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
        },
    );

    if output_mode == 0 {
        x.unwrap();
        let mut tp_to_ts = HashMap::with_capacity(8);
        for (tp, ts) in tp_recv.iter() {
            tp_to_ts.entry(tp).or_insert(ts);
        }

        let mut tmp_res: HashMap<usize, Vec<Valuation>> = HashMap::new();
        for event in recv {
            if let Event::Messages(_time, data) = event {
                for (val, tps) in data {
                    for tp in flatten_transmission_ranges(tps) {
                        tmp_res
                            .entry(tp)
                            .or_insert_with(|| Vec::new())
                            .push(val.clone());
                    }
                }
            }
        }

        let res = tmp_res.into_iter().collect();
        return (res, tp_to_ts.clone());
    }

    (vec![], HashMap::new())
}

fn execute_from_file(
    policy: String,
    path_data: PathBuf,
    options: OperatorOptions,
) -> (Vec<(usize, Vec<Valuation>)>, HashMap<usize, usize>) {
    let (send, recv) = std::sync::mpsc::channel();
    let send = std::sync::Arc::new(std::sync::Mutex::new(send));

    let (tp_send, tp_recv) = std::sync::mpsc::channel();
    let tp_send = std::sync::Arc::new(std::sync::Mutex::new(tp_send));
    let output_mode = options.get_output_mode();

    let x = timely::execute(
        timely::Config::process(options.get_workers()),
        move |worker| {
            let mut threshold = 0;
            let mut tp_to_ts: HashMap<usize, usize> = HashMap::with_capacity(8);
            let send = send.lock().unwrap().clone();
            let tp_send = tp_send.lock().unwrap().clone();

            let (mut input, mut cap, mut time_input, mut time_cap, _probe) = worker
                .dataflow::<TDataTime, _, _>(|scope| {
                    let ((time_input, time_cap), time_stream) = scope.new_unordered_input();
                    let ((input, input_cap), stream) = scope.new_unordered_input();

                    let (_attrs, output) = create_dataflow::<TDataTime>(
                        parse_formula(&policy),
                        stream,
                        time_stream,
                        options.clone(),
                    );

                    let (probe, output) = output.probe();
                    output.capture_into(send);

                    (input, input_cap, time_input, time_cap, probe)
                });

            // Send data and step the workers
            if worker.index() == 0 {
                let segments = parse_file_to_segments(path_data.clone());
                let total_length = segments.len();

                let n = options.get_samples().min(total_length); // Specify the number of random indices you want
                let random_indices: Vec<usize> = {
                    let mut rng = rand::rng();
                    (0..n).map(|_| rng.random_range(0..total_length)).collect()
                };

                for ind in random_indices {
                    match segments[ind] {
                        Segment::Seg(tp, Some(ts), _) => {
                            if !tp_to_ts.contains_key(&tp) {
                                time_input
                                    .activate()
                                    .session(&time_cap.delayed(&TimePoint(tp)))
                                    .give(ts);
                                tp_to_ts.entry(tp).or_insert(ts);
                            }
                        }
                        _ => {}
                    }
                }

                for segs in segments {
                    match segs {
                        Segment::Epoch(wm) => {
                            let t = if wm < 0 { 0 } else { wm as usize };
                            time_cap.downgrade(&TimePoint(t));
                            cap.downgrade(&TimePoint(t));
                            worker.step();
                        }
                        Segment::Seg(tp, ts, val) => {
                            if ts.is_some() {
                                if !tp_to_ts.contains_key(&tp) {
                                    time_input
                                        .activate()
                                        .session(&time_cap.delayed(&TimePoint(tp)))
                                        .give(ts.unwrap());
                                    tp_to_ts.entry(tp).or_insert(ts.unwrap());
                                }
                            }
                            threshold += val.len();
                            input
                                .activate()
                                .session(&cap.delayed(&TimePoint(tp)))
                                .give_iterator(val.into_iter());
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
        },
    );

    if output_mode == 0 {
        x.unwrap();
        let mut tp_to_ts = HashMap::with_capacity(8);
        for (tp, ts) in tp_recv.iter() {
            tp_to_ts.entry(tp).or_insert(ts);
        }

        let mut tmp_res: HashMap<usize, Vec<Valuation>> = HashMap::new();
        for event in recv {
            if let Event::Messages(_, data) = event {
                for (val, tps) in data {
                    for tp in flatten_transmission_ranges(tps) {
                        tmp_res
                            .entry(tp)
                            .or_insert_with(|| Vec::new())
                            .push(val.clone());
                    }
                }
            }
        }

        let res = tmp_res.into_iter().collect();
        return (res, tp_to_ts.clone());
    }

    (vec![], HashMap::new())
}
