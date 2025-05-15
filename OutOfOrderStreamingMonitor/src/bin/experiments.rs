#![allow(dead_code)]
// todo measure time of different stages for arbitrary formulas

extern crate ooomonitor;
extern crate rand;
extern crate timely;

use std::collections::{HashMap, HashSet};

use ooomonitor::{create_dataflow, Formula, parse_formula};

use std::path::PathBuf;
use std::time::Instant;
use rand::prelude::SliceRandom;
use timely::dataflow::operators::capture::{Event};
use timely::dataflow::operators::{Capture, Probe, UnorderedInput};

use ooomonitor::types::{default_options, flatten_transmission_ranges, TDataTime, Valuation};
use ooomonitor::types::TDataTime::TimePoint;
use ooomonitor::parser::csv_parser::{parse_csv_file_to_btree, parse_delay_csv_file_to_vec, parse_verimon_results, };
use ooomonitor::parser::formula_parser::parse_formula_fact;
use ooomonitor::tools::shared_functions::{build_btree, verify_results};
use ooomonitor::tools::shared_types::InputMode;
use ooomonitor::tools::shared_types::InputMode::{Delay, InOrder, OooTuple, OooEpoch, Reverse};

fn main() {
    println!("Benchmark:");
    let policy = "B(x,y) SINCE [0, 50] ((ONCE[0,50] A(y,z)) AND C(z,x))".to_string();

    let functions = vec![
        ("in_order".to_string(), InOrder),
        ("reverse".to_string(), Reverse),
        ("out_order".to_string(), OooEpoch),
        ("out_order_tuple".to_string(), OooTuple)];

    let data_specs = vec!["250K250TS".to_string()];
    let num_workers = vec![6];
    let num_runs = 10;

    let mut res_fun: HashMap<String, Vec<String>> = HashMap::new();
    let mut res_hash: HashMap<String, Vec<String>> = HashMap::new();
    for (name, func) in functions {
        for path in data_specs.clone() {
            let path_data = format!("./data/Negated_Triangle/{}.csv", path);
            let path_result = format!("./data/Negated_Triangle/result_250K");

            for nm_workers in num_workers.clone() {
                println!("Dataset {} with {} workers and {} runs", path.clone(), nm_workers.clone(), num_runs.clone());
                let mut time_per_run = Vec::new();
                for _ in 0..num_runs {
                    let full_time = Instant::now();
                    let (prep, comp, receive, verify) = measure_function(
                        policy.clone(),
                        path_data.clone(),
                        path_result.clone(),
                        nm_workers.clone(),
                        func
                    );
                    println!("prep: {:?}\ncomp: {:?}\nreceive: {:?}\nverify: {:?}", prep, comp, receive, verify);
                    time_per_run.push(full_time.elapsed().as_micros());
                }
                let mut tmp_time = 0;
                for t in time_per_run {
                    tmp_time += t;
                }
                tmp_time /= num_runs;

                let key = format!("Dataset {} with {} workers and {} runs", path.clone(), nm_workers.clone(), num_runs.clone());
                let value = format!("    Avg. Time in micros: {}   Function [{}]  ", tmp_time.clone(), name.clone());
                res_hash.entry(key.clone()).or_default().push(value);
                let key = format!("Dataset {}, Function {}, Runs {}", path.clone(), name.clone(), num_runs.clone());

                let value = format!("{}", tmp_time.clone());
                res_fun.entry(key.clone()).or_default().push(value);
            }
        }
    }

    println!("------------------In order---------------------:");
    for (key, val) in res_hash.clone() {
        println!("{}", key);
        for v in val {
            println!("{}", v);
        }
    }
    println!();
    for (key, val) in res_fun.clone() {
        println!("#{}", key);
        print!("[");
        for v in val {
            print!(" {}, ", v);
        }
        println!("]");
    }
}

fn measure_function(policy: String, path_data: String, path_result: String, workers: usize, mode: InputMode) -> (u128, u128, u128, u128) {
    let start = Instant::now();
    let result = parse_csv_file_to_btree(PathBuf::from(path_data.clone()));

    let mut times = Vec::new();
    let mut datas = Vec::new();

    result.iter().for_each(|((tp, ts), tuples)| {
        times.push((*tp, *ts));
        datas.push(tuples.clone());
    });

    match mode {
        Delay => {
            for (tp, ts, d) in parse_delay_csv_file_to_vec(path_data).1 {
                times.push((tp, ts));
                datas.push(d);
            }
        }
        OooTuple => {
            let mut tmp_time = Vec::new();
            let mut tmp_data = Vec::new();

            for i in 0..times.len() {
                let tmp_tp_ts = times[i];
                for d in datas[i].clone() {
                    tmp_time.push(tmp_tp_ts);
                    tmp_data.push(d);
                }
            }

            let mut rng = rand::thread_rng();
            let mut indices : Vec<usize> = (0..tmp_time.len()).collect();
            indices.shuffle(&mut rng);

            times.clear();
            datas.clear();
            for i in indices {
                times.push(tmp_time[i]);
                datas.push(vec![tmp_data[i].clone()]);
            }
        }
        OooEpoch => {
            let mut rng = rand::thread_rng();
            let mut indices : Vec<usize> = (0..times.len()).collect();
            indices.shuffle(&mut rng);

            let mut tmp_times = Vec::with_capacity(times.len());
            let mut tmp_datas = Vec::with_capacity(datas.len());

            for i in indices {
                tmp_times.push(times[i]);
                tmp_datas.push(datas[i].clone());
            }

            times = tmp_times;
            datas = tmp_datas;
        }
        Reverse => {
            times.reverse();
            datas.reverse();
        }
        _ => {}
    }

    let expected = parse_verimon_results(path_result, (false, 0));
    let data_preparation_time = start.elapsed().as_micros();

    let start_computation = Instant::now();
    let (send, recv) = std::sync::mpsc::channel();
    let send = std::sync::Arc::new(std::sync::Mutex::new(send));
    let input_data: Vec<Vec<String>> = datas.clone().into_iter().map(|data| data.into_iter().collect()).collect();

    timely::execute(timely::Config::process(workers), move |worker| {
        let send = send.lock().unwrap().clone();
        let (mut input, mut cap, mut time_input, mut time_cap,_probe) = worker.dataflow::<TDataTime, _, _>(|scope| {
            let ((time_input, time_cap), time_stream) = scope.new_unordered_input::<usize>();
            let ((input, input_cap), stream) = scope.new_unordered_input::<Formula>();

            let (_attrs, output) = create_dataflow(parse_formula(&policy), stream, time_stream, default_options());

            let probe = output.probe();
            output.capture_into(send);

            (input, input_cap, time_input, time_cap, probe)
        });

        let mut c = 0;
        let mut unique_tp = HashSet::new();
        if worker.index() == 0 {
            for round in 0usize..times.len() {
                let next_epoch = times[round].0;

                if Delay == mode || OooTuple == mode {
                    if !unique_tp.contains(&next_epoch) {
                        unique_tp.insert(next_epoch);
                        time_input.session(time_cap.delayed(&TimePoint(next_epoch))).give(times[round].1);
                    }
                } else {
                    time_input.session(time_cap.delayed(&TimePoint(next_epoch))).give(times[round].1);
                }

                let data = input_data.get(round).unwrap_or(&Vec::new()).clone();
                let mut send_data = Vec::with_capacity(data.len());
                for d in data { send_data.push(parse_formula_fact(&d)); }

                c += send_data.len();
                input.session(cap.delayed(&TimePoint(next_epoch))).give_iterator(send_data.into_iter());
                if InOrder == mode {
                    time_cap = time_cap.delayed(&TimePoint(next_epoch));
                    cap = cap.delayed(&TimePoint(next_epoch));
                } else if Delay == mode || OooTuple == mode {
                    if c > 500 {
                        worker.step();
                        c = 0;
                    }
                } else {
                    worker.step();
                }
            }
            time_input.session(cap.delayed(&TDataTime::Top)).give(0);
            input.session(cap.delayed(&TDataTime::Top)).give(Formula::VALUE);
            worker.step();
        }
    }).unwrap();
    let computation_time = start_computation.elapsed().as_micros();

    let start_receiving = Instant::now();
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

    let actual_res= tmp_res.iter().map(|(tp, val)| (*tp, val.clone())).collect();


    let receiving_time = start_receiving.elapsed().as_micros();

    let start_verify = Instant::now();
    let verdict = verify_results(build_btree(actual_res), expected);
    assert!(verdict);
    let verify_time = start_verify.elapsed().as_micros();
    println!("-------------------- finsihed -------------------");
    (data_preparation_time, computation_time, receiving_time, verify_time)
}