#![allow(dead_code)]
extern crate monitor;
extern crate rand;
extern crate timely;
extern crate structopt;

use std::collections::HashSet;
use std::env;

use monitor::{create_dataflow, Formula, parse_formula};
use std::path::PathBuf;
use rand::prelude::SliceRandom;
use structopt::StructOpt;
use timely::dataflow::operators::capture::Extract;
use timely::dataflow::operators::{Capture, Probe, UnorderedInput};
use monitor::types::{default_options, SatA, TDataTime};
use monitor::types::TDataTime::TimePoint;
use monitor::parser::csv_parser::{parse_csv_file_to_btree, parse_delay_csv_file_to_vec, parse_verimon_results};
use monitor::parser::formula_parser::parse_formula_fact;
use monitor::timeunits::TimeInterval;
use monitor::tools::shared_functions::{build_btree, load_formula, verify_results};
use monitor::tools::shared_types::InputMode;
use monitor::tools::shared_types::InputMode::{Delay, InOrder, OooEpoch, OooTuple, Reverse};


// todo deprecate or integrate into other cli
#[derive(Debug, StructOpt)]
#[structopt(name = "Verify")]
pub struct ProgArgs {
    ///Number of workers
    #[structopt(short, long, default_value = "1")]
    n_runs: usize,

    #[structopt(short, long, default_value = "6")]
    worker: usize,

}

fn linear(interval: String) -> String {
    format!("((ONCE {:?} A(a,b)) AND B(b,c)) AND (EVENTUALLY {:?} C(c,d))", interval, interval)
}

fn neg_triangle(interval: String) -> String {
    format!("((ONCE{:?} A(a,b)) AND B(b,c)) AND (NOT EVENTUALLY {:?} C(c,a))", interval, interval)
}

fn triangle(interval: String) -> String {
    format!("((ONCE{:?} A(a,b)) AND B(b,c)) AND (EVENTUALLY {:?} C(c,a))", interval, interval)
}

fn star(interval: String) -> String {
    format!("((ONCE{:?} A(a,b)) AND B(a,c)) AND EVENTUALLY{:?} C(a,d)", interval, interval)
}

fn get_formula(name: &str, interval: String) -> String {
    match name {
        "Linear" => linear(interval),
        "Star" => star(interval),
        "Negated_Triangle" => neg_triangle(interval),
        "Triangle" => triangle(interval),
        _ => linear(interval)
    }
}





fn main() {
    env::set_var("RUST_BACKTRACE", "1");
    let num_runs = ProgArgs::from_args().n_runs;
    let num_workers = ProgArgs::from_args().worker;
    let data_specs = vec![50, 100, 250];
    let formulas = vec!["Linear", "Star", "Negated_Triangle", "Triangle"];
    let intervals = vec!["[0,7]", "[1,7]"];


    // create verification sets with verimon



    // todo add intervals
    for formula_name in formulas {
        for interval in intervals {
            let formula = get_formula(formula_name, interval.to_string());
            println!("{}", formula);
            let functions = vec![("".to_string(), InOrder), ("reverse_".to_string(), Reverse), ("reorder_epoch_".to_string(), OooEpoch), ("reorder_tuple_".to_string(), OooTuple), ("delay_input".to_string(), Delay)];

            for i in 0..num_runs {
                for (name, mode) in functions.clone() {
                    for num in data_specs.clone() {
                        if name == "delay_input" {
                            for md in vec![2, 5] {
                                for sd in vec![5, 15, 25] {
                                    let path_data = format!("./data/{}/{}K{}md{}sd_out_of_order.csv", formula_name, num, md, sd);
                                    println!("{}    run {:?}/{num_runs}", path_data, i + 1);
                                    let path_result = format!("./data/{}/result_{}K", formula_name, num);
                                    input_function(formula.clone(), path_data.clone(), path_result.clone(), num_workers, mode);
                                }
                            }
                        } else {
                            let path_data = format!("./data/{}/{}{}K{}TS.csv", formula_name, name, num, num);
                            println!("{}    run {:?}/{num_runs}", path_data, i + 1);
                            let path_result = format!("./data/{}/result_{}K", formula_name, num);
                            input_function(formula.clone(), path_data.clone(), path_result.clone(), num_workers, mode);
                        }
                    }
                }
            }
        }
    }
}

fn input_function(policy: String, path_data: String, path_result: String, workers: usize, mode: InputMode) {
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

    let actual_res: Vec<_> = recv.extract().iter().cloned()
        .map(|(time, tuples)| {
            if let TimePoint(tp) = time { (tp, tuples) } else { (0, tuples) } }).collect();

    let verdict = verify_results(build_btree(actual_res), expected);
    assert!(verdict);
    println!("-------------------- finsihed -------------------");
}