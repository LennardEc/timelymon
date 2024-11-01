#![allow(dead_code)]
extern crate monitor;
extern crate rand;
extern crate timely;
extern crate structopt;

use std::collections::HashSet;
use std::{env, fs};
use std::fs::File;
use std::io::Write;

use monitor::{create_dataflow, Formula, parse_formula};
use std::path::PathBuf;
use std::process::Command;
use rand::prelude::SliceRandom;
use structopt::StructOpt;
use timely::dataflow::operators::capture::Extract;
use timely::dataflow::operators::{Capture, Probe, UnorderedInput};
use monitor::types::{default_options, TDataTime};
use monitor::types::TDataTime::TimePoint;
use monitor::parser::csv_parser::{parse_csv_file_to_btree, parse_delay_csv_file_to_vec, parse_verimon_results};
use monitor::parser::formula_parser::parse_formula_fact;
use monitor::tools::paths::PATH_TO_VERIMON;
use monitor::tools::shared_functions::{build_btree, print_operator_result, verify_results, write_data_file};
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

    #[structopt(short, long, default_value = "0")]
    since: usize,
}

fn linear(interval: String, interval1: String) -> String {
    format!("((ONCE {} A(a,b)) AND B(b,c)) AND (ONCE {} C(c,d))", &interval, &interval1)
}

fn neg_triangle(interval: String, interval1: String) -> String {
    format!("((ONCE {} A(a,b)) AND B(b,c)) AND (NOT ONCE {} C(c,a))", &interval, &interval1)
    //format!("ONCE {} C(c,a)", &interval1)
}

fn triangle(interval: String, interval1: String) -> String {
    format!("((ONCE {} A(a,b)) AND B(b,c)) AND (ONCE {} C(c,a))", &interval, &interval1)
    //format!("(ONCE {} C(c,a))", &interval1)
}

fn star(interval: String, interval1: String) -> String {
    format!("((ONCE {} A(a,b)) AND B(a,c)) AND ONCE {} C(a,d)", &interval, &interval1)
}


fn since_linear(interval: String, interval1: String) -> String {
    format!("EXISTS b. (EXISTS a. A(a,b) SINCE {} B(b,c)) SINCE {} C(c,d)", &interval, &interval1)
}

fn since_neg_triangle(interval: String, interval1: String) -> String {
    //format!("EXISTS b. (EXISTS a. A(a,b) SINCE {} B(b,c)) SINCE {} C(c,a)", &interval, &interval1)
    format!("(TRUE SINCE {} C(c,a))", &interval1)
}

fn since_triangle(interval: String, interval1: String) -> String {
    format!("EXISTS b. ((EXISTS a. EXISTS b. A(a,b)) SINCE {} B(b,c)) SINCE {} C(c,a)", &interval, &interval1)
}

fn since_star(interval: String, interval1: String) -> String {
    format!("EXISTS b. (EXISTS a. A(a,b) SINCE {} B(b,c)) SINCE {} C(c,d)", &interval, &interval1)
}


fn get_formula(name: &str, interval: String, interval1: String, is_since: bool) -> String {
    if is_since {
        match name {
            "Linear" => since_linear(interval, interval1),
            "Star" => since_star(interval, interval1),
            "Negated_Triangle" => since_neg_triangle(interval, interval1),
            "Triangle" => since_triangle(interval, interval1),
            _ => since_linear(interval, interval1)
        }
    } else {
        match name {
            "Linear" => linear(interval, interval1),
            "Star" => star(interval, interval1),
            "Negated_Triangle" => neg_triangle(interval, interval1),
            "Triangle" => triangle(interval, interval1),
            _ => linear(interval, interval1)
        }
    }
}

fn prepare_formula(file_path: String, str: String) {
    if let Ok(mut wf) = File::create(file_path) {
        let _ = wf.write_all(str.as_ref());
    } else {
        println!("file error");
    }
}


fn main() {
    env::set_var("RUST_BACKTRACE", "1");
    let num_runs = ProgArgs::from_args().n_runs;
    let num_workers = ProgArgs::from_args().worker;
    let data_specs = vec![50];//, 100];//, 250];
    let is_since = true; match ProgArgs::from_args().since {
        0 => false,
        _ => true
    };
    let formulas = vec!["Negated_Triangle","Star"]; vec!["Negated_Triangle", "Star", "Triangle", "Linear"];
    let intervals =  vec![("[0,*)", "[0,*)"), ("[1,*)", "[1,*)"), ("[2,*)", "[2,*)"), ("[3,*)", "[4,*)"), ("[11,*)", "[11,*)"), ("[33,*)", "[33,*)")];
        vec![("[1,5)", "[1,5)"), ("[11,12)", "[11,12)"), ("[2,10)", "[2,10)"), ("[3,13)", "[4,13)"), ("[33,34)", "[33,50)")];
    vec![("[0,10]", "[0,10]"), ("[0,7)", "[0,7)"), ("[0,0]", "[0,0]"), ("[0, 50]", "[0,50]")]; vec![("[1,5)", "[1,*)"), ("[11,12)", "[11,*)"), ("[2,10)", "[2,*)"), ("[3,13)", "[4,*)"), ("[33,34)", "[33,*)")];
        vec![("[11,12)", "[11,12)")];vec![("[1,5)", "[1,5)")];//, ("[2,10)", "[2,10)"), ("[3,13)", "[4,13)"), ("[33,34)", "[33,50)")];// ("[11,12)", "[11,12)"), ("[33,34)", "[33,50)")];
        vec![("[1,*)", "[1,*)"), ("[2,*)", "[2,*)"), ("[3,*)", "[4,*)"), ("[11,*)", "[11,*)"), ("[33,*)", "[33,*)")];vec![("[0,*)", "[0,*)")]; vec![("[0,10]", "[0,10]"), ("[0,7)", "[0,7)"), ("[0,0]", "[0,0]"), ("[0, 50]", "[0,50]")];//, ("[4,7)", "[4,7)"), ("[1,10]", "[1,10]"), ("[1,2)", "[1,4]"), ("[34, 50]", "[12,50]")];
    //, ("[0,10]", "[0,10]"), ("[0,7)", "[0,7)"), ("[0,0]", "[0,0]"), ("[0, 50]", "[0,50]")];
        //vec![("[0,14)", "[0,7)"), ("[1,*)", "[25,51)"), ("[2,*)", "[4,7]"), ("[3,*)", "[0,1000)"), ("[10,*)", "[1,7]"), ("[4,15)", "[0,7]"), ("[0,*)", "[0,7)"), ("[4,*)", "[0,7]")];
    // vec![("[4,7]", "[4,7]"), ("[1,*)", "[25,51)"), ("[3,*)", "[1,1000)"), ("[1,*)", "[1,7]"), ("[4,15)", "[3,7]"), ("[0,*)", "[4,7)"), ("[4,*)", "[1,7]")];
    //vec![("[1,*)", "[1,*)"), ("[2,*)", "[2,*)"), ("[3,*)", "[4,*)"), ("[11,*)", "[11,*)"), ("[33,*)", "[33,*)")];

    // create verification sets with verimon
    for formula in formulas.clone() {
        for interval in intervals.clone() {
            let form = get_formula(formula, interval.0.to_string(), interval.1.to_string(), is_since);
            let path_data = format!("./data/{}/Formula.mfotl", formula.to_string());
            let sig = format!("./data/{}/sig.sig", formula);
            let form_name = format!("./data/{}/Formula.mfotl", formula);
            let _ = prepare_formula(path_data, form.clone());
            for data in data_specs.clone() {
                println!(" Generate Verify Set:\n  Size {:?} Formula {:?}", data, form);
                // call verimon, write to result_{data}K
                match Command::new(PATH_TO_VERIMON).arg("-sig")
                    .arg(sig.clone()).arg("-formula")
                    .arg(form_name.clone()).arg("-verified").arg("-log")
                    .arg(&format!("./data/{formula}/verimon_{data}K")).output() {
                    Ok(x) => {
                        println!("{}", String::from_utf8_lossy(&x.stderr));
                        let data_file = format!("./data/{formula}/result_{data}K{}{}", interval.0, interval.1);
                        write_data_file(x, data_file, "".to_string(), false);
                    }
                    Err(_) => {}
                }
            }
        }
    }

    for formula_name in formulas.clone() {
        for interval in intervals.clone() {
            let formula = get_formula(formula_name, interval.0.to_string(), interval.1.to_string(), is_since);
            println!("{}", formula);
            let functions = vec![
                ("".to_string(), InOrder),
                ("reverse_".to_string(), Reverse),
                ("reorder_epoch_".to_string(), OooEpoch),
                ("reorder_tuple_".to_string(), OooTuple),
                ("delay_input".to_string(), Delay)
            ];
            for i in 0..num_runs {
                for (name, mode) in functions.clone() {
                    for num in data_specs.clone() {
                        if name == "delay_input" {
                            for md in vec![2, 5] {
                                for sd in vec![5, 15, 25] {
                                    let path_data = format!("./data/{}/{}K{}md{}sd_out_of_order.csv", formula_name, num, md, sd);
                                    println!("{}    run {:?}/{num_runs}", path_data, i + 1);
                                    let path_result = format!("./data/{}/result_{}K{}{}", formula_name, num, interval.0, interval.1);
                                    input_function(formula.clone(), path_data.clone(), path_result.clone(), num_workers, mode);
                                }
                            }
                        } else {
                            let path_data = format!("./data/{}/{}{}K{}TS.csv", formula_name, name, num, num);
                            println!("{}    run {:?}/{num_runs}", path_data, i + 1);
                            let path_result = format!("./data/{}/result_{}K{}{}", formula_name, num, interval.0, interval.1);
                            input_function(formula.clone(), path_data.clone(), path_result.clone(), num_workers, mode);
                        }
                    }
                }
            }
        }
    }

    for formula in formulas.clone() {
        let path = format!("./data/{}", formula);
        if let Ok(x) = fs::read_dir(path) {
            for entry in x {
                if let Ok(entry) = entry {
                    let file_name = entry.file_name();
                    let file_name_str = file_name.to_string_lossy();

                    if file_name_str.starts_with("result_") {
                        let file_path = entry.path();
                        if file_path.is_file() {
                            let _ = fs::remove_file(file_path);
                            println!("Removed file: {}", file_name_str);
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

            let mut file = File::create("/Users/krq770/CLionProjects/timelymon/timelymon/order.txt").unwrap();
            let x = format!("{:?}", indices);
            let y = x.as_str();
            let _ = writeln!(file, "{}", y);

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
            //let indices = vec![16, 3, 18, 31, 25, 30, 19, 49, 42, 13, 26, 22, 6, 36, 4, 24, 8, 32, 5, 34, 41, 37, 10, 35, 44, 1, 27, 39, 43, 0, 45, 28, 17, 7, 9, 33, 14, 20, 47, 40, 11, 46, 15, 21, 12, 29, 48, 38, 2, 23];
            let mut tmp_times = Vec::with_capacity(times.len());
            //let mut tmp_times_tp = Vec::with_capacity(times.len());
            let mut tmp_datas = Vec::with_capacity(datas.len());

            let mut file = File::create("/Users/krq770/CLionProjects/timelymon/timelymon/order.txt").unwrap();
            let x = format!("{:?}", indices);
            let y = x.as_str();
            let _ = writeln!(file, "{}", y);

            for i in indices {
                tmp_times.push(times[i]);
                //tmp_times_tp.push(format!("{}", times[i].0));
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
            worker.step();
            time_input.session(cap.delayed(&TDataTime::Top)).give(0);
            input.session(cap.delayed(&TDataTime::Top)).give(Formula::VALUE);
        }
    }).unwrap();

    let mut c = 0;
    let actual_res: Vec<_> = recv.extract().iter().cloned()
        .map(|(time, tuples)| {
            if let TimePoint(tp) = time { c += tuples.len(); (tp, tuples) } else { (0, tuples) } }).collect();

    let tree = build_btree(actual_res);
    let l = tree.len();
    //println!("Actual:");
    //print_operator_result(tree.clone());
    /*println!("Expected:");
    print_operator_result(expected.clone());*/
    let verdict = verify_results(tree, expected);
    assert!(verdict);
    println!("---- Number of Time points {:?} ---- tuples {:?}", l, c);
    println!("-------------------- finsihed -------------------");
}