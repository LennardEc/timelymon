#![allow(dead_code)]
extern crate ooomonitor;
extern crate rand;
extern crate timely;
extern crate structopt;

use std::collections::{HashMap, HashSet};
use std::{fs};
use std::fs::File;
use std::io::{Read, Write};
use std::num::ParseIntError;

use ooomonitor::{create_dataflow, Formula, parse_formula};
use std::path::PathBuf;
use std::process::Command;
use rand::prelude::SliceRandom;
use structopt::StructOpt;
use timely::dataflow::operators::capture::{Event};
use timely::dataflow::operators::{Capture, Probe, UnorderedInput};
use ooomonitor::types::{default_options, flatten_transmission_ranges, TDataTime, Valuation};
use ooomonitor::types::TDataTime::TimePoint;
use ooomonitor::parser::csv_parser::{parse_csv_file_to_btree, parse_delay_csv_file_to_vec, parse_verimon_results};
use ooomonitor::parser::formula_parser::parse_formula_fact;
use ooomonitor::tools::paths::PATH_TO_VERIMON;
use ooomonitor::tools::shared_functions::{build_btree, verify_results, write_data_file};
use ooomonitor::tools::shared_types::InputMode;
use ooomonitor::tools::shared_types::InputMode::{Delay, InOrder, OooEpoch, OooTuple, Reverse};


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

fn eventually(interval: String, interval1: String) -> String {
    //format!("EVENTUALLY {} (EVENTUALLY {} (EVENTUALLY {} (B(b,c))))", &interval, &interval1, interval1)
    //format!("(EVENTUALLY {} B(a,b))", &interval)
    //format!("TRUE UNTIL {} (TRUE UNTIL {} B(a,b))", &interval, interval1)
    //format!("ONCE {} (EVENTUALLY {} B(a,b))", &interval, interval1)
    //format!("PREVIOUS {} (PREVIOUS {} B(a,b))", &interval, &interval1)
    //format!("(A(x,y) AND B(y,z))")
    //format!("A(x, y, z) AND NOT C(z, x)")
    //format!("(ONCE {} A(4,y)) AND (ONCE {} B(y,1))", &interval, &interval1)
    //format!("NEXT {} (NEXT {} B(a,b))", &interval, interval1)
    //format!("TRUE SINCE {} (TRUE SINCE {} B(a,b))", &interval, interval1)
    //format!("(EXISTS b. A(a,b) UNTIL {} B(a,b))", &interval)
    //format!("TRUE UNTIL {} ((EXISTS a. A(b,a)) UNTIL {} B(a,b))", &interval, interval1)
    //format!("TRUE UNTIL {} ((EXISTS a. A(b,a)) UNTIL {} B(a,b))", &interval, interval1)
    //format!("(EXISTS a. A(b,a)) UNTIL {} B(a,b)",interval1)
    //format!("TRUE UNTIL {} B(a,b)", interval)
    //format!("(NOT (EXISTS a. A(b,a))) SINCE {} ((NOT (EXISTS a. A(b,a))) SINCE {} B(a,b))", interval, interval1)
    //format!("(NOT (EXISTS a. A(b,a))) UNTIL {} ((NOT (EXISTS a. A(b,a))) UNTIL {} B(a,b))", interval, interval1)
    //format!("((ONCE {} B(a,b)) AND (NOT (EVENTUALLY {} B(a,b))))", interval, interval1)
    //format!("((ONCE {} B(a,b)) OR ( (EVENTUALLY {} B(a,b))))", interval, interval1) fails for normal
    //format!("((B(a,b)) OR ( (EVENTUALLY {} B(a,b))))", interval1)
    format!("((ONCE {} B(a,b)) AND (NOT (EXISTS b. (EVENTUALLY {} B(a,b)))))", interval, interval1)
}

fn xxx(interval: String, interval1: String) -> String {
    //format!("EVENTUALLY {} (EVENTUALLY {} (EVENTUALLY {} (B(b,c))))", &interval, &interval1, interval1)
    //format!("(EVENTUALLY {} B(a,b))", &interval)
    //format!("TRUE UNTIL {} (TRUE UNTIL {} B(a,b))", &interval, interval1)
    //format!("ONCE {} (EVENTUALLY {} B(a,b))", &interval, interval1)
    //format!("PREVIOUS {} (PREVIOUS {} B(a,b))", &interval, &interval1)
    //format!("(A(x,y) AND B(y,z))")
    //format!("A(x, y, z) AND NOT C(z, x)")
    //format!("(ONCE {} A(4,y)) AND (ONCE {} B(y,1))", &interval, &interval1)
    //format!("NEXT {} (NEXT {} B(a,b))", &interval, interval1)
    //format!("TRUE SINCE {} (TRUE SINCE {} B(a,b))", &interval, interval1)
    //format!("(EXISTS b. A(a,b) UNTIL {} B(a,b))", &interval)
    //format!("TRUE UNTIL {} ((EXISTS a. A(b,a)) UNTIL {} B(a,b))", &interval, interval1)
    //format!("TRUE UNTIL {} ((EXISTS a. A(b,a)) UNTIL {} B(a,b))", &interval, interval1)
    //format!("(EXISTS a. A(b,a)) UNTIL {} B(a,b)",interval1)
    //format!("TRUE UNTIL {} B(a,b)", interval)
    //format!("(NOT (EXISTS a. A(b,a))) SINCE {} ((NOT (EXISTS a. A(b,a))) SINCE {} B(a,b))", interval, interval1)
    //format!("(NOT (EXISTS a. A(b,a))) UNTIL {} ((NOT (EXISTS a. A(b,a))) UNTIL {} B(a,b))", interval, interval1)
    format!("((ONCE {} B(a,b)) OR ( B(a,b)))", interval)
}

fn linear(interval: String, interval1: String) -> String {
    format!("((ONCE {} A(a,b)) AND B(b,c)) AND (ONCE {} C(c,d))", &interval, &interval1)
}

fn neg_triangle(interval: String, interval1: String) -> String {
    format!("((ONCE {} A(a,b)) AND B(b,c)) AND (NOT ONCE {} C(c,a))", &interval, &interval1)
}

fn triangle(interval: String, interval1: String) -> String {
    format!("((ONCE {} A(a,b)) AND B(b,c)) AND (ONCE {} C(c,a))", &interval, &interval1)
}

fn star(interval: String, interval1: String) -> String {
    format!("((ONCE {} A(a,b)) AND B(a,c)) AND ONCE {} C(a,d)", &interval, &interval1)
}


fn since_linear(interval: String, interval1: String) -> String {
    format!("EXISTS b. (EXISTS a. A(a,b) SINCE {} B(b,c)) SINCE {} C(c,d)", &interval, &interval1)
}

fn since_neg_triangle(interval: String, interval1: String) -> String {
    format!("EXISTS b. (EXISTS a. A(a,b) SINCE {} B(b,c)) SINCE {} C(c,a)", &interval, &interval1)
}

fn since_triangle(interval: String, interval1: String) -> String {
    format!("EXISTS b. ((EXISTS a. EXISTS b. A(a,b)) SINCE {} B(b,c)) SINCE {} C(c,a)", &interval, &interval1)
}

fn since_star(interval: String, interval1: String) -> String {
    format!("(EXISTS b. ((EXISTS a. A(a,b)) SINCE {} B(b,c))) SINCE {} C(c,d)", &interval, &interval1)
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
            "Star" => xxx(interval, interval1),
            "Negated_Triangle" => eventually(interval, interval1),//neg_triangle(interval, interval1),
            "Triangle" => triangle(interval, interval1),
            _ => linear(interval, interval1)
        }
    }
}

fn prepare_formula(file_path: String, str: String) {
    println!("Path {:?}\n Formula {:?}", file_path, str);
    println!("str {:?}", str);

    let mon_file = format!("{}Formula.mon.mfotl", file_path);
    let tim_file = format!("{}Formula.mfotl", file_path);

    /*let (tim_form, mon_form) = if str.contains("EVENTUALLY") && str.contains("*") {
        (str, format!("EVENTUALLY [0,51) (EVENTUALLY [0,51) A(a,b))"))
    } else { (str.clone(), str) };*/

    let (tim_form, mon_form) = if str.contains("UNTIL") && str.contains("*") {
        //(str, format!("TRUE UNTIL [0,51) ((EXISTS a. A(b,a)) UNTIL [0,51) B(a,b))"))
        //(str, format!("TRUE UNTIL [1,51) B(a,b)"))
        //(str, format!("EVENTUALLY [1,51) ((EXISTS a. A(b,a)) UNTIL [3,51) B(a,b))"))
        (str.clone(), str.replace("*", "51"))
    } else { (str.clone(), str) };

    if let Ok(mut wf) = File::create(tim_file) {
        let _ = wf.write_all(tim_form.as_ref());
    } else { println!("timly file error"); }

    if let Ok(mut wf) = File::create(mon_file) {
        let _ = wf.write_all(mon_form.as_ref());
    } else { println!("monpoly file error"); }
}


fn main() {
    let num_runs = ProgArgs::from_args().n_runs;
    let num_workers = ProgArgs::from_args().worker;
    let data_specs = vec![100];//, 100, 250];
    let is_since = false; match ProgArgs::from_args().since { 0 => false, _ => true };
    let formulas = vec!["Negated_Triangle"];//, "Star"];//, "Triangle", "Linear"];
    let intervals = vec![("[1,14]", "[0,30]"), ("[0,11]", "[3,18]"), ("[16,18)", "[0,99)"), ("[6,99)", "[0,11]"), ("[33,99)", "[33,50)")];
        vec![("[0,999)", "[0,999)"), ("[12,*)", "[15,*)"), ("[11,*)", "[11,*)"), ("[33,*)", "[33,*)"), ("[1,*)", "[44,*)")];
        vec![("[1,1]", "[0,3]"), ("[0,11]", "[3,8]"), ("[16,18)", "[0,12)"), ("[6,13)", "[0,11]"), ("[33,43)", "[33,50)")];
        vec![("[1,1]", "[0,3]"), ("[0,11]", "[3,8]"), ("[16,18)", "[0,*)"), ("[6,*)", "[0,11]"), ("[33,*)", "[33,50)")];
        vec![("[1,1]", "[3,3]"), ("[9,11]", "[3,8]"), ("[16,18)", "[23,45)"), ("[6,8]", "[10,11]"), ("[33,34)", "[33,50)")];
        vec![("[0,12)", "[0,7)"), ("[0,4]", "[0,5]"), ("[0,0]", "[0,33]"), ("[0, 12]", "[0,50]")];
        vec![("[0,*)", "[5,20]"), ("[1,1]", "[0,3]"), ("[0,11]", "[3,8]"), ("[16,18)", "[0,*)")];
        vec![("[1,1]", "[0,3]"), ("[0,11]", "[3,8]"), ("[16,18)", "[0,*)"), ("[6,*)", "[0,11]"), ("[33,*)", "[33,50)")];
        vec![("[1,1]", "[3,3]"), ("[9,11]", "[3,8]"), ("[16,18)", "[23,45)"), ("[6,8]", "[10,11]"), ("[33,34)", "[33,50)")];
        vec![("[0,12)", "[0,7)"), ("[0,4]", "[0,5]"), ("[0,0]", "[0,33]"), ("[0, 12]", "[0,50]")];
        vec![("[9,11]", "[3,8]"), ("[16,18)", "[23,45)"), ("[6,8]", "[10,11]"), ("[33,34)", "[33,50)")];
        vec![("[0,12)", "[0,7)"), ("[0,4]", "[0,5]"), ("[0,0]", "[0,33]"), ("[0, 12]", "[0,50]"), ("[1,1]", "[3,3]"), ("[9,11]", "[3,8]"), ("[16,18)", "[23,45)"), ("[6,8]", "[10,11]"), ("[33,34)", "[33,50)")];
        vec![("[1,1]", "[3,3]"), ("[9,11]", "[3,8]"), ("[16,18)", "[23,45)"), ("[6,8]", "[10,11]"), ("[33,34)", "[33,50)")];
        vec![("[1,*)", "[3,*)"), ("[12,*)", "[15,*)"), ("[11,*)", "[11,*)"), ("[33,*)", "[33,*)"), ("[1,*)", "[44,*)")];
        vec![("[1,1]", "[0,3]"), ("[0,11]", "[3,8]"), ("[16,18)", "[0,*)"), ("[6,*)", "[0,11]"), ("[33,*)", "[33,50)")];
        vec![("[0,10)", "[0,7)"), ("[0,4]", "[0,5]"), ("[0,0]", "[0,0]"), ("[0, 25]", "[0,50]")];
        vec![("[1,1]", "[3,3]"), ("[9,11]", "[3,8]"), ("[16,18)", "[23,45)"), ("[6,8]", "[10,11]"), ("[33,34)", "[33,50)")];
        vec![("[9,11]", "[1,8]"), ("[11,12)", "[11,12)"), ("[6,8]", "[9,11]"), ("[33,34)", "[33,50)")];
        vec![("[0,10)", "[0,7)"), ("[0,4]", "[0,5]"), ("[0,0]", "[0,0]"), ("[0, 25]", "[0,50]")];
        vec![("[0,*)", "[0,*)"), ("[3,*)", "[4,*)"), ("[11,*)", "[11,*)"), ("[33,*)", "[33,*)")];
        vec![("[0,4]", "[0,5]"), ("[0,10)", "[0,7)"), ("[0,0]", "[0,0]"), ("[0, 25]", "[0,50]")];
        vec![("[9,11]", "[1,8]"), ("[11,12)", "[11,12)"), ("[0,0]", "[0,0]"), ("[0, 25]", "[0,50]")];
        vec![("[0,*)", "[0,*)"), ("[3,*)", "[4,*)"), ("[11,*)", "[11,*)"), ("[33,*)", "[33,*)")];
        vec![("[0,7]", "[0,7]"), ("[0,4]", "[0,5]"), ("[0,10)", "[0,7)"), ("[0,0]", "[0,0]"), ("[0, 25]", "[0,50]")];
        vec![("[0,10]", "[0,10]"), ("[0,7)", "[0,7)"), ("[0,0]", "[0,0]"), ("[0, 50]", "[0,50]")];
        vec![("[9,11]", "[1,8]"), ("[11,12)", "[11,12)"), ("[1,8]", "[9,11]"), ("[33,34)", "[33,50)"), ];
        vec![("[0,*)", "[0,*)"), ("[3,*)", "[4,*)"), ("[11,*)", "[11,*)"), ("[33,*)", "[33,*)")];
        vec![("[1,*)", "[1,*)"), ("[2,*)", "[4,*)"), ("[11,*)", "[11,*)"), ("[33,*)", "[33,*)")];
        vec![("[1,8]", "[9,11]"), ("[11,12)", "[11,12)"), ("[33,34)", "[33,50)")];
        vec![("[0,10]", "[0,10]"), ("[0,7)", "[0,7)"), ("[0,0]", "[0,0]"), ("[0, 50]", "[0,50]")];
        vec![("[1,5)", "[1,*)"), ("[11,12)", "[11,*)"), ("[2,10)", "[2,*)"), ("[3,13)", "[4,*)"), ("[33,34)", "[33,*)")];
        vec![("[1,*)", "[1,*)"), ("[2,*)", "[2,*)"), ("[3,*)", "[4,*)"), ("[11,*)", "[11,*)"), ("[33,*)", "[33,*)")];
        vec![("[0,10]", "[0,10]"), ("[0,7)", "[0,7)"), ("[0,0]", "[0,0]"), ("[0, 50]", "[0,50]")];

    // create verification sets with verimon
    for formula in formulas.clone() {
        for interval in intervals.clone() {
            let form = get_formula(formula, interval.0.to_string(), interval.1.to_string(), is_since);
            let path_data = format!("./data/{}/", formula.to_string());
            let sig = format!("./data/{}/sig.sig", formula);
            let form_name = format!("./data/{}/Formula.mon.mfotl", formula);
            let _ = prepare_formula(path_data, form.clone());
            for data in data_specs.clone() {
                println!(" Generate Verify Set:\n  Size {:?} Formula {:?}", data, form);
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
                                for sd in vec![5,25] { //vec![5, 15, 25] {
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

            //let indices = read_usize_vector_from_file();

            let mut file = File::create("/Users/krq770/CLionProjects/timelymon/order.txt").unwrap();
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

            //let indices = read_usize_vector_from_file();

            let mut tmp_times = Vec::with_capacity(times.len());
            let mut tmp_datas = Vec::with_capacity(datas.len());

            let mut file = File::create("/Users/krq770/CLionProjects/timelymon/order.txt").unwrap();
            let x = format!("{:?}", indices);
            let y = x.as_str();
            let _ = writeln!(file, "{}", y);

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
        }
    }).unwrap();

    let mut c = 0;
    let mut tmp_res : HashMap<usize, Vec<Valuation>> = HashMap::new();
    for event in recv {
        if let Event::Messages(_time, data) = event {
            for dat in data {
                for (val, tps) in dat {
                    let tpss = flatten_transmission_ranges(tps);
                    c += tpss.len();
                    for tp in tpss{
                        tmp_res.entry(tp).or_insert_with(|| Vec::new()).push(val.clone());
                    }
                }
            }
        }
    }

    let actual_res= tmp_res.iter().map(|(tp, val)| (*tp, val.clone())).collect();
    let expected = parse_verimon_results(path_result, (false, 0));

    let tree = build_btree(actual_res);
    let l = tree.len();
    //println!("Actual: {:?}\nExpect: {:?}", tree, expected);
    let verdict = verify_results(tree, expected);
    assert!(verdict);
    println!("---- Number of Time points {:?} ---- tuples {:?}", l, c);
    println!("-------------------- finsihed -------------------");
}

fn read_usize_vector_from_file() -> Vec<usize> {
    // Open the file
    let mut file = File::open("/Users/krq770/CLionProjects/timelymon/order.txt").unwrap();

    // Read the entire file content into a string
    let mut content = String::new();
    let _ = file.read_to_string(&mut content);


    // Trim and remove the square brackets
    let trimmed_content = content.trim().trim_matches(&['[', ']'][..]);

    // Parse the numbers separated by commas into a vector
    let numbers: Result<Vec<usize>, ParseIntError> = trimmed_content
        .split(',')
        .map(|s| s.trim().parse::<usize>())
        .collect();

    numbers.unwrap()
}