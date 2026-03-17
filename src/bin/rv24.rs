#![allow(dead_code)]
// todo measure time of different stages for arbitrary formulas

extern crate ooomonitor;
extern crate rand;
extern crate rand_chacha;
extern crate timely;

use rand::prelude::*;

use std::collections::HashSet;
use std::fs::File;
use std::io::Write;

use ooomonitor::{create_dataflow, Formula, parse_formula};

use std::path::PathBuf;
use std::process::Command;
use std::time::Instant;
use rand::prelude::SliceRandom;
use rand_chacha::ChaCha20Rng;
use timely::dataflow::operators::{Capture, Probe};
use timely::dataflow::operators::vec::UnorderedInput;
use ooomonitor::types::{default_options, TDataTime};
use ooomonitor::types::TDataTime::TimePoint;
use ooomonitor::parser::csv_parser::{parse_csv_file_to_btree, parse_delay_csv_file_to_vec,};
use ooomonitor::parser::formula_parser::parse_formula_fact;
use ooomonitor::tools::paths::PATH_TO_VERIMON;
use ooomonitor::tools::shared_types::InputMode;
use ooomonitor::tools::shared_types::InputMode::{Delay, InOrder, OooTuple, OooEpoch, Reverse};

const PATH_TO_DATA: &str = "/Users/krq770/Desktop/Experiments_Stream_Monitor/rv24/Data/";
const SEED: [u8; 32] = [1; 32];

fn main() {
    //let x = ChaCha20Rng::from_seed([1; 32]);

    println!("Benchmark:");
    let policys = [
        ("Linear", "((ONCE[0,7] A(a,b)) AND B(b,c)) AND (NOT (EVENTUALLY[0,7] C(c,a))".to_string())
        //("Triangle_past", "B(x,y) SINCE [0, 45] ((ONCE[0,45] A(y,z)) AND C(z,x))".to_string()),
        //("Star_past", "B(x,y) SINCE [0, 45] ((ONCE[0,45] A(x,z)) AND C(x,y))".to_string()),
        //("Star_future", "B(x,y) UNTIL [0, 45] ((EVENTUALLY[0,45] A(x,z)) AND C(x,y))".to_string()),
        //("Linear", "((EVENTUALLY[0,7] A(a,b)) AND B(b,c)) AND (EVENTUALLY [0,7] C(c,d))".to_string()),
        //("Triangle", "((ONCE[0,50] A(a,b)) AND B(b,c)) AND (EVENTUALLY[0,50] C(c,a))".to_string())


        //("Linear", "EVENTUALLY [3,45) (EVENTUALLY [0,*) B(b,c))".to_string())
        //("Linear", "ONCE [1,*) ONCE [1,*) B(b,c)".to_string())
        //("Negated_Triangle", "((ONCE[0,50] A(a,b)) AND B(b,c)) AND (NOT EVENTUALLY[0,50] C(c,a))".to_string())
        //("Triangle_future", "B(x,y) UNTIL [0, 45] ((EVENTUALLY[0,45] A(y,z)) AND C(z,x))".to_string()),
    ];

    let functions : Vec<(String, InputMode)> = vec![
        ("Timely_in_order".to_string(), InOrder),
        //("Timely_reverse".to_string(), Reverse),
        //("Timely_out_order".to_string(), OooEpoch),
        //("Timely_out_order_tuple".to_string(), OooTuple),
       // ("Timely_delay".to_string(), Delay)
    ];

    let data_specs = vec![50, 250, 500]; vec![50, 100, 150, 200, 250, 300, 350, 400, 450, 500];
    let num_workers = vec![1,6];
    let num_runs = 1;

    let mut res = Vec::new();
    for (policy_name, policy) in policys.clone() {
        println!("Policy name {:?}", policy_name);
        for (name, func) in functions.clone() {
            for data in data_specs.clone() {
                let path_data = if func == Delay {
                    format!("/Users/krq770/Desktop/Experiments_Stream_Monitor/rv24/Data/data_{data}_delayed.csv")
                } else {
                    format!("/Users/krq770/Desktop/Experiments_Stream_Monitor/rv24/Data/data_{data}.csv")
                };

                for nm_workers in num_workers.clone() {
                    println!("{name} -> Dataset {} with {} workers and {} runs", data.clone(), nm_workers.clone(), num_runs.clone());
                    let mut time_per_run = Vec::new();
                    for _ in 0..num_runs {
                        let full_time = Instant::now();
                        measure_function(
                            policy.clone(),
                            path_data.clone(),
                            nm_workers.clone(),
                            func
                        );
                        time_per_run.push(full_time.elapsed().as_micros());
                    }
                    let mut tmp_time = 0;
                    for t in time_per_run {
                        tmp_time += t;
                    }
                    tmp_time /= num_runs;

                    //let key = format!("Dataset {} with {} workers and {} runs", data.clone(), nm_workers.clone(), num_runs.clone());
                    res.push((policy_name.to_string(), data, name.clone(), nm_workers, tmp_time as usize));
                }
            }
        }



        /*for data in data_specs.clone() {
            // monpoly
            let mut time_per_run = Vec::new();
            for _ in 0..num_runs {
                let full_time = Instant::now();
                measure_function_monpoly(
                    policy_name.to_string().clone(),
                    data.clone(),
                    true
                );
                time_per_run.push(full_time.elapsed().as_micros());
            }
            let mut tmp_time = 0;
            for t in time_per_run {
                tmp_time += t;
            }
            tmp_time /= num_runs;
            res.push((policy_name.to_string(), data, "MonPoly".to_string(), 1, tmp_time as usize));


            // verimon
            let mut time_per_run = Vec::new();
            for _ in 0..num_runs {
                let full_time = Instant::now();
                measure_function_monpoly(
                    policy_name.to_string().clone(),
                    data.clone(),
                    false
                );
                time_per_run.push(full_time.elapsed().as_micros());
            }
            let mut tmp_time = 0;
            for t in time_per_run {
                tmp_time += t;
            }
            tmp_time /= num_runs;
            res.push((policy_name.to_string(),data, "VeriMon".to_string(), 1, tmp_time as usize));
        }*/
    }

    let file = File::create("Benchmark_results.txt");
    if let Ok(mut wf) = file {
        for tup in res {
            println!("   {:?}", tup);
            let l = format!("{},{},{},{},{}\n", tup.0, tup.1, tup.2, tup.3, tup.4);
            let _ = wf.write(l.as_ref());
        }
    }

}

fn measure_function(policy: String, path_data: String, workers: usize, mode: InputMode) {
    print!("File to bTree");
    let start = Instant::now();
    let result = parse_csv_file_to_btree(PathBuf::from(path_data.clone()));
    let end = start.elapsed().as_micros();
    println!(" {:?}", end);

    let mut times = Vec::new();
    let mut datas = Vec::new();

    result.iter().for_each(|((tp, ts), tuples)| {
        times.push((*tp, *ts));
        datas.push(tuples.clone());
    });

    print!("Data prep");
    let start = Instant::now();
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

            let mut rng = ChaCha20Rng::from_seed(SEED);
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
            let mut rng = ChaCha20Rng::from_seed(SEED);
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

    let (send, _recv) = std::sync::mpsc::channel();
    let send = std::sync::Arc::new(std::sync::Mutex::new(send));
    let mut input_data = Vec::new();
    for ds in datas {
        let mut tmp = Vec::new();
        for d in ds {
            tmp.push(parse_formula_fact(&d));
        }
        input_data.push(tmp);
    }
    println!("  {:?}", start.elapsed().as_micros());

    print!("Work");
    let start = Instant::now();
    timely::execute(timely::Config::process(workers), move |worker| {
        let send = send.lock().unwrap().clone();
        let (mut input, mut cap, mut time_input, mut time_cap,_probe) = worker.dataflow::<TDataTime, _, _>(|scope| {
            let ((time_input, time_cap), time_stream) = scope.new_unordered_input();
            let ((input, input_cap), stream) = scope.new_unordered_input();

            let (_attrs, output) = create_dataflow(parse_formula(&policy), stream, time_stream, default_options());

            let (probe, output) = output.probe();
            output.capture_into(send);

            (input, input_cap, time_input, time_cap, probe)
        });

        if worker.index() == 0 {
            let mut c = 0;
            let mut unique_tp = HashSet::new();
            for round in 0usize..times.len() {
                let next_epoch = times[round].0;
                let next_ts = times[round].1;

                if next_ts.is_some() {
                    if Delay == mode || OooTuple == mode {
                        if !unique_tp.contains(&next_epoch) {
                            unique_tp.insert(next_epoch);
                            time_input.activate().session(&time_cap.delayed(&TimePoint(next_epoch))).give(next_ts.unwrap());
                        }
                    } else {
                        time_input.activate().session(&time_cap.delayed(&TimePoint(next_epoch))).give(next_ts.unwrap());
                    }
                }

                let data = input_data.get(round).unwrap_or(&Vec::new()).clone();
                let mut send_data = Vec::with_capacity(data.len());
                for d in data { send_data.push(d); }

                c += send_data.len();
                input.activate().session(&cap.delayed(&TimePoint(next_epoch))).give_iterator(send_data.into_iter());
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
    println!("  {:?}", start.elapsed().as_micros());

    /*let mut c = 0;
    //let mut tmp_res : HashMap<usize, Vec<Valuation>> = HashMap::new();
    for event in recv {
        if let Event::Messages(_time, data) = event {
            for dat in data {
                for (_, tps) in dat {
                    c += flatten_transmission_ranges(tps).len();

                }
            }
        }
    }

    //let mut actual_res= tmp_res.iter().map(|(tp, val)| (TimePoint(*tp), val.clone())).collect();


    println!("---- tuples {:?}", c);*/

    println!("-------------------- finsihed -------------------");
}

fn measure_function_monpoly(policy: String, i: usize, monpoly: bool) {
    //println!("{:?}", policy);
    if monpoly {
        match Command::new(PATH_TO_VERIMON)
            .arg("-sig").arg(&format!("/Users/krq770/Desktop/Experiments_Stream_Monitor/rv24/Data/sig.sig")).arg("-formula")
            .arg(&format!("/Users/krq770/Desktop/Experiments_Stream_Monitor/rv24/Data/{policy}.mfotl"))
            .arg("-log").arg(&format!("/Users/krq770/Desktop/Experiments_Stream_Monitor/rv24/Data/data_{i}.verimon")).output() {
            Ok(output) => {
                println!("status: {}", output.status);
                println!("stdout: {}", String::from_utf8_lossy(&output.stdout));
                println!("stderr: {}", String::from_utf8_lossy(&output.stderr));
            }
            Err(_) => {}
        }
    } else {
        match Command::new(PATH_TO_VERIMON)
            .arg("-sig").arg(&format!("/Users/krq770/Desktop/Experiments_Stream_Monitor/rv24/Data/sig.sig")).arg("-formula")
            .arg(&format!("/Users/krq770/Desktop/Experiments_Stream_Monitor/rv24/Data/{policy}.mfotl")).arg("-verified")
            .arg("-log").arg(&format!("/Users/krq770/Desktop/Experiments_Stream_Monitor/rv24/Data/data_{i}.verimon")).output() {
            Ok(output) => {
                println!("status: {}", output.status);
                /*println!("stdout: {}", String::from_utf8_lossy(&output.stdout));
                println!("stderr: {}", String::from_utf8_lossy(&output.stderr));*/
            }
            Err(_) => {}
        }
    }
}