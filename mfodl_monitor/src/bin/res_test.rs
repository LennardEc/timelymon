#![allow(dead_code)]

extern crate mfodl_monitor;
extern crate rand;
extern crate timely;

use std::collections::{BTreeMap};

use mfodl_monitor::{build_dependency_graph, create_dataflow, parse_formula};
use std::path::PathBuf;
use timely::dataflow::operators::capture::Extract;
use timely::dataflow::operators::{Capture, Probe, UnorderedInput};
use timely::progress::nested::product::Product;

use mfodl_monitor::dataflow_constructor::dataflow_constructor::FlowValues::{Data, MetaData};
use mfodl_monitor::dataflow_constructor::dataflow_constructor::Record;
use mfodl_monitor::parser::csv_parser::{
    parse_csv_file_to_vec, parse_verimon_results,
};
use mfodl_monitor::parser::formula_syntax_tree::{Arg};

fn build_btree(actual_res: Vec<(usize, Vec<(usize, Record)>)>, fv: Vec<String>) -> BTreeMap<(usize, usize), Vec<Vec<Arg>>> {
    let mut btree_res = BTreeMap::new();
    if fv.is_empty() {
        actual_res.iter().for_each(|(tp, data)| {
            let mut tmp_vec = Vec::new();
            let mut ts = data[0].0;
            data.iter().for_each(|(_, rec)| match rec {
                Data(_, rec) => tmp_vec.push(rec.clone()),
                MetaData(_, _) => {}
            });

            btree_res.insert((tp.clone(), ts), tmp_vec);
        });
    }else {
        actual_res.iter().for_each(|(tp, data)| {
            let mut tmp_vec = Vec::new();
            let mut ts = data[0].0;
            data.iter().for_each(|(_, rec)| match rec.clone() {
                Data(_, mut r) => {
                    let tmp = r.remove(2);
                    r.insert(0, tmp);
                    tmp_vec.push(r.clone())
                },
                _ => {}
            });

            btree_res.insert((tp.clone(), ts), tmp_vec);
        });
    }
    btree_res
}


fn main() {
    let num_workers = 6;
    for data_specs in vec![100] {
        let formula = format!("(Once [0, {}] B(a,b))", data_specs);
        let path_data =  format!("./data/large/wm1000K1000TS.txt");
        println!("{}", path_data);
        let path_result = format!("./data/large/verimon_{}_res", data_specs);
        in_order_input(formula.clone(), path_data.clone(), path_result.clone(), vec![], num_workers);
    }
}


fn in_order_input(policy: String, path_data: String, path_result: String, fv: Vec<String>, workers: usize) {
    let result = parse_csv_file_to_vec(PathBuf::from(path_data));

    let mut times = Vec::new();
    let mut datas = Vec::new();

    result.iter().for_each(|((tp, ts), tuples)| {
        times.push((*tp, *ts));
        datas.push(tuples.clone());
    });

    let (send, recv) = ::std::sync::mpsc::channel();
    let send = ::std::sync::Arc::new(::std::sync::Mutex::new(send));

    let input_data: Vec<Vec<String>> = datas
        .into_iter()
        .map(|data| data.into_iter().collect())
        .collect();

    let graph = build_dependency_graph(&parse_formula(&policy));
    timely::execute(timely::Configuration::Process(workers), move |worker| {
        let send = send.lock().unwrap().clone();
        let (mut input, cap, _probe) = worker.dataflow::<usize, _, _>(|scope| {
            let ((input, input_cap), stream) = scope.new_unordered_input::<(usize, String)>();

            let (_attrs, output) = create_dataflow(graph.clone(), stream, 0, false);

            let probe = output.probe();
            output.capture_into(send);

            (input, input_cap, probe)
        });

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
    })
        .unwrap();
    println!("Unwrapped");

    println!("Receive result:");
    // Vector holding a tuple (timepoint, vector with data for each timestamp)
    let actual_res: Vec<_> = recv
        .extract()
        .iter()
        .cloned()
        .map(|(time, tuples)| (time.inner, tuples))
        .collect();

    println!("Load res file:");
    let expected = parse_verimon_results(path_result);
    println!("Done");
    let verdict = verify_results(build_btree(actual_res, fv), expected);
    assert!(verdict);
    println!("-------------------- finsihed -------------------");
}

fn verify_results(
    actual: BTreeMap<(usize, usize), Vec<Vec<Arg>>>,
    mut expected: BTreeMap<(usize, usize), Vec<Vec<Arg>>>,
) -> bool {
    if actual.len() != expected.len() {
        println!(
            "Unequal length actual {} != expected {}",
            actual.len(),
            expected.len()
        );
        return false;
    }

    for (key, mut values) in actual {
        if let Some(mut exp_values) = expected.get_mut(&key) {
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

            values.sort();
            exp_values.sort();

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
