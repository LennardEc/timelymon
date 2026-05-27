#![allow(dead_code)]
extern crate ooomonitor;
extern crate rand;
extern crate structopt;
extern crate timely;

use std::collections::{HashMap, HashSet};
use std::fs;
use std::fs::File;
use std::io::{Read, Write};
use std::num::ParseIntError;
use std::time::Instant;

use ooomonitor::parser::csv_parser::Segment::Epoch;
use ooomonitor::parser::csv_parser::{parse_file_to_segments, parse_verimon_results, Segment};
use ooomonitor::tools::paths::PATH_TO_VERIMON;
use ooomonitor::tools::shared_functions::{build_btree, verify_results, write_data_file};
use ooomonitor::tools::shared_types::InputMode;
use ooomonitor::tools::shared_types::InputMode::{Delay, InOrder, OooEpoch, OooTuple, Reverse};
use ooomonitor::types::TDataTime::TimePoint;
use ooomonitor::types::{default_options, flatten_transmission_ranges, TDataTime, Valuation};
use ooomonitor::{create_dataflow, parse_formula};
use rand::prelude::SliceRandom;
use std::path::PathBuf;
use std::process::Command;
use structopt::StructOpt;
use timely::dataflow::operators::capture::Event;
use timely::dataflow::operators::vec::UnorderedInput;
use timely::dataflow::operators::{Capture, Probe};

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
    //format!("(EXISTS b. (EVENTUALLY {} B(a,b))) UNTIL {} B(a,b)", &interval, interval1)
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
    format!(
        "(NOT (EXISTS a. ONCE A(b,a))) UNTIL {} ((NOT (EXISTS a. ONCE A(b,a))) UNTIL {} B(a,b))",
        interval, interval1
    )
    //format!("(NOT (EXISTS a. A(b,a))) UNTIL {} ((NOT (EXISTS a. A(b,a))) UNTIL {} B(a,b))", interval, interval1)
    //format!("((ONCE {} B(a,b)) AND (NOT (EVENTUALLY {} B(a,b))))", interval, interval1)
    //format!("((ONCE {} B(a,b)) OR ( (EVENTUALLY {} B(a,b))))", interval, interval1) fails for normal
    //format!("((B(a,b)) OR ( (EVENTUALLY {} B(a,b))))", interval1)
    //format!("((ONCE {} B(a,b)) AND (NOT (EXISTS b. (EVENTUALLY {} B(a,b)))))", interval, interval1)
}

fn linear(interval: String, interval1: String) -> String {
    //format!("((ONCE {} A(a,b)) AND B(b,c)) AND (ONCE {} C(c,d))", &interval, &interval1)
    //format!("EVENTUALLY {} (EVENTUALLY {} (B(a,b) OR C(a,b)))", &interval, &interval1)
    //format!("(EVENTUALLY [0, 20) (EXISTS a. B(b,a))) UNTIL {} ((EVENTUALLY [0, 20) (EXISTS a. C(b,a))) UNTIL {} B(a,b))", interval, interval1)
    //format!("((EXISTS a. B(b,a))) UNTIL {} ((EXISTS a. B(b,a)) UNTIL {} A(a,b))", interval, interval1)
    //format!("(EXISTS a. (ONCE [0, 10) BB(b,a))) UNTIL {} A(183275,b)", interval)
    //format!("(EVENTUALLY {} A(a,b)) AND (NOT (B(b,a)))", interval)
    //format!("(EXISTS a. A(b,a)) SINCE {} B(a,b)", interval)
    //format!("EXISTS data, dataid, dsid. (use(data, dataid, dsid) AND (NOT ((ONCE legal_grounds(dsid, data)) OR ((NOT ds_revoke(dsid, data)) SINCE ds_consent(dsid, data)))))")
    //format!("EXISTS data, dataid, dsid. (use(data, dataid, dsid) AND NOT ((ONCE legal_grounds(dsid, data)) OR (NOT ds_revoke(dsid, data) SINCE ds_consent(dsid, data))))")
    //format!("(EXISTS a. (ONCE [0, 5) B(b,a)) UNTIL {} A(a,b))", interval)
    format!("A(a,b) AND (EVENTUALLY [0, 100] A(a,b))")
    //format!("((EXISTS a. A(b,a))) SINCE {} (((EXISTS a. A(b,a))) SINCE {} B(a,b))", interval, interval1)
    //format!("(NOT (EXISTS a. A(b,a))) UNTIL {} ((NOT (EXISTS a. A(b,a))) UNTIL {} B(a,b))", interval, interval1)
}

fn neg_triangle(interval: String, interval1: String) -> String {
    format!(
        "((ONCE {} A(a,b)) AND B(b,c)) AND (NOT ONCE {} C(c,a))",
        &interval, &interval1
    )
}

fn triangle(interval: String, interval1: String) -> String {
    format!(
        "((ONCE {} A(a,b)) AND B(b,c)) AND (ONCE {} C(c,a))",
        &interval, &interval1
    )
}

fn star(interval: String, interval1: String) -> String {
    format!(
        "((ONCE {} A(a,b)) AND B(a,c)) AND ONCE {} C(a,d)",
        &interval, &interval1
    )
}

fn since_linear(interval: String, interval1: String) -> String {
    format!(
        "EXISTS b. (EXISTS a. A(a,b) SINCE {} B(b,c)) SINCE {} C(c,d)",
        &interval, &interval1
    )
}

fn since_neg_triangle(interval: String, interval1: String) -> String {
    format!(
        "EXISTS b. (EXISTS a. A(a,b) SINCE {} B(b,c)) SINCE {} C(c,a)",
        &interval, &interval1
    )
}

fn since_triangle(interval: String, interval1: String) -> String {
    format!(
        "EXISTS b. ((EXISTS a. EXISTS b. A(a,b)) SINCE {} B(b,c)) SINCE {} C(c,a)",
        &interval, &interval1
    )
}

fn since_star(interval: String, interval1: String) -> String {
    format!(
        "(EXISTS b. ((EXISTS a. A(a,b)) SINCE {} B(b,c))) SINCE {} C(c,d)",
        &interval, &interval1
    )
}

fn get_formula(name: &str, interval: String, interval1: String, is_since: bool) -> String {
    if is_since {
        match name {
            "Linear" => since_linear(interval, interval1),
            "Star" => since_star(interval, interval1),
            "Negated_Triangle" => since_neg_triangle(interval, interval1),
            "Triangle" => since_triangle(interval, interval1),
            _ => since_linear(interval, interval1),
        }
    } else {
        match name {
            "Linear" => linear(interval, interval1),
            "Star" => star(interval, interval1),
            "Negated_Triangle" => eventually(interval, interval1), //neg_triangle(interval, interval1),
            "Triangle" => triangle(interval, interval1),
            _ => linear(interval, interval1),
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
    } else {
        (str.clone(), str)
    };

    if let Ok(mut wf) = File::create(tim_file) {
        let _ = wf.write_all(tim_form.as_ref());
    } else {
        println!("timely file error");
    }

    if let Ok(mut wf) = File::create(mon_file) {
        let _ = wf.write_all(mon_form.as_ref());
    } else {
        println!("monpoly file error");
    }
}

fn main() {
    let num_runs = ProgArgs::from_args().n_runs;
    let num_workers = ProgArgs::from_args().worker;
    let data_specs = vec![50]; //, 100];//, 250];
    let is_since = false;
    match ProgArgs::from_args().since {
        0 => false,
        _ => true,
    };
    let formulas = vec!["Linear"]; //, "Star", "Triangle"];
    let intervals = vec![
        ("[1,*)", "[3,*)"),
        ("[12,*)", "[15,*)"),
        ("[11,*)", "[11,*)"),
        ("[33,*)", "[33,*)"),
        ("[1,*)", "[44,*)"),
    ];
    vec![
        ("[1,10)", "[3,*)"),
        ("[12,20)", "[15,*)"),
        ("[11,30)", "[11,*)"),
        ("[33,49)", "[33,*)"),
        ("[1,16)", "[44,*)"),
    ];

    //, ("[12,*)", "[0,7)"), ("[10,*)", "[0,*)")];
    vec![("[0,*)", "[0,*)")];
    vec![
        ("[0,10)", "[0,12)"),
        ("[0,15)", "[0,25)"),
        ("[0,12)", "[0,7)"),
        ("[0,4]", "[0,5]"),
    ];
    vec![
        ("[1,*)", "[3,*)"),
        ("[12,*)", "[15,*)"),
        ("[11,*)", "[11,*)"),
        ("[33,*)", "[33,*)"),
        ("[1,*)", "[44,*)"),
    ];
    vec![
        ("[1,10)", "[3,*)"),
        ("[12,20)", "[15,*)"),
        ("[11,30)", "[11,*)"),
        ("[33,49)", "[33,*)"),
        ("[1,16)", "[44,*)"),
    ]; //, ("[12,*)", "[0,7)"), ("[10,*)", "[0,*)")];
    vec![("[2,30)", "[3,30)")];
    vec![
        ("[0,2)", "[0,12)"),
        ("[2,30)", "[3,30)"),
        ("[10, 300)", "[0,300)"),
        ("[5,*)", "[0,1)"),
        ("[0,*)", "[0,2]"),
    ];
    vec![
        ("[1,*)", "[3,*)"),
        ("[12,*)", "[15,*)"),
        ("[11,*)", "[11,*)"),
        ("[33,*)", "[33,*)"),
        ("[1,*)", "[44,*)"),
        ("[0,3)", "[0,25)"),
        ("[0,12)", "[0,7)"),
        ("[0,*)", "[0,*)"),
        ("[1,1]", "[3,3]"),
        ("[9,11]", "[3,8]"),
        ("[16,18)", "[23,45)"),
        ("[6,8]", "[10,11]"),
    ];

    vec![("[1,1]", "[3,3]")];
    vec![
        ("[0,10)", "[0,12)"),
        ("[0,15)", "[0,25)"),
        ("[0,12)", "[0,7)"),
        ("[0,4]", "[0,5]"),
    ];
    vec![
        ("[0,999)", "[0,999)"),
        ("[12,*)", "[15,*)"),
        ("[11,*)", "[11,*)"),
        ("[33,*)", "[33,*)"),
        ("[1,*)", "[44,*)"),
    ];
    vec![
        ("[1,1]", "[0,3]"),
        ("[0,11]", "[3,8]"),
        ("[16,18)", "[0,12)"),
        ("[6,13)", "[0,11]"),
        ("[33,43)", "[33,50)"),
    ];
    vec![
        ("[1,1]", "[0,3]"),
        ("[0,11]", "[3,8]"),
        ("[16,18)", "[0,*)"),
        ("[6,*)", "[0,11]"),
        ("[33,*)", "[33,50)"),
    ];
    vec![
        ("[1,1]", "[3,3]"),
        ("[9,11]", "[3,8]"),
        ("[16,18)", "[23,45)"),
        ("[6,8]", "[10,11]"),
        ("[33,34)", "[33,50)"),
    ];
    vec![
        ("[0,12)", "[0,7)"),
        ("[0,4]", "[0,5]"),
        ("[0,0]", "[0,33]"),
        ("[0, 12]", "[0,50]"),
    ];
    vec![
        ("[0,*)", "[5,20]"),
        ("[1,1]", "[0,3]"),
        ("[0,11]", "[3,8]"),
        ("[16,18)", "[0,*)"),
    ];
    vec![
        ("[1,1]", "[0,3]"),
        ("[0,11]", "[3,8]"),
        ("[16,18)", "[0,*)"),
        ("[6,*)", "[0,11]"),
        ("[33,*)", "[33,50)"),
    ];
    vec![
        ("[1,1]", "[3,3]"),
        ("[9,11]", "[3,8]"),
        ("[16,18)", "[23,45)"),
        ("[6,8]", "[10,11]"),
        ("[33,34)", "[33,50)"),
    ];
    vec![
        ("[0,12)", "[0,7)"),
        ("[0,4]", "[0,5]"),
        ("[0,0]", "[0,33]"),
        ("[0, 12]", "[0,50]"),
    ];
    vec![
        ("[9,11]", "[3,8]"),
        ("[16,18)", "[23,45)"),
        ("[6,8]", "[10,11]"),
        ("[33,34)", "[33,50)"),
    ];
    vec![
        ("[0,12)", "[0,7)"),
        ("[0,4]", "[0,5]"),
        ("[0,0]", "[0,33]"),
        ("[0, 12]", "[0,50]"),
        ("[1,1]", "[3,3]"),
        ("[9,11]", "[3,8]"),
        ("[16,18)", "[23,45)"),
        ("[6,8]", "[10,11]"),
        ("[33,34)", "[33,50)"),
    ];
    vec![
        ("[1,1]", "[3,3]"),
        ("[9,11]", "[3,8]"),
        ("[16,18)", "[23,45)"),
        ("[6,8]", "[10,11]"),
        ("[33,34)", "[33,50)"),
    ];
    vec![
        ("[1,*)", "[3,*)"),
        ("[12,*)", "[15,*)"),
        ("[11,*)", "[11,*)"),
        ("[33,*)", "[33,*)"),
        ("[1,*)", "[44,*)"),
    ];
    vec![
        ("[1,1]", "[0,3]"),
        ("[0,11]", "[3,8]"),
        ("[16,18)", "[0,*)"),
        ("[6,*)", "[0,11]"),
        ("[33,*)", "[33,50)"),
    ];
    vec![
        ("[0,10)", "[0,7)"),
        ("[0,4]", "[0,5]"),
        ("[0,0]", "[0,0]"),
        ("[0, 25]", "[0,50]"),
    ];
    vec![
        ("[1,1]", "[3,3]"),
        ("[9,11]", "[3,8]"),
        ("[16,18)", "[23,45)"),
        ("[6,8]", "[10,11]"),
        ("[33,34)", "[33,50)"),
    ];
    vec![
        ("[9,11]", "[1,8]"),
        ("[11,12)", "[11,12)"),
        ("[6,8]", "[9,11]"),
        ("[33,34)", "[33,50)"),
    ];
    vec![
        ("[0,10)", "[0,7)"),
        ("[0,4]", "[0,5]"),
        ("[0,0]", "[0,0]"),
        ("[0, 25]", "[0,50]"),
    ];
    vec![
        ("[0,*)", "[0,*)"),
        ("[3,*)", "[4,*)"),
        ("[11,*)", "[11,*)"),
        ("[33,*)", "[33,*)"),
    ];
    vec![
        ("[0,4]", "[0,5]"),
        ("[0,10)", "[0,7)"),
        ("[0,0]", "[0,0]"),
        ("[0, 25]", "[0,50]"),
    ];
    vec![
        ("[9,11]", "[1,8]"),
        ("[11,12)", "[11,12)"),
        ("[0,0]", "[0,0]"),
        ("[0, 25]", "[0,50]"),
    ];
    vec![
        ("[0,*)", "[0,*)"),
        ("[3,*)", "[4,*)"),
        ("[11,*)", "[11,*)"),
        ("[33,*)", "[33,*)"),
    ];
    vec![
        ("[0,7]", "[0,7]"),
        ("[0,4]", "[0,5]"),
        ("[0,10)", "[0,7)"),
        ("[0,0]", "[0,0]"),
        ("[0, 25]", "[0,50]"),
    ];
    vec![
        ("[0,10]", "[0,10]"),
        ("[0,7)", "[0,7)"),
        ("[0,0]", "[0,0]"),
        ("[0, 50]", "[0,50]"),
    ];
    vec![
        ("[9,11]", "[1,8]"),
        ("[11,12)", "[11,12)"),
        ("[1,8]", "[9,11]"),
        ("[33,34)", "[33,50)"),
    ];
    vec![
        ("[0,*)", "[0,*)"),
        ("[3,*)", "[4,*)"),
        ("[11,*)", "[11,*)"),
        ("[33,*)", "[33,*)"),
    ];
    vec![
        ("[1,*)", "[1,*)"),
        ("[2,*)", "[4,*)"),
        ("[11,*)", "[11,*)"),
        ("[33,*)", "[33,*)"),
    ];
    vec![
        ("[1,8]", "[9,11]"),
        ("[11,12)", "[11,12)"),
        ("[33,34)", "[33,50)"),
    ];
    vec![
        ("[0,10]", "[0,10]"),
        ("[0,7)", "[0,7)"),
        ("[0,0]", "[0,0]"),
        ("[0, 50]", "[0,50]"),
    ];
    vec![
        ("[1,5)", "[1,*)"),
        ("[11,12)", "[11,*)"),
        ("[2,10)", "[2,*)"),
        ("[3,13)", "[4,*)"),
        ("[33,34)", "[33,*)"),
    ];
    vec![
        ("[1,*)", "[1,*)"),
        ("[2,*)", "[2,*)"),
        ("[3,*)", "[4,*)"),
        ("[11,*)", "[11,*)"),
        ("[33,*)", "[33,*)"),
    ];
    vec![
        ("[0,10]", "[0,10]"),
        ("[0,7)", "[0,7)"),
        ("[0,0]", "[0,0]"),
        ("[0, 50]", "[0,50]"),
    ];

    // create verification sets with verimon
    for formula in formulas.clone() {
        for interval in intervals.clone() {
            let form = get_formula(
                formula,
                interval.0.to_string(),
                interval.1.to_string(),
                is_since,
            );
            let path_data = format!("./data/{}/", formula.to_string());
            let sig = format!("./data/{}/sig.sig", formula);
            let form_name = format!("./data/{}/Formula.mon.mfotl", formula);
            let _ = prepare_formula(path_data, form.clone());
            for data in data_specs.clone() {
                println!(
                    " Generate Verify Set:\n  Size {:?} Formula {:?}",
                    data, form
                );
                match Command::new(PATH_TO_VERIMON)
                    .arg("-sig")
                    .arg(sig.clone())
                    .arg("-formula")
                    .arg(form_name.clone())
                    .arg("-verified")
                    .arg("-log")
                    .arg(&format!("./data/{formula}/verimon_{data}K"))
                    .output()
                {
                    Ok(x) => {
                        println!("{}", String::from_utf8_lossy(&x.stderr));
                        let data_file = format!(
                            "./data/{formula}/result_{data}K{}{}",
                            interval.0, interval.1
                        );
                        write_data_file(x, data_file, "".to_string(), false);
                    }
                    Err(_) => {}
                }
            }
        }
    }

    for formula_name in formulas.clone() {
        for interval in intervals.clone() {
            let formula = get_formula(
                formula_name,
                interval.0.to_string(),
                interval.1.to_string(),
                is_since,
            );
            println!("{}", formula);
            let functions = vec![
                ("".to_string(), InOrder),
                ("reverse_".to_string(), Reverse),
                ("reorder_epoch_".to_string(), OooEpoch),
                ("reorder_tuple_".to_string(), OooTuple),
                ("delay_input".to_string(), Delay),
            ];
            for i in 0..num_runs {
                for (name, mode) in functions.clone() {
                    for num in data_specs.clone() {
                        if name == "delay_input" {
                            for md in vec![2, 5] {
                                for sd in vec![5, 25] {
                                    //vec![5, 15, 25] {
                                    let path_data = format!(
                                        "./data/{}/{}K{}md{}sd_out_of_order.csv",
                                        formula_name, num, md, sd
                                    );
                                    println!("{}    run {:?}/{num_runs}", path_data, i + 1);
                                    let path_result = format!(
                                        "./data/{}/result_{}K{}{}",
                                        formula_name, num, interval.0, interval.1
                                    );
                                    input_function(
                                        formula.clone(),
                                        path_data.clone(),
                                        path_result.clone(),
                                        num_workers,
                                        mode,
                                    );
                                }
                            }
                        } else {
                            let path_data =
                                format!("./data/{}/{}{}K{}TS.csv", formula_name, name, num, num);
                            println!("{}    run {:?}/{num_runs}", path_data, i + 1);
                            let path_result = format!(
                                "./data/{}/result_{}K{}{}",
                                formula_name, num, interval.0, interval.1
                            );
                            input_function(
                                formula.clone(),
                                path_data.clone(),
                                path_result.clone(),
                                num_workers,
                                mode,
                            );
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

fn interleave_watermarks(events: &mut Vec<Segment>, watermarks: Vec<usize>) {
    if watermarks.is_empty() {
        return;
    }
    let mut indices = Vec::new();
    for wm in watermarks {
        let mut earliest_valid_index = 0usize;
        for (index, seg) in events.iter().enumerate() {
            let segment_tp = if let Segment::Seg(tp, _, _) = seg {
                *tp
            } else {
                panic!("Not a segment");
            };
            if segment_tp <= wm {
                earliest_valid_index = index + 1;
            }
        }
        indices.push((earliest_valid_index, Epoch(wm as i64)));
    }

    let mut off_set = 0usize;
    for (index, watermark) in indices {
        let insert_at = (index + off_set).min(events.len());
        events.insert(insert_at, watermark);
        off_set += 1;
    }
}

fn input_preprocessing(path_data: String, mode: InputMode) -> Vec<Segment> {
    fn _save_order(indices: Vec<usize>) {
        let mut file = File::create("/Users/krq770/CLionProjects/timelymon/order.txt").unwrap();
        let x = format!("{:?}", indices);
        let y = x.as_str();
        let _ = writeln!(file, "{}", y);
    }

    let raw_data = parse_file_to_segments(PathBuf::from(path_data.clone()));
    if InOrder == mode || Delay == mode {
        return raw_data;
    }

    let mut watermarks = vec![];
    let filtered_raw_data = raw_data
        .into_iter()
        .filter_map(|rd| match rd {
            Epoch(epoch) => {
                watermarks.push(epoch as usize);
                None
            }
            other => Some(other),
        })
        .collect::<Vec<_>>();

    if Reverse == mode {
        let mut tmp = filtered_raw_data;
        tmp.reverse();
        return tmp;
    }

    let filtered_raw_data = if OooEpoch == mode {
        filtered_raw_data
    } else {
        let mut flatten = Vec::new();
        for seg in filtered_raw_data {
            if let Segment::Seg(tp, ts, vals) = seg {
                for val in vals {
                    flatten.push(Segment::Seg(tp, ts, vec![val]));
                }
            }
        }
        flatten
    };

    let mut rng = rand::rng();
    let mut indices: Vec<usize> = (0..filtered_raw_data.len()).collect();
    indices.shuffle(&mut rng);

    // comment in to fix order of the last experiment
    //let indices = read_usize_vector_from_file();
    _save_order(indices.clone());

    let mut slots: Vec<Option<Segment>> = filtered_raw_data.into_iter().map(Some).collect();
    let mut new_raw_data = Vec::with_capacity(slots.len() + watermarks.len());
    for i in indices {
        if let Some(seg) = slots[i].take() {
            new_raw_data.push(seg);
        }
    }

    // insert watermarks
    interleave_watermarks(&mut new_raw_data, watermarks.clone());
    new_raw_data
}

fn input_function(
    policy: String,
    path_data: String,
    path_result: String,
    workers: usize,
    mode: InputMode,
) {
    let inputs = input_preprocessing(path_data, mode);

    let (send, recv) = std::sync::mpsc::channel();
    let send = std::sync::Arc::new(std::sync::Mutex::new(send));

    let exec_start = Instant::now();
    timely::execute(timely::Config::process(workers), move |worker| {
        let send = send.lock().unwrap().clone();
        let (mut input, mut cap, mut time_input, mut time_cap, _probe) = worker
            .dataflow::<TDataTime, _, _>(|scope| {
                let ((time_input, time_cap), time_stream) = scope.new_unordered_input();
                let ((input, input_cap), stream) = scope.new_unordered_input();

                let (_attrs, output) = create_dataflow::<TDataTime>(
                    parse_formula(&policy),
                    stream,
                    time_stream,
                    default_options(),
                );

                let (probe, output) = output.probe();
                output.capture_into(send);

                (input, input_cap, time_input, time_cap, probe)
            });

        let mut c = 0;
        let mut unique_tp = HashSet::new();
        if worker.index() == 0 {
            for input_val in &inputs {
                match input_val {
                    Epoch(wm) => {
                        let t = if wm < &0 { 0 } else { *wm as usize };
                        cap.downgrade(&TimePoint(t));
                        time_cap.downgrade(&TimePoint(t));
                    }
                    Segment::Seg(tp, ts, vals) => {
                        if ts.is_some() {
                            if Delay == mode || OooTuple == mode {
                                if !unique_tp.contains(&tp) {
                                    unique_tp.insert(tp);
                                    time_input
                                        .activate()
                                        .session(&time_cap.delayed(&TimePoint(*tp)))
                                        .give(ts.unwrap());
                                }
                            } else {
                                time_input
                                    .activate()
                                    .session(&time_cap.delayed(&TimePoint(*tp)))
                                    .give(ts.unwrap());
                            }
                        }

                        c += vals.len();
                        input
                            .activate()
                            .session(&cap.delayed(&TimePoint(*tp)))
                            .give_iterator(vals.into_iter());
                        if Delay == mode || OooTuple == mode {
                            if c > 500 {
                                worker.step();
                                c = 0;
                            }
                        } else {
                            worker.step();
                        }
                    }
                }
                worker.step();
            }
        }
    })
    .unwrap();
    let exec_elapsed = exec_start.elapsed().as_secs_f64();
    println!("timely::execute elapsed: {:.3}s", exec_elapsed);

    let mut c = 0;
    let mut tmp_res: HashMap<usize, Vec<Valuation>> = HashMap::new();
    for event in recv {
        if let Event::Messages(_time, data) = event {
            for (val, tps) in data {
                let tpss = flatten_transmission_ranges(tps);
                c += tpss.len();
                for tp in tpss {
                    tmp_res
                        .entry(tp)
                        .or_insert_with(|| Vec::new())
                        .push(val.clone());
                }
            }
        }
    }

    let actual_res = tmp_res.iter().map(|(tp, val)| (*tp, val.clone())).collect();
    let expected = parse_verimon_results(path_result, (false, 0));

    let tree = build_btree(actual_res);
    let l = tree.len();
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
