extern crate mfodl_monitor;
extern crate timely;
extern crate clap;
extern crate nom;

use std::fs::{DirBuilder, File};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use timely::dataflow::operators::{Capture, Probe, UnorderedInput};
use mfodl_monitor::parser::csv_parser::{parse_gen_fma_wrapper};

use std::env::{current_dir, set_current_dir};
use std::fmt::format;
use std::{io, thread};
use std::process::{Command, Output};
use std::time::{Duration, Instant};
use nom::IResult::*;

// todo two modes, a fixes n formula experiment and a randomized testing framework

fn create_base_data_set(path_to_experiments: &str, op: i32, fv: i32, output_name: String, t: i32) {
    // create data set: docker can timeout hence 1 min limit
    let command = "docker";
    let darg0 = "run";
    let darg1 = "-iv";
    let dval1 = format!("{path_to_experiments}/Operators_{op}/Free_variables_{fv}/{output_name}:/work");
    let dval11 = "infsec/benchmark:latest";
    let darg2 = "generator";
    let darg3 = "-sig";
    let dval3 = format!("{output_name}.sig");
    let darg4 = "-e";
    let dval4 = "1000";
    let dval5 = format!("{t}");
    let dargs = vec![darg0, darg1, &dval1,dval11, darg2, darg3, &dval3, darg4, dval4, &dval5];

    // Check the result
    match Command::new(command).args(&dargs).output() {
        Ok(x) => {
            let data_file = format!("{output_name}_{t}");
            write_data_file(x, data_file);
        }
        Err(_) => {}
    }
}


fn parse_gen_fma_output(out: Output) -> (String, String) {
    let output_str = String::from_utf8_lossy(&out.stdout).to_string();
    parse_gen_fma_wrapper(output_str)
}

fn write_gen_fma_output(sig: String, mfotl: String, name: String) {
    let sig_name = format!("{name}.sig");
    let mut file = File::create(sig_name);
    if let Ok(mut wf) = file {
        wf.write_all(sig.as_ref());
    }

    let mfotl_name = format!("{name}.mfotl");
    let mut file = File::create(mfotl_name);
    if let Ok(mut wf) = file {
        wf.write_all(mfotl.as_ref());
    }
}

fn write_data_file(out: Output, name: String) {
    let output_str = String::from_utf8_lossy(&out.stdout).to_string();
    let new_name = format!("{name}.csv");
    let mut file = File::create(new_name);
    if let Ok(mut wf) = file {
        wf.write_all(output_str.as_ref());
    }
}

fn main() {
    let path_to_experiments = "/Users/krq770/CLionProjects/timelymon/mfodl_monitor/data/Experiments";
    let path_to_formula_generator = "/Users/krq770/Desktop/Experiments_Stream_Monitor/monpoly/_build/default/tools/gen_fma.exe";
    let path_to_verimon = "/Users/krq770/Desktop/Experiments_Stream_Monitor/monpoly";
    //let path_to_trace_generator =

    let operators = vec![10, 20, 30, 40, 50, 60, 70, 80, 90, 100];
    let free_variables = vec![5, 10, 15, 20];
    let trace_len = vec![50, 100, 250];
    let num_formulas = 1;
    let max_lb = 0;
    let max_rb = 500;


    // generate formula and signature
    set_current_dir(path_to_experiments);
    for op in operators {
        let name = format!("Operators_{}", op);
        let dir_name = Path::new(&name);
        if !Path::exists(dir_name) {
            DirBuilder::new().create(dir_name);
        }

        //set_current_dir(dir_name);
        //println!("{:?}", current_dir());
        for fv in free_variables.clone() {
            set_current_dir(dir_name);
            //println!("   Free vars {fv} {:?}", current_dir());
            let name = format!("Free_variables_{fv}");
            let sub_dir_name = Path::new(&name);
            if !Path::exists(sub_dir_name) {
                DirBuilder::new().create(sub_dir_name);
            }

            set_current_dir(sub_dir_name);
            //println!("      in fv {fv} {:?}", current_dir());

            for i in 0..num_formulas {
                let name = format!("op{op}fv{fv}i{i}");
                let sub_dir_name1 = Path::new(&name);

                if !Path::exists(sub_dir_name1) {
                    DirBuilder::new().recursive(true).create(sub_dir_name1);
                    set_current_dir(&sub_dir_name1);

                    let arg0 = format!("-nolet");
                    let arg1 = format!("-size");
                    let val1 = format!("{op}");
                    let arg2 = format!("-free_vars");
                    let val2 = format!("{fv}");
                    let arg3 = format!("-max_lb");
                    let val3 = format!("{max_lb}");
                    let arg4 = format!("-max_interval");
                    let val4 = format!("{max_rb}");
                    let output_name = format!("op{}fv{}i{}", op, fv, i);
                    let args = vec![arg0, arg1, val1, arg2, val2, arg3, val3, arg4, val4];

                    // populate file if either non-existent or empty
                    if !Path::exists(Path::new(&output_name)) {
                        match Command::new(path_to_formula_generator).args(args).output() {
                            Ok(x) => {
                                let (sig, mfotl) = parse_gen_fma_output(x);
                                write_gen_fma_output(sig, mfotl, output_name.clone());

                                let mut is_empty = false;
                                let mut file = File::open(output_name);
                                if let Ok(wf) = file {
                                    is_empty = (wf.metadata().unwrap().len() == 0);
                                }

                                for t in trace_len.clone() {
                                    if !Path::exists(Path::new(&output_name)) || (Path::exists(Path::new(&output_name)) && is_empty)

                                    create_base_data_set(path_to_experiments, op, fv, output_name.clone(), t);
                                }
                                // create verify set
                            }
                            Err(x) => { println!("err {:?}", x) }
                        };
                    }
                }

                set_current_dir(sub_dir_name1);
                //println!("   write files in {:?}", current_dir());

                let setback_path = format!("{path_to_experiments}/Operators_{op}/Free_variables_{fv}");
                set_current_dir(setback_path);
                //println!("Setback {:?}", current_dir());
            }

            let setback_path = format!("{path_to_experiments}/Operators_{op}");
            set_current_dir(setback_path);
            //println!("Setback {:?}", current_dir());
        }
        set_current_dir(path_to_experiments);
        //println!("{:?}", current_dir());
    }

    // in-order, maximum delay
        // count a head of time
        // 5 runs, 1,2,4,6
}