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
use std::io;
use std::process::{Command, Output};
use nom::IResult::*;

// todo two modes, a fixes n formula experiment and a randomized testing framework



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

                    match Command::new(path_to_formula_generator).args(args).output() {
                        Ok(x) => {
                            let (sig, mfotl) = parse_gen_fma_output(x);
                            //let output_path =
                            //println!("ops {op} fv {fv} max_lb {max_lb} max_int {max_rb}");
                            write_gen_fma_output(sig, mfotl, output_name);
                        }
                        Err(x) => { println!("err {:?}", x) }
                    };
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

        // generate signatures
        // generate data for these signatures

    // generate verimon result

    // store all in directory for each section

    // in-order, maximum delay
        // count a head of time
        // 5 runs, 1,2,4,6
}