extern crate structopt;
extern crate clap;
extern crate mfodl_monitor;

use std::env;
use std::env::set_current_dir;
use std::fs::File;
use std::io::{BufRead, Write};
use std::process::Command;
use structopt::StructOpt;
use mfodl_monitor::tools::shared_functions::{infuse_watermarks, verify_timely_result, write_data_file};

static PATH_TO_DYN: &str = "/Users/krq770/CLionProjects/timelymon/mfodl_monitor/data/Dynamic_Verify";
static PATH_TO_VERIMON: &str= "/Users/krq770/Desktop/Experiments_Stream_Monitor/monpoly/monpoly";
static MFOTL_FILE: &str = "f.mfotl";
static SIG_FILE: &str = "f.sig";
static PATH_TO_TRACE_GENERATOR: &str = "/Users/krq770/CLionProjects/timelymon/mfodl_monitor/tools/Generator/Generator.jar";
static PATH_TO_REPLAYER: &str = "/Users/krq770/CLionProjects/timelymon/mfodl_monitor/tools/Replayer/Replayer.jar";
static MAX_TS: usize = 500;
static PATH_TO_TIMELYMON: &str = "/Users/krq770/CLionProjects/timelymon/mfodl_monitor/target/release/timelymon";

#[derive(Debug, StructOpt)]
#[structopt(name = "Dynamic Verify", about = "Given a formula and signature, generate data and a verification set to compare to the tools output")]
pub struct ProgArgs {
    /// Policy string. Example: "((Once [0, 7] A(x,y)) && B(y,z)) && (~Eventually [0, 7] C(z, x))"
    formula: String,

    /// Data set file. Example: data/50K50TS.csv. If not set Timelymon will expect a data stream from stdin
    signature: String,

    ///Number of workers
    #[structopt(short, long, default_value = "1")]
    workers: usize,

    /// Step size of workers
    #[structopt(short, long, default_value = "1000")]
    step: usize,

    #[structopt(short, long, default_value = "0")]
    advanced_flow_control_off: usize,

    ///Number of runs
    #[structopt(short, long, default_value = "1")]
    runs: usize,
}

fn main() {
    env::set_var("RUST_BACKTRACE", "1");
    let args = ProgArgs::from_args();

    let formula = args.formula;
    let signature = args.signature;
    let workers = args.workers;
    let runs = args.runs;
    let step = args.step;
    let advanced_flow_control = args.advanced_flow_control_off;

    let _ = set_current_dir(PATH_TO_DYN);
    prepare_formula(formula.clone());
    prepare_signature(signature);

    let ts = vec![50,100,250];
    for s in ts.clone() {
        println!("Create data set: {s}");
        generate_data("f".to_string(), s);
    }

    for s in ts {
        println!("Verify {s}");
        dynamic_verify(formula.clone(), workers, s, runs as i32, advanced_flow_control);
    }
}

fn dynamic_verify(formula: String, worker: usize, t: i32, num_runs: i32, advanced_flow_control: usize) {
    for n in 0..num_runs {
        println!("  Run {:?}/{num_runs}", n+1);
        match Command::new(PATH_TO_TIMELYMON).arg(&formula)
            .arg("-m").arg("0")
            .arg("-o").arg(&format!("timely_res_f_{t}.txt"))
            .arg("-w").arg(&format!("{worker}"))
            .arg("--advanced-flow-control-off").arg(format!("{:?}", advanced_flow_control))
            .arg(&format!("wm_f_{t}.csv"))
            .output() {
            Ok(output) => {
                //println!("status: {}", output.status);
                println!("{}", String::from_utf8_lossy(&output.stdout));
                //println!("stderr: {}", String::from_utf8_lossy(&output.stderr));
            }
            Err(_) => {}
        }

        if !verify_timely_result(format!("result_verimon_f_{t}"), t) {
            println!("----------------------------------------------------------------------------- False");
            panic!();
        }
    }
}

fn generate_data(file_name: String, t: i32) {
    match Command::new("java")
        .arg("-cp").arg(PATH_TO_TRACE_GENERATOR).arg("org.example.CsvStreamGenerator")
        .arg("-sig").arg("f.sig")
        .arg("-x").arg("1.0")
        .arg("-e").arg("1000")
        .arg(&format!("{t}")).output() {
        Ok(x) => {
            let data_file = format!("{file_name}_{t}");
            write_data_file(x, data_file, ".csv".to_string(), false);
        }
        Err(_) => {}
    }

    match Command::new("java")
        .arg("-cp").arg(PATH_TO_REPLAYER).arg("org.example.Replayer")
        .arg("-f").arg("verimon")
        .arg("-a").arg("0")
        .arg(&format!("{file_name}_{t}.csv")).output() {
        Ok(x) => {
            let data_file = format!("verimon_{file_name}_{t}");
            write_data_file(x, data_file, "".to_string(), true);
        }
        Err(_) => {}
    }

    // create verification set
    match Command::new(PATH_TO_VERIMON).arg("-sig")
        .arg(SIG_FILE).arg("-formula")
        .arg(MFOTL_FILE).arg("-verified").arg("-log")
        .arg(&format!("verimon_{file_name}_{t}")).output() {
        Ok(x) => {
            let data_file = format!("result_verimon_{file_name}_{t}");
            write_data_file(x, data_file, "".to_string(), false);
        }
        Err(_) => {}
    }

    infuse_watermarks(format!("{file_name}_{t}.csv"));
}


fn prepare_formula(str: String) {
    if let Ok(mut wf) = File::create("f.mfotl".to_string()) {
        let _ = wf.write_all(str.as_ref());
    }
}

fn prepare_signature(str: String) {
    if let Ok(mut wf) = File::create("f.sig".to_string()) {
        let res : Vec<&str> = str.split(";").collect();
        for r in res {
            let _ = wf.write(format!("{}\n", r).as_ref());
        }
    }
}