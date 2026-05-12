extern crate nom;
extern crate ooomonitor;
extern crate rand;
extern crate structopt;
extern crate timely;

use std::path::Path;
use std::println;

use ooomonitor::parser::csv_parser::{parse_timelymon_results, parse_verimon_results};
use ooomonitor::tools::shared_functions::verify_results;
use structopt::StructOpt;

#[derive(Debug, StructOpt)]
#[structopt(name = "Compare", about = "Compare two result files")]
pub struct ProgArgs {
    first_file: String,
    second_file: String,

    #[structopt(long, default_value = "0")]
    mode1: usize,
    #[structopt(short, long, default_value = "1")]
    mode2: usize,
}

fn main() {
    let args = ProgArgs::from_args();

    let f1 = args.first_file;
    let f2 = args.second_file;

    let f1_path = Path::new(&f1);
    let f2_path = Path::new(&f2);
    if Path::exists(f1_path) && Path::exists(f2_path) {
        let res1 = if args.mode1 == 0 {
            parse_timelymon_results(f1)
        } else {
            parse_verimon_results(f1, (false, 0))
        };
        println!("File 1 parsed Tps: {:?}", res1.len());

        let res2 = if args.mode2 == 1 {
            parse_verimon_results(f2, (false, 0))
        } else {
            parse_timelymon_results(f2)
        };
        println!("File 2 parsed Tps {:?}", res2.len());

        assert!(verify_results(res1, res2));
        println!("Verified");
    } else {
        let e0 = Path::exists(f1_path);
        let e1 = Path::exists(f2_path);
        if !e0 && !e1 {
            panic!("Both files ({:?}, {:?}) cannot be accessed", f1, f2)
        } else if !e0 {
            panic!("First file ({:?}) cannot be accessed", f1)
        } else {
            panic!("Second file ({:?}) cannot be accessed", f2)
        }
    };
}
