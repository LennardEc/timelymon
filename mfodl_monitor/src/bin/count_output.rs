extern crate structopt;
extern crate mfodl_monitor;
extern crate clap;

use structopt::StructOpt;
use mfodl_monitor::tools::count_ahead::count_ahead;

#[derive(Debug, StructOpt)]
#[structopt(name = "Count ahead", about = "Compare the output for each time point")]
pub struct ProgArgs {
    timely_data_file: String,

    monpoly_data_file: String,

    signature: String,

    policy_file: String,

    #[structopt(short, long, default_value = "1")]
    workers: usize,
}

fn main() {
    let args = ProgArgs::from_args();
    let res = count_ahead(
        args.timely_data_file,
        args.monpoly_data_file,
        args.signature,
        args.policy_file,
        args.workers
    );

    if let Some((min, max, avg)) = res {
        println!("Min: {:?}\nMax: {:?}\nAvg: {:?}", min, max, avg);
    } else {
        println!("Error");
    }
}