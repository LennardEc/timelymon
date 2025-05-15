#![allow(dead_code)]

extern crate ooomonitor;
extern crate rand;
extern crate structopt;
extern crate timely;
extern crate nom;
extern crate itertools;
extern crate num_format;

use std::collections::hash_map::Entry::{Occupied, Vacant};
use std::collections::HashMap;
use std::env;
use std::fs::File;
use std::io::{BufRead, BufReader};
use itertools::Itertools;
use structopt::StructOpt;
use ooomonitor::parser::csv_parser::{parser_extended_wrapper, ParserReturn};
use num_format::{Locale, ToFormattedString};
use ooomonitor::Formula;


#[derive(Debug, StructOpt)]
#[structopt(name = "Log Analyzer", about = "A tool to collect statistics about a log file.")]
pub struct ProgArgs {
    path: String,
}

fn main() {
    env::set_var("RUST_BACKTRACE", "1");
    let path = ProgArgs::from_args().path;

    let mut events_per_timepoint: HashMap<usize, usize> = HashMap::new();
    let mut types_of_events: HashMap<String, usize> = HashMap::new();

    if let Ok(f) = File::open(path) {
        for line_res in BufReader::new(f).lines() {
            if let Ok(line) = line_res {
                match parser_extended_wrapper(line) {
                    ParserReturn::Data(tp, _ts, val) => {
                        match events_per_timepoint.entry(tp) {
                            Occupied(mut entry) => {
                                let value = entry.get_mut();
                                *value += 1;
                            }
                            Vacant(entry) => { entry.insert(1); }
                        }

                        match val {
                            Formula::Fact(name, _) => {
                                match types_of_events.entry(name) {
                                    Occupied(mut entry) => {
                                        let value = entry.get_mut();
                                        *value += 1;
                                    }
                                    Vacant(entry) => { entry.insert(1); }
                                }
                            }
                            _ => {}
                        }
                    }
                    _ => {}
                }
            }
        }
    }

    stats_events_per_timepoints(events_per_timepoint, types_of_events);
}

fn stats_events_per_timepoints(events_per_timepoints: HashMap<usize, usize>, types_of_events: HashMap<String, usize>) {
    if events_per_timepoints.len() == 0 {
        return;
    }

    let mut min_val = *events_per_timepoints.get(&0).unwrap_or(&0usize);
    let mut min_tp = 0usize;

    let mut max_val = *events_per_timepoints.get(&0).unwrap_or(&0usize);
    let mut max_tp = 0usize;

    let mut sum = 0usize;
    for (tp, c) in events_per_timepoints.iter().sorted() {
        sum += c;

        if *c < min_val {
            min_val = *c;
            min_tp = *tp;
        }

        if *c > max_val {
            max_val = *c;
            max_tp = *tp;
        }
    }
    let avg = sum as f64 / events_per_timepoints.len() as f64;

    println!("Events per Timepoint:");
    println!(" Total Number of Events        {}", sum.to_formatted_string(&Locale::de));
    println!(" Number of Timepoints          {}", events_per_timepoints.len().to_formatted_string(&Locale::de));
    println!(" Average Events per Timepoint  {:?}", avg);
    println!(" Maximum Events per Timepoint  {} (@{:?})", max_val.to_formatted_string(&Locale::de), max_tp);
    println!(" Minimum Events per Timepoint  {} (@{:?})", min_val.to_formatted_string(&Locale::de), min_tp);


    println!("\n\nEvent distribution:");
    for (name, count) in types_of_events.iter().sorted() {
        println!(" Event: {name}\n   Count: {count}\n   Percentage: {:.3}%", (*count as f64 / sum as f64)*100.0);
    }
}
