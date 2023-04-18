#[macro_use]
extern crate nom;
extern crate mfodl_monitor;
#[macro_use]
extern crate text_io;

use nom::IResult::*;
use nom::{digit, alphanumeric};
use std::io::BufReader;
use std::io::BufWriter;
use std::io::BufRead;
use std::io::Write;
use std::fs::File;
use std::env;
use mfodl_monitor::{Formula};
use mfodl_monitor::parser::formula_syntax_tree::{Arg, build_fact_args};

                
fn main() {   
    let args: Vec<String> = env::args().collect();
    let path = args[1].clone();
    if let Ok(f) = File::open(path) {
        let mut file = BufReader::new(&f);
         let mut write_f = File::create("./data/whole_data");
         if let Ok(mut w_f) = write_f {
             let mut write_file = BufWriter::new(&w_f);
             for line in file.lines() {
                let l = line.unwrap();
                match parse_command(&l) {
                    Done(_a, (f, tp, ts)) => {
                        let new_line = format!("{} {} {}\n", tp, ts, f.to_string());
                        if let Ok(b) = write_file.write(new_line.as_bytes()) {
                        } else {
                           println!("Could not write line: {}", l.to_string());
                        }
                    },
                    Error(m) => {
                    },
                    Incomplete(m) => {
                    }
                }
            }
        }
    }
}

fn parse_csv_file_to_vec(path : String) {
    if let Ok(f) = File::open(path) {
        let mut file = BufReader::new(&f);
        //let mut write_f = File::create("./data/whole_data");
        if let Ok(mut w_f) = write_f {
            //let mut write_file = BufWriter::new(&w_f);
            for line in file.lines() {
                let l = line.unwrap();
                match parse_command(&l) {
                    Done(_a, (f, tp, ts)) => {
                        let new_line = format!("{} {} {}\n", tp, ts, f.to_string());

                        /*if let Ok(b) = write_file.write(new_line.as_bytes()) {
                        } else {
                            println!("Could not write line: {}", l.to_string());
                        }*/
                    },
                    Error(m) => {
                    },
                    Incomplete(m) => {
                    }
                }
            }
        }
    }
}

named!(parse_command<&str, (Formula, usize, usize)>,
    ws!(do_parse!(
        command: take_until!(",") >>
        char!(',') >>
        tag!("tp") >>
        char!('=') >>
        tp: digit >>
        char!(',') >>
        tag!("ts") >>
        char!('=') >>
        ts: digit >>
        char!(',') >>
        alphanumeric >>
        char!('=') >>
        args: separated_list_complete!(attr_name, arg) >>
        (build_fact_args(command, args), tp.parse::<usize>().unwrap(), ts.parse::<usize>().unwrap())
    ))
);

named!(attr_name<&str, &str>,
    ws!(do_parse!(
        tag!(",") >>
        name: alphanumeric >>
        tag!("=") >>
        (name)
    ))       
);

named!(arg<&str, Arg>,
    ws!(alt!(
        number | string | unknown
    ))       
);

named!(unknown<&str, Arg>,
    ws!(do_parse!(
        tag!("[unknown]") >>
        (Arg::Str("[unknown]".to_string()))
    ))
);

named!(string<&str, Arg>,
    ws!(do_parse!(
        s: alt_complete!(
            ws!(do_parse!(
                char!('"') >>
                s: take_until!("\"")>>
                (s)
            ))
            | alphanumeric
            ) >>
        (Arg::Str(s.to_string()))
    ))       
);

named!(number<&str, Arg>,
    ws!(do_parse!(
        n: digit >>
        (Arg::Int(n.parse::<i32>().unwrap()))
    ))       
);

