#[macro_use]
extern crate nom;
extern crate parser;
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
use parser::{Formula};
use parser::Formula::*;
use parser::types::{Arg, build_fact_args};

                
fn main() {   
    let args: Vec<String> = env::args().collect();
    let path = args[1].clone();
    println!("path: {}", path);
    if let Ok(f) = File::open(path) {
        println!("Opened file");
        let mut file = BufReader::new(&f);
         let mut write_f = File::create("data/one_day.txt");
         if let Ok(mut w_f) = write_f {
             let mut write_file = BufWriter::new(&w_f);
             for line in file.lines() {
  //          loop {
  //              let mut l: String = read!("{}\n");
  //              if l == "q" {
  //                  break;
  //              }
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

named!(parse_command<&str, (Formula, usize, usize)>,
    ws!(do_parse!(
        command: alphanumeric >>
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

