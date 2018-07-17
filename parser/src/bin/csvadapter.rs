#[macro_use]
extern crate nom;
extern crate parser;

use nom::IResult::*;
use nom::{digit, alphanumeric};
use std::io::BufReader;
use std::io::BufRead;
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
        for line in file.lines() {
            let l = line.unwrap();
            println!("line: {}", l);
            match parse_command(&l) {
                Done(a, f) => {
                println!("{}", f.to_string()); 
                },
                Error(m) => {
                    println!("Error: {:?}", m);
                },
                Incomplete(m) => {
                    println!("Incomplete: {:?}", m);
                }
            }
        }           
    }
}   

named!(parse_command<&str, Formula>,
    ws!(do_parse!(
        command: alphanumeric >>
        tag!(",") >>
        alphanumeric >>
        tag!("=") >>
        args: separated_list_complete!(attr_name, arg) >>
        (build_fact_args(command, args))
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
        number| string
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

