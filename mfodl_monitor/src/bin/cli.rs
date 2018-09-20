#[macro_use]
extern crate text_io;
extern crate mfodl_monitor;
extern crate timely;
extern crate rustyline;

use std::io;
use std::fs::File;
use std::io::Write;
use std::io::BufRead;
use std::io::BufReader;
use std::collections::HashMap;

use rustyline::error::ReadlineError;
use rustyline::Editor;

use mfodl_monitor::TS;
use mfodl_monitor::Expr;
use mfodl_monitor::Formula;
use mfodl_monitor::Formula::*;
use mfodl_monitor::parse_formula;
use mfodl_monitor::monitor_start;
use mfodl_monitor::build_dependency_graph;
use mfodl_monitor::generate_evaluation_plan;

/// This is intended to run an interactive prompt for the MFODL mfodl_monitor. 
/// Writing 'q' exits the prompt.
/// Writing anything else will try to parse it as an MFODL formula and give a result:
///  - The parsed syntax tree, if the formula is correct,
///  - ErrorFormula, otherwise.
fn main() {
    let mut rl = Editor::<()>::new();
    if rl.load_history("cli_history.txt").is_err() {
        println!("No previous history.");
    }
    print!("{}[2J", 27 as char);
    println!("Please enter your query:");
    loop {
        let readline = rl.readline("> ");
        match readline {
            Ok(l) => {
                rl.add_history_entry(l.as_ref());
                
                let mut args: Vec<&str> = l.splitn(2, ' ').collect();
                let command: &str = args.get(0).unwrap();

                if !is_command(command) {
                    let formula_string = args.join("");
                    println!("{}", parse_formula(&formula_string));
                    continue;
                }
               
                if command == "q" {
                    break;
                }
                
                let f = parse_formula(&args.get(1).unwrap_or(&&command.clone()[..]));
                println!("{}", f.to_string());

                match &command[..] {
                    "q" => return,
                    "subf" => {
                        let graph = build_dependency_graph(&f);
                        println!("\nSubformulas:");
                        
                        for f in graph.get_all_subformulas() {
                            println!("{}", f.to_string());
                        }
                    },
                    "graph" => {
                        let graph = build_dependency_graph(&f);
                        
                        println!("\nGraph:\n");
                        println!("{}", graph.to_string());
                    },
                    "allplans" => {
                        let plan = generate_evaluation_plan(&f);
                       
                        println!("\nAll evaluation plans: \n");
                        println!("{}", plan.to_string())
                    
                    },
                    "monitor" => {
                        monitor_start(f.to_string(), "./data/dummy_data".to_owned());
                    }
                    _ => ()
                }
            },
            Err(ReadlineError::Interrupted) => {
                println!("CTRL-C");
                break
            },
            Err(ReadlineError::Eof) => {
                println!("CTRL-D");
                break
            },
            Err(err) => {
                println!("Error: {:?}", err);
                break
            }
        }
    }
    rl.save_history("cli_history.txt").unwrap();
}

fn is_command(s: &str) -> bool {
    match s {
        "q" | "subf" | "graph" | "monitor" | "allplans" => true,
        _ => false
    }
}
