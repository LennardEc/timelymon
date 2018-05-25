#[macro_use]

extern crate text_io;
extern crate parser;

use std::io;
use std::io::Write;
use std::collections::HashSet;
use parser::*;

/// This is intended to run an interactive prompt for the MFODL parser. 
/// Writing 'q' exits the prompt.
/// Writing anything else will try to parse it as an MFODL formula and give a result:
///  - The parsed syntax tree, if the formula is correct,
///  - ErrorFormula, otherwise.
fn main() {
    println!("Please enter your query:");
    loop {
        print!("> ");

        // Need to flush because otherwise the commands get buffered and the '>'
        // is not printed until after the user has typed in his input.
        match io::stdout().flush() {
            std::result::Result::Ok(_) => {
                let mut l: String = read!("{}\n");
                if l == "q" {
                    return;
                }
                
                let subf = &l[0..4] == "subf";
                let graph = &l[0..5] == "graph";
                if subf {
                    l = (&l[5..]).into();
                } else if graph  { 
                    l = (&l[6..]).into();
                }

                let f = parse_formula(&l);
                println!("{}", f.to_string());
               
                let (root_hash, map) = build_dependency_graph(f);
                
                if subf {
                    println!("\nSubformulas:");
                    for (key, value) in map.clone() {
                        println!("{}", value.f.to_string());
                    }
                }

                if graph {
                    println!("\nGraph:\n");
                    for (key, value) in map.clone() {
                        println!("{}", value.to_string(&map));
                    }
                }
            },
            std::result::Result::Err(_) => {println!("Something went wrong. Retrying...");}
    
        }
    }
}
