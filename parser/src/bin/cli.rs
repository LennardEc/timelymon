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
                
                let check = &l[0..4] == "subf";
                if check {
                    l = (&l[5..]).into();
                }

                let f = parse_formula(&l);
                println!("{}", f.to_string());
                
                if(check) {
                    let mut h = HashSet::new();
                    extract_subformulas(f, &mut h);
                    
                    println!("\nSubformulas:");
                    let mut i = 1;
                    for elem in h {
                        println!("{}. {}", i, elem.to_string());
                        i+=1;
                    }
                }
            },
            std::result::Result::Err(_) => {println!("Something went wrong. Retrying...");}
    
        }
    }
}
