#[macro_use]
#[allow(unused_must_use)]

extern crate text_io;
extern crate parser;

use std::io;
use std::io::Write;
use parser::parse_formula;

/// This is intended to run an interactive prompt for the MFODL parser. 
/// Writing 'q' exits the prompt.
/// Writing anything else will try to parse it as an MFODL formula and give a result:
///  - The parsed syntax tree, if the formula is correct,
///  - ErrorFormula, otherwise.
fn main() {
    println!("Please enter your query:");
    loop {
        print!("> ");
        io::stdout().flush();

        let l: String = read!("{}\n");
        if l == "q" {
            return;
        }
        let f = parse_formula(&l);
        println!("{:?}", f);
    }
}
