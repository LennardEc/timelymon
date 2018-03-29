#[macro_use]

extern crate nom;

mod types;
mod parser;
mod tests;

use parser::formula;
use types::Formula;
use nom::IResult::Done;

pub fn parse_formula(s: &str) -> Formula {
    let res = formula(s);
    match res {
        Done(i, o) => return o,
        _ => return Formula::FormulaError
    }
}

pub fn main() {
    let input = "<t(5)?*|[0, 0]";
    println!("Bulding syntax tree for {:?}...", input);
    let res = formula(input);
    println!("{:?}", res);
}
