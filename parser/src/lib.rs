#[macro_use]

extern crate nom;

pub mod types;
mod parser;
mod constants;
mod subformula_extractor;

use parser::formula;
use types::Formula;
use nom::IResult::Done;
use std::hash::Hash;

pub fn parse_formula(s: &str) -> Formula {
    let res = formula(s);
    match res {
        Done(_i, o) => return o,
        _ => return Formula::FormulaError
    }
}

pub fn main() {
    let input = "<p(5)?.p(4)?*.t(5)?|[0, 0]";
    println!("Bulding syntax tree for {:?}...", input);
    let res = parse_formula(input);
    println!("{:?}", res);
}
