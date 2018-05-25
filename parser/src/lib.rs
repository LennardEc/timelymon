#[macro_use]

extern crate nom;

pub mod types;
mod parser;
mod constants;
mod subformula_extractor;
mod dependency;

use parser::formula;
use types::Formula;
use nom::IResult::Done;
use std::hash::Hash;
use std::collections::HashSet;

pub fn parse_formula(s: &str) -> Formula {
    let res = formula(s);
    match res {
        Done(_i, o) => return o,
        _ => return Formula::FormulaError
    }
}

pub fn extract_subformulas(f: Formula, h: &mut HashSet<Formula>) {
    subformula_extractor::extract_subformulas(f, h)
}

pub fn main() {
    let input = "<p(5)&&p(6)?|";
    println!("Building syntax tree for {:?}...", input);
    let tree = parse_formula(input);
    
    println!("{:?}", tree.to_string());
    
    let mut h = HashSet::new();
    subformula_extractor::extract_subformulas(tree, &mut h);
    
    println!("\nSubformulas:");
    for elem in h {
        println!("{}", elem.to_string());
    }
}
