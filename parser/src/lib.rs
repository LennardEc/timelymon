#[macro_use]

extern crate nom;

pub mod types;
mod parser;
mod constants;
mod subformula_extractor;
mod dependency;

use parser::formula;
use types::Formula;
use dependency::Dependency;
use nom::IResult::Done;
use std::hash::Hash;
use std::collections::HashSet;
use std::collections::HashMap;

pub fn parse_formula(s: &str) -> Formula {
    let res = formula(s);
    match res {
        Done(_i, o) => return o,
        _ => return Formula::FormulaError
    }
}

pub fn build_dependency_graph(f: Formula) -> (u64, HashMap<u64,Dependency>) {
    let mut h = HashMap::new();
    let formula_dep = subformula_extractor::build_dependency_graph(f, &mut h);
    return (formula_dep, h);
}

pub fn main() {
    let input = "p(5)&&p(6)&&p(5)&&p(x)";
    println!("Building syntax tree for {:?}...", input);
    let tree = parse_formula(input);
    
    println!("{:?}", tree.to_string());
    
    let mut h = HashMap::new();
    subformula_extractor::build_dependency_graph(tree, &mut h);
    
    println!("\nSubformulas:");
    for (key, value) in h.clone() {
        println!("{}", value.to_string(&h));
    }
}
