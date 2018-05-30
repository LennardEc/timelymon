#[macro_use]

extern crate nom;

pub mod types;
pub mod dependency_graph;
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
use dependency_graph::DependencyGraph;

pub fn parse_formula(s: &str) -> Formula {
    let res = formula(s);
    match res {
        Done(_i, o) => return o,
        _ => return Formula::FormulaError
    }
}

pub fn build_dependency_graph(f: Formula) -> DependencyGraph {
    subformula_extractor::build_dependency_graph(&f)
}

pub fn main() {
    let input = "<@*.@|[0,2]";
    println!("Building syntax tree for {:?}...", input);
    let tree = parse_formula(input);
    
    println!("{:?}", tree);
    
    let graph = build_dependency_graph(tree);
    
    println!("\nSubformulas:");
    for f in graph.issue_subformulas_set() {
        println!("{}", f.to_string());
    }
}
