#[macro_use]

extern crate nom;

pub mod types;
pub mod dependency_graph;
mod parser;
mod constants;
mod subformula_extractor;
mod dependency;

pub use subformula_extractor::build_dependency_graph;
pub use parser::parse_formula;

pub fn main() {
    let input = "<@*.@|[0,2]";
    println!("Building syntax tree for {:?}...", input);
    let tree = parse_formula(input);
    
    println!("{:?}", tree);
    
    let graph = build_dependency_graph(&tree);
    
    println!("\nSubformulas:");
    for f in graph.issue_subformulas_set() {
        println!("{}", f.to_string());
    }
}
