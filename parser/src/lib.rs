#[macro_use]

extern crate nom;
extern crate timely;

pub mod types;
pub mod dependency_graph;
mod parser;
mod constants;
mod subformula_extractor;
mod dependency;
mod operators;

pub use subformula_extractor::build_dependency_graph;
pub use parser::parse_formula;

use timely::dataflow::operators::Capture;
use timely::dataflow::operators::ToStream;
use timely::dataflow::operators::capture::Event::Messages;

use operators::Join;

pub fn main() {
    main_inner_join();
}

fn main_inner_join() {

    let (data, actual_names) = timely::example(|scope| {
        let lhs_names = vec!["x".into(), "y".into(), "z".into()];
        let lhs = vec![vec![1, 2, 3],
                       vec![1, 2, 0],
                       vec![1, 8, 9]];

        let rhs_names = vec!["x".into(), "z".into()];
        let rhs = vec![vec![1, 3],
                       vec![3, 4],
                       vec![5, 6],
                       vec![7, 8],
                       vec![1, 0]];

        let lhs_stream = lhs.to_stream(scope);
        let rhs_stream = rhs.to_stream(scope);

        let (stream, names)
            = lhs_stream.inner_join(&rhs_stream, lhs_names, rhs_names);
        (stream.capture(), names)
    });

    let raw_data = match data.recv().unwrap() {
        Messages(_, res) => res,
        _ => Vec::new()
    };

    actual_names.into_iter().for_each(|name| {
        print!(" {:?} ", name);
    });
    println!("\n-----------------------");
    raw_data.into_iter().for_each(|tuple| {
        tuple.into_iter().for_each(|d| {
            print!("  {:?}  ", d);
        });
        println!();
    })
}

fn main_subformulas() {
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
