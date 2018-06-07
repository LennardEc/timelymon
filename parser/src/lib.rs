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

    let (data, column_names) = timely::example(|scope| {
        let lhs_names = vec!["x".into(), "y".into()];
        let lhs = vec![vec![1, 6],
                       vec![2, 7]];

        let rhs_names = vec!["x".into(), "y".into()];
        let rhs = vec![vec![1, 8],
                       vec![3, 9]];

        let lhs_stream = lhs.to_stream(scope);
        let rhs_stream = rhs.to_stream(scope);

        let (stream, names)
            = lhs_stream.union_join(&rhs_stream, lhs_names, rhs_names);
        (stream.capture(), names)
    });

    // =================== Print results ===================
    let raw_data = match data.recv().unwrap() {
        Messages(_, res) => res,
        _ => Vec::new()
    };

    column_names.iter().for_each(|name| {
        print!(" {:?} ", name);
    });
    println!("\n{}", "-----".repeat(column_names.len()));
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
