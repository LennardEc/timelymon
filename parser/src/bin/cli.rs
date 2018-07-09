#[macro_use]

extern crate text_io;
extern crate parser;

use std::io;
use std::io::Write;
use std::collections::HashSet;
use parser::*;
use parser::dependency_graph::DependencyGraph;
use parser::TimeUnit;
use parser::TS;
use parser::EvaluationPlanHolder;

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
                
                let subf_command = &l[0..4] == "subf";
                let graph_command = &l[0..5] == "graph";
                let eval_plan = &l[0..4] == "plan";
                let all_plans = &l[0..8] == "allplans";
                if subf_command || eval_plan {
                    l = (&l[5..]).into();
                } else if graph_command  { 
                    l = (&l[6..]).into();
                } else if all_plans {
                    l = (&l[8..]).into()
                }

                let f = parse_formula(&l);
                println!("{}", f.to_string());
               
                let graph = build_dependency_graph(&f);
                
                if subf_command {
                    println!("\nSubformulas:");
                    for f in graph.issue_subformulas_set() {
                        println!("{}", f.to_string());
                    }
                }

                if graph_command {
                    println!("\nGraph:\n");
                    graph.print();
                }

                if eval_plan {
                    let mut fs = HashSet::new();
                    fs.insert(f.clone());
                    let holder = EvaluationPlanHolder::init(fs);
                    let plan = holder.get_temporal_eval_plan(f, TS::new(1), TimeUnit::new(5, 6));
                    println!("\nEvaluation plan: \n {:?}", plan.to_string());
                } else if all_plans {
                    let mut fs = HashSet::new();
                    fs.insert(f.clone());
                    let holder = EvaluationPlanHolder::init(fs);
                    let plans = holder.get_all_plans_for_formula(f);
                   
                    println!("\nAll evaluation plans: \n");
                    plans.into_iter().for_each(|(ts, expr)| {
                        println!("{:?}: {:?}", ts.to_string(), expr.to_string());
                    })
                }
            },
            std::result::Result::Err(_) => {println!("Something went wrong. Retrying...");}
    
        }
    }
}
