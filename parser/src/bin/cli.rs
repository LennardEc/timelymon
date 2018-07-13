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
use parser::Expr;
use parser::Formula::*;
use parser::Expr::*;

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
                
                let args: Vec<&str> = l.splitn(2, ' ').collect();
                let command: String = args.get(0).unwrap().to_string();
               
                if command == "q" {
                    return;
                }
                
                let f = parse_formula(&args.get(1).unwrap_or(&&command.clone()[..]));
                println!("{}", f.to_string());

                match &command[..] {
                    "q" => return,
                    "subf" => {
                        let graph = build_dependency_graph(&f);
                        println!("\nSubformulas:");
                        
                        for f in graph.issue_subformulas_set() {
                            println!("{}", f.to_string());
                        }
                    },
                    "graph" => {
                        let graph = build_dependency_graph(&f);
                        
                        println!("\nGraph:\n");
                        graph.print();
                    },
                    "plan" => {
                        let mut fs = HashSet::new();
                        fs.insert(f.clone());
                        let holder = EvaluationPlanHolder::init(fs);
                        let mut plan = Expr::Error("Unreachable".to_string());
                        match f.clone() {
                            Temporal(_, _) => {
                                plan = holder.get_temporal_eval_plan(
                                    f, TS::new(1), TimeUnit::new(5, 6));
                            },
                            _ => {
                                plan = holder.get_boolean_eval_plan(&f);
                            }
                        }
                        println!("\nEvaluation plan: \n {:?}", plan.to_string());
                    },
                    "allplans" => {
                        let mut fs = HashSet::new();
                        fs.insert(f.clone());
                        let holder = EvaluationPlanHolder::init(fs);
                        let plans = holder.get_all_plans_for_formula(&f);
                       
                        println!("\nAll evaluation plans: \n");
                        plans.into_iter().for_each(|(ts, expr)| {
                            println!("{:?}: {:?}", ts.to_string(), expr.to_string());
                        })
                    
                    },
                    _ => ()
                }
            },
            std::result::Result::Err(_) => {println!("Something went wrong. Retrying...");}
    
        }
    }
}
