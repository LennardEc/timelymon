use std::fs;
use dialoguer::{Input, Select};
use ooomonitor::{Expr, generate_evaluation_plan, parse_formula};
use crate::data_types::data_types::{DeltaSetting, History, TimelySetting};
use crate::data_types::data_types::Cut::{Filter, Half, Take};
use crate::evalution::evaluate::evaluate;
use crate::file_handling::file_handlers::clean_results;
use crate::reconstruction::undo::undo;
use crate::reductions::formula::formula_reductions::{get_all_valid_formulas};
use crate::reductions::trace::trace_reductions::{trace_cutter, trace_filter};


pub fn interactive(setting: DeltaSetting, timely_setting: TimelySetting, hist: &mut History) {
    loop {
        let reduce_or_evaluate = Select::new().with_prompt("\nReduce, Evaluate, Exit").items(&vec!["Reduce", "Evaluate", "Exit"]).interact().unwrap();
        if reduce_or_evaluate == 0usize {
            let selection = Select::new().with_prompt("Reduce Trace or Formula").items(&vec!["Reduce Trace", "Reduce Formula"]).interact().unwrap();
            if selection == 0usize {
                let trace_selection = Select::new().with_prompt("Reduce Trace").items(&vec!["Half Trace", "Reduce by X Events", "Filter"]).interact().unwrap();
                if trace_selection == 0usize {
                    trace_cutter(setting.clone(), Half, hist);
                } else if trace_selection == 1usize {
                    let number: usize = Input::new().with_prompt("Enter a number").interact_text().unwrap();
                    trace_cutter(setting.clone(), Take(number), hist);
                } else {
                    trace_filter(setting.clone(), Filter, hist);
                }

                clean_results();

                let (str, _) = evaluate(setting.clone(), timely_setting.clone());
                println!("{str}\n");
                let undo_selection = Select::new().with_prompt("Continue or Undo").items(&vec!["Continue", "Undo"]).interact().unwrap();
                if undo_selection == 1usize {
                    undo(hist, setting.clone());
                    let (str, _) = evaluate(setting.clone(), timely_setting.clone());
                    println!("{str}\n");
                }
            } else {
                clean_results();
                let formula_raw = fs::read_to_string(setting.formula_current.clone()).unwrap();
                let formula = generate_evaluation_plan(&parse_formula(&formula_raw));
                eval_all_sub_formulas(formula, setting.clone(), timely_setting.clone());
                let _ = fs::write(setting.formula_current.clone(), formula_raw);
            }
        } else if reduce_or_evaluate==1usize {
            let (str, _) = evaluate(setting.clone(), timely_setting.clone());
            println!("{str}\n");
        } else { break }
    }
}

fn eval_all_sub_formulas(formula: Expr, setting: DeltaSetting, timely_setting: TimelySetting) -> Vec<(String, Vec<String>)> {
    fn _inspect_formula(formula: String, out: Vec<String>) {
        println!("Formula {:?}", formula);

        for ou in out {
            println!("{ou}")
        }

        // _export setting in separate folder to inspect and rerun
    }

    let mut res_vec = Vec::new();
    for sub_formula in get_all_valid_formulas(formula.clone(), setting.signature_current.clone()) {
        println!("Evaluate Formula {:?}", sub_formula);
        let _ = fs::write(setting.formula_current.clone(), sub_formula.clone());

        let res = (0..setting.evaluation_reps).into_iter().filter_map(|i| {
            clean_results();
            let (str, verdict) = evaluate(setting.clone(), timely_setting.clone());
            println!("  Finished run {:?} with {:?}", i+1, verdict);
            if verdict { None } else { Some(str) }
        }).collect::<Vec<String>>();

        if !res.is_empty() { res_vec.push((sub_formula.clone(), res)); }
        println!("\n");
    }

    loop {
        if let Ok(0usize) = Select::new().with_prompt("Inspect or Continue").items(&vec!["Inspect", "Continue"]).interact() {
            let inspect_opts = res_vec.clone().into_iter().map(|(f, _)| format!("{f}\n")).collect::<Vec<String>>();
            let selection = Select::new().with_prompt("Choose formula").items(&inspect_opts).interact().unwrap();

            _inspect_formula(res_vec[selection].0.clone(), res_vec[selection].1.clone());
        } else { break }
    }

    res_vec
}