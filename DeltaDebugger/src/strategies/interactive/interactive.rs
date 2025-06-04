use std::fs;
use dialoguer::{Input, Select};
use ooomonitor::{generate_evaluation_plan, parse_formula};
use crate::data_types::data_types::{DeltaSetting, History, TimelySetting};
use crate::data_types::data_types::Cut::{Filter, Half, Take};
use crate::evalution::evaluate::evaluate;
use crate::reconstruction::undo::undo;
use crate::reductions::formula::formula_reductions::{expr_to_formula_string, get_sub_formula};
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

                println!("{}", evaluate(setting.clone(), timely_setting.clone()));
                let undo_selection = Select::new().with_prompt("Continue or Undo").items(&vec!["Continue", "Undo"]).interact().unwrap();
                if undo_selection == 1usize {
                    undo(hist, setting.clone());
                    println!("{}", evaluate(setting.clone(), timely_setting.clone()));
                }
            } else {
                let formula_raw = fs::read_to_string(setting.formula_current.clone()).unwrap();
                let formula = generate_evaluation_plan(&parse_formula(&formula_raw));
                for sub_formula in get_sub_formula(formula) {
                    let string_formula = expr_to_formula_string(sub_formula);
                    println!("Run on sub formula {:?}", string_formula);
                    let _ = fs::write(setting.formula_current.clone(), string_formula);
                    println!("{}", evaluate(setting.clone(), timely_setting.clone()));
                    println!("\n");
                }
                let _ = fs::write(setting.formula_current.clone(), formula_raw);
            }
        } else if reduce_or_evaluate==1usize {
            println!("{}", evaluate(setting.clone(), timely_setting.clone()));
        } else { break }
    }
}