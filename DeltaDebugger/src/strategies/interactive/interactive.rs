use std::fs;
use dialoguer::{Input};
use ooomonitor::{Expr, generate_evaluation_plan, parse_formula};
use crate::data_types::data_types::{DeltaSetting, History, TimelySetting};
use crate::data_types::data_types::Cut::{Filter, Half, Take};
use crate::evaluation::evaluate::evaluate;
use crate::file_handling::file_handlers::{clean_files_in_dir, clean_results, init_new_setting};
use crate::file_handling::wrapper::{select_bool_option, select_option};
use crate::paths::PATH_TO_DELTA_DEBUG;
use crate::reconstruction::undo::undo;
use crate::reductions::formula::formula_reductions::{get_all_valid_formulas};
use crate::reductions::trace::trace_reductions::{trace_cutter, trace_filter};


pub fn interactive(name: String, setting: DeltaSetting, timely_setting: TimelySetting, hist: &mut History) {
    loop {
        let reduce_or_evaluate = select_option("\nReduce, Evaluate, Exit", &vec!["Reduce", "Evaluate", "Exit"]);
        if reduce_or_evaluate == 0usize {
            if select_bool_option("Reduce Trace or Formula", &vec!["Reduce Trace", "Reduce Formula"]) {
                let trace_selection = select_option("Reduce Trace", &vec!["Half Trace", "Reduce by X Events", "Filter"]);
                if trace_selection == 0usize {
                    trace_cutter(setting.clone(), Half, hist);
                } else if trace_selection == 1usize {
                    let number: usize = Input::new().with_prompt("Enter a number").interact_text().unwrap();
                    trace_cutter(setting.clone(), Take(number), hist);
                } else {
                    trace_filter(setting.clone(), Filter, hist);
                }

                clean_results(name.clone());

                let (str, _) = evaluate(setting.clone(), timely_setting.clone());
                println!("{str}\n");
                if !select_bool_option("Continue or Undo", &vec!["Continue", "Undo"]) {
                    undo(hist, setting.clone());
                    let (str, _) = evaluate(setting.clone(), timely_setting.clone());
                    println!("{str}\n");
                }
            } else {
                clean_results(name.clone());
                let formula_raw = fs::read_to_string(setting.formula_current.clone()).unwrap();
                let formula = generate_evaluation_plan(&parse_formula(&formula_raw));
                eval_all_sub_formulas(name.clone(), formula, setting.clone(), timely_setting.clone());
                let _ = fs::write(setting.formula_current.clone(), formula_raw);
            }
        } else if reduce_or_evaluate==1usize {
            let (str, _) = evaluate(setting.clone(), timely_setting.clone());
            println!("{str}\n");
        } else { break }
    }
}

fn eval_all_sub_formulas(name: String, formula: Expr, setting: DeltaSetting, timely_setting: TimelySetting) -> Vec<(String, Vec<String>)> {
    fn _inspect_formula(formula: String, out: Vec<String>, setting: DeltaSetting, timely: TimelySetting) {
        fn __find_free_name(path: String) -> String {
            let files = clean_files_in_dir(path);
            loop {
                let name: String = Input::new().with_prompt("Enter name for setting").interact_text().unwrap();
                let prefixed = format!("{name}");
                if files.contains(&prefixed) {
                    println!("Name is taken");
                } else {
                    return prefixed
                }
            }
        }

        println!("Formula {:?}", formula);
        for ou in out { println!("{ou}") }

        if select_bool_option("Store this setting for further inspection", &vec!["Yes", "No"]) {
            let setting_name = __find_free_name(format!("{}", PATH_TO_DELTA_DEBUG));
            let _ = fs::create_dir(format!("{}/{}", PATH_TO_DELTA_DEBUG, setting_name));

            let path_formula = format!("{PATH_TO_DELTA_DEBUG}/{setting_name}/src_formula.mfotl");
            let _ = fs::write(&path_formula, formula);
            let path_data = format!("{PATH_TO_DELTA_DEBUG}/{setting_name}/src_data.csv");
            let _ = fs::copy(setting.data_file_current, &path_data);
            let path_sig = format!("{PATH_TO_DELTA_DEBUG}/{setting_name}/src_signature.csv");
            let _ = fs::copy(setting.signature_current, &path_sig);

            let new_setting = DeltaSetting {
                formula_current: path_formula,
                signature_current: path_sig,
                data_file_current: path_data,
                evaluation_reps: setting.evaluation_reps,
            };
            init_new_setting(setting_name, new_setting, timely);
        }
    }

    let mut res_vec = Vec::new();
    for sub_formula in get_all_valid_formulas(formula.clone(), setting.signature_current.clone()) {
        println!("Evaluate Formula {:?}", sub_formula);
        let _ = fs::write(setting.formula_current.clone(), sub_formula.clone());

        let res = (0..setting.evaluation_reps).into_iter().filter_map(|i| {
            clean_results(name.clone());
            let (str, verdict) = evaluate(setting.clone(), timely_setting.clone());
            println!("  Finished run {:?} with {:?}", i+1, verdict);
            if verdict { None } else { Some(str) }
        }).collect::<Vec<String>>();

        if !res.is_empty() { res_vec.push((sub_formula.clone(), res)); }
        println!("\n");
    }

    loop {
        if select_bool_option("Inspect or Continue", &vec!["Inspect", "Continue"]) {
            let inspect_opts = res_vec.clone().iter().map(|(f, _)| format!("{f}\n")).collect::<Vec<String>>();
            if inspect_opts.is_empty() { break }
            let selection = select_option("Choose formula", &inspect_opts);
            _inspect_formula(res_vec[selection].0.clone(), res_vec[selection].1.clone(), setting.clone(), timely_setting.clone());
        } else { break }
    }

    res_vec
}