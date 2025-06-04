use std::fs;
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::iter::zip;
use std::path::PathBuf;
use dialoguer::Input;
use ooomonitor::dataflow_constructor::dataflow_constructor::new_split_fact;
use ooomonitor::{Formula, generate_evaluation_plan, parse_formula};
use ooomonitor::parser::csv_parser::parse_file_to_strings_formula;
use ooomonitor::parser::formula_syntax_tree::Arg;
use crate::data_types::data_types::{Cut, DeltaSetting, History};
use crate::data_types::data_types::Cut::Take;

pub fn trace_cutter(setting: DeltaSetting, action: Cut, hist: &mut History) {
    if let Ok(file) = File::open(setting.data_file_current.clone()) {
        let mut vec = Vec::new();
        for l in BufReader::new(file).lines() { if let Ok(x) = l { vec.push(x) } }

        let cut_off = match action { Take(x) => if vec.len() > x { vec.len() - x } else { 0 }, Cut::Half => vec.len() / 2, _ => unreachable!() };
        let res = (0..cut_off).into_iter().map(|i| vec[i].clone()).collect::<Vec<String>>().join("\n");
        let undo = (cut_off..vec.len()).into_iter().map(|i| vec[i].clone()).collect::<Vec<String>>().join("\n");
        hist.undo.push((action, undo));
        let _ = fs::write(setting.data_file_current, res);
    }
}

pub fn trace_filter(setting: DeltaSetting, action: Cut, hist: &mut History) {
    fn _inner(p_args: Vec<Arg>, f_args: Vec<Arg>) -> bool {
        zip(p_args, f_args).into_iter().all(|(p_arg, f_arg)| {
            match p_arg {
                Arg::Cst(x) => match f_arg { Arg::Cst(y) => x==y, Arg::Var(_) => false },
                Arg::Var(_) => true
            }
        })
    }

    let new_sig: String = Input::new().with_prompt("Enter a signature to filter the trace").interact_text().unwrap();
    let preds = new_sig.split(";").collect::<Vec<&str>>().into_iter()
        .map(|x| new_split_fact(&generate_evaluation_plan(&parse_formula(x)))).collect::<Vec<(String, Vec<Arg>)>>();

    let mut res = Vec::new();
    let mut old_lines = Vec::new();
    for (line, formula) in parse_file_to_strings_formula(PathBuf::from(setting.data_file_current.clone())) {
        if let Formula::Fact(pred, args) = formula {
            if preds.clone().into_iter().any(|(name, p_args)| {
                pred == name && _inner(p_args, args.clone()) }) {
                res.push(line.clone());
            }
        }
        old_lines.push(line);
    }

    let new = res.join("\n");
    let old = old_lines.join("\n");

    hist.undo.push((action, old));
    let _ = fs::write(setting.data_file_current.clone(), new);
}