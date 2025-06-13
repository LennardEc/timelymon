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

pub fn trace_cutter(setting: &mut DeltaSetting, action: Cut, hist: &mut History) {
    fn _write_back(path: String, content: String) {
        let _ = fs::write(&path, content);
    }
    fn _file_to_full_lines(path: String) -> Vec<String> {
        let file_content = fs::read_to_string(&path).unwrap();
        file_content.split("\n")
            .map(|x| x.to_string())
            .filter(|x| x != &"".to_string())
            .collect::<Vec<String>>()
    }


    fn _half_horizontal(path: String) {
        let lines = _file_to_full_lines(path.clone());
        let res = lines.iter().take(lines.len()/2).map(|r| r.clone()).collect::<Vec<String>>();
        _write_back(path, res.join("\n"))
    }
    fn _half_vertical(path: String) {}


    fn _remove_x_horizontal(path: String, n: usize) {
        let lines = _file_to_full_lines(path.clone());
        let remainder = if n > lines.len() { 0usize } else { lines.len()-n };
        let res = lines.iter().take(remainder).map(|r| r.clone()).collect::<Vec<String>>();
        _write_back(path, res.join("\n"))
    }
    fn _remove_x_vertical(path: String) {}

    hist.register_pre_transformation();

    match action {
        Cut::Half => _half_horizontal(setting.data_file_current.clone()),
        Take(n) => _remove_x_horizontal(setting.data_file_current.clone(), n),
        Cut::Filter => {}
    }

    /*if let Ok(file) = File::open(&setting.data_file_current) {
        let vec = BufReader::new(file).lines()
            .filter(|r| r.is_ok()).map(|r| r.unwrap()).collect::<Vec<String>>();

        let cut_off = match action { Take(x) => if vec.len() > x { vec.len() - x } else { 0 }, Cut::Half => vec.len() / 2, _ => unreachable!() };
        let res = (0..cut_off).into_iter().map(|i| vec[i].clone()).collect::<Vec<String>>().join("\n");
        let _ = fs::write(&setting.data_file_current, res);
    }*/
}

pub fn trace_filter(setting: &mut DeltaSetting, hist: &mut History) {
    fn _inner(p_args: Vec<Arg>, f_args: Vec<Arg>) -> bool {
        zip(p_args, f_args).into_iter().all(|(p_arg, f_arg)| {
            match p_arg {
                Arg::Cst(x) => match f_arg { Arg::Cst(y) => x==y, Arg::Var(_) => false },
                Arg::Var(_) => true
            }
        })
    }

    hist.register_pre_transformation();

    let new_sig: String = Input::new().with_prompt("Enter a signature to filter the trace").interact_text().unwrap();

    let preds = new_sig.split(";").collect::<Vec<&str>>().into_iter()
        .map(|x| new_split_fact(&generate_evaluation_plan(&parse_formula(x)))).collect::<Vec<(String, Vec<Arg>)>>();

    let res = parse_file_to_strings_formula(PathBuf::from(&setting.data_file_current)).into_iter()
        .filter(|(_, formula)| formula.is_fact()).filter(|(_, f)| {
            let (pred, args) = f.unpack_fact();
            preds.clone().into_iter().any(|(name, p_args)| { pred == name && _inner(p_args, args.clone()) })
        }).map(|(line, _)| line).collect::<Vec<String>>();

    let _ = fs::write(setting.data_file_current.clone(), res.join("\n"));
}