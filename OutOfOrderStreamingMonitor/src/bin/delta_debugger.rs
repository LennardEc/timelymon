use std::fs;
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::iter::zip;
use std::path::{PathBuf};
use std::process::{Command, Stdio};
use dialoguer::{Input, Select};
use ooomonitor::{Expr, Formula, generate_evaluation_plan, parse_formula};
use ooomonitor::dataflow_constructor::dataflow_constructor::new_split_fact;
use ooomonitor::parser::csv_parser::{parse_file_to_strings_formula};
use ooomonitor::parser::formula_syntax_tree::Arg;
use ooomonitor::timeunits::TimeInterval;
use ooomonitor::tools::paths::{PATH_TO_REPLAYER, PATH_TO_TIMELYMON, PATH_TO_VERIMON};
use ooomonitor::tools::shared_functions::{verify_timely_result_new, write_data_file};
use ooomonitor::tools::shared_types::InputMode;
use crate::Cut::{Filter, Half, Take};

const PATH_TO_DELTA_DEBUG: &str = "/Users/krq770/CLionProjects/timelymon/data/DeltaDebug";

// convention the data file is simply data.csv, monpoly.csv, formula.mfotl, and signature.sig

// copy relevant files into local buffer, trace (csv and monpoly), formula and signature

#[derive(Clone)]
struct DeltaSetting {
    formula_origin: String,
    formula_current: String,

    signature_origin: String,
    signature_current: String,

    data_file_origin: String,
    data_file_current: String
}

impl DeltaSetting {
    fn print(self) {
        println!("   Data file origin       {:?}\n   Formula file origin    {:?}\n   Signature file origin  {:?}",
                 self.data_file_origin, self.formula_origin, self.signature_origin);
    }
}

#[derive(Clone)]
struct TimelySetting {
    worker: usize,
    input: InputMode
}

impl TimelySetting {
    fn print(self) {
        println!("   Worker  {:?}\n   Input   {:?}", self.worker, self.input);
    }
}

struct History {
    undo: Vec<(Cut, String)>,
    redo: Vec<Cut>
}

fn copy_data(path_to_folder: String, formula: String, signature: String, data: String) -> DeltaSetting {
    let old_formula = format!("{path_to_folder}/{formula}");
    let new_formula = format!("{PATH_TO_DELTA_DEBUG}/formula.mfotl");
    let _ = fs::copy(&old_formula, &new_formula);

    let old_data = format!("{path_to_folder}/{data}");
    let new_data = format!("{PATH_TO_DELTA_DEBUG}/data.csv");
    let _ = fs::copy(&old_data, &new_data);

    let old_sig = format!("{path_to_folder}/{signature}");
    let new_sig = format!("{PATH_TO_DELTA_DEBUG}/signature.sig");
    let _ = fs::copy(&old_sig, &new_sig);

    DeltaSetting {
        formula_origin: old_formula.to_string(),
        formula_current: new_formula.to_string(),
        signature_origin: old_sig.to_string(),
        signature_current: new_sig.to_string(),
        data_file_origin: old_data.to_string(),
        data_file_current: new_data.to_string(),
    }
}

fn init(path_to_folder: String, formula: String, signature: String, data: String) -> DeltaSetting {
    let old_formula = format!("{path_to_folder}/{formula}");
    let new_formula = format!("{PATH_TO_DELTA_DEBUG}/formula.mfotl");
    let old_data = format!("{path_to_folder}/{data}");
    let new_data = format!("{PATH_TO_DELTA_DEBUG}/data.csv");
    let old_sig = format!("{path_to_folder}/{signature}");
    let new_sig = format!("{PATH_TO_DELTA_DEBUG}/signature.sig");

    DeltaSetting {
        formula_origin: old_formula.to_string(),
        formula_current: new_formula.to_string(),
        signature_origin: old_sig.to_string(),
        signature_current: new_sig.to_string(),
        data_file_origin: old_data.to_string(),
        data_file_current: new_data.to_string(),
    }
}

// formula minimizer
fn get_sub_formula(expr: Expr) -> Vec<Expr> {
    match expr.clone() {
        Expr::Equals(_, _, _) | Expr::VarEquals(_, _, _) | Expr::FULL | Expr::EMPTY | Expr::Fact(_, _) => vec![expr],
        Expr::Not(lhs) => vec![*lhs],

        Expr::Join(lhs, rhs) | Expr::UnionJoin(lhs, rhs)
        | Expr::Antijoin(lhs, rhs) => vec![*lhs, *rhs],

        Expr::Since(lhs, rhs, _) | Expr::Until(lhs,  rhs, _)
        | Expr::NegSince(lhs, rhs, _) | Expr::NegUntil(lhs, rhs, _) => vec![*lhs, *rhs],

        Expr::Once(lhs, _) | Expr::Eventually(lhs, _)
        | Expr::Next(lhs, _) | Expr::Prev(lhs, _) => vec![*lhs],

        Expr::MultiTemporal(_, _) |
        Expr::TemporalConnective(_, _, _, _) |
        Expr::LetSimple(_, _, _, _) | Expr::LetPast(_, _, _, _) => {
            println!("No good strategy yet.");
            vec![expr]
        }

        Expr::Project(_, lhs) | Expr::ExtendVar(_, _, lhs) | Expr::ExtendVal(_, _, lhs)
        | Expr::Filter(_, _, lhs, _) | Expr::NegFilter(_, _, lhs) => vec![*lhs],
        Expr::Error(_) => panic!("Expr::Error encountered")
    }
}

fn modify_intervals(expr: Expr, t: TimeInterval) -> Expr {
    fn inner_modify_interval(expr: Expr, t: TimeInterval) -> Expr {
        match expr {
            Expr::VarEquals(_, _, _) | Expr::Equals(_, _, _) | Expr::FULL | Expr::EMPTY | Expr::Fact(_, _) => expr,
            Expr::Not(lhs) => Expr::Not(Box::new(inner_modify_interval(*lhs, t))),

            Expr::Join(lhs, rhs) => Expr::Join(Box::new(inner_modify_interval(*lhs, t)), Box::new(inner_modify_interval(*rhs, t))),
            Expr::UnionJoin(lhs, rhs) => Expr::UnionJoin(Box::new(inner_modify_interval(*lhs, t)), Box::new(inner_modify_interval(*rhs, t))),
            Expr::Antijoin(lhs, rhs) => Expr::Antijoin(Box::new(inner_modify_interval(*lhs, t)), Box::new(inner_modify_interval(*rhs, t))),


            Expr::Since(lhs, rhs, t) => {
                Expr::Since(Box::new(inner_modify_interval(*lhs, t)),Box::new(inner_modify_interval(*rhs, t)), t)
            }
            Expr::Until(lhs, rhs, t) => {
                Expr::Until(Box::new(inner_modify_interval(*lhs, t)), Box::new(inner_modify_interval(*rhs, t)), t)
            }
            Expr::NegSince(lhs, rhs, t) => {
                Expr::NegSince(Box::new(inner_modify_interval(*lhs, t)), Box::new(inner_modify_interval(*rhs, t)), t)
            }
            Expr::NegUntil(lhs, rhs, t) => {
                Expr::NegUntil(Box::new(inner_modify_interval(*lhs, t)), Box::new(inner_modify_interval(*rhs, t)), t)
            }
            Expr::Once(lhs, _) => {
                Expr::Once(Box::new(inner_modify_interval(*lhs, t)), t)
            }
            Expr::Eventually(lhs, _) => {
                Expr::Eventually(Box::new(inner_modify_interval(*lhs, t)), t)
            }
            Expr::Next(lhs, _) => {
                Expr::Next(Box::new(inner_modify_interval(*lhs, t)), t)
            }
            Expr::Prev(lhs, _) => {
                Expr::Prev(Box::new(inner_modify_interval(*lhs, t)), t)
            }

            Expr::LetSimple(x, y, lhs, rhs) => {
                Expr::LetSimple(x, y, Box::new(inner_modify_interval(*lhs, t)), Box::new(inner_modify_interval(*rhs, t)))
            }
            Expr::LetPast(x, y, lhs, rhs) => {
                Expr::LetPast(x, y, Box::new(inner_modify_interval(*lhs, t)), Box::new(inner_modify_interval(*rhs, t)))
            }

            Expr::Project(x,lhs) => Expr::Project(x,Box::new(inner_modify_interval(*lhs, t))),
            Expr::ExtendVar(x,y,lhs) => Expr::ExtendVar(x,y,Box::new(inner_modify_interval(*lhs, t))),
            Expr::ExtendVal(x,y,lhs) => Expr::ExtendVal(x,y,Box::new(inner_modify_interval(*lhs, t))),
            Expr::Filter(x,y,lhs,a) => Expr::Filter(x,y,Box::new(inner_modify_interval(*lhs, t)),a),
            Expr::NegFilter(x,y,lhs) => Expr::NegFilter(x,y,Box::new(inner_modify_interval(*lhs, t))),

            Expr::MultiTemporal(_, _) | Expr::TemporalConnective(_, _, _, _) | Expr::Error(_) => panic!("")
        }
    }

    inner_modify_interval(expr, t)
}



// trace cutter (simply reduce traces)
enum Cut { Take(usize), Half, Filter}
fn trace_cutter(setting: DeltaSetting, action: Cut, hist: &mut History) {
    if let Ok(file) = File::open(setting.data_file_current.clone()) {
        let mut vec = Vec::new();
        for l in BufReader::new(file).lines() { if let Ok(x) = l { vec.push(x) } }

        let cut_off = match action { Take(x) => if vec.len() > x { vec.len() - x } else { 0 }, Half => vec.len() / 2, _ => unreachable!() };
        let res = (0..cut_off).into_iter().map(|i| vec[i].clone()).collect::<Vec<String>>().join("\n");
        let undo = (cut_off..vec.len()).into_iter().map(|i| vec[i].clone()).collect::<Vec<String>>().join("\n");
        hist.undo.push((action, undo));
        let _ = fs::write(setting.data_file_current, res);
    }
}

fn trace_filter(setting: DeltaSetting, action: Cut, hist: &mut History) {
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

// filter given a new signature, filter all elements not in the sig
// given A(x,y), B(z,y) and a new sig A(1,y) remove all B and A without 1 as the first free variable

// have an interactive interface to decide to minimize the formula or filter or cut

fn evaluate(setting: DeltaSetting, timely: TimelySetting) -> bool {
    // replay the current data file into monpoly format
    let replayer_args = vec![
        "-cp", PATH_TO_REPLAYER, "org.example.Replayer",
        "-f", "verimon", "-a", "0", &*setting.data_file_current
    ];
    let data_file = format!("{}/data.verimon", PATH_TO_DELTA_DEBUG);
    if let Ok(out) = Command::new("java").args(&replayer_args).output() {
        write_data_file(out, data_file.clone(), "".to_string(), false);
    } else { panic!("CSV could not be replayed into VeriMon format") }

    if let Ok(file) = File::open(data_file.clone()) {
        let mut res = "".to_string();
        for l in BufReader::new(file).lines() {
            match l {
                Ok(str) => {
                    if !str.starts_with(">") {
                        res.push_str(&*format!("{str}\n"));
                    }
                }
                Err(_) => {}
            }
        }

        let _ = fs::write(data_file.clone(), res);
    }


    let verimon_args = vec!["-sig", &*setting.signature_current, "-formula", &*setting.formula_current, "-verified", "-log", &*data_file];
    if let Ok(out) = Command::new(PATH_TO_VERIMON).args(&verimon_args).stdout(Stdio::piped()).stderr(Stdio::piped()).output() {
        println!("Verimon stderr: {:?}", String::from_utf8_lossy(&out.stderr));
        write_data_file(out, format!("{}/verimon.result", PATH_TO_DELTA_DEBUG), "".to_string(), false);
    } else { panic!("failed to spawn VeriMon Thread") }

    let val = format!("{}", timely.worker);
    let res_path = format!("{}/timely.result", PATH_TO_DELTA_DEBUG);
    let timely_args = vec![
        &*setting.formula_current, &*setting.data_file_current, "-m", "0",
        "-o", &*res_path, "-w", &*val
    ];

    if let Ok(out) = Command::new(PATH_TO_TIMELYMON).args(&timely_args).stdout(Stdio::piped()).stderr(Stdio::piped()).output() {
        println!("Timely stderr: {:?}", String::from_utf8_lossy(&out.stderr));
    } else { panic!("failed to spawn Timely Thread") }

    verify_timely_result_new(format!("{}/verimon.result", PATH_TO_DELTA_DEBUG), res_path)
}

// define undo as a stack of actions, pop last and apply from initial state

fn delta_setting_from_file() -> DeltaSetting {
    let file_path = format!("{}/internal/prev_delta_setting", PATH_TO_DELTA_DEBUG);
    let file = File::open(file_path).unwrap();
    let l = BufReader::new(file).lines()
        .into_iter().map(|x| {
        x.unwrap()
    }).collect::<Vec<String>>();

    DeltaSetting {
        formula_origin: l[0].to_string(),
        formula_current: l[1].to_string(),
        signature_origin: l[2].to_string(),
        signature_current: l[3].to_string(),
        data_file_origin: l[4].to_string(),
        data_file_current: l[5].to_string(),
    }
}

fn delta_setting_to_file(setting: DeltaSetting) {
    let file_path = format!("{}/internal/prev_delta_setting", PATH_TO_DELTA_DEBUG);
    let res = vec![
        setting.formula_origin.clone(), setting.formula_current.clone(), setting.signature_origin.clone(),
        setting.signature_current.clone(), setting.data_file_origin.clone(), setting.data_file_current.clone()
    ].join("\n");

    let _ = fs::write(file_path, res);
}


fn timely_setting_to_file(ts: TimelySetting) {
    fn _input_mode_to_string(input: InputMode) -> String {
        match input {
            InputMode::InOrder => "inorder".to_string(),
            InputMode::OooTuple => "ooo_tuple".to_string(),
            InputMode::OooEpoch => "ooo_epoch".to_string(),
            InputMode::Delay => "delay".to_string(),
            InputMode::Reverse => "reverse".to_string(),
        }
    }

    let file = format!("{}/internal/prev_timely_setting", PATH_TO_DELTA_DEBUG);
    let res = vec![format!("{}", ts.worker), _input_mode_to_string(ts.input)].join("\n");
    let _ = fs::write(file, res);
}

fn timely_setting_from_file() -> TimelySetting {
    fn _string_to_input_mode(s: String) -> InputMode {
        match s.as_str() {
            "reverse" => InputMode::Reverse,
            "ooo_epoch" => InputMode::OooEpoch,
            "ooo_tuple" => InputMode::OooTuple,
            "delay" => InputMode::Delay,
            _ => InputMode::InOrder
        }
    }

    let file_path = format!("{}/internal/prev_timely_setting", PATH_TO_DELTA_DEBUG);
    let file = File::open(file_path).unwrap();
    let l = BufReader::new(file).lines()
        .into_iter().map(|x| {
        x.unwrap()
    }).collect::<Vec<String>>();

    TimelySetting {
        worker: l[0].parse::<usize>().unwrap(),
        input: _string_to_input_mode(l[1].clone()),
    }
}

fn main() {
    fn _previous_or_select_timely_setting() -> TimelySetting {
        println!("\nSetup TimelyMon");
        let file_path = format!("{}/internal/prev_timely_setting", PATH_TO_DELTA_DEBUG);
        let has_prev = if let Ok(metadata) = fs::metadata(&file_path) { metadata.is_file() && metadata.len() > 0 } else { false };

        if has_prev {
            let old = timely_setting_from_file();
            println!("Existing Timely Setting:");
            old.clone().print();

            let choice = Select::new().with_prompt("\nUse Previous").items(&vec!["Yes", "No"]).interact().unwrap();
            if choice == 0usize {
                return old
            }
        }

        let worker: usize = Input::new().with_prompt("   Number of Worker").interact_text().unwrap();
        let input_modes = vec![InputMode::InOrder, InputMode::Reverse, InputMode::OooTuple, InputMode::OooEpoch, InputMode::Delay];
        let input: usize =  Select::new().with_prompt("   Select Input Mode").items(&input_modes).interact().unwrap();

        let ts = TimelySetting {
            worker,
            input: input_modes[input],
        };
        timely_setting_to_file(ts.clone());
        ts
    }

    fn _previous_or_select_delta_setting() -> DeltaSetting {
        fn __select_files(ve: Vec<PathBuf>) -> DeltaSetting {
            let path = ve[0].parent().unwrap().to_str().unwrap().to_string();
            let options: Vec<String> = ve.into_iter().map(|path| {
                path.components().last().unwrap().as_os_str().to_str().unwrap().to_string()
            }).collect();
            let data_set_index = Select::new().with_prompt("Select CSV data file").items(&options).interact().unwrap();
            let formula_index = Select::new().with_prompt("Select Formula file").items(&options).interact().unwrap();
            let signature_index = Select::new().with_prompt("Select Signature file").items(&options).interact().unwrap();

            let res = copy_data(
                path,
                options[formula_index].clone(),
                options[signature_index].clone(),
                options[data_set_index].clone()
            );

            delta_setting_to_file(res.clone());
            res
        }

        let file_path = format!("{}/internal/prev_delta_setting", PATH_TO_DELTA_DEBUG);
        let has_prev = if let Ok(metadata) = fs::metadata(&file_path) { metadata.is_file() && metadata.len() > 0 } else { false };
        if has_prev {
            let old = delta_setting_from_file();
            println!("Existing Setting:");
            old.clone().print();

            let choice = Select::new().with_prompt("\nUse Previous").items(&vec!["Yes", "No"]).interact().unwrap();
            if choice == 0usize {
                return old
            }
        }

        loop {
            let path: String = Input::new().with_prompt("Provide a Path to a Folder").interact_text().unwrap();

            if let Some(files) = get_files_in_dir(path.clone()) {
                return __select_files(files)
            } else { println!("Not a directory {:?}", path) }
        }
    }

    let setting = _previous_or_select_delta_setting();
    let timely_setting = _previous_or_select_timely_setting();
    let mut hist = History { undo: vec![], redo: vec![]};

    let reduce_or_evaluate = Select::new().with_prompt("\nReduce or Evaluate").items(&vec!["Reduce", "Evaluate"]).interact().unwrap();
    if reduce_or_evaluate == 0usize {
        loop {
            let selection = Select::new().with_prompt("Reduce Trace or Formula").items(&vec!["Reduce Trace", "Reduce Formula"]).interact().unwrap();
            if selection == 0usize {
                let trace_selection = Select::new().with_prompt("Reduce Trace").items(&vec!["Half Trace", "Reduce by X Events", "Filter"]).interact().unwrap();
                if trace_selection == 0usize {
                    trace_cutter(setting.clone(), Half, &mut hist);
                } else if trace_selection == 1usize {
                    let number: usize = Input::new().with_prompt("Enter a number").interact_text().unwrap();
                    trace_cutter(setting.clone(), Take(number), &mut hist);
                } else {
                    trace_filter(setting.clone(), Filter, &mut hist);
                }

                println!("{}", evaluate(setting.clone(), timely_setting.clone()));
                let redo_selection = Select::new().with_prompt("Continue or Undo").items(&vec!["Continue", "Undo"]).interact().unwrap();
                if redo_selection == 1usize {
                    undo(&mut hist, setting.clone());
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
        }
    } else {
        println!("{}", evaluate(setting.clone(), timely_setting.clone()));
    }
}

fn expr_to_formula_string(expr: Expr) -> String {
    fn _interval_cast(t: TimeInterval) -> String {
        if t.is_infinite() { format!("[{},*)", t.get_raw_start()) } else { format!("[{},{})", t.get_raw_start(), t.get_raw_end()) }
    }

    fn _inner_to_fact(name: String, args: Vec<Arg>) -> String {
        format!("{name}({})", args.into_iter().map(|x| format!("{}", x)).collect::<Vec<String>>().join(","))
    }

    fn _inner(expr: Expr) -> String {
        match expr {
            Expr::FULL => "True".to_string(),
            Expr::EMPTY => "FALSE".to_string(),
            Expr::Fact(name, d) => _inner_to_fact(name, d),
            Expr::Not(lhs) => format!("(NOT {})", _inner(*lhs)),

            Expr::Join(lhs, rhs) => format!("({} AND {})", _inner(*lhs), _inner(*rhs)),
            Expr::UnionJoin(lhs, rhs) => format!("({} OR {})", _inner(*lhs), _inner(*rhs)),
            Expr::Antijoin(lhs, rhs) =>  format!("({} AND (NOT {}))", _inner(*lhs), _inner(*rhs)),

            Expr::Next(lhs, i) => format!("(NEXT {} {})", _interval_cast(i), _inner(*lhs)),
            Expr::Prev(lhs, i) => format!("(PREVIOUS {} {})", _interval_cast(i), _inner(*lhs)),
            Expr::Once(lhs, i) => format!("(ONCE {} {})", _interval_cast(i), _inner(*lhs)),
            Expr::Eventually(lhs, i) => format!("(EVENTUALLY {} {})", _interval_cast(i), _inner(*lhs)),

            Expr::Since(lhs, rhs, i) => format!("({} SINCE {} {})", _inner(*lhs), _interval_cast(i), _inner(*rhs)),
            Expr::Until(lhs, rhs, i) => format!("({} UNTIL {} {})", _inner(*lhs), _interval_cast(i), _inner(*rhs)),
            Expr::NegSince(lhs, rhs, i) => format!("((NOT {}) SINCE {} {})", _inner(*lhs), _interval_cast(i), _inner(*rhs)),
            Expr::NegUntil(lhs, rhs, i) => format!("((NOT {}) UNTIL {} {})", _inner(*lhs), _interval_cast(i), _inner(*rhs)),

            Expr::LetSimple(p, args, lhs, rhs) => format!("(LET {} = {} IN {})", _inner_to_fact(p, args), _inner(*lhs), _inner(*rhs)),
            Expr::LetPast(p, args, lhs, rhs) => format!("(LETPAST {} = {} IN {})", _inner_to_fact(p, args), _inner(*lhs), _inner(*rhs)),

            Expr::Project(args, lhs) => format!("(EXISTS {}. {})", args.join(","), _inner(*lhs)),

            Expr::Equals(x, y, z) => format!("({} {} {})", x, z, y),
            Expr::VarEquals(x, y, z) => format!("({} {} {})", x, z, y),

            Expr::ExtendVar(x, y, lhs) => format!("({} AND ({}={}))", _inner(*lhs), x, y),
            Expr::ExtendVal(x, y, lhs) => format!("({} AND ({}={}))", _inner(*lhs), x, y),

            Expr::Filter(x, y, lhs, bin_op) => format!("({} AND ({} {} {}))", _inner(*lhs), x, bin_op, y),
            Expr::NegFilter(x, y, lhs) => format!("({} AND ({} != {}))", _inner(*lhs), x, y),

            Expr::TemporalConnective(_, _, lhs, rhs) => format!("({} AND {})", _inner(*lhs), _inner(*rhs)),
            Expr::MultiTemporal(_, _) | Expr::Error(_) => panic!("Expr not expected {:?}", expr)
        }
    }

    _inner(expr)
}

fn undo(hist: &mut History, setting: DeltaSetting) {
    if hist.undo.is_empty() {return;}
    if let Ok(prefix) = fs::read_to_string(setting.data_file_current.clone()) {
        let (redo_act, str) = hist.undo.pop().unwrap();
        hist.redo.push(redo_act);
        let res = format!("{prefix}\n{str}");
        let _ = fs::write(setting.data_file_current.clone(), res);
    }
}

fn get_files_in_dir(path: String) -> Option<Vec<PathBuf>> {
    if !PathBuf::from(path.clone()).is_dir() { return None }

    let mut files = Vec::new();
    let entries = fs::read_dir(path).unwrap();

    for entry in entries {
        let entry = entry.unwrap();
        let path = entry.path();

        if path.is_file() {
            files.push(path);
        }
    }

    Some(files)
}