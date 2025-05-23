use std::fs;
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::process::{Command, Stdio};
use dialoguer::{Input, Select};
use itertools::join;
use ooomonitor::{Expr, generate_evaluation_plan, parse_formula};
use ooomonitor::parser::formula_syntax_tree::Arg;
use ooomonitor::timeunits::TimeInterval;
use ooomonitor::tools::paths::{PATH_TO_REPLAYER, PATH_TO_TIMELYMON, PATH_TO_VERIMON};
use ooomonitor::tools::shared_functions::{verify_timely_result_new, write_data_file};
use ooomonitor::tools::shared_types::InputMode;
use crate::Cut::{Half, Take};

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

#[derive(Clone)]
struct TimelySetting {
    worker: usize,
    input: InputMode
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
enum Cut { Take(usize), Half}
fn trace_cutter(setting: DeltaSetting, action: Cut) {
    if let Ok(file) = File::open(setting.data_file_current.clone()) {
        let mut vec = Vec::new();
        for l in BufReader::new(file).lines() { if let Ok(x) = l { vec.push(x) } }

        let cut_off = match action { Cut::Take(x) => if vec.len() > x { vec.len() - x } else { 0 }, Cut::Half => vec.len() / 2 };
        let res = (0..cut_off).into_iter().map(|i| vec[i].clone()).collect::<Vec<String>>().join("\n");
        let _ = fs::write(setting.data_file_current, res);
    }
}

fn trace_filter() {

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

fn main() {
    // todo make command line arguments at some point
    // same for timely setting
    let path_to_neg_triangle = format!("/Users/krq770/CLionProjects/timelymon/data/Negated_Triangle");
    let formula = format!("Formula.mfotl");
    let sig = format!("sig.sig");
    let data = format!("50K50TS.csv");

    let choice = Select::new().with_prompt("New or Continue").items(&vec!["New Iteration", "Load Previous"]).interact().unwrap();
    let timely_setting = TimelySetting { worker: 1, input: InputMode::InOrder, };
    let setting = if choice == 0usize {
        println!("   Copying data...\n");
        copy_data(path_to_neg_triangle, formula, sig, data)
    } else {
        println!("   Load previous runs...\n");
        init(path_to_neg_triangle, formula, sig, data)
    };

    let reduce_or_evaluate = Select::new().with_prompt("Reduce or Evaluate").items(&vec!["Reduce", "Evaluate"]).interact().unwrap();
    if reduce_or_evaluate == 0usize {
        loop {
            let selection = Select::new().with_prompt("Reduce Trace or Formula").items(&vec!["Reduce Trace", "Reduce Formula"]).interact().unwrap();
            if selection == 0usize {
                let trace_selection = Select::new().with_prompt("Reduce Trace").items(&vec!["Half Trace", "Reduce by X Events"]).interact().unwrap();
                if trace_selection == 0usize {
                    trace_cutter(setting.clone(), Half);
                } else {
                    let number: usize = Input::new().with_prompt("Enter a number").interact_text().unwrap();
                    trace_cutter(setting.clone(), Take(number));
                }

                println!("{}", evaluate(setting.clone(), timely_setting.clone()));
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