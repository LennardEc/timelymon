extern crate monitor;
extern crate timely;
extern crate clap;
extern crate nom;

use std::fs::{DirBuilder, File};
use std::io::{BufRead, BufReader, BufWriter, Write};
use std::path::{Path};
use monitor::parser::csv_parser::parse_gen_fma_wrapper;

use std::env::{set_current_dir};
use std::collections::{HashMap, HashSet};
use std::{fs};
use std::process::{Command, Output, Stdio};
use std::thread::sleep;
use std::time::{Duration, Instant};
use itertools::{all, Itertools};
use timely::Container;
use monitor::{Expr, generate_evaluation_plan, parse_formula};
use monitor::parser::formula_syntax_tree::{Arg, Constant};
use monitor::tools::paths::{MAX_TS, PATH_TO_EXPERIMENTS, PATH_TO_FORMULA_GENERATOR, PATH_TO_REPLAYER, PATH_TO_RESULTS, PATH_TO_TIMELYMON, PATH_TO_TRACE_GENERATOR, PATH_TO_VERIMON};
use monitor::tools::shared_functions::{infuse_watermarks, verify_monpoly_result, verify_timely_result, write_data_file};
use monitor::tools::shared_types::InputMode;
use monitor::types::extract_base_blue_prints;
use crate::TaintedResult::{TimeOutFree, TimeOutIncluded};

/* infuse watermarks when preparing data todo consider validity when using multiple output modes and hence different orders
    infuse_watermarks(format!("{output_name}_{t}.csv"));
*/


// add timeout of 120 seconds for VeriMon to create Ground-thruth
// replace timed-out with a new formula

// also time-out for all tools when running the actual timed run


// measure the time it takes to input-compute-output, verification is done afterwards not timed

// compute average time, median. min-max and standard deviation

// design data structure for aggregation



// make new generator run
pub enum Tools {
    TimelyMon, VeriMon, MonPoly
}

pub enum RunParameters {
    // number of operators, free variables, file number
    Mode(usize, usize, usize)
}

pub struct RunResult {
    tool: Tools,
    id: RunParameters,
    runs: Vec<Option<usize>>
}

#[derive(PartialEq, Debug)]
pub enum TaintedResult {
    TimeOutFree(f64),
    TimeOutIncluded(usize, Option<f64>)
}

pub trait RunResultAggregator {
    fn add_result(&mut self, opt: Option<usize>);
    fn all_runs(&mut self) -> Vec<Option<usize>>;
    fn min(&mut self) -> Option<usize>;
    fn max(&mut self) -> Option<usize>;
    fn average(&mut self) -> TaintedResult;
    fn median(&mut self) -> TaintedResult;
    fn standard_deviation(&mut self) -> TaintedResult;
}

impl RunResultAggregator for RunResult {
    fn add_result(&mut self, opt: Option<usize>) { self.runs.push(opt) }

    fn all_runs(&mut self) -> Vec<Option<usize>> { self.runs.clone() }

    fn min(&mut self) -> Option<usize> {
        self.runs.clone().iter()
            .filter(|opt| opt.is_some())
            .map(|x| x.unwrap())
            .min()
    }

    fn max(&mut self) -> Option<usize> {
        self.runs.clone().iter()
            .filter(|opt| opt.is_some())
            .map(|x| x.unwrap())
            .max()
    }

    fn average(&mut self) -> TaintedResult {
        let time_outs = *self.runs.iter().counts().entry(&None).or_default();
        let somes = self.runs.iter().filter(|opt| opt.is_some())
            .collect::<Vec<&Option<usize>>>();
        let num_elems = somes.len() as f64;
        let nums = somes.iter().map(|x| x.unwrap()).collect::<Vec<usize>>();
        let nums = nums.iter().sum::<usize>() as f64;

        if time_outs == 0 {
            TimeOutFree(nums / num_elems)
        } else {
            if time_outs == self.runs.len() {
                TimeOutIncluded(time_outs, None)
            } else {
                TimeOutIncluded(time_outs, Some(nums / num_elems))
            }
        }
    }

    fn median(&mut self) -> TaintedResult {
        let time_outs = *self.runs.iter().counts().entry(&None).or_default();
        let mut somes = self.runs.iter().filter(|opt| opt.is_some())
            .map(|x| x.unwrap()).collect::<Vec<usize>>();

        if somes.is_empty() {
            TimeOutIncluded(time_outs, None)
        } else if somes.len() == 1 {
            TimeOutFree(somes[0] as f64)
        } else {
            somes.sort();

            let s_len = somes.len();
            let median = if somes.len() % 2 == 0 {
                ((somes[(s_len/2)-1] + somes[(s_len)/2]) / 2) as f64
            } else {
                somes[(s_len-1)/2] as f64
            };

            if time_outs == 0 {
                TimeOutFree(median)
            } else {
                TimeOutIncluded(time_outs, Some(median))
            }
        }
    }

    fn standard_deviation(&mut self) -> TaintedResult {
        let time_outs = *self.runs.iter().counts().entry(&None).or_default();
        let mut somes = self.runs.iter().filter(|opt| opt.is_some())
            .map(|x| x.unwrap()).collect::<Vec<usize>>();


        if somes.len() < 2 || time_outs == self.runs.len() {
            return TimeOutIncluded(time_outs, None)
        }

        let sum: usize = somes.iter().sum();
        let mean = sum as f64 / somes.len() as f64;

        let variance = somes.iter()
            .map(|&x| {
                let diff = x as f64 - mean;
                diff * diff
            })
            .sum::<f64>() / (somes.len() - 1) as f64;

        if time_outs == 0 {
            TimeOutFree(variance.sqrt())
        } else {
            TimeOutIncluded(time_outs, Some(variance.sqrt()))
        }
    }
}

pub struct ExperimentSetup {
    operator_number_settings: Vec<usize>,
    free_variables_number_settings: Vec<usize>,
    number_of_formulas_per_setting: usize,
    length_of_data_set: Vec<usize>,
    number_of_runs_per_setting: usize,

    number_of_workers: Vec<usize>,
    set_of_tools: Vec<Tools>,
    input_modes: Vec<InputMode>
}

impl ExperimentSetup {
    fn init(ops: Vec<usize>, fv: Vec<usize>, num_formulas: usize,
            data_sets: Vec<usize>, num_runs: usize, num_workers: Vec<usize>,
            set_of_tools: Vec<Tools>, input_modes: Vec<InputMode>) -> Self {
        ExperimentSetup {
            operator_number_settings: ops,
            free_variables_number_settings: fv,
            number_of_formulas_per_setting: num_formulas,
            length_of_data_set: data_sets,
            number_of_runs_per_setting: num_runs,
            number_of_workers: num_workers,
            set_of_tools,
            input_modes,
        }
    }
}


#[derive(Clone)]
pub struct FormulaGeneratorSetup {
    sig_file: Option<String>,
    out_file: Option<String>,
    seed: Option<usize>,

    num_preds: usize,
    max_arity: usize,
    non_zero: bool,

    //number_operators: usize,
    aggregation: bool,
    //fv_variables: usize,

    prob_and:  Option<f64>,
    prob_or:   Option<f64>,
    prob_eand: Option<f64>,
    prob_nand: Option<f64>,
    prob_rand:  Option<f64>,

    prob_prev: Option<f64>,
    prob_once: Option<f64>,
    prob_next: Option<f64>,
    prob_eventually: Option<f64>,
    prob_since: Option<f64>,
    prob_until: Option<f64>,

    prob_exists: Option<f64>,
    prob_let:    Option<f64>,
    prob_aggreg: Option<f64>,
}

impl FormulaGeneratorSetup {
    fn init(sig_file: Option<String>, out_file: Option<String>, seed: Option<usize>, num_preds: usize, max_arity: usize, non_zero: bool, aggregation: bool, weights: HashMap<String, Option<f64>>) -> Self {
        FormulaGeneratorSetup {
            sig_file, out_file, seed,
            num_preds, max_arity, non_zero, aggregation,
            prob_and: *weights.get("and").unwrap_or(&None),
            prob_or: *weights.get("or").unwrap_or(&None),
            prob_eand: *weights.get("eand").unwrap_or(&None),
            prob_nand: *weights.get("nand").unwrap_or(&None),
            prob_rand: *weights.get("rand").unwrap_or(&None),
            prob_prev: *weights.get("prev").unwrap_or(&None),
            prob_once: *weights.get("once").unwrap_or(&None),
            prob_next: *weights.get("next").unwrap_or(&None),
            prob_eventually: *weights.get("eventually").unwrap_or(&None),
            prob_since: *weights.get("since").unwrap_or(&None),
            prob_until: *weights.get("until").unwrap_or(&None),
            prob_exists: *weights.get("exists").unwrap_or(&None),
            prob_let: *weights.get("let").unwrap_or(&None),
            prob_aggreg: *weights.get("aggreg").unwrap_or(&None),
        }
    }
}

impl FormulaGeneratorSetup {
    fn set_output_file(&mut self, input: String) -> Self {
        self.out_file = Some(input);
        self.clone()
    }
}

fn formula_generator_setup_to_args(fgs: FormulaGeneratorSetup, num_ops: usize, fv: usize) -> Vec<String> {
    let mut args = vec![];
    if let Some(sig_file) = fgs.sig_file { args.append(&mut vec!["-sig".to_string(), sig_file]); }
    if let Some(out_file) = fgs.out_file { args.append(&mut vec!["-out".to_string(), out_file]); }
    if let Some(seed) = fgs.seed { args.append(&mut vec!["-seed".to_string(), format!("{seed}")]); }
    args.append(&mut vec!["-pred".to_string(), format!("{}", fgs.num_preds)]);
    args.append(&mut vec!["-A".to_string(), format!("{}", fgs.max_arity)]);
    if fgs.non_zero { args.push("-nozero".to_string()) }
    args.append(&mut vec!["-S".to_string(), format!("{}", num_ops)]);
    if fgs.aggregation { args.push("-agg".to_string()) }
    args.append(&mut vec!["-fv_ub".to_string(), format!("{}", fv)]);

    let mut opt_weigths = vec![];
    if let Some(p_and) = fgs.prob_and { opt_weigths.push(("and", p_and)); }
    if let Some(p_or) = fgs.prob_or { opt_weigths.push(("or", p_or)); }
    if let Some(p_eand) = fgs.prob_eand { opt_weigths.push(("eand", p_eand)); }
    if let Some(p_nand) = fgs.prob_nand { opt_weigths.push(("nand", p_nand)); }
    if let Some(p_rand) = fgs.prob_rand { opt_weigths.push(("rand", p_rand)); }

    if let Some(p_prev) = fgs.prob_prev { opt_weigths.push(("prev", p_prev)); }
    if let Some(p_next) = fgs.prob_next { opt_weigths.push(("next", p_next)); }
    if let Some(p_once) = fgs.prob_once { opt_weigths.push(("once", p_once)); }
    if let Some(p_eventually) = fgs.prob_eventually { opt_weigths.push(("eventually", p_eventually)); }
    if let Some(p_since) = fgs.prob_since { opt_weigths.push(("since", p_since)); }
    if let Some(p_until) = fgs.prob_until { opt_weigths.push(("until", p_until)); }

    if let Some(p_exists) = fgs.prob_exists { opt_weigths.push(("exists", p_exists)); }
    if let Some(p_let) = fgs.prob_let { opt_weigths.push(("let", p_let)); }
    if let Some(p_agg) = fgs.prob_aggreg { opt_weigths.push(("aggreg", p_agg)); }

    if !opt_weigths.is_empty() {
        let mut dict = "{".to_string();
        let strings : Vec<String> = opt_weigths.iter().map(|(key, weight)| format!("\"{}\": {}", key, weight)).collect();
        for m in strings.iter().skip(1) {
            dict.push_str(&*format!("{}, ", m));
        }
        dict.push_str(&*format!("{}", strings[0]));
        dict.push('}');

        args.append(&mut vec!["-prob_dict".to_string(), dict]);
    }

    args
}

pub struct RerunableExperiment {
    data_setup: ExperimentSetup,
    formula_generator_setup: FormulaGeneratorSetup,
    raw_results: Vec<RunResult>,

    retry_limit: usize,
    time_out_seconds: usize,
    verify_results: bool
}

impl RerunableExperiment {
    fn init(data_setup: ExperimentSetup, formula_generator_setup: FormulaGeneratorSetup,
            retry_limit: usize, time_out_seconds: usize, verify_results: bool) -> Self {
        RerunableExperiment {
            data_setup, formula_generator_setup,
            raw_results: vec![],
            retry_limit, time_out_seconds, verify_results,
        }
    }

    fn add_result(&mut self, run: RunResult) {
        self.raw_results.push(run);
    }
}

pub fn persist_experiment(file: String) -> RerunableExperiment {
    todo!()
}

pub trait ExecuteRerunableExperiment {
    fn empty(dt: ExperimentSetup, fgs: FormulaGeneratorSetup, retry_limit: usize, time_out_seconds: usize, verify_results: bool) -> Self;
    fn init_with_existing(re: RerunableExperiment) -> Self;
    fn create_data(&mut self);
    fn run_experiment(&mut self);
}

impl ExecuteRerunableExperiment for RerunableExperiment {
    fn empty(dt: ExperimentSetup, fgs: FormulaGeneratorSetup, retry_limit: usize, time_out_seconds: usize, verify_results: bool) -> Self {
        RerunableExperiment {
            data_setup: dt,
            formula_generator_setup: fgs,
            raw_results: vec![],
            retry_limit, time_out_seconds, verify_results,
        }
    }

    fn init_with_existing(re: RerunableExperiment) -> Self {
        todo!()
    }

    fn create_data(&mut self) {
        setup_python();
        // write data to files
        if let Err(_) = set_current_dir(PATH_TO_EXPERIMENTS) { panic!("Experiment folder doesn't exists or cannot be accessed") }
        for num_ops in self.data_setup.operator_number_settings.iter() {
            println!("Initialize: Operator {num_ops}");
            let name = format!("Operators_{}", num_ops);
            let dir_name = Path::new(&name);
            if !Path::exists(dir_name) {
                let _ = DirBuilder::new().create(dir_name);
            }

            for num_fv in self.data_setup.free_variables_number_settings.iter() {
                println!("      Generate data for Free Variables {num_fv}");
                let _ = set_current_dir(dir_name);
                let name = format!("Free_variables_{num_fv}");
                let sub_dir_name = Path::new(&name);
                if !Path::exists(sub_dir_name) {
                    let _ = DirBuilder::new().create(sub_dir_name);
                }
                let _ = set_current_dir(sub_dir_name);

                for num in 0..self.data_setup.number_of_formulas_per_setting {
                    let name = format!("op{num_ops}fv{num_fv}i{num}");
                    let sub_dir_name1 = Path::new(&name);
                    println!("              Generate formulas {}/{}", num+1, self.data_setup.number_of_formulas_per_setting);
                    if !Path::exists(sub_dir_name1) {
                        let _ = DirBuilder::new().recursive(true).create(sub_dir_name1);
                        let _ = set_current_dir(&sub_dir_name1);

                        let out_file_name = format!("{PATH_TO_EXPERIMENTS}/Operators_{num_ops}/Free_variables_{num_fv}/{name}/{name}");
                        self.formula_generator_setup.set_output_file(out_file_name);
                        try_to_create_ground_truth(self.formula_generator_setup.clone(), *num_ops, *num_fv, name.clone(),
                                                   self.data_setup.length_of_data_set.clone(), self.time_out_seconds, self.retry_limit)
                    }

                    let _ = set_current_dir(sub_dir_name1);
                    let setback_path = format!("{PATH_TO_EXPERIMENTS}/Operators_{num_ops}/Free_variables_{num_fv}");
                    let _ = set_current_dir(setback_path);
                }
                let setback_path = format!("{PATH_TO_EXPERIMENTS}/Operators_{num_ops}");
                let _ = set_current_dir(setback_path);
            }
            let _ = set_current_dir(PATH_TO_EXPERIMENTS);
        }
    }

    fn run_experiment(&mut self) {
        todo!()
    }
}


fn setup_python() {
    println!("-------------- Setup Python -------------");
    let venv_name = "formula_venv";
    let pip_cmd = format!("{}/bin/pip", venv_name);

    let _ = set_current_dir(PATH_TO_FORMULA_GENERATOR);
    if !Path::new(&*format!("{PATH_TO_FORMULA_GENERATOR}/{venv_name}")).exists() {
        println!("Creating virtual environment...");
        println!("First {:?}", Command::new("pwd").output());
        let venv_creation = Command::new("python3")
            .arg("-m")
            .arg("venv")
            .arg(venv_name)
            .status();

        if !venv_creation.is_ok() {
            panic!("Failed to create Virtual")
        }

        let packages = vec!["numpy", "pandas"];
        println!("Installing Python packages: {}", packages.join(", "));
        let _ = Command::new(&pip_cmd).arg("install").args(&packages).output();
    }
}

fn purge_unused_predicates(name: String) {
    // extract all preds from formula
    if let Ok(formula_str) = fs::read_to_string(format!("{name}.mfotl")) {
        let blue_prints = extract_base_blue_prints(generate_evaluation_plan(&parse_formula(&*formula_str)));
        let mut preds = HashSet::new();
        for pred in blue_prints { if let Expr::Fact(arg_name, _) = pred { preds.insert(arg_name); } }

        if let Ok(file) = File::open(format!("{name}.sig")) {
            let reader = BufReader::new(file);
            let mut full_lines = vec![];
            for line in reader.lines() {
                if let Ok(pred) = line { full_lines.push(pred); }
            }

            if let Ok(file) = File::create(format!("{name}.sig")) {
                let mut writer = BufWriter::new(file);
                for line in full_lines {
                    if let Expr::Fact(pred_name, _) = generate_evaluation_plan(&parse_formula(&*line)) {
                        if preds.contains(&pred_name) { let _ = writeln!(writer, "{}", line); }
                    }
                }
            }
        }
    }
}

fn generate_formula(setup: FormulaGeneratorSetup, num_op: usize, fv: usize, retry_limit: usize) {
    // set environment
    let python_script = "/Users/krq770/CLionProjects/FormulaGenerator/gen_for.py";
    let python_venv_cmd = "/Users/krq770/CLionProjects/FormulaGenerator/formula_venv/bin/python";

    // call new tool
    let gen_args_tmp = formula_generator_setup_to_args(setup, num_op, fv);
    let gen_args: Vec<&str> = gen_args_tmp.iter().map(|s| s.as_str()).collect();
    for _ in 0..retry_limit {
        match Command::new(&python_venv_cmd).arg(python_script).args(&gen_args).output() {
            Ok(_) => return,
            Err(x) => {println!("Error in formula generation {:?}", x)}
        }
    }

    panic!("Formula Generator retry limit exceeded")
}


fn try_to_create_ground_truth(formula_generator_setup: FormulaGeneratorSetup, num_ops: usize, num_fv: usize, output_name: String, data_set_size: Vec<usize>, time_out_seconds: usize, retry_limit: usize) {
    for i in 0..retry_limit {
        generate_formula(formula_generator_setup.clone(), num_ops, num_fv, retry_limit);
        purge_unused_predicates(output_name.clone());

        let mut flag = true;
        for data_set in data_set_size.clone() {
            // Create CSV file
            let (binding, binding1) = (&*format!("{output_name}.sig"), &*format!("{data_set}"));
            let stream_generator_args = vec![
                "-cp", PATH_TO_TRACE_GENERATOR, "org.example.CsvStreamGenerator",
                "-sig", binding, "-x", "1.0",
                "-e", "1000", binding1
            ];
            if let Ok(out) = Command::new("java").args(&stream_generator_args).output() {
                write_data_file(out, format!("{output_name}_{data_set}"), ".csv".to_string(), false);
            } else { panic!("Data file {:?} was not created", output_name) }

            // replayer
            let binding = &*format!("{output_name}_{data_set}.csv");
            let replayer_args = vec![
                "-cp", PATH_TO_REPLAYER, "org.example.Replayer",
                "-f", "verimon", "-a", "0", binding
            ];
            if let Ok(out) = Command::new("java").args(&replayer_args).output() {
                write_data_file(out, format!("verimon_{output_name}_{data_set}"), "".to_string(), true);
            } else { panic!("CSV {output_name} could not be replayed into VeriMon format") }

            flag = flag && create_base_data_set(output_name.clone(), data_set, time_out_seconds);
        }

        if flag { return; }
        println!("                      Try {}/{}", i+1, retry_limit);
    }

    panic!("Retry Limit exceeded {:?}", output_name)
}

fn create_base_data_set(output_name: String, t: usize, time_out_secs: usize) -> bool {
    let timeout = Duration::from_secs(time_out_secs as u64);
    // create verification set
    let (binding, binding1, binding2) = (&*format!("{output_name}.sig"), &*format!("{output_name}.mfotl"), &*format!("verimon_{output_name}_{t}"));
    let verimon_args = vec!["-sig", binding, "-formula", binding1, "-verified", "-log", binding2];

    let mut child = match Command::new(PATH_TO_VERIMON).args(&verimon_args)
        .stdout(Stdio::piped()).stderr(Stdio::piped()).spawn() {
        Ok(c) => c,
        Err(_) => panic!("failed to spawn VeriMon Thread"),
    };

    let start = Instant::now();
    while start.elapsed() < timeout {
        match child.try_wait() {
            Ok(Some(_)) => { break },
            Ok(None) => { sleep(Duration::from_millis(100)); },
            Err(e) => { panic!("failed at running VeriMon {}", e); }
        }
    }

    if let Ok(Some(_)) = child.try_wait() {
        if let Ok(output) = child.wait_with_output() {
            write_data_file(output, format!("result_verimon_{output_name}_{t}"), "".to_string(), false);
            true
        } else { false }
    } else {
        let _ = child.kill();
        let _ = child.wait();
        false
    }
}



fn main() {
    let dt = ExperimentSetup {
        operator_number_settings: vec![5,10,15,20],
        free_variables_number_settings: vec![2,4],
        number_of_formulas_per_setting: 10,
        length_of_data_set: vec![5, 50],
        number_of_runs_per_setting: 3,
        number_of_workers: vec![1,4],
        set_of_tools: vec![],
        input_modes: vec![],
    };

    let fgs = FormulaGeneratorSetup {
        sig_file: None,
        out_file: None,
        seed: None,
        num_preds: 50,
        max_arity: 5,
        non_zero: false,
        aggregation: false, prob_and: None, prob_or: None, prob_eand: None,
        prob_nand: None, prob_rand: None, prob_prev: None, prob_once: None, prob_next: None,
        prob_eventually: None, prob_since: None, prob_until: None,
        prob_exists: None, prob_let: None, prob_aggreg: None,
    };

    let mut x = RerunableExperiment::init(
        dt,
        fgs,
        20,
        1,
        true);

    x.create_data();
}



/*
fn parse_gen_fma_output(out: Output) -> (String, String) {
    let output_str = String::from_utf8_lossy(&out.stdout).to_string();
    parse_gen_fma_wrapper(output_str)
}

fn replace_pattern(input: String) -> String {
    // Define the regular expression pattern
    let pattern = regex::Regex::new(r"\((\d+),(\d+)\)").unwrap();

    // Replace matches using the provided closure
    let result = pattern.replace_all(&*input, |caps: &regex::Captures| {
        // Extract the captured numbers
        let x1 = caps[1].to_string().parse::<usize>().unwrap();
        let x2 = caps[2].to_string().parse::<usize>().unwrap();

        // Construct the replacement string
        if x1+1 == x2 {
            format!("[{},{})", x1, x2)
        } else {
            format!("({},{})", x1, x2)
        }

    });

    result.into()
}

fn write_gen_fma_output(sig: String, mfotl: String, name: String) {
    let sig_name = format!("{name}.sig");
    let file = File::create(sig_name);
    if let Ok(mut wf) = file {
        let _ = wf.write_all(sig.as_ref());
    }

    let mfotl_name = format!("{name}.mfotl");
    let file = File::create(mfotl_name);
    if let Ok(mut wf) = file {
        let _ = wf.write_all(mfotl.as_ref());
    }
}

fn data_generation(operators: Vec<i32>, free_variables: Vec<i32>, trace_len: Vec<i32>, num_formulas: i32, max_lb: i32, max_rb: i32) {
    // generate formula and signature
    let _ = set_current_dir(PATH_TO_EXPERIMENTS);
    for op in operators {
        println!("Initialize: Operator {op}");
        let name = format!("Operators_{}", op);
        let dir_name = Path::new(&name);
        if !Path::exists(dir_name) {
            let _ = DirBuilder::new().create(dir_name);
        }

        //set_current_dir(dir_name);
        //println!("{:?}", current_dir());
        for fv in free_variables.clone() {
            println!("      Generate data for Free Variables {fv}");
            let _ = set_current_dir(dir_name);
            //println!("   Free vars {fv} {:?}", current_dir());
            let name = format!("Free_variables_{fv}");
            let sub_dir_name = Path::new(&name);
            if !Path::exists(sub_dir_name) {
                let _ = DirBuilder::new().create(sub_dir_name);
            }

            let _ = set_current_dir(sub_dir_name);
            //println!("      in fv {fv} {:?}", current_dir());

            for i in 0..num_formulas {
                let name = format!("op{op}fv{fv}i{i}");
                let sub_dir_name1 = Path::new(&name);
                println!("              Generate formulas {}/{num_formulas}", i+1);
                if !Path::exists(sub_dir_name1) {
                    let _ = DirBuilder::new().recursive(true).create(sub_dir_name1);
                    let _ = set_current_dir(&sub_dir_name1);

                    let output_name = format!("op{}fv{}i{}", op, fv, i);
                    // populate file if either non-existent or empty
                    if !Path::exists(Path::new(&output_name.clone())) {
                        match Command::new(PATH_TO_FORMULA_GENERATOR).arg("-nolet").arg("-size").arg(&format!("{op}"))
                            .arg("-free_vars").arg(&format!("{fv}")).arg("-max_lb").arg(&format!("{max_lb}")).arg("-max_interval")
                            .arg(&format!("{max_rb}")).arg(&format!("op{}fv{}i{}", op, fv, i)).output() {
                            Ok(x) => {
                                let (sig, mfotl) = parse_gen_fma_output(x);
                                let new_mfotl = replace_pattern(mfotl);
                                write_gen_fma_output(sig, new_mfotl, output_name.clone());

                                let mut is_empty = false;
                                let file = File::open(output_name.clone());
                                if let Ok(wf) = file {
                                    is_empty = wf.metadata().unwrap().len() == 0;
                                }

                                for t in trace_len.clone() {
                                    println!("                      Generate data sets {t}");
                                    if !Path::exists(Path::new(&output_name.clone())) || (Path::exists(Path::new(&output_name.clone())) && is_empty) {
                                        create_base_data_set(output_name.clone(), t as usize, 10usize);
                                    }
                                }
                            }
                            Err(x) => { println!("err {:?}", x) }
                        };
                    }
                }

                let _ = set_current_dir(sub_dir_name1);
                let setback_path = format!("{PATH_TO_EXPERIMENTS}/Operators_{op}/Free_variables_{fv}");
                let _ = set_current_dir(setback_path);
            }

            let setback_path = format!("{PATH_TO_EXPERIMENTS}/Operators_{op}");
            let _ = set_current_dir(setback_path);
        }
        let _ = set_current_dir(PATH_TO_EXPERIMENTS);
    }
}

fn timely_benchmark(worker_num: Vec<i32>, operators: Vec<i32>, free_variables: Vec<i32>, trace_len: Vec<i32>, num_formulas: i32, runs: i32, result: &mut HashMap<(String, i32, i32, i32, i32, i32), u128>) {
    let _ = set_current_dir(PATH_TO_EXPERIMENTS);
    for op in operators {
        let name = format!("Operators_{}", op);
        let dir_name = Path::new(&name);

        for fv in free_variables.clone() {
            let _ = set_current_dir(dir_name);
            let name = format!("Free_variables_{fv}");
            let sub_dir_name = Path::new(&name);
            let _ = set_current_dir(sub_dir_name);

            for i in 0..num_formulas {
                let name = format!("op{op}fv{fv}i{i}");
                let sub_dir_name1 = Path::new(&name);
                let _ = set_current_dir(&sub_dir_name1);

                let mfotl = format!("{name}.mfotl");
                let formula = File::open(mfotl);
                if let Ok(file) = formula {
                    let mut form = "".to_string();
                    for f in BufReader::new(file).lines() {
                        form.push_str(&f.unwrap());
                    }

                    let path_to_folder = format!("{PATH_TO_EXPERIMENTS}/Operators_{op}/Free_variables_{fv}/{name}");

                    // populate file if either non-existent or empty
                    for worker in worker_num.clone() {
                        for t in trace_len.clone() {
                            let mut running_sum = 0;
                            println!("{}", format!("Operators_{op}/Free_variables_{fv}/{name} Worker {worker} trace {t}"));
                            for _ in 0..runs {
                                let _ = fs::remove_file("res.txt");
                                let start = Instant::now();
                                match Command::new(PATH_TO_TIMELYMON).arg(&form)
                                    .arg(&format!("{path_to_folder}/wm_{name}_{t}.csv"))
                                    .arg("-m").arg("1")
                                    //.arg("-o").arg(&format!("timely_res_f_{t}.txt"))
                                    .arg("-w").arg(&format!("{worker}"))
                                    .output() {
                                    Ok(output) => {
                                        //println!("status: {}", output.status);
                                        let mut file = File::create(format!("timely_res_f_{t}.txt")).expect("Failed to create file");
                                        file.write_all(&output.stdout).expect("Failed to write stdout to file");
                                        //println!("stdout: {}", String::from_utf8_lossy(&output.stdout));
                                        println!("stderr: {}", String::from_utf8_lossy(&output.stderr));
                                    }
                                    Err(_) => {}
                                }
                                // run command
                                let end = start.elapsed().as_micros();
                                running_sum += end;
                                println!("TimelyMon End {:?}", end);

                                if !verify_timely_result(format!("result_verimon_{name}_{t}"), t as usize, MAX_TS as i32) {
                                    println!("------------------------------------------------------------------------------------------------------------------ False");
                                    let _msg = format!("ERROR in :Operators {op} fv {fv} trace {t}");
                                    //panic!("{}", msg)
                                }
                            }

                            let avg = running_sum / runs as u128;
                            let key = (format!("Timely"), op, fv, i, worker, t);

                            result.insert(key.clone(), avg);
                        }
                    }

                    /*for worker in worker_num.clone() {
                        for t in trace_len.clone() {
                            let mut running_sum = 0;
                            println!("{}", format!("Operators_{op}/Free_variables_{fv}/{name} Worker {worker} trace {t}"));
                            for _ in 0..runs {
                                let _ = fs::remove_file("res.txt");
                                let start = Instant::now();
                                match Command::new(PATH_TO_TIMELYMON).arg(&form)
                                    .arg("-m").arg("0")
                                    .arg("-o").arg("res.txt")
                                    .arg("--advanced-flow-control-off").arg("1")
                                    .arg("-w").arg(&format!("{worker}")).arg("-f")
                                    .arg(&format!("{path_to_folder}/wm_{name}_{t}.csv"))
                                    .output() {
                                    Ok(output) => {
                                        println!("status: {}", output.status);
                                        println!("stdout: {}", String::from_utf8_lossy(&output.stdout));
                                        println!("stderr: {}", String::from_utf8_lossy(&output.stderr));
                                    }
                                    Err(_) => {}
                                }
                                // run command
                                let end = start.elapsed().as_micros();
                                running_sum += end;
                                println!("TimelyMon End {:?}", end);

                                if !verify_timely_result(format!("result_verimon_{name}_{t}")) {
                                    println!("----------------------------------------------------------------------------- False");
                                    let msg = format!("ERROR in :Operators {op} fv {fv} trace {t}");
                                    panic!("{}", msg)
                                }
                                //println!("-----------------------------------------------{:?}", verify_result(format!("result_verimon_{name}_{t}")));
                                //assert!(verify_result(format!("result_verimon_{name}_{t}")));

                            }

                            let avg = running_sum / runs as u128;
                            let key = (format!("OOO-Timely"), op, fv, i, worker, t);

                            result.insert(key.clone(), avg);
                        }
                    }*/

                    /*for worker in worker_num.clone() {
                        for t in trace_len.clone() {
                            let mut running_sum = 0;
                            println!("{}", format!("Operators_{op}/Free_variables_{fv}/{name} {worker} trace {t} Timely Worker"));
                            for _ in 0..runs {
                                let _ = fs::remove_file("res.txt");
                                let start = Instant::now();
                                match Command::new(PATH_TO_TIMELYMON).arg(&form)
                                    .arg("-m").arg("0")
                                    .arg("-o").arg("res.txt")
                                    .arg("-w").arg(&format!("{worker}"))
                                    .arg(&format!("{path_to_folder}/{name}_{t}_delayed.csv"))
                                    .output() {
                                    Ok(_output) => {
                                        //println!("status: {}", output.status);
                                        //println!("stdout: {}", String::from_utf8_lossy(&output.stdout));
                                        //println!("stderr: {}", String::from_utf8_lossy(&output.stderr));
                                    }
                                    Err(_) => {}
                                }
                                // run command
                                let end = start.elapsed().as_micros();
                                running_sum += end;
                                //println!("End {:?}", end);

                                // eventually assert!() and break if error
                                if !verify_timely_result(format!("result_verimon_{name}_{t}"), 500) {
                                    println!("----------------------------------------------------------------------------- False")
                                }
                                //println!("-----------------------------------------------{:?}", verify_result(format!("result_verimon_{name}_{t}")));
                                //assert!(verify_result(format!("result_verimon_{name}_{t}")));
                            }

                            let avg = running_sum / runs as u128;
                            let key = (format!("OOO-Timely"), op, fv, i, worker, t);
                            //println!("Average: {:?}", avg);

                            result.insert(key.clone(), avg);
                        }
                    }*/

                    // monpoly
                    for t in trace_len.clone() {
                        let mut running_sum = 0;
                        println!("{}", format!("Operators_{op}/Free_variables_{fv}/{name} trace {t} MonPoly"));
                        for _ in 0..runs {
                            let start = Instant::now();
                            match Command::new(PATH_TO_VERIMON).arg("-sig")
                                .arg(&format!("{name}.sig")).arg("-formula")
                                .arg(&format!("{name}.mfotl")).arg("-log")
                                .arg(&format!("verimon_{name}_{t}")).output() {
                                Ok(x) => {
                                    let data_file = format!("result_monpoly_{name}_{t}");
                                    write_data_file(x, data_file, "".to_string(), false);
                                }
                                Err(_) => {}
                            }
                            // run command
                            let end = start.elapsed().as_micros();
                            running_sum += end;
                            println!("MonPoly End {:?}", end);
                        }

                        if !verify_monpoly_result(format!("result_verimon_{name}_{t}"), format!("result_monpoly_{name}_{t}")) {
                            println!("----------------------------------------------------------------------------- False");
                            let _msg = format!("ERROR in: Operators {op} fv {fv} trace {t}");
                            //panic!("{}", msg)
                        }

                        let avg = running_sum / runs as u128;
                        let key = (format!("MonPoly"), op, fv, i, 1, t);
                        //println!("Average: {:?}", avg);

                        result.insert(key.clone(), avg);
                    }

                    // verimon
                    for t in trace_len.clone() {
                        let mut running_sum = 0;
                        println!("{}", format!("Operators_{op}/Free_variables_{fv}/{name} trace {t} VeriMon"));
                        for _ in 0..runs {
                            let start = Instant::now();
                            match Command::new(PATH_TO_VERIMON).arg("-sig")
                                .arg(&format!("{name}.sig")).arg("-formula")
                                .arg(&format!("{name}.mfotl")).arg("-verified")
                                .arg("-log").arg(&format!("verimon_{name}_{t}")).output() {
                                Ok(_output) => {
                                    /*println!("status: {}", output.status);
                                    println!("stdout: {}", String::from_utf8_lossy(&output.stdout));
                                    println!("stderr: {}", String::from_utf8_lossy(&output.stderr));*/
                                }
                                Err(_) => {}
                            }
                            // run command
                            let end = start.elapsed().as_micros();
                            running_sum += end;
                            println!("Verimon End {:?}", end);
                        }

                        let avg = running_sum / runs as u128;
                        let key = (format!("Verimon"), op, fv, i, 1, t);
                        //println!("Average: {:?}", avg);

                        result.insert(key.clone(), avg);
                    }
                } else {
                    println!("{op} {fv} {i} is missing formula");
                }

                println!("\n");
                let _ = set_current_dir(sub_dir_name1);
                let setback_path = format!("{PATH_TO_EXPERIMENTS}/Operators_{op}/Free_variables_{fv}");
                let _ = set_current_dir(setback_path);
            }

            let setback_path = format!("{PATH_TO_EXPERIMENTS}/Operators_{op}");
            let _ = set_current_dir(setback_path);
        }
        let _ = set_current_dir(PATH_TO_EXPERIMENTS);
    }
}


fn mainy() {
    let operators = vec![10, 50, 100, 150, 200, 250];//, 150, 200, 250];vec![5, 10, 15, 20, 25, 30, 35, 40, 45, 50];//, 55, 60, 65, 70, 75, 80, 85, 90, 95, 100];
    let free_variables = vec![0];//2, 4, 6, 8, 10];
    let trace_len = vec![200];//0, 50, 100];//, 150, 200];//, 100];//, 250];
    let num_formulas = 10;
    let worker_num = vec![6];//1,2,4,6];
    let runs = 1;
    let max_lb = 14;
    let max_rb = 49;

    // disgusting
    let mut result: HashMap<(String, i32, i32, i32, i32, i32), u128> = HashMap::new();
    data_generation(operators.clone(), free_variables.clone(), trace_len.clone(), num_formulas, max_lb, max_rb);

    // in-order, maximum delay
        // 5 runs, 1,2,4,6
    timely_benchmark(worker_num, operators.clone(), free_variables.clone(), trace_len.clone(), num_formulas, runs, &mut result);

    // store result of each run as a vector of points
    // the vector is stored in a hashmap
    // the trend line is computed as an average also in a hashmap
    results_to_csv(&mut result);

    // store and provide results
    for (k,v) in result {
        println!("{:?}: {:?}", k, v);
    }
}

fn results_to_csv(result: &mut HashMap<(String, i32, i32, i32, i32, i32), u128>) {
    let file = File::create(PATH_TO_RESULTS);
    if let Ok(wf) = file {
        let mut r = "".to_string();
        // trace -> ops -> fvs -> formula -> tool -> worker -> average
        for ((tool, ops, fv, num_formual, worker, trace), v) in result {
            r.push_str(&format!("{:?}, {:?}, {:?}, {:?}, {:?}, {:?}, {:?}\n", trace, ops, fv, num_formual, tool, worker, v));
        }
        let _ = BufWriter::new(&wf).write_all(r.as_ref());
    } else {
        println!("File not found {:?}", PATH_TO_RESULTS)
    }
}
*/

#[cfg(test)]
mod test {
    use crate::{RunResult, RunResultAggregator, TaintedResult, Tools};
    use crate::RunParameters::Mode;

    #[test]
    fn test_min() {
        let x = vec![None, None, None, Some(12usize), Some(446476usize)];
        let mut xx = RunResult { tool: Tools::TimelyMon, id: Mode(0,0,0), runs: x };
        assert_eq!(xx.min(), Some(12usize));

        let x = vec![None, None, None, Some(446476usize)];
        let mut xx = RunResult { tool: Tools::TimelyMon, id: Mode(0,0,0), runs: x };
        assert_eq!(xx.min(), Some(446476usize));

        let x = vec![None, None, None];
        let mut xx = RunResult { tool: Tools::TimelyMon, id: Mode(0,0,0), runs: x };
        assert_eq!(xx.min(), None);
    }

    #[test]
    fn test_max() {
        let x = vec![None, None, None, Some(12usize), Some(446476usize)];
        let mut xx = RunResult { tool: Tools::TimelyMon, id: Mode(0,0,0), runs: x };
        assert_eq!(xx.max(), Some(446476usize));

        let x = vec![None, None, None, Some(12usize)];
        let mut xx = RunResult { tool: Tools::TimelyMon, id: Mode(0,0,0), runs: x };
        assert_eq!(xx.max(), Some(12usize));

        let x = vec![None, None, None];
        let mut xx = RunResult { tool: Tools::TimelyMon, id: Mode(0,0,0), runs: x };
        assert_eq!(xx.max(), None);
    }

    #[test]
    fn test_average() {
        let x = vec![None, None, None, Some(12usize), Some(28usize)];
        let mut xx = RunResult { tool: Tools::TimelyMon, id: Mode(0,0,0), runs: x };
        assert_eq!(xx.average(), TaintedResult::TimeOutIncluded(3, Some(20.0)));

        let x = vec![None, Some(22usize), Some(28usize)];
        let mut xx = RunResult { tool: Tools::TimelyMon, id: Mode(0,0,0), runs: x };
        assert_eq!(xx.average(), TaintedResult::TimeOutIncluded(1, Some(25.0)));

        let x = vec![Some(22usize), Some(28usize)];
        let mut xx = RunResult { tool: Tools::TimelyMon, id: Mode(0,0,0), runs: x };
        assert_eq!(xx.average(), TaintedResult::TimeOutFree(25.0));

        let x = vec![None, None, None];
        let mut xx = RunResult { tool: Tools::TimelyMon, id: Mode(0,0,0), runs: x };
        assert_eq!(xx.average(), TaintedResult::TimeOutIncluded(3, None));
    }

    #[test]
    fn test_median() {
        let x = vec![None, None, None, Some(12usize), Some(28usize)];
        let mut xx = RunResult { tool: Tools::TimelyMon, id: Mode(0,0,0), runs: x };
        assert_eq!(xx.median(), TaintedResult::TimeOutIncluded(3, Some(20.0)));

        let x = vec![Some(2usize), Some(22usize), Some(28usize)];
        let mut xx = RunResult { tool: Tools::TimelyMon, id: Mode(0,0,0), runs: x };
        assert_eq!(xx.median(), TaintedResult::TimeOutFree(22.0));

        let x = vec![Some(22usize), Some(28usize)];
        let mut xx = RunResult { tool: Tools::TimelyMon, id: Mode(0,0,0), runs: x };
        assert_eq!(xx.median(), TaintedResult::TimeOutFree(25.0));

        let x = vec![None, None, None];
        let mut xx = RunResult { tool: Tools::TimelyMon, id: Mode(0,0,0), runs: x };
        assert_eq!(xx.median(), TaintedResult::TimeOutIncluded(3, None));
    }
}