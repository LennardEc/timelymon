extern crate monitor;
extern crate timely;
extern crate clap;
extern crate nom;

use std::fs::{DirBuilder, File};
use std::io::{BufRead, BufReader, BufWriter, Write};
use std::path::{Path, PathBuf};
use monitor::parser::csv_parser::{parse_file_to_line_segments, parse_file_to_strings};

use std::env::{set_current_dir};
use std::collections::{HashMap, HashSet};
use std::{fs};
use std::ops::Div;
use std::process::{Command, Stdio};
use std::thread::sleep;
use std::time::{Duration, Instant};
use itertools::{Itertools};
use rand::prelude::SliceRandom;
use rand::Rng;
use rand_chacha::ChaCha20Rng;
use rand_chacha::rand_core::SeedableRng;
use timely::Container;
use monitor::{Expr, generate_evaluation_plan, parse_formula};
use monitor::tools::paths::{MAX_TS, PATH_TO_EXPERIMENTS, PATH_TO_FORMULA_GENERATOR, PATH_TO_REPLAYER, PATH_TO_TIMELYMON, PATH_TO_TRACE_GENERATOR, PATH_TO_VERIMON};
use monitor::tools::shared_functions::{infuse_watermarks, verify_monpoly_result, verify_timely_result, verify_timely_result_new, write_data_file};
use monitor::tools::shared_types::InputMode;
use monitor::types::extract_base_blue_prints;
use crate::TaintedResult::{TimeOutFree, TimeOutIncluded};

const SEED: [u8; 32] = [1; 32];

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
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub enum Tools {
    TimelyMon, VeriMon, MonPoly
}

#[derive(Clone, Debug)]
pub enum RunParameters {
    // number of operators, free variables, file number, data set, worker
    Mode(usize, usize, usize, usize, usize)
}

impl RunParameters {
    fn num_ops(self) -> usize {
        match self { RunParameters::Mode(num, _, _, _, _) => {num} }
    }

    fn num_fv(self) -> usize {
        match self { RunParameters::Mode(_, num, _, _, _) => {num} }
    }

    fn formula_num(self) -> usize {
        match self { RunParameters::Mode(_, _,num, _, _) => {num} }
    }

    fn data_set(self) -> usize {
        match self { RunParameters::Mode(_, _, _, num, _) => {num} }
    }

    fn worker(self) -> usize {
        match self { RunParameters::Mode(_, _, _, _, num) => {num} }
    }
}

#[derive(Debug, Clone)]
pub struct RunResult {
    tool: Tools,
    id: RunParameters,
    order: InputMode,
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
    input_modes: Vec<InputMode>,
    delay_std_dev: f64,
    maximum_distance: usize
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
            delay_std_dev: 0.0,
            maximum_distance: 0,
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
    fn analyze_experiment(&mut self);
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
                                                   self.data_setup.length_of_data_set.clone(), self.data_setup.input_modes.clone(),
                                                   self.time_out_seconds, self.retry_limit, self.data_setup.delay_std_dev.clone(), self.data_setup.maximum_distance.clone())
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
        let timeout = Duration::from_secs(self.time_out_seconds as u64);
        let check_rate = 10u64;

        let _ = set_current_dir(PATH_TO_EXPERIMENTS);
        for num_ops in self.data_setup.operator_number_settings.clone() {
            let tmp = format!("Operators_{}", num_ops);
            let dir_name = Path::new(&tmp);
            for num_fv in self.data_setup.free_variables_number_settings.clone() {
                let _ = set_current_dir(dir_name);
                let _ = set_current_dir(Path::new(&format!("Free_variables_{num_fv}")));
                for run in 0..self.data_setup.number_of_formulas_per_setting.clone() {
                    let name = format!("op{num_ops}fv{num_fv}i{run}");
                    let sub_dir_name1 = Path::new(&name);
                    println!("\n{name}");
                    let _ = set_current_dir(&Path::new(&sub_dir_name1));
                    for data_set in self.data_setup.length_of_data_set.clone() {
                        for tool in self.data_setup.set_of_tools.clone() {
                            match tool {
                                Tools::TimelyMon => {
                                    let path_to_folder = format!("{PATH_TO_EXPERIMENTS}/Operators_{num_ops}/Free_variables_{num_fv}/{name}");
                                    let path_to_formula = format!("{path_to_folder}/{name}.mfotl");
                                    for mode in self.data_setup.input_modes.clone() {
                                        for worker in self.data_setup.number_of_workers.clone() {
                                            let mut runresults = RunResult {
                                                tool: tool.clone(),
                                                id: RunParameters::Mode(num_ops, num_fv, run, data_set, worker),
                                                order: mode.clone(),
                                                runs: vec![],
                                            };

                                            for _ in 0..self.data_setup.number_of_runs_per_setting {
                                                let input_file = match mode {
                                                    InputMode::InOrder => &*format!("{path_to_folder}/wm_{name}_{data_set}.csv"),
                                                    InputMode::OooTuple => &*format!("{path_to_folder}/{name}_{data_set}_ooo_tuple.csv"),
                                                    InputMode::OooEpoch => &*format!("{path_to_folder}/{name}_{data_set}_ooo_epoch.csv"),
                                                    InputMode::Delay => &*format!("{path_to_folder}/{name}_{data_set}_delay.csv"),
                                                    InputMode::Reverse => &*format!("{path_to_folder}/{name}_{data_set}_reverse.csv"),
                                                };
                                                // run timely over command line
                                                let (binding, binding1) = (&*format!("{path_to_folder}/result_timely_{name}_{data_set}_{mode}.csv"),  &*format!("{worker}"));
                                                let timely_args = vec![
                                                    &*path_to_formula, input_file, "-m", "0",
                                                    "-o", binding, "-w", binding1
                                                ];

                                                let start = Instant::now();
                                                let mut child = match Command::new(PATH_TO_TIMELYMON).args(&timely_args)
                                                    .stdout(Stdio::piped()).stderr(Stdio::piped()).spawn(){
                                                    Ok(c) => c,
                                                    Err(_) => panic!("failed to spawn Timely Thread"),
                                                };

                                                while start.elapsed() < timeout {
                                                    match child.try_wait() {
                                                        Ok(Some(_)) => { break },
                                                        Ok(None) => { sleep(Duration::from_millis(check_rate)); },
                                                        Err(e) => { panic!("failed at running TimelyMon {}", e); }
                                                    }
                                                }

                                                if let Ok(Some(_)) = child.try_wait() {
                                                    println!("Timely {}", start.elapsed().as_micros() as usize);
                                                    runresults.add_result(Some(start.elapsed().as_micros() as usize));
                                                    if !verify_timely_result_new(format!("result_verimon_{name}_{data_set}"), format!("{path_to_folder}/result_timely_{name}_{data_set}_{mode}.csv")) {
                                                        //println!("Timely ==> ERROR in :Operators {num_ops} fv {num_fv} trace {data_set}  mode {mode}");
                                                    }
                                                } else {
                                                    let _ = child.kill();
                                                    let _ = child.wait();
                                                    runresults.add_result(None);
                                                }
                                            }
                                            self.add_result(runresults);
                                        }
                                    }
                                }
                                Tools::VeriMon => {
                                    let mut runresults = RunResult {
                                        tool,
                                        id: RunParameters::Mode(num_ops, num_fv, run, data_set, 1usize),
                                        order: InputMode::InOrder,
                                        runs: vec![],
                                    };

                                    let path_to_folder = format!("{PATH_TO_EXPERIMENTS}/Operators_{num_ops}/Free_variables_{num_fv}/{name}");
                                    for _ in 0..self.data_setup.number_of_runs_per_setting {
                                        // create verification set
                                        let (binding, binding1, binding2) = (&*format!("{path_to_folder}/{name}.sig"), &*format!("{path_to_folder}/{name}.mfotl"), &*format!("{path_to_folder}/verimon_{name}_{data_set}"));
                                        let verimon_args = vec!["-sig", binding, "-formula", binding1, "-verified", "-log", binding2];

                                        let start = Instant::now();
                                        let mut child = match Command::new(PATH_TO_VERIMON).args(&verimon_args)
                                            .stdout(Stdio::piped()).stderr(Stdio::piped()).spawn() {
                                            Ok(c) => c,
                                            Err(_) => panic!("failed to spawn VeriMon Thread"),
                                        };

                                        while start.elapsed() < timeout {
                                            match child.try_wait() {
                                                Ok(Some(_)) => { break },
                                                Ok(None) => { sleep(Duration::from_millis(check_rate)); },
                                                Err(e) => { panic!("failed at running VeriMon {}", e); }
                                            }
                                        }

                                        if let Ok(Some(_)) = child.try_wait() {
                                            println!("VeriMon {}", start.elapsed().as_micros() as usize);
                                            runresults.add_result(Some(start.elapsed().as_micros() as usize));
                                        } else {
                                            let _ = child.kill();
                                            let _ = child.wait();
                                            runresults.add_result(None);
                                        }
                                    }
                                    self.add_result(runresults);
                                }
                                Tools::MonPoly => {
                                    let mut runresults = RunResult {
                                        tool,
                                        id: RunParameters::Mode(num_ops, num_fv, run, data_set, 1usize),
                                        order: InputMode::InOrder,
                                        runs: vec![],
                                    };

                                    let path_to_folder = format!("{PATH_TO_EXPERIMENTS}/Operators_{num_ops}/Free_variables_{num_fv}/{name}");
                                    for _ in 0..self.data_setup.number_of_runs_per_setting {
                                        let (binding, binding1, binding2) = (&*format!("{path_to_folder}/{name}.sig"), &*format!("{path_to_folder}/{name}.mfotl"), &*format!("{path_to_folder}/verimon_{name}_{data_set}"));
                                        let monpoly_args = vec!["-sig", binding, "-formula", binding1, "-log", binding2];

                                        let start = Instant::now();
                                        let mut child = match Command::new(PATH_TO_VERIMON).args(&monpoly_args)
                                            .stdout(Stdio::piped()).stderr(Stdio::piped()).spawn() {
                                            Ok(c) => c,
                                            Err(_) => panic!("failed to spawn MonPoly Thread"),
                                        };

                                        while start.elapsed() < timeout {
                                            match child.try_wait() {
                                                Ok(Some(_)) => { break },
                                                Ok(None) => { sleep(Duration::from_millis(check_rate)); },
                                                Err(e) => { panic!("failed at running VeriMon {}", e); }
                                            }
                                        }

                                        if let Ok(Some(_)) = child.try_wait() {
                                            println!("MonPoly {}", start.elapsed().as_micros() as usize);
                                            runresults.add_result(Some(start.elapsed().as_micros() as usize));
                                            if let Ok(output) = child.wait_with_output() {
                                                write_data_file(output, format!("{path_to_folder}/result_monpoly_{name}_{data_set}"), "".to_string(), false);
                                            }
                                            if !verify_monpoly_result(format!("{path_to_folder}/result_verimon_{name}_{data_set}"), format!("{path_to_folder}/result_monpoly_{name}_{data_set}")) {
                                                println!("MonPoly ==> ERROR in :Operators {num_ops} fv {num_fv} trace {data_set}");
                                            }
                                        } else {
                                            let _ = child.kill();
                                            let _ = child.wait();
                                            runresults.add_result(None);
                                        }
                                    }
                                    self.add_result(runresults);
                                }
                            }
                        }
                    }
                    let _ = set_current_dir(sub_dir_name1);
                    let _ = set_current_dir(format!("{PATH_TO_EXPERIMENTS}/Operators_{num_ops}/Free_variables_{num_fv}"));
                }

                let _ = set_current_dir(format!("{PATH_TO_EXPERIMENTS}/Operators_{num_ops}"));
            }
        }
    }

    fn analyze_experiment(&mut self) {
        // assume only a single fv setting for now
        // group by data set size
        let mut data_sets: HashMap<usize, Vec<RunResult>> = HashMap::new();
        for raw in self.raw_results.clone() {
            data_sets.entry(raw.id.clone().data_set()).or_insert_with(|| Vec::new()).push(raw);
        }

        for (set_size, raws) in data_sets.iter() {
            let mut agg_tools: HashMap<(Tools, usize, InputMode), Vec<RunResult>> = HashMap::new();
            for raw in raws.clone() {
                agg_tools.entry((raw.tool.clone(), raw.id.clone().worker(), raw.order.clone())).or_insert_with(|| Vec::new()).push(raw.clone());
            }

            for (tool_name, tool_runs) in agg_tools.iter() {
                let mut t_runs = tool_runs.clone();

                t_runs.sort_by(|a, b| a.id.clone().num_ops().cmp(&b.id.clone().num_ops())
                    .then_with(|| a.id.clone().formula_num().cmp(&b.id.clone().formula_num())));

                let mut result = Vec::new();
                let n = self.data_setup.number_of_formulas_per_setting;
                let mut chunk = Vec::with_capacity(n); // is points

                for mut item in t_runs {
                    if let TimeOutFree(s) = item.average() {
                        chunk.push(s);
                    }

                    if chunk.len() == n {
                        result.push(chunk);
                        chunk = Vec::with_capacity(n);
                    }
                }

                let mut avgs = vec![];
                for ts in result.clone() {
                    let mut sum = 0f64;
                    for t in ts {
                        sum += t;
                    }

                    let avg = sum/ (n as f64);
                    avgs.push(avg)

                    /*let x = t.runs.iter().filter(|x| x.is_some()).collect::<Vec<&Option<usize>>>();
                    let y = x.clone().iter().map(|x| x.unwrap()).collect::<Vec<usize>>();
                    points.push(y);*/
                }




                println!("\ndata set {:?} tool name {:?}:\n         {:?}\n         {:?}",set_size, tool_name, result, avgs);

            }
        }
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


fn try_to_create_ground_truth(formula_generator_setup: FormulaGeneratorSetup, num_ops: usize, num_fv: usize, output_name: String, data_set_size: Vec<usize>, input_modes: Vec<InputMode>, time_out_seconds: usize, retry_limit: usize, std_dev: f64, max_distance: usize) {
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

        if flag {
            for data_set in data_set_size.clone() {
                for mode in input_modes.clone() {
                    match mode {
                        InputMode::InOrder => infuse_watermarks(format!("{output_name}_{data_set}.csv")), // already covered by standard case
                        InputMode::OooTuple => {
                            let mut lines = parse_file_to_strings(PathBuf::from(format!("{output_name}_{data_set}.csv")));
                            let mut rng = ChaCha20Rng::from_seed(SEED);
                            lines.shuffle(&mut rng);
                            if let Ok(f) = File::create(format!("{output_name}_{data_set}_ooo_tuple.csv")) {
                                let mut writer = BufWriter::new(f);
                                for l in lines { let _ = writeln!(writer, "{}", l); }
                            }
                        }
                        InputMode::OooEpoch => {
                            let mut seg = parse_file_to_line_segments(PathBuf::from(format!("{output_name}_{data_set}.csv")));
                            let mut rng = ChaCha20Rng::from_seed(SEED);
                            seg.shuffle(&mut rng);
                            if let Ok(f) = File::create(format!("{output_name}_{data_set}_ooo_epoch.csv")) {
                                let mut writer = BufWriter::new(f);
                                for sg in seg {
                                    for l in sg { let _ = writeln!(writer, "{}", l); }
                                }
                            }
                        }
                        InputMode::Delay => {
                            let mut segs = parse_file_to_line_segments(PathBuf::from(format!("{output_name}_{data_set}.csv")));
                            let mut rng = ChaCha20Rng::from_seed(SEED);

                            let mut moved_elems: Vec<(Vec<String>, usize)> = Vec::with_capacity(segs.len());
                            for (org_index, seg) in segs.iter_mut().enumerate() {
                                let percentage = rng.gen_range(0.0..std_dev);
                                let max_dist = rng.gen_range(0..max_distance);
                                let elements_to_sample = ((seg.len() as f64) * (percentage / 100.0)).round() as usize;
                                let mut sampled = Vec::with_capacity(elements_to_sample);
                                for _ in 0..elements_to_sample {
                                    if let Some(index) = (0..seg.len()).collect::<Vec<_>>().choose(&mut rng).copied() {
                                        sampled.push(seg.remove(index));
                                    }
                                }
                                moved_elems.push((sampled, org_index + max_dist));
                            }

                            let mut off_set = 0usize;
                            for (delayed_seg, dist) in moved_elems {
                                let new_index = dist + off_set;
                                off_set += 1usize;
                                if new_index > segs.len() {
                                    segs.push(delayed_seg);
                                } else {
                                    segs.insert(new_index, delayed_seg);
                                }
                            }

                            if let Ok(f) = File::create(format!("{output_name}_{data_set}_delay.csv")) {
                                let mut writer = BufWriter::new(f);
                                for seg in segs { for s in seg { let _ = writeln!(writer, "{}", s); } }
                            }
                        }
                        InputMode::Reverse => {
                            let mut lines = parse_file_to_strings(PathBuf::from(format!("{output_name}_{data_set}.csv")));
                            lines.reverse();
                            if let Ok(f) = File::create(format!("{output_name}_{data_set}_reverse.csv")) {
                                let mut writer = BufWriter::new(f);
                                for l in lines { let _ = writeln!(writer, "{}", l); }
                            }
                        }
                    }
                }
            }

            return;
        }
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
        operator_number_settings: vec![10],//, 20, 40, 60],
        free_variables_number_settings: vec![2],//, 10],
        number_of_formulas_per_setting: 1,
        length_of_data_set: vec![50],
        number_of_runs_per_setting: 3,
        number_of_workers: vec![1, 6],
        set_of_tools: vec![Tools::TimelyMon, Tools::MonPoly, Tools::VeriMon],
        input_modes: vec![InputMode::InOrder, InputMode::Delay],
        delay_std_dev: 25.0,
        maximum_distance: 5,
    };

    let fgs = FormulaGeneratorSetup {
        sig_file: None,
        out_file: None,
        seed: None,
        num_preds: 10,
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
        5,
        true);

    x.create_data();
    //x.run_experiment();
    //x.analyze_experiment();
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

#[cfg(test)]
mod test {
    use monitor::tools::shared_types::InputMode;
    use crate::{RunResult, RunResultAggregator, TaintedResult, Tools};
    use crate::RunParameters::Mode;

    #[test]
    fn test_min() {
        let x = vec![None, None, None, Some(12usize), Some(446476usize)];
        let mut xx = RunResult { tool: Tools::TimelyMon, id: Mode(0,0,0, 0, 0), order: InputMode::InOrder, runs: x };
        assert_eq!(xx.min(), Some(12usize));

        let x = vec![None, None, None, Some(446476usize)];
        let mut xx = RunResult { tool: Tools::TimelyMon, id: Mode(0,0,0, 0, 0), order: InputMode::InOrder, runs: x };
        assert_eq!(xx.min(), Some(446476usize));

        let x = vec![None, None, None];
        let mut xx = RunResult { tool: Tools::TimelyMon, id: Mode(0,0,0, 0, 0), order: InputMode::InOrder, runs: x };
        assert_eq!(xx.min(), None);
    }

    #[test]
    fn test_max() {
        let x = vec![None, None, None, Some(12usize), Some(446476usize)];
        let mut xx = RunResult { tool: Tools::TimelyMon, id: Mode(0,0,0, 0, 0), order: InputMode::InOrder, runs: x };
        assert_eq!(xx.max(), Some(446476usize));

        let x = vec![None, None, None, Some(12usize)];
        let mut xx = RunResult { tool: Tools::TimelyMon, id: Mode(0,0,0, 0, 0), order: InputMode::InOrder, runs: x };
        assert_eq!(xx.max(), Some(12usize));

        let x = vec![None, None, None];
        let mut xx = RunResult { tool: Tools::TimelyMon, id: Mode(0,0,0, 0, 0), order: InputMode::InOrder, runs: x };
        assert_eq!(xx.max(), None);
    }

    #[test]
    fn test_average() {
        let x = vec![None, None, None, Some(12usize), Some(28usize)];
        let mut xx = RunResult { tool: Tools::TimelyMon, id: Mode(0,0,0, 0, 0), order: InputMode::InOrder, runs: x };
        assert_eq!(xx.average(), TaintedResult::TimeOutIncluded(3, Some(20.0)));

        let x = vec![None, Some(22usize), Some(28usize)];
        let mut xx = RunResult { tool: Tools::TimelyMon, id: Mode(0,0,0, 0, 0), order: InputMode::InOrder, runs: x };
        assert_eq!(xx.average(), TaintedResult::TimeOutIncluded(1, Some(25.0)));

        let x = vec![Some(22usize), Some(28usize)];
        let mut xx = RunResult { tool: Tools::TimelyMon, id: Mode(0,0,0, 0, 0), order: InputMode::InOrder, runs: x };
        assert_eq!(xx.average(), TaintedResult::TimeOutFree(25.0));

        let x = vec![None, None, None];
        let mut xx = RunResult { tool: Tools::TimelyMon, id: Mode(0,0,0, 0, 0), order: InputMode::InOrder, runs: x };
        assert_eq!(xx.average(), TaintedResult::TimeOutIncluded(3, None));
    }

    #[test]
    fn test_median() {
        let x = vec![None, None, None, Some(12usize), Some(28usize)];
        let mut xx = RunResult { tool: Tools::TimelyMon, id: Mode(0,0,0, 0, 0), order: InputMode::InOrder, runs: x };
        assert_eq!(xx.median(), TaintedResult::TimeOutIncluded(3, Some(20.0)));

        let x = vec![Some(2usize), Some(22usize), Some(28usize)];
        let mut xx = RunResult { tool: Tools::TimelyMon, id: Mode(0,0,0, 0, 0), order: InputMode::InOrder, runs: x };
        assert_eq!(xx.median(), TaintedResult::TimeOutFree(22.0));

        let x = vec![Some(22usize), Some(28usize)];
        let mut xx = RunResult { tool: Tools::TimelyMon, id: Mode(0,0,0, 0, 0), order: InputMode::InOrder, runs: x };
        assert_eq!(xx.median(), TaintedResult::TimeOutFree(25.0));

        let x = vec![None, None, None];
        let mut xx = RunResult { tool: Tools::TimelyMon, id: Mode(0,0,0, 0, 0), order: InputMode::InOrder, runs: x };
        assert_eq!(xx.median(), TaintedResult::TimeOutIncluded(3, None));
    }
}