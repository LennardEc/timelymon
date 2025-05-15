mod run_experiments;
mod data_creation;
mod analysis;
mod data_types;
mod persist_experiments;
mod check_sum;

extern crate ooomonitor;
extern crate clap;
extern crate nom;

use std::fs::{DirBuilder, File};
use std::path::{Path, PathBuf};

use std::env::{set_current_dir};
use std::collections::{HashMap, HashSet};
use std::fs;
use std::io::Read;
use std::ops::Range;
use std::process::Command;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use serde::{Deserialize, Serialize};
use ooomonitor::{Expr, generate_evaluation_plan, parse_formula};

use ooomonitor::tools::paths::{PATH_TO_EXPERIMENTS, PATH_TO_LOCAL_STORAGE, PATH_TO_REPLAYER, PATH_TO_TRACE_GENERATOR};
use ooomonitor::tools::shared_functions::write_data_file;
use ooomonitor::tools::shared_types::{InputMode, output_mode_to_file_suffix};
use ooomonitor::types::extract_base_blue_prints;
use crate::analysis::data_types::{ExperimentResults, RunResult, RunResultAggregator};

use crate::analysis::functions::{create_data_base, multiple_run_analysis, single_run_analysis};
use crate::check_sum::functions::{DirectoryChecksum, load_from_string};
use crate::data_creation::data_types::FormulaGeneratorSetup;
use crate::data_creation::functions::{create_base_data_set, create_input_modes_file, missing_input_modes, setup_python, try_to_create_ground_truth};
use crate::data_types::Tools;
use crate::persist_experiments::data_types::{PersistedExperiment, PersistedExperimentMetaData};
use crate::persist_experiments::functions::{get_git_summaries, load_from_file, save_to_file};
use crate::run_experiments::functions::{run_mon, run_timely};

// Store the experiment receipt in RandomizedTestingFramework, that can be reproduced and rerun
// each rerun can be added and compared to previous runs, allowing for differential performance testing

// Also allow to create new experiments that can then be used as a receipt

#[derive(Serialize, Deserialize, Clone)]
pub struct ExperimentSetup {
    operator_number_settings: Vec<usize>,
    free_variables_number_settings: Vec<usize>,
    number_of_formulas_per_setting: Vec<usize>,
    length_of_data_set: Vec<usize>,
    number_of_runs_per_setting: usize,

    number_of_workers: Vec<usize>,
    set_of_tools: Vec<Tools>,
    input_modes: Vec<InputMode>,
    delay_std_dev: f64,
    maximum_distance: usize
}

impl ExperimentSetup {
    fn init(ops: Vec<usize>, fv: Vec<usize>, num_formulas: Vec<usize>,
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

#[derive(Serialize, Deserialize, Clone)]
pub struct RerunableExperiment {
    experiment_data: RerunableExperimentData,
    experiment_result: ExperimentResults
}


#[derive(Serialize, Deserialize, Clone)]
pub struct RerunableExperimentData {
    name: String,
    data_setup: ExperimentSetup,
    formula_generator_setup: FormulaGeneratorSetup,

    retry_limit: usize,
    minimal_threshold_seconds: usize,
    time_out_seconds: usize,
    verify_results: bool,

    formulas: HashMap<usize, HashMap<usize, HashMap<usize, String>>>
}

impl RerunableExperiment {
    fn add_result(&mut self, run: RunResult) {
        self.experiment_result.raw_results.push(run);
    }
}

pub trait ExecuteRerunableExperiment {
    fn init(name: String, dt: ExperimentSetup, fgs: FormulaGeneratorSetup, retry_limit: usize, minimal_threshold_seconds: usize, time_out_seconds: usize, verify_results: bool) -> Self;
    fn init_from_existing(name: String) -> Self;
    fn run_experiment(&mut self);
    fn analyze_experiments(&mut self);
    fn store_experiment_setup(&mut self, file: String);
    fn load_previous_results(&mut self, name: String) -> Vec<(PersistedExperimentMetaData, ExperimentResults)>;
}

impl ExecuteRerunableExperiment for RerunableExperiment {
    fn init(name: String, dt: ExperimentSetup, fgs: FormulaGeneratorSetup, retry_limit: usize, minimal_threshold_seconds: usize, time_out_seconds: usize, verify_results: bool) -> Self {
        let mut re = RerunableExperiment {
            experiment_data: RerunableExperimentData {
                name,
                data_setup: dt,
                formula_generator_setup: fgs,
                retry_limit, minimal_threshold_seconds,
                time_out_seconds, verify_results,
                formulas: HashMap::new(),
            },
            experiment_result: ExperimentResults {
                run_time_stamp: 0,
                errors: HashMap::new(),
                time_outs: HashMap::new(),
                raw_results: vec![],
            },
        };

        setup_python();
        // write data to files
        if let Err(_) = set_current_dir(PATH_TO_EXPERIMENTS) { panic!("Experiment folder doesn't exists or cannot be accessed") }
        let mut settings = vec![];
        for num_ops in re.experiment_data.data_setup.operator_number_settings.iter() {
            for num_fv in re.experiment_data.data_setup.free_variables_number_settings.iter() {
                for num in re.experiment_data.data_setup.number_of_formulas_per_setting.iter() {
                    settings.push((num_ops.clone(), num_fv.clone(), num.clone()));
                }
            }
        }

        for (num_ops, num_fv, num) in settings.iter() {
            println!("Initialize Operators {num_ops} Free variables {num_fv} Number {}", num+1);

            // num operators
            let op_name = format!("{PATH_TO_EXPERIMENTS}/Operators_{}", num_ops);
            let dir_name = Path::new(&op_name);
            if !Path::exists(dir_name) { let _ = DirBuilder::new().create(dir_name); }

            // free variables
            let fv_name = format!("{}/Free_variables_{num_fv}", op_name);
            let sub_dir_name = Path::new(&fv_name);
            if !Path::exists(sub_dir_name) { let _ = DirBuilder::new().create(sub_dir_name); }

            // num formulas
            let setting_name = format!("op{num_ops}fv{num_fv}i{num}");
            let name_formula = format!("{fv_name}/{setting_name}");
            let formula_dir = Path::new(&name_formula);
            let out_file_name = format!("{name_formula}/{setting_name}");
            if !Path::exists(formula_dir) {
                let _ = DirBuilder::new().recursive(true).create(formula_dir);
                re.experiment_data.formula_generator_setup.set_output_file(out_file_name.clone());
                try_to_create_ground_truth(re.experiment_data.formula_generator_setup.clone(), *num_ops, *num_fv, out_file_name.clone(),
                                           re.experiment_data.data_setup.length_of_data_set.clone(), re.experiment_data.data_setup.input_modes.clone(),
                                           re.experiment_data.minimal_threshold_seconds.clone(), re.experiment_data.time_out_seconds, re.experiment_data.retry_limit,
                                           re.experiment_data.data_setup.delay_std_dev.clone(), re.experiment_data.data_setup.maximum_distance.clone());
            } else {
                for (mode, data_set) in missing_input_modes(out_file_name.clone(), re.experiment_data.data_setup.length_of_data_set.clone(), re.experiment_data.data_setup.input_modes.clone()) {
                    create_input_modes_file(out_file_name.clone(), vec![data_set], vec![mode], re.experiment_data.data_setup.delay_std_dev.clone(), re.experiment_data.data_setup.maximum_distance.clone());
                }
            }

            if let Ok(mut file) = File::open(format!("{}.mfotl",out_file_name)) {
                let mut formula = "".to_string();
                let _ = file.read_to_string(&mut formula);
                re.experiment_data.formulas
                    .entry(*num_ops).or_insert(HashMap::new())
                    .entry(*num_fv).or_insert(HashMap::new())
                    .entry(*num).or_insert(formula);
            }
        }

        let _ = set_current_dir(PATH_TO_EXPERIMENTS);
        re
    }

    fn init_from_existing(name: String) -> Self {
        let full_path = format!("{}/{}", PATH_TO_LOCAL_STORAGE, name);
        let mut pe = load_from_file(&*full_path);
        let mut settings = vec![];
        for num_ops in pe.setup.experiment_data.data_setup.operator_number_settings.iter() {
            for num_fv in pe.setup.experiment_data.data_setup.free_variables_number_settings.iter() {
                for num in pe.setup.experiment_data.data_setup.number_of_formulas_per_setting.iter() {
                    settings.push((num_ops.clone(), num_fv.clone(), num.clone()));
                }
            }
        }

        let mut stored_dir = load_from_string(pe.checksum_string);
        let mut stripped_checksums = stored_dir.checksum_map_without_prefix();

        let mut checksum_dir = DirectoryChecksum::new(format!("{}", PATH_TO_EXPERIMENTS));
        checksum_dir.create();
        if !stored_dir.new_is_subset(checksum_dir) {
            let _ = fs::remove_dir_all(format!("{PATH_TO_EXPERIMENTS}"));
            let _ = fs::create_dir(format!("{PATH_TO_EXPERIMENTS}"));
        }

        for (num_ops, num_fv, num) in settings.iter() {
            // create path
            let op_name = format!("{PATH_TO_EXPERIMENTS}/Operators_{}", num_ops);
            let dir_name = Path::new(&op_name);
            if !Path::exists(dir_name) { let _ = DirBuilder::new().create(dir_name); }

            // free variables
            let fv_name = format!("{}/Free_variables_{num_fv}", op_name);
            let sub_dir_name = Path::new(&fv_name);
            if !Path::exists(sub_dir_name) { let _ = DirBuilder::new().create(sub_dir_name); }

            // num formulas
            let setting_name = format!("op{num_ops}fv{num_fv}i{num}");
            let name_formula = format!("{fv_name}/{setting_name}");
            let formula_dir = Path::new(&name_formula);
            let out_file_name = format!("{name_formula}/{setting_name}");
            if !Path::exists(formula_dir) { let _ = DirBuilder::new().recursive(true).create(formula_dir); }

            let formula = pe.setup.experiment_data.formulas
                .get(num_ops).unwrap()
                .get(num_fv).unwrap()
                .get(num).unwrap().clone();

            let blue_prints = extract_base_blue_prints(generate_evaluation_plan(&parse_formula(&*formula)));
            let mut preds = HashSet::new();
            for pred in blue_prints { if let Expr::Fact(_, _) = pred { preds.insert(pred); } }
            let mut sig = "".to_string();
            for blue in preds.iter() {
                if let Expr::Fact(name, args) = blue {
                    let st = if args.is_empty() { format!("{}()", name) } else {
                        let arg_types: Vec<String> = args.iter().map(|_| "int".to_string()).collect();
                        format!("{}({})\n", name, arg_types.join(","))
                    };
                    sig.push_str(&*st);
                }
            }

            // write sig and formula
            let _ = fs::write(format!("{out_file_name}.sig"), sig);
            let _ = fs::write(format!("{out_file_name}.mfotl"), formula);

            // generate ground truth
            for data_set in pe.setup.experiment_data.data_setup.length_of_data_set.clone() {
                let csv_output_file = PathBuf::from(format!("{out_file_name}_{data_set}.csv"));
                if !stored_dir.identical_file(&mut stripped_checksums, csv_output_file.clone(), PATH_TO_EXPERIMENTS) {
                    let (binding, binding1) = (&*format!("{out_file_name}.sig"), &*format!("{data_set}"));
                    let stream_generator_args = vec![
                        "-cp", PATH_TO_TRACE_GENERATOR, "org.example.CsvStreamGenerator",
                        "-sig", binding, "-x", "1.0",
                        "-e", "1000", binding1
                    ];
                    if let Ok(out) = Command::new("java").args(&stream_generator_args).output() {
                        write_data_file(out, format!("{out_file_name}_{data_set}"), ".csv".to_string(), false);
                    } else { panic!("Data file {:?} was not created", out_file_name) }
                }

                // for new tool add translation from csv to format

                let verimon_output_file = PathBuf::from(format!("{out_file_name}_verimon_{data_set}"));
                if !stored_dir.identical_file(&mut stripped_checksums, verimon_output_file.clone(), PATH_TO_EXPERIMENTS) {
                    // replayer
                    let binding = &*format!("{out_file_name}_{data_set}.csv");
                    let replayer_args = vec![
                        "-cp", PATH_TO_REPLAYER, "org.example.Replayer",
                        "-f", "verimon", "-a", "0", binding
                    ];
                    if let Ok(out) = Command::new("java").args(&replayer_args).output() {
                        write_data_file(out, format!("{out_file_name}_verimon_{data_set}"), "".to_string(), true);
                    } else { panic!("CSV {out_file_name} could not be replayed into VeriMon format") }
                }

                let verimon_result_file = PathBuf::from(format!("{out_file_name}_result_verimon_{data_set}"));
                if !stored_dir.identical_file(&mut stripped_checksums, verimon_result_file, PATH_TO_EXPERIMENTS) {
                    // unclean work around to disable the valid time-interval
                    create_base_data_set(out_file_name.clone(), data_set, 0usize, pe.setup.experiment_data.time_out_seconds*2);
                }
            }

            // build csv
            for (mode, data_set) in missing_input_modes(out_file_name.clone(), pe.setup.experiment_data.data_setup.length_of_data_set.clone(), pe.setup.experiment_data.data_setup.input_modes.clone()) {
                let file_name = PathBuf::from(format!("{out_file_name}_{data_set}{}.csv", output_mode_to_file_suffix(mode)));
                if !stored_dir.identical_file(&mut stripped_checksums, file_name, PATH_TO_EXPERIMENTS) {
                    create_input_modes_file(out_file_name.clone(), vec![data_set], vec![mode], pe.setup.experiment_data.data_setup.delay_std_dev.clone(), pe.setup.experiment_data.data_setup.maximum_distance.clone());
                }
            }
        }

        RerunableExperiment {
            experiment_data: RerunableExperimentData {
                name,
                data_setup: pe.setup.experiment_data.data_setup,
                formula_generator_setup: pe.setup.experiment_data.formula_generator_setup,
                retry_limit: pe.setup.experiment_data.retry_limit,
                minimal_threshold_seconds: pe.setup.experiment_data.minimal_threshold_seconds,
                time_out_seconds: pe.setup.experiment_data.time_out_seconds,
                verify_results: pe.setup.experiment_data.verify_results,
                formulas: pe.setup.experiment_data.formulas,
            },
            experiment_result: ExperimentResults {
                run_time_stamp: 0,
                errors: HashMap::new(),
                time_outs: HashMap::new(),
                raw_results: vec![],
            },
        }
    }

    fn run_experiment(&mut self) {
        let timeout = Duration::from_secs(self.experiment_data.time_out_seconds as u64);
        let check_rate = 10u64;

        let mut setting = Vec::new();
        for num_ops in self.experiment_data.data_setup.operator_number_settings.clone() {
            for num_fv in self.experiment_data.data_setup.free_variables_number_settings.clone() {
                for run in self.experiment_data.data_setup.number_of_formulas_per_setting.clone() {
                    for data_set in self.experiment_data.data_setup.length_of_data_set.clone() {
                        for tool in self.experiment_data.data_setup.set_of_tools.clone() {
                            setting.push((num_ops, num_fv, run, data_set, tool));
                        }
                    }
                }
            }
        }

        for (num_ops, num_fv, run, data_set, tool) in setting {
            let path_to_folder = format!("{PATH_TO_EXPERIMENTS}/Operators_{num_ops}/Free_variables_{num_fv}/op{num_ops}fv{num_fv}i{run}/op{num_ops}fv{num_fv}i{run}");
            match tool {
                Tools::TimelyMon => run_timely(path_to_folder, self, num_ops, num_fv, run, data_set, timeout, check_rate),
                Tools::VeriMon | Tools::MonPoly => run_mon(path_to_folder, self, tool, num_ops, num_fv, run, data_set, timeout, check_rate)
                // todo add dejavu
            }
        }

        if !self.experiment_result.errors.is_empty() {
            // todo enable run errors isolated and use shrinking
            // consider shrinking formula based on rules for each operator or length of trace or manipulate interval
            println!("Errors:");
            for (tool, error) in self.experiment_result.errors.iter() {
                println!("  Tool {:?}", tool);
                for err in error { println!("    - Num. Operators: {:?} FV: {:?} Data Set: {:?} Formula: {:?} Num. Worker: {:?} Input mode: {:?}", err.0, err.1, err.2, err.3, err.4, err.5); }
            }
            println!("");
        }

        if !self.experiment_result.time_outs.is_empty() {
            println!("Time Outs:");
            for (tool, time_out) in self.experiment_result.time_outs.iter() {
                println!("  Tool {:?}", tool);
                for to in time_out { println!("    - Num. Operators: {:?} FV: {:?} Data Set: {:?} Formula: {:?} Num. Worker: {:?} Input mode: {:?}", to.0, to.1, to.2, to.3, to.4, to.5); }
            }
            println!("");
        }

        let unix_time = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs() as usize;
        self.experiment_result.run_time_stamp = unix_time;
    }

    fn analyze_experiments(&mut self) {
        let mut prev_res = self.load_previous_results(self.experiment_data.name.clone());
        let meta_data = PersistedExperimentMetaData { git_summaries: get_git_summaries(self.experiment_data.data_setup.set_of_tools.clone()), };
        prev_res.push((meta_data, self.experiment_result.clone()));

        create_data_base(self.experiment_data.name.clone(),&mut prev_res);
        // get git summaries and unix time

    }

    fn store_experiment_setup(&mut self, name: String) {
        // if exists add existing one
        let meta_data = PersistedExperimentMetaData {
            git_summaries: get_git_summaries(self.experiment_data.data_setup.set_of_tools.clone()),
        };
        let mut checksum_dir = DirectoryChecksum::new(format!("{}", PATH_TO_EXPERIMENTS));
        checksum_dir.create();
        let checksum = checksum_dir.save_to_string();

        let path_str = &format!("{}/{name}", PATH_TO_LOCAL_STORAGE);
        let path = Path::new(path_str);
        if Path::exists(path) {
            // only add current result
            let mut pe = load_from_file(path_str);
            pe.checksum_string = checksum;
            pe.previous_results.push((meta_data, self.experiment_result.clone()));
            save_to_file(&mut pe, path_str);
        } else {
            // store data and result
            let mut pe = PersistedExperiment {
                name: name.clone(), setup: self.clone(), checksum_string: checksum,
                previous_results: vec![(meta_data, self.experiment_result.clone())],
            };
            save_to_file(&mut pe, &*path_str);
        }
    }

    fn load_previous_results(&mut self, name: String) -> Vec<(PersistedExperimentMetaData, ExperimentResults)> {
        let experiment = format!("{PATH_TO_LOCAL_STORAGE}/{name}");
        if Path::exists(Path::new(&experiment)) { load_from_file(&*experiment).previous_results } else { vec![] }
    }
}

fn main() {
    // todo cli
    fn ranges_to_flat_vec(vss: Vec<Range<usize>>) -> Vec<usize> {
        let mut res = Vec::new();
        for vs in vss { for v in vs { res.push(v); } }
        res
    }

    // todo consider code coverage of the benchmark for VeriMon,
    // todo use temporal data gulf

    let dt = ExperimentSetup {
        operator_number_settings: vec![5,10],//,15,20,25,35,40],//,20,25],//15, 25, 35],//, 40, 60],
        free_variables_number_settings: vec![2],//, 10],
        number_of_formulas_per_setting: ranges_to_flat_vec(vec![0..2]),
        // todo consider functions to generate trace length that show behaviour
        length_of_data_set: vec![50],
        number_of_runs_per_setting: 1,
        number_of_workers: vec![1,6],
        set_of_tools: vec![Tools::TimelyMon, Tools::MonPoly, Tools::VeriMon],
        input_modes: vec![InputMode::InOrder, InputMode::Reverse],//, InputMode::OooTuple, InputMode::Delay, InputMode::OooEpoch],
        delay_std_dev: 25.0,
        maximum_distance: 5,
    };

    // todo generalise for subsets and other language
    let fgs = FormulaGeneratorSetup {
        sig_file: None, out_file: None, seed: None,
        num_preds: 10, max_arity: 5, non_zero: false, aggregation: false,
        prob_and: None, prob_or: None, prob_eand: None,
        prob_nand: None, prob_rand: None, prob_prev: None, prob_once: Some(0.4), prob_next: None,
        prob_eventually: Some(0.4), prob_since: None, prob_until: None,
        prob_exists: None, prob_let: None, prob_aggreg: None,
    };

    //let mut x = RerunableExperiment::init_from_existing(format!("Test"));
    let mut x = RerunableExperiment::init("Test".to_string(), dt, fgs, 100, 1, 3, true);

    x.run_experiment();
    x.analyze_experiments();
    x.store_experiment_setup(format!("Test"));
}