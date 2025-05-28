use std::collections::HashSet;
use std::env::set_current_dir;
use std::fmt::format;
use std::fs;
use std::fs::File;
use std::io::{BufRead, BufReader, BufWriter};
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::thread::sleep;
use std::time::{Duration, Instant};
use rand::prelude::SliceRandom;
use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha20Rng;
use ooomonitor::{Expr, generate_evaluation_plan, parse_formula};
use ooomonitor::parser::csv_parser::{parse_file_to_line_segments, parse_file_to_strings};
use ooomonitor::tools::paths::{PATH_TO_FORMULA_GENERATOR, PATH_TO_REPLAYER, PATH_TO_TRACE_GENERATOR, PATH_TO_VERIMON};
use ooomonitor::tools::shared_functions::{infuse_watermarks, write_data_file};
use ooomonitor::tools::shared_types::InputMode;
use ooomonitor::types::extract_base_blue_prints;
use crate::data_creation::data_types::FormulaGeneratorSetup;
use crate::data_types::SEED;
use std::io::Write;

pub fn formula_generator_setup_to_args(fgs: FormulaGeneratorSetup, num_ops: usize, fv: usize) -> Vec<String> {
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

pub fn missing_input_modes(name: String, data_set_size: Vec<usize>, modes: Vec<InputMode>) -> Vec<(InputMode, usize)> {
    let mut res = Vec::new();
    for mode in modes.clone() {
        for data_set in data_set_size.clone() {
            let suffix = match mode {
                InputMode::InOrder => format!(".csv"),
                InputMode::OooTuple => format!("_ooo_tuple.csv"),
                InputMode::OooEpoch => format!("_ooo_epoch.csv"),
                InputMode::Delay => format!("_delay.csv"),
                InputMode::Reverse => format!("_reverse.csv"),
            };
            let path_name = format!("{name}_{data_set}{suffix}");
            let file_name = Path::new(&path_name);
            if !Path::exists(file_name) { res.push((mode, data_set)) }
        }
    }
    res
}

pub fn setup_python() {
    println!("-------------- Setup Python -------------");
    let venv_name = "formula_venv";
    let pip_cmd = format!("{}/bin/pip", venv_name);

    let _ = set_current_dir(PATH_TO_FORMULA_GENERATOR);
    if !Path::new(&*format!("{PATH_TO_FORMULA_GENERATOR}/{venv_name}")).exists() {
        println!("Creating virtual environment...");
        //println!("First {:?}", Command::new("pwd").output());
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

pub fn purge_unused_predicates(name: String) {
    // extract all preds from formula
    if let Ok(formula_str) = fs::read_to_string(format!("{name}.mfotl")) {
        let blue_prints = extract_base_blue_prints(generate_evaluation_plan(&parse_formula(&*formula_str)));
        let mut preds = HashSet::new();
        for pred in blue_prints { if let Expr::Fact(arg_name, _) = pred { preds.insert(arg_name); } }

        if let Ok(file) = File::open(format!("{name}.sig")) {
            let reader = BufReader::new(file);
            let mut full_lines = HashSet::new();
            for line in reader.lines() {
                if let Ok(pred) = line { full_lines.insert(pred); }
            }

            if let Ok(file) = File::create(format!("{name}.sig")) {
                let mut writer = BufWriter::new(file);
                for line in full_lines {
                    if let Expr::Fact(pred_name, _) = generate_evaluation_plan(&parse_formula(&*line)) {
                        if preds.contains(&pred_name) {
                            let _ = writeln!(writer, "{}", line); }
                    }
                }
            }
        }
    }
}

#[test]
fn ttttt() {
    let x = format!("/Users/krq770/CLionProjects/timelymon/data/Experiments/Operators_15/Free_variables_2/op15fv2i{}/op15fv2i{}", 2, 2);
    purge_unused_predicates(x);
}

pub fn generate_formula(setup: FormulaGeneratorSetup, num_op: usize, fv: usize, retry_limit: usize) {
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

pub fn try_to_create_ground_truth(formula_generator_setup: FormulaGeneratorSetup, num_ops: usize, num_fv: usize, output_name: String, data_set_size: Vec<usize>, input_modes: Vec<InputMode>, minimal_threshold_seconds: usize, time_out_seconds: usize, retry_limit: usize, std_dev: f64, max_distance: usize) {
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
                write_data_file(out, format!("{output_name}_verimon_{data_set}"), "".to_string(), true);
            } else { panic!("CSV {output_name} could not be replayed into VeriMon format") }

            flag = flag && create_base_data_set(output_name.clone(), data_set, minimal_threshold_seconds, time_out_seconds);
        }

        if flag {
            create_input_modes_file(output_name, data_set_size, input_modes, std_dev, max_distance);
            return;
        }
        println!("                      Try {}/{}", i+1, retry_limit);
    }

    panic!("Retry Limit exceeded {:?}", output_name)
}

pub fn create_base_data_set(output_name: String, t: usize, minimal_threshold_seconds: usize, time_out_secs: usize) -> bool {
    let minimal = Duration::from_secs(minimal_threshold_seconds as u64);
    let timeout = Duration::from_secs(time_out_secs as u64);
    // create verification set
    let (binding, binding1, binding2) = (&*format!("{output_name}.sig"), &*format!("{output_name}.mfotl"), &*format!("{output_name}_verimon_{t}"));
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
            Ok(None) => { sleep(Duration::from_millis(100)); },
            Err(e) => { panic!("failed at running VeriMon {}", e); }
        }
    }

    if let Ok(Some(_)) = child.try_wait() {
        if let Ok(output) = child.wait_with_output() {
            if start.elapsed() >= minimal && output.status.success() {
                write_data_file(output, format!("{output_name}_result_verimon_{t}"), "".to_string(), false);
                true
            } else {
                // seg fault = 11
                if let Some(11) = output.status.signal() {
                    println!("                        Segment fault: Core dumped");
                } else {
                    println!("                        Time below minimal threshold {:?} < {:?}s", start.elapsed(), minimal.as_secs());
                }
                false
            }
        } else { false }
    } else {
        println!("                        Time out {:?} > {:?}s", start.elapsed(), timeout.as_secs());
        let _ = child.kill();
        let _ = child.wait();
        false
    }
}

pub fn create_input_modes_file(output_name: String, data_set_size: Vec<usize>, input_modes: Vec<InputMode>, std_dev: f64, max_distance: usize) {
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
}
