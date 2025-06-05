use std::fs;
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::PathBuf;
use ooomonitor::tools::shared_types::InputMode;
use crate::data_types::data_types::{DeltaSetting, TimelySetting};
use crate::paths::PATH_TO_DELTA_DEBUG;

pub fn get_files_in_dir(path: String) -> Option<Vec<PathBuf>> {
    if !PathBuf::from(path.clone()).is_dir() { return None }

    let mut files = Vec::new();
    let entries = fs::read_dir(path).unwrap();

    for entry in entries {
        let entry = entry.unwrap();
        let path = entry.path();

        if path.is_file() { files.push(path); }
    }

    Some(files)
}


pub fn copy_data(path_to_folder: String, formula: String, signature: String, data: String, eval_runs: usize) -> DeltaSetting {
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
        evaluation_reps: eval_runs,
    }
}


pub fn reset_data(setting: DeltaSetting) {
    let _ = fs::copy(&setting.formula_origin, &setting.formula_current);
    let _ = fs::copy(&setting.data_file_origin, &setting.data_file_current);
    let _ = fs::copy(&setting.signature_origin, &setting.signature_current);
}


pub fn clean_results() {
    let _ = fs::remove_file(format!("{}/timely.result", PATH_TO_DELTA_DEBUG));
    let _ = fs::remove_file(format!("{}/verimon.result", PATH_TO_DELTA_DEBUG));
}


pub fn delta_setting_from_file() -> DeltaSetting {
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
        evaluation_reps: l[6].parse::<usize>().unwrap(),
    }
}

pub fn delta_setting_to_file(setting: DeltaSetting) {
    let file_path = format!("{}/internal/prev_delta_setting", PATH_TO_DELTA_DEBUG);
    let res = vec![
        setting.formula_origin.clone(), setting.formula_current.clone(), setting.signature_origin.clone(),
        setting.signature_current.clone(), setting.data_file_origin.clone(), setting.data_file_current.clone()
    ].join("\n");

    let _ = fs::write(file_path, res);
}


pub fn timely_setting_to_file(ts: TimelySetting) {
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

pub fn timely_setting_from_file() -> TimelySetting {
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