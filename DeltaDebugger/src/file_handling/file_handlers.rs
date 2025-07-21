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

pub fn get_dir_in_dir(path: String) -> Option<Vec<PathBuf>> {
    if !PathBuf::from(path.clone()).is_dir() { return None }

    let mut dirs = Vec::new();
    let entries = fs::read_dir(path).unwrap();

    for entry in entries {
        let entry = entry.unwrap();
        let path = entry.path();

        if path.is_dir() { dirs.push(path); }
    }
    Some(dirs)
}

pub fn clean_dirs_in_dir(path: String) -> Vec<String> {
    let options = get_dir_in_dir(path).iter()
        .flat_map(|f| f.clone()).collect::<Vec<PathBuf>>();

    let files: Vec<String> = options.into_iter().map(|path| {
        path.components().last().unwrap().as_os_str().to_str().unwrap().to_string()
    }).collect();

    files
}

pub fn clean_files_in_dir(path: String) -> Vec<String> {
    let options = get_files_in_dir(path).iter()
        .flat_map(|f| f.clone()).collect::<Vec<PathBuf>>();

    let files: Vec<String> = options.into_iter().map(|path| {
        path.components().last().unwrap().as_os_str().to_str().unwrap().to_string()
    }).collect();

    files
}


pub fn copy_data(path_to_folder: String, formula: String, signature: String, data: String, setting_name: String, eval_runs: usize) -> DeltaSetting {
    let _ = fs::create_dir(format!("{PATH_TO_DELTA_DEBUG}/{setting_name}"));
    let _ = fs::create_dir(format!("{PATH_TO_DELTA_DEBUG}/{setting_name}/src"));

    let old_formula = format!("{path_to_folder}/{formula}");
    let new_formula = format!("{PATH_TO_DELTA_DEBUG}/{setting_name}/src/src_formula.mfotl");
    let new_formula_working = format!("{PATH_TO_DELTA_DEBUG}/{setting_name}/formula.mfotl");
    let _ = fs::copy(&old_formula, &new_formula);
    let _ = fs::copy(&old_formula, &new_formula_working);

    let old_data = format!("{path_to_folder}/{data}");
    let new_data = format!("{PATH_TO_DELTA_DEBUG}/{setting_name}/src/src_data.csv");
    let new_data_working = format!("{PATH_TO_DELTA_DEBUG}/{setting_name}/data.csv");
    let _ = fs::copy(&old_data, &new_data);
    let _ = fs::copy(&old_data, &new_data_working);

    let old_sig = format!("{path_to_folder}/{signature}");
    let new_sig = format!("{PATH_TO_DELTA_DEBUG}/{setting_name}/src/src_signature.sig");
    let new_sig_working = format!("{PATH_TO_DELTA_DEBUG}/{setting_name}/signature.sig");
    let _ = fs::copy(&old_sig, &new_sig);
    let _ = fs::copy(&old_sig, &new_sig_working);

    DeltaSetting {
        formula_current: new_formula_working.to_string(),
        signature_current: new_sig_working.to_string(),
        data_file_current: new_data_working.to_string(),
        evaluation_reps: eval_runs,
    }
}


pub fn reset_data(setting: DeltaSetting, name: String) {
    let path_prefix = format!("{PATH_TO_DELTA_DEBUG}/{name}/src");

    let path_data = format!("{}/src_data.csv", path_prefix);
    let _ = fs::copy(path_data, setting.data_file_current);

    let path_formula = format!("{}/src_formula.mfotl", path_prefix);
    let _ = fs::copy(path_formula, setting.formula_current);

    let path_sig = format!("{}/src_signature.sig", path_prefix);
    let _ = fs::copy(path_sig, setting.signature_current);
}


pub fn clean_results(name: String) {
    let _ = fs::remove_file(format!("{}/{name}/data.verimon", PATH_TO_DELTA_DEBUG));
    let _ = fs::remove_file(format!("{}/{name}/timely.result", PATH_TO_DELTA_DEBUG));
    let _ = fs::remove_file(format!("{}/{name}/verimon.result", PATH_TO_DELTA_DEBUG));
}


pub fn delta_setting_from_file(name: String) -> DeltaSetting {
    let file_path = format!("{}/{name}/setting/delta_setting", PATH_TO_DELTA_DEBUG);
    let file = File::open(file_path).unwrap();
    let l = BufReader::new(file).lines()
        .into_iter().map(|x| {
        x.unwrap()
    }).collect::<Vec<String>>();

    DeltaSetting {
        formula_current: l[0].to_string(),
        signature_current: l[1].to_string(),
        data_file_current: l[2].to_string(),
        evaluation_reps: l[3].parse::<usize>().unwrap(),
    }
}

pub fn delta_setting_to_file(name: String, setting: DeltaSetting) {
    let file_path = format!("{}/{name}/setting/delta_setting", PATH_TO_DELTA_DEBUG);
    let res = vec![setting.formula_current.clone(),
        setting.signature_current.clone(), setting.data_file_current.clone(),
        setting.evaluation_reps.to_string()
    ].join("\n");
    let _ = fs::write(file_path, res);
}


pub fn timely_setting_to_file(name: String, ts: TimelySetting) {
    fn _input_mode_to_string(input: InputMode) -> String {
        match input {
            InputMode::InOrder => "inorder".to_string(),
            InputMode::OooTuple => "ooo_tuple".to_string(),
            InputMode::OooEpoch => "ooo_epoch".to_string(),
            InputMode::Delay => "delay".to_string(),
            InputMode::Reverse => "reverse".to_string(),
        }
    }

    let file = format!("{}/{name}/setting/timely_setting", PATH_TO_DELTA_DEBUG);
    let res = vec![format!("{}", ts.worker), _input_mode_to_string(ts.input)].join("\n");
    let _ = fs::write(file, res);
}

pub fn timely_setting_from_file(name: String) -> TimelySetting {
    fn _string_to_input_mode(s: String) -> InputMode {
        match s.as_str() {
            "reverse" => InputMode::Reverse,
            "ooo_epoch" => InputMode::OooEpoch,
            "ooo_tuple" => InputMode::OooTuple,
            "delay" => InputMode::Delay,
            _ => InputMode::InOrder
        }
    }

    let file_path = format!("{}/{name}/setting/timely_setting", PATH_TO_DELTA_DEBUG);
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

pub fn init_new_setting(name: String, delta: DeltaSetting, timely: TimelySetting) {
    let _ = fs::create_dir(format!("{}/{name}/setting", PATH_TO_DELTA_DEBUG));
    let _ = fs::create_dir(format!("{}/{name}/history", PATH_TO_DELTA_DEBUG));
    let _ = fs::create_dir(format!("{}/{name}/history/undo", PATH_TO_DELTA_DEBUG));
    let _ = fs::create_dir(format!("{}/{name}/history/redo", PATH_TO_DELTA_DEBUG));
    let _ = delta_setting_to_file(name.clone(), delta);
    let _ = timely_setting_to_file(name, timely);
}