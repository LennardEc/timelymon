use std::fs;
use std::path::PathBuf;
use dialoguer::{Input};
use ooomonitor::tools::shared_types::InputMode;
use ooomonitor::tools::shared_types::InputMode::InOrder;
use crate::data_types::data_types::{DeltaSetting, History, TimelySetting};
use crate::file_handling::file_handlers::{clean_dirs_in_dir, clean_results, copy_data, delta_setting_from_file, get_files_in_dir, init_new_setting, reset_data, timely_setting_from_file};
use crate::file_handling::wrapper::{select_bool_option, select_option};
use crate::paths::PATH_TO_DELTA_DEBUG;
use crate::strategies::interactive::interactive::interactive;

mod strategies;
mod functions;
mod data_types;
mod file_handling;
mod reductions;
mod paths;
mod evaluation;
mod reconstruction;
mod DataRepresentation;
mod Components;
mod ProcessHandling;
mod Driver;

fn main() {
    fn _new_or_existing_setting() -> (String, DeltaSetting, TimelySetting, bool) {
        fn __existing_folders() -> Option<Vec<String>> {
            let mut dir_names = Vec::new();
            for entry in fs::read_dir(PATH_TO_DELTA_DEBUG).unwrap() {
                let path = entry.unwrap().path();
                if path.is_dir() {
                    let dir_name = path.file_name().unwrap();
                    let dir_name_str = dir_name.to_str().unwrap();
                    dir_names.push(dir_name_str.to_owned());
                }
            }
            if dir_names.is_empty() { None } else { Some(dir_names) }
        }

        fn __create_new_setting() -> (String, DeltaSetting, TimelySetting, bool) {
            fn ___create_delta_setting(ve: Vec<PathBuf>, name: String) -> DeltaSetting {
                let path = ve[0].parent().unwrap().to_str().unwrap().to_string();
                let options: Vec<String> = ve.into_iter().map(|path| {
                    path.components().last().unwrap().as_os_str().to_str().unwrap().to_string()
                }).collect();

                let data_set_index = select_option("Select CSV data file", &options);
                let formula_index = select_option("Select Formula file", &options);
                let signature_index = select_option("Select Signature file", &options);
                let eval_runs: usize = Input::new().with_prompt("Number of evaluation repetitions").interact_text().unwrap_or(1usize);

                copy_data(
                    path,
                    options[formula_index].clone(),
                    options[signature_index].clone(),
                    options[data_set_index].clone(),
                    name,
                    eval_runs
                )
            }

            fn ___create_timely_setting() -> TimelySetting {
                let worker: usize = Input::new().with_prompt("   Number of Worker").interact_text().unwrap();
                let input_modes = vec![InOrder, InputMode::Reverse, InputMode::OooTuple, InputMode::OooEpoch, InputMode::Delay];
                let input: usize = select_option("   Select Input Mode", &input_modes);
                TimelySetting { worker, input: input_modes[input] }
            }

            loop {
                let name: String = Input::new().with_prompt("Enter Setting name").interact().unwrap();
                let settings = clean_dirs_in_dir(PATH_TO_DELTA_DEBUG.to_string());
                if !settings.contains(&name) {
                    let path: String = Input::new().with_prompt("Provide a Path to a Folder").interact_text().unwrap();
                    if let Some(files) = get_files_in_dir(path.clone()) {
                        let delta_setting = ___create_delta_setting(files, name.clone());
                        let timely_setting = ___create_timely_setting();
                        init_new_setting(name.clone(), delta_setting.clone(), timely_setting.clone());
                        return (name, delta_setting, timely_setting, false)
                    } else { println!("Not a directory {:?}", path) }
                } else { println!("Name already taken:\n Taken names {:?}", settings) }
            }
        }

        fn __load_existing_setting(name: String) -> (String, DeltaSetting, TimelySetting, bool) {
            let delta = delta_setting_from_file(name.clone());
            let timely = timely_setting_from_file(name.clone());
            (name, delta, timely, true)
        }

        if let Some(dir_names) = __existing_folders() {
            if select_bool_option("Select existing or create new Setting", &["Existing", "New"]) {
                let setting = select_option("Select setting", &dir_names);
                __load_existing_setting(dir_names[setting].clone())
            } else { __create_new_setting() }
        } else { __create_new_setting() }
    }

    let (name, mut setting, mut timely_setting, reset) = _new_or_existing_setting();
    let mut hist = History::init(name.clone());

    if reset { if select_bool_option("\nReset data", &vec!["Yes", "No"]) { reset_data(setting.clone(), name.clone()) } }

    clean_results(name.clone());
    if select_bool_option("\nInteractive or Automated",&vec!["Interactive", "Automated"]) {
        interactive(name, &mut setting, &mut timely_setting, &mut hist)
    } else {
        //automated(name, setting, timely_setting, &mut hist)
    }
}

// todo enable to reduce a subformula by the evaluated result as an input csv

// todo automation combines this strategies