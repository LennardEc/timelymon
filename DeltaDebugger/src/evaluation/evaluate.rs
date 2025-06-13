use std::fs;
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::process::{Command, Stdio};
use ooomonitor::tools::paths::{PATH_TO_REPLAYER, PATH_TO_TIMELYMON, PATH_TO_VERIMON};
use ooomonitor::tools::shared_functions::{verify_timely_result_collect, write_data_file};
use ooomonitor::tools::shared_types::InputMode;
use crate::data_types::data_types::{DeltaSetting, TimelySetting};
use crate::paths::PATH_TO_DELTA_DEBUG;
use itertools::Itertools;

pub fn evaluate(name:String, setting: &mut DeltaSetting, timely: TimelySetting) -> (String, bool) {
    fn _normalize_data_file(file_name: String, name: String) -> String {
        let new_file = format!("{}/{name}/normal.csv", PATH_TO_DELTA_DEBUG);

        // load old file
        if let Ok(file) = File::open(&file_name) {
            let raw_lines = BufReader::new(file).lines();
            let lines = raw_lines
                .into_iter()
                .filter_map(|r_line| if r_line.is_ok() { Some(r_line.unwrap()) } else { None }).collect::<Vec<String>>();

            let mut parsed_lines: Vec<(usize, String)> = lines
                .into_iter()
                .filter_map(|line| {
                    if let Some(tp_start) = line.find("tp=") {
                        let tp_part = &line[tp_start + 3..]; // Skip "tp="
                        // Find where the number ends
                        let num_end = tp_part.find(|c: char| !c.is_ascii_digit()).unwrap_or(tp_part.len());
                        if let Ok(num) = tp_part[..num_end].parse::<usize>() {
                            return Some((num, line));
                        }
                    }
                    None
                }).collect();

            parsed_lines.sort_by_key(|&(num, _)| num);
            let content_vec = parsed_lines.iter().map(|(_,line)| line).collect::<Vec<&String>>();
            let content = content_vec.into_iter().join("\n");
            let _ = fs::write(new_file.clone(), content);
        } else {
            panic!("Failed to open {:?}", file_name)
        }

        new_file
    }

    // replay the current data file into monpoly format
    let data_file = if timely.input != InputMode::InOrder {
        _normalize_data_file(setting.data_file_current.clone(), name.clone())
    } else { setting.data_file_current.clone() };

    let replayer_args = vec![
        "-cp", PATH_TO_REPLAYER, "org.example.Replayer",
        "-f", "verimon", "-a", "0", &*data_file
    ];
    let data_file = format!("{}/{name}/data.verimon", PATH_TO_DELTA_DEBUG);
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
        write_data_file(out, format!("{}/{name}/verimon.result", PATH_TO_DELTA_DEBUG), "".to_string(), false);
    } else { panic!("failed to spawn VeriMon Thread") }

    let val = format!("{}", timely.worker);
    let res_path = format!("{}/{name}/timely.result", PATH_TO_DELTA_DEBUG);
    let timely_args = vec![
        &*setting.formula_current, &*setting.data_file_current, "-m", "0",
        "-o", &*res_path, "-w", &*val
    ];

    if let Ok(out) = Command::new(PATH_TO_TIMELYMON).args(&timely_args).stdout(Stdio::piped()).stderr(Stdio::piped()).output() {
        println!("Timely stderr: {:?}", String::from_utf8_lossy(&out.stderr));
    } else { panic!("failed to spawn Timely Thread") }

    verify_timely_result_collect(format!("{}/{name}/verimon.result", PATH_TO_DELTA_DEBUG), res_path)
}