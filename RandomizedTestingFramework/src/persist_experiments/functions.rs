use std::collections::HashMap;
use std::env;
use std::fs::File;
use std::io::{Read, Write};
use std::path::Path;
use std::process::Command;
use bincode;
use ooomonitor::tools::paths::{PATH_TO_TIMELYMON, PATH_TO_VERIMON};
use crate::data_types::Tools;
use crate::persist_experiments::data_types::PersistedExperiment;

pub fn save_to_file(obj: &mut PersistedExperiment, path: &str) {
    if let Ok(mut file) = File::create(path) {
        if let Ok(encoded) = bincode::serialize(obj) { let _ = file.write_all(&encoded); }
    }
}

pub fn load_from_file(path: &str) -> PersistedExperiment {
    if let Ok(mut file) = File::open(path) {
        let mut bytes = Vec::new();
        let _ = file.read_to_end(&mut bytes);
        if let Ok(obj) = bincode::deserialize(&bytes) {
            return obj
        }
    } else {
        println!("Failed to open file {:?}", path);
    }

    panic!("PersistedExperiment {path} couldn't be constructed");
}

pub fn get_git_summaries(tools: Vec<Tools>) -> HashMap<Tools, String> {
    let mut map = HashMap::with_capacity(tools.len());
    for tool in tools {
        let cmd = match tool {
            Tools::TimelyMon => PATH_TO_TIMELYMON,
            Tools::VeriMon | Tools::MonPoly => PATH_TO_VERIMON
        };

        let path = Path::new(cmd);
        let parent_dir = path.parent().unwrap();
        let _ = env::set_current_dir(parent_dir);

        let args = vec!["log", "-1", "--pretty=%C(auto)%h%d %C(cyan)%an%Creset %C(green)%ad%Creset", "--date=format:%Y-%m-%d %H"];
        if let Ok(out) = Command::new("git").args(&args).output() {
            let s = String::from_utf8_lossy(&out.stdout).to_string().replace("\n", "");
            map.insert(tool, s);
        }
    }
    map
}