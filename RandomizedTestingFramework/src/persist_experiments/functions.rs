use std::fs::File;
use std::io::{Read, Write};
use bincode;
use monitor::tools::paths::PATH_TO_LOCAL_STORAGE;
use crate::persist_experiments::data_types::PersistedExperiment;

pub fn save_to_file(obj: &mut PersistedExperiment, path: &str) {
    if let Ok(mut file) = File::create(path) {
        if let Ok(encoded) = bincode::serialize(obj) { let _ = file.write_all(&encoded); }
    }
}

pub fn load_from_file(path: &str) -> PersistedExperiment {
    if let Ok(mut file) = File::open(path.clone()) {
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