use std::fs;
use ooomonitor::tools::paths::PATH_TO_LOCAL_STORAGE;

use crate::analysis::data_types::{ExperimentResults};
use crate::persist_experiments::data_types::PersistedExperimentMetaData;

pub fn create_data_base(run_name: String, prev_results: &mut Vec<(PersistedExperimentMetaData, ExperimentResults)>) {
    let file_format = format!("{PATH_TO_LOCAL_STORAGE}/{run_name}.results.csv");
    let _ = fs::remove_file(file_format.clone());

    let mut res = Vec::new();
    for (meta_data, results) in prev_results.iter_mut() {
        let x = results.to_csv(meta_data.clone()).join("\n");
        res.push(x);
    }

    let _ = fs::write(file_format.clone(), res.join("\n"));
}