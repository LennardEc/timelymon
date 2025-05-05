use serde::{Deserialize, Serialize};
use crate::analysis::data_types::ExperimentResults;
use crate::RerunableExperiment;

#[derive(Serialize, Deserialize)]
pub struct PersistedExperiment {
    pub name: String,
    pub setup: RerunableExperiment,
    pub checksum_string: String,
    pub previous_results: Vec<(Vec<String>, ExperimentResults)>
}