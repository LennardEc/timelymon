use serde::{Deserialize, Serialize};
use crate::analysis::data_types::ExperimentResults;
use crate::RerunableExperiment;

#[derive(Serialize, Deserialize)]
pub struct PersistedExperiment {
    name: String,
    setup: RerunableExperiment,
    previous_results: Vec<(Vec<String>, ExperimentResults)>
}