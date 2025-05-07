use std::collections::HashMap;
use serde::{Deserialize, Serialize};
use crate::analysis::data_types::ExperimentResults;
use crate::data_types::Tools;
use crate::RerunableExperiment;

#[derive(Serialize, Deserialize)]
pub struct PersistedExperiment {
    pub name: String,
    pub setup: RerunableExperiment,
    pub checksum_string: String,
    pub previous_results: Vec<(PersistedExperimentMetaData, ExperimentResults)>
}

#[derive(Serialize, Deserialize, Debug)]
pub struct PersistedExperimentMetaData {
    pub(crate) git_summaries: HashMap<Tools, String>
}