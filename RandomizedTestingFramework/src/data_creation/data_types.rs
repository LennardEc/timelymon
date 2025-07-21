use std::collections::HashMap;
use serde::{Deserialize, Serialize};

#[derive(Clone, Serialize, Deserialize)]
pub struct FormulaGeneratorSetup {
    pub(crate) sig_file: Option<String>,
    pub(crate) out_file: Option<String>,
    pub(crate) seed: Option<usize>,

    pub(crate) num_preds: usize,
    pub(crate) max_arity: usize,
    pub(crate) non_zero: bool,

    //number_operators: usize,
    pub(crate) aggregation: bool,
    //fv_variables: usize,

    pub(crate) prob_and:  Option<f64>,
    pub(crate) prob_or:   Option<f64>,
    pub(crate) prob_eand: Option<f64>,
    pub(crate) prob_nand: Option<f64>,
    pub(crate) prob_rand:  Option<f64>,

    pub(crate) prob_prev: Option<f64>,
    pub(crate) prob_once: Option<f64>,
    pub(crate) prob_next: Option<f64>,
    pub(crate) prob_eventually: Option<f64>,
    pub(crate) prob_since: Option<f64>,
    pub(crate) prob_until: Option<f64>,

    pub(crate) prob_exists: Option<f64>,
    pub(crate) prob_let:    Option<f64>,
    pub(crate) prob_aggreg: Option<f64>,
}

#[allow(unused)]
impl FormulaGeneratorSetup {
    fn init(sig_file: Option<String>, out_file: Option<String>, seed: Option<usize>, num_preds: usize, max_arity: usize, non_zero: bool, aggregation: bool, weights: HashMap<String, Option<f64>>) -> Self {
        FormulaGeneratorSetup {
            sig_file, out_file, seed,
            num_preds, max_arity, non_zero, aggregation,
            prob_and: *weights.get("and").unwrap_or(&None),
            prob_or: *weights.get("or").unwrap_or(&None),
            prob_eand: *weights.get("eand").unwrap_or(&None),
            prob_nand: *weights.get("nand").unwrap_or(&None),
            prob_rand: *weights.get("rand").unwrap_or(&None),
            prob_prev: *weights.get("prev").unwrap_or(&None),
            prob_once: *weights.get("once").unwrap_or(&None),
            prob_next: *weights.get("next").unwrap_or(&None),
            prob_eventually: *weights.get("eventually").unwrap_or(&None),
            prob_since: *weights.get("since").unwrap_or(&None),
            prob_until: *weights.get("until").unwrap_or(&None),
            prob_exists: *weights.get("exists").unwrap_or(&None),
            prob_let: *weights.get("let").unwrap_or(&None),
            prob_aggreg: *weights.get("aggreg").unwrap_or(&None),
        }
    }

    pub(crate) fn set_output_file(&mut self, input: String) -> Self {
        self.out_file = Some(input);
        self.clone()
    }
}