use std::collections::HashMap;
use crate::operators::data_structures::overlap_free_partial_sequences::types::{PastSat0, PastSatA};
use crate::operators::data_structures::overlap_free_sequences::types::PastSatBounds;
use crate::parser::formula_syntax_tree::Constant;

pub fn inner_past_min_tp(subs: &mut HashMap<Vec<Constant>, PastSats0>) -> Option<usize> {
    subs.iter()
        .filter(|(_, past)| past.min_tp.is_some())
        .map(|(_, past)| past.min_tp.unwrap()).min()
}

pub fn inner_past_a_min_tp(subs: &mut HashMap<Vec<Constant>, PastSatsA>) -> Option<usize> {
    subs.iter()
        .filter(|(_, past)| past.min_tp.is_some())
        .map(|(_, past)| past.min_tp.unwrap()).min()
}


#[derive(Eq, PartialEq, Clone, Debug, Hash, Ord, PartialOrd)]
pub struct PastSats0 {
    pub(crate) satisfactions: Vec<PastSat0>,
    pub(crate) min_tp: Option<usize>,
    pub(crate) max_tp: Option<usize>,
}

#[derive(Eq, PartialEq, Clone, Debug, Hash, Ord, PartialOrd)]
pub struct PastSatsA {
    pub(crate) satisfactions: Vec<PastSatA>,
    pub(crate) parked: Vec<PastSatA>,
    pub(crate) min_tp: Option<usize>,
    pub(crate) max_tp: Option<usize>,
}

impl PastSatBounds for PastSat0 {
    fn lowest(&self) -> usize { self.lowest_out }

    fn highest(&self) -> usize { self.highest_out }
}

impl PastSatBounds for PastSatA {
    fn lowest(&self) -> usize { self.lowest_out }

    fn highest(&self) -> usize { self.highest_out }
}
