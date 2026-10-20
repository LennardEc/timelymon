use std::ops::Range;
use crate::core::run::Run;
use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::data_structures::overlap_free_sequences::future_eventually::overlap_free_sequence::BetaSatisfaction0Inf;
use crate::operators::data_structures::runs::range_insert::{Alike, AlikeKind, RangeInsert};
use crate::operators::data_structures::shared_functionalities::max_tp;

pub fn insert_variant_0_inf(betas: &mut BetaSatisfaction0Inf, tp: usize) -> Vec<Range<usize>> {
    let highest = tp;

    betas.min_tp = Some(0);
    betas.max_tp = max_tp(betas.max_tp, highest);

    if !betas.init {
        betas.lowest = 0;
        betas.highest = highest;
        betas.init = true;
        return vec![betas.lowest..highest + 1];
    }

    if highest <= betas.highest {
        return vec![];
    }

    let mut result = Vec::new();
    result.push(betas.highest + 1..highest + 1);
    betas.highest = highest;
    result
}

/// EVENTUALLY [0,*) covers the positions from 0 up to its highest beta: the
/// betas of a range below its last one cover nothing the last one does not,
/// and change only what it sets again, so they are skipped and the range goes
/// in by its last beta.
impl RangeInsert for BetaSatisfaction0Inf {
    fn insert_one(&mut self, tp: usize, _obs: &mut ObservationSequence) -> Vec<Range<usize>> {
        insert_variant_0_inf(self, tp)
    }

    fn run_from(&mut self, from: usize, to: usize, _obs: &mut ObservationSequence) -> Option<Alike> {
        (from < to).then(|| Alike { betas: Run::new(from, to - 1), kind: AlikeKind::Skip })
    }
}
