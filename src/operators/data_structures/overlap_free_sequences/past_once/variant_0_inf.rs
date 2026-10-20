use crate::core::run::Run;
use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::data_structures::overlap_free_sequences::past_once::overlap_free_sequence::BetaSatisfaction0Inf;
use crate::operators::data_structures::runs::range_insert::{Alike, AlikeKind, RangeInsert};
use crate::operators::data_structures::shared_functionalities::{max_tp, new_max_tp};
use std::ops::Range;

pub fn insert_variant_0_inf(betas: &mut BetaSatisfaction0Inf, tp: usize) -> Vec<Range<usize>> {
    let tmp_sats = if let Some(high) = betas.max_tp {
        tp..high
    } else {
        tp..tp
    };
    betas.max_tp = max_tp(betas.max_tp, tmp_sats.end);

    let lowest = tmp_sats.start;
    let highest = tmp_sats.end;

    if !betas.initialized {
        betas.initialized = true;
        betas.highest = highest;
        betas.lowest = lowest;
        return vec![lowest..highest + 1];
    }

    let mut result = Vec::new();
    if betas.lowest > lowest {
        result.push(lowest..betas.lowest);
        betas.lowest = lowest;
    }
    if betas.highest < highest {
        result.push(betas.highest + 1..highest + 1);
        betas.highest = highest;
    }

    result
}

/// ONCE [0,*) keeps its lowest beta, and its positions run from there up to
/// the highest time point the key was raised to. Once a beta is in and the
/// positions reach that time point, a beta at or above the lowest one changes
/// nothing: the rest of a range from such a beta on is skipped. A record whose
/// time points ascend is taken by its first beta, and a beta below the lowest
/// one goes in on its own.
impl RangeInsert for BetaSatisfaction0Inf {
    fn insert_one(&mut self, tp: usize, _obs: &mut ObservationSequence) -> Vec<Range<usize>> {
        insert_variant_0_inf(self, tp)
    }

    fn run_from(&mut self, from: usize, to: usize, _obs: &mut ObservationSequence) -> Option<Alike> {
        let reached = self.max_tp.is_some_and(|max| max <= self.highest);
        (self.initialized && reached && from >= self.lowest).then_some(Alike { betas: Run::new(from, to), kind: AlikeKind::Skip })
    }

    fn insert_alike(&mut self, a: Alike, _obs: &mut ObservationSequence) -> Vec<Range<usize>> {
        debug_assert_eq!(a.kind, AlikeKind::Skip, "ONCE [0,*) only skips betas");
        Vec::new()
    }
}

pub fn update_variant_0_inf(
    betas: &mut BetaSatisfaction0Inf,
    range: Range<usize>,
) -> Vec<Range<usize>> {
    let (flag, max_tp) = new_max_tp(betas.max_tp, range.end);
    let mut res = Vec::with_capacity(1);
    if flag {
        betas.max_tp = max_tp;
        let max = betas.max_tp.unwrap();
        if max > betas.highest {
            res.push(betas.highest + 1..(max + 1));
        }
        betas.highest = max;
    }
    res
}
