use crate::operators::data_structures::overlap_free_sequences::types::{FutureSat0, FutureSatA};
use crate::operators::data_structures::runs::record::RunRecord;
use crate::operators::data_structures::shared_functionalities::remove_loop_future_generic;
use std::cmp::min;
use std::ops::Range;

pub trait EventuallyMergeSat: RunRecord {
    fn merge_low_tp(&mut self, tp: usize);
    fn take_low_tp_from(&mut self, other: &Self);
}

impl EventuallyMergeSat for FutureSat0 {
    fn merge_low_tp(&mut self, tp: usize) {
        self.tp = min(self.tp, tp);
    }
    fn take_low_tp_from(&mut self, other: &Self) {
        self.tp = other.tp;
    }
}

impl EventuallyMergeSat for FutureSatA {
    fn merge_low_tp(&mut self, tp: usize) {
        self.lowest_tp = min(self.lowest_tp, tp);
    }
    fn take_low_tp_from(&mut self, other: &Self) {
        self.lowest_tp = other.lowest_tp;
    }
}

#[inline]
pub fn eventually_insert_handle_succ_generic<S: EventuallyMergeSat>(
    satisfactions: &mut Vec<S>,
    tp: usize,
    lowest: usize,
    index: usize,
) -> Vec<Range<usize>> {
    let mut ranges = Vec::new();
    let succ = &mut satisfactions[index];
    if lowest < succ.lowest_out() {
        ranges.push(lowest..succ.lowest_out());
        succ.set_lowest_out(lowest);
    }
    succ.merge_low_tp(tp);
    ranges
}

#[inline]
pub fn eventually_handle_pred_succ_generic<S: EventuallyMergeSat>(
    satisfactions: &mut Vec<S>,
    lowest: usize,
    pred_index: usize,
    succ_index: usize,
) -> Vec<Range<usize>> {
    let mut new_elem = satisfactions.remove(succ_index);
    let mut res = Vec::new();

    let (remove_stack, offset, _) =
        remove_loop_future_generic(satisfactions, pred_index + 1, lowest);
    // nearest-first (descending): each gap push assumes the pred lies just below
    // the current bottom; ascending order over-emits and strands lowest_out/seq
    for prev_next in remove_stack.iter().rev() {
        res.push(prev_next.highest_out() + 1..new_elem.lowest_out());
        new_elem.set_lowest_out(prev_next.lowest_out());
        new_elem.take_low_tp_from(prev_next);
    }

    if lowest < new_elem.lowest_out() {
        res.push(lowest..new_elem.lowest_out());
        new_elem.set_lowest_out(lowest);
    }

    let insert_idx = pred_index
        .saturating_sub(offset.saturating_sub(1))
        .min(satisfactions.len());
    satisfactions.insert(insert_idx, new_elem);
    res
}
