//! The fold loops, insert handlers and grouping passes the fold module
//! replaced, frozen as they were at 38b05ebd. Oracles only: the tests in
//! `fold_tests` compare [`super::fold`] with them on every small run list.
//!
//! The bodies are verbatim; only their container parameter became the run
//! vector, and the traits they were generic over are copied here with their
//! implementations. Copies that were byte-identical are frozen once:
//! SINCE's `[0, b]` alpha loop and `[0, *)` alpha loop, UNTIL's likewise, and
//! UNTIL's two `[a, *)` loops.

#![allow(clippy::all)]

use std::cmp::{max, min};
use std::ops::Range;

use crate::operators::data_structures::runs::record::{neighbours, RunRecord};

pub fn overlaps_or_adjacent(high: usize, low: usize) -> bool {
    high >= low || high.wrapping_add(1) == low
}

pub fn remove_loop_past_generic<T: RunRecord>(
    satisfactions: &mut Vec<T>,
    index: usize,
    highest: usize,
) -> (Vec<T>, usize, usize) {
    let mut end_index = index;
    for succ in satisfactions.iter().skip(index) {
        if overlaps_or_adjacent(highest, succ.lowest_out()) {
            end_index += 1;
            if highest <= succ.highest_out() {
                break;
            }
        } else {
            break;
        }
    }

    let count = end_index - index;
    if count == 0 {
        return (Vec::new(), 0, 0);
    }
    let remove_stack: Vec<T> = satisfactions.drain(index..end_index).collect();
    (remove_stack, count, count)
}

pub fn remove_loop_future_generic<T: RunRecord>(
    satisfactions: &mut Vec<T>,
    pred_index: usize,
    lowest: usize,
) -> (Vec<T>, usize, usize) {
    if pred_index == 0 {
        return (vec![], 0, 1);
    }

    let mut start_index = pred_index;
    for i in (0..pred_index).rev() {
        let pred = &satisfactions[i];
        let overlap = overlaps_or_adjacent(pred.highest_out(), lowest);
        if !overlap {
            break;
        }
        start_index = i;
        if lowest >= pred.lowest_out() {
            break;
        }
    }

    let count = pred_index - start_index;
    if count == 0 {
        return (vec![], 0, 1);
    }

    let remove_stack: Vec<_> = satisfactions.drain(start_index..pred_index).collect();
    (remove_stack, count, 1)
}

/// ONCE and EVENTUALLY (`overlap_free_sequences/`): the time loops of
/// `past_once/variant_{0,a}_b.rs` and `future_eventually/variant_{0,a}_b.rs`,
/// their insert handlers (`.../shared_functionalities.rs`) and the grouping
/// pass (`shared_logic.rs`).
pub mod once {
    use super::*;
    use crate::operators::data_structures::overlap_free_sequences::types::{FutureSat0, FutureSatA, PastSat0, PastSatA};

    pub trait SatBounds0: RunRecord {
        fn tp(&self) -> usize;
        fn merge_tp(&mut self, other: usize);
    }
    pub trait SatBoundsA: RunRecord {
        fn set_lowest_tp(&mut self, val: usize);
        fn set_highest_tp(&mut self, val: usize);
    }
    impl SatBounds0 for FutureSat0 {
        fn tp(&self) -> usize {
            self.tp
        }
        fn merge_tp(&mut self, other: usize) {
            self.tp = self.tp.min(other);
        }
    }
    impl SatBounds0 for PastSat0 {
        fn tp(&self) -> usize {
            self.tp
        }
        fn merge_tp(&mut self, other: usize) {
            self.tp = self.tp.max(other);
        }
    }
    impl SatBoundsA for FutureSatA {
        fn set_lowest_tp(&mut self, val: usize) {
            self.lowest_tp = val;
        }
        fn set_highest_tp(&mut self, val: usize) {
            self.highest_tp = val;
        }
    }
    impl SatBoundsA for PastSatA {
        fn set_lowest_tp(&mut self, val: usize) {
            self.lowest_tp = val;
        }
        fn set_highest_tp(&mut self, val: usize) {
            self.highest_tp = val;
        }
    }

    #[derive(Clone)]
    pub enum CompressedUpdateVariant0b {
        Uncompressed(usize, usize),
        Compressed(Range<usize>, usize),
    }
    #[derive(Clone)]
    pub enum CompressedUpdateVariantab {
        Uncompressed(usize, Range<usize>),
        Compressed(Range<usize>, Range<usize>),
    }
    use CompressedUpdateVariant0b::{Compressed as Compressed0b, Uncompressed as Uncompressed0b};
    use CompressedUpdateVariantab::{Compressed as CompressedAb, Uncompressed as UncompressedAb};

    pub fn compress_updates_0b<T: SatBounds0>(
        pending_updates_raw: Vec<(usize, usize)>,
        satisfactions: &mut Vec<T>,
    ) -> (Vec<(usize, usize)>, Vec<Range<usize>>) {
        let mut off_set_decompressed = 0usize;
        let pending_updates_decompress = collect_compressed_intervals_0b(pending_updates_raw);
        let mut pending_updates = Vec::with_capacity(pending_updates_decompress.len());
        let mut decompression_results = Vec::new();

        for ind in 0..pending_updates_decompress.len() {
            if let Compressed0b(indices, new_highest) = pending_updates_decompress[ind].clone() {
                let final_ind = indices.start.saturating_sub(off_set_decompressed);
                let count = indices.end - indices.start;
                let remove_stack: Vec<_> = satisfactions.drain(final_ind..final_ind + count).collect();
                off_set_decompressed += count;

                if let Some(succ) = satisfactions.get_mut(final_ind) {
                    let mut first = remove_stack[0].clone();
                    succ.merge_tp(first.tp());
                    let lowest = first.lowest_out();
                    for sat in remove_stack.iter().skip(1) {
                        decompression_results.push(first.highest_out() + 1..sat.lowest_out());
                        succ.merge_tp(sat.tp());
                        first.set_highest_out(sat.highest_out());
                    }
                    decompression_results.push(first.highest_out() + 1..succ.lowest_out());
                    succ.set_lowest_out(lowest);
                }

                pending_updates.push((final_ind, new_highest));
            } else if let Uncompressed0b(index, new_highest) = pending_updates_decompress[ind].clone() {
                pending_updates.push((index.saturating_sub(off_set_decompressed), new_highest));
            }
        }
        (pending_updates, decompression_results)
    }

    pub fn compress_updates_ab<T: SatBoundsA>(
        pending_updates_raw: Vec<(usize, Range<usize>)>,
        satisfactions: &mut Vec<T>,
    ) -> (Vec<(usize, Range<usize>)>, Vec<Range<usize>>) {
        let mut off_set_decompressed = 0usize;
        let pending_updates_decompress = collect_compressed_intervals_ab(pending_updates_raw);
        let mut pending_updates = Vec::with_capacity(pending_updates_decompress.len());
        let mut decompression_results = Vec::new();

        for ind in 0..pending_updates_decompress.len() {
            if let CompressedAb(indices, new_highest) = pending_updates_decompress[ind].clone() {
                let final_ind = indices.start.saturating_sub(off_set_decompressed);
                let count = indices.end - indices.start;
                let remove_stack: Vec<_> = satisfactions.drain(final_ind..final_ind + count).collect();
                off_set_decompressed += count;

                if let Some(succ) = satisfactions.get_mut(final_ind) {
                    let mut first = remove_stack[0].clone();
                    for sat in remove_stack.iter().skip(1) {
                        decompression_results.push(first.highest_out() + 1..sat.lowest_out());
                        first.set_highest_tp(sat.witnesses().1);
                        first.set_highest_out(sat.highest_out());
                    }
                    decompression_results.push(first.highest_out() + 1..succ.lowest_out());
                    succ.set_lowest_tp(first.witnesses().0);
                    succ.set_lowest_out(first.lowest_out());
                }

                pending_updates.push((final_ind, new_highest));
            } else if let UncompressedAb(index, new_highest) = pending_updates_decompress[ind].clone() {
                pending_updates.push((index.saturating_sub(off_set_decompressed), new_highest));
            }
        }
        (pending_updates, decompression_results)
    }

    pub fn collect_compressed_intervals_0b(input: Vec<(usize, usize)>) -> Vec<CompressedUpdateVariant0b> {
        if input.is_empty() {
            return vec![];
        }
        let mut compressed = Vec::new();

        let mut current_segment = vec![input[0].0];
        let mut current_end = input[0].1;

        for &(start, end) in input.iter().skip(1) {
            if end == current_end {
                current_segment.push(start);
            } else {
                compressed.push((current_segment, current_end));
                current_segment = vec![start];
                current_end = end;
            }
        }
        compressed.push((current_segment, current_end));

        let mut res = Vec::new();
        for (tps, val) in compressed {
            if tps.len() == 1 {
                res.push(CompressedUpdateVariant0b::Uncompressed(tps[0], val))
            } else {
                let first = *tps.first().unwrap();
                let last = *tps.last().unwrap();

                res.push(CompressedUpdateVariant0b::Compressed(first..last, val))
            }
        }
        res
    }

    pub fn collect_compressed_intervals_ab(input: Vec<(usize, Range<usize>)>) -> Vec<CompressedUpdateVariantab> {
        if input.is_empty() {
            return vec![];
        }
        let mut compressed = Vec::new();

        let mut current_segment = vec![input[0].0];
        let mut current_start = input[0].1.start;
        let mut current_end = input[0].1.end;

        for (start, val_range) in input.iter().skip(1) {
            if current_end >= val_range.start || current_end + 1 == val_range.start {
                current_segment.push(*start);
                current_start = min(current_start, val_range.start);
                current_end = val_range.end;
            } else {
                compressed.push((current_segment, current_start..current_end));
                current_segment = vec![*start];
                current_start = val_range.start;
                current_end = val_range.end;
            }
        }
        compressed.push((current_segment, current_start..current_end));

        let mut res = Vec::new();
        for (tps, val) in compressed {
            if tps.len() == 1 {
                res.push(CompressedUpdateVariantab::Uncompressed(tps[0], val))
            } else {
                let first = *tps.first().unwrap();
                let last = *tps.last().unwrap();

                res.push(CompressedUpdateVariantab::Compressed(first..last, val))
            }
        }
        res
    }

    /// `process_time_once_0_b`'s loop over the grouped extensions.
    pub fn once_time_0_b(satisfactions: &mut Vec<PastSat0>, pending_updates: Vec<(usize, usize)>) -> Vec<Range<usize>> {
        let number_of_updates = pending_updates.len() - 1;
        let mut update_counter = 0;

        let mut off_set = 0usize;
        let mut results = Vec::new();

        while number_of_updates >= update_counter {
            let (beta_index, new_highest) = pending_updates[update_counter];
            let adjusted_beta_index = beta_index.saturating_sub(off_set);

            let (remove_stack, new_off_set, new_update_counter) =
                remove_loop_past_generic(satisfactions, adjusted_beta_index + 1, new_highest);
            off_set += new_off_set;
            update_counter += new_update_counter;

            let new_beta = &mut satisfactions[adjusted_beta_index];
            if remove_stack.is_empty() {
                update_counter += 1
            }

            for next_succ in remove_stack {
                results.push(new_beta.highest + 1..next_succ.lowest);
                new_beta.tp = next_succ.tp;
                new_beta.highest = next_succ.highest;
            }

            if new_beta.highest < new_highest {
                results.push(new_beta.highest + 1..new_highest + 1);
                new_beta.highest = new_highest;
            }
        }
        results
    }

    /// `process_time_once_a_b`'s loop over the grouped extensions.
    pub fn once_time_a_b(satisfactions: &mut Vec<PastSatA>, pending_updates: Vec<(usize, Range<usize>)>) -> Vec<Range<usize>> {
        let number_of_updates = pending_updates.len() - 1;
        let mut update_counter = 0;

        let mut off_set = 0isize;
        let mut results = Vec::new();

        while number_of_updates >= update_counter {
            let (beta_index, range) = pending_updates[update_counter].clone();
            let new_lowest = range.start.clone();
            let new_highest = range.end.clone();
            let adjusted_beta_index_raw = beta_index as isize - off_set;
            let adjusted_beta_index = if adjusted_beta_index_raw < 0 { 0usize } else { adjusted_beta_index_raw as usize };

            let (remove_stack, new_off_set, new_update_counter) =
                remove_loop_past_generic(satisfactions, adjusted_beta_index + 1, new_highest);
            off_set += new_off_set as isize;
            update_counter += new_update_counter;

            let new_beta = satisfactions.get_mut(adjusted_beta_index).unwrap();

            if new_lowest < new_beta.lowest {
                results.push(new_lowest..new_beta.lowest);
                new_beta.lowest = new_lowest;
            }

            if remove_stack.is_empty() {
                update_counter += 1;
            }

            for next_succ in remove_stack {
                results.push(new_beta.highest + 1..next_succ.lowest);
                new_beta.highest_tp = next_succ.highest_tp;
                new_beta.highest = next_succ.highest;
            }

            if new_beta.highest < new_highest {
                results.push(new_beta.highest + 1..new_highest + 1);
                new_beta.highest = new_highest;
            }
        }
        results
    }

    /// `process_time_eventually_0_b`'s loop over the grouped extensions.
    pub fn eventually_time_0_b(satisfactions: &mut Vec<FutureSat0>, pending_updates: Vec<(usize, usize)>) -> Vec<Range<usize>> {
        let number_of_updates = pending_updates.len() - 1;
        let mut update_counter = 0;

        let mut off_set = 0usize;
        let mut results = Vec::new();

        while number_of_updates >= update_counter {
            let (beta_index, new_lowest) = pending_updates[update_counter];
            let adjusted_beta_index = beta_index.saturating_sub(off_set);

            let (remove_stack, tmp_off_set, tmp_update_counter) =
                remove_loop_future_generic(satisfactions, adjusted_beta_index, new_lowest);
            off_set += tmp_off_set;
            update_counter += tmp_update_counter;

            let new_ind = beta_index.saturating_sub(off_set);
            let new_beta = &mut satisfactions[new_ind];

            for next_pred in remove_stack.into_iter().rev() {
                results.push(next_pred.highest + 1..new_beta.lowest);
                new_beta.lowest = next_pred.lowest;
                new_beta.tp = min(next_pred.tp, new_beta.tp);
            }

            if new_lowest < new_beta.lowest {
                results.push(new_lowest..new_beta.lowest);
                new_beta.lowest = new_lowest;
            }
        }
        results
    }

    fn merge_bridged_preds_a_b(
        new_beta: &mut FutureSatA,
        remove_stack: Vec<FutureSatA>,
        new_lowest: usize,
        new_highest: usize,
    ) -> Vec<Range<usize>> {
        let mut results = Vec::new();

        if new_beta.highest < new_highest {
            results.push(new_beta.highest + 1..new_highest + 1);
            new_beta.highest = new_highest;
        }

        for next_pred in remove_stack.into_iter().rev() {
            results.push(next_pred.highest + 1..new_beta.lowest);
            new_beta.lowest_tp = next_pred.lowest_tp;
            new_beta.lowest = next_pred.lowest;
        }

        if new_lowest < new_beta.lowest {
            results.push(new_lowest..new_beta.lowest);
            new_beta.lowest = new_lowest;
        }
        results
    }

    /// `process_time_eventually_a_b`'s loop over the grouped extensions.
    pub fn eventually_time_a_b(satisfactions: &mut Vec<FutureSatA>, pending_updates: Vec<(usize, Range<usize>)>) -> Vec<Range<usize>> {
        let number_of_updates = pending_updates.len() - 1;
        let mut update_counter = 0;

        let mut results = Vec::new();
        let mut off_set = 0usize;

        while number_of_updates >= update_counter {
            let (beta_index, range) = pending_updates[update_counter].clone();
            let new_lowest = range.start.clone();
            let new_highest = range.end.clone();
            let adjusted_beta_index = beta_index.saturating_sub(off_set);

            if adjusted_beta_index == 0 {
                let new_beta = &mut satisfactions[adjusted_beta_index];
                if new_lowest < new_beta.lowest {
                    results.push(new_lowest..new_beta.lowest);
                    new_beta.lowest = new_lowest;
                }
                if new_highest > new_beta.highest {
                    results.push(new_beta.highest + 1..new_highest + 1);
                    new_beta.highest = new_highest;
                }
                update_counter += 1;
            } else {
                let (remove_stack, new_offset, new_update_counter) =
                    remove_loop_future_generic(satisfactions, adjusted_beta_index, new_lowest);
                update_counter += new_update_counter;
                off_set += new_offset;

                if remove_stack.is_empty() {
                    let new_beta = &mut satisfactions[adjusted_beta_index];
                    if new_lowest < new_beta.lowest {
                        results.push(new_lowest..new_beta.lowest);
                        new_beta.lowest = new_lowest;
                    }
                    if new_highest > new_beta.highest {
                        results.push(new_beta.highest + 1..new_highest + 1);
                        new_beta.highest = new_highest;
                    }
                } else {
                    let new_ind = beta_index.saturating_sub(off_set);
                    let new_beta = satisfactions.get_mut(new_ind).unwrap();
                    results.append(&mut merge_bridged_preds_a_b(new_beta, remove_stack, new_lowest, new_highest));
                }
            }
        }
        results
    }

    pub trait OnceMergeSat: RunRecord {
        fn merge_high_tp(&mut self, tp: usize);
        fn take_high_tp_from(&mut self, other: &Self);
    }
    impl OnceMergeSat for PastSat0 {
        fn merge_high_tp(&mut self, tp: usize) {
            self.tp = max(self.tp, tp);
        }
        fn take_high_tp_from(&mut self, other: &Self) {
            self.tp = other.tp;
        }
    }
    impl OnceMergeSat for PastSatA {
        fn merge_high_tp(&mut self, tp: usize) {
            self.highest_tp = max(tp, self.highest_tp);
        }
        fn take_high_tp_from(&mut self, other: &Self) {
            self.highest_tp = other.highest_tp;
        }
    }

    pub fn once_insert_handle_pred_generic<S: OnceMergeSat>(
        satisfactions: &mut Vec<S>,
        tp: usize,
        highest: usize,
        index: usize,
    ) -> Vec<Range<usize>> {
        let pred = &mut satisfactions[index];
        pred.merge_high_tp(tp);
        let range = pred.highest_out() + 1..highest + 1;
        let merged_highest = max(pred.highest_out(), highest);
        pred.set_highest_out(merged_highest);
        vec![range]
    }

    pub fn once_handle_pred_succ_generic<S: OnceMergeSat>(
        satisfactions: &mut Vec<S>,
        highest: usize,
        pred_index: usize,
        succ_index: usize,
    ) -> Vec<Range<usize>> {
        let succ = satisfactions.get(succ_index).unwrap().clone();
        let mut new_elem = satisfactions.remove(pred_index);

        let mut res = Vec::new();
        res.push(new_elem.highest_out() + 1..succ.lowest_out());

        let (remove_stack, _, _) = remove_loop_past_generic(satisfactions, pred_index, highest);
        let mut curr_succ = remove_stack[0].clone();
        for next_succ in remove_stack.iter().skip(1) {
            res.push(curr_succ.highest_out() + 1..next_succ.lowest_out());
            curr_succ.set_highest_out(next_succ.highest_out());
            curr_succ.take_high_tp_from(next_succ);
        }

        if highest > curr_succ.highest_out() {
            res.push(curr_succ.highest_out() + 1..highest + 1);
            new_elem.set_highest_out(highest);
        } else {
            new_elem.set_highest_out(curr_succ.highest_out());
        };

        new_elem.take_high_tp_from(&curr_succ);

        let insert_idx = pred_index.min(satisfactions.len());
        satisfactions.insert(insert_idx, new_elem);
        res
    }

    fn once_insert_0_b_handle_succ(satisfactions: &mut Vec<PastSat0>, lowest: usize, highest: usize, index: usize) -> Vec<Range<usize>> {
        let mut ranges = Vec::new();
        let mut succ = satisfactions.get(index).unwrap().clone();

        if lowest < succ.lowest {
            ranges.push(lowest..succ.lowest);
            succ.lowest = lowest;
        }

        for next_succ in remove_loop_past_generic(satisfactions, index + 1, highest).0 {
            ranges.push(succ.highest + 1..next_succ.lowest);
            succ.tp = next_succ.tp;
            succ.highest = next_succ.highest;
        }

        if succ.highest < highest {
            ranges.push(succ.highest + 1..highest + 1);
            succ.highest = highest;
        }

        satisfactions[index] = succ;
        ranges
    }

    /// `once_insert_0_b`.
    pub fn once_insert_0_b(satisfactions: &mut Vec<PastSat0>, tp: usize, lowest: usize, highest: usize) -> Vec<Range<usize>> {
        let (opt_pred, opt_succ) = neighbours(satisfactions, tp);
        let pred_overlap = opt_pred.map_or(false, |pred_idx| overlaps_or_adjacent(satisfactions[pred_idx].highest, lowest));

        let succ_overlap = opt_succ.map_or(false, |succ_idx| overlaps_or_adjacent(highest, satisfactions[succ_idx].lowest));

        if !pred_overlap && !succ_overlap {
            let index = if satisfactions.is_empty() { 0 } else { opt_succ.unwrap_or_else(|| opt_pred.unwrap() + 1) };
            satisfactions.insert(index, PastSat0::new((tp, lowest, highest)));
            vec![lowest..highest + 1]
        } else if pred_overlap && !succ_overlap {
            once_insert_handle_pred_generic(satisfactions, tp, highest, opt_pred.unwrap())
        } else if !pred_overlap && succ_overlap {
            once_insert_0_b_handle_succ(satisfactions, lowest, highest, opt_succ.unwrap())
        } else {
            once_handle_pred_succ_generic(satisfactions, highest, opt_pred.unwrap(), opt_succ.unwrap())
        }
    }

    fn once_insert_a_b_handle_succ(satisfactions: &mut Vec<PastSatA>, tp: usize, lowest: usize, highest: usize, index: usize) -> Vec<Range<usize>> {
        let mut ranges = Vec::new();
        let mut succ = satisfactions[index].clone();

        if lowest < succ.lowest {
            ranges.push(lowest..succ.lowest);
            succ.lowest = lowest;
        }

        for next_succ in remove_loop_past_generic(satisfactions, index + 1, highest).0 {
            ranges.push(succ.highest + 1..next_succ.lowest);
            succ.highest_tp = next_succ.highest_tp;
            succ.highest = next_succ.highest;
        }

        if succ.highest < highest {
            ranges.push(succ.highest + 1..highest + 1);
            succ.highest = highest;
        }

        succ.lowest_tp = min(succ.lowest_tp, tp);

        satisfactions[index] = succ;
        ranges
    }

    /// `once_insert_a_b` with `init` (the parking path stays at its caller).
    pub fn once_insert_a_b(satisfactions: &mut Vec<PastSatA>, tp: usize, lowest: usize, highest: usize) -> Vec<Range<usize>> {
        let (opt_pred, opt_succ) = neighbours(satisfactions, tp);

        let pred_overlap = opt_pred.map_or(false, |pred_idx| overlaps_or_adjacent(satisfactions[pred_idx].highest, lowest));

        let succ_overlap = opt_succ.map_or(false, |succ_idx| overlaps_or_adjacent(highest, satisfactions[succ_idx].lowest));

        if !pred_overlap && !succ_overlap {
            let index = if satisfactions.is_empty() { 0 } else { opt_succ.unwrap_or_else(|| opt_pred.unwrap() + 1) };
            satisfactions.insert(index, PastSatA::new((tp, lowest, highest)));
            vec![lowest..highest + 1]
        } else if pred_overlap && !succ_overlap {
            let pred_index = opt_pred.unwrap();
            let mut ranges = once_insert_handle_pred_generic(satisfactions, tp, highest, pred_index);
            let pred = &mut satisfactions[pred_index];
            if lowest < pred.lowest {
                ranges.push(lowest..pred.lowest);
                pred.lowest = lowest;
            }
            ranges
        } else if !pred_overlap && succ_overlap {
            once_insert_a_b_handle_succ(satisfactions, tp, lowest, highest, opt_succ.unwrap())
        } else {
            once_handle_pred_succ_generic(satisfactions, highest, opt_pred.unwrap(), opt_succ.unwrap())
        }
    }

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

    pub fn eventually_handle_pred_succ_generic<S: EventuallyMergeSat>(
        satisfactions: &mut Vec<S>,
        lowest: usize,
        pred_index: usize,
        succ_index: usize,
    ) -> Vec<Range<usize>> {
        let mut new_elem = satisfactions.remove(succ_index);
        let mut res = Vec::new();

        let (remove_stack, offset, _) = remove_loop_future_generic(satisfactions, pred_index + 1, lowest);
        for prev_next in remove_stack.iter().rev() {
            res.push(prev_next.highest_out() + 1..new_elem.lowest_out());
            new_elem.set_lowest_out(prev_next.lowest_out());
            new_elem.take_low_tp_from(prev_next);
        }

        if lowest < new_elem.lowest_out() {
            res.push(lowest..new_elem.lowest_out());
            new_elem.set_lowest_out(lowest);
        }

        let insert_idx = pred_index.saturating_sub(offset.saturating_sub(1)).min(satisfactions.len());
        satisfactions.insert(insert_idx, new_elem);
        res
    }

    fn eventually_insert_0_b_handle_pred(satisfactions: &mut Vec<FutureSat0>, tp: usize, lowest: usize, highest: usize, index: usize) -> Vec<Range<usize>> {
        let mut range = Vec::new();
        let pred = &mut satisfactions[index];
        pred.tp = min(tp, pred.tp);
        range.push(pred.highest + 1..highest + 1);
        if lowest < pred.lowest {
            range.push(lowest..pred.lowest);
            pred.lowest = lowest;
        }
        pred.highest = max(pred.highest, highest);
        range
    }

    /// `eventually_insert_0_b`.
    pub fn eventually_insert_0_b(satisfactions: &mut Vec<FutureSat0>, tp: usize, lowest: usize, highest: usize) -> Vec<Range<usize>> {
        let (opt_pred, opt_succ) = neighbours(satisfactions, tp);

        let pred_overlap = opt_pred.map_or(false, |pred_idx| overlaps_or_adjacent(satisfactions[pred_idx].highest, lowest));

        let succ_overlap = opt_succ.map_or(false, |succ_idx| overlaps_or_adjacent(highest, satisfactions[succ_idx].lowest));

        if !pred_overlap && !succ_overlap {
            let index = if satisfactions.is_empty() { 0 } else { opt_succ.unwrap_or_else(|| opt_pred.unwrap() + 1) };
            satisfactions.insert(index, FutureSat0::new((tp, lowest, highest)));
            vec![lowest..highest + 1]
        } else if pred_overlap && !succ_overlap {
            eventually_insert_0_b_handle_pred(satisfactions, tp, lowest, highest, opt_pred.unwrap())
        } else if !pred_overlap && succ_overlap {
            eventually_insert_handle_succ_generic(satisfactions, tp, lowest, opt_succ.unwrap())
        } else {
            eventually_handle_pred_succ_generic(satisfactions, lowest, opt_pred.unwrap(), opt_succ.unwrap())
        }
    }

    fn eventually_insert_a_b_handle_pred(satisfactions: &mut Vec<FutureSatA>, tp: usize, lowest: usize, highest: usize, index: usize) -> Vec<Range<usize>> {
        let mut range = Vec::new();
        let pred = &mut satisfactions[index];
        pred.highest_tp = tp;

        if highest > pred.highest {
            range.push(pred.highest + 1..highest + 1);
            pred.highest = highest;
        }

        if lowest < pred.lowest {
            range.push(lowest..pred.lowest);
            pred.lowest = lowest;
        }

        range
    }

    /// `eventually_insert_a_b` with `init` (the parking path stays at its
    /// caller).
    pub fn eventually_insert_a_b(satisfactions: &mut Vec<FutureSatA>, tp: usize, lowest: usize, highest: usize) -> Vec<Range<usize>> {
        let (opt_pred, opt_succ) = neighbours(satisfactions, tp);

        let pred_overlap = opt_pred.map_or(false, |pred_idx| overlaps_or_adjacent(satisfactions[pred_idx].highest, lowest));

        let succ_overlap = opt_succ.map_or(false, |succ_idx| overlaps_or_adjacent(highest, satisfactions[succ_idx].lowest));

        if !pred_overlap && !succ_overlap {
            let index = if satisfactions.is_empty() { 0 } else { opt_succ.unwrap_or_else(|| opt_pred.unwrap() + 1) };
            satisfactions.insert(index, FutureSatA::new((tp, lowest, highest)));
            vec![lowest..highest + 1]
        } else if pred_overlap && !succ_overlap {
            eventually_insert_a_b_handle_pred(satisfactions, tp, lowest, highest, opt_pred.unwrap())
        } else if !pred_overlap && succ_overlap {
            eventually_insert_handle_succ_generic(satisfactions, tp, lowest, opt_succ.unwrap())
        } else {
            eventually_handle_pred_succ_generic(satisfactions, lowest, opt_pred.unwrap(), opt_succ.unwrap())
        }
    }
}

/// SINCE and NOT SINCE (`overlap_free_partial_sequences/`): the loops of
/// `past_shared_functions.rs`, `past_since/{variant_0_b.rs,
/// shared_functionalities.rs}`, the insert handlers of
/// `past_shared_functions.rs` and the grouping pass of `shared_logic.rs`.
pub mod since {
    use super::*;
    use crate::operators::data_structures::overlap_free_partial_sequences::types::{PastSat0, PastSatA};
    use super::once::CompressedUpdateVariantab::{self, Compressed, Uncompressed};

    /// `perform_alpha_merge_updates_0`, the alpha loop of SINCE `[0, b]` and
    /// `[0, *)`.
    pub fn perform_alpha_merge_updates_0(sats: &mut Vec<PastSat0>, pending_updates: Vec<(usize, usize)>) -> Vec<Range<usize>> {
        if pending_updates.is_empty() {
            return vec![];
        }

        let number_of_updates = pending_updates.len() - 1;
        let mut update_counter = 0;

        let mut off_set = 0usize;
        let mut results = Vec::new();

        while number_of_updates >= update_counter {
            let (beta_index, new_highest) = pending_updates[update_counter];
            let adjusted_beta_index = beta_index.saturating_sub(off_set);

            let (remove_stack, new_off_set, new_update_counter) =
                remove_loop_past_generic(sats, adjusted_beta_index + 1, new_highest);
            off_set += new_off_set;

            let removed_up_to = beta_index + new_update_counter;
            update_counter += 1;
            while update_counter <= number_of_updates {
                let pending_index = pending_updates[update_counter].0;
                if pending_index > beta_index && pending_index <= removed_up_to {
                    update_counter += 1;
                } else {
                    break;
                }
            }

            let new_beta = &mut sats[adjusted_beta_index];

            for next_succ in remove_stack {
                results.push(new_beta.highest_out + 1..next_succ.lowest_out);
                new_beta.tp = next_succ.tp;
                new_beta.highest_out = next_succ.highest_out;
                new_beta.seq = max(new_beta.seq, next_succ.seq);
            }

            if new_beta.highest_out < new_highest {
                results.push(new_beta.highest_out + 1..new_highest + 1);
                new_beta.highest_out = new_highest;
            }
        }
        results
    }

    /// `past_since/variant_0_b.rs::update_time_sats`'s loop.
    pub fn since_time_0_b(sats: &mut Vec<PastSat0>, pending_updates: Vec<(usize, usize)>) -> Vec<Range<usize>> {
        if pending_updates.is_empty() {
            return vec![];
        }

        let number_of_updates = pending_updates.len() - 1;
        let mut update_counter = 0;

        let mut off_set = 0usize;
        let mut results = Vec::new();

        while number_of_updates >= update_counter {
            let (beta_index, new_highest) = pending_updates[update_counter];
            let adjusted_beta_index = beta_index.saturating_sub(off_set);

            let (remove_stack, new_off_set, new_update_counter) =
                remove_loop_past_generic(sats, adjusted_beta_index + 1, new_highest);
            off_set += new_off_set;

            let removed_up_to = beta_index + new_update_counter;
            update_counter += 1;
            while update_counter <= number_of_updates {
                let pending_index = pending_updates[update_counter].0;
                if pending_index > beta_index && pending_index <= removed_up_to {
                    update_counter += 1;
                } else {
                    break;
                }
            }

            let new_beta = &mut sats[adjusted_beta_index];

            for next_succ in remove_stack {
                results.push(new_beta.highest_out + 1..next_succ.lowest_out);
                new_beta.tp = next_succ.tp;
                new_beta.highest_out = next_succ.highest_out;
                new_beta.seq = new_beta.seq.max(next_succ.seq);
            }

            if new_beta.highest_out < new_highest && new_highest <= new_beta.seq {
                results.push(new_beta.highest_out + 1..new_highest + 1);
                new_beta.highest_out = new_highest;
            }
        }
        results
    }

    /// `update_loop_a`, NOT SINCE `[a, *)` and `[a, b]`.
    pub fn update_loop_a(sats: &mut Vec<PastSatA>, pending_updates: Vec<(usize, usize, usize)>) -> (Vec<Range<usize>>, bool) {
        if pending_updates.is_empty() {
            return (vec![], false);
        }
        let mut dropped = false;

        let number_of_updates = pending_updates.len() - 1;
        let mut update_counter = 0;

        let mut results = Vec::new();
        let mut off_set = 0usize;
        while number_of_updates >= update_counter {
            let (beta_index, new_lowest, new_highest) = pending_updates[update_counter];
            let adjusted_beta_index = beta_index.saturating_sub(off_set);

            let (remove_stack, new_off_set, new_update_counter) =
                remove_loop_past_generic(sats, adjusted_beta_index + 1, new_highest);
            off_set += new_off_set;

            let removed_up_to = beta_index + new_update_counter;
            update_counter += 1;
            while update_counter <= number_of_updates {
                let pending_index = pending_updates[update_counter].0;
                if pending_index > beta_index && pending_index <= removed_up_to {
                    dropped = true;
                    update_counter += 1;
                } else {
                    break;
                }
            }

            let new_beta = &mut sats[adjusted_beta_index];

            if new_lowest < new_beta.lowest_out {
                results.push(new_lowest..new_beta.lowest_out);
                new_beta.lowest_out = new_lowest;
            }

            for next_succ in remove_stack {
                results.push(new_beta.highest_out + 1..next_succ.lowest_out);
                new_beta.current_tp = next_succ.current_tp;
                new_beta.highest_out = next_succ.highest_out;
            }

            if new_beta.highest_out < new_highest {
                results.push(new_beta.highest_out + 1..new_highest + 1);
                new_beta.highest_out = new_highest;
            }
        }
        (results, dropped)
    }

    /// `update_loop_neg_0`, NOT SINCE `[0, *)` and `[0, b]`, with the
    /// payload already reduced to the new last output.
    pub fn update_loop_neg_0(sats: &mut Vec<PastSat0>, updates: Vec<(usize, usize)>) -> (Vec<Range<usize>>, bool) {
        if updates.is_empty() {
            return (vec![], false);
        }
        let mut dropped = false;

        let number_of_updates = updates.len() - 1;
        let mut update_counter = 0;

        let mut off_set = 0usize;
        let mut results = Vec::new();

        while number_of_updates >= update_counter {
            let (beta_index, new_highest) = updates[update_counter].clone();
            let adjusted_beta_index = beta_index.saturating_sub(off_set);

            let (remove_stack, new_off_set, new_update_counter) =
                remove_loop_past_generic(sats, adjusted_beta_index + 1, new_highest);
            off_set += new_off_set;

            let removed_up_to = beta_index + new_update_counter;
            update_counter += 1;
            while update_counter <= number_of_updates {
                let pending_index = updates[update_counter].0;
                if pending_index > beta_index && pending_index <= removed_up_to {
                    dropped = true;
                    update_counter += 1;
                } else {
                    break;
                }
            }

            let new_beta = &mut sats[adjusted_beta_index];

            for next_succ in remove_stack {
                results.push(new_beta.highest_out + 1..next_succ.lowest_out);
                new_beta.tp = next_succ.tp;
                new_beta.highest_out = next_succ.highest_out;
            }

            if new_beta.highest_out < new_highest {
                results.push(new_beta.highest_out + 1..new_highest + 1);
                new_beta.highest_out = new_highest;
            }
        }
        (results, dropped)
    }

    /// `perform_alpha_updates_a`, the alpha loop of SINCE `[a, b]` and
    /// `[a, *)`.
    pub fn perform_alpha_updates_a(sats: &mut Vec<PastSatA>, pending_updates: Vec<(usize, usize, usize)>) -> Vec<Range<usize>> {
        let number_of_updates = pending_updates.len() - 1;
        let mut update_counter = 0;

        let mut results = Vec::new();
        let mut off_set = 0usize;

        while number_of_updates >= update_counter {
            let (beta_index, new_lowest, new_highest) = pending_updates[update_counter];
            let adjusted_beta_index = beta_index.saturating_sub(off_set);

            let (remove_stack, new_off_set, new_update_counter) =
                remove_loop_past_generic(sats, adjusted_beta_index + 1, new_highest);
            off_set += new_off_set;

            let removed_up_to = beta_index + new_update_counter;
            update_counter += 1;
            while update_counter <= number_of_updates {
                let pending_index = pending_updates[update_counter].0;
                if pending_index > beta_index && pending_index <= removed_up_to {
                    update_counter += 1;
                } else {
                    break;
                }
            }

            let new_beta = &mut sats[adjusted_beta_index];
            if new_lowest < new_beta.lowest_out {
                results.push(new_lowest..new_beta.lowest_out);
                new_beta.lowest_out = new_lowest;
            }

            for next_succ in remove_stack {
                results.push(new_beta.highest_out + 1..next_succ.lowest_out);
                new_beta.current_tp = next_succ.current_tp;
                new_beta.highest_out = next_succ.highest_out;
                new_beta.seq = max(new_beta.seq, next_succ.seq);
            }

            if new_beta.highest_out < new_highest {
                results.push(new_beta.highest_out + 1..new_highest + 1);
                new_beta.highest_out = new_highest;
            }
        }
        results
    }

    /// `perform_time_updates_a`, the time loop of SINCE `[a, b]` and
    /// `[a, *)`.
    pub fn perform_time_updates_a(sats: &mut Vec<PastSatA>, pending_updates: Vec<(usize, Range<usize>)>) -> Vec<Range<usize>> {
        let number_of_updates = pending_updates.len() - 1;
        let mut update_counter = 0;

        let mut off_set = 0usize;
        let mut results = Vec::new();

        while number_of_updates >= update_counter {
            let (beta_index, range) = pending_updates[update_counter].clone();
            let new_lowest = range.start;
            let new_highest = range.end;
            let adjusted_beta_index = beta_index.saturating_sub(off_set);

            let (remove_stack, new_off_set, new_update_counter) =
                remove_loop_past_generic(sats, adjusted_beta_index + 1, new_highest);
            off_set += new_off_set;

            let removed_up_to = beta_index + new_update_counter;
            update_counter += 1;
            while update_counter <= number_of_updates {
                let pending_index = pending_updates[update_counter].0;
                if pending_index > beta_index && pending_index <= removed_up_to {
                    update_counter += 1;
                } else {
                    break;
                }
            }

            let new_beta = &mut sats[adjusted_beta_index];
            for next_succ in remove_stack {
                results.push(new_beta.highest_out + 1..next_succ.lowest_out);
                new_beta.current_tp = next_succ.current_tp;
                new_beta.highest_out = next_succ.highest_out;
                new_beta.seq = max(new_beta.seq, next_succ.seq);
            }

            if new_lowest < new_beta.lowest_out {
                results.push(new_lowest..new_beta.lowest_out);
                new_beta.lowest_out = new_lowest;
            }

            if new_beta.highest_out < new_highest && new_highest <= new_beta.seq {
                results.push(new_beta.highest_out + 1..new_highest + 1);
                new_beta.highest_out = new_highest;
            }
        }

        results
    }

    pub fn collect_compressed_intervals_ab(input: Vec<(usize, usize, usize)>) -> Vec<CompressedUpdateVariantab> {
        if input.is_empty() {
            return vec![];
        }
        let mut compressed = Vec::new();

        let mut current_segment = vec![input[0].0];
        let mut current_start = input[0].1;
        let mut current_end = input[0].2;

        for (start, start_range, end) in input.iter().skip(1) {
            if current_end >= *start_range || current_end + 1 == *start_range {
                current_segment.push(*start);
                current_start = min(current_start, *start_range);
                current_end = *end;
            } else {
                compressed.push((current_segment, current_start..current_end));
                current_segment = vec![*start];
                current_start = *start_range;
                current_end = *end;
            }
        }
        compressed.push((current_segment, current_start..current_end));

        let mut res = Vec::new();
        for (tps, val) in compressed {
            if tps.len() == 1 {
                res.push(CompressedUpdateVariantab::Uncompressed(tps[0], val))
            } else {
                let first = *tps.first().unwrap();
                let last = *tps.last().unwrap();

                res.push(CompressedUpdateVariantab::Compressed(first..last, val))
            }
        }
        res
    }

    pub fn compressed_updates_past_ab(
        pending_updates_raw: Vec<(usize, usize, usize)>,
        satisfactions: &mut Vec<PastSatA>,
    ) -> (Vec<(usize, Range<usize>)>, Vec<Range<usize>>) {
        let mut off_set_decompressed = 0usize;
        let pending_updates_decompress = collect_compressed_intervals_ab(pending_updates_raw);
        let mut pending_updates = Vec::with_capacity(pending_updates_decompress.len());
        let mut decompression_results = Vec::new();

        for ind in 0..pending_updates_decompress.len() {
            if let Compressed(indices, new_highest) = pending_updates_decompress[ind].clone() {
                let final_ind = indices.start.saturating_sub(off_set_decompressed);
                let count = indices.end - indices.start;
                let remove_stack: Vec<_> = satisfactions.drain(final_ind..final_ind + count).collect();
                off_set_decompressed += count;

                let succ_opt = satisfactions.get_mut(final_ind);
                if let Some(succ) = succ_opt {
                    let mut first = remove_stack[0].clone();
                    for sat in remove_stack.iter().skip(1) {
                        decompression_results.push(first.highest_out + 1..sat.lowest_out);
                        first.current_tp = sat.current_tp;
                        first.highest_out = sat.highest_out;
                        first.seq = max(first.seq, sat.seq);
                    }

                    decompression_results.push(first.highest_out + 1..succ.lowest_out);
                    succ.prev_tp = first.prev_tp;
                    succ.lowest_out = first.lowest_out;
                    succ.seq = max(succ.seq, first.seq);

                    pending_updates.push((final_ind, new_highest));
                }
            } else {
                if let Uncompressed(index, new_highest) = pending_updates_decompress[ind].clone() {
                    pending_updates.push((index.saturating_sub(off_set_decompressed), new_highest));
                }
            }
        }

        (pending_updates, decompression_results)
    }

    /// `insert_into_satisfactions`, SINCE and NOT SINCE `[0, ·]`.
    pub fn insert_into_satisfactions(betas: &mut Vec<PastSat0>, sat: PastSat0) -> Vec<Range<usize>> {
        let (opt_pred, opt_succ) = neighbours(betas, sat.tp);

        let pred_overlap = opt_pred.map_or(false, |pred_idx| overlaps_or_adjacent(betas[pred_idx].highest_out, sat.lowest_out));

        let succ_overlap = opt_succ.map_or(false, |succ_idx| overlaps_or_adjacent(sat.highest_out, betas[succ_idx].lowest_out));

        if !pred_overlap && !succ_overlap {
            let index = if betas.is_empty() { 0 } else { opt_succ.unwrap_or_else(|| opt_pred.unwrap() + 1) };
            let res = vec![sat.lowest_out..sat.highest_out + 1];
            betas.insert(index, sat);
            res
        } else if pred_overlap && !succ_overlap {
            insert_handle_pred(betas, sat, opt_pred.unwrap())
        } else if !pred_overlap && succ_overlap {
            insert_handle_succ(betas, sat, opt_succ.unwrap())
        } else {
            insert_handle_pred_succ(betas, sat, opt_pred.unwrap(), opt_succ.unwrap())
        }
    }

    fn insert_handle_pred(betas: &mut Vec<PastSat0>, sat: PastSat0, index: usize) -> Vec<Range<usize>> {
        let pred = &mut betas[index];
        pred.tp = max(sat.tp, pred.tp);
        pred.seq = max(pred.seq, sat.seq);
        let range = pred.highest_out + 1..sat.highest_out + 1;
        pred.highest_out = max(pred.highest_out, sat.highest_out);
        vec![range]
    }

    fn insert_handle_succ(betas: &mut Vec<PastSat0>, sat: PastSat0, index: usize) -> Vec<Range<usize>> {
        let mut ranges = Vec::new();
        let mut succ = betas[index].clone();

        if sat.lowest_out < succ.lowest_out {
            ranges.push(sat.lowest_out..succ.lowest_out);
            succ.lowest_out = sat.lowest_out;
        }

        for next_succ in remove_loop_past_generic(betas, index + 1, sat.highest_out).0 {
            ranges.push(succ.highest_out + 1..next_succ.lowest_out);
            succ.tp = next_succ.tp;
            succ.seq = max(succ.seq, next_succ.seq);
            succ.highest_out = next_succ.highest_out;
        }

        if succ.highest_out < sat.highest_out {
            ranges.push(succ.highest_out + 1..sat.highest_out + 1);
            succ.highest_out = sat.highest_out;
        }

        succ.seq = max(succ.seq, sat.seq);
        betas[index] = succ;
        ranges
    }

    fn insert_handle_pred_succ(betas: &mut Vec<PastSat0>, sat: PastSat0, pred_index: usize, succ_index: usize) -> Vec<Range<usize>> {
        let succ = betas[succ_index].clone();
        let mut new_elem = betas.remove(pred_index);

        let mut res = Vec::new();
        res.push(new_elem.highest_out + 1..succ.lowest_out);

        let remove_stack = remove_loop_past_generic(betas, pred_index, sat.highest_out).0;
        let mut curr_succ = remove_stack[0].clone();
        for next_succ in remove_stack.iter().skip(1) {
            res.push(curr_succ.highest_out + 1..next_succ.lowest_out);
            curr_succ.highest_out = next_succ.highest_out;
            curr_succ.tp = next_succ.tp;
            curr_succ.seq = max(curr_succ.seq, next_succ.seq);
        }

        if sat.highest_out > curr_succ.highest_out {
            res.push(curr_succ.highest_out + 1..sat.highest_out + 1);
            new_elem.highest_out = sat.highest_out;
        } else {
            new_elem.highest_out = curr_succ.highest_out;
        }

        new_elem.tp = curr_succ.tp;
        new_elem.seq = max(new_elem.seq, max(curr_succ.seq, sat.seq));

        let insert_idx = pred_index.min(betas.len());
        betas.insert(insert_idx, new_elem);
        res
    }

    /// `insert_into_satisfactions_a`, SINCE and NOT SINCE `[a, ·]`.
    pub fn insert_into_satisfactions_a(sats: &mut Vec<PastSatA>, sat: PastSatA) -> Vec<Range<usize>> {
        let (opt_pred, opt_succ) = neighbours(sats, sat.current_tp);
        let pred_overlap = opt_pred.map_or(false, |pred_idx| overlaps_or_adjacent(sats[pred_idx].highest_out, sat.lowest_out));

        let succ_overlap = opt_succ.map_or(false, |succ_idx| overlaps_or_adjacent(sat.highest_out, sats[succ_idx].lowest_out));

        if !pred_overlap && !succ_overlap {
            let index = if sats.is_empty() { 0 } else { opt_succ.unwrap_or_else(|| opt_pred.unwrap() + 1) };
            let res = vec![sat.lowest_out..sat.highest_out + 1];
            sats.insert(index, sat);
            res
        } else if pred_overlap && !succ_overlap {
            insert_handle_pred_a(sats, sat, opt_pred.unwrap())
        } else if !pred_overlap && succ_overlap {
            insert_handle_succ_a(sats, sat, opt_succ.unwrap())
        } else {
            insert_handle_pred_succ_a(sats, sat, opt_pred.unwrap(), opt_succ.unwrap())
        }
    }

    fn insert_handle_pred_succ_a(betas: &mut Vec<PastSatA>, sat: PastSatA, pred_index: usize, succ_index: usize) -> Vec<Range<usize>> {
        let succ = betas[succ_index].clone();
        let mut new_elem = betas.remove(pred_index);

        let mut res = vec![new_elem.highest_out + 1..succ.lowest_out];

        let remove_stack = remove_loop_past_generic(betas, pred_index, sat.highest_out).0;
        let mut curr_succ = remove_stack[0].clone();
        for next_succ in remove_stack.iter().skip(1) {
            res.push(curr_succ.highest_out + 1..next_succ.lowest_out);
            curr_succ.highest_out = next_succ.highest_out;
            curr_succ.current_tp = next_succ.current_tp;
            curr_succ.seq = max(curr_succ.seq, next_succ.seq);
        }

        if curr_succ.highest_out < sat.highest_out {
            res.push(curr_succ.highest_out + 1..sat.highest_out + 1);
            new_elem.highest_out = sat.highest_out;
        } else {
            new_elem.highest_out = curr_succ.highest_out;
        };

        new_elem.current_tp = max(curr_succ.current_tp, new_elem.current_tp);
        new_elem.seq = max(new_elem.seq, max(curr_succ.seq, sat.seq));

        let insert_idx = pred_index.min(betas.len());
        betas.insert(insert_idx, new_elem);
        res
    }

    fn insert_handle_pred_a(betas: &mut Vec<PastSatA>, sat: PastSatA, index: usize) -> Vec<Range<usize>> {
        let pred = &mut betas[index];
        let mut res = Vec::with_capacity(2);

        if sat.lowest_out < pred.lowest_out {
            res.push(sat.lowest_out..pred.lowest_out);
            pred.lowest_out = sat.lowest_out;
        }

        pred.current_tp = max(pred.current_tp, sat.current_tp);
        pred.seq = max(pred.seq, sat.seq);

        if pred.highest_out < sat.highest_out {
            res.push(pred.highest_out + 1..sat.highest_out + 1);
            pred.highest_out = sat.highest_out
        }

        res
    }

    fn insert_handle_succ_a(betas: &mut Vec<PastSatA>, sat: PastSatA, index: usize) -> Vec<Range<usize>> {
        let mut ranges = Vec::new();
        let mut succ = betas[index].clone();

        if sat.lowest_out < succ.lowest_out {
            ranges.push(sat.lowest_out..succ.lowest_out);
            succ.lowest_out = sat.lowest_out;
        }

        for next_succ in remove_loop_past_generic(betas, index + 1, sat.highest_out).0 {
            ranges.push(succ.highest_out + 1..next_succ.lowest_out);
            succ.current_tp = next_succ.current_tp;
            succ.seq = max(succ.seq, next_succ.seq);
            succ.highest_out = next_succ.highest_out;
        }

        succ.seq = max(succ.seq, sat.seq);

        if succ.current_tp < sat.current_tp {
            ranges.push(succ.highest_out + 1..sat.highest_out + 1);
            succ.current_tp = sat.current_tp;
            succ.highest_out = sat.highest_out;
        }

        if succ.highest_out < sat.highest_out {
            ranges.push(succ.highest_out + 1..sat.highest_out + 1);
            succ.highest_out = sat.highest_out;
        }

        succ.prev_tp = min(succ.prev_tp, sat.prev_tp);
        betas[index] = succ;
        ranges
    }
}

/// UNTIL and NOT UNTIL (`overlap_free_partial_sequences/`): the loops of
/// `future_shared_functions.rs` and `future_until/variant_0_b.rs`, the insert
/// handlers of `future_shared_functions.rs` and the grouping pass of
/// `shared_logic.rs`.
pub mod until {
    use super::*;
    use crate::operators::data_structures::overlap_free_partial_sequences::types::{FutureSat0, FutureSatA};
    use super::once::CompressedUpdateVariantab::{Compressed, Uncompressed};

    /// `perform_alpha_merge_updates_0`, the alpha loop of UNTIL `[0, b]` and
    /// `[0, *)`.
    pub fn perform_alpha_merge_updates_0(sats: &mut Vec<FutureSat0>, pending_updates: Vec<(usize, usize)>) -> Vec<Range<usize>> {
        if pending_updates.is_empty() {
            return vec![];
        }

        let number_of_updates = pending_updates.len() - 1;
        let mut update_counter = 0;

        let mut off_set = 0usize;
        let mut results = Vec::new();

        while number_of_updates >= update_counter {
            let (beta_index, new_lowest) = pending_updates[update_counter];
            let adjusted_beta_index = beta_index.saturating_sub(off_set);

            let (remove_stack, new_off_set, new_update_counter) =
                remove_loop_future_generic(sats, adjusted_beta_index, new_lowest);
            off_set += new_off_set;
            update_counter += new_update_counter;

            let new_ind = beta_index.saturating_sub(off_set);
            let new_beta = &mut sats[new_ind];

            for next_pred in remove_stack.into_iter().rev() {
                results.push(next_pred.highest_out + 1..new_beta.lowest_out);
                new_beta.lowest_out = next_pred.lowest_out;
                new_beta.tp = min(next_pred.tp, new_beta.tp);
                new_beta.seq = next_pred.seq;
            }

            if new_lowest < new_beta.lowest_out {
                results.push(new_lowest..new_beta.lowest_out);
                new_beta.lowest_out = new_lowest;
            }
        }

        results
    }

    /// `future_until/variant_0_b.rs::update_time_sats`'s loop.
    pub fn until_time_0_b(sats: &mut Vec<FutureSat0>, pending_updates: Vec<(usize, usize)>) -> Vec<Range<usize>> {
        if pending_updates.is_empty() {
            return vec![];
        }

        let number_of_updates = pending_updates.len() - 1;
        let mut update_counter = 0;

        let mut off_set = 0usize;
        let mut results = Vec::new();

        while number_of_updates >= update_counter {
            let (beta_index, new_lowest) = pending_updates[update_counter];
            let adjusted_beta_index = beta_index.saturating_sub(off_set);

            let (remove_stack, new_off_set, new_update_counter) =
                remove_loop_future_generic(sats, adjusted_beta_index, new_lowest);
            off_set += new_off_set;
            update_counter += new_update_counter;

            let new_ind = beta_index.saturating_sub(off_set);
            let new_beta = &mut sats[new_ind];

            for next_pred in remove_stack.into_iter().rev() {
                results.push(next_pred.highest_out + 1..new_beta.lowest_out);
                new_beta.tp = std::cmp::min(next_pred.tp, new_beta.tp);
                new_beta.lowest_out = next_pred.lowest_out;
                new_beta.seq = next_pred.seq;
            }

            if new_lowest < new_beta.lowest_out {
                results.push(new_lowest..new_beta.lowest_out);
                new_beta.lowest_out = new_lowest;
            }
        }
        results
    }

    /// `perform_time_updates_a`, the time loop of UNTIL `[a, b]` and
    /// `[a, *)`; `perform_alpha_updates_a`, their alpha loop, was the same.
    pub fn perform_time_updates_a(sats: &mut Vec<FutureSatA>, pending_updates: Vec<(usize, Range<usize>)>) -> Vec<Range<usize>> {
        let number_of_updates = pending_updates.len() - 1;
        let mut update_counter = 0;

        let mut off_set = 0usize;
        let mut results = Vec::new();

        while number_of_updates >= update_counter {
            let (beta_index, range) = pending_updates[update_counter].clone();
            let new_lowest = range.start;
            let new_highest = range.end;
            let adjusted_beta_index = beta_index.saturating_sub(off_set);

            let (remove_stack, new_off_set, new_update_counter) =
                remove_loop_future_generic(sats, adjusted_beta_index, new_lowest);
            off_set += new_off_set;
            update_counter += new_update_counter;

            let new_ind = beta_index.saturating_sub(off_set);
            let new_beta = &mut sats[new_ind];

            if new_beta.highest_out < new_highest {
                results.push(new_beta.highest_out + 1..new_highest + 1);
                new_beta.highest_out = new_highest;
            }

            for next_pred in remove_stack.into_iter().rev() {
                results.push(next_pred.highest_out + 1..new_beta.lowest_out);
                new_beta.lowest_out = next_pred.lowest_out;
                new_beta.prev_tp = min(next_pred.prev_tp, new_beta.prev_tp);
                new_beta.seq = next_pred.seq;
            }

            if new_lowest < new_beta.lowest_out {
                results.push(new_lowest..new_beta.lowest_out);
                new_beta.lowest_out = new_lowest;
            }
        }
        results
    }

    /// `update_loop_neg_0`, NOT UNTIL `[0, *)` and `[0, b]`, with the
    /// payload already reduced to the new first output.
    pub fn update_loop_neg_0(sats: &mut Vec<FutureSat0>, updates: Vec<(usize, usize)>) -> Vec<Range<usize>> {
        if updates.is_empty() {
            return vec![];
        }

        let number_of_updates = updates.len() - 1;
        let mut update_counter = 0;

        let mut off_set = 0usize;
        let mut results = Vec::new();

        while number_of_updates >= update_counter {
            let (beta_index, new_lowest) = updates[update_counter].clone();

            let adjusted_beta_index = beta_index.saturating_sub(off_set);
            let (remove_stack, new_off_set, new_update_counter) =
                remove_loop_future_generic(sats, adjusted_beta_index, new_lowest);
            off_set += new_off_set;
            update_counter += new_update_counter;

            let new_ind = beta_index.saturating_sub(off_set);
            let new_beta = &mut sats[new_ind];

            for next_pred in remove_stack.into_iter().rev() {
                results.push(next_pred.highest_out + 1..new_beta.lowest_out);
                new_beta.lowest_out = next_pred.lowest_out;
                new_beta.tp = min(next_pred.tp, new_beta.tp);
            }

            if new_lowest < new_beta.lowest_out {
                results.push(new_lowest..new_beta.lowest_out);
                new_beta.lowest_out = new_lowest;
            }
        }
        results
    }

    /// `update_loop_neg_a`, NOT UNTIL `[a, *)` and `[a, b]`.
    pub fn update_loop_neg_a(sats: &mut Vec<FutureSatA>, pending_updates: Vec<(usize, usize, usize)>) -> Vec<Range<usize>> {
        if pending_updates.is_empty() {
            return vec![];
        }

        let number_of_updates = pending_updates.len() - 1;
        let mut update_counter = 0;

        let mut off_set = 0usize;
        let mut results = Vec::new();

        while number_of_updates >= update_counter {
            let (beta_index, new_lowest, new_highest) = pending_updates[update_counter].clone();
            let adjusted_beta_index = beta_index.saturating_sub(off_set);

            let (remove_stack, new_off_set, new_update_counter) =
                remove_loop_future_generic(sats, adjusted_beta_index, new_lowest);
            off_set += new_off_set;
            update_counter += new_update_counter;

            let new_ind = beta_index.saturating_sub(off_set);
            let new_beta = &mut sats[new_ind];

            if new_beta.highest_out < new_highest {
                results.push(new_beta.highest_out + 1..new_highest + 1);
                new_beta.highest_out = new_highest;
            }

            for next_pred in remove_stack.into_iter().rev() {
                results.push(next_pred.highest_out + 1..new_beta.lowest_out);
                new_beta.lowest_out = next_pred.lowest_out;
                new_beta.prev_tp = min(next_pred.prev_tp, new_beta.prev_tp);
            }

            if new_lowest < new_beta.lowest_out {
                results.push(new_lowest..new_beta.lowest_out);
                new_beta.lowest_out = new_lowest;
            }
        }
        results
    }

    pub fn compressed_updates_future_ab(
        pending_updates_raw: Vec<(usize, usize, usize)>,
        satisfactions: &mut Vec<FutureSatA>,
    ) -> (Vec<(usize, Range<usize>)>, Vec<Range<usize>>) {
        let mut off_set_decompressed = 0usize;
        let pending_updates_decompress = super::since::collect_compressed_intervals_ab(pending_updates_raw);
        let mut pending_updates = Vec::with_capacity(pending_updates_decompress.len());
        let mut decompression_results = Vec::new();

        for ind in 0..pending_updates_decompress.len() {
            if let Compressed(indices, new_highest) = pending_updates_decompress[ind].clone() {
                let final_ind = indices.start.saturating_sub(off_set_decompressed);
                let count = indices.end - indices.start;
                let remove_stack: Vec<_> = satisfactions.drain(final_ind..final_ind + count).collect();
                off_set_decompressed += count;

                let succ_opt = satisfactions.get_mut(final_ind);
                if let Some(succ) = succ_opt {
                    let mut first = remove_stack[0].clone();
                    for sat in remove_stack.iter().skip(1) {
                        decompression_results.push(first.highest_out + 1..sat.lowest_out);
                        first.current_tp = sat.current_tp;
                        first.highest_out = sat.highest_out;
                    }

                    decompression_results.push(first.highest_out + 1..succ.lowest_out);
                    succ.prev_tp = first.prev_tp;
                    succ.lowest_out = first.lowest_out;
                    succ.seq = first.seq;

                    pending_updates.push((final_ind, new_highest));
                }
            } else {
                if let Uncompressed(index, new_highest) = pending_updates_decompress[ind].clone() {
                    pending_updates.push((index.saturating_sub(off_set_decompressed), new_highest));
                }
            }
        }

        (pending_updates, decompression_results)
    }

    /// `insert_into_satisfactions`, UNTIL and NOT UNTIL `[0, ·]`.
    pub fn insert_into_satisfactions(betas: &mut Vec<FutureSat0>, sat: FutureSat0) -> Vec<Range<usize>> {
        let (opt_pred, opt_succ) = neighbours(betas, sat.tp);

        let pred_overlap = opt_pred.map_or(false, |pred_idx| overlaps_or_adjacent(betas[pred_idx].highest_out, sat.lowest_out));

        let succ_overlap = opt_succ.map_or(false, |succ_idx| overlaps_or_adjacent(sat.highest_out, betas[succ_idx].lowest_out));

        if !pred_overlap && !succ_overlap {
            let index = if betas.is_empty() { 0 } else { opt_succ.unwrap_or_else(|| opt_pred.unwrap() + 1) };
            let res = vec![sat.lowest_out..sat.highest_out + 1];
            betas.insert(index, sat);
            res
        } else if pred_overlap && !succ_overlap {
            insert_handle_pred(betas, sat, opt_pred.unwrap())
        } else if !pred_overlap && succ_overlap {
            insert_handle_succ(betas, sat, opt_succ.unwrap())
        } else {
            insert_handle_pred_succ(betas, sat, opt_pred.unwrap(), opt_succ.unwrap())
        }
    }

    fn insert_handle_pred(betas: &mut Vec<FutureSat0>, sat: FutureSat0, index: usize) -> Vec<Range<usize>> {
        let mut range = Vec::new();
        let mut offset: usize = 0;

        let (remove_stack, tmp_offset, _) = remove_loop_future_generic(betas, index, sat.lowest_out);
        offset += tmp_offset;

        let pred = &mut betas[index - offset];
        for prev_next in remove_stack.iter().rev() {
            range.push(prev_next.highest_out + 1..pred.lowest_out);
            pred.lowest_out = prev_next.lowest_out;
            pred.seq = prev_next.seq;
            pred.tp = prev_next.tp;
        }

        if pred.highest_out < sat.highest_out {
            range.push(pred.highest_out + 1..sat.highest_out + 1);
            pred.highest_out = sat.highest_out;
        }

        if sat.lowest_out < pred.lowest_out {
            range.push(sat.lowest_out..pred.lowest_out);
            pred.lowest_out = sat.lowest_out;
            pred.seq = sat.seq;
        }

        pred.tp = min(pred.tp, sat.tp);
        range
    }

    fn insert_handle_succ(betas: &mut Vec<FutureSat0>, sat: FutureSat0, index: usize) -> Vec<Range<usize>> {
        let succ = &mut betas[index];
        let mut ranges = Vec::new();
        if sat.lowest_out < succ.lowest_out {
            ranges.push(sat.lowest_out..succ.lowest_out);
            succ.lowest_out = sat.lowest_out;
            succ.seq = sat.seq;
        }
        succ.tp = min(succ.tp, sat.tp);
        ranges
    }

    fn insert_handle_pred_succ(betas: &mut Vec<FutureSat0>, sat: FutureSat0, pred_index: usize, succ_index: usize) -> Vec<Range<usize>> {
        let mut new_elem = betas.remove(succ_index);
        let mut res = Vec::new();

        let (remove_stack, offset, _) = remove_loop_future_generic(betas, pred_index + 1, sat.lowest_out);
        for prev_next in remove_stack.iter().rev() {
            res.push(prev_next.highest_out + 1..new_elem.lowest_out);
            new_elem.lowest_out = prev_next.lowest_out;
            new_elem.seq = prev_next.seq;
            new_elem.tp = prev_next.tp;
        }

        if sat.lowest_out < new_elem.lowest_out {
            res.push(sat.lowest_out..new_elem.lowest_out);
            new_elem.lowest_out = sat.lowest_out;
            new_elem.seq = sat.seq;
        }

        let insert_idx = pred_index.saturating_sub(offset.saturating_sub(1)).min(betas.len());
        betas.insert(insert_idx, new_elem);
        res
    }

    /// `insert_into_satisfactions_a`, UNTIL and NOT UNTIL `[a, ·]`.
    pub fn insert_into_satisfactions_a(betas: &mut Vec<FutureSatA>, sat: FutureSatA) -> Vec<Range<usize>> {
        let (opt_pred, opt_succ) = neighbours(betas, sat.current_tp);

        let pred_overlap = opt_pred.map_or(false, |pred_idx| overlaps_or_adjacent(betas[pred_idx].highest_out, sat.lowest_out));

        let succ_overlap = opt_succ.map_or(false, |succ_idx| overlaps_or_adjacent(sat.highest_out, betas[succ_idx].lowest_out));

        if !pred_overlap && !succ_overlap {
            let index = if betas.is_empty() { 0 } else { opt_succ.unwrap_or_else(|| opt_pred.unwrap() + 1) };
            let res = vec![sat.lowest_out..sat.highest_out + 1];
            betas.insert(index, sat);
            res
        } else if pred_overlap && !succ_overlap {
            insert_handle_pred_a(betas, sat, opt_pred.unwrap())
        } else if !pred_overlap && succ_overlap {
            insert_handle_succ_a(betas, sat, opt_succ.unwrap())
        } else {
            insert_handle_pred_succ_a(betas, sat, opt_pred.unwrap(), opt_succ.unwrap())
        }
    }

    fn insert_handle_pred_a(betas: &mut Vec<FutureSatA>, sat: FutureSatA, index: usize) -> Vec<Range<usize>> {
        let mut range = Vec::new();
        let mut offset: usize = 0;

        let (remove_stack, tmp_offset, _) = remove_loop_future_generic(betas, index, sat.lowest_out);
        offset += tmp_offset;

        let pred = &mut betas[index - offset];
        for prev_next in remove_stack.iter().rev() {
            range.push(prev_next.highest_out + 1..pred.lowest_out);
            pred.lowest_out = prev_next.lowest_out;
            pred.seq = prev_next.seq;
            pred.prev_tp = prev_next.prev_tp;
        }

        if pred.highest_out < sat.highest_out {
            range.push(pred.highest_out + 1..sat.highest_out + 1);
            pred.highest_out = sat.highest_out;
        }

        if sat.lowest_out < pred.lowest_out {
            range.push(sat.lowest_out..pred.lowest_out);
            pred.lowest_out = sat.lowest_out;
            pred.seq = sat.seq;
        }

        pred.prev_tp = min(pred.prev_tp, sat.prev_tp);
        pred.current_tp = max(pred.current_tp, sat.current_tp);
        range
    }

    fn insert_handle_succ_a(betas: &mut Vec<FutureSatA>, sat: FutureSatA, index: usize) -> Vec<Range<usize>> {
        let succ = &mut betas[index];
        let mut ranges = Vec::new();
        if sat.lowest_out < succ.lowest_out {
            ranges.push(sat.lowest_out..succ.lowest_out);
            succ.lowest_out = sat.lowest_out;
            succ.seq = sat.seq;
        }
        succ.prev_tp = min(succ.prev_tp, sat.prev_tp);
        ranges
    }

    fn insert_handle_pred_succ_a(betas: &mut Vec<FutureSatA>, sat: FutureSatA, pred_index: usize, succ_index: usize) -> Vec<Range<usize>> {
        let mut new_elem = betas.remove(succ_index);
        let mut res = Vec::new();

        let (remove_stack, offset, _) = remove_loop_future_generic(betas, pred_index + 1, sat.lowest_out);
        for prev_next in remove_stack.iter().rev() {
            res.push(prev_next.highest_out + 1..new_elem.lowest_out);
            new_elem.lowest_out = prev_next.lowest_out;
            new_elem.seq = prev_next.seq;
            new_elem.prev_tp = prev_next.prev_tp;
        }

        if sat.lowest_out < new_elem.lowest_out {
            res.push(sat.lowest_out..new_elem.lowest_out);
            new_elem.lowest_out = sat.lowest_out;
            new_elem.seq = sat.seq;
        }

        let insert_idx = pred_index.saturating_sub(offset.saturating_sub(1)).min(betas.len());
        betas.insert(insert_idx, new_elem);
        res
    }
}
