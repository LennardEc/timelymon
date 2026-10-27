//! The hand-written searches the record module replaced, frozen as they were
//! at bfb14aeb, and the record module's band over record lists, frozen as it
//! was before it read lists of groups. Oracles only: the tests below compare
//! [`super::record`] against them on every small list in canonical form.
//!
//! The EVENTUALLY copies of the ONCE searches (`future_eventually/
//! shared_functionalities.rs`) were byte-identical to the ONCE ones and are
//! frozen once.

/// ONCE and EVENTUALLY (`overlap_free_sequences/{types.rs, shared_logic.rs,
/// past_once/shared_functionalities.rs}`).
pub(super) mod once {
    use crate::operators::data_structures::overlap_free_sequences::past_once::shared_functionalities::band_rejects;
    use crate::operators::data_structures::overlap_free_sequences::types::{
        FutureSat0, FutureSatA, PastSat0, PastSatA,
    };
    use std::cmp::Ordering;

    /// The search part of the removed `SatBoundsCommon`.
    pub trait SatBoundsCommon: Clone {
        fn compare_tp(&self, tp: usize) -> i8;
        fn is_succ_of(&self, tp: usize) -> bool;
        fn matches_lower(&self, lower: usize) -> bool;
        fn matches_upper(&self, upper: usize) -> bool;
        fn use_binary_search_range() -> bool;
    }

    impl SatBoundsCommon for FutureSat0 {
        fn compare_tp(&self, tp: usize) -> i8 {
            if tp > self.tp {
                1
            } else if tp < self.tp {
                -1
            } else {
                0
            }
        }
        fn is_succ_of(&self, tp: usize) -> bool {
            self.lowest > tp
        }
        fn matches_lower(&self, lower: usize) -> bool {
            self.tp >= lower
        }
        fn matches_upper(&self, upper: usize) -> bool {
            upper >= self.tp
        }
        fn use_binary_search_range() -> bool {
            true
        }
    }

    impl SatBoundsCommon for PastSat0 {
        fn compare_tp(&self, tp: usize) -> i8 {
            if tp > self.tp {
                1
            } else if tp < self.tp {
                -1
            } else {
                0
            }
        }
        fn is_succ_of(&self, tp: usize) -> bool {
            self.lowest > tp
        }
        fn matches_lower(&self, lower: usize) -> bool {
            self.tp >= lower
        }
        fn matches_upper(&self, upper: usize) -> bool {
            upper >= self.tp
        }
        fn use_binary_search_range() -> bool {
            true
        }
    }

    impl SatBoundsCommon for FutureSatA {
        fn compare_tp(&self, tp: usize) -> i8 {
            if tp > self.highest_tp {
                1
            } else if tp < self.lowest_tp {
                -1
            } else {
                0
            }
        }
        fn is_succ_of(&self, tp: usize) -> bool {
            self.highest_tp > tp
        }
        fn matches_lower(&self, lower: usize) -> bool {
            self.lowest_tp >= lower || self.highest_tp >= lower
        }
        fn matches_upper(&self, upper: usize) -> bool {
            upper >= self.highest_tp || upper >= self.lowest_tp
        }
        fn use_binary_search_range() -> bool {
            false
        }
    }

    impl SatBoundsCommon for PastSatA {
        fn compare_tp(&self, tp: usize) -> i8 {
            if tp > self.highest_tp {
                1
            } else if tp < self.lowest_tp {
                -1
            } else {
                0
            }
        }
        fn is_succ_of(&self, tp: usize) -> bool {
            self.highest_tp > tp
        }
        fn matches_lower(&self, lower: usize) -> bool {
            self.lowest_tp >= lower || self.highest_tp >= lower
        }
        fn matches_upper(&self, upper: usize) -> bool {
            upper >= self.highest_tp || upper >= self.lowest_tp
        }
        fn use_binary_search_range() -> bool {
            false
        }
    }

    pub fn range_generic<T: SatBoundsCommon>(
        lower: usize,
        upper: usize,
        betas: &Vec<T>,
        min_opt: Option<usize>,
        max_opt: Option<usize>,
    ) -> (Option<usize>, Option<usize>) {
        if band_rejects(betas, min_opt, max_opt, lower, upper) {
            return (None, None);
        }

        if T::use_binary_search_range() {
            let lower_index = match betas.binary_search_by(|x| {
                if !x.matches_lower(lower) {
                    Ordering::Less
                } else {
                    Ordering::Greater
                }
            }) {
                Ok(idx) | Err(idx) => idx,
            };
            let upper_index = match betas.binary_search_by(|x| {
                if x.matches_upper(upper) {
                    Ordering::Less
                } else {
                    Ordering::Greater
                }
            }) {
                Ok(idx) | Err(idx) => idx,
            };

            if lower_index >= betas.len() || lower_index > upper_index {
                (None, None)
            } else if lower_index == upper_index {
                (Some(lower_index), Some(upper_index))
            } else {
                (Some(lower_index), Some(upper_index - 1))
            }
        } else {
            let first_lower = betas.partition_point(|x| !x.matches_lower(lower));
            let upper_true = betas.partition_point(|x| x.matches_upper(upper));

            let lower_ind_opt = (first_lower < betas.len()).then_some(first_lower);
            let upper_ind_opt = upper_true.checked_sub(1);

            match (lower_ind_opt, upper_ind_opt) {
                (None, None) => (None, None),
                (None, x) | (x, None) => (x, x),
                (Some(l), Some(u)) if l >= betas.len() || l > u => (None, None),
                (l, u) => (l, u),
            }
        }
    }

    pub fn find_neighbours_generic<T: SatBoundsCommon>(
        v: &Vec<T>,
        tp: usize,
    ) -> (Option<usize>, Option<usize>) {
        if v.is_empty() {
            (None, None)
        } else if v.len() == 1 {
            if v[0].is_succ_of(tp) {
                (None, Some(0))
            } else {
                (Some(0), None)
            }
        } else {
            match find_index_generic(v, tp) {
                None => (Some(v.len() - 1), None),
                Some(0) => (None, Some(0)),
                Some(ind) if ind == v.len() => (Some(ind - 1), None),
                Some(ind) => (Some(ind - 1), Some(ind)),
            }
        }
    }

    #[inline]
    pub fn find_index_generic<T: SatBoundsCommon>(v: &Vec<T>, k: usize) -> Option<usize> {
        let mut start = 0i64;
        let mut end = (v.len() - 1) as i64;

        while start <= end {
            let mid = (start + end) / 2;
            if mid < 0 {
                return None;
            }

            match v[mid as usize].compare_tp(k) {
                0 => return Some(mid as usize),
                1 => start = mid + 1,
                _ => end = mid - 1,
            }
        }
        Some((end + 1) as usize)
    }
}

/// PREVIOUS (`past_prev/shared_functionalities.rs`) and NEXT
/// (`future_next/shared_functionalities.rs`): the same search over two types.
pub(super) mod prev_next {
    use crate::operators::data_structures::overlap_free_sequences::future_eventually::overlap_free_sequence::NextSatisfactionsGeneral;
    use crate::operators::data_structures::overlap_free_sequences::past_once::overlap_free_sequence::PrevSatisfactionsGeneral;
    use crate::operators::data_structures::overlap_free_sequences::types::{NextSat, PrevSatA};
    use std::ops::Range;

    // The two inserts, as they were (`past_prev/variant_general.rs`,
    // `future_next/variant_general.rs`), with the frozen searches below.

    pub fn insert_into_sats_prev(betas: &mut PrevSatisfactionsGeneral, tp: usize) -> Vec<Range<usize>> {
        let highest = tp + 1;
        if betas.satisfactions.is_empty() {
            betas.satisfactions.push(PrevSatA::new((tp, highest)));
            return vec![highest..highest + 1];
        }

        let (opt_pred, opt_succ) = find_neighbours_a_b(&betas.satisfactions, tp);
        let pred_overlap = if opt_pred.is_some() {
            let highest = betas.satisfactions.get(opt_pred.unwrap()).unwrap().highest;
            highest == tp
        } else {
            false
        };

        let has_succ = opt_succ.is_some();
        let succ_overlap = if has_succ {
            let succ_tp = betas.satisfactions.get(opt_succ.unwrap()).unwrap().tp;
            highest == succ_tp
        } else {
            false
        };

        if !pred_overlap && !succ_overlap {
            let index = if has_succ {
                opt_succ.unwrap()
            } else {
                opt_pred.unwrap() + 1
            };
            betas
                .satisfactions
                .insert(index, PrevSatA::new((tp, highest)));
            vec![highest..highest + 1]
        } else if pred_overlap && !succ_overlap {
            let pred = betas.satisfactions.get_mut(opt_pred.unwrap()).unwrap();
            let range = pred.highest + 1..highest + 1;
            pred.highest = highest;
            vec![range]
        } else if !pred_overlap && succ_overlap {
            let succ = betas.satisfactions.get_mut(opt_succ.unwrap()).unwrap();
            succ.tp = tp;
            vec![highest..highest + 1]
        } else {
            let succ = betas.satisfactions.remove(opt_succ.unwrap());
            let pred = betas.satisfactions.get_mut(opt_pred.unwrap()).unwrap();
            pred.highest = succ.highest;
            vec![highest..highest + 1]
        }
    }

    pub fn insert_into_sats_next(betas: &mut NextSatisfactionsGeneral, tp: usize) -> Vec<Range<usize>> {
        let lowest = tp - 1;
        if betas.satisfactions.is_empty() {
            betas.satisfactions.push(NextSat::new((tp, lowest)));
            return vec![lowest..tp];
        }

        let (opt_pred, opt_succ) = find_neighbours(&betas.satisfactions, tp);
        let pred_overlap = if opt_pred.is_some() {
            let highest = betas.satisfactions.get(opt_pred.unwrap()).unwrap().tp;
            highest == lowest
        } else {
            false
        };

        let has_succ = opt_succ.is_some();
        let succ_overlap = if has_succ {
            let lowest = betas.satisfactions.get(opt_succ.unwrap()).unwrap().lowest;
            tp == lowest
        } else {
            false
        };

        if !pred_overlap && !succ_overlap {
            // trivial insert no overlap
            let index = if has_succ {
                opt_succ.unwrap()
            } else {
                opt_pred.unwrap() + 1
            };
            betas
                .satisfactions
                .insert(index, NextSat::new((tp, lowest)));
            vec![lowest..tp]
        } else if pred_overlap && !succ_overlap {
            let pred = &mut betas.satisfactions[opt_pred.unwrap()];
            let range = pred.tp..tp;
            pred.tp = tp;
            vec![range]
        } else if !pred_overlap && succ_overlap {
            let succ = &mut betas.satisfactions[opt_succ.unwrap()];
            succ.lowest = lowest;
            vec![lowest..tp]
        } else {
            let succ = betas.satisfactions.remove(opt_succ.unwrap());
            let pred = &mut betas.satisfactions[opt_pred.unwrap()];
            pred.tp = succ.tp;
            vec![lowest..tp]
        }
    }


    pub fn find_neighbours_a_b(v: &Vec<PrevSatA>, tp: usize) -> (Option<usize>, Option<usize>) {
        if v.len() == 1 {
            // only one element decide if its the pred or succ of tp
            if v[0].tp > tp {
                (None, Some(0))
            } else {
                (Some(0), None)
            }
        } else {
            let index = find_index_sata(v, tp);
            if index.is_none() {
                (Some(v.len() - 1), None)
            } else {
                let ind = index.unwrap();
                if ind == 0 {
                    (None, Some(ind))
                } else if ind == v.len() {
                    (Some(ind - 1), None)
                } else {
                    (Some(ind - 1), Some(ind))
                }
            }
        }
    }

    fn find_index_sata(tmp: &Vec<PrevSatA>, k: usize) -> Option<usize> {
        let mut start = 0i64;
        let mut end = (tmp.len() - 1) as i64;
        // Traverse the search space
        while start <= end {
            let mid = (start + end) / 2;
            // If k is found
            if mid < 0 {
                return None;
            }

            let comp = compare_sata(&tmp[mid as usize], k);

            if comp == 0 {
                return Some(mid as usize);
            } else if comp == 1 {
                start = mid + 1;
            } else {
                end = mid - 1;
            }
        }
        return Some((end + 1) as usize);
    }

    fn compare_sata(tup: &PrevSatA, time_point: usize) -> i8 {
        let tup_tp = tup.tp;
        if time_point > tup_tp {
            1
        } else if time_point < tup_tp {
            -1
        } else {
            0
        }
    }

    pub fn find_neighbours(v: &Vec<NextSat>, tp: usize) -> (Option<usize>, Option<usize>) {
        if v.len() == 1 {
            // only one element decide if its the pred or succ of tp
            if v[0].tp > tp {
                (None, Some(0))
            } else {
                (Some(0), None)
            }
        } else {
            let index = find_index_sat0(v, tp);
            if index.is_none() {
                (Some(v.len() - 1), None)
            } else {
                let ind = index.unwrap();
                if ind == 0 {
                    (None, Some(ind))
                } else if ind == v.len() {
                    (Some(ind - 1), None)
                } else {
                    (Some(ind - 1), Some(ind))
                }
            }
        }
    }

    pub fn find_index_sat0(tmp: &Vec<NextSat>, k: usize) -> Option<usize> {
        let mut start = 0i64;
        let mut end = (tmp.len() - 1) as i64;
        // Traverse the search space
        while start <= end {
            let mid = (start + end) / 2;
            // If k is found
            if mid < 0 {
                return None;
            }

            let comp = compare_sat0(&tmp[mid as usize], k);

            if comp == 0 {
                return Some(mid as usize);
            } else if comp == 1 {
                start = mid + 1;
            } else {
                end = mid - 1;
            }
        }
        return Some((end + 1) as usize);
    }

    fn compare_sat0(tup: &NextSat, time_point: usize) -> i8 {
        let tup_tp = tup.tp;
        if time_point > tup_tp {
            1
        } else if time_point < tup_tp {
            -1
        } else {
            0
        }
    }
}

/// SINCE and NOT SINCE (`overlap_free_partial_sequences/
/// {past_shared_functions.rs, past_shared_types.rs}`).
pub(super) mod since {
    use crate::operators::data_structures::overlap_free_partial_sequences::types::{PastSat0, PastSatA, PastSeqA};
    use crate::types::Intervals;

    pub fn find_neighbours_sat_0(v: &Vec<PastSat0>, tp: usize) -> (Option<usize>, Option<usize>) {
        if v.is_empty() {
            (None, None)
        } else if v.len() == 1 {
            if compare_sat_0(&v[0], tp) == 1 {
                (Some(0), None)
            } else {
                (None, Some(0))
            }
        } else {
            let index = find_index_sat_0(v, tp);
            if index.is_none() {
                (Some(v.len() - 1), None)
            } else {
                let ind = index.unwrap();
                if ind == 0 {
                    (None, Some(ind))
                } else if ind == v.len() {
                    (Some(ind - 1), None)
                } else {
                    (Some(ind - 1), Some(ind))
                }
            }
        }
    }

    pub fn find_index_sat_0(tmp: &Vec<PastSat0>, k: usize) -> Option<usize> {
        let mut start = 0i64;
        let mut end = (tmp.len() - 1) as i64;
        while start <= end {
            let mid = (start + end) / 2;
            if mid < 0 {
                return None;
            }

            let comp = compare_sat_0(&tmp[mid as usize], k);
            if comp == 0 {
                return Some(mid as usize);
            } else if comp == 1 {
                start = mid + 1;
            } else {
                end = mid - 1;
            }
        }
        Some((end + 1) as usize)
    }

    #[inline]
    fn compare_sat_0(tup: &PastSat0, time_point: usize) -> i8 {
        if time_point > tup.tp {
            1
        } else if time_point < tup.lowest_out {
            -1
        } else {
            0
        }
    }

    pub fn find_neighbours_sat_a(v: &Vec<PastSatA>, tp: usize) -> (Option<usize>, Option<usize>) {
        if v.is_empty() {
            (None, None)
        } else if v.len() == 1 {
            if compare_sat_a(&v[0], tp) == 1 {
                (Some(0), None)
            } else {
                (None, Some(0))
            }
        } else {
            let index = find_index_sat_a(v, tp);
            if index.is_none() {
                (Some(v.len() - 1), None)
            } else {
                let ind = index.unwrap();
                if ind == 0 {
                    (None, Some(ind))
                } else if ind == v.len() {
                    (Some(ind - 1), None)
                } else {
                    (Some(ind - 1), Some(ind))
                }
            }
        }
    }

    pub fn find_index_sat_a(tmp: &Vec<PastSatA>, k: usize) -> Option<usize> {
        let mut start = 0i64;
        let mut end = (tmp.len() - 1) as i64;
        while start <= end {
            let mid = (start + end) / 2;
            if mid < 0 {
                return None;
            }
            let comp = compare_sat_a(&tmp[mid as usize], k);
            if comp == 0 {
                return Some(mid as usize);
            } else if comp == 1 {
                start = mid + 1;
            } else {
                end = mid - 1;
            }
        }
        Some((end + 1) as usize)
    }

    fn compare_sat_a(tup: &PastSatA, time_point: usize) -> i8 {
        if time_point > tup.current_tp {
            1
        } else if time_point < tup.prev_tp {
            -1
        } else {
            0
        }
    }

    pub fn find_index_seq_a(tmp: &Vec<PastSeqA>, k: usize) -> Option<usize> {
        let mut start = 0i64;
        let mut end = (tmp.len() - 1) as i64;
        while start <= end {
            let mid = (start + end) / 2;
            if mid < 0 {
                return None;
            }
            let comp = compare_seq_a(&tmp[mid as usize], k);
            if comp == 0 {
                return Some(mid as usize);
            } else if comp == 1 {
                start = mid + 1;
            } else {
                end = mid - 1;
            }
        }
        Some((end + 1) as usize)
    }

    fn compare_seq_a(tup: &PastSeqA, time_point: usize) -> i8 {
        if time_point > tup.tp { 1 } else if time_point < tup.tp { -1 } else { 0 }
    }

    pub fn relevant_sats_0(sats: &[PastSat0], relevant_range: Intervals) -> Option<(usize, usize)> {
        if sats.is_empty() {
            return None;
        }
        let (lower, upper) = relevant_range.flatten();
        let last = sats.partition_point(|sat| sat.tp <= upper);
        let start = sats[..last].iter().position(|sat| sat.seq + 1 >= lower)?;
        let end = sats[..last].iter().rposition(|sat| sat.seq + 1 >= lower)?;
        Some((start, end))
    }

    pub fn relevant_seqs_a(sats: &[PastSeqA], relevant_range: Intervals) -> Option<(usize, usize)> {
        if sats.is_empty() {
            return None;
        }
        let (lower, upper) = relevant_range.flatten();
        let last = sats.partition_point(|sat| sat.tp <= upper);
        let start = sats[..last].iter().position(|sat| sat.seq + 1 >= lower)?;
        let end = sats[..last].iter().rposition(|sat| sat.seq + 1 >= lower)?;
        Some((start, end))
    }

    pub fn relevant_sats_inf(sats: &[PastSatA], relevant_range: Intervals) -> Option<(usize, usize)> {
        if sats.is_empty() {
            return None;
        }
        let lower = relevant_range.minimum_of();
        let mut lower_op = None;
        for (ind, p) in sats.iter().enumerate() {
            let connect_tp = p.current_tp >= lower || p.current_tp + 1 == lower;
            let connect_seq = p.seq >= lower || p.seq + 1 == lower;
            if connect_tp || connect_seq {
                lower_op = Some(ind);
                break;
            }
        }
        if let Some(l_id) = lower_op {
            Some((l_id, sats.len()))
        } else {
            None
        }
    }

    pub fn relevant_seqs_inf(sats: &[PastSeqA], relevant_range: Intervals) -> Option<(usize, usize)> {
        if sats.is_empty() {
            return None;
        }
        let lower = relevant_range.minimum_of();
        let mut lower_op = None;
        for (ind, p) in sats.iter().enumerate() {
            let connect_tp = p.tp >= lower || p.tp + 1 == lower;
            let connect_seq = p.seq >= lower || p.seq + 1 == lower;
            if connect_tp || connect_seq {
                lower_op = Some(ind);
                break;
            }
        }
        if let Some(l_id) = lower_op {
            Some((l_id, sats.len()))
        } else {
            None
        }
    }
}

/// UNTIL and NOT UNTIL (`overlap_free_partial_sequences/
/// {future_shared_functions.rs, future_shared_types.rs}`).
pub(super) mod until {
    use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::{
        _maximum, _minimum,
    };
    use crate::operators::data_structures::overlap_free_partial_sequences::types::{FutureSat0, FutureSatA, FutureSeqA};
    use crate::types::Intervals;

    pub fn find_neighbours_sat_0(v: &Vec<FutureSat0>, tp: usize) -> (Option<usize>, Option<usize>) {
        if v.is_empty() {
            (None, None)
        } else if v.len() == 1 {
            if compare_sat_0(&v[0], tp) == 1 {
                (Some(0), None)
            } else {
                (None, Some(0))
            }
        } else {
            let index = find_index_sat_0(v, tp);
            if index.is_none() {
                (Some(v.len() - 1), None)
            } else {
                let ind = index.unwrap();
                if ind == 0 {
                    (None, Some(ind))
                } else if ind == v.len() {
                    (Some(ind - 1), None)
                } else {
                    (Some(ind - 1), Some(ind))
                }
            }
        }
    }

    pub fn find_index_sat_0(tmp: &Vec<FutureSat0>, k: usize) -> Option<usize> {
        let mut start = 0i64;
        let mut end = (tmp.len() - 1) as i64;
        // Traverse the search space
        while start <= end {
            let mid = (start + end) / 2;
            // If k is found
            if mid < 0 {
                return None;
            }

            let comp = compare_sat_0(&tmp[mid as usize], k);

            if comp == 0 {
                return Some(mid as usize);
            } else if comp == 1 {
                start = mid + 1;
            } else {
                end = mid - 1;
            }
        }
        return Some((end + 1) as usize);
    }

    fn compare_sat_0(tup: &FutureSat0, time_point: usize) -> i8 {
        if time_point > tup.tp {
            1
        } else if time_point < tup.lowest_out {
            -1
        } else {
            0
        }
    }

    pub fn find_neighbours_sat_a(v: &Vec<FutureSatA>, tp: usize) -> (Option<usize>, Option<usize>) {
        if v.is_empty() {
            (None, None)
        } else if v.len() == 1 {
            if compare_sat_a(&v[0], tp) == 1 {
                (Some(0), None)
            } else {
                (None, Some(0))
            }
        } else {
            let index = find_index_sat_a(v, tp);
            if index.is_none() {
                (Some(v.len() - 1), None)
            } else {
                let ind = index.unwrap();
                if ind == 0 {
                    (None, Some(ind))
                } else if ind == v.len() {
                    (Some(ind - 1), None)
                } else {
                    (Some(ind - 1), Some(ind))
                }
            }
        }
    }

    pub fn find_index_sat_a(tmp: &Vec<FutureSatA>, k: usize) -> Option<usize> {
        let mut start = 0i64;
        let mut end = (tmp.len() - 1) as i64;
        // Traverse the search space
        while start <= end {
            let mid = (start + end) / 2;
            // If k is found
            if mid < 0 {
                return None;
            }

            let comp = compare_sat_a(&tmp[mid as usize], k);

            if comp == 0 {
                return Some(mid as usize);
            } else if comp == 1 {
                start = mid + 1;
            } else {
                end = mid - 1;
            }
        }
        return Some((end + 1) as usize);
    }

    fn compare_sat_a(tup: &FutureSatA, time_point: usize) -> i8 {
        if time_point > tup.current_tp {
            1
        } else if time_point < tup.prev_tp {
            -1
        } else {
            0
        }
    }

    pub fn find_index_seq_a(tmp: &Vec<FutureSeqA>, k: usize) -> Option<usize> {
        let mut start = 0i64;
        let mut end = (tmp.len() - 1) as i64;
        // Traverse the search space
        while start <= end {
            let mid = (start + end) / 2;
            // If k is found
            if mid < 0 {
                return None;
            }

            let comp = compare_seq_a(&tmp[mid as usize], k);

            if comp == 0 {
                return Some(mid as usize);
            } else if comp == 1 {
                start = mid + 1;
            } else {
                end = mid - 1;
            }
        }
        Some((end + 1) as usize)
    }

    fn compare_seq_a(tup: &FutureSeqA, time_point: usize) -> i8 {
        if time_point > tup.tp {
            1
        } else if time_point < tup.tp {
            -1
        } else {
            0
        }
    }

    pub fn relevant_sats_0(sats: &[FutureSat0], relevant_range: Intervals) -> Option<(usize, usize)> {
        if sats.is_empty() {
            return None;
        }
        let (lower, upper) = relevant_range.flatten();
        let first = sats.partition_point(|sat| sat.tp < lower);

        let mut start: Option<usize> = None;
        let mut end: Option<usize> = None;
        for (ind, sat) in sats.iter().enumerate().skip(first) {
            if upper + 1 < sat.seq {
                break;
            }
            if sat.tp < lower {
                continue;
            }
            _minimum(&mut start, ind);
            _maximum(&mut end, ind);
        }

        match (start, end) {
            (None, None) => None,
            (None, x) | (x, None) => x.map(|idx| (idx, idx)),
            (Some(l), Some(u)) => Some((l, u)),
        }
    }

    pub fn relevant_sats_a(sats: &[FutureSatA], intervals: Intervals) -> Option<(usize, usize)> {
        if sats.is_empty() {
            return None;
        }
        let (lower, upper) = intervals.flatten();
        let first = sats.partition_point(|sat| sat.current_tp < lower);

        let mut start: Option<usize> = None;
        let mut end: Option<usize> = None;
        for (ind, sat) in sats.iter().enumerate().skip(first) {
            if upper + 1 < sat.seq {
                break;
            }
            if sat.current_tp < lower {
                continue;
            }
            _minimum(&mut start, ind);
            _maximum(&mut end, ind);
        }
        match (start, end) {
            (None, None) => None,
            (None, x) | (x, None) => x.map(|idx| (idx, idx)),
            (Some(l), Some(u)) => Some((l, u)),
        }
    }

    pub fn relevant_seqs_a(sats: &[FutureSeqA], intervals: Intervals) -> Option<(usize, usize)> {
        if sats.is_empty() {
            return None;
        }
        let (lower, upper) = intervals.flatten();
        let upper_succ = upper + 1;
        let first = sats.partition_point(|sat| sat.tp < lower);

        let mut start: Option<usize> = None;
        let mut end: Option<usize> = None;
        for (ind, sat) in sats.iter().enumerate().skip(first) {
            if upper_succ < sat.seq {
                break;
            }
            if sat.tp < lower {
                continue;
            }
            _minimum(&mut start, ind);
            _maximum(&mut end, ind);
        }
        match (start, end) {
            (None, None) => None,
            (None, x) | (x, None) => x.map(|idx| (idx, idx)),
            (Some(l), Some(u)) => Some((l, u)),
        }
    }

    pub fn relevant_sats_inf(sats: &[FutureSatA], intervals: Intervals) -> Option<(usize, usize)> {
        if sats.is_empty() {
            return None;
        }
        let lower = intervals.minimum_of();
        let first = sats.partition_point(|p| p.current_tp + 1 < lower);
        if first < sats.len() {
            Some((first, sats.len()))
        } else {
            None
        }
    }

    pub fn relevant_seqs_inf(sats: &[FutureSeqA], intervals: Intervals) -> Option<(usize, usize)> {
        if sats.is_empty() {
            return None;
        }
        let lower = intervals.minimum_of();
        let first = sats.partition_point(|p| p.tp + 1 < lower);
        if first < sats.len() {
            Some((first, sats.len()))
        } else {
            None
        }
    }
}

/// The alpha runs of SINCE and UNTIL (`partial_sequence.rs`) and the NOT-alpha
/// runs of their negated forms (`anti_partial_sequence.rs`).
pub(super) mod alpha {
    use crate::operators::data_structures::overlap_free_partial_sequences::anti_partial_sequence::{
        compare as compare_anti, AntiIntervals,
    };
    use crate::operators::data_structures::overlap_free_partial_sequences::partial_sequence::compare;
    use crate::types::Intervals;
    use std::cmp::Ordering;

    pub fn find_index_neg(tmp: &[Intervals], k: usize) -> Option<usize> {
        if tmp.is_empty() {
            return None;
        }

        let mut start = 0usize;
        let mut end = tmp.len();

        while start < end {
            let mid = start + (end - start) / 2;
            match compare(&tmp[mid], k) {
                Ordering::Equal => return Some(mid),
                Ordering::Less => start = mid + 1,
                Ordering::Greater => end = mid,
            }
        }
        Some(start)
    }

    pub fn find_index_neg_anti(tmp: &Vec<AntiIntervals>, k: usize) -> Option<usize> {
        if tmp.len() == 1 {
            return Some(0);
        }
        let mut start = 0i64;
        let mut end = (tmp.len() - 1) as i64;
        // Traverse the search space
        while start <= end {
            let mid = (start + end) / 2;
            if mid < 0 {
                return None;
            }

            let comp = compare_anti(&tmp[mid as usize], k);
            if comp == 0 {
                return Some(mid as usize);
            } else if comp == 1 {
                start = mid + 1;
            } else {
                end = mid - 1;
            }
        }
        return Some((end + 1) as usize);
    }

    pub fn find_existing_element(tmp: &Vec<AntiIntervals>, k: usize) -> Option<usize> {
        use AntiIntervals::{InfInterval, Interval, Literal};
        if tmp.len() == 1 {
            return Some(0);
        }
        if let Some(index) = find_index_neg_anti(tmp, k) {
            return match tmp[index] {
                Literal(a) => {
                    if k == a {
                        Some(index)
                    } else {
                        None
                    }
                }
                Interval(a, b) => {
                    if k >= a && k <= b {
                        Some(index)
                    } else {
                        None
                    }
                }
                InfInterval(a) => {
                    if k >= a {
                        Some(index)
                    } else {
                        None
                    }
                }
            };
        } else {
            None
        }
    }
}

/// The band over record lists (`runs/record.rs`) as it was at 0a4d1528,
/// before it read lists of groups.
pub(super) mod band {
    use crate::operators::data_structures::runs::record::{Band, BetaRecord};
    use std::ops::Range;

    /// The runs `band` selects for `[lo, hi]`, as an index range (end excluded).
    pub fn band_span<R: BetaRecord>(runs: &[R], band: Band, lo: usize, hi: usize) -> Option<Range<usize>> {
        let len = runs.len();
        match band {
            Band::Key => {
                let from = runs.partition_point(|r| r.search_key() < lo);
                let to = runs.partition_point(|r| r.search_key() <= hi);
                if from < to {
                    Some(from..to)
                } else if from == to && from < len {
                    Some(from..from + 1)
                } else {
                    None
                }
            }
            Band::Witnesses => {
                let from = runs.partition_point(|r| r.witnesses().1 < lo);
                let to = runs.partition_point(|r| r.witnesses().0 <= hi);
                if from < to {
                    Some(from..to)
                } else if from < len && to > 0 {
                    None
                } else if to > 0 {
                    Some(to - 1..to)
                } else if from < len {
                    Some(from..from + 1)
                } else {
                    None
                }
            }
            Band::SinceReach | Band::SinceReachByFirst => {
                let below = if band == Band::SinceReach {
                    runs.partition_point(|r| r.search_key() <= hi)
                } else {
                    runs.partition_point(|r| r.witnesses().0 <= hi)
                };
                let reaches = |r: &R| seq_of(r) + 1 >= lo;
                let first = runs[..below].iter().position(reaches)?;
                let last = runs[..below].iter().rposition(reaches)?;
                Some(first..last + 1)
            }
            Band::UntilReach => {
                let from = runs.partition_point(|r| r.search_key() < lo);
                let mut span: Option<Range<usize>> = None;
                for (i, r) in runs.iter().enumerate().skip(from) {
                    if hi + 1 < seq_of(r) {
                        break;
                    }
                    if r.search_key() < lo {
                        continue;
                    }
                    span = Some(span.map_or(i..i + 1, |s| s.start..i + 1));
                }
                span
            }
            Band::SinceOpen => {
                let reaches = |x: usize| x >= lo || x + 1 == lo;
                let first = runs.iter().position(|r| reaches(r.search_key()) || reaches(seq_of(r)))?;
                Some(first..len)
            }
            Band::UntilOpen => {
                let first = runs.partition_point(|r| r.search_key() + 1 < lo);
                (first < len).then_some(first..len)
            }
        }
    }

    fn seq_of<R: BetaRecord>(r: &R) -> usize {
        r.seq().expect("a SINCE or UNTIL band over records without an alpha stretch")
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::operators::data_structures::overlap_free_partial_sequences::anti_partial_sequence::{
        find_existing_element, find_index_neg as find_index_neg_anti, AntiIntervals,
    };
    use crate::operators::data_structures::overlap_free_partial_sequences::partial_sequence::find_index_neg;
    use crate::operators::data_structures::overlap_free_partial_sequences::types as ps;
    use crate::operators::data_structures::overlap_free_sequences::past_once::shared_functionalities::run_band;
    use crate::operators::data_structures::overlap_free_sequences::types as os;
    use crate::core::run::Run;
    use crate::operators::data_structures::runs::record::{
        band_span, insertion_point, neighbours, Band, BandGroup, BetaRecord, Entry, Group, Reading,
    };
    use crate::types::Intervals;

    /// The largest time point of the domain, and one past it for queries.
    const MAX: usize = 8;

    /// Every list of disjoint ascending stretches `[lo, hi]` on `0..=max`
    /// (`hi` of one below `lo` of the next) with at most `runs` stretches;
    /// `gap` more points between neighbours (1: non-adjacent).
    fn territories(max: usize, runs: usize, gap: usize) -> Vec<Vec<(usize, usize)>> {
        let mut out = vec![Vec::new()];
        let mut frontier: Vec<Vec<(usize, usize)>> = vec![Vec::new()];
        for _ in 0..runs {
            let mut next = Vec::new();
            for list in &frontier {
                let from = list.last().map_or(0, |&(_, hi)| hi + 1 + gap);
                for lo in from..=max {
                    for hi in lo..=max {
                        let mut l = list.clone();
                        l.push((lo, hi));
                        next.push(l);
                    }
                }
            }
            out.extend(next.iter().cloned());
            frontier = next;
        }
        out
    }

    fn queries() -> std::ops::RangeInclusive<usize> {
        0..=MAX + 1
    }

    /// Every list of the stretches above, as runs of one type.
    fn lists<R>(make: impl Fn(usize, usize) -> R) -> Vec<Vec<R>> {
        territories(MAX, 4, 0).into_iter().map(|t| t.into_iter().map(|(lo, hi)| make(lo, hi)).collect()).collect()
    }

    /// `neighbours` and `insertion_point` answer every query on every list as
    /// the frozen searches do: 6,764 lists of up to four stretches on 0..=8
    /// per type, ten queries each, the one-run lists included. A lone ONCE or
    /// EVENTUALLY `[0, b]` run is placed by its key, where the frozen search
    /// placed it by its first output; those lists are checked against the key.
    #[test]
    fn neighbours_equal_the_frozen_searches() {
        let mut cases = 0usize;
        macro_rules! same {
            ($runs:expr, $old:expr) => {
                for runs in $runs {
                    for tp in queries() {
                        assert_eq!(neighbours(&runs, tp), $old(&runs, tp), "tp {tp}");
                        cases += 1;
                    }
                }
            };
        }
        // ONCE and EVENTUALLY: one witness, a lone run placed by its key
        macro_rules! by_key {
            ($runs:expr) => {
                let runs = $runs;
                same!(runs.iter().filter(|l| l.len() != 1).cloned(), once::find_neighbours_generic);
                for lone in runs.iter().filter(|l| l.len() == 1) {
                    for tp in queries() {
                        let at = if lone[0].tp >= tp { (None, Some(0)) } else { (Some(0), None) };
                        assert_eq!(neighbours(lone, tp), at, "tp {tp}");
                        cases += 1;
                    }
                }
            };
        }
        by_key!(lists(|lo, hi| os::PastSat0 { tp: hi, lowest: lo, highest: hi }));
        by_key!(lists(|_, hi| os::PastSat0 { tp: hi, lowest: hi + 1, highest: hi + 2 }));
        by_key!(lists(|lo, hi| os::FutureSat0 { tp: lo, lowest: lo, highest: hi }));
        by_key!(lists(|lo, _| os::FutureSat0 { tp: lo, lowest: lo + 1, highest: lo + 1 }));
        // ...and both witnesses
        same!(lists(|lo, hi| os::PastSatA { lowest_tp: lo, highest_tp: hi, lowest: lo + 1, highest: hi + 1 }), once::find_neighbours_generic);
        same!(lists(|lo, hi| os::FutureSatA { lowest_tp: lo, highest_tp: hi, lowest: lo, highest: hi }), once::find_neighbours_generic);
        // PREVIOUS and NEXT, whose inserts never search an empty list
        let non_empty = |l: &Vec<_>| !l.is_empty();
        same!(lists(|lo, hi| os::PrevSatA { tp: hi, highest: hi + 1 + lo }).into_iter().filter(non_empty), prev_next::find_neighbours_a_b);
        same!(lists(|lo, hi| os::NextSat { tp: hi, lowest: lo }).into_iter().filter(|l| !l.is_empty()), prev_next::find_neighbours);
        // SINCE and UNTIL, both shapes
        same!(lists(|lo, hi| ps::PastSat0 { tp: hi, lowest_out: lo, seq: hi, highest_out: hi }), since::find_neighbours_sat_0);
        same!(lists(|lo, hi| ps::PastSatA { prev_tp: lo, current_tp: hi, lowest_out: hi, seq: hi, highest_out: hi }), since::find_neighbours_sat_a);
        same!(lists(|lo, hi| ps::FutureSat0 { tp: hi, seq: lo, lowest_out: lo, highest_out: hi }), until::find_neighbours_sat_0);
        same!(lists(|lo, hi| ps::FutureSatA { prev_tp: lo, current_tp: hi, seq: lo, lowest_out: lo, highest_out: lo }), until::find_neighbours_sat_a);
        eprintln!("neighbour cases: {cases}");

        // where a parked beta goes in
        let mut inserts = 0usize;
        macro_rules! insert_same {
            ($runs:expr, $old:expr) => {
                for runs in $runs {
                    if runs.is_empty() {
                        continue;
                    }
                    for tp in queries() {
                        assert_eq!(Some(insertion_point(&runs, tp)), $old(&runs, tp), "tp {tp}");
                        inserts += 1;
                    }
                }
            };
        }
        insert_same!(lists(|_, hi| os::PastSatA { lowest_tp: hi, highest_tp: hi, lowest: 0, highest: 0 }), once::find_index_generic);
        insert_same!(lists(|_, hi| os::FutureSatA { lowest_tp: hi, highest_tp: hi, lowest: 0, highest: 0 }), once::find_index_generic);
        insert_same!(lists(|lo, hi| ps::PastSeqA { tp: hi, seq: lo }), since::find_index_seq_a);
        insert_same!(lists(|lo, hi| ps::FutureSeqA { tp: hi, seq: lo }), until::find_index_seq_a);
        eprintln!("insertion cases: {inserts}");
    }

    /// A span as the (first, last) pair the frozen ONCE band answers.
    fn pair(span: Option<std::ops::Range<usize>>) -> (Option<usize>, Option<usize>) {
        span.map_or((None, None), |s| (Some(s.start), Some(s.end - 1)))
    }

    /// The ONCE and EVENTUALLY bands equal the frozen `range_generic` on every
    /// list and every band, with the fast reject off, exact and stale.
    #[test]
    fn once_bands_equal_the_frozen_band() {
        fn check<R: BetaRecord + once::SatBoundsCommon>(runs: &Vec<R>, band: Band) {
            let tps: Vec<(usize, usize)> = runs.iter().map(|r| r.witnesses()).collect();
            let exact = (tps.first().map(|t| t.0), tps.last().map(|t| t.1));
            let stale = (exact.0.map(|m| m.saturating_sub(1)), exact.1.map(|m| m + 1));
            for (mn, mx) in [(None, None), exact, stale] {
                for lo in queries() {
                    for hi in queries() {
                        assert_eq!(
                            pair(run_band(lo, hi, runs, band, mn, mx)),
                            once::range_generic(lo, hi, runs, mn, mx),
                            "[{lo}, {hi}] {tps:?} {mn:?} {mx:?}"
                        );
                    }
                }
            }
        }
        for runs in lists(|lo, hi| os::PastSat0 { tp: hi, lowest: lo, highest: hi }) {
            check(&runs, Band::Key);
        }
        for runs in lists(|lo, hi| os::FutureSat0 { tp: lo, lowest: lo, highest: hi }) {
            check(&runs, Band::Key);
        }
        for runs in lists(|lo, hi| os::PastSatA { lowest_tp: lo, highest_tp: hi, lowest: lo + 1, highest: hi + 1 }) {
            check(&runs, Band::Witnesses);
        }
        for runs in lists(|lo, hi| os::FutureSatA { lowest_tp: lo, highest_tp: hi, lowest: lo, highest: hi }) {
            check(&runs, Band::Witnesses);
        }
    }

    /// Every list of up to three stretches on 0..=6 with every alpha stretch
    /// end in 0..=7, as runs of one type.
    fn with_seqs<R>(make: impl Fn(usize, usize, usize) -> R) -> Vec<Vec<R>> {
        let mut out = Vec::new();
        for t in territories(6, 3, 0) {
            let n = t.len();
            for code in 0..8usize.pow(n as u32) {
                let mut c = code;
                let runs = t
                    .iter()
                    .map(|&(lo, hi)| {
                        let seq = c % 8;
                        c /= 8;
                        make(lo, hi, seq)
                    })
                    .collect();
                out.push(runs);
            }
        }
        out
    }

    /// The SINCE and UNTIL bands equal the frozen selectors on every list,
    /// with alpha stretch ends in any order, for every band on 0..=8. The
    /// bounded SINCE band of a window starting above 0 selects by the runs'
    /// first witness instead of their last; it equals that rule written as
    /// linear scans, and on single betas (the parked list) the frozen
    /// selector.
    #[test]
    fn since_until_bands_equal_the_frozen_selectors() {
        fn since_by_first(sats: &[ps::PastSatA], iv: Intervals) -> Option<(usize, usize)> {
            let (lower, upper) = iv.flatten();
            let last = sats.iter().rposition(|sat| sat.prev_tp <= upper)? + 1;
            let start = sats[..last].iter().position(|sat| sat.seq + 1 >= lower)?;
            let end = sats[..last].iter().rposition(|sat| sat.seq + 1 >= lower)?;
            Some((start, end))
        }
        fn check<R: BetaRecord>(runs: &[R], band: Band, old: impl Fn(&[R], Intervals) -> Option<(usize, usize)>, open: bool) {
            for lo in 0..=MAX {
                for hi in lo..=MAX {
                    let ivs = if lo == hi { vec![Intervals::Literal(lo)] } else { vec![Intervals::Interval(lo, hi)] };
                    for iv in ivs {
                        let new = band_span(runs, band, lo, hi).map(|m| m.runs()).map(|s| if open { (s.start, s.end) } else { (s.start, s.end - 1) });
                        assert_eq!(new, old(runs, iv), "{band:?} [{lo}, {hi}]");
                    }
                }
            }
        }
        let past0 = with_seqs(|lo, hi, seq| ps::PastSat0 { tp: hi, lowest_out: lo, seq, highest_out: hi });
        let pasta = with_seqs(|lo, hi, seq| ps::PastSatA { prev_tp: lo, current_tp: hi, lowest_out: hi, seq, highest_out: hi });
        let pastq = with_seqs(|_, hi, seq| ps::PastSeqA { tp: hi, seq });
        let fut0 = with_seqs(|lo, hi, seq| ps::FutureSat0 { tp: hi, seq, lowest_out: lo, highest_out: hi });
        let futa = with_seqs(|lo, hi, seq| ps::FutureSatA { prev_tp: lo, current_tp: hi, seq, lowest_out: lo, highest_out: lo });
        let futq = with_seqs(|_, hi, seq| ps::FutureSeqA { tp: hi, seq });
        for runs in &past0 {
            check(runs, Band::SinceReach, since::relevant_sats_0, false);
        }
        for runs in &pasta {
            check(runs, Band::SinceReachByFirst, since_by_first, false);
            check(runs, Band::SinceOpen, since::relevant_sats_inf, true);
        }
        for runs in &pastq {
            check(runs, Band::SinceReachByFirst, since::relevant_seqs_a, false);
            check(runs, Band::SinceOpen, since::relevant_seqs_inf, true);
        }
        for runs in &fut0 {
            check(runs, Band::UntilReach, until::relevant_sats_0, false);
        }
        for runs in &futa {
            check(runs, Band::UntilReach, until::relevant_sats_a, false);
            check(runs, Band::UntilOpen, until::relevant_sats_inf, true);
        }
        for runs in &futq {
            check(runs, Band::UntilReach, until::relevant_seqs_a, false);
            check(runs, Band::UntilOpen, until::relevant_seqs_inf, true);
        }
    }

    /// A run of parked members as a band reads it: each member is its own
    /// key and both its witnesses, and its alpha stretch ends at its own time
    /// point or at one time point for the whole run.
    #[derive(Clone, Copy, Debug)]
    struct MemberRun {
        betas: Run,
        seq: Reading,
    }

    impl BandGroup for MemberRun {
        fn group(&self) -> Group {
            Group { items: self.betas, key: Reading::Own, witnesses: (Reading::Own, Reading::Own), seq: Some(self.seq) }
        }
    }

    /// Every list of one to three runs of members on 0..=4 whose time points
    /// never fall along the list (a run may start at the last member of the
    /// run before it: two copies of one time point), each run's alpha
    /// stretches ending at its members' own time points or at one time point
    /// in 0..=6 outside the run.
    fn member_lists() -> Vec<Vec<MemberRun>> {
        let mut out = Vec::new();
        let mut frontier: Vec<Vec<MemberRun>> = vec![Vec::new()];
        for _ in 0..3 {
            let mut next = Vec::new();
            for list in &frontier {
                let from = list.last().map_or(0, |g| g.betas.hi);
                for lo in from..=4 {
                    for hi in lo..=4 {
                        let betas = Run::new(lo, hi);
                        let at = (0..=6).filter(|s| !betas.contains(*s)).map(Reading::At);
                        for seq in std::iter::once(Reading::Own).chain(at) {
                            let mut l = list.clone();
                            l.push(MemberRun { betas, seq });
                            next.push(l);
                        }
                    }
                }
            }
            out.extend(next.iter().cloned());
            frontier = next;
        }
        out
    }

    /// Over runs of members the band selects the members it selects over the
    /// same list written out, one record per member in list order; over that
    /// record list it selects what its frozen form selects. Every arm, every
    /// `lo` and `hi` in 0..=6, every list of runs of members above.
    #[test]
    fn band_over_groups_equals_band_over_the_expansion() {
        let arms = [
            Band::Key,
            Band::Witnesses,
            Band::SinceReach,
            Band::SinceReachByFirst,
            Band::UntilReach,
            Band::SinceOpen,
            Band::UntilOpen,
        ];
        let lists = member_lists();
        let mut cases = 0usize;
        for groups in &lists {
            let expansion: Vec<ps::PastSeqA> = groups
                .iter()
                .flat_map(|g| (g.betas.lo..=g.betas.hi).map(move |tp| ps::PastSeqA { tp, seq: g.seq.at(tp) }))
                .collect();
            // the index of a member in the expansion
            let index = |e: Entry| {
                let before: usize = groups[..e.run].iter().map(|g| g.betas.hi - g.betas.lo + 1).sum();
                before + e.tp - groups[e.run].betas.lo
            };
            for band in arms {
                for lo in 0..=6 {
                    for hi in 0..=6 {
                        let frozen = band::band_span(&expansion, band, lo, hi);
                        let records = band_span(&expansion, band, lo, hi).map(|m| m.runs());
                        assert_eq!(records, frozen, "{band:?} [{lo}, {hi}] over {expansion:?}");
                        let grouped = band_span(groups, band, lo, hi).map(|m| index(m.first)..index(m.last) + 1);
                        assert_eq!(grouped, frozen, "{band:?} [{lo}, {hi}] over {groups:?}");
                        cases += 1;
                    }
                }
            }
        }
        eprintln!("band cases: {cases} over {} lists", lists.len());
    }

    /// The alpha-run searches equal the frozen ones: every list of
    /// non-adjacent alpha runs on 0..=8, and every list of NOT-alpha runs
    /// with or without an open last run, ten queries each.
    #[test]
    fn alpha_searches_equal_the_frozen_ones() {
        let run = |lo: usize, hi: usize| if lo == hi { Intervals::Literal(lo) } else { Intervals::Interval(lo, hi) };
        for t in territories(MAX, 4, 1) {
            let runs: Vec<Intervals> = t.iter().map(|&(lo, hi)| run(lo, hi)).collect();
            for k in queries() {
                assert_eq!(find_index_neg(&runs, k), alpha::find_index_neg(&runs, k), "{runs:?} {k}");
            }
        }
        for t in territories(MAX, 4, 1) {
            for open in [None, Some(0), Some(1)] {
                let mut runs: Vec<AntiIntervals> = t
                    .iter()
                    .map(|&(lo, hi)| if lo == hi { AntiIntervals::Literal(lo) } else { AntiIntervals::Interval(lo, hi) })
                    .collect();
                if let Some(d) = open {
                    let from = t.last().map_or(d, |&(_, hi)| hi + 2 + d);
                    runs.push(AntiIntervals::InfInterval(from));
                }
                if runs.is_empty() {
                    continue;
                }
                for k in queries() {
                    assert_eq!(find_index_neg_anti(&runs, k), alpha::find_index_neg_anti(&runs, k), "{runs:?} {k}");
                    // the frozen containment read indexes past the end when no
                    // run ends at or after `k`; so does the new one
                    if alpha::find_index_neg_anti(&runs, k).is_some_and(|i| i < runs.len()) || runs.len() == 1 {
                        assert_eq!(find_existing_element(&runs, k), alpha::find_existing_element(&runs, k), "{runs:?} {k}");
                    }
                }
            }
        }
    }

    /// PREVIOUS and NEXT answer every insert and clean-up as the frozen code
    /// does, except that a beta a run holds already adds nothing: the frozen
    /// code kept a second run for it and emitted its position again. Every
    /// sequence of up to six inserts (time points 0..=4) and clean-ups
    /// (frontiers 0..=5) gives the same outputs and clean-up results, a
    /// repeated beta none where the frozen code is not asked.
    #[test]
    fn prev_next_answer_as_before_with_repeated_betas() {
        use crate::building_blocks::state_cleaner_data_structures::temporal_state_cleaner::CleanUpReport;
        use crate::operators::data_structures::observation_sequence::{ObservationSequence, TimeSeq};
        use crate::operators::data_structures::overlap_free_sequences::future_eventually::overlap_free_sequence::NextSatisfactionsGeneral;
        use crate::operators::data_structures::overlap_free_sequences::future_next::variant_general::{
            clean_up as next_clean_up, next_general_insert,
        };
        use crate::operators::data_structures::overlap_free_sequences::neighbour_position::NeighbourPosition;
        use crate::operators::data_structures::overlap_free_sequences::past_once::overlap_free_sequence::PrevSatisfactionsGeneral;
        use crate::operators::data_structures::overlap_free_sequences::past_prev::variant_general::{
            clean_up as prev_clean_up, prev_general_insert,
        };
        use crate::operators::data_structures::types::CleanUp;
        use crate::timeunits::{TimeInterval, TS};

        #[derive(Default, PartialEq, Debug)]
        struct Calls(Vec<char>);
        impl CleanUpReport for Calls {
            fn register_remove(&mut self) {
                self.0.push('r');
            }
            fn register_modified(&mut self) {
                self.0.push('m');
            }
            fn register_nothing(&mut self) {
                self.0.push('n');
            }
            fn insert_range(&mut self, _: usize, _: usize, _: usize) {
                self.0.push('i');
            }
        }

        let interval = TimeInterval::new(0, TS::INFINITY);
        let mut obs = ObservationSequence::init();
        for tp in 0..=8 {
            obs.insert(tp, tp);
        }
        let prev = || PrevSatisfactionsGeneral::new(interval);
        let next = || NextSatisfactionsGeneral::new(interval);
        // ops 0..=4 insert that time point, 5..=10 clean up below 0..=5
        let mut seqs: Vec<Vec<usize>> = vec![vec![]];
        for len in 1..=6 {
            let mut grown = Vec::new();
            for s in seqs.iter().filter(|s| s.len() == len - 1) {
                for op in 0..=10 {
                    let mut t = s.clone();
                    t.push(op);
                    grown.push(t);
                }
            }
            seqs.extend(grown);
        }
        for ops in &seqs {
            let (mut p_new, mut p_old, mut n_new, mut n_old) = (prev(), prev(), next(), next());
            for &op in ops {
                if op <= 4 {
                    let repeated = PrevSatisfactionsGeneral::holds(&p_new.satisfactions, op);
                    let old = if repeated { vec![] } else { prev_next::insert_into_sats_prev(&mut p_old, op) };
                    assert_eq!(prev_general_insert(&mut p_new, op, interval, &mut obs), old, "{ops:?}");
                    if op > 0 {
                        let repeated = NextSatisfactionsGeneral::holds(&n_new.satisfactions, op);
                        let old = if repeated { vec![] } else { prev_next::insert_into_sats_next(&mut n_old, op) };
                        assert_eq!(next_general_insert(&mut n_new, op, interval, &mut obs), old, "{ops:?}");
                    }
                } else {
                    let f = op - 5;
                    let (mut c_new, mut c_old) = (Calls::default(), Calls::default());
                    let (r_new, r_old) =
                        (prev_clean_up(&mut p_new, f, &mut obs, &mut c_new), prev_clean_up(&mut p_old, f, &mut obs, &mut c_old));
                    assert_eq!((&r_new, &c_new), (&r_old, &c_old), "{ops:?}");
                    if r_new == CleanUp::CleanUp {
                        (p_new, p_old) = (prev(), prev());
                    }
                    let (r_new, r_old) = (next_clean_up(&mut n_new, f, &mut obs), next_clean_up(&mut n_old, f, &mut obs));
                    assert_eq!(r_new, r_old, "{ops:?}");
                    if r_new == CleanUp::CleanUp {
                        (n_new, n_old) = (next(), next());
                    }
                }
            }
        }
    }
}
