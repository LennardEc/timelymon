#![allow(dead_code)]
use crate::constants::RESERVED_EXTRA_SPACE;
use crate::operators::data_structures::observation_sequence::InfinityIntervals::{
    InfInterval, Interval, Literal,
};
use crate::operators::data_structures::observation_sequence::InfinityIntervalsReturn::Empty;
use std::collections::HashSet;

pub fn compare(interval: &InfinityIntervals, time_point: usize) -> i8 {
    match interval {
        Literal(a, _) => {
            if time_point < *a {
                -1
            } else if time_point > *a {
                1
            } else {
                0
            }
        }
        Interval(a, b, _, _) => {
            if time_point < *a {
                -1
            } else if time_point > *b {
                1
            } else {
                0
            }
        }
        InfInterval(a, _) => {
            if time_point < *a {
                -1
            } else {
                0
            }
        }
    }
}

pub fn compare_ts(interval: &InfinityIntervals, time_stamp: usize) -> i8 {
    match interval {
        Literal(_, a) => {
            if time_stamp < *a {
                -1
            } else if time_stamp > *a {
                1
            } else {
                0
            }
        }
        Interval(_, _, a, b) => {
            if time_stamp < *a {
                -1
            } else if time_stamp > *b {
                1
            } else {
                0
            }
        }
        InfInterval(_, a) => {
            if time_stamp < *a {
                -1
            } else {
                0
            }
        }
    }
}

pub fn inside_tp(interval: &InfinityIntervals, time_point: usize) -> bool {
    match interval {
        Literal(a, _) => *a == time_point,
        Interval(a, b, _, _) => time_point >= *a && time_point <= *b,
        InfInterval(a, _) => time_point >= *a,
    }
}

pub fn inside_ts(interval: &InfinityIntervals, time_stamp: usize) -> bool {
    match interval {
        Literal(_, a) => *a == time_stamp,
        Interval(_, _, a, b) => time_stamp >= *a && time_stamp <= *b,
        InfInterval(_, a) => time_stamp >= *a,
    }
}

fn search_lower_bound(tmp: &Vec<InfinityIntervals>, k: usize, lower_ts: usize) -> Option<usize> {
    let mut last_literal_set = false;
    let mut last_literal = 0;
    return if k > 0 {
        for i in k..tmp.len() {
            if compare_ts(&tmp[i], lower_ts) <= 0 {
                if let Literal(_, tmp_ts) = tmp[i] {
                    if tmp_ts >= lower_ts {
                        last_literal_set = true;
                        last_literal = i;
                        break;
                    }
                }
            } else {
                break;
            }
        }

        if last_literal_set {
            Some(last_literal)
        } else {
            None
        }
    } else {
        if let Literal(a, b) = tmp[0] {
            if compare_ts(&Literal(a, b), lower_ts) == 0 {
                Some(0)
            } else {
                None
            }
        } else {
            None
        }
    };
}

fn search_upper_bound(tmp: &Vec<InfinityIntervals>, k: usize, lower_ts: usize) -> Option<usize> {
    let mut last_literal_set = false;
    let mut last_literal = 0;
    for i in 0..k + 1 {
        if compare_ts(&tmp[i], lower_ts) >= 0 {
            if let Literal(_, tmp_ts) = tmp[i] {
                if tmp_ts >= lower_ts {
                    last_literal_set = true;
                    last_literal = i;
                    break;
                }
            }
        } else {
            break;
        }
    }

    if last_literal_set {
        Some(last_literal)
    } else {
        None
    }
}

fn search_lowest_past(
    tmp: &Vec<InfinityIntervals>,
    k: usize,
    lower_ts: usize,
    upper_ts: usize,
) -> Option<usize> {
    let mut last_literal_set = false;
    let mut last_literal = 0;
    return if k > 0 {
        // k+2+1: 2 because for index k we want to search from index k+1 but the loop condition is "<", add 1 to match len (highest_index+1)
        let range = if k + 3 < tmp.len() {
            (0..k + 2).rev()
        } else {
            (0..k + 1).rev()
        };
        for i in range {
            if compare_ts(&tmp[i], lower_ts) <= 0 {
                if let Literal(_, tmp_ts) = tmp[i] {
                    if tmp_ts >= lower_ts && tmp_ts <= upper_ts {
                        last_literal_set = true;
                        last_literal = i;
                    }
                }
            } else {
                break;
            }
        }

        if last_literal_set {
            Some(last_literal)
        } else {
            None
        }
    } else {
        match tmp[0] {
            Literal(_, _) => {
                if compare_ts(&tmp[0], lower_ts) <= 0 {
                    Some(0)
                } else {
                    None
                }
            }
            Interval(_, _, _, b) => {
                if b >= lower_ts && b <= upper_ts {
                    Some(1)
                } else {
                    None
                }
            }
            _ => None,
        }
    };
}

fn search_lowest_future(
    tmp: &Vec<InfinityIntervals>,
    k: usize,
    lower_ts: usize,
    upper_ts: usize,
    cleaned_up: bool,
) -> Option<usize> {
    let mut last_literal_set = false;
    let mut last_literal = 0;

    return if k > 0 {
        // k+2+1: 2 because for index k we want to search from index k+1 but the loop condition is "<", add 1 to match len (highest_index+1)
        let range = if k + 3 < tmp.len() {
            (0..k + 2).rev()
        } else {
            (0..k + 1).rev()
        };
        for i in range {
            if compare_ts(&tmp[i], lower_ts) <= 0 {
                if let Literal(_, tmp_ts) = tmp[i] {
                    if tmp_ts >= lower_ts && tmp_ts <= upper_ts {
                        last_literal_set = true;
                        last_literal = i;
                    }
                }
            } else {
                break;
            }
        }

        if last_literal_set {
            Some(last_literal)
        } else {
            None
        }
    } else {
        // if self.cleaned_up, value has to be exact, cannot default to zero,
        // preventing future operators to incorrectly assume that the sequence starts there
        match tmp[0] {
            Literal(tp, ts) => {
                if tp == 0 && upper_ts < ts {
                    return None;
                }
                let comp = compare_ts(&tmp[0], lower_ts);
                if cleaned_up {
                    if comp == 0 {
                        Some(0)
                    } else {
                        None
                    }
                } else {
                    if comp <= 0 {
                        Some(0)
                    } else {
                        None
                    }
                }
            }
            Interval(_, _, _, b) => {
                if b >= lower_ts && b <= upper_ts {
                    Some(1)
                } else {
                    None
                }
            }
            _ => None,
        }
    };
}

fn search_highest(
    tmp: &Vec<InfinityIntervals>,
    k: usize,
    lower_ts: usize,
    upper_ts: usize,
) -> Option<usize> {
    let mut last_literal_set = false;
    let mut last_literal = 0;

    // if the index is the last element go left to find a literal as an upper bound
    if tmp.len() == k + 1 {
        for i in (0..k + 1).rev() {
            if compare_ts(&tmp[i], upper_ts) >= 0 {
                if let Literal(_, return_ts) = tmp[i] {
                    if return_ts >= lower_ts && return_ts <= upper_ts {
                        last_literal_set = true;
                        last_literal = i;
                        break;
                    }
                }
            } else {
                break;
            }
        }
    } else {
        // If k is not a literal then there is one literal to the right of k > 0
        let range = if k > 0 {
            k - 1..tmp.len()
        } else {
            k..tmp.len()
        };
        for i in range {
            if compare_ts(&tmp[i], upper_ts) >= 0 {
                if let Literal(_, return_ts) = tmp[i] {
                    if return_ts >= lower_ts && return_ts <= upper_ts {
                        last_literal_set = true;
                        last_literal = i;
                    }
                }
            } else {
                break;
            }
        }
    }

    if last_literal_set {
        Some(last_literal)
    } else {
        None
    }
}

/*
Assumptions:
    1. tmp is guaranteed to be not empty
    2. k is non-negative
    3. each tp is in tmp
 */
pub fn binary_search_tp(tmp: &Vec<InfinityIntervals>, k: usize) -> usize {
    let mut start = 0i64;
    let mut end = (tmp.len() - 1) as i64;
    // Traverse the search space
    while start <= end {
        let mid = (start + end) / 2;
        let comp = compare(&tmp[mid as usize], k);
        if comp == 0 {
            return mid as usize;
        } else if comp == 1 {
            start = mid + 1;
        } else {
            end = mid - 1;
        }
    }
    return tmp.len() - 1;
}

pub fn find_index_tp(tmp: &Vec<InfinityIntervals>, k: usize) -> usize {
    let mut start = 0i64;
    let mut end = (tmp.len() - 1) as i64;
    while start <= end {
        let mid = (start + end) / 2;
        let comp = compare(&tmp[mid as usize], k);
        if comp == 0 {
            return mid as usize;
        } else if comp == 1 {
            start = mid + 1;
        } else {
            end = mid - 1;
        }
    }
    return (end + 1) as usize;
}

pub fn find_index_tp_with_upper(tmp: &Vec<InfinityIntervals>, upper: usize, k: usize) -> usize {
    let mut start = 0i64;
    let mut end = upper as i64;
    while start <= end {
        let mid = (start + end) / 2;
        let comp = compare(&tmp[mid as usize], k);
        if comp == 0 {
            return mid as usize;
        } else if comp == 1 {
            start = mid + 1;
        } else {
            end = mid - 1;
        }
    }
    return (end + 1) as usize;
}

fn find_index_ts(tmp: &Vec<InfinityIntervals>, k: usize) -> Option<usize> {
    let mut start = 0i64;
    let mut end = (tmp.len() - 1) as i64;
    while start <= end {
        let mid = (start + end) / 2;
        if mid < 0 {
            return None;
        }

        let comp = compare_ts(&tmp[mid as usize], k);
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

#[derive(Hash, Eq, Clone, Debug, PartialEq, PartialOrd, Ord, Copy)]
pub enum InfinityIntervals {
    Literal(usize, usize),
    Interval(usize, usize, usize, usize),
    InfInterval(usize, usize),
}

#[derive(Hash, Eq, Clone, Debug, PartialEq, PartialOrd, Ord, Copy)]
pub enum InfinityIntervalsReturn {
    Literal(usize),
    Interval(usize, usize),
    Empty,
}

pub trait TimeSeq {
    fn init() -> Self;
    fn insert(self: &mut Self, time_point: usize, time_stamp: usize);
    fn associated_interval_tp(&mut self, time_point: usize) -> InfinityIntervalsReturn;
    fn new_associated_interval_tp(&mut self, time_point: usize) -> Option<(usize, usize)>;
    fn associated_interval_ts_exact(
        &mut self,
        lower_ts: usize,
        upper_ts: usize,
        direction: TimeMode,
    ) -> InfinityIntervalsReturn;
    fn associated_lower_bound_ts(&mut self, ts: usize) -> InfinityIntervalsReturn;
    fn associated_upper_bound_ts(&mut self, ts: usize) -> InfinityIntervalsReturn;
    fn range_query(&mut self, low: usize, up: usize) -> Vec<InfinityIntervals>;
    fn clean_up_tp(&mut self, frontier_tp: usize);
    fn clean_up_ts(&mut self, frontier_tp: usize);
}

pub enum TimeMode {
    Future,
    Past,
}

pub struct ObservationSequence {
    pub(crate) observations: Vec<InfinityIntervals>,
    received_tps: HashSet<usize>,
    cleaned_up: bool,
    // all tps < cleaned_below are cleaned up; received_tps only tracks tps >= cleaned_below
    cleaned_below: usize,
}

impl ObservationSequence {
    /// Highest timepoint whose timestamp is already resolved. The sequence keeps a
    /// trailing unresolved sentinel, so the last `Literal` sits at (or next to) the end.
    pub(crate) fn highest_resolved_tp(&self) -> Option<usize> {
        self.observations.iter().rev().find_map(|obs| {
            if let Literal(tp, _) = obs {
                Some(*tp)
            } else {
                None
            }
        })
    }
}

impl TimeSeq for ObservationSequence {
    fn init() -> Self {
        let mut obs = Vec::with_capacity(64);
        obs.push(InfInterval(0, 0));
        ObservationSequence {
            observations: obs,
            received_tps: HashSet::new(),
            cleaned_up: false,
            cleaned_below: 0,
        }
    }

    fn insert(self: &mut Self, time_point: usize, time_stamp: usize) {
        // tps below cleaned_below were drained by clean_up_tp/clean_up_ts and their
        // received_tps entries pruned; reject them like the set-membership check did
        if time_point < self.cleaned_below || self.received_tps.contains(&time_point) {
            return;
        }
        self.received_tps.insert(time_point);

        // max case
        let length = self.observations.len() - 1;
        if inside_tp(&self.observations[length], time_point) {
            //println!("Max case");
            match self.observations[length] {
                InfInterval(a_tp, b_ts) => {
                    if time_point == a_tp {
                        // new lower bound
                        //println!("     Left bound case");
                        let left_tp = Literal(time_point, time_stamp);
                        let right_tp = InfInterval(time_point + 1, time_stamp);

                        self.observations[length] = left_tp;
                        self.observations.push(right_tp);
                    } else {
                        // new mid element
                        //println!("     Right bound case");
                        let left_tp = Interval(a_tp, time_point - 1, b_ts, time_stamp);
                        let middle_tp = Literal(time_point, time_stamp);
                        let right_tp = InfInterval(time_point + 1, time_stamp);

                        self.observations[length] = left_tp;
                        self.observations.push(middle_tp);
                        self.observations.push(right_tp);
                    }
                }
                _ => {} // last element is always InfInterval
            }
            return;
        }

        // min case
        if inside_tp(&self.observations[0], time_point) {
            //println!("Min case");
            match self.observations[0] {
                Interval(a_tp, b_tp, a_ts, b_ts) => {
                    if time_point == a_tp {
                        //println!("     Left bound case");
                        let left_tp = Literal(time_point, time_stamp);
                        let right_tp = Interval(time_point + 1, b_tp, time_stamp, b_ts);

                        if self.received_tps.contains(&(time_point + 1)) {
                            self.observations[0] = left_tp;
                        } else {
                            self.observations[0] = right_tp;
                            self.observations.insert(0, left_tp);
                        }
                    } else if time_point == b_tp {
                        //println!("     Right bound case");
                        let left_tp = Interval(a_tp, time_point - 1, a_ts, time_stamp);
                        let right_tp = Literal(time_point, time_stamp);

                        self.observations[0] = left_tp;
                        self.observations.insert(1, right_tp);
                    } else {
                        //println!("     Middle case");
                        let left_tp = Interval(a_tp, time_point - 1, a_ts, time_stamp);
                        let middle_tp = Literal(time_point, time_stamp);
                        let right_tp = Interval(time_point + 1, b_tp, time_stamp, b_ts);

                        self.observations[0] = left_tp;
                        self.observations.splice(1..1, [middle_tp, right_tp]);
                    }
                }
                _ => {}
            }
            return;
        }

        // search case
        //println!("Search Case");
        let index = find_index_tp(&self.observations, time_point);
        match self.observations[index] {
            Interval(a_tp, b_tp, a_ts, b_ts) => {
                if time_point == a_tp {
                    //println!("   Left bound case");
                    let left_tp = Literal(time_point, time_stamp);
                    let right_tp = Interval(time_point + 1, b_tp, time_stamp, b_ts);

                    if self.received_tps.contains(&(time_point + 1)) {
                        self.observations[index] = left_tp;
                    } else {
                        self.observations[index] = left_tp;
                        self.observations.insert(index + 1, right_tp);
                    }
                } else if time_point == b_tp {
                    //println!("   Right bound case");
                    let left_tp = Interval(a_tp, time_point - 1, a_ts, time_stamp);
                    let right_tp = Literal(time_point, time_stamp);

                    self.observations[index] = left_tp;
                    self.observations.insert(index + 1, right_tp);
                } else {
                    //println!("   Middle case");
                    let left_tp = Interval(a_tp, time_point - 1, a_ts, time_stamp);
                    let middle_tp = Literal(time_point, time_stamp);
                    let right_tp = Interval(time_point + 1, b_tp, time_stamp, b_ts);

                    self.observations[index] = left_tp;
                    self.observations.splice(index + 1..index + 1, [middle_tp, right_tp]);
                }
            }
            _ => {}
        }
    }

    fn associated_interval_tp(&mut self, time_point: usize) -> InfinityIntervalsReturn {
        match self.observations[binary_search_tp(&self.observations, time_point)] {
            Literal(_, b) => InfinityIntervalsReturn::Literal(b),
            Interval(_, _, a, b) => InfinityIntervalsReturn::Interval(a, b),
            InfInterval(_, _) => Empty,
        }
    }

    fn new_associated_interval_tp(&mut self, time_point: usize) -> Option<(usize, usize)> {
        match self.observations[binary_search_tp(&self.observations, time_point)] {
            Literal(_, b) => Some((b, b)),
            Interval(_, _, a, b) => Some((a, b)),
            InfInterval(_, _) => None,
        }
    }

    fn associated_interval_ts_exact(
        &mut self,
        lower_ts: usize,
        upper_ts: usize,
        direction: TimeMode,
    ) -> InfinityIntervalsReturn {
        let new_ind_lower = match find_index_ts(&self.observations, lower_ts) {
            None => None,
            Some(x) => {
                if let TimeMode::Past = direction {
                    search_lowest_past(&self.observations, x, lower_ts, upper_ts)
                } else {
                    search_lowest_future(&self.observations, x, lower_ts, upper_ts, self.cleaned_up)
                }
            }
        };

        let new_ind_upper = match find_index_ts(&self.observations, upper_ts) {
            None => None,
            Some(x) => search_highest(&self.observations, x, lower_ts, upper_ts),
        };

        match (new_ind_lower, new_ind_upper) {
            (Some(low_ind), Some(up_ind)) => {
                let lower_bound_tp = if let Literal(a, _) = self.observations[low_ind] {
                    a
                } else {
                    0
                };
                let upper_bound_tp = if let Literal(a, _) = self.observations[up_ind] {
                    a
                } else {
                    0
                };

                if lower_bound_tp != upper_bound_tp {
                    InfinityIntervalsReturn::Interval(lower_bound_tp, upper_bound_tp)
                } else {
                    InfinityIntervalsReturn::Literal(lower_bound_tp)
                }
            }
            (Some(ind), None) | (None, Some(ind)) => match self.observations[ind] {
                Literal(a, _) => InfinityIntervalsReturn::Literal(a),
                Interval(a, b, _, _) => InfinityIntervalsReturn::Interval(a, b),
                InfInterval(_, _) => Empty,
            },
            (None, None) => Empty,
        }
    }

    fn associated_lower_bound_ts(&mut self, ts: usize) -> InfinityIntervalsReturn {
        let ind = find_index_ts(&self.observations, ts).unwrap_or(0);
        match self.observations[ind] {
            Literal(tp, a) => {
                if a == ts {
                    return InfinityIntervalsReturn::Literal(tp);
                }
            }
            Interval(tp, _, a, _) => {
                if ind > 0 && a > 0 && a == ts && tp > 0 {
                    return InfinityIntervalsReturn::Literal(tp - 1);
                }
            }
            _ => {}
        }

        if let Some(new_ind) = search_lower_bound(&self.observations, ind, ts) {
            match self.observations[new_ind] {
                Literal(a, _) => InfinityIntervalsReturn::Literal(a),
                Interval(a, _, _, _) => {
                    if new_ind > 0 && a > 0 {
                        InfinityIntervalsReturn::Literal(a - 1)
                    } else {
                        Empty
                    }
                }
                _ => Empty,
            }
        } else {
            Empty
        }
    }

    fn associated_upper_bound_ts(&mut self, ts: usize) -> InfinityIntervalsReturn {
        let ind = find_index_ts(&self.observations, ts).unwrap_or(0);
        return match self.observations[ind] {
            Literal(a, b) => {
                if ts >= b {
                    InfinityIntervalsReturn::Literal(a)
                } else {
                    Empty
                }
            }
            Interval(_, _, low_ts, up_ts) => {
                if ts == low_ts {
                    let mut bound_tp: Option<usize> = None;
                    for i in (0..ind + 1).rev() {
                        let tmp = self.observations[i];
                        if compare_ts(&tmp, ts) == 0 {
                            if let Literal(a, _) = tmp {
                                bound_tp = Some(a);
                                break;
                            }
                        } else {
                            break;
                        }
                    }

                    if let Some(b_tp) = bound_tp {
                        InfinityIntervalsReturn::Literal(b_tp)
                    } else {
                        Empty
                    }
                } else if ts == up_ts {
                    let mut bound_tp: Option<usize> = None;
                    for i in ind + 1..self.observations.len() {
                        if compare_ts(&self.observations[i], ts) == 0 {
                            if let Literal(a, _) = self.observations[i] {
                                bound_tp = Some(a);
                                break;
                            }
                        } else {
                            break;
                        }
                    }

                    if let Some(b_tp) = bound_tp {
                        InfinityIntervalsReturn::Literal(b_tp)
                    } else {
                        Empty
                    }
                } else {
                    if ind == 0 {
                        Empty
                    } else {
                        if let Literal(a, b) = self.observations[ind - 1] {
                            if ts >= b {
                                InfinityIntervalsReturn::Literal(a)
                            } else {
                                Empty
                            }
                        } else {
                            Empty
                        }
                    }
                }
            }
            InfInterval(_, _) => {
                if ind == 0 {
                    Empty
                } else {
                    if let Literal(a, b) = self.observations[ind - 1] {
                        if ts >= b {
                            InfinityIntervalsReturn::Literal(a)
                        } else {
                            Empty
                        }
                    } else {
                        Empty
                    }
                }
            }
        };
    }

    fn range_query(&mut self, low: usize, up: usize) -> Vec<InfinityIntervals> {
        let lower = find_index_tp(&self.observations, low);
        let upper = find_index_tp(&self.observations, up);
        (lower..upper + 1)
            .into_iter()
            .map(|ind| self.observations[ind])
            .collect()
    }

    /* Frontier tp is always a Literal */
    fn clean_up_tp(&mut self, frontier_tp: usize) {
        let ind = binary_search_tp(&self.observations, frontier_tp);
        if let Literal(_, _) = self.observations[ind].clone() {
            let x = self.observations.drain(..ind);
            self.cleaned_up = x.len() > 0 || self.cleaned_up;
            // Prune the set only when the bound advances; entries below the old
            // bound were already removed when it was set.
            if frontier_tp > self.cleaned_below {
                self.cleaned_below = frontier_tp;
                let bound = self.cleaned_below;
                self.received_tps.retain(|&tp| tp >= bound);
            }
        };

        self.observations
            .shrink_to(self.observations.len() + RESERVED_EXTRA_SPACE);
    }

    fn clean_up_ts(&mut self, frontier_ts: usize) {
        let mut running_index = 0usize;
        let mut index: Option<usize> = None;

        loop {
            if let Literal(_, ts) = self.observations[running_index] {
                if ts <= frontier_ts {
                    index = Some(running_index);
                } else {
                    break;
                }
            } else {
                break;
            }
            if running_index < self.observations.len() {
                running_index += 1
            } else {
                break;
            }
        }

        if let Some(up) = index {
            // observations[up] is the highest drained Literal; the drained prefix is a run
            // of Literals with consecutive tps, so every tp below its successor is cleaned
            if let Literal(last_tp, _) = self.observations[up] {
                if last_tp + 1 > self.cleaned_below {
                    self.cleaned_below = last_tp + 1;
                }
                let bound = self.cleaned_below;
                self.received_tps.retain(|&tp| tp >= bound);
            }
            let _ = self.observations.drain(..=up);
            self.cleaned_up = true;
        }
    }
}
