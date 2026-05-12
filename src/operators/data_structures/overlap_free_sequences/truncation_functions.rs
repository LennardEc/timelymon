use crate::operators::data_structures::observation_sequence::InfinityIntervals::{
    Interval, Literal,
};
use crate::operators::data_structures::observation_sequence::{
    find_index_tp, InfinityIntervals, ObservationSequence, TimeSeq,
};
use crate::operators::data_structures::overlap_free_sequences::truncation_functions::PreUnifier::{
    MultipleCase, SingleCase,
};
use crate::timeunits::TimeInterval;
use crate::types::TransmissionRange::{Multiple, Single};
use crate::types::{get_first_and_last, TransmissionRange};
use std::ops::Range;

/*pub enum TransmissionRange { Single(usize), Multiple(usize,usize) }

pub struct TimeInterval { pub start: TS, pub end: TS }

pub enum TS { FINITE(usize), INFINITY }*/

// given a vector of TransmissionRange, interval and observation sequence
// => determine the minimal amount of time-points that covers the entire vector

// Past specific ops:
// assume: non empty vector
// get the time information for the range
// get the "first" and last element
// declare pointer starting at "first"
//
// definition safe-range: highest possible lower bound and the lowest possible upper bound
//
// loop:
//       compute the "safe range" w.r.t "first"
//       select the highest time-point in the safe-range to be the new "first" and add the old "first to results
//       if "first" is equal or greater to the last element, store "first" and the last element
// done

pub type BetterTruncationFunction =
    fn(Vec<TransmissionRange>, TimeInterval, &mut ObservationSequence) -> Vec<TransmissionRange>;

/*pub fn truncation_once_0_b(vec: Vec<TransmissionRange>, interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<TransmissionRange> {
    let (first, last) = get_first_and_last(&vec);
    let mut sub_obs = obs_seq.range_query(first, last);

    let mut res = vec![];
    let mut running = first;
    loop {
        let y = sub_obs[find_index_tp(&sub_obs, first)];
    }


    todo!()
}*/

pub fn truncation_once_inf(
    vec: Vec<TransmissionRange>,
    _interval: TimeInterval,
    _obs_seq: &mut ObservationSequence,
) -> Vec<TransmissionRange> {
    let (first, last) = get_first_and_last(&vec);
    if first != last {
        vec![Single(first), Single(last)]
    } else {
        vec![Single(first)]
    }
}

pub fn init_truncation_function_past(interval: TimeInterval) -> BetterTruncationFunction {
    let zero_based = interval.get_start() == 0;
    let infinite = interval.is_infinite();

    if infinite {
        truncation_once_inf
    } else {
        if zero_based {
        } else {
        }
        todo!()
    }
}

pub type TruncationFunction =
    fn(Vec<TransmissionRange>, TimeInterval, &mut ObservationSequence) -> Vec<usize>;

pub fn once_inf(
    vec: Vec<TransmissionRange>,
    _interval: TimeInterval,
    _obs_seq: &mut ObservationSequence,
) -> Vec<usize> {
    vec![vec.first().unwrap().start(), vec.last().unwrap().end()]
}
pub fn eventually_inf(
    vec: Vec<TransmissionRange>,
    _interval: TimeInterval,
    _obs_seq: &mut ObservationSequence,
) -> Vec<usize> {
    vec![vec.last().unwrap().end()]
}

fn adjusted_once_a_b(i: InfinityIntervals, interval: TimeInterval) -> (usize, usize) {
    match i {
        Literal(_, ts) => (ts + interval.get_start(), ts + interval.get_raw_end()),
        Interval(_, _, low_ts, up_ts) => (
            up_ts + interval.get_start(),
            low_ts + interval.get_raw_end(),
        ),
        InfinityIntervals::InfInterval(_, ts) => (ts, ts),
    }
}

fn adjusted_interval_once_a_b(
    i: InfinityIntervals,
    interval: TimeInterval,
) -> (usize, usize, usize, usize) {
    match i {
        Interval(_, _, low_ts, up_ts) => (
            low_ts + interval.get_start(),
            low_ts + interval.get_raw_end(),
            up_ts + interval.get_start(),
            up_ts + interval.get_raw_end(),
        ),
        Literal(_, _) | InfinityIntervals::InfInterval(_, _) => (0usize, 0usize, 0usize, 0usize),
    }
}

#[derive(Debug)]
pub enum PreUnifier {
    // tp, low ts, up ts
    SingleCase(usize, usize, usize),
    // low tp, up tp, low ts low, low ts up, up ts low, up ts up
    MultipleCase(usize, usize, usize, usize, usize, usize),
}

pub fn once_a_b(
    vec: Vec<TransmissionRange>,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
) -> Vec<Range<usize>> {
    // obs_seq is by definition not empty and range_query returns at least on element
    let (first, last) = get_first_and_last(&vec);
    let mut sub_obs = obs_seq.range_query(first, last);
    let mut last_append = if let InfinityIntervals::InfInterval(_, _) = *sub_obs.last().unwrap() {
        let _ = sub_obs.pop();
        vec![last..last + 1]
    } else {
        vec![]
    };

    let pre_unified = vec
        .into_iter()
        .map(|v| match v {
            Single(tp) => {
                let (low, up) = adjusted_once_a_b(sub_obs[find_index_tp(&sub_obs, tp)], interval);
                SingleCase(tp, low, up)
            }
            Multiple(low_tp, up_tp) => {
                let low_ind = find_index_tp(&sub_obs, low_tp);
                let up_ind = find_index_tp(&sub_obs, up_tp);

                let (l_low, l_up, u_low, u_up) = if low_ind == up_ind {
                    adjusted_interval_once_a_b(sub_obs[low_ind], interval)
                } else {
                    let (l_low, l_up) = adjusted_once_a_b(sub_obs[low_ind], interval);
                    let (u_low, u_up) = adjusted_once_a_b(sub_obs[up_ind], interval);
                    (l_low, l_up, u_low, u_up)
                };

                MultipleCase(low_tp, up_tp, l_low, l_up, u_low, u_up)
            }
        })
        .collect::<Vec<PreUnifier>>();

    let mut res = Vec::new();
    let mut running_index = 0usize;
    let pre_len = pre_unified.len();
    loop {
        if running_index >= pre_len {
            break;
        }
        match pre_unified[running_index] {
            SingleCase(tp, low, up) => {
                res.push(tp..tp + 1);
                let add_on = if let Some(new_ind) =
                    find_index_next_overlapping_once_a_b(&pre_unified, low, up, running_index)
                {
                    new_ind
                } else {
                    1usize
                };
                running_index += add_on;
            }
            MultipleCase(l_tp, u_tp, _, l_up, u_low, _) => {
                if l_up >= u_low {
                    res.append(&mut vec![l_tp..l_tp + 1, u_tp..u_tp + 1]);
                } else {
                    res.push(l_tp..u_tp + 1);
                }
                let add_on = if let Some(new_ind) =
                    find_index_next_overlapping_once_a_b(&pre_unified, u_low, l_up, running_index)
                {
                    new_ind
                } else {
                    1usize
                };
                running_index += add_on;
            }
        }
    }
    res.append(&mut last_append);
    res
}

pub fn find_index_next_overlapping_once_a_b(
    tmp: &Vec<PreUnifier>,
    low: usize,
    up: usize,
    index: usize,
) -> Option<usize> {
    let mut start = index as i64;
    let mut end = (tmp.len() - 1) as i64;
    let mut res_buf: Option<usize> = None;
    while start <= end {
        let mid = (start + end) / 2;
        if mid as usize <= index {
            return None;
        }
        match compare_once_a_b(&tmp[mid as usize], &low, &up) {
            -1 => {
                if res_buf.is_some() {
                    return res_buf;
                } else {
                    end = mid - 1
                }
            }
            0 => return Some(mid as usize),
            _ => {
                res_buf = Some(mid as usize);
                start = mid + 1
            }
        }
    }
    return Some((end) as usize);
}

fn compare_once_a_b(pu: &PreUnifier, low: &usize, up: &usize) -> isize {
    match pu {
        SingleCase(_, in_low, _) => {
            if low <= in_low && up > in_low {
                1
            } else if low <= in_low && up == in_low {
                0
            } else {
                -1
            }
        }
        MultipleCase(_, _, l_low, _, u_low, _) => {
            if low <= l_low && up > u_low {
                1
            } else if low <= l_low && up == u_low {
                0
            } else {
                -1
            }
        }
    }
}

pub fn eventually_a_b(
    vec: Vec<TransmissionRange>,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
) -> Vec<Range<usize>> {
    // obs_seq is by definition not empty and range_query returns at least on element
    let (first, last) = get_first_and_last(&vec);
    let mut sub_obs = obs_seq.range_query(first, last);
    let mut last_append = if let InfinityIntervals::InfInterval(_, _) = *sub_obs.last().unwrap() {
        let _ = sub_obs.pop();
        vec![last..last + 1]
    } else {
        vec![]
    };

    let pre_unified = vec
        .into_iter()
        .map(|v| match v {
            Single(tp) => {
                let (low, up) =
                    adjusted_eventually_a_b(sub_obs[find_index_tp(&sub_obs, tp)], interval);
                SingleCase(tp, low, up)
            }
            Multiple(low_tp, up_tp) => {
                let low_ind = find_index_tp(&sub_obs, low_tp);
                let up_ind = find_index_tp(&sub_obs, up_tp);

                let (l_low, l_up, u_low, u_up) = if low_ind == up_ind {
                    adjusted_interval_eventually_a_b(sub_obs[low_ind], interval)
                } else {
                    let (l_low, l_up) = adjusted_eventually_a_b(sub_obs[low_ind], interval);
                    let (u_low, u_up) = adjusted_eventually_a_b(sub_obs[up_ind], interval);
                    (l_low, l_up, u_low, u_up)
                };

                MultipleCase(low_tp, up_tp, l_low, l_up, u_low, u_up)
            }
        })
        .collect::<Vec<PreUnifier>>();

    let mut res = Vec::new();
    let mut running_index: isize = pre_unified.len() as isize - 1isize;
    loop {
        if running_index < 0 {
            break;
        }
        if running_index == 0 {
            match pre_unified[running_index as usize] {
                SingleCase(tp, _, _) => {
                    res.push(tp..tp + 1);
                    running_index -= 1isize;
                }
                MultipleCase(l_tp, u_tp, _, l_up, u_low, _) => {
                    if u_low <= l_up {
                        res.append(&mut vec![u_tp..u_tp + 1, l_tp..l_tp + 1]);
                    } else {
                        res.push(l_tp..u_tp + 1);
                    }
                    running_index -= 1isize;
                }
            }
        } else {
            match pre_unified[running_index as usize] {
                SingleCase(tp, low, up) => {
                    res.push(tp..tp + 1);
                    let add_on = if let Some(new_ind) = find_index_next_overlapping_eventually_a_b(
                        &pre_unified,
                        low,
                        up,
                        running_index,
                    ) {
                        new_ind
                    } else {
                        1isize
                    };
                    running_index -= add_on;
                }
                MultipleCase(l_tp, u_tp, _, l_up, u_low, _) => {
                    if u_low <= l_up {
                        res.append(&mut vec![u_tp..u_tp + 1, l_tp..l_tp + 1]);
                    } else {
                        res.push(l_tp..u_tp + 1);
                    }
                    let add_on = if let Some(new_ind) = find_index_next_overlapping_eventually_a_b(
                        &pre_unified,
                        u_low,
                        l_up,
                        running_index,
                    ) {
                        new_ind
                    } else {
                        1isize
                    };
                    running_index -= add_on;
                }
            }
        }
    }
    res.append(&mut last_append);
    res.reverse();
    res
}

pub fn find_index_next_overlapping_eventually_a_b(
    tmp: &Vec<PreUnifier>,
    low: usize,
    up: usize,
    index: isize,
) -> Option<isize> {
    let mut start = 0;
    let mut end = index;
    while start <= end {
        let mid = (end + (start - end)) / 2;
        match compare_eventually_a_b(&tmp[mid as usize], &low, &up) {
            -1 => {
                if mid == 0 {
                    return Some(index);
                } else {
                    start = mid + 1
                }
            }
            0 => return Some(mid),
            _ => end = mid - 1,
        }
    }

    None
}

fn compare_eventually_a_b(pu: &PreUnifier, low: &usize, _up: &usize) -> isize {
    match pu {
        SingleCase(_, _, up) => {
            if low < up {
                -1
            } else if low == up {
                0
            } else {
                1
            }
        }
        MultipleCase(_, _, _, l_up, _, _) => {
            if low < l_up {
                -1
            } else if low == l_up {
                0
            } else {
                1
            }
        }
    }
}

fn adjusted_eventually_a_b(i: InfinityIntervals, interval: TimeInterval) -> (usize, usize) {
    match i {
        Literal(_, ts) => {
            let lower = if ts < interval.get_raw_end() {
                0usize
            } else {
                ts - interval.get_raw_end()
            };
            let upper = if ts < interval.get_start() {
                0usize
            } else {
                ts - interval.get_start()
            };
            (lower, upper)
        }
        Interval(_, _, low_ts, up_ts) => {
            let lower = if up_ts < interval.get_raw_end() {
                0usize
            } else {
                up_ts - interval.get_raw_end()
            };
            let upper = if low_ts < interval.get_start() {
                0usize
            } else {
                low_ts - interval.get_start()
            };
            (lower, upper)
        }
        InfinityIntervals::InfInterval(_, ts) => (ts, ts),
    }
}

fn adjusted_interval_eventually_a_b(
    i: InfinityIntervals,
    interval: TimeInterval,
) -> (usize, usize, usize, usize) {
    match i {
        Interval(_, _, low_ts, up_ts) => {
            let l_lower = if low_ts < interval.get_raw_end() {
                0usize
            } else {
                low_ts - interval.get_raw_end()
            };
            let l_upper = if low_ts < interval.get_start() {
                0usize
            } else {
                low_ts - interval.get_start()
            };
            let u_lower = if up_ts < interval.get_raw_end() {
                0usize
            } else {
                up_ts - interval.get_raw_end()
            };
            let u_upper = if up_ts < interval.get_start() {
                0usize
            } else {
                up_ts - interval.get_start()
            };
            (l_lower, l_upper, u_lower, u_upper)
        }
        Literal(_, _) | InfinityIntervals::InfInterval(_, _) => (0usize, 0usize, 0usize, 0usize),
    }
}
