use std::ops::Range;
use crate::operators::data_structures::observation_sequence::{find_index_tp, InfinityIntervals, ObservationSequence, TimeSeq};
use crate::operators::data_structures::observation_sequence::InfinityIntervals::{Interval, Literal};
use crate::operators::data_structures::overlap_free_sequences::truncation_functions::Approximation::{Approx, Imprecise};
use crate::operators::data_structures::overlap_free_sequences::truncation_functions::PreUnifier::{MultipleCase, SingleCase};
use crate::timeunits::TimeInterval;
use crate::TS;
use crate::types::{get_first_and_last, TransmissionRange};
use crate::types::TransmissionRange::{Multiple, Single};

/* use a generalized function that defines if two points overlap [0,b] and [a,b] are quite different.
// given tp_a with ts_a: adjust by lower and upper interval bound
// given tp_b with ts_b: adjust by lower and upper interval bound
//  if ts_a + lower <= ts_b + lower && ts_a + upper >= ts_b + lower

// rule of least favorable scenario:
//   if tp_a in Interval, the the lowest ts is used
//   if tp_b in Interval, the the highest ts is used
// => this can potentially prevent eventually legal truncation but never allow illegal ones

// preprocessing for each element in input (compressed tps) associate the correct ts or ts range
// adjust all ts and ts_ranges by the interval
// => result a vector of*/

pub type TruncationFunction = fn(Vec<TransmissionRange>, TimeInterval, &mut ObservationSequence) -> Vec<usize>;

fn relevance(v: &Vec<TransmissionRange>) {
    let len = v.len();
    let c : usize = v.into_iter().map(|x| match x {
        Single(_) => { 1usize }
        Multiple(s, e) => { *e - *s }
    }).collect::<Vec<usize>>().iter().sum();

    println!("{:?}", c / len)
}

pub fn once_0_inf(vec: Vec<TransmissionRange>, _interval: TimeInterval, _obs_seq: &mut ObservationSequence) -> Vec<usize> {
    if vec.len() == 1 {
        match vec.first().unwrap() {
            Single(a) => {vec![*a, *a]}
            Multiple(a,b) => {vec![*a, *b]}
        }
    } else {
        let first = match vec.first().unwrap() {
            Single(a) | Multiple(a, _) => {*a}
        };
        let last = match vec.last().unwrap() {
            Single(b) | Multiple(_, b) => {*b}
        };
        vec![first, last]
    }
}

pub fn eventually_0_inf(vec: Vec<TransmissionRange>, _interval: TimeInterval, _obs_seq: &mut ObservationSequence) -> Vec<usize> {
    match vec.last().unwrap() { Single(b) | Multiple(_, b) => {vec![*b]} }
}


enum Approximation {
    Approx(usize, usize),
    Imprecise
}

impl Approximation {
    fn is_imprecise(self) -> bool {
        if let Imprecise = self { true } else { false }
    }
}

fn approximation_plus_bound(i: InfinityIntervals, interval: TimeInterval) -> Approximation {
    match i {
        InfinityIntervals::Literal(_, ts) | InfinityIntervals::Interval(_, _, _, ts) =>
            Approx(ts + interval.get_raw_start(), ts+ interval.get_raw_end()),
        InfinityIntervals::InfInterval(_, _) => Imprecise
    }
}

fn interval_adjusted(i: InfinityIntervals, interval: TimeInterval) -> (usize, usize) {
    match i {
        InfinityIntervals::Literal(_, ts) | InfinityIntervals::Interval(_, _, _, ts) =>
            (ts + interval.get_raw_start(), ts+ interval.get_raw_end()),
        InfinityIntervals::InfInterval(_, ts) => (ts, ts)
    }
}

fn lower_connect_upper_0_b(lower: Approximation, upper: Approximation) -> bool {
    match lower {
        Approx(low_ts, _) => {
            match upper {
                Approx(_, up_ts) => low_ts >= up_ts,
                Imprecise => false
            }
        }
        Imprecise => false
    }
}

#[derive(Debug)]
enum PreUnifier {
    // tp, low ts, up ts
    SingleCase(usize, usize, usize),
    // low tp, up tp, low ts low, low ts up, up ts low, up ts up
    MultipleCase(usize, usize, usize, usize, usize, usize)
}

pub fn once_a_b(vec: Vec<TransmissionRange>, interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
    // obs_seq is by definition not empty and range_query returns at least on element
    let (first, last) = get_first_and_last(vec.clone());
    let mut sub_obs = obs_seq.range_query(first, last);
    let mut last_append = if let InfinityIntervals::InfInterval(_,_) = *sub_obs.last().unwrap() {
        let _ = sub_obs.pop();
        vec![last..last+1]
    } else { vec![] };

    let pre_unified = vec.into_iter().map(|v| {
        match v {
            Single(tp) => {
                let (low, up) = interval_adjusted(sub_obs[find_index_tp(&sub_obs, tp)], interval);
                SingleCase(tp, low,up)
            }
            Multiple(low_tp, up_tp) => {
                let (l_low, l_up) = interval_adjusted(sub_obs[find_index_tp(&sub_obs, low_tp)], interval);
                let (u_low, u_up) = interval_adjusted(sub_obs[find_index_tp(&sub_obs, up_tp)], interval);
                MultipleCase(low_tp, up_tp, l_low, l_up, u_low, u_up)
            }
        }
    }).collect::<Vec<PreUnifier>>();

    let mut res = Vec::new();
    let mut running_index = 0usize;
    let pre_len = pre_unified.len();
    loop {
        if running_index >= pre_len { break }
        match pre_unified[running_index] {
            SingleCase(tp, low, up) => {
                res.push(tp..tp+1);
                let add_on = if let Some(new_ind) = find_index_next_overlapping_once_a_b(&pre_unified, low, up, running_index) { new_ind } else { 1usize };
                running_index += add_on;
            }
            MultipleCase(l_tp, u_tp, l_low, l_up, u_low, _) => {
                if l_low <= u_low && l_up >= u_low {
                    res.append(&mut vec![l_tp..l_tp+1, u_tp..u_tp+1]);
                } else {
                    res.push(l_tp..u_tp+1);
                }
                let add_on = if let Some(new_ind) = find_index_next_overlapping_once_a_b(&pre_unified, u_low, l_up, running_index) { new_ind } else { 1usize };
                running_index += add_on;
            }
        }
    }
    res.append(&mut last_append);
    res
}

fn find_index_next_overlapping_once_a_b(tmp : &Vec<PreUnifier>, low: usize, up: usize, index: usize) -> Option<usize> {
    let mut start = index as i64;
    let mut end = (tmp.len() - 1) as i64;
    let mut res_buf: Option<usize> = None;
    while start <= end {
        let mid = (start + end) / 2;
        if mid as usize <= index { return None }
        //println!("Mid  low {:?} up {:?}    {:?}\n    {:?}", low, up, tmp[mid as usize], compare_once_a_b(&tmp[mid as usize], &low, &up));
        match compare_once_a_b(&tmp[mid as usize], &low, &up) {
            -1 => if res_buf.is_some() { return res_buf } else { end = mid - 1 },
            0  => return Some(mid as usize),
            _  => { res_buf = Some(mid as usize); start = mid + 1 }
        }
    }
    return Some((end) as usize);
}

fn compare_once_a_b(pu: &PreUnifier, low: &usize, up: &usize) -> isize {
    match pu {
        SingleCase(_, in_low, _) | MultipleCase(_, _, _, in_low, _, _) => {
            if low <= in_low && up > in_low { 1 } else if low >= in_low && up <= in_low { 0 } else { -1 }  }
    }
}

#[test]
fn fff() {
    let t = vec![SingleCase(0, 0, 10), SingleCase(2, 2, 11), MultipleCase(4,5, 4, 5,14, 15), SingleCase(12, 12, 22)];
    assert_eq!(Some(3usize), find_index_next_overlapping_once_a_b(&t, 0, 30, 0));
    assert_eq!(Some(2usize), find_index_next_overlapping_once_a_b(&t, 0, 10, 0));
    assert_eq!(Some(1usize), find_index_next_overlapping_once_a_b(&t, 2, 3, 0));
    assert_eq!(None, find_index_next_overlapping_once_a_b(&t, 1, 1, 0));
    assert_eq!(None, find_index_next_overlapping_once_a_b(&t, 3, 10, 0));

    let t = vec![
        MultipleCase(0,2, 0, 10, 3, 13),
        SingleCase(3, 3, 13),
        MultipleCase(4,6,3, 13, 12, 22),
        SingleCase(12, 12, 22)
    ];
    assert_eq!(Some(1usize), find_index_next_overlapping_once_a_b(&t, 3, 10, 0));

    let mut obs_seq = ObservationSequence::init();
    obs_seq.observations = vec![Literal(0,0), Interval(2,4,0, 1), Literal(6,1)];
    let x = once_a_b(vec![Single(0), Multiple(2,4), Single(6)], TimeInterval::new(TS::FINITE(0), TS::FINITE(6)), &mut obs_seq);
    println!("{:?}", flatten_range(x));

    relevance(&vec![Single(0), Multiple(2,40), Single(60)]);
    relevance(&vec![Single(0), Multiple(2,400), Single(600)]);
    relevance(&vec![Single(0), Multiple(2,4), Single(6)]);
}

fn flatten_range(v: Vec<Range<usize>>) -> Vec<usize> {
    v.into_iter().flat_map(|r| {
        (r.start..r.end).collect::<Vec<usize>>()
    }).collect()
}