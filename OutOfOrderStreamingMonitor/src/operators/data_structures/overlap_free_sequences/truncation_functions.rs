use crate::operators::data_structures::observation_sequence::{find_index_tp, InfinityIntervals, ObservationSequence};
use crate::operators::data_structures::overlap_free_sequences::truncation_functions::Approximation::{Approx, Exact, Imprecise};
use crate::operators::data_structures::overlap_free_sequences::truncation_functions::IntermediateRepresentation::{Interval, Literal};
use crate::timeunits::TimeInterval;
use crate::types::{get_first_and_last, TransmissionRange};
use crate::types::TransmissionRange::{Multiple, Single};

pub type TruncationFunction = fn(Vec<TransmissionRange>, TimeInterval, &mut ObservationSequence) -> Vec<usize>;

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
    Exact(usize),
    Approx(usize, usize),
    Imprecise
}

impl Approximation {
    fn is_imprecise(self) -> bool {
        if let Imprecise = self { true } else { false }
    }
}

fn infinity_intervals_to_approximation(i: InfinityIntervals) -> Approximation {
    match i {
        InfinityIntervals::Literal(_, ts) => Exact(ts),
        InfinityIntervals::Interval(_, l_ts, _, u_ts) => Approx(l_ts, u_ts),
        InfinityIntervals::InfInterval(_, _) => Imprecise
    }
}

fn approximation_upper_bound(i: InfinityIntervals, bound: usize) -> Approximation {
    match i {
        InfinityIntervals::Literal(_, ts) => Exact(ts + bound),
        InfinityIntervals::Interval(_, l_ts, _, u_ts) => Approx(l_ts + bound, u_ts + bound),
        InfinityIntervals::InfInterval(_, _) => Imprecise
    }
}

fn lower_connect_upper(lower: Approximation, upper: Approximation) -> bool {
    match lower {
        Exact(low_ts) | Approx(low_ts, _) => {
            match upper {
                Exact(up_ts) | Approx(_, up_ts) => low_ts >= up_ts,
                Imprecise => false
            }
        }
        Imprecise => false
    }
}

pub fn once_0_b(vec: Vec<TransmissionRange>, interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<usize> {
    if vec.len() == 1 {
        let (last, first) = get_first_and_last(vec);
        // first identical case
        if last == first { vec![last] } else {
            let ts_first = obs_seq.observations[find_index_tp(&obs_seq.observations, first)];
            let ts_last  = obs_seq.observations[find_index_tp(&obs_seq.observations, last)];

            let lower = approximation_upper_bound(ts_first, interval.get_raw_end());
            let upper = infinity_intervals_to_approximation(ts_last);

            if lower_connect_upper(lower, upper) {
                vec![first, last]
            } else {
                // binary search inspired
                // evaluate tps in the middle => need early exit

                // find_connectors()
                  // find mid
                   // if (lower connect mid) and (mid connect upper) => vec![lower, mid, up]
                   // else if (lower connect mid) but not (mid connect upper) => find connector vec![lower, mid, ...., up]
                         // recursively call with   mid and up
                  // else if (lower not connect mid) and (mid connect upper) => find connector vec![lower, ...., mid, up]
                         // recursively call with   lower and mid
                  // else
                         // find highest tp between lower and mid that connect => low_mid
                         // find lowest tp between mid and upper hat connect => up_mid
                     // evaluate if low_mid and up_mid connect
                         // else recursively calls low_mid and up_mid
                vec![]
            }
        }
    } else {
        vec![]
    };

    todo!()
}

enum IntermediateRepresentation { Literal(usize), Interval(usize, usize) }

fn transmission_range_to_intermediate_representation(v: Vec<TransmissionRange>) -> Vec<IntermediateRepresentation> {
    v.into_iter()
        .map(|x| match x {
            Single(tp) => Literal(tp),
            Multiple(l_tp, h_tp) => Interval(l_tp, h_tp)})
        .collect()
}