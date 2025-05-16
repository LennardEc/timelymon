use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::timeunits::TimeInterval;
use crate::types::{get_first_and_last, TransmissionRange};
use crate::types::TransmissionRange::{Multiple, Single};

pub type TruncationFunction = fn(Vec<TransmissionRange>, TimeInterval, &mut ObservationSequence) -> Vec<usize>;

pub fn once_0_inf(vec: Vec<TransmissionRange>, _interval: TimeInterval, _obs_seq: &mut ObservationSequence) -> Vec<usize> {
    if vec.len() == 1 {
        match vec.first().unwrap() {
            Single(a) => {vec![*a, *a]}
            Multiple((a,b)) => {vec![*a, *b]}
        }
    } else {
        let first = match vec.first().unwrap() {
            Single(a) | Multiple((a, _)) => {*a}
        };
        let last = match vec.last().unwrap() {
            Single(b) | Multiple((_, b)) => {*b}
        };
        vec![first, last]
    }
}

pub fn eventually_0_inf(vec: Vec<TransmissionRange>, _interval: TimeInterval, _obs_seq: &mut ObservationSequence) -> Vec<usize> {
    match vec.last().unwrap() { Single(b) | Multiple((_, b)) => {vec![*b]} }
}

pub fn once_0_b(vec: Vec<TransmissionRange>, interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<usize> {
    /*if vec.len() == 1 {

        let (last, first) = get_first_and_last(vec);
        if last == first { vec![last] } else {

        }
    } else {

    }*/

    todo!()
}