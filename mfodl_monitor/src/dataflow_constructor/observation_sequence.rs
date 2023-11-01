#![allow(dead_code)]


use rustyline::completion::escape;
use dataflow_constructor::observation_sequence::InfinityIntervals::{InfInterval, Literal, Interval};

fn compare(interval : &InfinityIntervals, time_point : usize) -> i8 {
    match interval {
        Literal(a) => if time_point < *a { -1 } else if time_point > *a { 1 } else { 0 },
        Interval(a, b) => if time_point < *a { -1 } else if time_point > *b { 1 } else { 0 },
        InfInterval(a) => if time_point < *a { -1 } else { 0 },
    }
}

fn inside(interval : &InfinityIntervals, time_point : usize) -> bool {
    match interval {
        Literal(a) => *a == time_point,
        Interval(a, b) => time_point >= *a && time_point <= *b,
        InfInterval(a) => time_point >= *a,
    }
}

fn find_index(tmp : &Vec<(InfinityIntervals, InfinityIntervals)>, k: usize) -> Option<usize> {
    let mut start = 0i64;
    if tmp.is_empty() {
        return None
    }
    let mut end = (tmp.len() - 1) as i64;
    // Traverse the search space
    while start <= end {
        let mid = (start + end) / 2;
        // If k is found
        if mid < 0 {
            return None;
        }

        let comp = compare(&tmp[mid as usize].0, k);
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


#[derive(Hash, Eq, Clone, Debug, PartialEq, PartialOrd, Ord, Abomonation, Copy)]
pub enum InfinityIntervals {
    Literal(usize),
    Interval(usize, usize),
    InfInterval(usize)
}


pub trait TimeSeq {
    fn init(self: &mut Self) -> Self;
    fn insert(self: &mut Self, time_point : usize, time_stamp: usize);
    fn contains(&mut self, time_point: usize) -> bool;
    fn associated_interval_tp(&mut self, time_point : usize) -> InfinityIntervals;
    fn associated_interval_ts(&mut self, time_stamp : usize) -> InfinityIntervals;
}

pub struct ObservationSequence {
    pub(crate) observations: Vec<(InfinityIntervals, InfinityIntervals)>
}

impl TimeSeq for ObservationSequence {
    fn init(self: &mut Self) -> Self {
        let mut obs = Vec::with_capacity(64);
        obs.push((InfInterval(0), InfInterval(0)));
        ObservationSequence {
            observations: obs,
        }
    }

    fn insert(self: &mut Self, time_point: usize, time_stamp: usize) {
        // initial interval
        if self.observations.len() == 1 {
            if time_point == 0 { // split initial InfInterval [0,inf] 0 -> [0] [0,inf]
                let left_tp = Literal(time_point);
                let right_tp = InfInterval(time_point+1);

                let left_ts = Literal(time_stamp);
                let right_ts = InfInterval(time_stamp);

                self.observations[0] = (left_tp, left_ts);
                self.observations[1] = (right_tp, right_ts);
            } else { // split initial InfInterval [0,inf] tp -> [0,tp] [tp] [tp,inf]
                let left_tp = Interval(0, time_point-1);
                let middle_tp = Literal(time_point);
                let right_tp = InfInterval(time_point+1);

                let left_ts = Interval(0, time_stamp);
                let middle_ts = Literal(time_stamp);
                let right_ts = InfInterval(time_stamp);

                self.observations[0] = (left_tp, left_ts);
                self.observations[1] = (middle_tp, middle_ts);
                self.observations[2] = (right_tp, right_ts);
            }
            return;
        }

        // max case
        let length = self.observations.len()-1;
        if inside(&self.observations[length].0, time_point) {
            match self.observations[length] {
                (InfInterval(a_tp), InfInterval(b_ts)) => {
                    if time_point == a_tp { // new lower bound
                        let left_tp = Literal(time_point);
                        let right_tp = InfInterval(time_point+1);

                        let left_ts = Literal(time_stamp);
                        let right_ts = InfInterval(time_stamp);

                        self.observations[length] = (left_tp, left_ts);
                        self.observations.push((right_tp, right_ts));
                    } else { // new mid element
                        let left_tp = Interval(a_tp, time_point-1);
                        let middle_tp = Literal(time_point);
                        let right_tp = InfInterval(time_point+1);

                        let left_ts = Interval(b_ts, time_stamp);
                        let middle_ts = Literal(time_stamp);
                        let right_ts = InfInterval(time_stamp);

                        self.observations[length] = (left_tp, left_ts);
                        self.observations.push((middle_tp, middle_ts));
                        self.observations.push((right_tp, right_ts));
                    }
                }
                _ => {} // last element is always InfInterval
            }
            return;
        }

        // min case
        if inside(&self.observations[0].0, time_point) {
            match self.observations[length] {
                (Interval(a_tp, b_tp), Interval(a_ts, b_ts)) => {
                    if time_point == a_tp {
                        let left_tp = Literal(time_point);
                        let right_tp = Interval(time_point+1, b_tp);

                        let left_ts = Literal(time_stamp);
                        let right_ts = Interval(time_stamp, b_ts);

                        self.observations[0] = (right_tp, right_ts);
                        self.observations.insert(0, (left_tp, left_ts));
                    } else if time_point == b_tp {
                        let left_tp = Interval(a_tp, time_point-1);
                        let right_tp = Literal(time_point);

                        let left_ts = Interval(a_ts, time_stamp);
                        let right_ts = Literal(time_stamp);

                        self.observations[0] = (left_tp, left_ts);
                        self.observations.insert(0, (right_tp, right_ts));
                    } else {
                        let left_tp = Interval(a_tp, time_point-1);
                        let middle_tp = Literal(time_point);
                        let right_tp = Interval(time_point+1, b_tp);

                        let left_ts = Interval(a_ts, time_stamp);
                        let middle_ts = Literal(time_stamp);
                        let right_ts = Interval(time_stamp, b_ts);

                        self.observations[0] = (left_tp, left_ts);
                        self.observations.insert(1,(middle_tp, middle_ts));
                        self.observations.insert(2,(right_tp, right_ts));
                    }
                }
                _ => {}
            }
        }

        // search case

        todo!()
    }

    fn contains(&mut self, time_point: usize) -> bool {
        todo!()
    }

    fn associated_interval_tp(&mut self, time_point: usize) -> InfinityIntervals {
        todo!()
    }

    fn associated_interval_ts(&mut self, time_stamp: usize) -> InfinityIntervals {
        todo!()
    }
}


#[cfg(test)]
mod test_ds {
    use dataflow_constructor::observation_sequence::{inside, compare, find_index, InfinityIntervals};
    use dataflow_constructor::observation_sequence::InfinityIntervals::{Interval, InfInterval, Literal};

    #[test]
    fn test_binary_search() {
        let empty : Vec<(InfinityIntervals, InfinityIntervals)> = vec![];
        let single_literal : Vec<(InfinityIntervals, InfinityIntervals)> = vec![(Literal(10), Literal(10))];
        let single_interval : Vec<(InfinityIntervals, InfinityIntervals)> = vec![(Interval(10, 20), Interval(10, 20))];
        let single_infinterval : Vec<(InfinityIntervals, InfinityIntervals)> = vec![(InfInterval(10), InfInterval(10))];

        // lesser
        assert_eq!(find_index(&empty, 0), None);
        assert_eq!(find_index(&single_literal, 0), Some(0));
        assert_eq!(find_index(&single_interval, 0), Some(0));
        assert_eq!(find_index(&single_infinterval, 0), Some(0));

        // equal
        assert_eq!(find_index(&single_literal, 10), Some(0));
        assert_eq!(find_index(&single_interval, 10), Some(0));
        assert_eq!(find_index(&single_interval, 15), Some(0));
        assert_eq!(find_index(&single_infinterval, 10), Some(0));

        // greater
        assert_eq!(find_index(&single_literal, 100), Some(1));
        assert_eq!(find_index(&single_interval, 100), Some(1));
        assert_eq!(find_index(&single_interval, 150), Some(1));

    }

    #[test]
    fn test_compare() {
        // less
        assert_eq!(compare(&Literal(1), 0), -1);
        assert_eq!(compare(&Literal(100), 99), -1);
        assert_eq!(compare(&Interval(10,20), 9), -1);
        assert_eq!(compare(&Interval(102,200), 21), -1);
        assert_eq!(compare(&InfInterval(1), 0), -1);
        assert_eq!(compare(&InfInterval(10), 9), -1);

        // equal
        assert_eq!(compare(&Literal(1), 1), 0);
        assert_eq!(compare(&Literal(100), 100), 0);
        assert_eq!(compare(&Interval(10,20), 15), 0);
        assert_eq!(compare(&Interval(102,200), 121), 0);
        assert_eq!(compare(&InfInterval(1), 1), 0);
        assert_eq!(compare(&InfInterval(10), 19), 0);

        // greater
        assert_eq!(compare(&Literal(1), 2), 1);
        assert_eq!(compare(&Literal(100), 101), 1);
        assert_eq!(compare(&Interval(10,20), 115), 1);
        assert_eq!(compare(&Interval(102,200), 1121), 1);
        // no InfInterval cases since there is no timestamp greater inf
    }

    #[test]
    fn test_inside() {
        // not cases
        assert_eq!(inside(&Literal(1), 0), false);
        assert_eq!(inside(&Literal(100), 101), false);
        assert_eq!(inside(&Interval(10,20), 21), false);
        assert_eq!(inside(&Interval(102,200), 21), false);
        assert_eq!(inside(&InfInterval(1), 0), false);
        assert_eq!(inside(&InfInterval(10), 9), false);

        // corner cases
        assert_eq!(inside(&Literal(1), 1), true);
        assert_eq!(inside(&Literal(100), 100), true);
        assert_eq!(inside(&Interval(10,20), 20), true);
        assert_eq!(inside(&Interval(102,200), 102), true);
        assert_eq!(inside(&InfInterval(1), 1), true);
        assert_eq!(inside(&InfInterval(10), 10), true);

        // inside cases
        assert_eq!(inside(&Literal(10000), 10000), true);
        assert_eq!(inside(&Literal(0), 0), true);
        assert_eq!(inside(&Interval(10,20), 15), true);
        assert_eq!(inside(&Interval(102,200), 151), true);
        assert_eq!(inside(&InfInterval(1), 1), true);
        assert_eq!(inside(&InfInterval(10), 10), true);
    }

}