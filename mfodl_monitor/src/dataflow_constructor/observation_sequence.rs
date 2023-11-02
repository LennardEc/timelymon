#![allow(dead_code)]

use std::collections::HashSet;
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

fn binary_search(tmp : &Vec<(InfinityIntervals, InfinityIntervals)>, k: usize) -> Option<usize> {
    if tmp.is_empty() {
        return None
    }
    let mut start = 0i64;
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
    return None;
}

fn binary_search_ts(tmp : &Vec<(InfinityIntervals, InfinityIntervals)>, k: usize) -> Option<usize> {
    if tmp.is_empty() {
        return None
    }
    let mut start = 0i64;
    let mut end = (tmp.len() - 1) as i64;
    // Traverse the search space
    while start <= end {
        let mid = (start + end) / 2;
        // If k is found
        if mid < 0 {
            return None;
        }
        let comp = compare(&tmp[mid as usize].1, k);
        if comp == 0 {
            return Some(mid as usize);
        } else if comp == 1 {
            start = mid + 1;
        } else {
            end = mid - 1;
        }
    }
    return None;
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
    fn init() -> Self;
    fn insert(self: &mut Self, time_point : usize, time_stamp: usize);
    fn contains(&mut self, time_point: usize) -> Option<usize>;
    fn associated_interval_tp(&mut self, time_point : usize) -> InfinityIntervals;
    fn associated_interval_ts(&mut self, time_stamp : usize) -> InfinityIntervals;

    fn clean_up(&mut self, frontier_tp : usize);
}

pub struct ObservationSequence {
    pub(crate) observations: Vec<(InfinityIntervals, InfinityIntervals)>,
    received_tps: HashSet<usize>
}

impl TimeSeq for ObservationSequence {
    fn init() -> Self {
        let mut obs = Vec::with_capacity(64);
        obs.push((InfInterval(0), InfInterval(0)));
        ObservationSequence {
            observations: obs,
            received_tps: HashSet::new()
        }
    }

    fn insert(self: &mut Self, time_point: usize, time_stamp: usize) {
        if self.received_tps.contains(&time_point) {
            return
        } else {
           self.received_tps.insert(time_point);
        }

        // initial interval
        if self.observations.len() == 1 {
            //println!("Init case");
            if time_point == 0 { // split initial InfInterval [0,inf] 0 -> [0] [0,inf]
                let left_tp = Literal(time_point);
                let right_tp = InfInterval(time_point+1);

                let left_ts = Literal(time_stamp);
                let right_ts = InfInterval(time_stamp);

                self.observations[0] = (left_tp, left_ts);
                self.observations.push((right_tp, right_ts));
            } else { // split initial InfInterval [0,inf] tp -> [0,tp] [tp] [tp,inf]
                let left_tp = Interval(0, time_point-1);
                let middle_tp = Literal(time_point);
                let right_tp = InfInterval(time_point+1);

                let left_ts = Interval(0, time_stamp);
                let middle_ts = Literal(time_stamp);
                let right_ts = InfInterval(time_stamp);

                self.observations[0] = (left_tp, left_ts);
                self.observations.push((middle_tp, middle_ts));
                self.observations.push((right_tp, right_ts));
            }
            return;
        }

        // max case
        let length = self.observations.len()-1;
        if inside(&self.observations[length].0, time_point) {
            //println!("Max case");
            match self.observations[length] {
                (InfInterval(a_tp), InfInterval(b_ts)) => {
                    if time_point == a_tp { // new lower bound
                        //println!("     Left bound case");
                        let left_tp = Literal(time_point);
                        let right_tp = InfInterval(time_point+1);

                        let left_ts = Literal(time_stamp);
                        let right_ts = InfInterval(time_stamp);

                        self.observations[length] = (left_tp, left_ts);
                        self.observations.push((right_tp, right_ts));
                    } else { // new mid element
                        //println!("     Right bound case");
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
            //println!("Min case");
            match self.observations[0] {
                (Interval(a_tp, b_tp), Interval(a_ts, b_ts)) => {
                    if time_point == a_tp {
                        //println!("     Left bound case");
                        let left_tp = Literal(time_point);
                        let right_tp = Interval(time_point+1, b_tp);

                        let left_ts = Literal(time_stamp);
                        let right_ts = Interval(time_stamp, b_ts);

                        if self.received_tps.contains(&(time_point+1)) {
                            self.observations[0] = (left_tp, left_ts);
                        } else {
                            self.observations[0] = (right_tp, right_ts);
                            self.observations.insert(0, (left_tp, left_ts));
                        }
                    } else if time_point == b_tp {
                        //println!("     Right bound case");
                        let left_tp = Interval(a_tp, time_point-1);
                        let right_tp = Literal(time_point);

                        let left_ts = Interval(a_ts, time_stamp);
                        let right_ts = Literal(time_stamp);

                        self.observations[0] = (left_tp, left_ts);
                        self.observations.insert(1, (right_tp, right_ts));
                    } else {
                        //println!("     Middle case");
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
            return;
        }

        // search case
        //println!("Search Case");
        let index = find_index(&self.observations, time_point).unwrap();
        let tp_elem = self.observations[index].0;
        let ts_elem = self.observations[index].1;

        match tp_elem {
            Interval(a_tp, b_tp) => {
                let mut a_ts = 0;
                let mut b_ts = 0;
                match ts_elem {
                    Interval(a, b) => {
                        a_ts = a;
                        b_ts = b
                    }
                    _ => {}
                }

                if time_point == a_tp {
                    //println!("   Left bound case");
                    let left_tp = Literal(time_point);
                    let right_tp = Interval(time_point+1, b_tp);

                    let left_ts = Literal(time_stamp);
                    let right_ts = Interval(time_stamp, b_ts);

                    if self.received_tps.contains(&(time_point+1)) {
                        self.observations[index] = (left_tp, left_ts);
                    } else {
                        self.observations[index] = (left_tp, left_ts);
                        self.observations.insert(index+1, (right_tp, right_ts));
                    }
                } else if time_point == b_tp {
                    //println!("   Right bound case");
                    let left_tp = Interval(a_tp, time_point-1);
                    let right_tp = Literal(time_point);

                    let left_ts = Interval(a_ts, time_stamp);
                    let right_ts = Literal(time_stamp);

                    self.observations[index] = (left_tp, left_ts);
                    self.observations.insert(index+1, (right_tp, right_ts));
                } else {
                    //println!("   Middle case");
                    let left_tp = Interval(a_tp, time_point-1);
                    let middle_tp = Literal(time_point);
                    let right_tp = Interval(time_point+1, b_tp);

                    let left_ts = Interval(a_ts, time_stamp);
                    let middle_ts = Literal(time_stamp);
                    let right_ts = Interval(time_stamp, b_ts);

                    self.observations[index] = (left_tp, left_ts);
                    self.observations.insert(index+1,(middle_tp, middle_ts));
                    self.observations.insert(index+2,(right_tp, right_ts));
                }
            }
            _ => {} // InfInitity handled by max case, and literal already handled
        }

    }

    // returns associated literal or none
    fn contains(&mut self, time_point: usize) -> Option<usize> {
        let index = binary_search(&self.observations, time_point);
        return if let Some(ind) = index {
            match self.observations[ind] {
                (Literal(_tp), Literal(ts)) => {
                    Some(ts)
                }
                _ => {
                    None
                }
            }
        } else {
            None
        }
    }

    fn associated_interval_tp(&mut self, time_point: usize) -> InfinityIntervals {
        return if let Some(interval) = binary_search(&self.observations, time_point) {
            let (_, ts_interval) = self.observations[interval];
            ts_interval
        } else {
           InfInterval(0)
        }
    }

    fn associated_interval_ts(&mut self, time_stamp: usize) -> InfinityIntervals {
        todo!()
    }

    fn clean_up(&mut self, frontier_tp: usize) { todo!() }
}


#[cfg(test)]
mod test_ds {
    use dataflow_constructor::observation_sequence::{inside, compare, find_index, InfinityIntervals, binary_search, binary_search_ts, ObservationSequence, TimeSeq};
    use dataflow_constructor::observation_sequence::InfinityIntervals::{Interval, InfInterval, Literal};
    extern crate itertools;
    use dataflow_constructor::observation_sequence::test_ds::itertools::Itertools;


    #[test]
    fn associated_interval_tp_test() {
        let intervals = vec![
            (Literal(0), Literal(0)),
            (Literal(1), Literal(1)),
            (Interval(2,99), Interval(1,100)),
            (Literal(100), Literal(100)),
            (Interval(101, 199), Interval(100, 200)),
            (Literal(200), Literal(200)),
            (InfInterval(201), InfInterval(200))
        ];

        let mut obs = ObservationSequence::init();
        obs.observations = intervals;

        assert_eq!(obs.associated_interval_tp(0), Literal(0));
        assert_eq!(obs.associated_interval_tp(1), Literal(1));
        assert_eq!(obs.associated_interval_tp(50), Interval(1,100));
        assert_eq!(obs.associated_interval_tp(100), Literal(100));
        assert_eq!(obs.associated_interval_tp(150), Interval(100, 200));
        assert_eq!(obs.associated_interval_tp(200), Literal(200));
        assert_eq!(obs.associated_interval_tp(250), InfInterval(200));

        let intervals1 = vec![
            (Literal(0), Literal(10)),
            (Literal(1), Literal(11)),
            (Literal(2), Literal(11)),
            (Literal(3), Literal(12)),
            (Literal(4), Literal(24)),
            (Literal(5), Literal(100)),
            (InfInterval(6), InfInterval(100))
        ];

        obs.observations = intervals1;

        assert_eq!(obs.associated_interval_tp(0), Literal(10));
        assert_eq!(obs.associated_interval_tp(1), Literal(11));
        assert_eq!(obs.associated_interval_tp(2), Literal(11));
        assert_eq!(obs.associated_interval_tp(3), Literal(12));
        assert_eq!(obs.associated_interval_tp(4), Literal(24));
        assert_eq!(obs.associated_interval_tp(5), Literal(100));
        assert_eq!(obs.associated_interval_tp(250), InfInterval(100));


    }

    #[test]
    fn contains_test() {
        let intervals = vec![
            (Literal(0), Literal(0)),
            (Literal(1), Literal(1)),
            (Interval(2,99), Interval(1,100)),
            (Literal(100), Literal(100)),
            (Interval(101, 199), Interval(100, 200)),
            (Literal(200), Literal(200)),
            (InfInterval(201), InfInterval(200))
        ];

        let mut obs = ObservationSequence::init();
        obs.observations = intervals;

        assert_eq!(obs.contains(0), Some(0));
        assert_eq!(obs.contains(1), Some(1));
        assert_eq!(obs.contains(50), None);
        assert_eq!(obs.contains(100), Some(100));
        assert_eq!(obs.contains(150), None);
        assert_eq!(obs.contains(200), Some(200));
        assert_eq!(obs.contains(250), None);

        let intervals1 = vec![
            (Literal(0), Literal(10)),
            (Literal(1), Literal(11)),
            (Literal(2), Literal(11)),
            (Literal(3), Literal(12)),
            (Literal(4), Literal(24)),
            (Literal(5), Literal(100)),
            (InfInterval(6), InfInterval(100))
        ];

        obs.observations = intervals1;

        assert_eq!(obs.contains(0), Some(10));
        assert_eq!(obs.contains(1), Some(11));
        assert_eq!(obs.contains(2), Some(11));
        assert_eq!(obs.contains(3), Some(12));
        assert_eq!(obs.contains(4), Some(24));
        assert_eq!(obs.contains(5), Some(100));
        assert_eq!(obs.contains(250), None);
    }

    #[test]
    fn insert_property() {
        let correct = vec![
            (Literal(0), Literal(0)),
            (Literal(1), Literal(1)),
            (Interval(2,99), Interval(1,100)),
            (Literal(100), Literal(100)),
            (Interval(101, 199), Interval(100, 200)),
            (Literal(200), Literal(200)),
            (InfInterval(201), InfInterval(200))
        ];

        let items = vec![(0,0), (1,1), (100,100), (200,200)];
        for perm in items.iter().permutations(items.len()) {
            let mut obs_seq = ObservationSequence::init();
            for (tp,ts) in perm {
                obs_seq.insert(tp.clone(), ts.clone());
            }
            assert_eq!(obs_seq.observations, correct);
        }
    }

    #[test]
    fn insert_property1() {
        let correct = vec![
            (Literal(0), Literal(0)),
            (Literal(1), Literal(1)),
            (Literal(2), Literal(2)),
            (Literal(3), Literal(3)),
            (Literal(4), Literal(4)),
            (Literal(5), Literal(5)),
            (Literal(6), Literal(6)),
            (Literal(7), Literal(7)),
            (Literal(8), Literal(8)),
            (Literal(9), Literal(9)),
            (InfInterval(10), InfInterval(9))
        ];

        let items = vec![(0,0), (1,1), (2,2), (3,3), (4,4), (5,5), (6,6), (7,7), (8,8), (9,9)];
        for perm in items.iter().permutations(items.len()) {
            let mut obs_seq = ObservationSequence::init();
            for (tp,ts) in perm {
                obs_seq.insert(tp.clone(), ts.clone());
            }
            assert_eq!(obs_seq.observations, correct);
        }
    }

    #[test]
    fn insert_property2() {
        let correct = vec![
            (Literal(0), Literal(10)),
            (Literal(1), Literal(11)),
            (Literal(2), Literal(11)),
            (Literal(3), Literal(12)),
            (Literal(4), Literal(24)),
            (Literal(5), Literal(100)),
            (InfInterval(6), InfInterval(100))
        ];

        let items = vec![(0,10), (1,11), (2,11), (3,12), (4,24), (5,100)];
        for perm in items.iter().permutations(items.len()) {
            let mut obs_seq = ObservationSequence::init();
            for (tp,ts) in perm {
                obs_seq.insert(tp.clone(), ts.clone());
            }
            assert_eq!(obs_seq.observations, correct);
        }
    }

    #[test]
    fn insert_property4() {
        let correct = vec![
            (Literal(0), Literal(10)),
            (Literal(1), Literal(10)),
            (Interval(2,99), Interval(10,1000)),
            (Literal(100), Literal(1000)),
            (Interval(101, 199), Interval(1000, 2000)),
            (Literal(200), Literal(2000)),
            (InfInterval(201), InfInterval(2000))
        ];

        let items = vec![(0,10), (1,10), (100,1000), (200,2000)];
        for perm in items.iter().permutations(items.len()) {
            let mut obs_seq = ObservationSequence::init();
            for (tp,ts) in perm {
                obs_seq.insert(tp.clone(), ts.clone());
            }
            assert_eq!(obs_seq.observations, correct);
        }
    }

    #[test]
    fn obs_seq_init() {
        let obs_seq = ObservationSequence::init();
        assert_eq!(obs_seq.observations, vec![(InfInterval(0), InfInterval(0))])
    }

    #[test]
    fn obs_seq_insert_init_case() {
        let mut obs_seq = ObservationSequence::init();
        obs_seq.insert(0, 1);
        assert_eq!(obs_seq.observations, vec![(Literal(0), Literal(1)), (InfInterval(1), InfInterval(1))]);

        obs_seq = ObservationSequence::init();
        obs_seq.insert(10, 11);
        assert_eq!(obs_seq.observations, vec![(Interval(0,9), Interval(0, 11)),(Literal(10), Literal(11)), (InfInterval(11), InfInterval(11))]);
    }

    #[test]
    fn test_binary_search() {
        let empty : Vec<(InfinityIntervals, InfinityIntervals)> = vec![];
        let single_literal : Vec<(InfinityIntervals, InfinityIntervals)> = vec![(Literal(10), Literal(10))];
        let single_interval : Vec<(InfinityIntervals, InfinityIntervals)> = vec![(Interval(10, 20), Interval(10, 20))];
        let single_infinterval : Vec<(InfinityIntervals, InfinityIntervals)> = vec![(InfInterval(10), InfInterval(10))];

        // lesser
        assert_eq!(binary_search(&empty, 0), None);
        assert_eq!(binary_search(&single_literal, 0), None);
        assert_eq!(binary_search(&single_interval, 0), None);
        assert_eq!(binary_search(&single_infinterval, 0), None);

        // equal
        assert_eq!(binary_search(&single_literal, 10), Some(0));
        assert_eq!(binary_search(&single_interval, 10), Some(0));
        assert_eq!(binary_search(&single_interval, 15), Some(0));
        assert_eq!(binary_search(&single_infinterval, 10), Some(0));

        // greater
        assert_eq!(binary_search(&single_literal, 100), None);
        assert_eq!(binary_search(&single_interval, 100), None);
        assert_eq!(binary_search(&single_interval, 150), None);

        let mixed_interval = vec![
            (Interval(0, 10), Interval(10, 100)),
            (Literal(11), Literal(110)),
            (Literal(12), Literal(120)),
            (Interval(13, 99), Interval(130, 990)),
            (InfInterval(100), InfInterval(1000))];

        assert_eq!(binary_search(&mixed_interval, 0), Some(0));
        assert_eq!(binary_search(&mixed_interval, 5), Some(0));
        assert_eq!(binary_search(&mixed_interval, 10), Some(0));

        assert_eq!(binary_search(&mixed_interval, 11), Some(1));
        assert_eq!(binary_search(&mixed_interval, 12), Some(2));

        assert_eq!(binary_search(&mixed_interval, 13), Some(3));
        assert_eq!(binary_search(&mixed_interval, 50), Some(3));
        assert_eq!(binary_search(&mixed_interval, 99), Some(3));

        assert_eq!(binary_search(&mixed_interval, 100), Some(4));
        assert_eq!(binary_search(&mixed_interval, 100000), Some(4));
        assert_eq!(binary_search(&mixed_interval, 100000000), Some(4));
    }

    #[test]
    fn test_binary_search_ts() {
        let empty : Vec<(InfinityIntervals, InfinityIntervals)> = vec![];
        let single_literal : Vec<(InfinityIntervals, InfinityIntervals)> = vec![(Literal(10), Literal(10))];
        let single_interval : Vec<(InfinityIntervals, InfinityIntervals)> = vec![(Interval(10, 20), Interval(10, 20))];
        let single_infinterval : Vec<(InfinityIntervals, InfinityIntervals)> = vec![(InfInterval(10), InfInterval(10))];

        // lesser
        assert_eq!(binary_search_ts(&empty, 0), None);
        assert_eq!(binary_search_ts(&single_literal, 0), None);
        assert_eq!(binary_search_ts(&single_interval, 0), None);
        assert_eq!(binary_search_ts(&single_infinterval, 0), None);

        // equal
        assert_eq!(binary_search_ts(&single_literal, 10), Some(0));
        assert_eq!(binary_search_ts(&single_interval, 10), Some(0));
        assert_eq!(binary_search_ts(&single_interval, 15), Some(0));
        assert_eq!(binary_search_ts(&single_infinterval, 10), Some(0));

        // greater
        assert_eq!(binary_search_ts(&single_literal, 100), None);
        assert_eq!(binary_search_ts(&single_interval, 100), None);
        assert_eq!(binary_search_ts(&single_interval, 150), None);

        let mixed_interval = vec![
            (Interval(0, 10), Interval(10, 100)),
            (Literal(11), Literal(110)),
            (Literal(12), Literal(120)),
            (Interval(13, 99), Interval(130, 990)),
            (InfInterval(100), InfInterval(1000))];

        assert_eq!(binary_search_ts(&mixed_interval, 0), None);
        assert_eq!(binary_search_ts(&mixed_interval, 5), None);

        assert_eq!(binary_search_ts(&mixed_interval, 10), Some(0));
        assert_eq!(binary_search_ts(&mixed_interval, 100), Some(0));
        assert_eq!(binary_search_ts(&mixed_interval, 11), Some(0));
        assert_eq!(binary_search_ts(&mixed_interval, 12), Some(0));

        assert_eq!(binary_search_ts(&mixed_interval, 110), Some(1));
        assert_eq!(binary_search_ts(&mixed_interval, 120), Some(2));

        assert_eq!(binary_search_ts(&mixed_interval, 130), Some(3));
        assert_eq!(binary_search_ts(&mixed_interval, 500), Some(3));
        assert_eq!(binary_search_ts(&mixed_interval, 990), Some(3));

        assert_eq!(binary_search_ts(&mixed_interval, 100000), Some(4));
        assert_eq!(binary_search_ts(&mixed_interval, 100000000), Some(4));
    }

    #[test]
    fn test_find_index() {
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

        let mixed_interval = vec![
            (Interval(0, 10), Interval(10, 100)),
            (Literal(11), Literal(110)),
            (Literal(12), Literal(120)),
            (Interval(13, 99), Interval(130, 990)),
            (InfInterval(100), InfInterval(1000))];

        assert_eq!(find_index(&mixed_interval, 0), Some(0));
        assert_eq!(find_index(&mixed_interval, 5), Some(0));
        assert_eq!(find_index(&mixed_interval, 10), Some(0));

        assert_eq!(find_index(&mixed_interval, 11), Some(1));
        assert_eq!(find_index(&mixed_interval, 12), Some(2));

        assert_eq!(find_index(&mixed_interval, 13), Some(3));
        assert_eq!(find_index(&mixed_interval, 50), Some(3));
        assert_eq!(find_index(&mixed_interval, 99), Some(3));

        assert_eq!(find_index(&mixed_interval, 100), Some(4));
        assert_eq!(find_index(&mixed_interval, 100000), Some(4));
        assert_eq!(find_index(&mixed_interval, 100000000), Some(4));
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