use std::cmp::{max,min};
use std::ops::Range;
use crate::operators::data_structures::satisfaction_sequence::satisfaction_sequence::SatsIntervals::{Interval, Literal};
use crate::operators::data_structures::satisfaction_sequence::shared_functions::{insert_inner, ranges_to_transmission_range};
use crate::operators::data_structures::satisfaction_sequence::types::SatsIntervals;
use crate::operators::data_structures::shared_functionalities::to_clean_up_or_not_to_clean_up;
use crate::operators::data_structures::types::CleanUp;
use crate::operators::data_structures::types::CleanUp::Keep;
use crate::types::{transmission_range_to_intervals, TransmissionRange};


pub fn join_left(new: SatsIntervals, olds: &mut Vec<SatsIntervals>, index: usize) -> Vec<Range<usize>> {
    let mut results = Vec::new();
    results.push(overlap(new, olds[index]));

    if index != 0 {
        let lowest = new.get_low();
        let mut running_index = index-1;
        loop {
            if let Some(pred) = olds.get(running_index) {
                if pred.get_up() < lowest { break } else {
                    if pred.get_low() >= lowest {
                        // last relevant element
                        results.push(overlap(new, pred.clone()));
                        break
                    } else {
                        results.push(pred.intervals_to_ranges());
                    }
                }
            } else { break }
            if running_index == 0 { break }
            running_index -= 1;
        }
    }
    results.reverse();
    results
}

fn collect_right(new: SatsIntervals, olds: &mut Vec<SatsIntervals>, index: usize) -> Vec<Range<usize>> {
    let highest = new.get_up();
    let mut running_index = index+1;
    let mut results = Vec::new();
    loop {
        if let Some(succ) = olds.get(running_index) {
            if highest < succ.get_low() { break } else {
                if succ.get_up() >= highest {
                    results.push(overlap(new, succ.clone()));
                    break
                } else {
                    results.push(succ.intervals_to_ranges());
                }
            }
        } else { break }
        running_index += 1;
    }
    results
}

pub fn join_right(new: SatsIntervals, olds: &mut Vec<SatsIntervals>, index: usize) -> Vec<Range<usize>> {
    let mut results = Vec::new();
    results.push(overlap(new, olds[index]));
    let mut res = collect_right(new, olds, index);
    results.append(&mut res);
    res
}

pub fn join_full(new: SatsIntervals, olds: &mut Vec<SatsIntervals>, index: usize) -> Vec<Range<usize>> {
    let mut results = join_left(new, olds, index);
    let mut res = collect_right(new, olds, index);
    results.append(&mut res);
    results
}



#[derive(Debug)]
pub enum JoinAdjOrdering {
    Less, Identical, Inside, LeftOverlapping, RightOverlapping, FullOverlapping, Greater
}

// the overlapping condition in join excludes bordering
pub fn compare_join_adj(existing_interval : &SatsIntervals, new_interval : SatsIntervals) -> JoinAdjOrdering {
    //println!("   ==> new {:?}     old {:?}", new_interval, existing_interval);
    match existing_interval {
        Literal(ex) => {
            match new_interval {
                Literal(a) => if *ex == a { JoinAdjOrdering::Identical } else if a < *ex { JoinAdjOrdering::Less } else { JoinAdjOrdering::Greater }
                Interval(a, b) => if *ex >= a && *ex <= b {
                    JoinAdjOrdering::FullOverlapping
                } else if b < *ex { JoinAdjOrdering::Less } else { JoinAdjOrdering::Greater }
            }
        }
        Interval(low, up) => {
            match new_interval {
                Literal(a) => {
                    if a >= *low && a <= *up {
                        JoinAdjOrdering::Inside
                    } else if a < *low { JoinAdjOrdering::Less } else { JoinAdjOrdering::Greater }
                }

                Interval(a, b) => if *low == a && b == *up {
                    JoinAdjOrdering::Identical
                } else if !(max(*low,a)..min(*up,b)+1).is_empty() {
                    if a < *low && b < *up {
                        JoinAdjOrdering::LeftOverlapping
                    } else if b > *up && *low > a {
                        JoinAdjOrdering::RightOverlapping
                    } else {
                        JoinAdjOrdering::FullOverlapping
                    }
                } else if b < *low { JoinAdjOrdering::Less } else { JoinAdjOrdering::Greater }
            }
        }
    }
}

#[derive(Debug)]
enum AdjResultJoin {
    OverlapResult(OverlapType), Identical, NoResult,
}

#[derive(Debug)]
pub enum OverlapType {
    Inside(usize), LeftOverlapping(usize), RightOverlapping(usize), FullOverlapping(usize)
}

fn find_join_index_inner(tmp : &Vec<SatsIntervals>, k: SatsIntervals) -> AdjResultJoin {
    let mut start = 0i64;
    let mut end = (tmp.len() - 1) as i64;
    // Traverse the search space
    while start <= end {
        let mid = (start + end) / 2;
        // If k is found
        match compare_join_adj(&tmp[mid as usize], k) {
            JoinAdjOrdering::Less => {end = mid - 1; }
            JoinAdjOrdering::Identical => {return AdjResultJoin::Identical; }
            JoinAdjOrdering::Inside => {return AdjResultJoin::OverlapResult(OverlapType::Inside(mid as usize))}
            JoinAdjOrdering::LeftOverlapping => {return AdjResultJoin::OverlapResult(OverlapType::LeftOverlapping(mid as usize));}
            JoinAdjOrdering::RightOverlapping => {return AdjResultJoin::OverlapResult(OverlapType::RightOverlapping(mid as usize));}
            JoinAdjOrdering::FullOverlapping => {return AdjResultJoin::OverlapResult(OverlapType::FullOverlapping(mid as usize));}
            JoinAdjOrdering::Greater => {start = mid + 1; }
        }
    }
    return AdjResultJoin::NoResult;
}

#[derive(Debug)]
pub enum JoinPlacing { Ignore, Identical, Overlap(OverlapType), }

// option is not expressive enough since overlapping should not be incremented by 0, but remain the same
pub fn find_join_index(tmp : &Vec<SatsIntervals>, k: SatsIntervals) -> JoinPlacing {
    match find_join_index_inner(tmp, k) {
        AdjResultJoin::OverlapResult(overlap_type) => JoinPlacing::Overlap(overlap_type),
        AdjResultJoin::Identical => JoinPlacing::Identical,
        AdjResultJoin::NoResult => JoinPlacing::Ignore
    }
}

pub struct SatisfactionSequenceData {
    satisfactions: Vec<SatsIntervals>,
    min: usize,
    max: usize
}

pub fn init_satisfaction_sequence() -> Box<dyn SatisfactionSequence> {
    Box::new(SatisfactionSequenceData { satisfactions: vec![], min: 0, max: 0, })
}

// store all satisfactions in a vector similar to partial sequence
// but with the support of set operations, to use in merged operations
pub trait SatisfactionSequence {
    fn insert(self: &mut Self, ranges: Vec<TransmissionRange>) -> Vec<TransmissionRange>;

    fn join(self: &mut Self, ranges: &Vec<TransmissionRange>) -> Vec<TransmissionRange>;
    // could be refined with enum type complete | partially | not
    //fn contains_time_point(self: &mut Self, to_find: usize) -> bool;

    fn clean_up_to(self: &mut Self, inclusive_cut_off: usize) -> CleanUp;
}

impl SatisfactionSequence for SatisfactionSequenceData {
    fn insert(self: &mut Self, ranges: Vec<TransmissionRange>) -> Vec<TransmissionRange> {
        insert_inner(&mut self.satisfactions, &mut self.min, &mut self.max, ranges)
    }

    fn join(self: &mut Self, ranges: &Vec<TransmissionRange>) -> Vec<TransmissionRange> {
        // duplicate free an sorted ranges
        // find all elements that are in the ranges and the data structure
        let mut results : Vec<TransmissionRange> = Vec::new();
        for range in ranges.into_iter() {
            if range.start() > self.max || range.end() < self.min { continue }
            let interval = transmission_range_to_intervals(range);
            match find_join_index(&self.satisfactions, interval) {
                JoinPlacing::Identical => { results.push(range.clone()); }
                JoinPlacing::Overlap(overlap_type) => {
                    let tmp_res = match overlap_type {
                        OverlapType::Inside(ind) => {
                            vec![overlap(interval, self.satisfactions[ind])]
                        }
                        OverlapType::LeftOverlapping(ind) => {
                            join_left(interval, &mut self.satisfactions, ind)
                        }
                        OverlapType::FullOverlapping(ind) => {
                            join_full(interval, &mut self.satisfactions, ind)
                        }
                        OverlapType::RightOverlapping(ind) => {
                            join_right(interval, &mut self.satisfactions, ind)
                        }
                    };
                    let mut res = ranges_to_transmission_range(tmp_res);
                    if !res.is_empty() { results.append(&mut res) }
                }
                JoinPlacing::Ignore => {}
            }
        }
        results
    }

    /*fn contains_time_point(self: &mut Self, to_find: usize) -> bool {
        if to_find < self.min || to_find > self.max { false } else {
            match find_join_index(&self.satisfactions, Literal(to_find)) {
                JoinPlacing::Identical | JoinPlacing::Overlap(_) => { true }
                JoinPlacing::Ignore => { false }
            }
        }
    }*/

    fn clean_up_to(self: &mut Self, inclusive_cut_off: usize) -> CleanUp {
        if to_clean_up_or_not_to_clean_up(Some(self.min), Some(self.max), inclusive_cut_off, self.satisfactions.len()) { return Keep }

        let mut opt_up: Option<usize> = None;
        let mut index = 0usize;
        loop {
            if let Some(elem) = self.satisfactions.get(index) {
                if inclusive_cut_off < elem.get_low() { break } else {
                    if elem.get_up() < inclusive_cut_off {
                        opt_up = Some(index);
                    } else {
                        if elem.get_low() > inclusive_cut_off { break } else {
                            if elem.is_literal() {
                                opt_up = Some(index);
                                break
                            } else {
                                if inclusive_cut_off+1 <= elem.get_up() {
                                    self.satisfactions[index] = elem.set_low(inclusive_cut_off+1);
                                } else {
                                    opt_up = Some(index);
                                }
                                break
                            }
                        }
                    }
                }
            } else { break }
            if index < self.satisfactions.len() { index += 1usize } else { break }
        }

        if let Some(up) = opt_up {
            if up+1 == self.satisfactions.len() {
                CleanUp::CleanUp
            } else {
                let _ = self.satisfactions.drain(0..=up);
                self.min = self.satisfactions[0].get_low();
                CleanUp::Keep
            }
        } else {
            CleanUp::Keep
        }
    }
}


pub fn overlap(join: SatsIntervals, existing: SatsIntervals) -> Range<usize> {
    match join {
        Literal(a) => { a..a+1 }
        Interval(low, up) => {
            match existing {
                Literal(a) => { a..a+1 }
                Interval(a, b) => { max(low,a)..min(up,b)+1 }
            }
        }
    }
}




#[cfg(test)]
mod test {
    use std::ops::Range;
    use itertools::Itertools;
    use crate::operators::data_structures::satisfaction_sequence::satisfaction_sequence::SatsIntervals::{Interval, Literal};
    use crate::operators::data_structures::satisfaction_sequence::satisfaction_sequence::{SatisfactionSequenceData, SatisfactionSequence};
    use crate::operators::data_structures::satisfaction_sequence::shared_functions::range_to_transmission_range;
    use crate::operators::data_structures::types::CleanUp;
    use crate::types::TransmissionRange;

    fn range_to_tr(x: Vec<Range<usize>>) -> Vec<TransmissionRange> {
        x.iter().flat_map(|x| range_to_transmission_range(x)).collect()
    }

    /*#[test]
    fn contains_time_point_test() {
        let mut x = SatisfactionSequenceData { satisfactions: vec![], min: usize::MAX, max: usize::MIN};
        x.insert(range_to_tr(vec![0..3, 4..6, 8..11]));

        assert_eq!(x.contains_time_point(0), true);
        assert_eq!(x.contains_time_point(3), false);

        assert_eq!(x.contains_time_point(8), true);
        assert_eq!(x.contains_time_point(11), false);

        let mut x = SatisfactionSequenceData { satisfactions: vec![], min: usize::MAX, max: usize::MIN};
        x.insert(range_to_tr(vec![1..3, 4..6, 8..11]));

        assert_eq!(x.contains_time_point(0), false);
        assert_eq!(x.contains_time_point(1), true);
        assert_eq!(x.contains_time_point(3), false);

        assert_eq!(x.contains_time_point(8), true);
        assert_eq!(x.contains_time_point(11), false);
    }*/


    #[test]
    fn insert_property_test_1() {
        let items: Vec<Range<usize>> = vec![0..1, 0..3, 4..5, 5..6, 8..11];
        let correct_state = vec![Interval(0,2), Interval(4,5), Interval(8,10)];
        let correct_output: Vec<usize> = vec![0,1,2,4,5,8,9,10];

        let mut c = 1usize;
        for perm in items.iter().permutations(items.len()) {
            println!("-----------Iter {c}---------------------");
            let mut x = SatisfactionSequenceData { satisfactions: vec![], min: usize::MAX, max: usize::MIN};
            let mut result = Vec::new();

            for i in perm {
                let res = x.insert(range_to_tr(vec![i.clone()]));
                for re in res {
                    for r in re {
                        result.push(r);
                    }
                }
            }
            result.sort();
            assert_eq!(x.satisfactions, correct_state);
            assert_eq!(result, correct_output);
            assert_eq!(x.min, 0);
            assert_eq!(x.max, 10);
            c += 1;
        }
    }

    #[test]
    fn insert_property_test_2() {
        let items: Vec<Range<usize>> = vec![0..1, 0..3, 4..5, 5..6, 2..11];
        let correct_state = vec![Interval(0,10)];
        let correct_output: Vec<usize> = vec![0,1,2,3,4,5,6,7,8,9,10];

        let mut c = 1usize;
        for perm in items.iter().permutations(items.len()) {
            println!("-----------Iter {c}---------------------");
            let mut x = SatisfactionSequenceData { satisfactions: vec![], min: usize::MAX, max: usize::MIN};
            let mut result = Vec::new();

            for i in perm {
                let res = x.insert(range_to_tr(vec![i.clone()]));
                for re in res {
                    for r in re {
                        result.push(r);
                    }
                }
            }
            result.sort();
            assert_eq!(x.satisfactions, correct_state);
            assert_eq!(result, correct_output);
            assert_eq!(x.min, 0);
            assert_eq!(x.max, 10);
            c += 1;
        }
    }

    #[test]
    fn insert_property_test_3() {
        let items: Vec<Range<usize>> = vec![0..1, 2..3, 4..5, 6..7, 8..9];
        let correct_state = vec![Literal(0), Literal(2), Literal(4), Literal(6), Literal(8)];
        let correct_output: Vec<usize> = vec![0,2,4,6,8];

        let mut c = 1usize;
        for perm in items.iter().permutations(items.len()) {
            println!("-----------Iter {c}---------------------");
            let mut x = SatisfactionSequenceData { satisfactions: vec![], min: usize::MAX, max: usize::MIN};
            let mut result = Vec::new();

            for i in perm {
                let res = x.insert(range_to_tr(vec![i.clone()]));
                for re in res {
                    for r in re {
                        result.push(r);
                    }
                }
            }
            result.sort();
            assert_eq!(x.satisfactions, correct_state);
            assert_eq!(result, correct_output);
            assert_eq!(x.min, 0);
            assert_eq!(x.max, 8);
            c += 1;
        }
    }

    #[test]
    fn insert_property_test_4() {
        let items: Vec<Range<usize>> = vec![0..1, 1..2, 2..3, 3..4, 4..5, 5..6];
        let correct_state = vec![Interval(0,5)];
        let correct_output: Vec<usize> = vec![0,1,2,3,4,5];

        let mut c = 1usize;
        for perm in items.iter().permutations(items.len()) {
            println!("-----------Iter {c}---------------------");
            let mut x = SatisfactionSequenceData { satisfactions: vec![], min: usize::MAX, max: usize::MIN};
            let mut result = Vec::new();

            for i in perm {
                let res = x.insert(range_to_tr(vec![i.clone()]));
                for re in res {
                    for r in re {
                        result.push(r);
                    }
                }
            }
            result.sort();
            assert_eq!(x.satisfactions, correct_state);
            assert_eq!(result, correct_output);
            assert_eq!(x.min, 0);
            assert_eq!(x.max, 5);
            c += 1;
        }
    }

    #[test]
    fn insert_property_test_5() {
        let items: Vec<Range<usize>> = vec![0..2, 2..4, 4..6];
        let correct_state = vec![Interval(0,5)];
        let correct_output: Vec<usize> = vec![0,1,2,3,4,5];

        let mut c = 1usize;
        for perm in items.iter().permutations(items.len()) {
            println!("-----------Iter {c}---------------------");
            let mut x = SatisfactionSequenceData { satisfactions: vec![], min: usize::MAX, max: usize::MIN};
            let mut result = Vec::new();

            for i in perm {
                let res = x.insert(range_to_tr(vec![i.clone()]));
                for re in res {
                    for r in re {
                        result.push(r);
                    }
                }
            }
            result.sort();
            assert_eq!(x.satisfactions, correct_state);
            assert_eq!(result, correct_output);
            assert_eq!(x.min, 0);
            assert_eq!(x.max, 5);
            c += 1;
        }
    }


    #[test]
    fn insert_batch_property_test() {
        let items: Vec<Vec<Range<usize>>> = vec![vec![0..2, 2..3, 4..6]];
        let correct_state = vec![Interval(0,2), Interval(4,5)];
        let correct_output: Vec<usize> = vec![0,1,2,4,5];

        let mut c = 1usize;
        for perm in items.iter().permutations(items.len()) {
            println!("-----------Iter {c}---------------------");
            let mut x = SatisfactionSequenceData { satisfactions: vec![], min: usize::MAX, max: usize::MIN};
            let mut result = Vec::new();

            for i in perm {
                let res = x.insert(range_to_tr(i.clone()));
                for re in res {
                    for r in re {
                        result.push(r);
                    }
                }
            }
            result.sort();
            assert_eq!(x.satisfactions, correct_state);
            assert_eq!(result, correct_output);
            assert_eq!(x.min, 0);
            assert_eq!(x.max, 5);
            c += 1;
        }
    }

    #[test]
    fn insert_batch_property_test_1() {
        let items: Vec<Vec<Range<usize>>> = vec![vec![0..2, 2..3, 4..6], vec![8..9], vec![7..12, 14..15]];
        let correct_state = vec![Interval(0,2), Interval(4,5), Interval(7,11), Literal(14)];
        let correct_output: Vec<usize> = vec![0,1,2,4,5,7,8,9,10,11,14];

        let mut c = 1usize;
        for perm in items.iter().permutations(items.len()) {
            println!("-----------Iter {c}---------------------");
            let mut x = SatisfactionSequenceData { satisfactions: vec![], min: usize::MAX, max: usize::MIN};
            let mut result = Vec::new();

            for i in perm {
                let res = x.insert(range_to_tr(i.clone()));
                for re in res {
                    for r in re {
                        result.push(r);
                    }
                }
            }
            result.sort();
            assert_eq!(x.satisfactions, correct_state);
            assert_eq!(result, correct_output);
            assert_eq!(x.min, 0);
            assert_eq!(x.max, 14);
            c += 1;
        }
    }


    #[test]
    fn property_join() {
        let items: Vec<Range<usize>> = vec![0..5, 5..11];
        let correct_output: Vec<usize> = vec![0,1,2,4,5,8,9,10];

        let mut c = 1usize;
        for perm in items.iter().permutations(items.len()) {
            println!("-----------Iter {c}---------------------");
            let mut x = SatisfactionSequenceData { satisfactions: vec![], min: usize::MAX, max: usize::MIN};
            x.insert(range_to_tr(vec![0..3, 4..6, 8..11]));

            let mut result = Vec::new();
            for i in perm {
                let res = x.join(&range_to_tr(vec![i.clone()]));
                for re in res {
                    for r in re {
                        result.push(r);
                    }
                }
            }
            result.sort();
            assert_eq!(result, correct_output);
            c += 1;
        }
    }

    #[test]
    fn property_join_1() {
        let items: Vec<Range<usize>> = vec![0..4, 10..11, 14..20];
        let correct_output: Vec<usize> = vec![0,1,2,10];

        let mut c = 1usize;
        for perm in items.iter().permutations(items.len()) {
            println!("-----------Iter {c}---------------------");
            let mut x = SatisfactionSequenceData { satisfactions: vec![], min: usize::MAX, max: usize::MIN};
            x.insert(range_to_tr(vec![0..3, 4..6, 8..11]));

            let mut result = Vec::new();
            for i in perm {
                let res = x.join(&range_to_tr(vec![i.clone()]));
                for re in res {
                    for r in re {
                        result.push(r);
                    }
                }
            }
            result.sort();
            assert_eq!(result, correct_output);
            c += 1;
        }
    }

    #[test]
    fn property_join_2() {
        let items: Vec<Vec<Range<usize>>> = vec![vec![0..4, 10..11], vec![12..20]];
        let correct_output: Vec<usize> = vec![0,1,2,10,12];

        let mut c = 1usize;
        for perm in items.iter().permutations(items.len()) {
            println!("-----------Iter {c}---------------------");
            let mut x = SatisfactionSequenceData { satisfactions: vec![], min: usize::MAX, max: usize::MIN};
            x.insert(range_to_tr(vec![0..3, 4..6, 8..11, 12..13]));

            let mut result = Vec::new();
            for i in perm {
                let res = x.join(&range_to_tr(i.clone()));
                for re in res {
                    for r in re {
                        result.push(r);
                    }
                }
            }
            result.sort();
            assert_eq!(result, correct_output);
            c += 1;
        }
    }

    #[test]
    fn property_join_3() {
        let items: Vec<Vec<Range<usize>>> = vec![vec![3..4, 11..12], vec![13..20]];
        let correct_output: Vec<usize> = vec![];

        let mut c = 1usize;
        for perm in items.iter().permutations(items.len()) {
            println!("-----------Iter {c}---------------------");
            let mut x = SatisfactionSequenceData { satisfactions: vec![], min: usize::MAX, max: usize::MIN};
            x.satisfactions = vec![Interval(0,2), Interval(4,5), Interval(8,10), Literal(12)];

            let mut result = Vec::new();
            for i in perm {
                let res = x.join(&range_to_tr(i.clone()));
                for re in res {
                    for r in re {
                        result.push(r);
                    }
                }
            }
            result.sort();
            assert_eq!(result, correct_output);
            c += 1;
        }
    }


    #[test]
    fn clean_up_test() {
        let mut x = SatisfactionSequenceData { satisfactions: vec![], min: usize::MAX, max: usize::MIN};
        x.insert(range_to_tr(vec![0..3, 4..6, 8..11, 12..13]));
        assert_eq!(x.min, 0);
        assert_eq!(x.max, 12);

        let res = x.clean_up_to(12);
        assert!(res==CleanUp::CleanUp);
    }

    #[test]
    fn clean_up_test_1() {
        let mut x = SatisfactionSequenceData { satisfactions: vec![], min: usize::MAX, max: usize::MIN};
        x.insert(range_to_tr(vec![0..3, 4..6, 8..11, 12..13]));
        assert_eq!(x.min, 0);
        assert_eq!(x.max, 12);

        x.clean_up_to(9);
        assert_eq!(x.satisfactions, vec![Literal(10), Literal(12)]);
        assert_eq!(x.min, 10);
        assert_eq!(x.max, 12);
    }

    #[test]
    fn clean_up_test_2() {
        let mut x = SatisfactionSequenceData { satisfactions: vec![], min: usize::MAX, max: usize::MIN};
        x.insert(range_to_tr(vec![0..3, 4..6, 8..11, 12..13]));
        assert_eq!(x.min, 0);
        assert_eq!(x.max, 12);

        x.clean_up_to(2);
        assert_eq!(x.satisfactions, vec![Interval(4,5), Interval(8, 10), Literal(12)]);
        assert_eq!(x.min, 4);
        assert_eq!(x.max, 12);
    }
}