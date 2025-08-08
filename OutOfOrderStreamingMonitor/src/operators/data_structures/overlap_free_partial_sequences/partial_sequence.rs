#![allow(dead_code)]
use crate::types::Intervals;
use crate::types::Intervals::{Interval, Literal};

pub fn compare(interval : &Intervals, time_point : usize) -> i8 {
    match interval {
        Interval(a, b) => if time_point < *a as usize { -1 } else if time_point > *b as usize { 1 } else { 0 },
        Literal(a) => if time_point < *a as usize { -1 } else if time_point > *a as usize { 1 } else { 0 },
    }
}

pub fn find_index_neg(tmp : &Vec<Intervals>, k: usize) -> Option<usize> {
    if tmp.len() == 0 { return None }
    let mut start = 0i64;
    let mut end = (tmp.len() - 1) as i64;
    // Traverse the search space
    while start <= end {
        let mid = (start + end) / 2;
        if mid < 0 { return None; }

        let comp = compare(&tmp[mid as usize], k);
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

pub trait ReducedSatisfactionDs {
    fn empty() -> Self;
    fn insert(self: &mut Self, time_point: usize) -> Option<Intervals>;
    fn get_seq_suffix(self: &Self, time_point: usize) -> Option<Intervals>;
    fn get_suffix(self: &mut Self, tp: usize) -> Option<Intervals>;
    fn get_seq_prefix(self: &Self, tp: usize) -> Option<Intervals>;
    fn get_prefix(self: &mut Self, tp: usize) -> Option<Intervals>;
    fn contains(self: &mut Self, tp: usize) -> bool;
    fn has_gap(self: &mut Self, inclusive_bound: usize) -> Option<usize>;
    fn clean_up(self: &mut Self, time_point: usize);
}

#[derive(Hash, Default, Clone, Eq, PartialEq, PartialOrd, Ord, Debug)]
pub struct PartialSequence {
    pub(crate) satisfactions: Vec<Intervals>,
}

impl ReducedSatisfactionDs for PartialSequence {
    fn empty() -> Self { PartialSequence { satisfactions: Vec::with_capacity(8) } }

    fn insert(&mut self, time_point: usize) -> Option<Intervals> {
        if self.satisfactions.is_empty() {
            let tmp = Literal(time_point as u64);
            self.satisfactions.push(tmp);
            return Some(tmp);
        }

        let length = self.satisfactions.len() - 1;
        let prev_max = &self.satisfactions[length];
        if compare(prev_max, time_point) == 1 {
            let min_val = prev_max.minimum_of();
            let max_val = prev_max.maximum_of();

            return if max_val == (time_point - 1) as u64 {
                let val = Interval(min_val, time_point as u64);
                self.satisfactions[length] = val;
                Some(val)
            } else {
                let val = Literal(time_point as u64);
                self.satisfactions.push(val);
                Some(val)
            }
        }

        let prev_min = &self.satisfactions[0];
        if compare(prev_min, time_point) == -1 {
            let min_val = prev_min.minimum_of();
            let max_val = prev_min.maximum_of();

            return if min_val == (time_point + 1) as u64 {
                let val = Interval(time_point as u64, max_val);
                self.satisfactions[0] = val;
                Some(val)
            } else {
                let val = Literal(time_point as u64);
                self.satisfactions.insert(0, val);
                Some(val)
            }
        }

        let index = find_index_neg(&self.satisfactions, time_point).unwrap_or(0);
        if index == 0 { return None; }

        let succ = match self.satisfactions[index] {
            Literal(a) => a == time_point as u64,
            Interval(a, b) => time_point as u64 <= b && time_point as u64 >= a
        };

        if succ { return None; }

        let left_connect = compare(&self.satisfactions[index-1], time_point-1) == 0;
        let right_connect = compare(&self.satisfactions[index], time_point+1) == 0;

        if left_connect && right_connect {
            let left_border = self.satisfactions[index-1].minimum_of();
            let right_border = self.satisfactions[index].maximum_of();
            let val = Interval(left_border, right_border);
            self.satisfactions[index] = val;
            self.satisfactions.remove(index - 1);
            return Some(val);
        } else if left_connect {
            let new_low = self.satisfactions[index - 1].minimum_of();
            let new_elem = Interval(new_low, time_point as u64);
            self.satisfactions[index - 1] = new_elem;
            return Some(new_elem);
        } else if right_connect {
            let new_elem = Interval(time_point as u64, self.satisfactions[index].maximum_of());
            self.satisfactions[index] = new_elem;
            return Some(new_elem)
        } else {
            let val = Literal(time_point as u64);
            self.satisfactions.insert(index, val);
            return Some(val);
        }
    }

    // cutoff at tp
    fn get_seq_suffix(self: &Self, tp: usize) -> Option<Intervals> {
        if let Some(index) = find_index_neg(&self.satisfactions, tp) {
            if index == self.satisfactions.len() { None } else {
                match self.satisfactions[index] {
                    Literal(a) => {
                        if tp == a as usize {
                            Some(Literal(a))
                        } else if tp+1 == a as usize {
                            Some(Interval(tp as u64, a))
                        } else { None }
                    }
                    Interval(a, b) => {
                        if tp >= a as usize && tp <= b as usize {
                            Some(Interval(a, b))
                        } else if tp + 1 == a as usize {
                            Some(Interval(tp as u64, b))
                        } else { None }
                    }
                }
            }
        } else { None }
    }

    // cutoff at tp but do not connect
    fn get_suffix(self: &mut Self, tp: usize) -> Option<Intervals> {
        if let Some(index) = find_index_neg(&self.satisfactions, tp) {
            if index == self.satisfactions.len() { None } else {
                Some(self.satisfactions[index])
            }
        } else { None }
    }

    fn get_seq_prefix(self: &Self, tp: usize) -> Option<Intervals> {
        fn _inner(satisfaction: &Vec<Intervals>, index: usize, tp: usize) -> Option<Intervals> {
            match satisfaction[index-1] {
                Literal(a) => {
                    if a as usize == tp { Some(Literal(a)) } else if (a+1) as usize == tp { Some(Interval(a, tp as u64)) } else { None }
                }
                Interval(a, b) => {
                    if b as usize == tp || (b + 1) as usize == tp { Some(Interval(a, tp as u64)) } else { None }
                }
            }
        }

        if let Some(ind) = find_index_neg(&self.satisfactions, tp) {
            let index = if ind == self.satisfactions.len() { ind-1 } else { ind };
            let has_pred = index > 0;

            match self.satisfactions[index] {
                Literal(a) => {
                    if tp == a as usize { Some(Literal(a)) } else if (a+1) as usize == tp {
                        Some(Interval(a, tp as u64))
                    } else if tp < a as usize && has_pred {
                        _inner(&self.satisfactions, index, tp)
                    } else { None }
                }
                Interval(a, b) => {
                    if tp >= a as usize && (tp <= b as usize || (b + 1) as usize == tp) {
                        Some(if a == tp as u64 { Literal(a) } else { Interval(a, tp as u64) })
                    } else if tp < a as usize && has_pred {
                        _inner(&self.satisfactions, index, tp)
                    } else { None }
                }
            }
        } else { None }
    }

    // cutoff at tp but do not connect
    fn get_prefix(self: &mut Self, tp: usize) -> Option<Intervals> {
        if let Some(ind) = find_index_neg(&self.satisfactions, tp) {
            let index = if ind == self.satisfactions.len() { ind-1 } else { ind };
            let has_pred = index > 0;
            match self.satisfactions[index] {
                Literal(a) => {
                    if tp == a as usize || (a+1) as usize == tp {
                        Some(Literal(a))
                    } else if tp < a as usize && has_pred {
                        Some(self.satisfactions[index-1])
                    } else { None }
                }
                Interval(a, b) => {
                    if ((b+1) as usize == tp ) || tp >= a as usize && tp <= b as usize{
                        Some(Interval(a,b))
                    } else if tp < a as usize && has_pred {
                        Some(self.satisfactions[index-1])
                    } else { None }
                }
            }
        } else { None }
    }

    fn contains(self: &mut Self, tp: usize) -> bool {
        if let Some(index) = find_index_neg(&self.satisfactions, tp) {
            if index == self.satisfactions.len() { false } else {
                match self.satisfactions[index] {
                    Literal(a) => {tp == a as usize }
                    Interval(a, b) => {tp >= a as usize && tp <= b as usize}
                }
            }
        } else { false }
    }

    fn has_gap(self: &mut Self, inclusive_bound: usize) -> Option<usize> {
        if let Some(index) = find_index_neg(&self.satisfactions, inclusive_bound) {
            if index == self.satisfactions.len() { return Some(inclusive_bound) }

            match self.satisfactions[index] {
                Literal(x) => {
                    if inclusive_bound == x as usize { None } else {
                        if x == 0 { None } else { Some(x as usize - 1) }
                    }
                }
                Interval(x, _) => {
                    if x == 0 { None } else { Some(x as usize - 1) }
                }
            }
        } else { None }
    }

    fn clean_up(self: &mut Self, tp: usize) {
        if let Some(index) = find_index_neg(&self.satisfactions, tp) {
            // handle index
            if index == self.satisfactions.len() {
                self.satisfactions.clear();
                return;
            }

            let (update_index, new_elem) = match self.satisfactions[index] {
                Literal(a) => {
                    if tp < a as usize { (true, Literal(a)) } else { (false, Literal(0)) }
                }
                Interval(a, b) => {
                    if b as usize == tp || tp > b as usize {
                        (false, Literal(0))
                    } else if tp+1 == b as usize {
                        (true, Literal(b))
                    } else if tp < a as usize {
                        (true, Interval(a, b))
                    } else {
                        (true, Interval((tp + 1) as u64, b))
                    }
                }
            };

            let _ = self.satisfactions.drain(..=index);

            if update_index { self.satisfactions.insert(0, new_elem); }
        }
    }
}


#[cfg(test)]
mod test {
    use itertools::Itertools;
    use crate::operators::data_structures::overlap_free_partial_sequences::partial_sequence::{PartialSequence, ReducedSatisfactionDs};
    use crate::types::Intervals::{Interval, Literal};

    #[test]
    fn has_gap() {
        let mut p = PartialSequence::empty();
        p.satisfactions = vec![Interval(5,10), Interval(12,20)];

        assert_eq!(Some(11), p.has_gap(11));
        assert_eq!(Some(4), p.has_gap(10));
        assert_eq!(Some(4), p.has_gap(5));
        assert_eq!(Some(4), p.has_gap(3));

        assert_eq!(Some(11), p.has_gap(12));
        assert_eq!(Some(11), p.has_gap(13));
        assert_eq!(Some(21), p.has_gap(21));
        assert_eq!(Some(11), p.has_gap(11));
    }

    #[test]
    fn get_seq_prefix() {
        let mut p = PartialSequence::empty();
        p.satisfactions = vec![Interval(5,10), Interval(12,20)];
        assert_eq!(Some(Interval(5, 11)), p.get_seq_prefix(11));
        assert_eq!(Some(Literal(12)), p.get_seq_prefix(12));
        assert_eq!(Some(Literal(5)), p.get_seq_prefix(5));
        assert_eq!(None, p.get_seq_prefix(4));
        assert_eq!(Some(Interval(12, 21)), p.get_seq_prefix(21));
        assert_eq!(Some(Interval(12,15)), p.get_seq_prefix(15));

        let mut p = PartialSequence::empty();
        p.satisfactions = vec![Interval(5,8), Literal(10), Interval(12,20)];
        assert_eq!(Some(Interval(10, 11)), p.get_seq_prefix(11));
        assert_eq!(Some(Literal(10)), p.get_seq_prefix(10));
        assert_eq!(Some(Literal(5)), p.get_seq_prefix(5));
    }

    #[test]
    fn get_prefix() {
        let mut p = PartialSequence::empty();
        p.satisfactions = vec![Interval(5,9), Literal(11), Interval(13,20)];

        assert_eq!(Some(Literal(11)), p.get_prefix(11));

        assert_eq!(Some(Interval(13,20)), p.get_prefix(13));
        assert_eq!(Some(Interval(13,20)), p.get_prefix(15));
        assert_eq!(Some(Interval(13,20)), p.get_prefix(20));

        assert_eq!(None, p.get_prefix(3));
        assert_eq!(Some(Interval(5,9)), p.get_prefix(5));
    }


    #[test]
    fn dedup() {
        let mut p = PartialSequence::empty();
        p.insert(0);
        for _ in 0..10 {
            p.insert(2);
        }
        println!("{:?}", p.satisfactions);

        let mut p = PartialSequence::empty();
        p.insert(2);
        for _ in 0..10 {
            p.insert(0);
        }
        println!("{:?}", p.satisfactions);
    }

    #[test]
    fn clean_up_test() {
        // given a time point of an advanced frontier or gap remove every satisfaction <= the given time point
        let data = vec![Interval(1,7), Literal(9), Interval(15, 56), Literal(58), Interval(60,78)];
        let mut ds_since = PartialSequence::empty();
        ds_since.satisfactions = data.clone();

        // both receive it is safe to drop everything including 0
        ds_since.clean_up(0);
        println!("After clean up 0: {:?}", ds_since.satisfactions);
        assert_eq!(ds_since.satisfactions, data.clone());


        // both receive the notification that time point 8 is a gap
        ds_since.clean_up(8);
        println!("After clean up 8: {:?}", ds_since.satisfactions);
        assert_eq!(ds_since.satisfactions, vec![Literal(9), Interval(15, 56), Literal(58), Interval(60,78)]);

        // both receive it is safe to drop everything including 20
        ds_since.clean_up(20);
        println!("After clean up 20: {:?}", ds_since.satisfactions);
        assert_eq!(ds_since.satisfactions, vec![Interval(21, 56), Literal(58), Interval(60,78)]);

        // both receive it is safe to drop everything including 100
        ds_since.clean_up(100);
        println!("After clean up 100: {:?}", ds_since.satisfactions);
        assert_eq!(ds_since.satisfactions, vec![]);
    }

    #[test]
    fn contains_test() {
        let data = vec![Interval(1, 7), Literal(9), Interval(15, 56), Literal(58), Interval(60, 78)];
        let mut ds = PartialSequence::empty();
        ds.satisfactions = data.clone();

        assert!(ds.contains(1));
        assert!(ds.contains(5));
        assert!(!ds.contains(8));
        assert!(ds.contains(9));

        assert!(ds.contains(30));
        assert!(!ds.contains(57));
        assert!(ds.contains(58));

        assert!(ds.contains(65));
        assert!(ds.contains(78));

        assert!(!ds.contains(100));
    }

    #[test]
    fn insert_property_in_order_gap_6() {
        let correct = vec![Interval(0,2), Interval(4,6)];

        let items = [0,1,2,4,5,6];
        for perm in items.iter().permutations(items.len()) {
            let mut ds = PartialSequence::empty();
            let mut ds1 = PartialSequence::empty();
            for i in perm {
                ds.insert(i.clone());
                ds1.insert(i.clone());
            }
            assert_eq!(ds.satisfactions, correct);
            assert_eq!(ds1.satisfactions, correct);
        }
    }

    #[test]
    fn insert_property_in_order_gap2_6() {
        let correct = vec![Literal(0), Literal(2), Interval(4,6), Literal(10)];

        let items = [0,2,4,5,6,10];
        for perm in items.iter().permutations(items.len()) {
            let mut ds = PartialSequence::empty();
            let mut ds1 = PartialSequence::empty();
            for i in perm {
                ds.insert(i.clone());
                ds1.insert(i.clone());
            }
            assert_eq!(ds.satisfactions, correct);
            assert_eq!(ds1.satisfactions, correct);
        }
    }

    #[test]
    fn insert_property_in_order_8() {
        let correct = vec![Interval(0,7)];

        let items = [0,1,2,3,4,5,6,7];
        for perm in items.iter().permutations(items.len()) {
            let mut ds = PartialSequence::empty();
            let mut ds1 = PartialSequence::empty();
            for i in perm {
                ds.insert(i.clone());
                ds1.insert(i.clone());
            }
            assert_eq!(ds.satisfactions, correct);
            assert_eq!(ds1.satisfactions, correct);
        }
    }

    #[test]
    fn insert_property_in_order_gap_8() {
        let correct = vec![Interval(0,2), Interval(4,6), Interval(8,9)];

        let items = [0,1,2,4,5,6,8,9];
        for perm in items.iter().permutations(items.len()) {
            let mut ds = PartialSequence::empty();
            let mut ds1 = PartialSequence::empty();
            for i in perm {
                ds.insert(i.clone());
                ds1.insert(i.clone());
            }
            assert_eq!(ds.satisfactions, correct);
            assert_eq!(ds1.satisfactions, correct);
        }
    }

    #[test]
    fn insert_property_in_order_gap2_8() {
        let correct = vec![Literal(0), Literal(2), Interval(4,6), Interval(10, 12)];

        let items = [0,2,4,5,6,10, 11, 12];
        for perm in items.iter().permutations(items.len()) {
            let mut ds = PartialSequence::empty();
            let mut ds1 = PartialSequence::empty();
            for i in perm {
                ds.insert(i.clone());
                ds1.insert(i.clone());
            }
            assert_eq!(ds.satisfactions, correct);
            assert_eq!(ds1.satisfactions, correct);
        }
    }

    #[test]
    fn insert_property_in_order_10() {
        let correct = vec![Interval(0,9)];

        let items = [0,1,2,3,4,5,6,7,8,9];
        for perm in items.iter().permutations(items.len()) {
            let mut ds = PartialSequence::empty();
            let mut ds1 = PartialSequence::empty();
            for i in perm {
                ds.insert(i.clone());
                ds1.insert(i.clone());
            }
            assert_eq!(ds.satisfactions, correct);
            assert_eq!(ds1.satisfactions, correct);
        }
    }

    #[test]
    fn insert_property_in_order_gap_10() {
        let correct = vec![Interval(0,2), Interval(4,6), Interval(8,9), Interval(100, 101)];

        let items = [0,1,2,4,5,6,8,9,100,101];
        for perm in items.iter().permutations(items.len()) {
            let mut ds = PartialSequence::empty();
            let mut ds1 = PartialSequence::empty();
            for i in perm {
                ds.insert(i.clone());
                ds1.insert(i.clone());
            }
            assert_eq!(ds.satisfactions, correct);
            assert_eq!(ds1.satisfactions, correct);
        }
    }

    #[test]
    fn insert_property_in_order_gap2_10() {
        let correct = vec![Literal(0), Literal(2), Interval(4,6), Interval(10, 12), Literal(14), Literal(16)];

        let items = [0,2,4,5,6,10,11,12,14,16];
        for perm in items.iter().permutations(items.len()) {
            let mut ds = PartialSequence::empty();
            let mut ds1 = PartialSequence::empty();
            for i in perm {
                ds.insert(i.clone());
                ds1.insert(i.clone());
            }
            assert_eq!(ds.satisfactions, correct);
            assert_eq!(ds1.satisfactions, correct);
        }
    }
}