use crate::operators::data_structures::satisfaction_sequence::shared_functions::{find_insert_index, relation, remove_loop};
use crate::operators::data_structures::satisfaction_sequence::types::{InsertPlacing, IntervalRelationsship};
use crate::types::{Intervals, TransmissionRange};
use crate::types::Intervals::{Interval, Literal};

pub fn compare(interval : &Intervals, time_point : usize) -> i8 {
    match interval {
        Interval(a, b) => if time_point < *a { -1 } else if time_point > *b { 1 } else { 0 },
        Literal(a) => if time_point < *a { -1 } else if time_point > *a { 1 } else { 0 },
    }
}

pub fn find_index_neg(tmp : &Vec<Intervals>, k: usize) -> Option<usize> {
    if tmp.len() == 0 { return None }
    let mut start = 0i64;
    let mut end = (tmp.len() - 1) as i64;
    while start <= end {
        let mid = (start + end) / 2;
        if mid < 0 { return None; }
        let comp = compare(&tmp[mid as usize], k);
        if comp == 0 { return Some(mid as usize); } else if comp == 1 { start = mid + 1; } else { end = mid - 1; }
    }
    return Some((end + 1) as usize);
}


#[derive(Hash, Default, Clone, Eq, PartialEq, PartialOrd, Ord, Debug)]
pub struct PartialSequence { pub(crate) satisfactions: Vec<Intervals> }

impl PartialSequence {
    pub(crate) fn empty() -> Self { PartialSequence { satisfactions: Vec::with_capacity(8) } }
    
    pub(crate) fn is_empty(&self) -> bool { self.satisfactions.is_empty() }
    
    pub(crate) fn insert(&mut self, time_point: usize) -> Option<Intervals> {
        if self.satisfactions.is_empty() {
            let tmp = Literal(time_point);
            self.satisfactions.push(tmp);
            return Some(tmp);
        }

        let length = self.satisfactions.len() - 1;
        let prev_max = &self.satisfactions[length];
        if compare(prev_max, time_point) == 1 {
            let min_val = prev_max.minimum_of();
            let max_val = prev_max.maximum_of();

            return if max_val == (time_point - 1)  {
                let val = Interval(min_val, time_point);
                self.satisfactions[length] = val;
                Some(val)
            } else {
                let val = Literal(time_point);
                self.satisfactions.push(val);
                Some(val)
            }
        }

        let prev_min = &self.satisfactions[0];
        if compare(prev_min, time_point) == -1 {
            let min_val = prev_min.minimum_of();
            let max_val = prev_min.maximum_of();

            return if min_val == (time_point + 1) {
                let val = Interval(time_point, max_val);
                self.satisfactions[0] = val;
                Some(val)
            } else {
                let val = Literal(time_point);
                self.satisfactions.insert(0, val);
                Some(val)
            }
        }

        let index = find_index_neg(&self.satisfactions, time_point).unwrap_or(0);
        if index == 0 { return None; }

        let succ = match self.satisfactions[index] {
            Literal(a) => a == time_point,
            Interval(a, b) => time_point <= b && time_point >= a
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
            let new_elem = Interval(new_low, time_point);
            self.satisfactions[index - 1] = new_elem;
            return Some(new_elem);
        } else if right_connect {
            let new_elem = Interval(time_point, self.satisfactions[index].maximum_of());
            self.satisfactions[index] = new_elem;
            return Some(new_elem)
        } else {
            let val = Literal(time_point);
            self.satisfactions.insert(index, val);
            return Some(val);
        }
    }

    pub(crate) fn range_insert(&mut self, range: TransmissionRange) -> Option<Intervals> {
        if range.is_single() { return self.insert(range.start()); }

        let new = match range {
            TransmissionRange::Single(a) => Literal(a),
            TransmissionRange::Multiple(a, b) => Interval(a,b)
        };

        return match find_insert_index(&self.satisfactions, new) {
            InsertPlacing::LowerBorder => {
                self.satisfactions.insert(0, new);
                Some(new)
            }
            InsertPlacing::UpperBorder => {
                self.satisfactions.push(new);
                Some(new)
            }
            InsertPlacing::Inside(adj_index) => {
                match relation(new,self.satisfactions[adj_index]) {
                    IntervalRelationsship::FullExtension => {
                        Some(merge_full(new, &mut self.satisfactions, adj_index))
                    }
                    IntervalRelationsship::LeftExtension => {
                        Some(merge_left(new, &mut self.satisfactions, adj_index).1)
                    }
                    IntervalRelationsship::RightExtension => {
                        Some(merge_right(new, &mut self.satisfactions, adj_index))
                    }
                    IntervalRelationsship::Less => {
                        self.satisfactions.insert(adj_index, new);
                        Some(to_intervals(range.start(), range.end()+1))
                    }
                    _ => None,
                }
            }
            _ => None
        };
    }

    // cutoff at tp
    pub(crate) fn get_seq_suffix(self: &Self, tp: usize) -> Option<Intervals> {
        if let Some(index) = find_index_neg(&self.satisfactions, tp) {
            if index == self.satisfactions.len() { None } else {
                match self.satisfactions[index] {
                    Literal(a) => {
                        if tp == a {
                            Some(Literal(a))
                        } else if tp+1 == a {
                            Some(Interval(tp, a))
                        } else { None }
                    }
                    Interval(a, b) => {
                        if tp >= a && tp <= b {
                            Some(Interval(a, b))
                        } else if tp + 1 == a {
                            Some(Interval(tp, b))
                        } else { None }
                    }
                }
            }
        } else { None }
    }

    // cutoff at tp but do not connect
    pub(crate) fn get_suffix(self: &mut Self, tp: usize) -> Option<Intervals> {
        if let Some(index) = find_index_neg(&self.satisfactions, tp) {
            if index == self.satisfactions.len() { None } else {
                Some(self.satisfactions[index])
            }
        } else { None }
    }

    pub(crate) fn get_seq_prefix(self: &Self, tp: usize) -> Option<Intervals> {
        fn _inner(satisfaction: &Vec<Intervals>, index: usize, tp: usize) -> Option<Intervals> {
            match satisfaction[index-1] {
                Literal(a) => {
                    if a == tp { Some(Literal(a)) } else if (a+1) == tp { Some(Interval(a, tp)) } else { None }
                }
                Interval(a, b) => {
                    if b == tp || (b + 1) == tp { Some(Interval(a, tp)) } else { None }
                }
            }
        }

        if let Some(ind) = find_index_neg(&self.satisfactions, tp) {
            let index = if ind == self.satisfactions.len() { ind-1 } else { ind };
            let has_pred = index > 0;

            match self.satisfactions[index] {
                Literal(a) => {
                    if tp == a { Some(Literal(a)) } else if (a+1) == tp {
                        Some(Interval(a, tp))
                    } else if tp < a && has_pred {
                        _inner(&self.satisfactions, index, tp)
                    } else { None }
                }
                Interval(a, b) => {
                    if tp >= a && (tp <= b || (b + 1) == tp) {
                        Some(if a == tp { Literal(a) } else { Interval(a, tp) })
                    } else if tp < a && has_pred {
                        _inner(&self.satisfactions, index, tp)
                    } else { None }
                }
            }
        } else { None }
    }

    // cutoff at tp but do not connect
    pub(crate) fn get_prefix(self: &mut Self, tp: usize) -> Option<Intervals> {
        if let Some(ind) = find_index_neg(&self.satisfactions, tp) {
            let index = if ind == self.satisfactions.len() { ind-1 } else { ind };
            let has_pred = index > 0;
            match self.satisfactions[index] {
                Literal(a) => {
                    if tp == a || (a+1) == tp {
                        Some(Literal(a))
                    } else if tp < a && has_pred {
                        Some(self.satisfactions[index-1])
                    } else { None }
                }
                Interval(a, b) => {
                    if ((b+1) == tp ) || tp >= a && tp <= b {
                        Some(Interval(a,b))
                    } else if tp < a && has_pred {
                        Some(self.satisfactions[index-1])
                    } else { None }
                }
            }
        } else { None }
    }

    pub(crate) fn has_gap(self: &mut Self, inclusive_bound: usize) -> Option<usize> {
        let index_opt = find_index_neg(&self.satisfactions, inclusive_bound);
        if index_opt.is_none() { return None }
        let index = index_opt.unwrap();
        if index == self.satisfactions.len() { return Some(inclusive_bound) }
        let val = self.satisfactions[index].minimum_of();
        if val == 0 { None } else { Some(val - 1)}
    }

    pub(crate) fn clean_up(self: &mut Self, tp: usize) {
        if let Some(index) = find_index_neg(&self.satisfactions, tp) {
            // handle index
            if index == self.satisfactions.len() {
                self.satisfactions.clear();
                return;
            }

            let (update_index, new_elem) = match self.satisfactions[index] {
                Literal(a) => {
                    if tp < a { (true, Literal(a)) } else { (false, Literal(0)) }
                }
                Interval(a, b) => {
                    if tp >= b {
                        (false, Literal(0))
                    } else if tp+1 == b {
                        (true, Literal(b))
                    } else if tp < a {
                        (true, Interval(a, b))
                    } else {
                        (true, Interval(tp + 1, b))
                    }
                }
            };

            let _ = self.satisfactions.drain(..=index);

            if update_index { self.satisfactions.insert(0, new_elem); }
        }
    }
}

fn to_intervals(a: usize, b: usize) -> Intervals {
    if a == b { Literal(a) } else { Interval(a,b) }
}

fn merge_left(new: Intervals, olds: &mut Vec<Intervals>, index: usize) -> (usize, Intervals) {
    if index > 0 {
        let pred = olds[index-1];
        if pred.maximum_of()+1 == new.minimum_of() || pred.maximum_of() >= new.minimum_of() {
            let succ = olds.remove(index);
            let range = to_intervals(new.minimum_of(), succ.maximum_of());
            olds[index-1] = succ.set_low(pred.minimum_of());
            (index-1, range)
        } else {
            let old = olds.get(index).unwrap();
            let range = to_intervals(new.minimum_of(), old.maximum_of());
            olds[index] = old.set_low(new.minimum_of());
            (index, range)
        }
    } else {
        let old = olds.get(index).unwrap();
        let range = to_intervals(new.minimum_of(), old.maximum_of());
        olds[index] = old.set_low(new.minimum_of());
        (index, range)
    }
}

fn merge_right(new: Intervals, olds: &mut Vec<Intervals>, index: usize) -> Intervals {
    let _ = remove_loop(new.maximum_of(), olds, index);
    if let Some(tmp) = olds.get(index) { olds[index] = tmp.set_up(new.maximum_of()) }
    to_intervals( olds[index].minimum_of(), new.maximum_of())
}

fn merge_full(new: Intervals, olds: &mut Vec<Intervals>, index: usize) -> Intervals {
    to_intervals(merge_left(new, olds, index).1.minimum_of(), merge_right(new, olds, index).maximum_of())
}





#[cfg(test)]
mod test {
    use itertools::Itertools;
    use crate::operators::data_structures::overlap_free_partial_sequences::partial_sequence::PartialSequence;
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