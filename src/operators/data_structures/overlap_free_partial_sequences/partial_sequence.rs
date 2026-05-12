use crate::operators::data_structures::satisfaction_sequence::shared_functions::{
    find_insert_index, relation, remove_loop,
};
use crate::operators::data_structures::satisfaction_sequence::types::{
    InsertPlacing, IntervalRelationsship,
};
use crate::types::Intervals::{Interval, Literal};
use crate::types::{Intervals, TransmissionRange};
use std::cmp::Ordering;

pub fn compare(interval: &Intervals, time_point: usize) -> Ordering {
    let (min, max) = match interval {
        Interval(a, b) => (*a, *b),
        Literal(a) => (*a, *a),
    };
    if time_point < min {
        Ordering::Greater
    } else if time_point > max {
        Ordering::Less
    } else {
        Ordering::Equal
    }
}

pub fn find_index_neg(tmp: &[Intervals], k: usize) -> Option<usize> {
    if tmp.is_empty() {
        return None;
    }

    let mut start = 0usize;
    let mut end = tmp.len();

    while start < end {
        let mid = start + (end - start) / 2;
        match compare(&tmp[mid], k) {
            Ordering::Equal => return Some(mid),
            Ordering::Less => start = mid + 1,
            Ordering::Greater => end = mid,
        }
    }
    Some(start)
}

#[derive(Hash, Default, Clone, Eq, PartialEq, PartialOrd, Ord, Debug)]
pub struct PartialSequence {
    pub(crate) satisfactions: Vec<Intervals>,
}

impl PartialSequence {
    pub(crate) fn empty() -> Self {
        PartialSequence {
            satisfactions: Vec::with_capacity(8),
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.satisfactions.is_empty()
    }

    pub(crate) fn insert(&mut self, time_point: usize) -> Option<Intervals> {
        if self.satisfactions.is_empty() {
            let tmp = Literal(time_point);
            self.satisfactions.push(tmp);
            return Some(tmp);
        }

        let length = self.satisfactions.len() - 1;
        let prev_max = &self.satisfactions[length];
        if compare(prev_max, time_point) == Ordering::Less {
            let min_val = prev_max.minimum_of();
            let max_val = prev_max.maximum_of();

            return if max_val + 1 == time_point {
                let val = Interval(min_val, time_point);
                self.satisfactions[length] = val;
                Some(val)
            } else {
                let val = Literal(time_point);
                self.satisfactions.push(val);
                Some(val)
            };
        }

        let prev_min = &self.satisfactions[0];
        if compare(prev_min, time_point) == Ordering::Greater {
            let min_val = prev_min.minimum_of();
            let max_val = prev_min.maximum_of();

            return if min_val == time_point + 1 {
                let val = Interval(time_point, max_val);
                self.satisfactions[0] = val;
                Some(val)
            } else {
                let val = Literal(time_point);
                self.satisfactions.insert(0, val);
                Some(val)
            };
        }

        let index = find_index_neg(&self.satisfactions, time_point).unwrap_or(0);
        if index == 0 {
            return None;
        }

        let already_contained = match self.satisfactions[index] {
            Literal(a) => a == time_point,
            Interval(a, b) => (a..=b).contains(&time_point),
        };
        if already_contained {
            return None;
        }

        let left_connect =
            compare(&self.satisfactions[index - 1], time_point - 1) == Ordering::Equal;
        let right_connect = compare(&self.satisfactions[index], time_point + 1) == Ordering::Equal;

        match (left_connect, right_connect) {
            (true, true) => {
                let left_border = self.satisfactions[index - 1].minimum_of();
                let right_border = self.satisfactions[index].maximum_of();
                let val = Interval(left_border, right_border);
                self.satisfactions[index] = val;
                self.satisfactions.remove(index - 1);
                Some(val)
            }
            (true, false) => {
                let new_low = self.satisfactions[index - 1].minimum_of();
                let new_elem = Interval(new_low, time_point);
                self.satisfactions[index - 1] = new_elem;
                Some(new_elem)
            }
            (false, true) => {
                let new_elem = Interval(time_point, self.satisfactions[index].maximum_of());
                self.satisfactions[index] = new_elem;
                Some(new_elem)
            }
            (false, false) => {
                let val = Literal(time_point);
                self.satisfactions.insert(index, val);
                Some(val)
            }
        }
    }

    pub(crate) fn range_insert(&mut self, range: TransmissionRange) -> Option<Intervals> {
        if range.is_single() {
            return self.insert(range.start());
        }

        let new = match range {
            TransmissionRange::Single(a) => Literal(a),
            TransmissionRange::Multiple(a, b) => Interval(a, b),
        };

        match find_insert_index(&self.satisfactions, new) {
            InsertPlacing::LowerBorder => {
                self.satisfactions.insert(0, new);
                Some(new)
            }
            InsertPlacing::UpperBorder => {
                self.satisfactions.push(new);
                Some(new)
            }
            InsertPlacing::Inside(adj_index) => {
                match relation(new, self.satisfactions[adj_index]) {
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
                        Some(to_intervals(range.start(), range.end()))
                    }
                    _ => None,
                }
            }
            _ => None,
        }
    }

    // cutoff at tp
    pub(crate) fn get_seq_suffix(&self, tp: usize) -> Option<Intervals> {
        let index = find_index_neg(&self.satisfactions, tp)?;
        if index == self.satisfactions.len() {
            return None;
        }

        match self.satisfactions[index] {
            Literal(a) if tp == a => Some(Literal(a)),
            Literal(a) if tp + 1 == a => Some(Interval(tp, a)),
            Interval(a, b) if tp >= a && tp <= b => Some(Interval(a, b)),
            Interval(a, b) if tp + 1 == a => Some(Interval(tp, b)),
            _ => None,
        }
    }

    // cutoff at tp but do not connect
    pub(crate) fn get_suffix(&self, tp: usize) -> Option<Intervals> {
        let index = find_index_neg(&self.satisfactions, tp)?;
        (index < self.satisfactions.len()).then(|| self.satisfactions[index])
    }

    pub(crate) fn get_seq_prefix(&self, tp: usize) -> Option<Intervals> {
        let ind = find_index_neg(&self.satisfactions, tp)?;
        let index = ind.min(self.satisfactions.len().saturating_sub(1));

        let check_pred = |idx: usize| -> Option<Intervals> {
            if idx == 0 {
                return None;
            }
            match self.satisfactions[idx - 1] {
                Literal(a) if a == tp => Some(Literal(a)),
                Literal(a) if a + 1 == tp => Some(Interval(a, tp)),
                Interval(a, b) if b == tp || b + 1 == tp => Some(Interval(a, tp)),
                _ => None,
            }
        };

        match self.satisfactions[index] {
            Literal(a) if tp == a => Some(Literal(a)),
            Literal(a) if a + 1 == tp => Some(Interval(a, tp)),
            Literal(a) if tp < a => check_pred(index),
            Interval(a, b) if tp >= a && tp <= b => {
                Some(if a == tp { Literal(a) } else { Interval(a, tp) })
            }
            Interval(_, b) if b + 1 == tp => {
                Some(Interval(self.satisfactions[index].minimum_of(), tp))
            }
            Interval(a, _) if tp < a => check_pred(index),
            _ => None,
        }
    }

    // cutoff at tp but do not connect
    pub(crate) fn get_prefix(&mut self, tp: usize) -> Option<Intervals> {
        let ind = find_index_neg(&self.satisfactions, tp)?;
        let index = ind.min(self.satisfactions.len().saturating_sub(1));
        let has_pred = index > 0;

        match self.satisfactions[index] {
            Literal(a) if tp == a || a + 1 == tp => Some(Literal(a)),
            Literal(a) if tp < a && has_pred => Some(self.satisfactions[index - 1]),
            Interval(a, b) if b + 1 == tp || (tp >= a && tp <= b) => Some(Interval(a, b)),
            Interval(a, _) if tp < a && has_pred => Some(self.satisfactions[index - 1]),
            _ => None,
        }
    }

    pub(crate) fn has_gap(&mut self, inclusive_bound: usize) -> Option<usize> {
        let index = find_index_neg(&self.satisfactions, inclusive_bound)?;
        if index == self.satisfactions.len() {
            return Some(inclusive_bound);
        }

        let val = self.satisfactions[index].minimum_of();
        (val != 0).then(|| val - 1)
    }

    pub(crate) fn clean_up(&mut self, tp: usize) {
        let Some(index) = find_index_neg(&self.satisfactions, tp) else {
            return;
        };

        if index == self.satisfactions.len() {
            self.satisfactions.clear();
            return;
        }

        let new_elem = match self.satisfactions[index] {
            Literal(a) if tp < a => Some(Literal(a)),
            Literal(_) => None,
            Interval(_, b) if tp >= b => None,
            Interval(_, b) if tp + 1 == b => Some(Literal(b)),
            Interval(a, b) if tp < a => Some(Interval(a, b)),
            Interval(_, b) => Some(Interval(tp + 1, b)),
        };

        let _ = self.satisfactions.drain(..=index);
        if let Some(elem) = new_elem {
            self.satisfactions.insert(0, elem);
        }
    }
}

fn to_intervals(a: usize, b: usize) -> Intervals {
    if a == b {
        Literal(a)
    } else {
        Interval(a, b)
    }
}

fn merge_left(new: Intervals, olds: &mut Vec<Intervals>, index: usize) -> (usize, Intervals) {
    if index > 0 {
        let pred = olds[index - 1];
        if pred.maximum_of() + 1 >= new.minimum_of() {
            let succ = olds.remove(index);
            let min_val = std::cmp::min(pred.minimum_of(), new.minimum_of());
            olds[index - 1] = succ.set_low(min_val);
            return (index - 1, olds[index - 1]);
        }
    }

    let min_val = std::cmp::min(olds[index].minimum_of(), new.minimum_of());
    olds[index] = olds[index].set_low(min_val);
    (index, olds[index])
}

fn merge_right(new: Intervals, olds: &mut Vec<Intervals>, index: usize) -> Intervals {
    let new_highest = new.maximum_of();
    // preserve current highest of the interval at index before removals
    let mut old_highest = olds[index].maximum_of();

    // remove any successor intervals that are bordering or overlapping the new range
    let remove_stack = remove_loop(new_highest, olds, index);
    // if we removed successors, update old_highest to reflect the furthest removed bound
    if !remove_stack.is_empty() {
        for rem in remove_stack {
            old_highest = std::cmp::max(old_highest, rem.maximum_of());
        }
    }

    let final_high = std::cmp::max(old_highest, new_highest);
    // update the stored interval upper bound to the merged maximum
    olds[index] = olds[index].set_up(final_high);
    to_intervals(olds[index].minimum_of(), final_high)
}

fn merge_full(new: Intervals, olds: &mut Vec<Intervals>, index: usize) -> Intervals {
    let (new_idx, left_range) = merge_left(new, olds, index);
    to_intervals(
        left_range.minimum_of(),
        merge_right(new, olds, new_idx).maximum_of(),
    )
}

#[cfg(test)]
mod test {
    use crate::operators::data_structures::overlap_free_partial_sequences::partial_sequence::PartialSequence;
    use crate::types::Intervals::{Interval, Literal};
    use crate::types::TransmissionRange::Multiple;
    use itertools::Itertools;

    #[test]
    fn has_gap() {
        let mut p = PartialSequence::empty();
        p.satisfactions = vec![Interval(5, 10), Interval(12, 20)];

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
        p.satisfactions = vec![Interval(5, 10), Interval(12, 20)];
        assert_eq!(Some(Interval(5, 11)), p.get_seq_prefix(11));
        assert_eq!(Some(Literal(12)), p.get_seq_prefix(12));
        assert_eq!(Some(Literal(5)), p.get_seq_prefix(5));
        assert_eq!(None, p.get_seq_prefix(4));
        assert_eq!(Some(Interval(12, 21)), p.get_seq_prefix(21));
        assert_eq!(Some(Interval(12, 15)), p.get_seq_prefix(15));

        let mut p = PartialSequence::empty();
        p.satisfactions = vec![Interval(5, 8), Literal(10), Interval(12, 20)];
        assert_eq!(Some(Interval(10, 11)), p.get_seq_prefix(11));
        assert_eq!(Some(Literal(10)), p.get_seq_prefix(10));
        assert_eq!(Some(Literal(5)), p.get_seq_prefix(5));
    }

    #[test]
    fn get_prefix() {
        let mut p = PartialSequence::empty();
        p.satisfactions = vec![Interval(5, 9), Literal(11), Interval(13, 20)];

        assert_eq!(Some(Literal(11)), p.get_prefix(11));

        assert_eq!(Some(Interval(13, 20)), p.get_prefix(13));
        assert_eq!(Some(Interval(13, 20)), p.get_prefix(15));
        assert_eq!(Some(Interval(13, 20)), p.get_prefix(20));

        assert_eq!(None, p.get_prefix(3));
        assert_eq!(Some(Interval(5, 9)), p.get_prefix(5));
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
        let data = vec![
            Interval(1, 7),
            Literal(9),
            Interval(15, 56),
            Literal(58),
            Interval(60, 78),
        ];
        let mut ds_since = PartialSequence::empty();
        ds_since.satisfactions = data.clone();

        // both receive it is safe to drop everything including 0
        ds_since.clean_up(0);
        println!("After clean up 0: {:?}", ds_since.satisfactions);
        assert_eq!(ds_since.satisfactions, data.clone());

        // both receive the notification that time point 8 is a gap
        ds_since.clean_up(8);
        println!("After clean up 8: {:?}", ds_since.satisfactions);
        assert_eq!(
            ds_since.satisfactions,
            vec![Literal(9), Interval(15, 56), Literal(58), Interval(60, 78)]
        );

        // both receive it is safe to drop everything including 20
        ds_since.clean_up(20);
        println!("After clean up 20: {:?}", ds_since.satisfactions);
        assert_eq!(
            ds_since.satisfactions,
            vec![Interval(21, 56), Literal(58), Interval(60, 78)]
        );

        // both receive it is safe to drop everything including 100
        ds_since.clean_up(100);
        println!("After clean up 100: {:?}", ds_since.satisfactions);
        assert_eq!(ds_since.satisfactions, vec![]);
    }

    #[test]
    fn insert_property_in_order_gap_6() {
        let correct = vec![Interval(0, 2), Interval(4, 6)];
        let items = [0, 1, 2, 4, 5, 6];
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
        let correct = vec![Literal(0), Literal(2), Interval(4, 6), Literal(10)];
        let items = [0, 2, 4, 5, 6, 10];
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
        let correct = vec![Interval(0, 7)];
        let items = [0, 1, 2, 3, 4, 5, 6, 7];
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
        let correct = vec![Interval(0, 2), Interval(4, 6), Interval(8, 9)];
        let items = [0, 1, 2, 4, 5, 6, 8, 9];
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
        let correct = vec![Literal(0), Literal(2), Interval(4, 6), Interval(10, 12)];
        let items = [0, 2, 4, 5, 6, 10, 11, 12];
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
        let correct = vec![Interval(0, 9)];
        let items = [0, 1, 2, 3, 4, 5, 6, 7, 8, 9];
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
        let correct = vec![
            Interval(0, 2),
            Interval(4, 6),
            Interval(8, 9),
            Interval(100, 101),
        ];
        let items = [0, 1, 2, 4, 5, 6, 8, 9, 100, 101];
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
        let correct = vec![
            Literal(0),
            Literal(2),
            Interval(4, 6),
            Interval(10, 12),
            Literal(14),
            Literal(16),
        ];
        let items = [0, 2, 4, 5, 6, 10, 11, 12, 14, 16];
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
    fn ttt() {
        /*
        Input range [Multiple(17, 18)]
        PSEQ [Interval(11, 24), Interval(29, 48)]
        PSEQ [Interval(11, 16), Interval(19, 24), Interval(29, 43)]
        New intervals [Interval(17, 24)]
         */

        let mut ds = PartialSequence {
            satisfactions: vec![Interval(11, 16), Interval(19, 24), Interval(29, 43)],
        };
        let y = ds.range_insert(Multiple(17, 18));
        assert_eq!(ds.satisfactions, vec![Interval(11, 24), Interval(29, 43)]);
        assert_eq!(Some(Interval(11, 24)), y);
    }

    #[test]
    fn ddd() {
        /*
        Input range [Multiple(17, 18)]
        PSEQ [Interval(11, 24), Interval(29, 48)]
        PSEQ [Interval(11, 16), Interval(19, 24), Interval(29, 43)]
        New intervals [Interval(17, 24)]
         */

        let mut ds = PartialSequence {
            satisfactions: vec![
                Interval(6, 8),
                Interval(11, 16),
                Interval(19, 24),
                Interval(29, 43),
            ],
        };
        let y = ds.range_insert(Multiple(4, 18));
        assert_eq!(ds.satisfactions, vec![Interval(4, 24), Interval(29, 43)]);
        assert_eq!(Some(Interval(4, 24)), y);
    }
}
