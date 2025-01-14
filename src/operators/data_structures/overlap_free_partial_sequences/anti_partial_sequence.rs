#![allow(dead_code)]

use crate::operators::data_structures::overlap_free_partial_sequences::anti_partial_sequence::AntiIntervals::{InfInterval, Interval, Literal};

#[derive(Hash, Clone, Eq, PartialEq, PartialOrd, Ord, Debug)]
pub enum AntiIntervals {
    Literal(usize),
    Interval(usize, usize),
    InfInterval(usize)
}

pub fn compare(interval : &AntiIntervals, time_point : usize) -> i8 {
    match interval {
        Interval(a, b) => if time_point < *a { -1 } else if time_point > *b { 1 } else { 0 },
        Literal(a) => if time_point < *a { -1 } else if time_point > *a { 1 } else { 0 },
        InfInterval(a) => if time_point < *a { -1 } else { 0 }
    }
}

pub fn find_index_neg(tmp : &Vec<AntiIntervals>, k: usize) -> Option<usize> {
    if tmp.len() == 1 { return Some(0) }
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
            end = mid-1;
        }
    }
    return Some((end + 1) as usize);
}

pub fn find_existing_element(tmp : &Vec<AntiIntervals>, k: usize) -> Option<usize> {
    if tmp.len() == 1 { return Some(0) }
    if let Some(index) = find_index_neg(tmp, k) {
        return match tmp[index] {
            Literal(a) => {
                if k == a { Some(index) } else { None }
            }
            Interval(a, b) => {
                if k >= a && k <= b { Some(index) } else { None }
            }
            InfInterval(a) => {
                if k >= a { Some(index) } else { None }
            }
        }
    } else { None }
}


pub trait AntiSatisfactionDs {
    fn empty() -> Self;
    fn insert(self: &mut Self, time_point: usize);
    fn get_seq_suffix(self: &Self, time_point: usize) -> Option<AntiIntervals>;
    fn get_suffix(self: &mut Self, tp: usize) -> Option<AntiIntervals>;
    fn get_seq_prefix(self: &Self, tp: usize) -> Option<AntiIntervals>;
    // cutoff at tp but do not connect
    fn get_prefix(self: &mut Self, tp: usize) -> Option<AntiIntervals>;
    fn contains(self: &mut Self, tp: usize) -> bool;
    fn has_gap(self: &mut Self, inclusive_bound: usize) -> Option<usize>;
    fn clean_up(self: &mut Self, time_point: usize);
}

#[derive(Hash, Default, Clone, Eq, PartialEq, PartialOrd, Ord, Debug)]
pub struct AntiPartialSequence {
    pub(crate) satisfactions: Vec<AntiIntervals>,
    pub(crate) init: bool
}
impl AntiSatisfactionDs for AntiPartialSequence {
    fn empty() -> Self {
        let mut vec = Vec::with_capacity(8);
        vec.push(InfInterval(0));
        AntiPartialSequence { satisfactions: vec, init: false}
    }

    fn insert(&mut self, time_point: usize) {
        // add directly if empty
        if !self.init {
            self.init = true;
            return if time_point == 0 {
                self.satisfactions[0] = InfInterval(1);
            } else {
                if time_point == 1 {
                    self.satisfactions[0] = Literal(0);
                    self.satisfactions.push(InfInterval(2));
                } else {
                    self.satisfactions[0] = Interval(0, time_point-1);
                    self.satisfactions.push(InfInterval(time_point+1));
                }
            }
        }

        let length = self.satisfactions.len() - 1;
        let prev_max = &&self.satisfactions[length];
        let max_elem = compare(prev_max, time_point);
        // if new tp is bigger than prev max
        // and new tp is prev_max+1 merge
        // else append literal at the end
        if max_elem == 1 || max_elem == 0 {
            return if let InfInterval(new_elem) = prev_max {
                if *new_elem == time_point {
                    self.satisfactions[length] = InfInterval(time_point+1)
                } else {
                    if *new_elem+1 == time_point {
                        self.satisfactions[length] = Literal(*new_elem);
                        self.satisfactions.push(InfInterval(time_point+1))
                    } else {
                        self.satisfactions[length] = Interval(*new_elem, time_point-1);
                        self.satisfactions.push(InfInterval(time_point+1))
                    }
                }
            };
        }

        let prev_min = &&self.satisfactions[0].clone();
        let min_elem = compare(prev_min, time_point);
        // if new tp is smaller than curr_min
        // and new tp is prev_min-1 then merge
        // else insert literal
        if min_elem == -1 || min_elem == 0 {
            return match prev_min {
                Literal(a) => {
                    if time_point == *a {
                        self.satisfactions.remove(0);
                    }
                }
                Interval(a, b) => {
                    if time_point >= *a && time_point <= *b {
                        if a+1 == *b {
                            if *a == time_point {
                                self.satisfactions[0] = Literal(*b);
                            } else {
                                self.satisfactions[0] = Literal(*a);
                            }
                        } else {
                           if *a == time_point {
                               self.satisfactions[0] = Interval(time_point+1, *b);
                           } else if *b == time_point {
                               self.satisfactions[0] = Interval(*a, time_point-1);
                           } else {
                               let lower = if *a == time_point-1 { Literal(*a) } else { Interval(*a, time_point-1) };
                               self.satisfactions.insert(0, lower);
                               let upper = if *b == time_point+1 { Literal(*b) } else { Interval(time_point+1, *b) };
                               self.satisfactions[1] = upper;
                           }
                        }
                    }
                }
                _ => {}
            }
        }

        // all index should be in the interval (0, n)
        if let Some(index) = find_existing_element(&self.satisfactions, time_point) {
            match self.satisfactions[index].clone() {
                Literal(a) => {
                    if a == time_point {
                        let _ = self.satisfactions.remove(index);
                    }
                }
                Interval(a, b) => {
                    if a+1 == b {
                        if a == time_point {
                            self.satisfactions[index] = Literal(b);
                        } else {
                            self.satisfactions[index] = Literal(a);
                        }
                    } else {
                        if a+1 == time_point {
                            self.satisfactions[index] = Literal(a);
                            let upper = if time_point+1 == b { Literal(b) } else { Interval(time_point+1, b) };
                            self.satisfactions.insert(index+1, upper);
                        } else if time_point+1 == b {
                            self.satisfactions[index] = Interval(a, time_point-1);
                            self.satisfactions.insert(index+1, Literal(b));
                        } else if time_point == b {
                            self.satisfactions[index] = Interval(a, time_point-1);
                        } else if a == time_point {
                            self.satisfactions[index] = Interval(time_point+1, b);
                        } else {
                            self.satisfactions[index] = Interval(a, time_point-1);
                            self.satisfactions.insert(index+1, Interval(time_point+1, b));
                        }
                    }
                }
                InfInterval(a) => {
                    if a == time_point {
                        self.satisfactions[index] = InfInterval(time_point+1);
                    } else {
                        if a+1 == time_point {
                            self.satisfactions[index] = Literal(a);
                            self.satisfactions.push(InfInterval(time_point+1));
                        } else {
                            self.satisfactions[index] = Interval(a, time_point-1);
                            self.satisfactions.push(InfInterval(time_point+1));
                        }
                    }
                }
            }
        }
    }

    // cutoff at tp
    fn get_seq_suffix(self: &Self, tp: usize) -> Option<AntiIntervals> {
        todo!()
        /*if let Some(index) = find_index_neg(&self.satisfactions, tp) {
            if index == self.satisfactions.len() {
                None
            } else {
                let mut res = None;
                match self.satisfactions[index] {
                    Literal(a) => {
                        if tp == a as usize {
                            res = Some(Literal(a));
                        }
                        if tp+1 == a as usize {
                            res = Some(Interval(tp, a))
                        }
                    }
                    Interval(a, b) => {
                        if tp >= a as usize && tp <= b as usize {
                            res = Some(Interval(a, b))
                        }
                        if tp + 1 == a as usize {
                            res = Some(Interval(tp, b))
                        }
                    }
                }
                res
            }
        } else { None } */
    }

    // cutoff at tp but do not connect
    fn get_suffix(self: &mut Self, tp: usize) -> Option<AntiIntervals> {
        todo!()
        /*if let Some(index) = find_index_neg(&self.satisfactions, tp) {
            if index == self.satisfactions.len() {
                None
            } else {
                Some(self.satisfactions[index])
            }
        } else { None }*/
    }

    fn get_seq_prefix(self: &Self, tp: usize) -> Option<AntiIntervals> {
        todo!()
        /*if let Some(ind) = find_index_neg(&self.satisfactions, tp) {
            if self.satisfactions.is_empty() {
                //println!(" Prefix: Is empty");
                None
            } else {
                let index = if ind == self.satisfactions.len() { ind-1 } else { ind };
                let has_pred = index > 0;

                //println!(" Prefix: Index {index}");
                match self.satisfactions[index] {
                    Literal(a) => {
                        //println!(" Prefix: Literal {a}   TP {:?}", tp);
                        if tp == a as usize { return Some(Literal(a)) }

                        if (a+1) as usize == tp {
                            return Some(Interval(a, tp))
                        }

                        if tp < a as usize && has_pred {
                            match self.satisfactions[index-1] {
                                Literal(a) => {
                                    if a as usize == tp { return Some(Literal(a)) }
                                    if (a+1) as usize == tp { return Some(Interval(a, tp)) }
                                }
                                Interval(a, b) => {
                                    if b as usize == tp || (b + 1) as usize == tp { return Some(Interval(a, tp)) }
                                }
                            }
                        }
                    }
                    Interval(a, b) => {
                        //println!(" Prefix: Interval {a} {b}");
                        if tp >= a as usize && (tp <= b as usize || (b + 1) as usize == tp) {
                            //println!("   Prefix: case 1");
                            //println!("       {:?}", if a == tp as u64 { Literal(a) } else { Interval(a, tp as u64) });
                            return Some(if a == tp as u64 { Literal(a) } else { Interval(a, tp) })
                        }
                        if tp < a as usize && has_pred {
                            //println!("   Prefix: case 2");
                            match self.satisfactions[index-1] {
                                Literal(a) => {
                                    if a as usize == tp { return Some(Literal(a)) }
                                    if (a+1) as usize == tp { return Some(Interval(a, tp)) }
                                }
                                Interval(a, b) => {
                                    if b as usize == tp || (b + 1) as usize == tp { return Some(Interval(a, tp)) }
                                }
                            }
                        }
                    }
                }
                None
            }
        } else { None }*/
    }

    // cutoff at tp but do not connect
    fn get_prefix(self: &mut Self, tp: usize) -> Option<AntiIntervals> {
        todo!()
        /*if let Some(ind) = find_index_neg(&self.satisfactions, tp) {
            if self.satisfactions.is_empty() {
                None
            } else {
                let index = if ind == self.satisfactions.len() { ind-1 } else { ind };
                let has_pred = index > 0;
                match self.satisfactions[index] {
                    Literal(a) => {
                        if tp == a as usize || (a+1) as usize == tp {
                            return Some(Literal(a))
                        }

                        if tp < a as usize && has_pred {
                            return Some(self.satisfactions[index-1])
                        }

                        return None
                    }
                    Interval(a, b) => {
                        if ((b+1) as usize == tp ) || tp >= a as usize && tp <= b as usize{
                            return Some(Interval(a,b))
                        }

                        if tp < a as usize && has_pred {
                            return Some(self.satisfactions[index-1])
                        }

                        return None
                    }
                }
            }
        } else { None }*/
    }

    fn contains(self: &mut Self, tp: usize) -> bool {
        todo!()
        /*if let Some(index) = find_index_neg(&self.satisfactions, tp) {
            if index == self.satisfactions.len() {
                false
            } else {
                match self.satisfactions[index] {
                    Literal(a) => {tp == a as usize }
                    Interval(a, b) => {tp >= a as usize && tp <= b as usize}
                }
            }
        } else { false }*/
    }

    fn has_gap(self: &mut Self, inclusive_bound: usize) -> Option<usize> {
        todo!()
        /*if self.satisfactions.is_empty() { return None }
        if let Some(index) = find_index_neg(&self.satisfactions, inclusive_bound) {
            if index == self.satisfactions.len() {
                return Some(inclusive_bound)
            }

            match self.satisfactions[index] {
                Literal(x) => {
                    if inclusive_bound == x as usize { None } else {
                        if x == 0 { None } else { Some(x as usize - 1) }
                    }
                }
                Interval(x, y) => {
                    if inclusive_bound >= x as usize && inclusive_bound <= y as usize {
                        if x == 0 { None } else { Some(x as usize - 1) }
                    } else {
                        if x == 0 { None } else { Some(x as usize - 1) }
                    }
                }
            }
        } else {
            None
        }*/
    }

    fn clean_up(self: &mut Self, tp: usize) {
        todo!()
        /*if let Some(index) = find_index_neg(&self.satisfactions, tp) {
            // handle index
            if index == self.satisfactions.len() {
                self.satisfactions.clear();
                return;
            }

            let (update_index, new_elem) = match self.satisfactions[index] {
                Literal(a) => {
                    if tp < a as usize {
                        (true, Literal(a))
                    } else {
                        (false, Literal(0))
                    }
                }
                Interval(a, b) => {
                    if b as usize == tp || tp > b as usize {
                        (false, Literal(0))
                    } else if tp+1 == b as usize {
                        (true, Literal(b))
                    } else if tp < a as usize {
                        (true, Interval(a, b))
                    } else {
                        (true, Interval((tp + 1), b))
                    }
                }
            };

            let _ = self.satisfactions.drain(..=index);

            if update_index {
                self.satisfactions.insert(0, new_elem);
            }
        }*/
    }
}


#[cfg(test)]
mod test {
    use itertools::Itertools;
    use crate::operators::data_structures::overlap_free_partial_sequences::anti_partial_sequence::{AntiIntervals, AntiPartialSequence, AntiSatisfactionDs, find_existing_element, find_index_neg};
    use crate::operators::data_structures::overlap_free_partial_sequences::anti_partial_sequence::AntiIntervals::InfInterval;
    use crate::operators::data_structures::overlap_free_partial_sequences::partial_sequence::{PartialSequence, ReducedSatisfactionDs};
    use crate::types::Intervals::{Interval, Literal};

    #[test]
    fn find_index_negn() {
        let mut p = AntiPartialSequence::empty();
        p.satisfactions = vec![AntiIntervals::Interval(5,10), AntiIntervals::Interval(12,20), AntiIntervals::InfInterval(25)];

        assert_eq!(Some(0), find_index_neg(&p.satisfactions, 0));

        assert_eq!(Some(0), find_index_neg(&p.satisfactions, 5));
        assert_eq!(Some(0), find_index_neg(&p.satisfactions, 6));
        assert_eq!(Some(0), find_index_neg(&p.satisfactions, 10));

        assert_eq!(Some(1), find_index_neg(&p.satisfactions, 11));

        assert_eq!(Some(1), find_index_neg(&p.satisfactions, 12));
        assert_eq!(Some(1), find_index_neg(&p.satisfactions, 15));
        assert_eq!(Some(1), find_index_neg(&p.satisfactions, 20));

        assert_eq!(Some(2), find_index_neg(&p.satisfactions, 23));

        assert_eq!(Some(2), find_index_neg(&p.satisfactions, 25));
        assert_eq!(Some(2), find_index_neg(&p.satisfactions, 30));
        assert_eq!(Some(2), find_index_neg(&p.satisfactions, 200));
    }

    #[test]
    fn find_existing_elmentn() {
        let mut p = AntiPartialSequence::empty();
        p.satisfactions = vec![AntiIntervals::Interval(5,10), AntiIntervals::Interval(12,20), AntiIntervals::InfInterval(25)];

        assert_eq!(None, find_existing_element(&p.satisfactions, 0));

        assert_eq!(Some(0), find_existing_element(&p.satisfactions, 5));
        assert_eq!(Some(0), find_existing_element(&p.satisfactions, 6));
        assert_eq!(Some(0), find_existing_element(&p.satisfactions, 10));

        assert_eq!(None, find_existing_element(&p.satisfactions, 11));

        assert_eq!(Some(1), find_existing_element(&p.satisfactions, 12));
        assert_eq!(Some(1), find_existing_element(&p.satisfactions, 15));
        assert_eq!(Some(1), find_existing_element(&p.satisfactions, 20));

        assert_eq!(None, find_existing_element(&p.satisfactions, 23));

        assert_eq!(Some(2), find_existing_element(&p.satisfactions, 25));
        assert_eq!(Some(2), find_existing_element(&p.satisfactions, 30));
        assert_eq!(Some(2), find_existing_element(&p.satisfactions, 200));
    }

    #[test]
    fn find_existing_elmentn1() {
        let mut p = AntiPartialSequence::empty();
        p.satisfactions = vec![AntiIntervals::Interval(5,10), AntiIntervals::Interval(12,20), AntiIntervals::Literal(23), AntiIntervals::InfInterval(25)];

        assert_eq!(None, find_existing_element(&p.satisfactions, 0));

        assert_eq!(Some(0), find_existing_element(&p.satisfactions, 5));
        assert_eq!(Some(0), find_existing_element(&p.satisfactions, 6));
        assert_eq!(Some(0), find_existing_element(&p.satisfactions, 10));

        assert_eq!(None, find_existing_element(&p.satisfactions, 11));

        assert_eq!(Some(1), find_existing_element(&p.satisfactions, 12));
        assert_eq!(Some(1), find_existing_element(&p.satisfactions, 15));
        assert_eq!(Some(1), find_existing_element(&p.satisfactions, 20));

        assert_eq!(None, find_existing_element(&p.satisfactions, 22));
        assert_eq!(Some(2), find_existing_element(&p.satisfactions, 23));
        assert_eq!(None, find_existing_element(&p.satisfactions, 24));

        assert_eq!(Some(3), find_existing_element(&p.satisfactions, 25));
        assert_eq!(Some(3), find_existing_element(&p.satisfactions, 30));
        assert_eq!(Some(3), find_existing_element(&p.satisfactions, 200));
    }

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
        let correct = vec![AntiIntervals::Literal(3), InfInterval(7)];

        let items = [0,1,2,4,5,6];
        for perm in items.iter().permutations(items.len()) {
            let mut ds = AntiPartialSequence::empty();
            for i in perm {
                ds.insert(i.clone());
                println!("After Sats {:?}\n", ds.satisfactions);
            }
            println!("---------------------------------");
            assert_eq!(ds.satisfactions, correct);
        }
    }

    #[test]
    fn insert_property_in_order_gap2_6() {
        let correct = vec![AntiIntervals::Literal(1), AntiIntervals::Literal(3), AntiIntervals::Interval(7,9), InfInterval(11)];

        let items = [0,2,4,5,6,10];
        for perm in items.iter().permutations(items.len()) {
            let mut ds = AntiPartialSequence::empty();
            for i in perm {
                ds.insert(i.clone());
            }
            assert_eq!(ds.satisfactions, correct);
        }
    }

    #[test]
    fn insert_property_in_order_8() {
        let correct = vec![InfInterval(8)];

        let items = [0,1,2,3,4,5,6,7];
        for perm in items.iter().permutations(items.len()) {
            let mut ds = AntiPartialSequence::empty();
            for i in perm {
                ds.insert(i.clone());
            }
            assert_eq!(ds.satisfactions, correct);
        }
    }

    #[test]
    fn insert_property_in_order_gap_8() {
        let correct = vec![AntiIntervals::Literal(3), AntiIntervals::Interval(7,8), InfInterval(10)];

        let items = [0,1,2,4,5,6,9];
        for perm in items.iter().permutations(items.len()) {
            let mut ds = AntiPartialSequence::empty();
            for i in perm { ds.insert(i.clone()); }
            assert_eq!(ds.satisfactions, correct);
        }
    }

    #[test]
    fn insert_property_in_order_gap2_8() {
        let correct = vec![AntiIntervals::Literal(1), AntiIntervals::Literal(3),
                           AntiIntervals::Interval(7,9), InfInterval(13)];

        let items = [0,2,4,5,6,10,11,12];
        for perm in items.iter().permutations(items.len()) {
            let mut ds = AntiPartialSequence::empty();
            for i in perm { ds.insert(i.clone()); }
            assert_eq!(ds.satisfactions, correct);
        }
    }

    #[test]
    fn insert_property_in_order_10() {
        let correct = vec![InfInterval(10)];

        let items = [0,1,2,3,4,5,6,7,8,9];
        for perm in items.iter().permutations(items.len()) {
            let mut ds = AntiPartialSequence::empty();
            for i in perm { ds.insert(i.clone()); }
            assert_eq!(ds.satisfactions, correct);
        }
    }

    #[test]
    fn insert_property_in_order_gap_10() {
        let correct = vec![AntiIntervals::Literal(3), AntiIntervals::Literal(7),
                           AntiIntervals::Interval(10,99), InfInterval(102)];


        let items = [0,1,2,4,5,6,8,9,100,101];
        for perm in items.iter().permutations(items.len()) {
            let mut ds = AntiPartialSequence::empty();
            for i in perm { ds.insert(i.clone()); }
            assert_eq!(ds.satisfactions, correct);
        }
    }

    #[test]
    fn insert_property_in_order_gap2_10() {
        let correct = vec![AntiIntervals::Literal(1), AntiIntervals::Literal(3),
                           AntiIntervals::Interval(7,9), AntiIntervals::Literal(13),
                           AntiIntervals::Literal(15), InfInterval(17)];

        let items = [0,2,4,5,6,10,11,12,14,16];
        for perm in items.iter().permutations(items.len()) {
            let mut ds = AntiPartialSequence::empty();
            for i in perm { ds.insert(i.clone()); }
            assert_eq!(ds.satisfactions, correct);
        }
    }
}