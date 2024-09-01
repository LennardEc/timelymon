#![allow(dead_code)]
use crate::operators::data_structures::partial_sequence::{compare, find_index_neg};
use crate::types::Intervals;
use crate::types::Intervals::{Interval, Literal};

pub trait ReducedSatisfactionDs {
    fn empty(since_or_until : bool) -> Self;
    fn clone(self: &mut Self) -> Self;
    fn insert(self: &mut Self, time_point : usize) -> Option<Intervals>;
    fn get_seq(self: &mut Self, time_point : usize) -> Option<Intervals>;
    // cutoff at tp but do not connect
    fn get(self: &mut Self, tp: usize) -> Option<Intervals>;
    fn clean_up(self: &mut Self, time_point: usize);
    fn contains(self: &mut Self, tp: usize) -> bool;
}

#[derive(Hash, Default, Clone, Eq, PartialEq, PartialOrd, Ord, Debug)]
pub struct ReducedPartialSequence {
    pub(crate) satisfactions: Vec<Intervals>,
}
impl ReducedSatisfactionDs for ReducedPartialSequence {
    fn empty(mode: bool) -> Self {
        ReducedPartialSequence {
            satisfactions: Vec::with_capacity(8),
        }
    }

    fn clone(self: &mut Self) -> Self {
        ReducedPartialSequence {
            satisfactions: self.satisfactions.clone()
        }
    }

    fn insert(&mut self, time_point: usize) -> Option<Intervals> {
        // add directly if empty
        if self.satisfactions.is_empty() {
            let tmp = Literal(time_point as u64);
            self.satisfactions.push(tmp);
            return Some(tmp);
        }

        let length = self.satisfactions.len() - 1;
        let prev_max = &&self.satisfactions[length];
        let max_elem = compare(prev_max, time_point);
        // if new tp is bigger than prev max
        // and new tp is prev_max+1 merge
        // else append literal at the end
        if max_elem == 1 {
            let new_elem = match prev_max {
                Literal(a) => {
                    if *a == (time_point - 1) as u64 {
                        Interval(*a, time_point as u64)
                    } else {
                        Literal(time_point as u64)
                    }
                }
                Interval(a, b) => {
                    if *b == (time_point - 1) as u64 {
                        Interval(*a, time_point as u64)
                    } else {
                        Literal(time_point as u64)
                    }
                }
            };
            let tmp = match new_elem {
                Literal(_) => {
                    let tmp = Literal(time_point as u64);
                    self.satisfactions.push(tmp);
                    tmp
                },
                Interval(_, _) => {
                    self.satisfactions[length] = new_elem;
                    new_elem
                },
            };
            return Some(tmp);
        }

        let prev_min = &&self.satisfactions[0];
        let min_elem = compare(prev_min, time_point);
        // if new tp is smaller than curr_min
        // and new tp is prev_min-1 then merge
        // else insert literal
        if min_elem == -1 {
            let new_elem = match prev_min {
                Literal(a) => {
                    if *a == (time_point + 1) as u64 {
                        Interval(time_point as u64, *a)
                    } else {
                        Literal(time_point as u64)
                    }
                }
                Interval(a, b) => {
                    if *a == (time_point + 1) as u64 {
                        Interval(time_point as u64, *b)
                    } else {
                        Literal(time_point as u64)
                    }
                }
            };
            let tmp = match new_elem {
                Literal(_) => {
                    let tmp = Literal(time_point as u64);
                    self.satisfactions.insert(0, tmp);
                    tmp
                },
                Interval(_, _) => {
                    self.satisfactions[0] = new_elem;
                    new_elem
                },
            };
            return Some(tmp);
        }

        // function fails for a number smaller than the current minimum but the case should be handled above [hopefully :)]

        // find the index where to enter new_i
        // case 1 no connection to left right insert literal
        // case 2 left connection merge new tp with new_i
        // case 3 left and right connection merge into new_i+1 and remove new_i-1
        // case 4 no connect add at new index

        // all index should be in the interval (0, n)
        //let index = find_index(self.satisfactions.clone(), time_point);
        let index = match find_index_neg(&self.satisfactions, time_point) {
            None => 0,
            Some(a) => a,
        };

        // element already exists
        if index == 0 {
            return None;
        }

        let succ = match self.satisfactions[index] {
            Literal(a) => a == time_point as u64,
            Interval(a, b) => time_point as u64 <= b && time_point as u64 >= a
        };

        if succ {
            return None;
        }

        let left_connect = compare(&self.satisfactions[index - 1], time_point - 1) == 0;
        let right_connect = compare(&self.satisfactions[index], time_point+1) == 0;

        if left_connect && right_connect {
            let left_border = match &self.satisfactions[index - 1] {
                Literal(a) => *a,
                Interval(a, _) => *a,
            };
            let right_border = match &self.satisfactions[index] {
                Literal(a) => *a,
                Interval(_, a) => *a,
            };
            let tmp = Interval(left_border, right_border);
            self.satisfactions[index] = tmp;
            self.satisfactions.remove(index - 1);
            return Some(tmp);
        } else if left_connect {
            let new_elem = match &self.satisfactions[index - 1] {
                Literal(a) => Interval(*a, time_point as u64),
                Interval(a, _) => Interval(*a, time_point as u64),
            };
            self.satisfactions[index - 1] = new_elem;
            return Some(new_elem);
        } else if right_connect {
            let new_elem = match &self.satisfactions[index] {
                Literal(a) => Interval(time_point as u64, *a),
                Interval(_, b) => Interval(time_point as u64, *b),
            };
            self.satisfactions[index] = new_elem;
            return Some(new_elem)
        } else {
            let tmp = Literal(time_point as u64);
            self.satisfactions.insert(index, tmp);
            return Some(tmp);
        }
    }

    // cutoff at tp
    fn get_seq(self: &mut Self, tp: usize) -> Option<Intervals> {
        if let Some(index) = find_index_neg(&self.satisfactions, tp) {
            if index == self.satisfactions.len() {
                None
            } else {
                let mut res = None;
                match self.satisfactions[index] {
                    Literal(a) => {
                        //println!("     Get Literal: {a}");
                        if tp == a as usize {
                            res = Some(Literal(a));
                        }

                        if tp+1 == a as usize {
                            res = Some(Interval(tp as u64, a))
                        }
                    }
                    Interval(a, b) => {
                        //println!("     Get Interval: {a}  {b}");
                        if tp >= a as usize && tp <= b as usize {
                            res = Some(Interval(a, b))
                        }

                        if tp + 1 == a as usize {
                            res = Some(Interval(tp as u64, b))
                        }
                    }
                }
                res
            }
        } else { None }
    }

    // cutoff at tp but do not connect
    fn get(self: &mut Self, tp: usize) -> Option<Intervals> {
        if let Some(index) = find_index_neg(&self.satisfactions, tp) {
            if index == self.satisfactions.len() {
                None
            } else {
                let mut res = None;
                match self.satisfactions[index] {
                    Literal(a) => {
                        //println!("     Get Literal: {a}");
                        res = Some(Literal(a));
                    }
                    Interval(a, b) => {
                        //println!("     Get Interval: {a}  {b}");
                        res = Some(Interval(a, b))
                    }
                }
                res
            }
        } else { None }
    }

    fn clean_up(self: &mut Self, time_point: usize) {
        // function called only called on SatisfactionsDs used to store all alpha satisfactions
        // remove everything to the left of including time_point like sliding (but always left)
        let mut tmp_ds = ReducedPartialSequence::empty(true);
        tmp_ds.satisfactions = self.satisfactions.clone();
        //tmp_ds.slide_bound(time_point);
        self.satisfactions = tmp_ds.satisfactions;
    }

    fn contains(self: &mut Self, tp: usize) -> bool {
        if let Some(index) = find_index_neg(&self.satisfactions, tp) {
            if index == self.satisfactions.len() {
                false
            } else {
                match self.satisfactions[index] {
                    Literal(a) => {tp == a as usize }
                    Interval(a, b) => {tp >= a as usize && tp <= b as usize}
                }
            }
        } else { false }
    }
}


#[cfg(test)]
mod test {
    use crate::operators::data_structures::overlap_free_partial_sequences::reduced_partial_sequence::{ReducedPartialSequence, ReducedSatisfactionDs};

    #[test]
    fn dedup() {
        let mut p = ReducedPartialSequence::empty(true);
        p.insert(0);
        for _ in 0..10 {
            p.insert(2);
        }
        println!("{:?}", p.satisfactions);

        let mut p = ReducedPartialSequence::empty(true);
        p.insert(2);
        for _ in 0..10 {
            p.insert(0);
        }
        println!("{:?}", p.satisfactions);
    }
}