// TODO
// 1. build subscriber mechanism
//   1.1 without clean_up
//   1.2 introduce clean_up
// 2. simplify SatisfactionDS
//   2.1 test new performance
// 3. use new data structure
//   3.1 compare performance


use std::borrow::BorrowMut;
use std::collections::HashMap;
use std::fmt;
use std::fmt::Formatter;
use dataflow_constructor::dataflow_constructor::Record;
use dataflow_constructor::satisfaction_ds::Intervals::{Interval, Literal};
use parser::formula_syntax_tree::Arg;
extern crate unroll;
use self::unroll::unroll_for_loops;

pub trait SatsCollection {
    fn empty(since_or_until : bool) -> Self;
    fn insert(self: &mut Self, time_point : usize);
    fn clean_up(self: &mut Self, time_point: usize);
    fn safe_to_remove(self: &mut Self, frontier: usize) -> bool;
    fn has_gap(self: &mut Self, gap_tp: usize) -> (bool, usize);
    fn has_gap_at(self: &mut Self, gap_tp: usize) -> bool;
}

pub trait SatisfactionDs {
    fn empty(since_or_until : bool) -> Self;
    //fn init(since_or_until : bool, satisfaction: Vec<Intervals>, bound: usize) -> Self;
    fn clone(self: &mut Self) -> Self;
    //fn get_bound(self: &mut Self) -> u64;
    //fn copy_satisfactions(self: &mut Self) -> Vec<Intervals>;

    fn add_subscriber(self: &mut Self, record: Vec<Arg>, bound: usize);

    //fn slide_bound(self: &mut Self, new_bound: usize);
    fn insert(self: &mut Self, time_point : usize);
    fn single_output(self: &mut Self) -> Vec<(Vec<Arg>, Vec<usize>, usize)>;
    fn output(self: &mut Self) -> Vec<(Vec<Arg>, Vec<usize>, usize)>;
    //fn clean_up(self: &mut Self, time_point: usize);
    //fn safe_remove_subscriber(self: &mut Self, frontier: usize);
    //fn has_gap(self: &mut Self, gap_tp: usize) -> (bool, usize);
    //fn has_gap_at(self: &mut Self, gap_tp: usize) -> bool;
}

#[derive(Hash, Eq, Clone, Debug, PartialEq, PartialOrd, Ord, Abomonation, Copy)]
pub enum Intervals {
    Literal(u64),
    Interval(u64, u64),
}

impl fmt::Display for Intervals {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        write!(f, "{}", match self {
            Literal(i) => i.to_string(),
            Interval(a, b) => format!("({}, {})", a.to_string(), b.to_string()).to_string(),
        })
    }
}

#[derive(Hash, Eq, Clone, Debug, PartialEq, PartialOrd, Ord, Abomonation)]
pub struct Subscriber {
    pub(crate) bound: u64,
    pub(crate) returned_satisfactions: u64,
    pub(crate) record: Vec<Arg>,
}

#[derive(Default)]
pub struct NaiveSatisfactionDs {
    pub(crate) satisfactions: Vec<Intervals>,
    pub(crate) since_or_until: bool,
    pub(crate) subscriber: Vec<Subscriber>,
    // valuation to bound
    //pub(crate) bound_mapping: HashMap<Vec<A>>
}



fn compare(interval : &Intervals, time_point : usize) -> i8 {
    match interval {
        Interval(a, b) => if time_point < *a as usize { -1 } else if time_point > *b as usize { 1 } else { 0 },
        Literal(a) => if time_point < *a as usize { -1 } else if time_point > *a as usize { 1 } else { 0 },
    }
}

fn compare_subscriber(subs : &Subscriber, time_point : usize) -> i8 {
    if time_point < subs.bound as usize {-1} else if time_point > subs.bound as usize { 1 } else {0}
}


fn find_index_neg(tmp : &Vec<Intervals>, k: usize) -> Option<usize> {
    let mut start = 0 as i64;
    let mut end = (tmp.len() - 1) as i64;
    // Traverse the search space
    while start <= end as i64 {
        let mid = (start + end) / 2;
        // If k is found
        if mid < 0 {
            return None
        }

        let comp = compare(&tmp[mid as usize], k);

        if comp == 0 {
            return Some(mid as usize);
        } else if comp == 1 {
            start = mid + 1;
        } else {
            end = mid - 1;
        }
    }
    return Some((end+1) as usize);
}

fn find_index_subs(tmp : &Vec<Subscriber>, k: usize) -> Option<usize> {
    let mut start = 0 as i64;
    let mut end = tmp.len() as i64 - 1;
    // Traverse the search space
    while start <= end as i64 {
        let mid = (start + end) / 2;
        // If k is found
        if mid < 0 {
            return None
        }

        let comp = compare_subscriber(&tmp[mid as usize], k);

        if comp == 0 {
            return Some(mid as usize);
        } else if comp == 1 {
            start = mid + 1;
        } else {
            end = mid - 1;
        }
    }
    return Some((end+1) as usize);
}



impl SatisfactionDs for NaiveSatisfactionDs {
    fn empty(mode : bool) -> Self{
        let mut x: Vec<Subscriber> = vec![];
        x.reserve(1000);

        NaiveSatisfactionDs {
            subscriber: x,
            satisfactions: vec![],
            since_or_until: mode
        }
    }

    fn clone(self: &mut Self) -> Self {
        NaiveSatisfactionDs{
            subscriber: self.subscriber.clone(),
            satisfactions: self.satisfactions.clone(),
            since_or_until: self.since_or_until.clone()
        }
    }

    fn add_subscriber(self: &mut Self, record: Vec<Arg>, bound: usize) {
        // add in order
        //if let Some(index) =  find_index_subs(&self.subscriber, bound) {
        //    self.subscriber.insert(index, Subscriber{ record, bound: bound as u64, returned_satisfactions: bound as u64 })
        //}
        self.subscriber.push( Subscriber{ record, bound: bound as u64, returned_satisfactions: bound as u64 })
    }

    // should remain functional
    fn insert(&mut self, time_point: usize) {
        // add directly if empty
        if self.satisfactions.is_empty() {
            self.satisfactions.push(Literal(time_point as u64));
            return;
        }

        let length = self.satisfactions.len() - 1;

        let prev_max = &&self.satisfactions[length];
        let max_elem = compare(prev_max, time_point);
        // if new tp is bigger than prev max
        // and new tp is prev_max+1 merge
        // else append literal at the end
        if max_elem == 1 {
            let new_elem = match prev_max {
                Literal(a) => if *a == (time_point - 1) as u64 { Interval(*a, time_point as u64) } else { Literal(time_point as u64) },
                Interval(a, b) => if *b == (time_point - 1) as u64 { Interval(*a, time_point as u64) } else { Literal(time_point as u64) }
            };
            match new_elem {
                Literal(_) => self.satisfactions.push(Literal(time_point as u64)),
                Interval(_, _) => self.satisfactions[length] = new_elem,
            }
            return;
        }

        let prev_min = &&self.satisfactions[0];
        let min_elem = compare(prev_min, time_point);
        // if new tp is smaller than curr_min
        // and new tp is prev_min-1 then merge
        // else insert literal
        if min_elem == -1 {
            let new_elem = match prev_min {
                Literal(a) => if *a == (time_point + 1) as u64 { Interval( time_point as u64, *a) } else { Literal(time_point as u64) },
                Interval(a, b) => if *a == (time_point + 1) as u64 { Interval(time_point as u64, *b) } else { Literal(time_point as u64) }
            };
            match new_elem {
                Literal(_) => self.satisfactions.insert(0, Literal(time_point as u64)),
                Interval(_, _) => self.satisfactions[0] = new_elem,
            }
            return;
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
            Some(a) => a
        };

        // element already exists
        if index == 0 {
            return;
        }

        let left_connect = compare(&self.satisfactions[index - 1], time_point - 1) == 0;
        let right_connect = compare(&self.satisfactions[index], time_point + 1) == 0;

        if left_connect && right_connect {
            let left_border = match &self.satisfactions[index - 1] {
                Literal(a) => *a,
                Interval(a, _) => *a
            };
            let right_border = match &self.satisfactions[index] {
                Literal(a) => *a,
                Interval(_, a) => *a
            };
            self.satisfactions[index] = Interval(left_border, right_border);
            self.satisfactions.remove(index - 1);
        } else if left_connect {
            let new_elem = match &self.satisfactions[index - 1] {
                Literal(a) => Interval(*a, time_point as u64),
                Interval(a, _) => Interval(*a, time_point as u64)
            };
            self.satisfactions[index-1] = new_elem;
        } else if right_connect {
            let new_elem = match &self.satisfactions[index] {
                Literal(a) => Interval(time_point as u64, *a),
                Interval(_, b) => Interval(time_point as u64, *b)
            };
            self.satisfactions[index] = new_elem;
        } else {
            self.satisfactions.insert(index, Literal(time_point as u64));
        }
    }

    /*fn slide_bound(&mut self, new_bound: usize) {
        if self.since_or_until {
            slide_lower_bound(self, new_bound)
        }else {
            slide_upper_bound(self, new_bound)
        }
    }*/

    fn single_output(&mut self) -> Vec<(Vec<Arg>, Vec<usize>, usize)> {
        if self.satisfactions.is_empty() { return vec![] };
        let length = self.satisfactions.len();
        let length_sub = self.subscriber.len()-1;
        let mut res = vec![];
        res.reserve(1);

        let sub = self.subscriber[length_sub].borrow_mut();
        if length == 1 {
            let elem = self.satisfactions[0].clone();
            if self.since_or_until {
                res.push((sub.record.clone(), output_since(elem, sub), sub.bound as usize));
            } else {
                res.push((sub.record.clone(), output_until(elem, sub), sub.bound as usize))
            }
        }else {
            if self.since_or_until {
                if let Some(ind) = find_index_neg(&self.satisfactions, sub.bound as usize + 1) {
                    if ind != length {
                        res.push((sub.record.clone(), output_since(self.satisfactions[ind].clone(), sub), sub.bound as usize));
                    }
                }
            } else {
                let b = if sub.bound > 1 { sub.bound as usize - 1 } else { 0 };
                if let Some(ind) = find_index_neg(&self.satisfactions, b) {
                    if ind != length {
                        res.push((sub.record.clone(), output_until(self.satisfactions[ind].clone(), sub), sub.bound as usize))
                    }
                }
            }
        }

        return res;
    }

    fn output(&mut self) -> Vec<(Vec<Arg>, Vec<usize>, usize)> {
        if self.satisfactions.is_empty() { return vec![] };
        let length = self.satisfactions.len();
        let mut res = vec![];
        res.reserve(self.subscriber.len());
        if length == 1 {
            let elem = self.satisfactions[0].clone();
            if self.since_or_until {
                for sub in self.subscriber.iter_mut() {
                    //let sub = self.subscriber[i].borrow_mut();
                    //if tp > sub.returned_satisfactions as usize {
                        res.push((sub.record.clone(), output_since(elem, sub), sub.bound as usize));

                    //}
                }
            } else {
                for sub in self.subscriber.iter_mut() {
                    //let sub = self.subscriber[i].borrow_mut();
                    //if tp < sub.returned_satisfactions as usize {
                        res.push((sub.record.clone(), output_until(elem, sub), sub.bound as usize))
                    //}
                }
            }
        }else  {
            if self.since_or_until {
                for sub in self.subscriber.iter_mut() {
                    //let sub = self.subscriber[i].borrow_mut();
                    //if tp >= sub.bound as usize {
                    if let Some(ind) = find_index_neg(&self.satisfactions, sub.bound as usize + 1) {
                        if ind != length {
                            res.push((sub.record.clone(), output_since(self.satisfactions[ind].clone(), sub), sub.bound as usize));
                        }
                    }
                    //}
                }
            } else {
                for sub in self.subscriber.iter_mut() {
                    //let sub = self.subscriber[i].borrow_mut();
                    //if tp <= sub.bound as usize {
                    let b = if sub.bound > 1 { sub.bound as usize - 1 } else { 0 };
                    if let Some(ind) = find_index_neg(&self.satisfactions, b) {
                        if ind != length {
                            res.push((sub.record.clone(), output_until(self.satisfactions[ind].clone(), sub), sub.bound as usize))
                        }
                    }
                    // }
                }
            }
        }

        return res
    }

    /*fn clean_up(self: &mut Self, time_point: usize) {
        // function called only called on SatisfactionsDs used to store all alpha satisfactions
        // remove everything to the left of including time_point like sliding (but always left)
        let mut tmp_sats = NaiveSatisfactionDs::empty(true);
        tmp_sats.satisfactions = self.satisfactions.clone();
        tmp_sats.slide_bound(time_point);
        self.satisfactions = tmp_sats.satisfactions.clone();
    }

    fn safe_remove_subscriber(self: &mut Self, gap_tp: usize) {
        self.subscriber.retain(!safe_to_remove_sub(self.since_or_until, sub, gap_tp));
    }


    fn has_gap(self: &mut Self, gap_tp: usize) -> (bool, usize) {
        // upper or lower bound of search space
        // return if there is a gap and return the first gap
        if self.since_or_until {
            // gap is to the right
            has_gap_since(self, gap_tp)
        }else {
            // gap is to the left
            has_gap_until(self, gap_tp)
        }
    }

    fn has_gap_at(self: &mut Self, gap_tp: usize) -> bool {
        // no satisfaction is equal to a gap
        if self.satisfactions.len() == 0 {
            return true
        }

        let index = find_index_neg(&self.satisfactions, gap_tp);
        if let Some(ind) = index {
            if ind >= self.satisfactions.len() {
                return true
            }else {
                let elem = self.satisfactions[ind].clone();

                let is_in = match elem {
                    Literal(a) => *a == gap_tp as u64,
                    Interval(a, b) => (a <= gap_tp as u64) && (gap_tp <= *b as usize)
                };

                return !is_in
            }
        } else {
            // never reached
            return false
        }
    }*/
}

/*fn has_gap_since(ds : &mut NaiveSatisfactionDs, gap_tp: usize) -> (bool, usize) {
    // get first elem check if upper interval bound is smaller or bigger than gap_tp
    let sats = ds.copy_satisfactions();
    if sats.len() == 0 {
        return (false, 0)
    }

    let first_elem_connect = match sats[0] {
        Literal(a) => if a == ds.bound {true} else { if a >= 1 {a-1 == ds.bound} else {false}},
        Interval(a, b) => if a == ds.bound {true} else { if a >= 1 {a-1 == ds.bound} else {(a < ds.bound) && (ds.bound <= b)}},
    };

    return if first_elem_connect {
        // get the former largest element
        let longest_seq = match sats[0] {
            Literal(a) => a,
            Interval(_, b) => b,
        };

        if longest_seq < gap_tp as u64 {
            (true, (longest_seq + 1) as usize)
        }else {
            (false, 0)
        }
    } else {
        (true, (ds.bound + 1) as usize)
    }
}

fn has_gap_until(ds : &mut NaiveSatisfactionDs, gap_tp: usize) -> (bool, usize) {
    // get last elem and check if lower interval bound is bigger or smaller than gap_tp
    let sats = ds.copy_satisfactions();
    if sats.len() == 0 {
        return (false, 0)
    }

    let last = ds.satisfactions.len()-1;

    // check if the first element is connected to the lower bound in other words consecutive
    let last_elem_connect = match sats[last] {
        Literal(a) => if a == ds.bound {true} else {a+1 == ds.bound },
        Interval(_, b) => if b == ds.bound {true} else {b+1 == ds.bound },
    };

    return if last_elem_connect {
        // get the former smallest element
        let longest_seq = match sats[last] {
            Literal(a) => a,
            Interval(a, _) => a,
        };

        if longest_seq == 0 {
            (false, 0)
        }else {
            if longest_seq > gap_tp as u64 {
                (true, (longest_seq - 1) as usize)
            }else {
                (false, 0)
            }
        }
    }else {
        (true, (ds.bound - 1) as usize)
    }
}

fn safe_to_remove_sub(mode : bool, sub : Subscriber, gap_tp : usize) -> bool {
    // function called only on betas to check if a certain SatisfactionDs can be removed
    // the passed value is a gap or cut off, given that all values until the cut off are outputted the SatisfactionDs served it's purpose and can be discarded
    if mode {
        // gap is to right of the bound
        let is_relevant = gap_tp > sub.bound as usize;
        // produced output until gap
        let is_connected = if gap_tp > 0 {sub.returned_satisfactions == (gap_tp - 1) as u64} else {false};

        if is_relevant && is_connected {
            return true
        }
    }else {
        // gap is to left of the bound
        let is_relevant = gap_tp < sub.bound as usize;
        // produced output until gap
        let is_connected = sub.returned_satisfactions <= (gap_tp + 1) as u64;

        if is_relevant && is_connected {
            return true
        }
    }
    return false
}*/

/*fn output_until_wrapper(ds : &mut NaiveSatisfactionDs) -> Vec<(Vec<Arg>, Vec<usize>)> {
    for (record, bound, returned_sats) in ds.subscriber {
        // find_index of element check if element exists
        if let Some(index) = find_index_neg(&ds.satisfactions, bound as usize) {

        }
    }

    return vec![]
}

fn tmp_output_until(bound: &mut usize, returned_satisfactions: &mut usize) -> Vec<usize> {
    let last = &ds.satisfactions.len()-1;
    let tail = &ds.satisfactions[last];

    // check if the first element is connected to the lower bound in other words consecutive
    let last_elem_connect = match tail {
        Literal(a) => if *a == *bound as u64 {true} else {a+1 == *bound as u64 },
        Interval(_, b) => if *b >= *bound as u64 {true} else {b+1 >= *bound as u64 },
    };

    // get the former smallest element
    let longest_seq = match tail {
        Literal(a) => a,
        Interval(a, _) => a,
    };

    // return an empty vector if there is no connection between upper bound and minimum
    // if the last element is connected and the new longest sequence is smaller than the smallest returned satisfaction
    return if last_elem_connect && (longest_seq < &(returned_satisfactions as u64)) {
        let lower_elem = if *returned_satisfactions >= *1 {*returned_satisfactions - 1} else {0};
        returned_satisfactions = *longest_seq;
        vec![*longest_seq as usize, lower_elem as usize]
    } else {
        vec![]
    }
}*/



fn output_until(tail :Intervals, sub : &mut Subscriber) -> Vec<usize> {
    let bound = sub.bound;
    let returned_satisfactions= sub.returned_satisfactions;

    // check if the first element is connected to the lower bound in other words consecutive
    let last_elem_connect = match tail {
        Literal(a) => if a == bound as u64 {true} else {a+1 == bound as u64 },
        Interval(_, b) => if b >= bound as u64 {true} else {b+1 >= bound as u64 },
    };

    // get the former smallest element
    let longest_seq = match tail {
        Literal(a) => a,
        Interval(a, _) => a,
    };

    // return an empty vector if there is no connection between upper bound and minimum
    // if the last element is connected and the new longest sequence is smaller than the smallest returned satisfaction
    return if last_elem_connect && (longest_seq < returned_satisfactions as u64) {
        let lower_elem = if returned_satisfactions >= 1 {returned_satisfactions - 1} else {0};
        sub.returned_satisfactions = longest_seq;
        vec![longest_seq as usize, lower_elem as usize]
    } else {
        vec![]
    }
}

fn output_since(head :Intervals, sub : &mut Subscriber) -> Vec<usize> {
    let bound = sub.bound;
    let returned_satisfactions= sub.returned_satisfactions;

    let first_elem_connect = match head {
        // new case a-1 can be negative!
        Literal(a) => if a == bound as u64 {true} else { if a >= 1 {a-1 == bound as u64 } else {false}},
        Interval(a, b) => if a == bound as u64 {true} else { if a >= 1 {a-1 == bound as u64 } else {(a < bound as u64) && (bound <= b as u64)}},
    };

    // get the former largest element
    let longest_seq = match head {
        Literal(a) => a,
        Interval(_, b) => b,
    };

    // return an empty vector if there is no connection between lower bound and minimum
    // if the first element is connected and the new longest sequence is bigger than the highest returned satisfaction
    return if first_elem_connect && (longest_seq > returned_satisfactions as u64) {
        let lower_elem = returned_satisfactions + 1;
        sub.returned_satisfactions = longest_seq;
        vec![lower_elem as usize, longest_seq as usize]
    } else {
        vec![]
    }
}

/*fn slide_lower_bound(ds : &mut NaiveSatisfactionDs, new_bound: usize) {
    // slide lower bound to the right
    if new_bound <= ds.bound as usize {
        return;
    }

    let is_empty = ds.satisfactions.is_empty();
    if is_empty {
        ds.bound = new_bound as u64;
        ds.returned_satisfactions = new_bound as u64;
        return;
    }

    // if first element is bigger than new bound do no garbage collection
    let no_clean_flag = match ds.satisfactions[0] {
        Literal(a) => (a > new_bound as u64),
        Interval(a, _) => (a > new_bound as u64)
    };

    // clean satisfactions if non-empty
    if !no_clean_flag {
        // new bound +1 because we only want to consider values bigger than new_bound not equal
        let new_ind = match find_index_neg(&ds.satisfactions, new_bound+1) {
            None => 0,
            Some(a) => a
        };

        // if all the elements are smaller than the new_bound
        if new_ind >= ds.satisfactions.len() {
            ds.satisfactions = Vec::new();
        }else {
            let new_first = match ds.satisfactions[new_ind] {
                Literal(a) => Literal(a),
                // if new bound is in the middle -> adjust interval or
                // if new bound is the last element of the interval change to Literal
                Interval(a, b) => if (a < new_bound as u64) && ((new_bound as u64) < b) {Interval((new_bound + 1) as u64, b)}
                else if (new_bound as u64) + 1 == b {Literal(b)} else {Interval(a, b)}
            };

            ds.satisfactions[new_ind] = new_first;

            let mut counter = 0;
            ds.satisfactions.retain(|_| {
                let t = counter < new_ind;
                counter += 1;
                !t}
            );
        }
    }

    // set new values
    ds.bound = new_bound as u64;
    ds.returned_satisfactions = new_bound as u64;
}

fn slide_upper_bound(ds : &mut NaiveSatisfactionDs, new_bound: usize) {
    // slide upper bound to the left
    if new_bound == ds.bound as usize {
        return;
    }

    let is_empty = ds.satisfactions.is_empty();
    if is_empty {
        ds.bound = new_bound as u64;
        ds.returned_satisfactions = new_bound as u64;
        return;
    }

    let length = ds.satisfactions.len() - 1;

    // if last element is smaller than new bound do no garbage collection
    // if first element is bigger than new bound do no garbage collection
    let no_clean_flag = match ds.satisfactions[length] {
        Literal(a) => (a < new_bound as u64),
        Interval(_, b) => (b < new_bound as u64)
    };

    // clean satisfactions if non-empty
    if !no_clean_flag {
        // new bound + 1 because we only want to consider values bigger than new_bound not equal
        let new_ind = match find_index_neg(&ds.satisfactions, new_bound-1) {
            None => 0,
            Some(a) => a
        };
        //println!("new_ind: {}", new_ind.clone());


        let smaller_than_min = match ds.satisfactions[0] {
            Literal(a) => new_bound < a as usize,
            Interval(a, _) => new_bound < a as usize
        };

        // if all the elements are bigger than the new_bound (index comparison not values)
        if new_ind == 0 && smaller_than_min {
            ds.satisfactions = Vec::new();
        }else {
            let new_first = match ds.satisfactions[new_ind] {
                Literal(a) => Literal(a),
                // if new bound is in the middle -> adjust interval or
                // if new bound is the last element of the interval change too
                Interval(a, b) =>
                    // adapt interval if new bound in between
                    if (a < new_bound as u64) && ((new_bound as u64) < b) {
                        // a == new b
                        if a == (new_bound - 1) as u64 {
                            Literal(a)
                        }else {
                            Interval(a, (new_bound - 1) as u64)
                        }
                    }
                    // new bound is one bigger than the leftmost element, convert Interval to literal
                    else if (new_bound as u64) - 1 == a {Literal(a)}
                    // new bound is equal to b
                    else if (new_bound as u64) == b {
                        if a == (new_bound - 1) as u64 {
                            Literal(a)
                        }else {
                            Interval(a, (b - 1) as u64)
                        }
                    }
                    // unscattered interval
                    else {Interval(a, b)}
            };

            ds.satisfactions[new_ind] = new_first;

            let mut counter = 0;
            ds.satisfactions.retain(|_| {
                let t = counter > new_ind;
                counter += 1;
                !t}
            );
        }
    }

    // set new values
    ds.bound = new_bound as u64;
    ds.returned_satisfactions = new_bound as u64;
}*/


fn print_vec(vec1 : Vec<Intervals>) {
    print!("[");
    for v in vec1.iter() {
        print!("{} ", v);
    }
    println!("]")
}

#[cfg(test)]
mod test_ds {
    use std::cmp::Ordering;
    use std::collections::HashMap;
    use std::vec;

    extern crate itertools;
    use dataflow_constructor::satisfaction_ds::test_ds::itertools::Itertools;
    use dataflow_constructor::satisfaction_ds::{compare, find_index_neg, Intervals, NaiveSatisfactionDs, SatisfactionDs, Subscriber};
    use dataflow_constructor::satisfaction_ds::Intervals::{Interval, Literal};
    use parser::formula_syntax_tree::Arg;

    fn interval_eq(int1 : Intervals, int2 : Intervals) -> bool {
        let res = match int1 {
            Literal(a) => match int2 {
                Literal(a_) => a == a_,
                Interval(_, _) => false
            },
            Interval(a, b) => match int2 {
                Literal(_) => false,
                Interval(a_, b_) => a == a_ && b == b_
            }
        };

        return res;
    }

    fn interval_vec_eq(vec1 : Vec<Intervals>, vec2 : Vec<Intervals>) -> bool {
        let l1 = vec1.len();
        let l2 = vec2.len();

        if l1 != l2 { return false };

        for i in 0..l1 {
            if !interval_eq(vec1[i].clone(), vec2[i].clone()) {
                return false
            }
        }

        return true;
    }

    fn print_vec(vec1 : Vec<Intervals>) {
        print!("[");
        for v in vec1.iter() {
            print!("{} ", v);
        }
        println!("]")
    }

    #[test]
    fn interval_eq_test() {
        // 2 == 2
        assert!(interval_eq(Literal(2), Literal(2)));
        // 3 != 2
        assert!(!interval_eq(Literal(3), Literal(2)));

        // (2,3) != 2
        assert!(!interval_eq(Intervals::Interval(2,3), Literal(2)));
        // 3 != (2,4)
        assert!(!interval_eq(Literal(3), Intervals::Interval(2,4)));

        // (2,5) == (2,5)
        assert!(interval_eq(Intervals::Interval(2,5), Intervals::Interval(2,5)));
        // (1,2) != (2,3)
        assert!(!interval_eq(Intervals::Interval(1,2), Intervals::Interval(2,3)));
    }

    #[test]
    fn interval_vec_eq_test() {
        // [2,2] == [2,2]
        assert!(interval_vec_eq(vec![Literal(2), Literal(2)], vec![Literal(2), Literal(2)]));
        // [2,3] != [2,2]
        assert!(!interval_vec_eq(vec![Literal(2), Literal(3)], vec![Literal(2), Literal(2)]));

        // [(2,3), 5] == [(2,3), 5]
        assert!(interval_vec_eq(vec![Intervals::Interval(2,3), Literal(5)], vec![Intervals::Interval(2,3), Literal(5)]));
        // [2, (4,12)] != [(4,12), 2]
        assert!(!interval_vec_eq(vec![Literal(2), Intervals::Interval(4,12)], vec![Intervals::Interval(4,12), Literal(2)]));

        // [(2,3), (2,3), (2,3), (2,3), (2,3)] == [(2,3), (2,3), (2,3), (2,3), (2,3)]
        assert!(interval_vec_eq(vec![Intervals::Interval(2,3); 5], vec![Intervals::Interval(2,3); 5]));
        // [(2,3), (2,3)] == [(2,3), (2,3), (2,3), (2,3), (2,3)]
        assert!(!interval_vec_eq(vec![Intervals::Interval(2,2); 2], vec![Intervals::Interval(2,2); 5]));
    }

    #[test]
    fn insert_property_in_order_6() {
        let correct = vec![Interval(0,5)];

        let items = [0,1,2,3,4,5];
        for perm in items.iter().permutations(items.len()) {
            let mut ds = NaiveSatisfactionDs::empty(true);
            let mut ds1 = NaiveSatisfactionDs::empty(false);
            for i in perm {
                ds.insert(i.clone());
                ds1.insert(i.clone())
            }
            assert_eq!(ds.satisfactions, correct);
            assert_eq!(ds1.satisfactions, correct);
        }
    }

    #[test]
    fn insert_property_in_order_gap_6() {
        let correct = vec![Interval(0,2), Interval(4,6)];

        let items = [0,1,2,4,5,6];
        for perm in items.iter().permutations(items.len()) {
            let mut ds = NaiveSatisfactionDs::empty(true);
            let mut ds1 = NaiveSatisfactionDs::empty(false);
            for i in perm {
                ds.insert(i.clone());
                ds1.insert(i.clone())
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
            let mut ds = NaiveSatisfactionDs::empty(true);
            let mut ds1 = NaiveSatisfactionDs::empty(false);
            for i in perm {
                ds.insert(i.clone());
                ds1.insert(i.clone())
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
            let mut ds = NaiveSatisfactionDs::empty(true);
            let mut ds1 = NaiveSatisfactionDs::empty(false);
            for i in perm {
                ds.insert(i.clone());
                ds1.insert(i.clone())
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
            let mut ds = NaiveSatisfactionDs::empty(true);
            let mut ds1 = NaiveSatisfactionDs::empty(false);
            for i in perm {
                ds.insert(i.clone());
                ds1.insert(i.clone())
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
            let mut ds = NaiveSatisfactionDs::empty(true);
            let mut ds1 = NaiveSatisfactionDs::empty(false);
            for i in perm {
                ds.insert(i.clone());
                ds1.insert(i.clone())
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
            let mut ds = NaiveSatisfactionDs::empty(true);
            let mut ds1 = NaiveSatisfactionDs::empty(false);
            for i in perm {
                ds.insert(i.clone());
                ds1.insert(i.clone())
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
            let mut ds = NaiveSatisfactionDs::empty(true);
            let mut ds1 = NaiveSatisfactionDs::empty(false);
            for i in perm {
                ds.insert(i.clone());
                ds1.insert(i.clone())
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
            let mut ds = NaiveSatisfactionDs::empty(true);
            let mut ds1 = NaiveSatisfactionDs::empty(false);
            for i in perm {
                ds.insert(i.clone());
                ds1.insert(i.clone())
            }
            assert_eq!(ds.satisfactions, correct);
            assert_eq!(ds1.satisfactions, correct);
        }
    }

    // subsciber test currently not ordered
    /*#[test]
    fn add_subs_property_6() {
        let rec = vec![Arg::Int(1)];
        let input = vec![(rec.clone(), 0), (rec.clone(), 1), (rec.clone(), 2), (rec.clone(), 3), (rec.clone(), 4), (rec.clone(), 5)];

        let correct = vec![
            Subscriber{ bound: 0, returned_satisfactions: 0, record: vec![Arg::Int(1)],},
            Subscriber{ bound: 1, returned_satisfactions: 1, record: vec![Arg::Int(1)],},
            Subscriber{ bound: 2, returned_satisfactions: 2, record: vec![Arg::Int(1)],},
            Subscriber{ bound: 3, returned_satisfactions: 3, record: vec![Arg::Int(1)],},
            Subscriber{ bound: 4, returned_satisfactions: 4, record: vec![Arg::Int(1)],},
            Subscriber{ bound: 5, returned_satisfactions: 5, record: vec![Arg::Int(1)],},
        ];

        for perm in input.iter().permutations(input.len()) {
            let mut ds = NaiveSatisfactionDs::empty(true);
            let mut ds1 = NaiveSatisfactionDs::empty(false);
            for (tmp_rec, i) in perm {
                ds.add_subscriber(tmp_rec.clone(), i.clone());
                ds1.add_subscriber(tmp_rec.clone(), i.clone());
            }
            assert_eq!(ds.subscriber, correct);
            assert_eq!(ds1.subscriber, correct);
        }

    }

    #[test]
    fn add_subs_property_8() {
        let rec = vec![Arg::Int(1)];
        let input = vec![(rec.clone(), 0), (rec.clone(), 1), (rec.clone(), 2), (rec.clone(), 3), (rec.clone(), 4), (rec.clone(), 5), (rec.clone(), 5), (rec.clone(), 100)];

        let correct = vec![
            Subscriber{ bound: 0, returned_satisfactions: 0, record: vec![Arg::Int(1)],},
            Subscriber{ bound: 1, returned_satisfactions: 1, record: vec![Arg::Int(1)],},
            Subscriber{ bound: 2, returned_satisfactions: 2, record: vec![Arg::Int(1)],},
            Subscriber{ bound: 3, returned_satisfactions: 3, record: vec![Arg::Int(1)],},
            Subscriber{ bound: 4, returned_satisfactions: 4, record: vec![Arg::Int(1)],},
            Subscriber{ bound: 5, returned_satisfactions: 5, record: vec![Arg::Int(1)],},
            Subscriber{ bound: 5, returned_satisfactions: 5, record: vec![Arg::Int(1)],},
            Subscriber{ bound: 100, returned_satisfactions: 100, record: vec![Arg::Int(1)],},
        ];

        for perm in input.iter().permutations(input.len()) {
            let mut ds = NaiveSatisfactionDs::empty(true);
            let mut ds1 = NaiveSatisfactionDs::empty(false);
            for (tmp_rec, i) in perm {
                ds.add_subscriber(tmp_rec.clone(), i.clone());
                ds1.add_subscriber(tmp_rec.clone(), i.clone());
            }
            assert_eq!(ds.subscriber, correct);
            assert_eq!(ds1.subscriber, correct);
        }
    }*/


    // output test
    #[test]
    fn output_property_test_1_sub() {
        let items = [0,1,2,3,4,5];
        for perm in items.iter().permutations(items.len()) {
            let mut ds = NaiveSatisfactionDs::empty(true);
            let mut ds1 = NaiveSatisfactionDs::empty(false);

            ds.add_subscriber(vec![Arg::Int(1)], 0);
            ds1.add_subscriber(vec![Arg::Int(2)], 5);

            let mut ds_out = vec![];
            let mut ds1_out = vec![];

            for i in perm {
                ds.insert(i.clone());
                ds1.insert(i.clone());

                ds_out.append(&mut ds.output());
                ds1_out.append(&mut ds1.output());
            }

            assert_eq!(vec![1,2,3,4,5], order_output(ds_out).entry(vec![Arg::Int(1)]).or_default().clone());
            assert_eq!(vec![0,1,2,3,4], order_output(ds1_out).entry(vec![Arg::Int(2)]).or_default().clone());
        }
    }

    #[test]
    fn output_property_test_2_sub() {
        let items = [0,1,2,3,4,5];
        for perm in items.iter().permutations(items.len()) {
            let mut ds_1 = NaiveSatisfactionDs::empty(true);
            let mut ds_2 = NaiveSatisfactionDs::empty(true);
            let mut ds1_3 = NaiveSatisfactionDs::empty(false);
            let mut ds1_4 = NaiveSatisfactionDs::empty(false);

            ds_1.add_subscriber(vec![Arg::Int(1)], 0);
            ds_2.add_subscriber(vec![Arg::Int(2)], 2);
            ds1_3.add_subscriber(vec![Arg::Int(3)], 5);
            ds1_4.add_subscriber(vec![Arg::Int(4)], 3);

            let mut ds_1_out = vec![];
            let mut ds_2_out = vec![];
            let mut ds1_3_out = vec![];
            let mut ds1_4_out = vec![];

            for i in perm {
                ds_1.insert(i.clone());
                ds_2.insert(i.clone());
                ds1_3.insert(i.clone());
                ds1_4.insert(i.clone());


                ds_1_out.append(&mut ds_1.output());
                ds_2_out.append(&mut ds_2.output());
                ds1_3_out.append(&mut ds1_3.output());
                ds1_4_out.append(&mut ds1_4.output());
            }

            let mut res_since = order_output(ds_1_out);
            let mut res_since_1 = order_output(ds_2_out);
            let mut res_until = order_output(ds1_3_out);
            let mut res_until_1 = order_output(ds1_4_out);

            assert_eq!(vec![1,2,3,4,5], res_since.entry(vec![Arg::Int(1)]).or_default().clone());
            assert_eq!(vec![3,4,5], res_since_1.entry(vec![Arg::Int(2)]).or_default().clone());
            assert_eq!(vec![0,1,2,3,4], res_until.entry(vec![Arg::Int(3)]).or_default().clone());
            assert_eq!(vec![0,1,2], res_until_1.entry(vec![Arg::Int(4)]).or_default().clone());
        }
    }

    #[test]
    fn unzip_output_test() {
        let correct = vec![0,1,2,3,4,5];

        let example1 = unzip_output(vec![vec![1, 3], vec![0,0], vec![4,4], vec![], vec![5,5]]);
        assert_eq!(correct, example1);

        let example2 = unzip_output(vec![vec![0, 5]]);
        assert_eq!(correct, example1);
    }

    #[test]
    fn order_output_test() {
        let correct = vec![0,1,2,3,4,5];
        let input = vec![
            (vec![Arg::Int(1)], vec![1,3], 0),
            (vec![Arg::Int(2)], vec![0, 5], 0),
            (vec![Arg::Int(1)], vec![0,0], 0),
            (vec![Arg::Int(2)], vec![], 0),
            (vec![Arg::Int(1)], vec![4,4], 0),
            (vec![Arg::Int(3)], vec![0,3], 0),
            (vec![Arg::Int(1)], vec![5,5], 0),
            (vec![Arg::Int(3)], vec![4,5], 0),
        ];

        let mut res = order_output(input);

        assert_eq!(correct, res.entry(vec![Arg::Int(1)]).or_default().clone());
        assert_eq!(correct, res.entry(vec![Arg::Int(2)]).or_default().clone());
        assert_eq!(correct, res.entry(vec![Arg::Int(3)]).or_default().clone());
    }


    fn order_output(res : Vec<(Vec<Arg>, Vec<usize>, usize)>) -> HashMap<Vec<Arg>, Vec<usize>> {
        let mut hash : HashMap<Vec<Arg>, Vec<Vec<usize>>> = HashMap::new();
        for (valuation, vec, bound) in res {
            hash.entry(valuation).or_default().push(vec);
        }

        let mut res_hash : HashMap<Vec<Arg>, Vec<usize>> = HashMap::new();
        for (k, vec) in hash {
            res_hash.insert(k, unzip_output(vec));
        }

        return res_hash;
    }


    fn unzip_output(res : Vec<Vec<usize>>) -> Vec<usize> {
        let mut new_res = vec![];
        for ve in res {
            if ve.len() > 1 {
                if ve[0] == ve[1] {
                    new_res.push(ve[0])
                }else {
                    for v in ve[0]..ve[1]+1 {
                        new_res.push(v);
                    }
                }
            }
        }
        new_res.sort();
        return new_res
    }



  /*
    #[test]
    fn output_test_since_1() {
        let mut ds = NaiveSatisfactionDs::empty(true);

        // [] 4 -> [4] no satisfaction
        ds.insert(4);
        assert_eq!(ds.output(), vec![]);

        // [4] 5 -> [(4,5)] no satisfaction
        ds.insert(5);
        assert_eq!(ds.output(), vec![]);

        // [(4,5)] 1 -> [1, (4,5)] satisfaction {1}
        ds.insert(1);
        assert_eq!(ds.output(), vec![1,1]);

        // [1, (4,5)] 2 -> [(1,2), (4,5)] satisfaction {2}
        ds.insert(2);
        assert_eq!(ds.output(), vec![2,2]);

        // [(1,2), (4,5)] 3 -> [(1,5)] satisfaction {3,4,5}
        ds.insert(3);
        assert_eq!(ds.output(), vec![3,5]);

        // [(1,5)] 7 -> [(1,5), 7] no satisfaction
        ds.insert(7);
        assert_eq!(ds.output(), vec![]);

        // [(1,5), 7] 6 -> [(1,7)] satisfaction {6,7}
        ds.insert(6);
        assert_eq!(ds.output(), vec![6,7]);
    }

    #[test]
    fn output_test_since_2() {
        let mut ds = NaiveSatisfactionDs::empty(true);

        // [] 4 -> [4] no satisfaction
        ds.insert(4);
        assert_eq!(ds.output(), vec![4,4]);

        // [4] 5 -> [(4,5)] no satisfaction
        ds.insert(5);
        assert_eq!(ds.output(), vec![5,5]);

        // [(4,5)] 7 -> [(4,5), 7] no satisfaction
        ds.insert(7);
        assert_eq!(ds.output(), vec![]);

        // [(4,5), 7] 6 -> [(4,7)] satisfaction {6,7}
        ds.insert(6);
        assert_eq!(ds.output(), vec![6,7]);
    }

    #[test]
    fn output_test_since_3() {
        let mut ds = NaiveSatisfactionDs::empty(true);
        // [] 0 -> [0] no satisfaction
        ds.insert(0);
        assert_eq!(ds.output(), vec![]);

        print_vec(ds.satisfactions.clone());

        println!("lower bound {}", ds.bound.clone());
        println!("returned sats {}", ds.returned_satisfactions.clone());

        ds.insert(3);
        print_vec(ds.satisfactions.clone());

        assert_eq!(ds.output(), vec![3, 3]);
    }

    #[test]
    fn output_test_until_1() {
        let mut ds = NaiveSatisfactionDs::empty(false);
        ds.slide_bound(6);

        // [] 4 -> [4] no satisfaction
        ds.insert(4);
        assert_eq!(ds.output(), vec![]);

        // [4] 5 -> [(4,5)] 4 and 5
        ds.insert(5);
        assert_eq!(ds.output(), vec![4,5]);

        // [(4,5)] 1 -> [1, (4,5)] v
        ds.insert(1);
        assert_eq!(ds.output(), vec![]);

        // [1, (4,5)] 2 -> [(1,2), (4,5)] no satisfaction
        ds.insert(2);
        assert_eq!(ds.output(), vec![]);

        // [(1,2), (4,5)] 3 -> [(1,5)] satisfaction {1,2,3}
        ds.insert(3);
        assert_eq!(ds.output(), vec![1, 3]);

        // [(1,5)] 0 -> [(0,5)] 1 satisfaction
        ds.insert(0);
        assert_eq!(ds.output(), vec![0,0]);
    }

    #[test]
    fn output_test_until_2() {
        let mut ds = NaiveSatisfactionDs::empty(false);
        ds.slide_bound(5);

        // [] 4 -> [4] no satisfaction
        ds.insert(4);
        assert_eq!(ds.output(), vec![4,4]);

        // [4] 3 -> [(3,4)] no satisfaction
        ds.insert(3);
        assert_eq!(ds.output(), vec![3,3]);

        // [(3, 4)] 0 -> [0, (3, 4)] no satisfaction
        ds.insert(0);
        assert_eq!(ds.output(), vec![]);

        // [0, (3, 4)] 1 -> [(0, 1), (3, 4)] no satisfaction
        ds.insert(1);
        assert_eq!(ds.output(), vec![]);

        // [(0, 1), (3, 4)] 2 -> [(0, 4)] no satisfaction
        ds.insert(2);
        assert_eq!(ds.output(), vec![0,2]);
    }

    #[test]
    fn output_test_until_3() {
        let mut ds = NaiveSatisfactionDs::empty(false);
        ds.slide_bound(4);

        // [4] 3 -> [(3,4)] no satisfaction
        ds.insert(3);
        assert_eq!(ds.output(), vec![3,3]);

        // [(3, 4)] 0 -> [0, (3, 4)] no satisfaction
        ds.insert(0);
        assert_eq!(ds.output(), vec![]);

        // [0, (3, 4)] 1 -> [(0, 1), (3, 4)] no satisfaction
        ds.insert(1);
        assert_eq!(ds.output(), vec![]);

        // [(0, 1), (3, 4)] 2 -> [(0, 4)] no satisfaction
        ds.insert(2);
        assert_eq!(ds.output(), vec![0,2]);
    }

    #[test]
    fn slide_test_since() {
        let data = vec![Interval(1,7), Literal(9), Interval(15, 56), Literal(58), Interval(60,78)];
        let mut ds = NaiveSatisfactionDs::init(true, data.clone(), 0);

        assert_eq!(ds.output(), vec![1,7]);

        // remove elements that fall out of the interval
        // clean all elements that are smaller or equal to 7
        ds.slide_bound(7);
        assert_eq!(ds.satisfactions, vec![Literal(9), Interval(15, 56), Literal(58), Interval(60,78)]);

        ds.satisfactions = data.clone();
        ds.slide_bound(56);
        assert_eq!(ds.satisfactions, vec![Literal(58), Interval(60,78)]);

        ds.satisfactions = data.clone();
        ds.slide_bound(57);
        assert_eq!(ds.satisfactions, vec![Literal(58), Interval(60,78)]);


        // remove all elements if the new bound is higher than all elements
        ds.satisfactions = data.clone();
        ds.slide_bound(100);
        assert_eq!(ds.satisfactions, vec![]);

        //let mut ds1 = NaiveSatisfactionDs { lower_bound: 0, satisfactions: vec![], returned_satisfactions : 0 };

        let mut ds1 = NaiveSatisfactionDs::init(true,data.clone(), 0);
        ds1.slide_bound(78);
        assert_eq!(ds1.satisfactions, vec![]);

        // keep all elements
        let data1 = vec![Interval(4,7), Literal(9), Interval(15, 56), Literal(58), Interval(60,78)];
        let mut ds2 = NaiveSatisfactionDs::init(true, data1.clone(), 0);
        ds2.slide_bound(2);
        assert_eq!(ds2.satisfactions, vec![Interval(4,7), Literal(9), Interval(15, 56), Literal(58), Interval(60,78)]);

        let mut ds2 = NaiveSatisfactionDs::init(true,data1.clone(), 0);
        ds2.slide_bound(0);
        assert_eq!(ds2.satisfactions, vec![Interval(4,7), Literal(9), Interval(15, 56), Literal(58), Interval(60,78)]);

        let data2 = vec![Literal(0), Literal(3)];
        let mut ds3 = NaiveSatisfactionDs::init(true, data2.clone(), 0);
        ds3.slide_bound(2);
        assert_eq!(ds3.satisfactions, vec![Literal(3)]);

        let data3 = vec![Literal(0), Literal(2)];
        let mut ds4 = NaiveSatisfactionDs::init(true, data3.clone(), 0);
        ds4.slide_bound(1);
        assert_eq!(ds4.satisfactions, vec![Literal(2)]);
    }


    #[test]
    fn slide_test_until() {
        let data = vec![Interval(1,7), Literal(9), Interval(15, 56), Literal(58), Interval(60,78)];
        let mut ds = NaiveSatisfactionDs::init(false, data.clone(), 0);

        // remove elements that fall out of the interval
        // clean all elements that are smaller or equal to 7
        ds.slide_bound(57);
        assert_eq!(ds.satisfactions, vec![Interval(1,7), Literal(9), Interval(15, 56)]);
        assert_eq!(ds.output(), vec![15, 56]);

        ds.satisfactions = data.clone();
        ds.slide_bound(56);
        assert_eq!(ds.satisfactions, vec![Interval(1,7), Literal(9), Interval(15, 55)]);

        ds.satisfactions = data.clone();
        ds.slide_bound(100);
        assert_eq!(ds.satisfactions, data.clone());

        // remove all elements if the new bound is higher than all elements
        ds.satisfactions = data.clone();
        ds.slide_bound(16);
        assert_eq!(ds.satisfactions, vec![Interval(1,7), Literal(9), Literal(15)]);

        ds.slide_bound(15);
        assert_eq!(ds.satisfactions, vec![Interval(1,7), Literal(9), Literal(15)]);

        let mut ds1 = NaiveSatisfactionDs::init(false,data.clone(), 0);
        ds1.slide_bound(78);
        assert_eq!(ds1.satisfactions, vec![Interval(1,7), Literal(9), Interval(15, 56), Literal(58), Interval(60,77)]);

        // keep all elements
        let data1 = vec![Interval(4,7), Literal(9), Interval(15, 56), Literal(58), Interval(60,78)];
        let mut ds2 = NaiveSatisfactionDs::init(false, data1.clone(), 0);
        ds2.slide_bound(10);
        assert_eq!(ds2.satisfactions, vec![Interval(4,7), Literal(9)]);

        let mut ds2 = NaiveSatisfactionDs::init(false,data1.clone(), 0);
        ds2.slide_bound(7);
        assert_eq!(ds2.satisfactions, vec![Interval(4,6)]);
    }

    #[test]
    fn clean_up_test() {
        // given a time point of an advanced frontier or gap remove every satisfaction <= the given time point
        let data = vec![Interval(1,7), Literal(9), Interval(15, 56), Literal(58), Interval(60,78)];
        let mut ds_since = NaiveSatisfactionDs::init(true, data.clone(), 0);
        let mut ds_until = NaiveSatisfactionDs::init(false, data.clone(), 0);
        ds_until.slide_bound(58);

        // both receive it is safe to drop everything including 0
        ds_since.clean_up(0);
        ds_until.clean_up(0);

        assert_eq!(ds_since.copy_satisfactions(), data.clone());
        assert_eq!(ds_until.copy_satisfactions(), vec![Interval(1,7), Literal(9), Interval(15, 56), Literal(58)]);

        assert_eq!(ds_since.copy_satisfactions(), data.clone());
        assert_eq!(ds_until.copy_satisfactions(), vec![Interval(1,7), Literal(9), Interval(15, 56), Literal(58)]);

        // both receive the notification that time point 8 is a gap
        ds_since.clean_up(8);
        ds_until.clean_up(8);

        assert_eq!(ds_since.copy_satisfactions(), vec![Literal(9), Interval(15, 56), Literal(58), Interval(60,78)]);
        assert_eq!(ds_until.copy_satisfactions(), vec![Literal(9), Interval(15, 56), Literal(58)]);

        // both receive it is safe to drop everything including 20
        ds_since.clean_up(20);
        ds_until.clean_up(20);

        assert_eq!(ds_since.copy_satisfactions(), vec![Interval(21, 56), Literal(58), Interval(60,78)]);
        assert_eq!(ds_until.copy_satisfactions(), vec![Interval(21, 56), Literal(58)]);

        // both receive it is safe to drop everything including 100
        ds_since.clean_up(100);
        ds_until.clean_up(100);

        assert_eq!(ds_since.copy_satisfactions(), vec![]);
        assert_eq!(ds_until.copy_satisfactions(), vec![]);
    }

    #[test]
    fn safe_to_remove_test() {
        let data = vec![Interval(1,7), Literal(9), Interval(15, 56), Literal(58), Interval(60,78)];
        let mut ds_since = NaiveSatisfactionDs::init(true, data.clone(), 0);
        assert!(ds_since.safe_to_remove(1));

        assert!(!ds_since.safe_to_remove(5));
        assert!(!ds_since.safe_to_remove(8));
        ds_since.output();
        assert!(ds_since.safe_to_remove(8));

        assert!(!ds_since.safe_to_remove(10));


        let mut ds_since = NaiveSatisfactionDs::init(true, data.clone(), 0);
        ds_since.slide_bound(4);
        assert!(!ds_since.safe_to_remove(1));

        assert!(ds_since.safe_to_remove(5));
        assert!(!ds_since.safe_to_remove(8));
        ds_since.output();
        assert!(ds_since.safe_to_remove(8));

        assert!(!ds_since.safe_to_remove(10));



        let mut ds_until = NaiveSatisfactionDs::init(false, data.clone(), 0);
        ds_until.slide_bound(57);
        assert!(ds_until.safe_to_remove(56));
        assert!(!ds_until.safe_to_remove(22));
        assert!(!ds_until.safe_to_remove(15));

        ds_until.output();

        assert!(ds_until.safe_to_remove(15));

        assert!(!ds_until.safe_to_remove(10));


        let mut ds_until = NaiveSatisfactionDs::init(false, data.clone(), 0);
        ds_until.slide_bound(100);
        assert!(ds_until.safe_to_remove(99));
        assert!(!ds_until.safe_to_remove(22));
        assert!(!ds_until.safe_to_remove(15));
        ds_until.output();
        assert!(!ds_until.safe_to_remove(15));

        assert!(!ds_until.safe_to_remove(10));
    }

    #[test]
    fn has_gap_since_test() {
        let data = vec![Interval(1,7), Literal(9), Interval(15, 56), Literal(58), Interval(60,78)];
        let mut ds_since = NaiveSatisfactionDs::init(true, data.clone(), 0);

        // has gap at 8
        let (flag, pos) = ds_since.has_gap(100);
        assert!(flag);
        assert_eq!(8, pos);

        // insert 8 and gap shifts to 10
        ds_since.insert(8);
        let (flag, pos) = ds_since.has_gap(100);
        assert!(flag);
        assert_eq!(10, pos);

        // call on gap free intervals
        let (flag, pos) = ds_since.has_gap(7);
        assert!(!flag);
        assert_eq!(0, pos);

        // call on gap free intervals
        let (flag, pos) = ds_since.has_gap(1);
        assert!(!flag);
        assert_eq!(0, pos);


        // unconnected case
        let data = vec![Interval(1,7), Literal(9), Interval(15, 56), Literal(58), Interval(60,78)];
        let mut ds_since = NaiveSatisfactionDs::init(true, data.clone(), 0);
        ds_since.slide_bound(13);

        let (flag, pos) = ds_since.has_gap(100);
        assert!(flag);
        assert_eq!(14, pos);

        let data = vec![Interval(2,7), Literal(9), Interval(15, 56), Literal(58), Interval(60,78)];
        let mut ds_since = NaiveSatisfactionDs::init(true, data.clone(), 0);
        ds_since.slide_bound(0);

        let (flag, pos) = ds_since.has_gap(7);
        assert!(flag);
        assert_eq!(1, pos);
    }

    #[test]
    fn has_gap_until_test() {
        let data = vec![Interval(1,7), Literal(9), Interval(15, 56), Literal(58), Interval(60,78)];
        let mut ds_until = NaiveSatisfactionDs::init(false, data.clone(), 0);
        ds_until.slide_bound(57);

        // call on gap free intervals
        let (flag, pos) = ds_until.has_gap(15);
        assert!(!flag);
        assert_eq!(0, pos);

        // call on gap free intervals
        let (flag, pos) = ds_until.has_gap(25);
        assert!(!flag);
        assert_eq!(0, pos);

        // call on gap free intervals
        let (flag, pos) = ds_until.has_gap(30);
        assert!(!flag);
        assert_eq!(0, pos);

        // call on interval with gap at 14
        let (flag, pos) = ds_until.has_gap(13);
        assert!(flag);
        assert_eq!(14, pos);


        let data = vec![Interval(1,7), Literal(9)];
        let mut ds_until = NaiveSatisfactionDs::init(false, data.clone(), 0);
        ds_until.slide_bound(9);

        // call on interval with gap at 8
        let (flag, pos) = ds_until.has_gap(1);
        assert!(flag);
        assert_eq!(8, pos);

        // eliminate gap at 8
        ds_until.insert(8);
        let (flag, pos) = ds_until.has_gap(1);
        assert!(!flag);
        assert_eq!(0, pos);

        let (flag, pos) = ds_until.has_gap(0);
        assert!(flag);
        assert_eq!(0, pos);
    }

    #[test]
    fn find_index_neg_test() {
        let data = vec![Interval(4, 12), Interval(16,30), Literal(32)];

        assert_eq!(Some(0), find_index_neg(&data, 0));
        assert_eq!(Some(1), find_index_neg(&data, 13));
        assert_eq!(Some(2), find_index_neg(&data, 32));
        assert_eq!(Some(3), find_index_neg(&data, 100));
    }

    #[test]
    fn has_gap_at_test() {
        let data = vec![Interval(1, 12), Interval(14, 20), Literal(22), Interval(24, 26)];
        let mut ds = NaiveSatisfactionDs::init(true, data.clone(), 0);

        assert!(ds.has_gap_at(0));
        assert!(!ds.has_gap_at(1));
        assert!(ds.has_gap_at(13));
        assert!(!ds.has_gap_at(14));
        assert!(ds.has_gap_at(21));
        assert!(!ds.has_gap_at(22));
        assert!(ds.has_gap_at(100));
    }*/
}
