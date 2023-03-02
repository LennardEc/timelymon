use std::cmp::Ordering;
use std::cmp::Ordering::{Equal, Greater, Less};
use std::fmt;
use std::fmt::Formatter;
use dataflow_constructor::SatisfactionDs::Intervals::{Interval, Literal};

pub trait SatisfactionDs {
    fn empty() -> Self;
    fn init(satisfaction: Vec<Intervals>, lower_bound: usize) -> Self;
    fn clone(self: &mut Self) -> Self;
    fn get_bound(self: &mut Self) -> u64;
    fn copy_satisfactions(self: &mut Self) -> Vec<Intervals>;
    fn slide_lower_bound(self: &mut Self, new_bound: usize);
    fn insert(self: &mut Self, time_point : usize);
    fn output(self: &mut Self) -> Vec<usize>;
}

#[derive(Hash, Eq, Clone, Debug, PartialEq, PartialOrd, Ord, Abomonation)]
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

#[derive(Default)]
pub struct NaiveSatisfactionDs {
    pub(crate) lower_bound: u64,
    pub(crate) satisfactions: Vec<Intervals>,
    pub(crate) returned_satisfactions: u64,
}

fn compare(interval : &Intervals, time_point : usize) -> i8 {
    match interval {
        Literal(a) => if time_point < *a as usize { -1 } else if time_point > *a as usize { 1 } else { 0 },
        Interval(a, b) => if time_point < *a as usize { -1 } else if time_point > *b as usize { 1 } else { 0 }
    }
}

fn find_index(tmp : Vec<Intervals>, k: usize) -> usize {
    let mut start = 0;
    let mut end = tmp.len() - 1;
    // Traverse the search space
    while start <= end {
        let mut mid = (start + end) / 2;
        // If k is found
        let comp = compare(&tmp[mid], k);
        if comp == 0 {
            return mid;
        } else if comp == 1 {
            start = mid + 1;
        } else {
            end = mid - 1;
        }
    }
    return end+1;
}

impl SatisfactionDs for NaiveSatisfactionDs {
    fn empty() -> Self{
        NaiveSatisfactionDs{
            lower_bound: 0,
            satisfactions: vec![],
            returned_satisfactions: 0,
        }
    }

    fn init(satisfaction : Vec<Intervals>, lower_bound: usize) -> Self{
        NaiveSatisfactionDs {
            lower_bound: lower_bound as u64,
            satisfactions: satisfaction,
            returned_satisfactions: lower_bound as u64,
        }
    }

    fn clone(self: &mut Self) -> Self {
        NaiveSatisfactionDs{
            lower_bound: self.lower_bound.clone(),
            satisfactions: self.satisfactions.clone(),
            returned_satisfactions: self.returned_satisfactions.clone(),
        }
    }

    fn get_bound(self: &mut Self) -> u64 {
        self.lower_bound.clone()
    }

    fn copy_satisfactions(self: &mut Self) -> Vec<Intervals> {
        self.satisfactions.clone()
    }

    fn slide_lower_bound(&mut self, new_bound: usize) {
        if new_bound <= self.lower_bound as usize {
            return;
        }

        let is_empty = self.satisfactions.is_empty();
        if is_empty {
            self.lower_bound = new_bound as u64;
            self.returned_satisfactions = new_bound as u64;
            return;
        }

        // if first element is bigger than new bound don't no garbage collection
        let no_clean_flag = match self.satisfactions[0] {
            Literal(a) => (a > new_bound as u64),
            Interval(a, _) => (a > new_bound as u64)
        };

        // clean satisfactions if non-empty
        if !is_empty && !no_clean_flag {
            // new bound +1 because we only want to consider values bigger than new_bound not equal
            let mut new_ind = find_index(self.satisfactions.clone(), new_bound+1);

            // if all the elements are smaller than the new_bound
            if new_ind >= self.satisfactions.len() {
                self.satisfactions = Vec::new();
            }else {
                let new_first = match self.satisfactions[new_ind] {
                    Literal(a) => Literal(a),
                    // if new bound is in the middle -> adjust interval or
                    // if new bound is the last element of the interval change to
                    Interval(a, b) => if (a < new_bound as u64) && ((new_bound as u64) < b) {Interval((new_bound + 1) as u64, b)}
                    else if (new_bound as u64) + 1 == b {Literal(b)} else {Interval(a, b)}
                };

                self.satisfactions[new_ind] = new_first;

                let mut counter = 0;
                self.satisfactions.retain(|_| {
                    let t = counter < new_ind;
                    counter += 1;
                    !t}
                );
            }
        }

        // set new values
        self.lower_bound = new_bound as u64;
        self.returned_satisfactions = new_bound as u64;
    }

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
        let index = find_index(self.satisfactions.clone(), time_point);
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

    fn output(&mut self) -> Vec<usize> {
        let head = &self.satisfactions[0];

        // check if the first element is connected to the lower bound in other words consecutive
        let first_elem_connect = match head {
            Literal(a) => a-1 == self.lower_bound,
            Interval(a, _) => a-1 == self.lower_bound,
        };

        // get the former largest element
        let longest_seq = match head {
            Literal(a) => a,
            Interval(_, b) => b,
        };

        // return an empty vector if there is no connection between lower bound and minimum
        // if the first element is connected and the new longest sequence is bigger than the highest returned satisfaction
        return if first_elem_connect && (longest_seq > &self.returned_satisfactions) {
            let lower_elem = &self.returned_satisfactions + 1;
            self.returned_satisfactions = longest_seq.clone();
            vec![lower_elem as usize, longest_seq.clone() as usize]
        } else {
            vec![]
        }
    }
}


#[cfg(test)]
mod test_ds {
    use std::cmp::Ordering;
    use std::collections::HashMap;
    use dataflow_constructor::SatisfactionDs::{compare, find_index, Intervals, NaiveSatisfactionDs, SatisfactionDs};
    use dataflow_constructor::SatisfactionDs::Intervals::{Interval, Literal};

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
    fn inset_test() {
        //let mut ds = NaiveSatisfactionDs {lower_bound: 0, satisfactions: vec![], returned_satisfactions : 0};
        let mut ds = NaiveSatisfactionDs::empty();

        // [] 3 -> [3]
        //NaiveSatisfactionDs::insert(&mut ds, 3);
        ds.insert(3);
        print_vec(ds.satisfactions.clone());
        assert!(interval_vec_eq(ds.satisfactions.clone(), vec![Literal(3)]));

        // [3] 4 -> [(3,4)]
        //NaiveSatisfactionDs::insert(&mut ds, 4);
        ds.insert(4);
        print_vec(ds.satisfactions.clone());
        assert!(interval_vec_eq(ds.satisfactions.clone(), vec![Intervals::Interval(3,4)]));

        // [(3,4)] 1 -> [1, (3,4)]
        ds.insert( 1);
        print_vec(ds.satisfactions.clone());
        assert!(interval_vec_eq(ds.satisfactions.clone(), vec![Literal(1), Intervals::Interval(3,4)]));

        // [1, (3,4)] 2 -> [(1,4)]
        ds.insert(2);
        print_vec(ds.satisfactions.clone());
        assert!(interval_vec_eq(ds.satisfactions.clone(), vec![Intervals::Interval(1,4)]));

        // [(1,4)] 6 -> [(1,4), 6]
        ds.insert(6);
        print_vec(ds.satisfactions.clone());
        assert!(interval_vec_eq(ds.satisfactions.clone(), vec![Intervals::Interval(1,4), Literal(6)]));

        // [(1,4), 6] 5 -> [(1,6)]
        ds.insert(5);
        print_vec(ds.satisfactions.clone());
        assert!(interval_vec_eq(ds.satisfactions.clone(), vec![Intervals::Interval(1,6)]));
    }

    #[test]
    fn inset_test1() {
        let mut ds = NaiveSatisfactionDs::empty();

        // [] 4 -> [4]
        ds.insert(4);
        print_vec(ds.satisfactions.clone());
        assert!(interval_vec_eq(ds.satisfactions.clone(), vec![Literal(4)]));

        // [4] 5 -> [(4,5)]
        ds.insert(5);
        print_vec(ds.satisfactions.clone());
        assert!(interval_vec_eq(ds.satisfactions.clone(), vec![Intervals::Interval(4,5)]));

        // [(4,5)] 1 -> [1, (4,5)]
        ds.insert(1);
        print_vec(ds.satisfactions.clone());
        assert!(interval_vec_eq(ds.satisfactions.clone(), vec![Literal(1), Intervals::Interval(4,5)]));

        // [1, (4,5)] 2 -> [(1,2), (4,5)]
        ds.insert(2);
        print_vec(ds.satisfactions.clone());
        assert!(interval_vec_eq(ds.satisfactions.clone(), vec![Intervals::Interval(1,2), Intervals::Interval(4,5)]));

        // [(1,2), (4,5)] 3 -> [(1,5)]
        ds.insert(3);
        print_vec(ds.satisfactions.clone());
        assert!(interval_vec_eq(ds.satisfactions.clone(), vec![Intervals::Interval(1,5)]));

        // [(1,5)] 0 -> [(0, 5)]
        ds.insert(0);
        print_vec(ds.satisfactions.clone());
        assert!(interval_vec_eq(ds.satisfactions.clone(), vec![Intervals::Interval(0,5)]));
    }

    #[test]
    fn output_test_1() {
        let mut ds = NaiveSatisfactionDs::empty();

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
    fn output_test_2() {
        let mut ds = NaiveSatisfactionDs::empty();
        ds.slide_lower_bound(3);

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
    fn slide_test() {
        let data = vec![Interval(1,7), Literal(9), Interval(15, 56), Literal(58), Interval(60,78)];
        let mut ds = NaiveSatisfactionDs::init( data.clone(), 0);

        assert_eq!(ds.output(), vec![1,7]);

        // remove elements that fall out of the interval
        // clean all elements that are smaller or equal to 7
        ds.slide_lower_bound(7);
        assert_eq!(ds.satisfactions, vec![Literal(9), Interval(15, 56), Literal(58), Interval(60,78)]);

        ds.satisfactions = data.clone();
        ds.slide_lower_bound(56);
        assert_eq!(ds.satisfactions, vec![Literal(58), Interval(60,78)]);

        ds.satisfactions = data.clone();
        ds.slide_lower_bound(57);
        assert_eq!(ds.satisfactions, vec![Literal(58), Interval(60,78)]);


        // remove all elements if the new bound is higher than all elements
        ds.satisfactions = data.clone();
        ds.slide_lower_bound(100);
        assert_eq!(ds.satisfactions, vec![]);

        let mut ds1 = NaiveSatisfactionDs { lower_bound: 0, satisfactions: vec![], returned_satisfactions : 0 };

        let mut ds1 = NaiveSatisfactionDs::init(data.clone(), 0);
        ds1.slide_lower_bound(78);
        assert_eq!(ds1.satisfactions, vec![]);

        // keep all elements
        let data1 = vec![Interval(4,7), Literal(9), Interval(15, 56), Literal(58), Interval(60,78)];
        let mut ds2 = NaiveSatisfactionDs::init(data1.clone(), 0);
        ds2.slide_lower_bound(2);
        assert_eq!(ds2.satisfactions, vec![Interval(4,7), Literal(9), Interval(15, 56), Literal(58), Interval(60,78)]);

        let mut ds2 = NaiveSatisfactionDs::init(data1.clone(), 0);
        ds2.slide_lower_bound(0);
        assert_eq!(ds2.satisfactions, vec![Interval(4,7), Literal(9), Interval(15, 56), Literal(58), Interval(60,78)]);
    }
}
