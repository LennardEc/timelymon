use std::cmp::{max, Ordering};
use std::collections::BTreeSet;
use std::ops::Range;
use rand::Rng;
use operators::data_structures::observation_sequence::{InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use operators::data_structures::observation_sequence::InfinityIntervalsReturn::{Interval, Literal};
use timeunits::TimeInterval;

pub trait OverlapFreeSequencesPast {
    fn new(time_interval: TimeInterval) -> Self;
    fn insert(self: &mut Self, tp:usize, time_interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>>;
    fn update(self: &mut Self, relevant_tp: Vec<usize>) -> Vec<usize>;
}

#[derive(Hash, Eq, Clone, Debug)]
pub struct Sat {
    tp: usize,
    lowest: usize,
    highest: usize,
    init: bool
}

impl Sat {
    fn new(tup: (usize, usize, usize, bool)) -> Sat {
        Sat {
            tp: tup.0,
            lowest: tup.1,
            highest: tup.2,
            init: tup.3,
        }
    }
}

impl PartialEq<Self> for Sat {
    fn eq(&self, other: &Self) -> bool {
        &self.tp == &other.tp
    }
}

impl PartialOrd<Self> for Sat {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        let self_tp = &self.tp;
        let other_tp = &other.tp;
        if self_tp > other_tp {
            Some(Ordering::Greater)
        } else if self_tp < other_tp {
            Some(Ordering::Less)
        } else {
            Some(Ordering::Equal)
        }
    }
}

impl Ord for Sat {
    fn cmp(&self, other: &Self) -> Ordering {
        let self_tp = &self.tp;
        let other_tp = &other.tp;
        if self_tp > other_tp {
            Ordering::Greater
        } else if self_tp < other_tp {
            Ordering::Less
        } else {
            Ordering::Equal
        }
    }
}

#[derive(Hash, Eq, Clone, Debug, PartialEq, PartialOrd, Ord)]
pub struct BetaSatisfaction {
    timepoints: BTreeSet<usize>,
    satisfactions: Vec<Sat>,
    process_data: fn(usize, TimeInterval, &mut ObservationSequence) -> Range<usize>,
    insert_data: fn(&mut BetaSatisfaction, usize, usize, usize, bool) -> Vec<Range<usize>>,
}

impl OverlapFreeSequencesPast for BetaSatisfaction {
    fn new(interval: TimeInterval) -> Self {
        let fn_data_process = if interval.get_raw_start() == 0 { process_data_once_0_b } else { process_data_once_a_b };
        let fn_insert = if interval.get_raw_start() == 0 { once_insert_0_b } else { once_insert_a_b };
        BetaSatisfaction {
            timepoints: BTreeSet::new(),
            satisfactions: Vec::new(),
            process_data: fn_data_process,
            insert_data: fn_insert,
        }
    }

    fn insert(self: &mut Self, tp: usize, time_interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
        if !self.timepoints.contains(&tp) {
            // call process_data_function
            let tmp_sats = (self.process_data)(tp, time_interval, obs_seq);
            // pass results to insert
            (self.insert_data)(self, tp, tmp_sats.start, tmp_sats.end, tmp_sats.is_empty())
        } else {
            vec![0..0]
        }
    }

    fn update(self: &mut Self, relevant_tp: Vec<usize>) -> Vec<usize> {
        todo!()
    }
}

fn once_insert_a_b(betas: &mut BetaSatisfaction, tp: usize, lowest: usize, highest: usize, init: bool) -> Vec<Range<usize>> {
    todo!()
}

fn once_insert_0_b_handle_pred(betas: &mut BetaSatisfaction, tp: usize, lowest: usize, highest: usize, index: usize, output: bool, is_succ: bool) -> Range<usize> {
    let mut range = 0..0usize;
    let mut overlap = false;
    if let Some(pred) = betas.satisfactions.get_mut(index) {
        overlap = pred.tp >= tp || pred.tp+1 == tp || pred.highest >= lowest || pred.highest+1 == lowest;
        pred.tp = max(tp, pred.tp);
        if output {
            range = pred.highest+1..highest+1;
        }
        pred.highest = max(pred.highest, highest);
    }

    if overlap && index+1 < betas.satisfactions.len() && is_succ {
        betas.satisfactions.remove(index+1);
    }

    range
}

fn once_insert_0_b_handle_succ(betas: &mut BetaSatisfaction, tp: usize, lowest: usize, highest: usize, index: usize) -> Vec<Range<usize>> {
    let mut ranges = Vec::new();
    let beta_length = betas.satisfactions.len();
    let mut succ = betas.satisfactions.get(index).unwrap().clone();
    if highest > succ.highest {
        //println!("case 1");
        let has_next = index <= beta_length-1;
        let initial_range = tp..succ.lowest;
        //println!("       intital range {:?}", initial_range);
        ranges.push(initial_range);
        let mut remove_stack = Vec::new();

        if has_next {
            let i = index+1;
            loop {
                if let Some(next_succ) = betas.satisfactions.get(i) {
                    let overlap = highest >= next_succ.lowest || highest+1 == next_succ.lowest;
                    let higher = highest > next_succ.highest;
                    if !overlap {
                        break
                    } else if overlap && !higher {
                        remove_stack.push(betas.satisfactions.remove(i));
                        break
                    } else {
                        remove_stack.push(betas.satisfactions.remove(i));
                    }
                } else {
                    break
                }
            }

            succ.lowest = lowest;
            //println!("          succ: {:?}", succ);
            let mut right_bound = succ.highest.clone();
            // incrementally update succ until all changes are incorporated
            for elem in remove_stack {
                //println!("          elem: {:?}", elem);
                let gap_range = succ.highest+1..elem.lowest;
                ranges.push(gap_range);

                succ.tp = elem.tp;
                succ.highest = elem.highest;
                right_bound = elem.highest;
            }

            //println!("        right_bound {:?}    highest {:?}", right_bound, highest);
            if right_bound <= highest {
                let end_range = right_bound+1..highest+1;
                ranges.push(end_range);
                succ.highest = max(succ.highest, highest);;
            }
        } else {
            //println!("case 2");
            // add end range
            succ.lowest = tp;
            let end_range = succ.highest+1..highest+1;
            succ.highest = highest;
            ranges.push(end_range);
        }
    } else {
        //println!("case 3");
        // initial range
        ranges.push(tp..succ.lowest);
        succ.lowest = lowest;
    }

    betas.satisfactions[index] = succ;
    ranges
}

fn once_insert_0_b(betas: &mut BetaSatisfaction, tp: usize, lowest: usize, highest: usize, init: bool) -> Vec<Range<usize>> {
    if betas.satisfactions.is_empty() {
        // case 1 trivial insert
        betas.timepoints.insert(tp);
        betas.satisfactions.push(Sat::new((tp, lowest, highest, init)));
        vec![lowest..highest+1]
    } else {
        if !betas.timepoints.contains(&tp) {
            betas.timepoints.insert(tp);
            // in case the new satisfaction was merged with the successor notify pred
            let (opt_pred, opt_succ) = range(&betas.satisfactions, tp);

            let has_pred = opt_pred.is_some();
            let pred_overlap = if has_pred {
                let highest = betas.satisfactions.get(opt_pred.unwrap()).unwrap().highest;
                highest >= lowest || highest+1 == lowest
            } else { false };

            let has_succ = opt_succ.is_some();
            let succ_overlap = if has_succ {
                let lowest = betas.satisfactions.get(opt_succ.unwrap()).unwrap().lowest;
                highest >= lowest || highest+1 >= lowest
            } else { false };

            //println!("     Case (pred: {:?}, succ {:?})", has_pred, has_succ);

            if !pred_overlap && !succ_overlap {
                // trivial insert no overlap
                let index = if has_succ {
                    opt_succ.unwrap()
                } else {
                    opt_pred.unwrap()+1
                };
                betas.satisfactions.insert(index, Sat::new((tp, lowest, highest, init)));

                //res
                vec![lowest..highest+1]
            } else if pred_overlap && !succ_overlap {
                //println!("       has pred");
                let res = once_insert_0_b_handle_pred(betas, tp, lowest, highest, opt_pred.unwrap(), true, false);
                vec![res]
            } else if !pred_overlap && succ_overlap {
                //println!("       has succ");
                let res = once_insert_0_b_handle_succ(betas, tp, lowest, highest, opt_succ.unwrap());
                res
            } else {
                //println!("       has both");
                let res = once_insert_0_b_handle_succ(betas, tp, lowest, highest, opt_succ.unwrap());
                // get elem at opt_succ and pass those values to pred
                let sat = betas.satisfactions.get(opt_succ.unwrap()).unwrap();
                once_insert_0_b_handle_pred(betas, sat.tp, sat.lowest, sat.highest, opt_pred.unwrap(), false, true);
                res
            }
        } else {
            // ignore duplicate
            vec![0..0]
        }
    }
}

fn range(v: &Vec<Sat>, tp: usize) -> (Option<usize>, Option<usize>){
    if v.len() == 1 {
        // only one element decide if its the pred or succ of tp
        if v[0].lowest > tp {
            (None, Some(0))
        } else {
            (Some(0), None)
        }
    } else {
        let index = find_index_sat(v, tp);
        if index.is_none() {
            (Some(v.len()-1), None)
        } else {
            let ind = index.unwrap();
            if ind == 0 {
                (None, Some(ind))
            } else if ind == v.len() {
                (Some(ind-1), None)
            } else {
                (Some(ind-1), Some(ind))
            }
        }
    }
}

fn find_index_sat(tmp : &Vec<Sat>, k: usize) -> Option<usize> {
    let mut start = 0i64;
    let mut end = (tmp.len() - 1) as i64;
    // Traverse the search space
    while start <= end {
        let mid = (start + end) / 2;
        // If k is found
        if mid < 0 {
            return None;
        }

        let comp = compare_sat(&tmp[mid as usize], k);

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

fn compare_sat(tup : &Sat, time_point : usize) -> i8 {
    let tup_tp = tup.tp;
    if time_point > tup_tp {
        1
    } else if time_point < tup_tp {
        -1
    } else {
        0
    }
}


fn once_insert_a_inf(betas: &mut BetaSatisfaction, sats: Range<usize>, tp: usize, lowest: usize, highest: usize, init: bool) -> Range<usize> {
    todo!()
}

fn once_insert_0_inf(betas: &mut BetaSatisfaction, sats: Range<usize>, tp: usize, lowest: usize, highest: usize, init: bool) -> Range<usize> {
    todo!()
}

fn process_data_once_a_b(tp: usize, interval: TimeInterval, obs_seq : &mut ObservationSequence) ->  Range<usize> {
    return match obs_seq.associated_interval_tp(tp) {
        Literal(beta_ts) => {
            let lower_bound_ts = beta_ts + interval.get_raw_start();
            let upper_bound_ts = beta_ts + interval.get_raw_end();

            match obs_seq.associated_interval_ts_exact(lower_bound_ts, upper_bound_ts) {
                Literal(b) => {
                    b..b+1
                }
                InfinityIntervalsReturn::Interval(a, b) => {
                    a..b+1
                }
                _ => {
                    0..0
                }
            }
        }
        // compute two intervals and get the ts of the overlapping interval and query for tps given the timepoints
        InfinityIntervalsReturn::Interval(low_ts, up_ts) => {
            let snd_lower_bound_ts = up_ts + interval.get_raw_start();
            let fst_upper_bound_ts = low_ts + interval.get_raw_end();

            // the interval upper bound is not certain hence it cannot include the literal to the right
            match obs_seq.associated_interval_ts_inexact(snd_lower_bound_ts, fst_upper_bound_ts) {
                Literal(b) => {
                    b..b+1
                }
                InfinityIntervalsReturn::Interval(a, b) => {
                    a..b+1
                }
                _ => {
                    0..0
                }
            }
        }
        _ => {
            0..0
        }
    }
}
fn process_data_once_0_b(tp: usize, interval: TimeInterval, obs_seq : &mut ObservationSequence) -> Range<usize> {
    return match obs_seq.associated_interval_tp(tp) {
        Literal(beta_ts) => {
            let lower_bound_ts = beta_ts + interval.get_raw_start();
            let upper_bound_ts = beta_ts + interval.get_raw_end();

            match obs_seq.associated_interval_ts_exact(lower_bound_ts, upper_bound_ts) {
                Literal(b) | Interval(_, b)  => {
                    tp..b+1
                }
                _ => {
                    tp..tp+1
                }
            }
        }
        // compute two intervals and get the ts of the overlapping interval and query for tps given the timepoints
        Interval(low_ts, up_ts) => {
            let snd_lower_bound_ts = up_ts + interval.get_raw_start();
            let fst_upper_bound_ts = low_ts + interval.get_raw_end();

            // the interval upper bound is not certain hence it cannot include the literal to the right
            match obs_seq.associated_interval_ts_inexact(snd_lower_bound_ts, fst_upper_bound_ts) {
                Literal(b) | Interval(_, b) => {
                    tp..b+1
                }
                _ => {
                    tp..tp+1
                }
            }
        }
        _ => {
            tp..tp+1
        }
    }
}


#[cfg(test)]
mod test {
    use std::ops::Range;
    use itertools::Itertools;
    use operators::data_structures::overlap_free_sequence::{Sat, range, BetaSatisfaction, OverlapFreeSequencesPast, once_insert_0_b};
    use timeunits::TimeInterval;
    use TS;
    use TS::FINITE;

    #[test]
    fn test_range() {
        let v = Vec::from([Sat::new((0, 0, 0, false)), Sat::new((2, 2, 2, false))]);
        assert_eq!((Some(0), Some(1)), range(&v, 1));
        assert_eq!((Some(1), None), range(&v, 3));

        let v = Vec::from([Sat::new((0, 0, 0, false)), Sat::new((2, 2, 2, false)), Sat::new((5, 5, 5, false))]);
        assert_eq!((Some(1), Some(2)), range(&v, 3));
        assert_eq!((Some(2), None), range(&v, 6));

        let v = Vec::from([Sat::new((2, 2, 2, false)), Sat::new((5, 5, 5, false))]);
        assert_eq!((None, Some(0)), range(&v, 1));
        assert_eq!((None, Some(0)), range(&v, 0));
    }

    #[test]
    fn property_1_insert_0_b() {
        let mut data = vec![
            Sat::new((0, 0, 2, true)),
            Sat::new((1, 1, 1, true)),
            Sat::new((2, 2, 4, true)),
            Sat::new((3, 3, 3, true)),
        ];

        let expected_state = vec![Sat::new((3, 0, 4, true))];
        let expected_output = vec![0usize,1usize,2usize,3usize,4usize];

        let mut c = 1;
        for perm in data.iter().permutations(data.len()) {
            let mut betas = BetaSatisfaction::new(TimeInterval::new(FINITE(0), FINITE(2)));
            let mut output = Vec::new();
            for d in perm {
                println!("State before insert: {:?}", betas.satisfactions);
                println!("Attempted update:    {:?}", d);
                let res = once_insert_0_b(&mut betas, d.tp, d.lowest, d.highest, d.init);
                println!("State after insert:  {:?}", betas.satisfactions);
                println!("   Result of update: {:?}\n", materialize_range(res.clone()));
                flatten(res, &mut output);
            }

            assert_eq!(process_res(&mut output), expected_output);
            assert_eq!(expected_state, betas.satisfactions);

            println!("---------------------------- iteration {c} \n\n");
            c+=1;
        }
    }

    #[test]
    fn property_2_insert_0_b() {
        let mut data = vec![
            Sat::new((0, 0, 8, true)),
            Sat::new((2, 2, 4, true)),
            Sat::new((3, 3, 3, true)),
        ];

        let expected_state = vec![Sat::new((3, 0, 10, true))];
        let expected_output = vec![0usize,1usize,2usize,3usize,4usize,5usize,6usize,7usize,8usize];

        let mut c = 1;
        for perm in data.iter().permutations(data.len()) {
            let mut betas = BetaSatisfaction::new(TimeInterval::new(FINITE(0), FINITE(2)));
            let mut output = Vec::new();
            for d in perm {
                println!("State before insert: {:?}", betas.satisfactions);
                println!("Attempted update:    {:?}", d);
                let res = once_insert_0_b(&mut betas, d.tp, d.lowest, d.highest, d.init);
                println!("State after insert:  {:?}", betas.satisfactions);
                println!("   Result of update: {:?}\n", materialize_range(res.clone()));
                flatten(res, &mut output);
            }

            assert_eq!(process_res(&mut output), expected_output);
            assert_eq!(expected_state, betas.satisfactions);

            println!("---------------------------- iteration {c} \n\n");
            c+=1;
        }
    }

    #[test]
    fn property_3_insert_0_b() {
        let mut data = vec![
            Sat::new((0, 0, 1, true)),
            Sat::new((2, 2, 4, true)),
            Sat::new((3, 3, 3, true)),

            Sat::new((6, 6, 7, true)),
            Sat::new((7, 7, 9, true))
        ];

        let expected_state = vec![Sat::new((3, 0, 4, true)), Sat::new((7, 6, 9, true))];
        let expected_output = vec![0usize,1usize,2usize,3usize,4usize,6usize,7usize,8usize,9usize];

        let mut c = 1;
        for perm in data.iter().permutations(data.len()) {
            let mut betas = BetaSatisfaction::new(TimeInterval::new(FINITE(0), FINITE(2)));
            let mut output = Vec::new();
            for d in perm {
                println!("State before insert: {:?}", betas.satisfactions);
                println!("Attempted update:    {:?}", d);
                let res = once_insert_0_b(&mut betas, d.tp, d.lowest, d.highest, d.init);
                println!("State after insert:  {:?}", betas.satisfactions);
                println!("   Result of update: {:?}\n", materialize_range(res.clone()));
                flatten(res, &mut output);
            }

            assert_eq!(process_res(&mut output), expected_output);
            assert_eq!(expected_state, betas.satisfactions);

            println!("---------------------------- iteration {c} \n\n");
            c+=1;
        }
    }

    fn materialize_range(ranges: Vec<Range<usize>>) -> Vec<usize> {
        let mut res = Vec::new();
        for ran in ranges {
            for r in ran {
                res.push(r);
            }
        }
        res
    }

    fn process_res(res: &mut Vec<usize>) -> Vec<usize> {
        res.sort();
        res.clone()
    }

    fn flatten(input: Vec<Range<usize>>, res: &mut Vec<usize>) {
        for r in input {
            for i in r {
                res.push(i);
            }
        }
    }
}