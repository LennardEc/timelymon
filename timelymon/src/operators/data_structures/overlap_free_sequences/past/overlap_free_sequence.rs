use std::cmp::{Ordering};
use std::collections::BTreeSet;
use std::hash::Hash;
use std::ops::Range;
use operators::data_structures::observation_sequence::{ObservationSequence, TimeSeq};
use operators::data_structures::observation_sequence::InfinityIntervalsReturn::Literal;
use operators::data_structures::overlap_free_sequences::past::shared_funcionalities::max_tp;
use operators::data_structures::overlap_free_sequences::past::variant_0_b::{insert_variant_0_b, once_insert_0_b, process_time_once_0_b, update_variant_0_b};
use operators::data_structures::overlap_free_sequences::past::variant_0_inf::{insert_variant_0_inf, once_insert_0_inf, process_time_once_0_inf, update_variant_0_inf};
use operators::data_structures::overlap_free_sequences::past::variant_a_b::{insert_variant_a_b, once_insert_a_b, process_time_once_a_b, update_variant_a_b};
use operators::data_structures::overlap_free_sequences::past::variant_a_inf::{insert_variant_a_inf, once_insert_a_inf, process_time_once_a_inf, update_variant_a_inf};
use timeunits::TimeInterval;
use types::{SatA, Sat0};

pub trait OverlapFreeSequencesPast {
    fn insert(self: &mut Self, tp:usize, time_interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>>;
    fn update(self: &mut Self, time_interval: TimeInterval, obs_seq: &mut ObservationSequence, relevant_tp: Range<usize>) -> Vec<Range<usize>>;
    fn is_relevant(self: &mut Self, tp: usize) -> bool;
    fn clean_up(self: &mut Self, frontier_tp: usize, interval: TimeInterval, obs_seq: &mut ObservationSequence) -> bool;
    fn set_max_tp(self: &mut Self, max_tp: usize);
}

impl Default for BetaSatisfaction {
    fn default() -> Self {
        BetaSatisfaction {
            timepoints: BTreeSet::new(),
            satisfactions_sat_a: Vec::new(),
            satisfactions_sat_0: Vec::new(),
            parked: Vec::new(),
            insert_variant: insert_variant_0_b,
            process_time: process_time_once_0_b,
            insert_data: once_insert_0_b,
            update_variant: update_variant_0_b,
            min_tp: None,
            max_tp: None,
        }
    }
}

#[derive(Hash, Eq, Clone, Debug, PartialEq, PartialOrd, Ord)]
pub struct BetaSatisfaction {
    pub(crate) timepoints: BTreeSet<usize>,
    pub(crate) satisfactions_sat_a: Vec<SatA>,
    pub(crate) satisfactions_sat_0: Vec<Sat0>,
    pub(crate) parked: Vec<SatA>,
    insert_variant: fn(&mut BetaSatisfaction, usize, TimeInterval, &mut ObservationSequence) -> Vec<Range<usize>>,
    pub(crate) process_time: fn(&mut BetaSatisfaction, TimeInterval, &mut ObservationSequence, Range<usize>) -> Vec<Range<usize>>,
    pub(crate) insert_data: fn(&mut BetaSatisfaction, usize, usize, usize, bool) -> Vec<Range<usize>>,
    update_variant: fn(&mut BetaSatisfaction, TimeInterval, &mut ObservationSequence, Range<usize>) -> Vec<Range<usize>>,
    pub(crate) min_tp: Option<usize>,
    pub(crate) max_tp: Option<usize>,
}

pub fn init_overlap_free_past(interval: TimeInterval) -> BetaSatisfaction {
    let fn_insert_variant = if interval.is_infinite() {
        if interval.get_raw_start() == 0 { insert_variant_0_inf } else { insert_variant_a_inf }
    } else {
        if interval.get_raw_start() == 0 { insert_variant_0_b } else { insert_variant_a_b }
    };

    let fn_time_process = if interval.is_infinite() {
        if interval.get_raw_start() == 0 { process_time_once_0_inf } else { process_time_once_a_inf }
    } else {
        if interval.get_raw_start() == 0 { process_time_once_0_b } else { process_time_once_a_b }
    };

    let fn_update_variant = if interval.is_infinite() {
        if interval.get_raw_start() == 0 { update_variant_0_inf  } else { update_variant_a_inf }
    } else {
        if interval.get_raw_start() == 0 { update_variant_0_b } else { update_variant_a_b }
    };

    let fn_insert = if interval.is_infinite() {
        if interval.get_raw_start() == 0 { once_insert_0_inf } else { once_insert_a_inf }
    } else {
        if interval.get_raw_start() == 0 { once_insert_0_b } else { once_insert_a_b }
    };

    BetaSatisfaction {
        timepoints: BTreeSet::new(),
        satisfactions_sat_a: Vec::new(),
        satisfactions_sat_0: Vec::new(),
        parked: Vec::new(),
        insert_variant: fn_insert_variant,
        process_time: fn_time_process,
        insert_data: fn_insert,
        update_variant: fn_update_variant,
        min_tp: None,
        max_tp: None
    }
}

impl OverlapFreeSequencesPast for BetaSatisfaction {
    fn insert(self: &mut Self, tp: usize, time_interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Vec<Range<usize>> {
        (self.insert_variant)(self, tp, time_interval, obs_seq)
    }

    fn update(self: &mut Self, time_interval: TimeInterval, obs_seq: &mut ObservationSequence, relevant_tp: Range<usize>) -> Vec<Range<usize>> {
        (self.update_variant)(self, time_interval, obs_seq, relevant_tp)
    }

    fn is_relevant(self: &mut Self, tp: usize) -> bool {
        let r1 = if let Some(maximum) = self.max_tp {
            tp > maximum
        } else {
            true
        };
        r1
    }

    fn clean_up(self: &mut Self, frontier_tp: usize, interval: TimeInterval, obs_seq: &mut ObservationSequence) -> bool {
        /*if self.satisfactions_sat_a.is_empty() {
            return false
        }

        // remove all
        if let Some(max_tp) = self.max_tp {
            if frontier_tp >= max_tp {
                return false
            }
        } else {
            return false
        }

        // keep all
        if let Some(min_tp) = self.min_tp {
            if frontier_tp < min_tp {
                return true
            }
        } else {
            return true
        }

        //find index
        let index = match self.satisfactions_sat_a.binary_search_by(|x| { if x.tp > frontier_tp { Ordering::Greater } else { Ordering::Less } }) {
            Ok(idx) | Err(idx) => idx
        };

        println!("index {index}");

        /*if index > 0 && index < self.satisfactions.len() {
            if let Some(beta) = self.satisfactions.get_mut(index) {
                if beta.tp < frontier_tp {
                    beta.lowest = frontier_tp;
                    beta.highest = frontier_tp;
                    beta.tp = frontier_tp;
                }
            }
        }*/
        println!(" Frontier TP {:?}", frontier_tp);
        println!(" {:?}", self.satisfactions_sat_a);
        for _ in 0..index {
            let x = self.satisfactions_sat_a.remove(0);
            println!("   removed {:?}", x);
        }
        println!(" {:?}", self.satisfactions_sat_a);*/
        if interval.is_infinite() {
            if interval.get_raw_start() == 0 {
                clean_up_0_infinite(self, frontier_tp)
            } else {
                clean_up_a_infinite(self, frontier_tp, interval, obs_seq)
            }
        } else {
            true
        }
    }

    fn set_max_tp(self: &mut Self, max_tps: usize) {
        self.max_tp = max_tp(self.max_tp, max_tps);
    }
}

fn clean_up_a_infinite(betas: &mut BetaSatisfaction, frontier_tp: usize, interval: TimeInterval, obs_seq: &mut ObservationSequence) -> bool {
    if let Some(beta) = betas.satisfactions_sat_0.get_mut(0) {
        //println!("Beta tp {:?}", beta.tp);
        if let Literal(beta_ts) = obs_seq.associated_interval_tp(beta.tp) {
            //println!("  Beta ts {:?}", beta_ts);
            let lower_ts = beta_ts + interval.get_raw_start();
            //println!("  Lowest ts {:?}", lower_ts);
            if let Literal(start_tp) = obs_seq.associated_interval_ts_exact(lower_ts, lower_ts) {
                //println!("    Start tp {:?}", start_tp);
                if obs_seq.start_of_sequence(start_tp) {
                    //println!("      Start of Sequence");
                    beta.tp = frontier_tp;
                    beta.lowest = frontier_tp;
                } else {
                    //println!("      Not start of a sequence --------------------------------------------------------------")
                }
            } else {
                //println!("  No Lowest --------------------------------------------------------------");
            }
        } else {
            //println!("  No TS --------------------------------------------------------------");
        }
    }
    true
}

fn clean_up_0_infinite(betas: &mut BetaSatisfaction, frontier_tp: usize,) -> bool {
    if let Some(beta) = betas.satisfactions_sat_0.get_mut(0) {
        beta.tp = frontier_tp;
        beta.lowest = frontier_tp;
    }
    true
}

#[cfg(test)]
mod test {
    use std::ops::Range;
    use itertools::Itertools;
    use operators::data_structures::observation_sequence::{InfinityIntervalsReturn, ObservationSequence, TimeSeq};
    use operators::data_structures::observation_sequence::InfinityIntervalsReturn::Literal;
    use operators::data_structures::overlap_free_sequences::past::overlap_free_sequence::{init_overlap_free_past, OverlapFreeSequencesPast};
    use operators::data_structures::overlap_free_sequences::past::shared_funcionalities::{find_neighbours, range, range_a_b};
    use operators::data_structures::overlap_free_sequences::past::variant_0_b::once_insert_0_b;
    use operators::data_structures::overlap_free_sequences::past::variant_0_inf::once_insert_0_inf;
    use operators::data_structures::overlap_free_sequences::past::variant_a_b::once_insert_a_b;
    use operators::data_structures::overlap_free_sequences::past::variant_a_inf::once_insert_a_inf;
    use timeunits::TimeInterval;
    use TS::{FINITE, INFINITY};
    use types::{Sat0, SatA};

    /*#[test]
    fn clean_up_test() {
        let interval = TimeInterval::new(FINITE(0), FINITE(1));
        let mut betas = init_overlap_free_past(interval);
        let mut data = vec![Sat::new((0, 0, 0, true)), Sat::new((3, 3, 3, true)), Sat::new((6, 6, 6, true)), ];
        for d in data.clone() {
            once_insert_0_b(&mut betas, d.tp, d.lowest, d.highest, d.init);
        }

        let mut betas0 = betas.clone();
        assert_eq!(true, betas0.clean_up(1));
        assert_eq!(betas0.satisfactions, vec![Sat::new((3, 3, 3, true)), Sat::new((6, 6, 6, true)), ]);
        assert_eq!(true, betas0.clean_up(1));
        assert_eq!(betas0.satisfactions, betas0.satisfactions);

        let mut betas1 = betas.clone();
        assert_eq!(true, betas1.clean_up(5));
        assert_eq!(betas1.satisfactions, vec![Sat::new((6, 6, 6, true)), ]);

        let mut betas2 = betas.clone();
        assert_eq!(false, betas2.clean_up(7));
        assert_eq!(betas2.satisfactions, betas.satisfactions);
    }*/

    #[test]
    fn property_0_insert_a_inf() {
        let mut data = vec![
            Sat0::new((0, 0, 0, false)),
            Sat0::new((3, 0, 0, false)),
            Sat0::new((6, 0, 0, false)),
        ];

        let expected_state = vec![
            Sat0::new((0, 0, 0, false)),
        ];
        let expected_output = vec![];

        let mut time = Vec::new();
        for i in 0..8 {
            time.push((i,i));
        }
        let mut c = 0;
        for perm in time.iter().permutations(time.len()) {
            let interval = TimeInterval::new(FINITE(1), INFINITY);
            let mut betas = init_overlap_free_past(interval);
            let mut obs_seq = ObservationSequence::init();
            let mut v = Vec::new();
            for d in data.clone() {
                //println!("Before {:?}", betas.satisfactions);
                let x = once_insert_a_inf(&mut betas, d.tp, d.lowest, d.highest, d.init);
                //println!("  X {:?}", x);
                flatten(x, &mut v);
                //println!("  Out {:?}", v);
                //println!("After {:?}", betas.satisfactions);
            }
            //println!("{:?}", betas.satisfactions);

            let mut output = Vec::new();
            assert_eq!(process_res(&mut output), expected_output);
            assert_eq!(expected_state, betas.satisfactions_sat_0);
            println!("-----------------{c}");
            c+=1;
        }
    }

    #[test]
    fn property_0_update_a_inf() {
        let mut data = vec![
            Sat0::new((0, 0, 0, false)),
            Sat0::new((3, 0, 0, false)),
            Sat0::new((6, 0, 0, false)),
        ];

        let expected_state = vec![
            Sat0::new((0, 0, 0, false)),
        ];
        let expected_output = vec![1usize, 2usize, 3usize, 4usize, 5usize, 6usize, 7usize];

        let mut time = Vec::new();
        for i in 0..8 {
            time.push((i,i));
        }
        let mut c = 0;
        for perm in time.iter().permutations(time.len()) {
            let interval = TimeInterval::new(FINITE(1), INFINITY);
            let mut betas = init_overlap_free_past(interval);
            let mut obs_seq = ObservationSequence::init();
            let mut v = Vec::new();
            for d in data.clone() {
                //println!("Before {:?}", betas.satisfactions);
                let x = once_insert_a_inf(&mut betas, d.tp, d.lowest, d.highest, d.init);
                //println!("  X {:?}", x);
                flatten(x, &mut v);
                //println!("  Out {:?}", v);
                //println!("After {:?}", betas.satisfactions);
            }
            //println!("{:?}", betas.satisfactions);

            let mut output = Vec::new();
            for (tps, tss) in perm.into_iter() {
                let tp = tps.clone();
                let ts = tss.clone();
                betas.set_max_tp(tp);
                obs_seq.insert(tp, ts);

                let a = interval.get_raw_start();
                let lower = if a > ts { None } else { Some(ts - a) };
                let b = interval.get_raw_end();
                let upper = if b > ts { None } else { Some(ts - b) };

                let range = 0..tp+1;
                //println!("TP {tp}");
                let res = betas.update(interval, &mut obs_seq, range);
                //println!("Res {:?}", res);
                flatten(res, &mut output);
            }
            assert_eq!(process_res(&mut output), expected_output);
            assert_eq!(expected_state, betas.satisfactions_sat_0);
            println!("-----------------{c}");
            c+=1;
        }
    }

    #[test]
    fn property_0_update_0_inf() {
        let mut data = vec![
            Sat0::new((0, 0, 0, true)),
            Sat0::new((3, 3, 3, true)),
            Sat0::new((6, 6, 6, true)),
        ];

        let expected_state = vec![
            Sat0::new((0, 0, 7, true)),
        ];
        let expected_output = vec![7usize];

        let mut time = Vec::new();
        for i in 0..8 {
            time.push((i,i));
        }
        let mut c = 0;
        for perm in time.iter().permutations(time.len()) {
            let interval = TimeInterval::new(FINITE(0), INFINITY);
            let mut betas = init_overlap_free_past(interval);
            let mut obs_seq = ObservationSequence::init();
            let mut v = Vec::new();
            for d in data.clone() {
                //println!("Before {:?}", betas.satisfactions);
                let x = once_insert_0_inf(&mut betas, d.tp, d.lowest, d.highest, d.init);
                //println!("  X {:?}", x);
                flatten(x, &mut v);
                //println!("  Out {:?}", v);
                //println!("After {:?}", betas.satisfactions);
            }
            //println!("{:?}", betas.satisfactions);

            let mut output = Vec::new();
            for (tps, tss) in perm.into_iter() {
                let tp = tps.clone();
                let ts = tss.clone();
                betas.set_max_tp(tp);
                obs_seq.insert(tp, ts);

                let a = interval.get_raw_start();
                let lower = if a > ts { None } else { Some(ts - a) };
                let b = interval.get_raw_end();
                let upper = if b > ts { None } else { Some(ts - b) };

                let range = 0..tp+1;
                //println!("TP {tp}");
                let res = betas.update(interval, &mut obs_seq, range);
                //println!("Res {:?}", res);
                flatten(res, &mut output);
            }
            assert_eq!(process_res(&mut output), expected_output);
            assert_eq!(expected_state, betas.satisfactions_sat_0);
            println!("-----------------{c}");
            c+=1;
        }
    }

    #[test]
    fn property_1_update_0_inf() {
        let mut data = vec![
            Sat0::new((0, 0, 0, true)),
        ];

        let expected_state = vec![
            Sat0::new((0, 0, 7, true)),
        ];
        let expected_output = vec![1usize, 2usize, 3usize, 4usize, 5usize, 6usize, 7usize];

        let mut time = Vec::new();
        for i in 0..8 {
            time.push((i,i));
        }
        let mut c = 0;
        for perm in time.iter().permutations(time.len()) {
            let interval = TimeInterval::new(FINITE(0), INFINITY);
            let mut betas = init_overlap_free_past(interval);
            let mut obs_seq = ObservationSequence::init();
            let mut v = Vec::new();
            for d in data.clone() {
                //println!("Before {:?}", betas.satisfactions);
                let x = once_insert_0_inf(&mut betas, d.tp, d.lowest, d.highest, d.init);
                //println!("  X {:?}", x);
                flatten(x, &mut v);
                //println!("  Out {:?}", v);
                //println!("After {:?}", betas.satisfactions);
            }
            //println!("{:?}", betas.satisfactions);

            let mut output = Vec::new();
            for (tps, tss) in perm.into_iter() {
                let tp = tps.clone();
                let ts = tss.clone();
                betas.set_max_tp(tp);
                obs_seq.insert(tp, ts);

                let a = interval.get_raw_start();
                let lower = if a > ts { None } else { Some(ts - a) };
                let b = interval.get_raw_end();
                let upper = if b > ts { None } else { Some(ts - b) };

                let range = 0..tp+1;
                //println!("TP {tp}");
                let res = betas.update(interval, &mut obs_seq, range);
                flatten(res, &mut output);
            }
            assert_eq!(process_res(&mut output), expected_output);
            assert_eq!(expected_state, betas.satisfactions_sat_0);
            println!("-----------------{c}");
            c+=1;
        }
    }

    #[test]
    fn property_0_update_0_b() {
        let mut data = vec![
            Sat0::new((0, 0, 0, true)),
            Sat0::new((3, 3, 3, true)),
            Sat0::new((6, 6, 6, true)),
        ];

        let expected_state = vec![
            Sat0::new((0, 0, 1, true)),
            Sat0::new((3, 3, 4, true)),
            Sat0::new((6, 6, 7, true)),
        ];
        let expected_output = vec![1usize,4usize,7usize];

        let mut time = Vec::new();
        for i in 0..8 {
            time.push((i,i));
        }

        for perm in time.iter().permutations(time.len()) {
            let interval = TimeInterval::new(FINITE(0), FINITE(1));
            let mut betas = init_overlap_free_past(interval);
            let mut obs_seq = ObservationSequence::init();
            for d in data.clone() {
                once_insert_0_b(&mut betas, d.tp, d.lowest, d.highest, d.init);
            }

            let mut output = Vec::new();
            for (tps, tss) in perm.into_iter() {
                let tp = tps.clone();
                let ts = tss.clone();
                obs_seq.insert(tp, ts);

                let a = interval.get_raw_start();
                let lower = if a > ts { None } else { Some(ts - a) };
                let b = interval.get_raw_end();
                let upper = if b > ts { None } else { Some(ts - b) };

                let range = if lower.is_some() && upper.is_some() {
                    match obs_seq.associated_interval_ts_exact(upper.unwrap(), lower.unwrap()) {
                        Literal(a) => { a..a+1 }
                        InfinityIntervalsReturn::Interval(a, b) => {
                            a..b+1
                        }
                        _ => {0..0}
                    }
                } else if lower.is_some() {
                    match obs_seq.associated_upper_bound_ts(lower.unwrap()) {
                        Literal(a) => {
                            0..a+1
                        }
                        InfinityIntervalsReturn::Interval(a, b) => {
                            a..b+1
                        }
                        _ => {0..0}
                    }
                } else {
                    0..0
                };
                let res = betas.update(interval, &mut obs_seq, range);
                flatten(res, &mut output);
            }
            assert_eq!(process_res(&mut output), expected_output);
            assert_eq!(expected_state, betas.satisfactions_sat_0);
        }
    }

    #[test]
    fn update_0_b_over_extended() {
        let mut data = vec![
            Sat0::new((0, 0, 0, true)),
            Sat0::new((2, 2, 2, true)),
            Sat0::new((4, 4, 4, true))
        ];

        let expected_state = vec![
            Sat0::new((4, 0, 5, true))
        ];
        let expected_output = vec![1usize,3usize,5usize];

        let interval = TimeInterval::new(FINITE(0), FINITE(5));
        let mut betas = init_overlap_free_past(interval);
        for d in data.clone() {
            once_insert_0_b(&mut betas, d.tp, d.lowest, d.highest, d.init);
        }

        let mut obs_seq = ObservationSequence::init();
        for i in 0..5 {
            obs_seq.insert(i,i);
        }

        let tp = 5;
        let ts = 5;
        obs_seq.insert(tp, ts);

        let a = interval.get_raw_start();
        let lower = if a > ts { None } else { Some(ts - a) };
        let b = interval.get_raw_end();
        let upper = if b > ts { None } else { Some(ts - b) };

        let range = if lower.is_some() && upper.is_some() {
            match obs_seq.associated_interval_ts_exact(upper.unwrap(), lower.unwrap()) {
                Literal(a) => { a..a+1 }
                InfinityIntervalsReturn::Interval(a, b) => {
                    a..b+1
                }
                _ => {0..0}
            }
        } else if lower.is_some() {
            match obs_seq.associated_upper_bound_ts(lower.unwrap()) {
                Literal(a) => {
                    0..a+1
                }
                InfinityIntervalsReturn::Interval(a, b) => {
                    a..b+1
                }
                _ => {0..0}
            }
        } else {
            0..0
        };

        let mut output = Vec::new();
        let res = betas.update(interval, &mut obs_seq, range);
        flatten(res, &mut output);
        assert_eq!(process_res(&mut output), expected_output);
        assert_eq!(expected_state, betas.satisfactions_sat_0);
    }


    #[test]
    fn property_1_update_0_b() {
        let mut data = vec![
            Sat0::new((0, 0, 0, true)),
            Sat0::new((2, 2, 2, true)),
            Sat0::new((4, 4, 4, true))
        ];

        let expected_state = vec![
            Sat0::new((4, 0, 5, true))
        ];
        let expected_output = vec![1usize,3usize,5usize];

        let mut time = Vec::new();
        for i in 0..6 {
            time.push((i,i));
        }

        let mut c = 0;
        for perm in time.iter().permutations(time.len()) {
            let interval = TimeInterval::new(FINITE(0), FINITE(4));
            let mut betas = init_overlap_free_past(interval);
            let mut obs_seq = ObservationSequence::init();
            for d in data.clone() {
                once_insert_0_b(&mut betas, d.tp, d.lowest, d.highest, d.init);
            }

            let mut output = Vec::new();
            for (tps, tss) in perm.clone().into_iter() {
                //println!("tp : {tps}");
                let tp = tps.clone();
                let ts = tss.clone();
                obs_seq.insert(tp, ts);

                let a = interval.get_raw_start();
                let lower = if a > ts { None } else { Some(ts - a) };
                let b = interval.get_raw_end();
                let upper = if b > ts { None } else { Some(ts - b) };

                let range = if lower.is_some() && upper.is_some() {
                    match obs_seq.associated_interval_ts_exact(upper.unwrap(), lower.unwrap()) {
                        Literal(a) => { a..a+1 }
                        InfinityIntervalsReturn::Interval(a, b) => {
                            a..b+1
                        }
                        _ => {0..0}
                    }
                } else if lower.is_some() {
                    match obs_seq.associated_upper_bound_ts(lower.unwrap()) {
                        Literal(a) => {
                            0..a+1
                        }
                        InfinityIntervalsReturn::Interval(a, b) => {
                            a..b+1
                        }
                        _ => {0..0}
                    }
                } else {
                    0..0
                };

                //println!("Relevant time points {:?}", range);
                let res = betas.update(interval, &mut obs_seq, range);
                flatten(res, &mut output);
            }
            assert_eq!(expected_state, betas.satisfactions_sat_0);
            assert_eq!(process_res(&mut output), expected_output);
            println!("-----------------{c}");
            c+=1;
        }
    }

    #[test]
    fn test_find_neighbours() {
        let v = Vec::from([Sat0::new((0, 0, 0, false)), Sat0::new((2, 2, 2, false))]);
        assert_eq!((Some(0), Some(1)), find_neighbours(&v, 1));
        assert_eq!((Some(1), None), find_neighbours(&v, 3));

        let v = Vec::from([Sat0::new((0, 0, 0, false)), Sat0::new((2, 2, 2, false)), Sat0::new((5, 5, 5, false))]);
        assert_eq!((Some(1), Some(2)), find_neighbours(&v, 3));
        assert_eq!((Some(2), None), find_neighbours(&v, 6));

        let v = Vec::from([Sat0::new((2, 2, 2, false)), Sat0::new((5, 5, 5, false))]);
        assert_eq!((None, Some(0)), find_neighbours(&v, 1));
        assert_eq!((None, Some(0)), find_neighbours(&v, 0));
    }

    #[test]
    fn test_find_range() {
        let v = Vec::from([Sat0::new((0, 0, 0, false)), Sat0::new((2, 2, 2, false))]);
        assert_eq!((Some(0), Some(0)), range(0, 1, &v, Some(0), Some(2)));
        assert_eq!((Some(1), Some(1)), range(2, 3, &v, Some(0), Some(2)));

        let v = Vec::from([Sat0::new((0, 0, 0, false)), Sat0::new((2, 2, 2, false)), Sat0::new((5, 5, 5, false))]);
        assert_eq!((Some(1), Some(1)), range(2, 3, &v, Some(0), Some(5)));
        assert_eq!((Some(1), Some(2)), range(2, 6, &v, Some(0), Some(5)));
        assert_eq!((None, None), range(6, 7, &v, Some(0), Some(5)));

        let v = Vec::from([Sat0::new((2, 2, 2, false)), Sat0::new((5, 5, 5, false))]);
        assert_eq!((None, None), range(1, 1, &v, Some(2), Some(5)));
        assert_eq!((None, None), range(0, 1, &v, Some(2), Some(5)));

        let v = vec![Sat0::new((0, 0, 0, true)), Sat0::new((3, 3, 3, true)), Sat0::new((6, 6, 6, true)), ];
        assert_eq!((Some(0), Some(0)), range(0, 1, &v, Some(0), Some(6)));
        assert_eq!((Some(1), Some(1)), range(3, 4, &v, Some(0), Some(6)));
    }

    #[test]
    fn test_find_range_a_b() {
        let v = Vec::from([SatA::init((0, 0, 0, 0, false)), SatA::init((2, 2, 2, 2, false))]);
        assert_eq!((Some(0), Some(0)), range_a_b(0, 1, &v, Some(0), Some(2)));
        assert_eq!((Some(1), Some(1)), range_a_b(2, 3, &v, Some(0), Some(2)));

        let v = Vec::from([SatA::init((0, 0, 0, 0, false)), SatA::init((2, 2, 2, 2, false)), SatA::init((5, 5, 5, 5, false))]);
        assert_eq!((Some(1), Some(1)), range_a_b(2, 3, &v, Some(0), Some(5)));
        assert_eq!((Some(1), Some(2)), range_a_b(2, 6, &v, Some(0), Some(5)));
        assert_eq!((None, None), range_a_b(6, 7, &v, Some(0), Some(5)));

        let v = Vec::from([SatA::new((2, 2, 2, false)), SatA::new((5, 5, 5, false))]);
        assert_eq!((None, None), range_a_b(1, 1, &v, Some(2), Some(5)));
        assert_eq!((None, None), range_a_b(0, 1, &v, Some(2), Some(5)));

        let v = vec![SatA::new((0, 0, 0, true)), SatA::new((3, 3, 3, true)), SatA::new((6, 6, 6, true)), ];
        assert_eq!((Some(0), Some(0)), range_a_b(0, 1, &v, Some(0), Some(6)));
        assert_eq!((Some(1), Some(1)), range_a_b(3, 4, &v, Some(0), Some(6)));


        let v = vec![SatA::init((0, 2, 4, 5, true))];
        assert_eq!((Some(0), Some(0)), range_a_b(0, 1, &v, Some(0), Some(6)));
        assert_eq!((None, None), range_a_b(3, 4, &v, Some(0), Some(6)));


        let v = vec![SatA::init((0, 5, 0, 0, true))];
        assert_eq!((Some(0), Some(0)), range_a_b(0, 3, &v, Some(0), Some(6)));
        assert_eq!((Some(0), Some(0)), range_a_b(5, 6, &v, Some(0), Some(6)));
        assert_eq!((Some(0), Some(0)), range_a_b(3, 3, &v, Some(0), Some(6)));
        assert_eq!((Some(0), Some(0)), range_a_b(0, 5, &v, Some(0), Some(6)));
    }

    #[test]
    fn property_1_insert_0_b() {
        let mut data = vec![
            Sat0::new((0, 0, 2, true)),
            Sat0::new((1, 1, 1, true)),
            Sat0::new((2, 2, 4, true)),
            Sat0::new((3, 3, 3, true)),
        ];

        let expected_state = vec![Sat0::new((3, 0, 4, true))];
        let expected_output = vec![0usize,1usize,2usize,3usize,4usize];

        let mut c = 1;
        for perm in data.iter().permutations(data.len()) {
            let mut betas = init_overlap_free_past(TimeInterval::new(FINITE(0), FINITE(2)));
            let mut output = Vec::new();
            for d in perm {
                println!("State before insert: {:?}", betas.satisfactions_sat_a);
                println!("Attempted update:    {:?}", d);
                let res = once_insert_0_b(&mut betas, d.tp, d.lowest, d.highest, d.init);
                println!("State after insert:  {:?}", betas.satisfactions_sat_a);
                println!("   Result of update: {:?}\n", materialize_range(res.clone()));
                flatten(res, &mut output);
            }

            assert_eq!(process_res(&mut output), expected_output);
            assert_eq!(expected_state, betas.satisfactions_sat_0);

            println!("---------------------------- iteration {c} \n\n");
            c+=1;
        }
    }

    #[test]
    fn property_2_insert_0_b() {
        let mut data = vec![
            Sat0::new((0, 0, 8, true)),
            Sat0::new((2, 2, 4, true)),
            Sat0::new((3, 3, 3, true)),
        ];

        let expected_state = vec![Sat0::new((3, 0, 10, true))];
        let expected_output = vec![0usize,1usize,2usize,3usize,4usize,5usize,6usize,7usize,8usize];

        let mut c = 1;
        for perm in data.iter().permutations(data.len()) {
            let mut betas = init_overlap_free_past(TimeInterval::new(FINITE(0), FINITE(2)));
            let mut output = Vec::new();
            for d in perm {
                //println!("State before insert: {:?}", betas.satisfactions_sat_0);
                //println!("Attempted update:    {:?}", d);
                let res = once_insert_0_b(&mut betas, d.tp, d.lowest, d.highest, d.init);
                //println!("State after insert:  {:?}", betas.satisfactions_sat_0);
                //println!("   Result of update: {:?}\n", materialize_range(res.clone()));
                flatten(res, &mut output);
            }

            assert_eq!(process_res(&mut output), expected_output);
            assert_eq!(expected_state, betas.satisfactions_sat_0);

            println!("---------------------------- iteration {c} \n\n");
            c+=1;
        }
    }

    #[test]
    fn property_3_insert_0_b() {
        let mut data = vec![
            Sat0::new((0, 0, 1, true)),
            Sat0::new((2, 2, 4, true)),
            Sat0::new((3, 3, 3, true)),

            Sat0::new((6, 6, 7, true)),
            Sat0::new((7, 7, 9, true))
        ];

        let expected_state = vec![Sat0::new((3, 0, 4, true)), Sat0::new((7, 6, 9, true))];
        let expected_output = vec![0usize,1usize,2usize,3usize,4usize,6usize,7usize,8usize,9usize];

        let mut c = 1;
        for perm in data.iter().permutations(data.len()) {
            let mut betas = init_overlap_free_past(TimeInterval::new(FINITE(0), FINITE(2)));
            let mut output = Vec::new();
            for d in perm {
                println!("State before insert: {:?}", betas.satisfactions_sat_a);
                println!("Attempted update:    {:?}", d);
                let res = once_insert_0_b(&mut betas, d.tp, d.lowest, d.highest, d.init);
                println!("State after insert:  {:?}", betas.satisfactions_sat_a);
                println!("   Result of update: {:?}\n", materialize_range(res.clone()));
                flatten(res, &mut output);
            }

            assert_eq!(process_res(&mut output), expected_output);
            assert_eq!(expected_state, betas.satisfactions_sat_0);

            println!("---------------------------- iteration {c} \n\n");
            c+=1;
        }
    }

    #[test]
    fn parking() {
        let mut data = vec![
            Sat0::new((0, 0, 0, false)),
            Sat0::new((1, 0, 0, false)),
            Sat0::new((2, 0, 0, false)),
            Sat0::new((3, 0, 0, false)),
        ];

        let expected_state = vec![SatA::new((0, 0, 0, false)), SatA::new((1, 0, 0, false)), SatA::new((2, 0, 0, false)), SatA::new((3, 0, 0, false))];

        for perm in data.iter().permutations(data.len()) {
            let mut betas = init_overlap_free_past(TimeInterval::new(FINITE(1), FINITE(2)));
            for d in perm {
                once_insert_a_b(&mut betas, d.tp, d.lowest, d.highest, d.init);
            }
            println!("\n");
            assert_eq!(expected_state, betas.parked);
        }

    }

    #[test]
    fn property_1_insert_a_b() {
        let mut data = vec![
            Sat0::new((0, 0, 2, true)),
            Sat0::new((1, 0, 0, false)),
            Sat0::new((2, 2, 4, true)),
            Sat0::new((3, 0, 0, false)),
        ];

        let mut x = SatA::new((2, 0, 4, true));
        x.lowest_tp = 0;

        let expected_state = vec![x];
        let expected_parking = vec![SatA::new((1, 0, 0, false)), SatA::new((3, 0, 0, false))];
        let expected_output = vec![0usize,1usize,2usize,3usize,4usize];

        let mut c = 1;
        for perm in data.iter().permutations(data.len()) {
            let mut betas = init_overlap_free_past(TimeInterval::new(FINITE(1), FINITE(2)));
            let mut output = Vec::new();
            for d in perm {
                //println!("State before insert: {:?}", betas.satisfactions_sat_a);
                //println!("Attempted update:    {:?}", d);
                let res = once_insert_a_b(&mut betas, d.tp, d.lowest, d.highest, d.init);
                //println!("State after insert:  {:?}", betas.satisfactions_sat_a);
                //println!("   Result of update: {:?}\n", materialize_range(res.clone()));
                flatten(res, &mut output);
            }

            assert_eq!(process_res(&mut output), expected_output);
            //println!("Result state {:?}", betas.satisfactions_sat_a);
            assert_eq!(expected_state, betas.satisfactions_sat_a);
            assert_eq!(expected_parking, betas.parked);

            println!("---------------------------- iteration {c} \n\n");
            c+=1;
        }
    }

    #[test]
    fn property_2_insert_a_b() {
        let mut data = vec![
            Sat0::new((0, 1, 8, true)),
            Sat0::new((2, 4, 4, true)),
            Sat0::new((3, 5, 5, true)),
        ];

        let expected_state = vec![SatA::init((0, 3, 1, 8, true))];
        let expected_output = vec![1usize,2usize,3usize,4usize,5usize,6usize,7usize,8usize];

        let mut c = 1;
        for perm in data.iter().permutations(data.len()) {
            let mut betas = init_overlap_free_past(TimeInterval::new(FINITE(1), FINITE(2)));
            let mut output = Vec::new();
            for d in perm {
                println!("State before insert: {:?}", betas.satisfactions_sat_a);
                println!("Attempted update:    {:?}", d);
                let res = once_insert_a_b(&mut betas, d.tp, d.lowest, d.highest, d.init);
                println!("State after insert:  {:?}", betas.satisfactions_sat_a);
                println!("   Result of update: {:?}\n", materialize_range(res.clone()));
                flatten(res, &mut output);
            }

            assert_eq!(process_res(&mut output), expected_output);
            assert_eq!(expected_state, betas.satisfactions_sat_a);

            println!("---------------------------- iteration {c} \n\n");
            c+=1;
        }
    }

    #[test]
    fn property_3_insert_a_b() {
        let mut data = vec![
            Sat0::new((0, 0, 1, true)),
            Sat0::new((2, 2, 4, true)),
            Sat0::new((3, 3, 3, true)),

            Sat0::new((6, 6, 7, true)),
            Sat0::new((7, 7, 9, true))
        ];

        let mut x = SatA::new((3, 0, 4, true));
        x.lowest_tp = 0;

        let mut x1 = SatA::new((7, 6, 9, true));
        x1.lowest_tp = 6;

        let expected_state = vec![x, x1];
        let expected_output = vec![0usize,1usize,2usize,3usize,4usize,6usize,7usize,8usize,9usize];

        let mut c = 1;
        for perm in data.iter().permutations(data.len()) {
            let mut betas = init_overlap_free_past(TimeInterval::new(FINITE(1), FINITE(2)));
            let mut output = Vec::new();
            for d in perm {
                println!("State before insert: {:?}", betas.satisfactions_sat_a);
                println!("Attempted update:    {:?}", d);
                let res = once_insert_a_b(&mut betas, d.tp, d.lowest, d.highest, d.init);
                println!("State after insert:  {:?}", betas.satisfactions_sat_a);
                println!("   Result of update: {:?}\n", materialize_range(res.clone()));
                flatten(res, &mut output);
            }

            assert_eq!(process_res(&mut output), expected_output);
            assert_eq!(expected_state, betas.satisfactions_sat_a);

            println!("---------------------------- iteration {c} \n\n");
            c+=1;
        }
    }

    #[test]
    fn property_0_update_a_b() {
        let mut data = vec![
            Sat0::new((0, 0, 0, false)),
            Sat0::new((3, 0, 0, false)),
            Sat0::new((6, 0, 0, false)),
        ];

        let expected_state = vec![
            SatA::new((0, 1, 1, true)),
            SatA::new((3, 4, 4, true)),
            SatA::new((6, 7, 7, true)),
        ];
        let expected_output = vec![1usize,4usize,7usize];

        let mut time = Vec::new();
        for i in 0..8 {
            time.push((i,i));
        }

        let mut c = 1;
        for perm in time.iter().permutations(time.len()) {
            let interval = TimeInterval::new(FINITE(1), FINITE(1));
            let mut betas = init_overlap_free_past(interval);
            let mut obs_seq = ObservationSequence::init();
            for d in data.clone() {
                once_insert_a_b(&mut betas, d.tp, d.lowest, d.highest, d.init);
            }

            let mut output = Vec::new();
            for (tps, tss) in perm.into_iter() {
                let tp = tps.clone();
                let ts = tss.clone();
                obs_seq.insert(tp, ts);
                //println!("\n\nInsert {tp}, {ts}\nobs_seq {:?}", obs_seq.observations);

                let a = interval.get_raw_start();
                let lower = if a > ts { None } else { Some(ts - a) };
                let b = interval.get_raw_end();
                let upper = if b > ts { None } else { Some(ts - b) };
                //println!("lower {:?}   upper {:?}", lower, upper);

                let range = if lower.is_some() && upper.is_some() {
                    match obs_seq.associated_interval_ts_exact(upper.unwrap(), lower.unwrap()) {
                        Literal(a) => { a..a+1 }
                        InfinityIntervalsReturn::Interval(a, b) => {
                            a..b+1
                        }
                        _ => {tp..tp}
                    }
                } else if lower.is_some() {
                    match obs_seq.associated_upper_bound_ts(lower.unwrap()) {
                        Literal(a) => {
                            0..a+1
                        }
                        InfinityIntervalsReturn::Interval(a, b) => {
                            a..b+1
                        }
                        _ => {tp..tp}
                    }
                } else {
                    tp..tp
                };
                let res = betas.update(interval, &mut obs_seq, range);
                flatten(res, &mut output);
            }
            assert_eq!(process_res(&mut output), expected_output);
            assert_eq!(expected_state, betas.satisfactions_sat_a);

            //println!("---------------------------- iteration {c} \n");
            c+=1;
        }
    }

    #[test]
    fn property_1_update_a_b() {
        let mut data = vec![
            Sat0::new((0, 0, 0, false)),
            Sat0::new((2, 0, 0, false)),
            Sat0::new((4, 0, 0, false))
        ];

        let expected_state = vec![
            SatA::new((0, 1, 1, true)),
            SatA::new((2, 3, 3, true)),
            SatA::new((4, 5, 5, true))
        ];
        let expected_output = vec![1usize,3usize,5usize];

        let mut time = Vec::new();
        for i in 0..6 {
            time.push((i,i));
        }

        let mut c = 0;
        for perm in time.iter().permutations(time.len()) {
            let interval = TimeInterval::new(FINITE(1), FINITE(1));
            let mut betas = init_overlap_free_past(interval);
            let mut obs_seq = ObservationSequence::init();
            for d in data.clone() {
                once_insert_a_b(&mut betas, d.tp, d.lowest, d.highest, d.init);
            }

            let mut output = Vec::new();
            for (tps, tss) in perm.clone().into_iter() {
                //println!("tp : {tps}");
                let tp = tps.clone();
                let ts = tss.clone();
                obs_seq.insert(tp, ts);

                let a = interval.get_raw_start();
                let lower = if a > ts { None } else { Some(ts - a) };
                let b = interval.get_raw_end();
                let upper = if b > ts { None } else { Some(ts - b) };

                let range = if lower.is_some() && upper.is_some() {
                    match obs_seq.associated_interval_ts_exact(upper.unwrap(), lower.unwrap()) {
                        Literal(a) => { a..a+1 }
                        InfinityIntervalsReturn::Interval(a, b) => {
                            a..b+1
                        }
                        _ => { tp..tp}
                    }
                } else if lower.is_some() {
                    match obs_seq.associated_upper_bound_ts(lower.unwrap()) {
                        Literal(a) => {
                            0..a+1
                        }
                        InfinityIntervalsReturn::Interval(a, b) => {
                            a..b+1
                        }
                        _ => { tp..tp}
                    }
                } else {
                    tp..tp
                };

                //println!("Relevant time points {:?}", range);
                let res = betas.update(interval, &mut obs_seq, range);
                flatten(res, &mut output);
            }
            assert_eq!(expected_state, betas.satisfactions_sat_a);
            assert_eq!(process_res(&mut output), expected_output);
            println!("-----------------{c}");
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