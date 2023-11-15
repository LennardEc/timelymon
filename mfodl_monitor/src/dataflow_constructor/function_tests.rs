#![allow(dead_code)]
#[cfg(test)]
mod test {
    use rand::{Rng, StdRng};
    use std::cmp::max;
    use std::collections::HashMap;
    use std::vec;
    use {std, TS};

    use dataflow_constructor::operators::*;

    use dataflow_constructor::partial_sequence::Intervals;
    use dataflow_constructor::partial_sequence::Intervals::{Interval, Literal};
    use parser::formula_syntax_tree::{Arg, Constant};
    use timely;
    use timely::dataflow::operators::capture::extract::Extract;
    use timely::dataflow::operators::{UnorderedInput, Probe, Capture, Input, Broadcast};
    use dataflow_constructor::observation_sequence::{ObservationSequence, TimeSeq};
    use parser::formula_syntax_tree::Constant::{Int, Str};
    use timeunits::TimeInterval;
    use dataflow_constructor::types::{Record as Record};

    #[test]
    fn test_process_unary_finite() {
        let tuple = vec![Int(1)];
        let interval = TimeInterval::new(TS::new(0), TS::new(10));
        let mut betas: HashMap<Vec<Constant>, Vec<(usize, usize, usize, bool)>> = HashMap::new();
        let mut obs_seq = ObservationSequence::init();

        // best case, all gaps are filled
        let mut res = Vec::new();
        for i in 0..10 {
            obs_seq.insert(i, i);
            let x = process_unary_finite(tuple.clone(), i, interval, &mut betas, &mut obs_seq);
            if !x.is_empty() {
                res.push(x);
            }
        }
        assert_eq!(res, vec![vec![0], vec![1], vec![2], vec![3], vec![4], vec![5], vec![6], vec![7], vec![8], vec![9]]);
        if let Some(v) = betas.get(&tuple) {
            assert_eq!(v.clone(), vec![(0, 0, 0, true), (1, 1, 1, true), (2, 2, 2, true), (3, 3, 3, true), (4, 4, 4, true), (5, 5, 5, true), (6, 6, 6, true), (7, 7, 7, true), (8, 8, 8, true), (9, 9, 9, true)]);
        } else {
            assert!(false);
        }

        // no data available stash all values
        let interval = TimeInterval::new(TS::new(0), TS::new(10));
        let mut betas: HashMap<Vec<Constant>, Vec<(usize, usize, usize, bool)>> = HashMap::new();
        let mut obs_seq = ObservationSequence::init();
        let mut res = Vec::new();
        for i in 0..10 {
            let x = process_unary_finite(tuple.clone(), i, interval, &mut betas, &mut obs_seq);
            if !x.is_empty() {
                res.push(x);
            }
        }
        let exp: Vec<Vec<usize>> = vec![];
        assert_eq!(res, exp);
        if let Some(v) = betas.get(&tuple) {
            //Consider (usize, Option<(usize, usize)>)
            assert_eq!(v.clone(), vec![(0, 0, 0, false), (1, 0, 0, false), (2, 0, 0, false), (3, 0, 0, false), (4, 0, 0, false), (5, 0, 0, false), (6, 0, 0, false), (7, 0, 0, false), (8, 0, 0, false), (9, 0, 0, false)]);
        } else {
            assert!(false);
        }
    }

    #[test]
    fn test_process_unary_finite1() {
        let tuple = vec![Int(1)];
        let interval = TimeInterval::new(TS::new(0), TS::new(10));
        let mut betas: HashMap<Vec<Constant>, Vec<(usize, usize, usize, bool)>> = HashMap::new();
        let mut obs_seq = ObservationSequence::init();

        obs_seq.insert(0, 0);
        obs_seq.insert(1, 1);
        obs_seq.insert(2, 2);
        obs_seq.insert(3, 3);
        obs_seq.insert(4, 4);

        // best case, all gaps are filled
        let mut res = Vec::new();
        for i in 0..10 {
            let x = process_unary_finite(tuple.clone(), i, interval, &mut betas, &mut obs_seq);
            if !x.is_empty() {
                res.push(x);
            }
        }

        println!("OBS seq: {:?}", obs_seq.observations);

        assert_eq!(res, vec![vec![0, 1, 2, 3, 4], vec![1, 2, 3, 4], vec![2, 3, 4], vec![3, 4], vec![4]]);
        if let Some(v) = betas.get(&tuple) {
            assert_eq!(v.clone(), vec![(0, 0, 4, true), (1, 1, 4, true), (2, 2, 4, true), (3, 3, 4, true), (4, 4, 4, true), (5, 0, 0, false), (6, 0, 0, false), (7, 0, 0, false), (8, 0, 0, false), (9, 0, 0, false)]);
        } else {
            assert!(false);
        }


        let interval = TimeInterval::new(TS::new(0), TS::new(10));
        let mut betas: HashMap<Vec<Constant>, Vec<(usize, usize, usize, bool)>> = HashMap::new();
        let mut obs_seq = ObservationSequence::init();
        obs_seq.insert(0, 0);
        obs_seq.insert(3, 3);
        obs_seq.insert(4, 4);
        obs_seq.insert(5, 5);
        obs_seq.insert(8, 8);
        obs_seq.insert(9, 9);

        println!("OBS seq: {:?}", obs_seq.observations);

        let mut res = Vec::new();
        for i in 0..10 {
            let x = process_unary_finite(tuple.clone(), i, interval, &mut betas, &mut obs_seq);
            if !x.is_empty() {
                res.push(x);
            }
        }

        assert_eq!(res, vec![vec![0, 1, 2, 3, 4, 5, 6, 7, 8, 9],
                             vec![1, 2, 3, 4, 5, 6, 7, 8, 9],
                             vec![2, 3, 4, 5, 6, 7, 8, 9],
                             vec![3, 4, 5, 6, 7, 8, 9],
                             vec![4, 5, 6, 7, 8, 9],
                             vec![5, 6, 7, 8, 9],
                             vec![6, 7, 8, 9],
                             vec![7, 8, 9],
                             vec![8, 9],
                             vec![9]]);
        if let Some(v) = betas.get(&tuple) {
            assert_eq!(v.clone(), vec![(0, 0, 9, true), (1, 1, 9, true), (2, 2, 9, true), (3, 3, 9, true), (4, 4, 9, true), (5, 5, 9, true), (6, 6, 9, true), (7, 7, 9, true), (8, 8, 9, true), (9, 9, 9, true)]);
        } else {
            assert!(false);
        }
    }

    #[test]
    fn test_process_finte2() {
        let tuple = vec![Int(1)];
        let interval = TimeInterval::new(TS::new(1), TS::new(10));
        let mut betas: HashMap<Vec<Constant>, Vec<(usize, usize, usize, bool)>> = HashMap::new();
        let mut obs_seq = ObservationSequence::init();
        obs_seq.insert(0, 0);
        obs_seq.insert(3, 3);
        obs_seq.insert(4, 4);
        obs_seq.insert(5, 5);
        obs_seq.insert(8, 8);
        obs_seq.insert(9, 9);

        println!("OBS seq: {:?}", obs_seq.observations);

        let mut res = Vec::new();
        for i in 0..10 {
            let x = process_unary_finite(tuple.clone(), i, interval, &mut betas, &mut obs_seq);
            if !x.is_empty() {
                res.push(x);
            }
        }

        assert_eq!(res, vec![vec![3, 4, 5, 6, 7, 8, 9], //0
                             vec![4, 5, 6, 7, 8, 9],   //1
                             vec![4, 5, 6, 7, 8, 9],   //2
                             vec![4, 5, 6, 7, 8, 9],   //3
                             vec![5, 6, 7, 8, 9],     //4
                             vec![8, 9],           //5
                             vec![9],             //6
                             vec![9],             //7
                             vec![9],             //8
        ]);
        if let Some(v) = betas.get(&tuple) {
            assert_eq!(v.clone(), vec![(0, 3, 9, true), (1, 4, 9, true), (2, 4, 9, true), (3, 4, 9, true), (4, 5, 9, true), (5, 8, 9, true), (6, 9, 9, true), (7, 9, 9, true), (8, 9, 9, true), (9, 0, 0, false)]);
        } else {
            assert!(false);
        }
    }

    #[test]
    fn test_process_unary_infinite() {
        let tuple = vec![Int(1)];
        let interval = TimeInterval::new(TS::new(0), TS::INFINITY);
        let mut betas: HashMap<Vec<Constant>, Vec<(usize, usize, usize, bool)>> = HashMap::new();
        let mut obs_seq = ObservationSequence::init();

        // best case, all gaps are filled
        let mut res = Vec::new();
        for i in 0..10 {
            obs_seq.insert(i, i);
            let x = process_unary_infinite(tuple.clone(), i, 9, interval, &mut betas, &mut obs_seq);
            if !x.is_empty() {
                res.push(x);
            }
        }
        assert_eq!(res, vec![vec![0,1,2,3,4,5,6,7,8,9],
                             vec![1,2,3,4,5,6,7,8,9],
                             vec![2,3,4,5,6,7,8,9],
                             vec![3,4,5,6,7,8,9],
                             vec![4,5,6,7,8,9],
                             vec![5,6,7,8,9],
                             vec![6,7,8,9],
                             vec![7,8,9],
                             vec![8,9],
                             vec![9]]);
        if let Some(v) = betas.get(&tuple) {
            assert_eq!(v.clone(), vec![(0, 0, 9, true), (1, 1, 9, true), (2, 2, 9, true), (3, 3, 9, true), (4, 4, 9, true), (5, 5, 9, true), (6, 6, 9, true), (7, 7, 9, true), (8, 8, 9, true), (9, 9, 9, true)]);
        } else {
            assert!(false);
        }
    }

    #[test]
    fn test_process_infinte2() {
        let tuple = vec![Int(1)];
        let interval = TimeInterval::new(TS::new(1), TS::INFINITY);
        let mut betas: HashMap<Vec<Constant>, Vec<(usize, usize, usize, bool)>> = HashMap::new();
        let mut obs_seq = ObservationSequence::init();
        obs_seq.insert(0, 0);
        obs_seq.insert(3, 3);
        obs_seq.insert(4, 4);
        obs_seq.insert(5, 5);
        obs_seq.insert(8, 8);
        obs_seq.insert(9, 9);

        println!("OBS seq: {:?}", obs_seq.observations);

        let mut res = Vec::new();
        for i in 0..10 {
            let x = process_unary_infinite(tuple.clone(), i, 9,interval, &mut betas, &mut obs_seq);
            if !x.is_empty() {
                res.push(x);
            }
        }

        assert_eq!(res, vec![vec![3, 4, 5, 6, 7, 8, 9], //0
                             vec![4, 5, 6, 7, 8, 9],   //1
                             vec![4, 5, 6, 7, 8, 9],   //2
                             vec![4, 5, 6, 7, 8, 9],   //3
                             vec![5, 6, 7, 8, 9],     //4
                             vec![8, 9],           //5
                             vec![9],             //6
                             vec![9],             //7
                             vec![9],             //8
        ]);
        if let Some(v) = betas.get(&tuple) {
            assert_eq!(v.clone(), vec![(0, 3, 9, true), (1, 4, 9, true), (2, 4, 9, true), (3, 4, 9, true), (4, 5, 9, true), (5, 8, 9, true), (6, 9, 9, true), (7, 9, 9, true), (8, 9, 9, true), (9, 0, 0, false)]);
        } else {
            assert!(false);
        }
    }
}