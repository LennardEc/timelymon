#[cfg(test)]
mod test {
    use std::collections::HashMap;
    use operators::future_temporal::future_operators::mem_until;
    use timeunits::TimeInterval;
    use TS;

    #[test]
    fn mem_until_inf_interval() {
        let _tp_to_ts: HashMap<usize, usize> = HashMap::from([(0, 0), (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)]);
        assert!(mem_until(0, 0, TimeInterval::new(TS::FINITE(0), TS::INFINITY)));
        assert!(mem_until(1, 0, TimeInterval::new(TS::FINITE(0), TS::INFINITY)));
        assert!(mem_until(1, 1, TimeInterval::new(TS::FINITE(0), TS::INFINITY)));
        assert!(mem_until(3, 2, TimeInterval::new(TS::FINITE(0), TS::INFINITY)));
        assert!(mem_until(5, 4, TimeInterval::new(TS::FINITE(0), TS::INFINITY)));
        assert!(mem_until(5, 5, TimeInterval::new(TS::FINITE(0), TS::INFINITY)));


        assert!(!mem_until(1, 2, TimeInterval::new(TS::FINITE(1), TS::INFINITY)));
        assert!(!mem_until(2, 2, TimeInterval::new(TS::FINITE(1), TS::INFINITY)));
        assert!(mem_until(3, 1, TimeInterval::new(TS::FINITE(1), TS::INFINITY)));
        assert!(mem_until(6, 5, TimeInterval::new(TS::FINITE(1), TS::INFINITY)));
        assert!(!mem_until(6, 6, TimeInterval::new(TS::FINITE(1), TS::INFINITY)));
    }

    #[test]
    fn mem_until_0_diff_interval() {
        assert!(mem_until(10, 10, TimeInterval::new(TS::FINITE(0), TS::FINITE(0))));
        assert!(!mem_until(10, 9, TimeInterval::new(TS::FINITE(0), TS::FINITE(0))));
        assert!(mem_until(9, 9, TimeInterval::new(TS::FINITE(0), TS::FINITE(0))));
        assert!(!mem_until(9, 8, TimeInterval::new(TS::FINITE(0), TS::FINITE(0))));
        assert!(mem_until(5, 5, TimeInterval::new(TS::FINITE(0), TS::FINITE(0))));
        assert!(!mem_until(5, 4, TimeInterval::new(TS::FINITE(0), TS::FINITE(0))));

        assert!(!mem_until(10, 10, TimeInterval::new(TS::FINITE(1), TS::FINITE(1))));
        assert!(mem_until(10, 9, TimeInterval::new(TS::FINITE(1), TS::FINITE(1))));
        assert!(!mem_until(9, 9, TimeInterval::new(TS::FINITE(1), TS::FINITE(1))));
        assert!(mem_until(9, 8, TimeInterval::new(TS::FINITE(1), TS::FINITE(1))));
        assert!(!mem_until(4, 4, TimeInterval::new(TS::FINITE(1), TS::FINITE(1))));
        assert!(mem_until(4, 3, TimeInterval::new(TS::FINITE(1), TS::FINITE(1))));
    }

    #[test]
    fn mem_until_t() {
        // tp == ts
        let _tp_to_ts: HashMap<usize, usize> =
            HashMap::from([(0, 0), (1, 1), (2, 2), (3, 3), (4, 4), (5, 5)]);
        assert!(mem_until(
            4,
            3,
            TimeInterval::new(TS::FINITE(0), TS::FINITE(1))
        ));
        assert!(mem_until(
            4,
            4,
            TimeInterval::new(TS::FINITE(0), TS::FINITE(1))
        ));

        assert!(!mem_until(
            4,
            4,
            TimeInterval::new(TS::FINITE(1), TS::FINITE(2))
        ));
        assert!(mem_until(
            4,
            3,
            TimeInterval::new(TS::FINITE(1), TS::FINITE(2))
        ));
        assert!(mem_until(
            4,
            2,
            TimeInterval::new(TS::FINITE(1), TS::FINITE(2))
        ));
        assert!(!mem_until(
            4,
            1,
            TimeInterval::new(TS::FINITE(1), TS::FINITE(2))
        ));

        assert!(mem_until(
            4,
            4,
            TimeInterval::new(TS::FINITE(0), TS::FINITE(3))
        ));
        assert!(mem_until(
            4,
            3,
            TimeInterval::new(TS::FINITE(0), TS::FINITE(3))
        ));
        assert!(mem_until(
            4,
            2,
            TimeInterval::new(TS::FINITE(0), TS::FINITE(3))
        ));
        assert!(mem_until(
            4,
            1,
            TimeInterval::new(TS::FINITE(0), TS::FINITE(3))
        ));
        assert!(!mem_until(
            4,
            0,
            TimeInterval::new(TS::FINITE(0), TS::FINITE(3))
        ));
    }

    #[test]
    fn mem_until_test_inf_at_x() {
        let _tp_to_ts: HashMap<usize, usize> = HashMap::from([(0, 2), (1, 4), (2, 6), (3, 8), (4, 10), (5, 12)]);
        assert!(mem_until(4, 2, TimeInterval::new(TS::FINITE(0), TS::INFINITY)));
        assert!(mem_until(4, 4, TimeInterval::new(TS::FINITE(0), TS::INFINITY)));
        assert!(!mem_until(4, 6, TimeInterval::new(TS::FINITE(0), TS::INFINITY)));


        assert!(mem_until(4, 2, TimeInterval::new(TS::FINITE(1), TS::INFINITY)));
        assert!(!mem_until(4, 4, TimeInterval::new(TS::FINITE(1), TS::INFINITY)));
        assert!(mem_until(4, 3, TimeInterval::new(TS::FINITE(1), TS::INFINITY)));
        assert!(mem_until(8, 4, TimeInterval::new(TS::FINITE(1), TS::INFINITY)));


        assert!(mem_until(6, 2, TimeInterval::new(TS::FINITE(2), TS::INFINITY)));
        assert!(mem_until(6, 4, TimeInterval::new(TS::FINITE(2), TS::INFINITY)));
        assert!(!mem_until(6, 6, TimeInterval::new(TS::FINITE(2), TS::INFINITY)));
        assert!(!mem_until(6, 8, TimeInterval::new(TS::FINITE(2), TS::INFINITY)));


        assert!(mem_until(6, 3, TimeInterval::new(TS::FINITE(3), TS::INFINITY)));
        assert!(mem_until(8, 5, TimeInterval::new(TS::FINITE(3), TS::INFINITY)));
        assert!(mem_until(10, 6, TimeInterval::new(TS::FINITE(3), TS::INFINITY)));
        assert!(mem_until(12, 8, TimeInterval::new(TS::FINITE(3), TS::INFINITY)));


        assert!(!mem_until(8, 8, TimeInterval::new(TS::FINITE(4), TS::INFINITY)));
        assert!(!mem_until(8, 10, TimeInterval::new(TS::FINITE(4), TS::INFINITY)));
        assert!(mem_until(12, 8, TimeInterval::new(TS::FINITE(4), TS::INFINITY)));
    }

    #[test]
    fn mem_until_test_eq_ts() {
        let _tp_to_ts: HashMap<usize, usize> = HashMap::from([(0, 2), (1, 4), (2, 4), (3, 8), (4, 10), (5, 10)]);
        assert!(mem_until(4, 4, TimeInterval::new(TS::FINITE(0), TS::INFINITY)));
        assert!(mem_until(4, 3, TimeInterval::new(TS::FINITE(1), TS::INFINITY)));
        assert!(mem_until(4, 4, TimeInterval::new(TS::FINITE(0), TS::INFINITY)));
        assert!(mem_until(4, 3, TimeInterval::new(TS::FINITE(1), TS::INFINITY)));


        assert!(mem_until(5, 4, TimeInterval::new(TS::FINITE(1), TS::INFINITY)));
        assert!(!mem_until(11, 10, TimeInterval::new(TS::FINITE(2), TS::INFINITY)));
        assert!(mem_until(12, 10, TimeInterval::new(TS::FINITE(2), TS::INFINITY)));
        assert!(mem_until(13, 10, TimeInterval::new(TS::FINITE(3), TS::INFINITY)));


        assert!(mem_until(12, 10, TimeInterval::new(TS::FINITE(2), TS::INFINITY)));
        assert!(mem_until(4, 1, TimeInterval::new(TS::FINITE(3), TS::INFINITY)));
        assert!(!mem_until(4, 2, TimeInterval::new(TS::FINITE(3), TS::INFINITY)));

        assert!(mem_until(4, 2, TimeInterval::new(TS::FINITE(2), TS::INFINITY)));
        assert!(mem_until(4, 2, TimeInterval::new(TS::FINITE(2), TS::INFINITY)));
        assert!(!mem_until(9, 8, TimeInterval::new(TS::FINITE(2), TS::INFINITY)));

        assert!(mem_until(11, 8, TimeInterval::new(TS::FINITE(3), TS::INFINITY)));
        assert!(!mem_until(10, 10, TimeInterval::new(TS::FINITE(3), TS::INFINITY)));
    }

    #[test]
    fn mem_until_inf_test() {
        let _tp_to_ts: HashMap<usize, usize> = HashMap::from([(0, 2), (1, 4), (2, 4), (3, 8), (4, 10), (5, 10)]);
        assert!(mem_until(10, 10, TimeInterval::new(TS::FINITE(0), TS::FINITE(8))));
        assert!(mem_until(10, 10, TimeInterval::new(TS::FINITE(0), TS::FINITE(8))));
        assert!(mem_until(10, 8, TimeInterval::new(TS::FINITE(0), TS::FINITE(8))));
        assert!(mem_until(10, 4, TimeInterval::new(TS::FINITE(0), TS::FINITE(8))));
        assert!(mem_until(10, 4, TimeInterval::new(TS::FINITE(0), TS::FINITE(8))));
        assert!(mem_until(10, 2, TimeInterval::new(TS::FINITE(0), TS::FINITE(8))));

        assert!(!mem_until(10, 10, TimeInterval::new(TS::FINITE(1), TS::FINITE(8))));
        assert!(!mem_until(10, 10, TimeInterval::new(TS::FINITE(1), TS::FINITE(8))));
        assert!(mem_until(10, 8, TimeInterval::new(TS::FINITE(1), TS::FINITE(8))));
        assert!(mem_until(10, 4, TimeInterval::new(TS::FINITE(1), TS::FINITE(8))));
        assert!(mem_until(10, 4, TimeInterval::new(TS::FINITE(1), TS::FINITE(8))));
        assert!(mem_until(10, 2, TimeInterval::new(TS::FINITE(1), TS::FINITE(8))));

        assert!(!mem_until(10, 10, TimeInterval::new(TS::FINITE(2), TS::FINITE(8))));
        assert!(!mem_until(10, 10, TimeInterval::new(TS::FINITE(2), TS::FINITE(8))));
        assert!(mem_until(10, 8, TimeInterval::new(TS::FINITE(2), TS::FINITE(8))));
        assert!(mem_until(10, 4, TimeInterval::new(TS::FINITE(2), TS::FINITE(8))));
        assert!(mem_until(10, 4, TimeInterval::new(TS::FINITE(2), TS::FINITE(8))));
        assert!(mem_until(10, 2, TimeInterval::new(TS::FINITE(2), TS::FINITE(8))));

        assert!(!mem_until(10, 10, TimeInterval::new(TS::FINITE(3), TS::FINITE(8))));
        assert!(!mem_until(10, 10, TimeInterval::new(TS::FINITE(3), TS::FINITE(8))));
        assert!(!mem_until(10, 8, TimeInterval::new(TS::FINITE(3), TS::FINITE(8))));
        assert!(mem_until(10, 4, TimeInterval::new(TS::FINITE(3), TS::FINITE(8))));
        assert!(mem_until(10, 4, TimeInterval::new(TS::FINITE(3), TS::FINITE(8))));
        assert!(mem_until(10, 2, TimeInterval::new(TS::FINITE(3), TS::FINITE(8))));
    }

    #[test]
    fn mem_until_test_eq_ts_2() {
        let _tp_to_ts: HashMap<usize, usize> = HashMap::from([(0, 2), (1, 4), (2, 4), (3, 8), (4, 10), (5, 10)]);
        assert!(!mem_until(10, 10, TimeInterval::new(TS::FINITE(4), TS::FINITE(6))));
        assert!(!mem_until(10, 10, TimeInterval::new(TS::FINITE(4), TS::FINITE(6))));
        assert!(!mem_until(10, 8, TimeInterval::new(TS::FINITE(4), TS::FINITE(6))));
        assert!(mem_until(10, 4, TimeInterval::new(TS::FINITE(4), TS::FINITE(6))));
        assert!(mem_until(10, 4, TimeInterval::new(TS::FINITE(4), TS::FINITE(6))));
        assert!(!mem_until(10, 2, TimeInterval::new(TS::FINITE(4), TS::FINITE(6))));

        assert!(!mem_until(10, 10, TimeInterval::new(TS::FINITE(8), TS::FINITE(8))));
        assert!(!mem_until(10, 10, TimeInterval::new(TS::FINITE(8), TS::FINITE(8))));
        assert!(!mem_until(10, 8, TimeInterval::new(TS::FINITE(8), TS::FINITE(8))));
        assert!(!mem_until(10, 4, TimeInterval::new(TS::FINITE(8), TS::FINITE(8))));
        assert!(!mem_until(10, 4, TimeInterval::new(TS::FINITE(8), TS::FINITE(8))));
        assert!(mem_until(10, 2, TimeInterval::new(TS::FINITE(8), TS::FINITE(8))));

        assert!(mem_until(10, 10, TimeInterval::new(TS::FINITE(0), TS::FINITE(3))));
        assert!(mem_until(10, 10, TimeInterval::new(TS::FINITE(0), TS::FINITE(3))));
        assert!(mem_until(10, 8, TimeInterval::new(TS::FINITE(0), TS::FINITE(3))));
        assert!(!mem_until(10, 4, TimeInterval::new(TS::FINITE(0), TS::FINITE(3))));
        assert!(!mem_until(10, 4, TimeInterval::new(TS::FINITE(0), TS::FINITE(3))));
        assert!(!mem_until(10, 2, TimeInterval::new(TS::FINITE(0), TS::FINITE(3))));

        assert!(mem_until(10, 10, TimeInterval::new(TS::FINITE(0), TS::FINITE(7))));
        assert!(mem_until(10, 10, TimeInterval::new(TS::FINITE(0), TS::FINITE(7))));
        assert!(mem_until(10, 8, TimeInterval::new(TS::FINITE(0), TS::FINITE(7))));
        assert!(mem_until(10, 4, TimeInterval::new(TS::FINITE(0), TS::FINITE(7))));
        assert!(mem_until(10, 4, TimeInterval::new(TS::FINITE(0), TS::FINITE(7))));
        assert!(!mem_until(10, 2, TimeInterval::new(TS::FINITE(0), TS::FINITE(7))));
    }
}

