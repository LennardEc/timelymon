#[cfg(test)]
mod test {
    use std::ops::Range;
    use crate::operators::data_structures::observation_sequence::InfinityIntervals::{Interval, Literal};
    use crate::operators::data_structures::observation_sequence::{ObservationSequence, TimeSeq};
    use crate::operators::data_structures::overlap_free_sequences::truncation_functions::{eventually_a_b, find_index_next_overlapping_once_a_b, once_a_b};
    use crate::operators::data_structures::overlap_free_sequences::truncation_functions::PreUnifier::{MultipleCase, SingleCase};
    use crate::timeunits::TimeInterval;
    use crate::TS;
    use crate::types::TransmissionRange;
    use crate::types::TransmissionRange::{Multiple, Single};

    #[test]
    fn test_once_a_b() {
        let t = vec![
            SingleCase(0, 0, 10),
            SingleCase(2, 2, 11),
            MultipleCase(4, 5, 4, 15, 5, 15),
            SingleCase(12, 12, 22),
        ];
        assert_eq!(
            Some(3usize),
            find_index_next_overlapping_once_a_b(&t, 0, 30, 0)
        );
        assert_eq!(
            Some(2usize),
            find_index_next_overlapping_once_a_b(&t, 0, 10, 0)
        );
        assert_eq!(
            Some(1usize),
            find_index_next_overlapping_once_a_b(&t, 2, 3, 0)
        );
        assert_eq!(None, find_index_next_overlapping_once_a_b(&t, 1, 1, 0));
        assert_eq!(None, find_index_next_overlapping_once_a_b(&t, 3, 10, 0));

        let t = vec![
            MultipleCase(0, 2, 0, 10, 3, 13),
            SingleCase(3, 3, 13),
            MultipleCase(4, 6, 3, 13, 12, 22),
            SingleCase(12, 12, 22),
        ];
        assert_eq!(
            Some(1usize),
            find_index_next_overlapping_once_a_b(&t, 3, 10, 0)
        );

        let mut obs_seq = ObservationSequence::init();
        obs_seq = ObservationSequence::from_flat(vec![Literal(0, 0), Interval(2, 4, 0, 1), Literal(6, 1)]);
        let x = once_a_b(
            vec![Single(0), Multiple(2, 4), Single(6)],
            TimeInterval::new(2, TS::FINITE(6)),
            &mut obs_seq,
        );
        println!("{:?}", flatten_range(x));

        relevance(&vec![Single(0), Multiple(2, 40), Single(60)]);
        relevance(&vec![Single(0), Multiple(2, 400), Single(600)]);
        relevance(&vec![Single(0), Multiple(2, 4), Single(6)]);
    }

    fn flatten_range(v: Vec<Range<usize>>) -> Vec<usize> {
        v.into_iter()
            .flat_map(|r| (r.start..r.end).collect::<Vec<usize>>())
            .collect()
    }

    fn relevance(v: &Vec<TransmissionRange>) {
        let len = v.len();
        let c: usize = v
            .into_iter()
            .map(|x| match x {
                Single(_) => 1usize,
                Multiple(s, e) => *e - *s,
            })
            .collect::<Vec<usize>>()
            .iter()
            .sum();

        println!("{:?}", c / len)
    }

    #[test]
    fn test_eventually_a_b() {
        let mut obs_seq = ObservationSequence::init();
        obs_seq = ObservationSequence::from_flat(vec![Literal(0, 3), Interval(2, 4, 3, 6), Literal(6, 6)]);
        let x = eventually_a_b(
            vec![Single(0), Multiple(2, 4), Single(6)],
            TimeInterval::new(0, TS::FINITE(5)),
            &mut obs_seq,
        );
        println!("{:?}", flatten_range(x));

        let mut obs_seq = ObservationSequence::init();
        obs_seq = ObservationSequence::from_flat(vec![Literal(0, 0), Interval(2, 4, 3, 6), Literal(6, 6)]);
        let x = eventually_a_b(
            vec![Single(0), Multiple(2, 4), Single(6)],
            TimeInterval::new(0, TS::FINITE(5)),
            &mut obs_seq,
        );
        println!("{:?}", flatten_range(x));
    }
}
