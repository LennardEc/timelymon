use crate::operators::data_structures::satisfaction_sequence::shared_functions::{
    find_insert_index, range_to_transmission_range,
};
use crate::operators::data_structures::satisfaction_sequence::types::InsertPlacing;
use crate::operators::data_structures::types::CleanUp;
use crate::types::Intervals::Interval;
use crate::types::{transmission_range_to_interval, Intervals, TransmissionRange};

pub struct DedupSequence {
    sats: Vec<Intervals>,
}

impl DedupSequence {
    pub(crate) fn new() -> DedupSequence {
        DedupSequence { sats: vec![] }
    }

    /// Number of recorded intervals.
    pub(crate) fn len(&self) -> usize {
        self.sats.len()
    }

    /// First and last time point of the earliest recorded interval: once
    /// every time point in it is settled, no later input can overlap it.
    pub(crate) fn first_range(&self) -> Option<(usize, usize)> {
        self.sats.first().map(|x| (x.minimum_of(), x.maximum_of()))
    }

    /// Keep the recorded intervals `keep(first, last)` holds for, releasing
    /// the space of a record that shrank to a quarter; whether any is left.
    pub(crate) fn retain_ranges(&mut self, mut keep: impl FnMut(usize, usize) -> bool) -> bool {
        self.sats.retain(|x| keep(x.minimum_of(), x.maximum_of()));
        if self.sats.capacity() > 4 * self.sats.len() + 8 {
            self.sats.shrink_to(2 * self.sats.len() + 4);
        }
        !self.sats.is_empty()
    }

    pub(crate) fn dedup(self: &mut Self, ranges: Vec<TransmissionRange>) -> Vec<TransmissionRange> {
        if ranges.is_empty() {
            return vec![];
        }
        let mut new_elems = vec![];

        for range in ranges {
            let interval = transmission_range_to_interval(&range);
            let mut overlapping_indices = Vec::new();
            let int_min = interval.minimum_of();
            let int_max = interval.maximum_of();

            // sats is sorted and overlap-free, so the overlapping-or-adjacent block
            // is a contiguous run: binary-search its start, walk to its end.
            let first_overlap = self
                .sats
                .partition_point(|existing| existing.maximum_of() + 1 < int_min);
            for (i, existing) in self.sats.iter().enumerate().skip(first_overlap) {
                if int_max + 1 >= existing.minimum_of() {
                    overlapping_indices.push(i);
                } else {
                    break;
                }
            }

            if overlapping_indices.is_empty() {
                // No overlaps - insert as new interval
                let new_val = if range.start() == range.end() {
                    TransmissionRange::Single(range.start())
                } else {
                    TransmissionRange::Multiple(range.start(), range.end())
                };
                match find_insert_index(&self.sats, interval) {
                    InsertPlacing::LowerBorder => {
                        self.sats.insert(0, interval);
                        new_elems.push(new_val);
                    }
                    InsertPlacing::UpperBorder => {
                        self.sats.push(interval);
                        new_elems.push(new_val);
                    }
                    InsertPlacing::Inside(idx) => {
                        self.sats.insert(idx, interval);
                        new_elems.push(new_val);
                    }
                    InsertPlacing::Ignore => {}
                }
            } else {
                let first_idx = overlapping_indices[0];
                let last_idx = overlapping_indices[overlapping_indices.len() - 1];

                let merged_min = interval.minimum_of().min(self.sats[first_idx].minimum_of());
                let merged_max = interval.maximum_of().max(self.sats[last_idx].maximum_of());

                let mut novel_parts = Vec::new();
                let mut covered_up_to = interval.minimum_of();

                for idx in &overlapping_indices {
                    let existing = self.sats[*idx];
                    let gap_start = covered_up_to;
                    let gap_end = existing.minimum_of();

                    if gap_start < gap_end {
                        novel_parts.push(gap_start..gap_end);
                    }
                    covered_up_to = existing.maximum_of() + 1;
                }

                let last_max = self.sats[last_idx].maximum_of();
                if last_max < interval.maximum_of() {
                    novel_parts.push(last_max + 1..interval.maximum_of() + 1);
                }

                self.sats.drain(first_idx..=last_idx);
                self.sats
                    .insert(first_idx, Interval(merged_min, merged_max));

                let mut res: Vec<TransmissionRange> = novel_parts
                    .iter()
                    .flat_map(|r| range_to_transmission_range(r))
                    .collect();
                new_elems.append(&mut res);
            }
        }

        new_elems
    }

    pub(crate) fn clean_up(&mut self, frontier_tp: usize) -> CleanUp {
        let up = self.sats.partition_point(|x| x.maximum_of() < frontier_tp);

        if up == self.sats.len() && up > 0 {
            self.sats.clear();
            return CleanUp::CleanUp;
        } else if up >= self.sats.len() / 2 && up > 0 {
            self.sats.drain(..up);
        }
        CleanUp::Keep
    }
}

#[cfg(test)]
mod tests {
    use crate::operators::quantifiers::dedup_sequence::DedupSequence;
    use crate::types::Intervals::{Interval, Literal};
    use crate::types::TransmissionRange;
    use crate::operators::data_structures::types::CleanUp;

    #[test]
    fn test_case_1_simple_non_overlapping() {
        // Test Case 1: Non-overlapping intervals
        // Initial state: [(1,2), (6,6), (100,100)]
        // Insert three novel non-overlapping ranges in all permutations
        // Expected: All three should be returned as novel, state should contain all 6 intervals

        let inputs = vec![
            vec![
                TransmissionRange::Single(50),
                TransmissionRange::Multiple(80, 90),
                TransmissionRange::Single(200),
            ],
            vec![
                TransmissionRange::Single(200),
                TransmissionRange::Single(50),
                TransmissionRange::Multiple(80, 90),
            ],
            vec![
                TransmissionRange::Multiple(80, 90),
                TransmissionRange::Single(200),
                TransmissionRange::Single(50),
            ],
        ];

        for (perm_idx, input_perm) in inputs.iter().enumerate() {
            let mut seq = DedupSequence {
                sats: vec![Interval(1, 2), Literal(6), Literal(100)],
            };
            let output = seq.dedup(input_perm.clone());

            // All three inputs should be novel
            assert_eq!(
                output.len(),
                3,
                "Permutation {}: Expected 3 novel ranges, got {}",
                perm_idx,
                output.len()
            );

            // Final state should contain all 6 intervals, sorted
            assert_eq!(
                seq.sats.len(),
                6,
                "Permutation {}: Expected 6 intervals in final state, got {}",
                perm_idx,
                seq.sats.len()
            );
            assert_eq!(
                seq.sats[0],
                Interval(1, 2),
                "Permutation {}: sats[0] mismatch",
                perm_idx
            );
            assert_eq!(
                seq.sats[1],
                Literal(6),
                "Permutation {}: sats[1] mismatch",
                perm_idx
            );
            assert_eq!(
                seq.sats[2],
                Literal(50),
                "Permutation {}: sats[2] mismatch",
                perm_idx
            );
            assert_eq!(
                seq.sats[3],
                Interval(80, 90),
                "Permutation {}: sats[3] mismatch",
                perm_idx
            );
            assert_eq!(
                seq.sats[4],
                Literal(100),
                "Permutation {}: sats[4] mismatch",
                perm_idx
            );
            assert_eq!(
                seq.sats[5],
                Literal(200),
                "Permutation {}: sats[5] mismatch",
                perm_idx
            );
        }
    }

    #[test]
    fn test_case_2_overlapping_with_merging() {
        // Test Case 2: Overlapping intervals that trigger merging
        // Initial state: [(5,10), (20,30), (40,50)]
        // Insert ranges that extend and merge existing intervals
        // Insert (8,15) - extends (5,10) to (5,15)
        // Insert (14,45) - extends (5,15) to (5,15), then merges through (20,30), (40,50) to (5,50)

        let inputs = vec![
            // Permutation 1: Insert (8,15), then (14,45)
            vec![
                TransmissionRange::Multiple(8, 15),
                TransmissionRange::Multiple(14, 45),
            ],
            // Permutation 2: Insert (14,45) first, then (8,15)
            vec![
                TransmissionRange::Multiple(14, 45),
                TransmissionRange::Multiple(8, 15),
            ],
        ];

        for (perm_idx, input_perm) in inputs.iter().enumerate() {
            let mut seq = DedupSequence {
                sats: vec![Interval(5, 10), Interval(20, 30), Interval(40, 50)],
            };
            let output = seq.dedup(input_perm.clone());

            // After merging all adjacent intervals, state should have 1 interval: (5,50)
            assert_eq!(
                seq.sats.len(),
                1,
                "Permutation {}: Expected 1 interval after full merging, got {}",
                perm_idx,
                seq.sats.len()
            );
            assert_eq!(
                seq.sats[0],
                Interval(5, 50),
                "Permutation {}: sats[0] should be (5,50), got {:?}",
                perm_idx,
                seq.sats[0]
            );

            // Output should contain the novel parts that were added
            assert!(
                !output.is_empty(),
                "Permutation {}: Output should not be empty",
                perm_idx
            );
        }
    }

    #[test]
    fn test_case_3_complex_full_extension_merging() {
        // Test Case 3: Complex case with full extensions and cascading merges
        // Initial state: [(0,6), (12,31), (38,49)]
        // Insert a large range (3,40) that:
        //   - Fully extends (0,6)
        //   - Fully extends (12,31)
        //   - Left-extends (38,49) to create (3,49)
        // Then insert (50,60) which extends to the right

        let inputs = vec![
            // Permutation 1: (3,40) then (50,60)
            vec![
                TransmissionRange::Multiple(3, 40),
                TransmissionRange::Multiple(50, 60),
            ],
            // Permutation 2: (50,60) then (3,40)
            vec![
                TransmissionRange::Multiple(50, 60),
                TransmissionRange::Multiple(3, 40),
            ],
        ];

        for (perm_idx, input_perm) in inputs.iter().enumerate() {
            let mut seq = DedupSequence {
                sats: vec![Interval(0, 6), Interval(12, 31), Interval(38, 49)],
            };
            let output = seq.dedup(input_perm.clone());

            // Final state should be a single merged interval (0,60)
            assert_eq!(
                seq.sats.len(),
                1,
                "Permutation {}: Expected 1 interval after full merging, got {}",
                perm_idx,
                seq.sats.len()
            );
            assert_eq!(
                seq.sats[0],
                Interval(0, 60),
                "Permutation {}: Final state should be (0,60), got {:?}",
                perm_idx,
                seq.sats[0]
            );

            // Output should contain the novel parts that were added
            // The novel parts are: (7,11), (32,37), (50,60)
            assert!(
                !output.is_empty(),
                "Permutation {}: Output should not be empty",
                perm_idx
            );
        }
    }

    #[test]
    fn failing() {
        let mut seq = DedupSequence {
            sats: vec![Interval(0, 6), Interval(12, 31), Interval(38, 49)],
        };
        let out = seq.dedup(vec![TransmissionRange::Multiple(5, 14)]);
        assert_eq!(seq.sats, vec![Interval(0, 31), Interval(38, 49)]);
        assert_eq!(out, vec![TransmissionRange::Multiple(7, 11)]);
    }

    #[test]
    fn failing1() {
        let mut seq = DedupSequence {
            sats: vec![Interval(2, 6), Interval(12, 31), Interval(38, 49)],
        };
        let out = seq.dedup(vec![TransmissionRange::Multiple(0, 50)]);
        assert_eq!(seq.sats, vec![Interval(0, 50)]);
        assert_eq!(
            out,
            vec![
                TransmissionRange::Multiple(0, 1),
                TransmissionRange::Multiple(7, 11),
                TransmissionRange::Multiple(32, 37),
                TransmissionRange::Single(50)
            ]
        );
    }

    #[test]
    fn test_clean_up_empty_frontier() {
        let mut seq = DedupSequence {
            sats: vec![Interval(0, 5), Interval(10, 15)],
        };
        let frontier = 0; // if frontier is 0, nothing is below it
        let res = seq.clean_up(frontier);
        assert_eq!(res, CleanUp::Keep);
        assert_eq!(seq.sats.len(), 2);
    }

    #[test]
    fn test_clean_up_all_below_frontier() {
        let mut seq = DedupSequence {
            sats: vec![Interval(0, 5), Interval(10, 15), Interval(20, 25)],
        };
        let frontier = 30;
        let res = seq.clean_up(frontier);
        assert_eq!(res, CleanUp::CleanUp);
        assert_eq!(seq.sats.len(), 0);
    }

    #[test]
    fn test_clean_up_half_below_frontier() {
        let mut seq = DedupSequence {
            sats: vec![Interval(0, 5), Interval(10, 15), Interval(20, 25), Interval(30, 35)],
        };
        let frontier = 20; // frontier is 20
        // sats below 20: (0, 5), (10, 15) -> 2 elements, which is >= len / 2 (4 / 2 = 2)
        let res = seq.clean_up(frontier);
        assert_eq!(res, CleanUp::Keep);
        assert_eq!(seq.sats.len(), 2);
        assert_eq!(seq.sats[0], Interval(20, 25));
        assert_eq!(seq.sats[1], Interval(30, 35));
    }

    #[test]
    fn test_clean_up_less_than_half_below_frontier() {
        let mut seq = DedupSequence {
            sats: vec![Interval(0, 5), Interval(10, 15), Interval(20, 25), Interval(30, 35)],
        };
        let frontier = 10; // frontier is 10
        // sats below 10: (0, 5) -> 1 element, which is < len / 2 (4 / 2 = 2)
        let res = seq.clean_up(frontier);
        assert_eq!(res, CleanUp::Keep);
        assert_eq!(seq.sats.len(), 4);
    }

    #[test]
    fn test_first_range_follows_the_earliest_interval() {
        let mut seq = DedupSequence::new();
        assert_eq!(seq.first_range(), None);
        let _ = seq.dedup(vec![TransmissionRange::Multiple(10, 12)]);
        assert_eq!(seq.first_range(), Some((10, 12)));
        // an interval arriving out of order ahead of it ends sooner
        let _ = seq.dedup(vec![TransmissionRange::Single(4)]);
        assert_eq!(seq.first_range(), Some((4, 4)));
        // one merging into it from below starts sooner
        let _ = seq.dedup(vec![TransmissionRange::Multiple(8, 9)]);
        assert_eq!(seq.first_range(), Some((4, 4)));
        let _ = seq.dedup(vec![TransmissionRange::Single(3)]);
        assert_eq!(seq.first_range(), Some((3, 4)));
        // a due visit with 3..=7 settled drops it (the projection cleans below
        // the first live time point from the earliest interval)
        assert_eq!(seq.clean_up(7 + 1), CleanUp::Keep);
        assert_eq!(seq.first_range(), Some((8, 12)));
        assert_eq!(seq.clean_up(12 + 1), CleanUp::CleanUp);
        assert_eq!(seq.first_range(), None);
    }

    /// NOT UNTIL drops each recorded interval whose own window is settled,
    /// wherever it lies: an interval kept below one that goes stays a filter.
    #[test]
    fn test_retain_ranges_keeps_the_chosen_intervals() {
        let mut seq = DedupSequence {
            sats: vec![Interval(0, 5), Interval(10, 15), Interval(20, 25)],
        };
        assert!(seq.retain_ranges(|first, _| first != 10));
        assert_eq!(seq.sats, vec![Interval(0, 5), Interval(20, 25)]);
        assert_eq!(seq.dedup(vec![TransmissionRange::Multiple(3, 12)]), vec![TransmissionRange::Multiple(6, 12)]);
        assert!(!seq.retain_ranges(|_, _| false));
    }
}
