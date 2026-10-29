use crate::building_blocks::state_cleaner_data_structures::relational_state_cleaner::RelationalStateCleaner;
use crate::operators::data_structures::satisfaction_sequence::shared_functions::insert_inner;
use crate::operators::data_structures::types::CleanUp;
use crate::operators::data_structures::types::CleanUp::Keep;
use crate::types::Intervals::{Interval, Literal};
use crate::types::{transmission_range_to_interval, Intervals, TransmissionRange};
use std::cmp::{max, min};

pub fn join_left(
    new: Intervals,
    olds: &mut Vec<Intervals>,
    index: usize,
) -> Vec<TransmissionRange> {
    let mut results = Vec::new();
    results.push(overlap(new, olds[index]));

    if index != 0 {
        let lowest = new.minimum_of();
        let mut running_index = index - 1;
        loop {
            if let Some(pred) = olds.get(running_index) {
                if pred.maximum_of() < lowest {
                    break;
                } else {
                    results.push(overlap(new, pred.clone()));
                    if pred.minimum_of() < lowest {
                        // pred crosses new's left edge; no predecessor can overlap new
                        break;
                    }
                }
            } else {
                break;
            }
            if running_index == 0 {
                break;
            }
            running_index -= 1;
        }
    }
    results.reverse();
    results
}

fn collect_right(
    new: Intervals,
    olds: &mut Vec<Intervals>,
    index: usize,
) -> Vec<TransmissionRange> {
    let highest = new.maximum_of();
    let mut running_index = index + 1;
    let mut results = Vec::new();
    loop {
        if let Some(succ) = olds.get(running_index) {
            if highest < succ.minimum_of() {
                break;
            } else {
                if succ.maximum_of() >= highest {
                    results.push(overlap(new, succ.clone()));
                    break;
                } else {
                    results.push(succ.intervals_to_transmission_ranges());
                }
            }
        } else {
            break;
        }
        running_index += 1;
    }
    results
}

pub fn join_right(
    new: Intervals,
    olds: &mut Vec<Intervals>,
    index: usize,
) -> Vec<TransmissionRange> {
    let mut results = vec![overlap(new, olds[index])];
    let mut res = collect_right(new, olds, index);
    results.append(&mut res);
    results
}

pub fn join_full(
    new: Intervals,
    olds: &mut Vec<Intervals>,
    index: usize,
) -> Vec<TransmissionRange> {
    let mut results = join_left(new, olds, index);
    let mut res = collect_right(new, olds, index);
    results.append(&mut res);
    results
}

#[derive(Debug)]
pub enum JoinAdjOrdering {
    Less,
    Identical,
    Inside,
    LeftOverlapping,
    RightOverlapping,
    FullOverlapping,
    Greater,
}

// the overlapping condition in join excludes bordering
pub fn compare_join_adj(existing_interval: &Intervals, new_interval: Intervals) -> JoinAdjOrdering {
    match existing_interval {
        Literal(ex) => match new_interval {
            Literal(a) => {
                if *ex == a {
                    JoinAdjOrdering::Identical
                } else if a < *ex {
                    JoinAdjOrdering::Less
                } else {
                    JoinAdjOrdering::Greater
                }
            }
            Interval(a, b) => {
                if *ex >= a && *ex <= b {
                    JoinAdjOrdering::FullOverlapping
                } else if b < *ex {
                    JoinAdjOrdering::Less
                } else {
                    JoinAdjOrdering::Greater
                }
            }
        },
        Interval(low, up) => match new_interval {
            Literal(a) => {
                if a >= *low && a <= *up {
                    JoinAdjOrdering::Inside
                } else if a < *low {
                    JoinAdjOrdering::Less
                } else {
                    JoinAdjOrdering::Greater
                }
            }

            Interval(a, b) => {
                if *low == a && b == *up {
                    JoinAdjOrdering::Identical
                } else if !(max(*low, a)..min(*up, b) + 1).is_empty() {
                    if a < *low && b < *up {
                        JoinAdjOrdering::LeftOverlapping
                    } else if a >= *low && b > *up {
                        // new starts inside old and extends right; no left neighbours
                        // can overlap since new.start >= old.start
                        JoinAdjOrdering::RightOverlapping
                    } else {
                        // new fully contains old (a < *low && b >= *up) or new is
                        // fully inside old — both directions must be checked
                        JoinAdjOrdering::FullOverlapping
                    }
                } else if b < *low {
                    JoinAdjOrdering::Less
                } else {
                    JoinAdjOrdering::Greater
                }
            }
        },
    }
}

#[derive(Debug)]
enum AdjResultJoin {
    OverlapResult(OverlapType),
    Identical,
    NoResult,
}

#[derive(Debug)]
pub enum OverlapType {
    Inside(usize),
    LeftOverlapping(usize),
    RightOverlapping(usize),
    FullOverlapping(usize),
}

fn find_join_index_inner(tmp: &Vec<Intervals>, k: Intervals) -> AdjResultJoin {
    let mut start = 0i64;
    // `len as i64 - 1` (not `(len - 1) as i64`): an empty vector yields -1 and
    // the loop is skipped (-> NoResult/Ignore) instead of a usize underflow
    // (debug panic). Reachable: a fresh sequence has satisfactions = [] with
    // min = max = 0, so join() ranges touching 0 pass the pre-filter. Mirrors
    // the safe form in shared_functions.rs::find_insert_index_inner.
    let mut end = tmp.len() as i64 - 1;
    while start <= end {
        let mid = (start + end) / 2;
        match compare_join_adj(&tmp[mid as usize], k) {
            JoinAdjOrdering::Less => {
                end = mid - 1;
            }
            JoinAdjOrdering::Identical => {
                return AdjResultJoin::Identical;
            }
            JoinAdjOrdering::Inside => {
                return AdjResultJoin::OverlapResult(OverlapType::Inside(mid as usize))
            }
            JoinAdjOrdering::LeftOverlapping => {
                return AdjResultJoin::OverlapResult(OverlapType::LeftOverlapping(mid as usize));
            }
            JoinAdjOrdering::RightOverlapping => {
                return AdjResultJoin::OverlapResult(OverlapType::RightOverlapping(mid as usize));
            }
            JoinAdjOrdering::FullOverlapping => {
                return AdjResultJoin::OverlapResult(OverlapType::FullOverlapping(mid as usize));
            }
            JoinAdjOrdering::Greater => {
                start = mid + 1;
            }
        }
    }
    AdjResultJoin::NoResult
}

#[derive(Debug)]
pub enum JoinPlacing {
    Ignore,
    Identical,
    Overlap(OverlapType),
}

pub fn find_join_index(tmp: &Vec<Intervals>, k: Intervals) -> JoinPlacing {
    match find_join_index_inner(tmp, k) {
        AdjResultJoin::OverlapResult(overlap_type) => JoinPlacing::Overlap(overlap_type),
        AdjResultJoin::Identical => JoinPlacing::Identical,
        AdjResultJoin::NoResult => JoinPlacing::Ignore,
    }
}

pub struct SatisfactionSequenceData {
    pub(crate) satisfactions: Vec<Intervals>,
    pub(crate) min: usize,
    pub(crate) max: usize,
}

pub fn init_satisfaction_sequence() -> Box<dyn SatisfactionSequence> {
    Box::new(SatisfactionSequenceData {
        satisfactions: vec![],
        min: 0,
        max: 0,
    })
}

// store all satisfactions in a vector similar to partial sequence
// but with the support of set operations, to use in merged operations
pub trait SatisfactionSequence {
    fn insert(self: &mut Self, ranges: Vec<TransmissionRange>) -> Vec<TransmissionRange>;

    fn join(self: &mut Self, ranges: &Vec<TransmissionRange>) -> Vec<TransmissionRange>;

    fn clean_up_to(
        self: &mut Self,
        inclusive_cut_off: usize,
        state: &mut RelationalStateCleaner,
    ) -> CleanUp;

    fn min_max_len(self: &mut Self) -> (usize, usize, usize);
}

impl SatisfactionSequence for SatisfactionSequenceData {
    fn insert(self: &mut Self, ranges: Vec<TransmissionRange>) -> Vec<TransmissionRange> {
        if ranges.is_empty() {
            return vec![];
        }
        insert_inner(
            &mut self.satisfactions,
            &mut self.min,
            &mut self.max,
            ranges,
        )
    }

    fn join(self: &mut Self, ranges: &Vec<TransmissionRange>) -> Vec<TransmissionRange> {
        // duplicate free an sorted ranges
        // find all elements that are in the ranges and the data structure
        let mut results: Vec<TransmissionRange> = Vec::new();
        for range in ranges.into_iter() {
            if range.start() > self.max || range.end() < self.min {
                continue;
            }
            let interval = transmission_range_to_interval(range);
            match find_join_index(&self.satisfactions, interval) {
                JoinPlacing::Identical => {
                    results.push(range.clone());
                }
                JoinPlacing::Overlap(overlap_type) => {
                    let mut res = match overlap_type {
                        OverlapType::Inside(ind) => {
                            vec![overlap(interval, self.satisfactions[ind])]
                        }
                        OverlapType::LeftOverlapping(ind) => {
                            join_left(interval, &mut self.satisfactions, ind)
                        }
                        OverlapType::FullOverlapping(ind) => {
                            join_full(interval, &mut self.satisfactions, ind)
                        }
                        OverlapType::RightOverlapping(ind) => {
                            join_right(interval, &mut self.satisfactions, ind)
                        }
                    };
                    results.append(&mut res)
                }
                JoinPlacing::Ignore => {}
            }
        }
        results
    }

    fn clean_up_to(
        self: &mut Self,
        inclusive_cut_off: usize,
        state: &mut RelationalStateCleaner,
    ) -> CleanUp {
        if inclusive_cut_off < self.min {
            state.insert_range(self.min, self.max, self.satisfactions.len());
            return Keep;
        }

        let mut opt_up: Option<usize> = None;
        let mut trimmed = false;
        let mut index = 0usize;
        loop {
            if let Some(elem) = self.satisfactions.get(index) {
                if inclusive_cut_off < elem.minimum_of() {
                    break;
                } else {
                    if elem.maximum_of() < inclusive_cut_off {
                        opt_up = Some(index);
                    } else {
                        if elem.minimum_of() > inclusive_cut_off {
                            break;
                        } else {
                            if elem.is_literal() {
                                opt_up = Some(index);
                                break;
                            } else {
                                if inclusive_cut_off + 1 <= elem.maximum_of() {
                                    // Only mutate; state reporting happens after
                                    // the loop so that any pending drain is applied
                                    // first, giving correct min/len values.
                                    self.satisfactions[index] = elem.set_low(inclusive_cut_off + 1);
                                    trimmed = true;
                                } else {
                                    opt_up = Some(index);
                                }
                                break;
                            }
                        }
                    }
                }
            } else {
                break;
            }
            if index < self.satisfactions.len() {
                index += 1usize
            } else {
                break;
            }
        }

        if let Some(up) = opt_up {
            if up + 1 == self.satisfactions.len() {
                state.register_removed();
                CleanUp::CleanUp
            } else {
                let _ = self.satisfactions.drain(0..=up);
                self.min = self.satisfactions[0].minimum_of();
                state.register_modified();
                state.insert_range(self.min, self.max, self.satisfactions.len());
                Keep
            }
        } else if trimmed {
            // Trim-only: no drain, so satisfactions[0] is already the trimmed
            // element whose new minimum is inclusive_cut_off + 1.
            self.min = inclusive_cut_off + 1;
            state.register_modified();
            state.insert_range(self.min, self.max, self.satisfactions.len());
            Keep
        } else {
            state.register_nothing();
            Keep
        }
    }

    fn min_max_len(self: &mut Self) -> (usize, usize, usize) {
        (self.min, self.max, self.satisfactions.len())
    }
}

pub fn overlap(join: Intervals, existing: Intervals) -> TransmissionRange {
    match join {
        Literal(a) => TransmissionRange::Single(a),
        Interval(low, up) => match existing {
            Literal(a) => TransmissionRange::Single(a),
            Interval(a, b) => {
                let overlap_low = max(low, a);
                let overlap_up = min(up, b);
                if overlap_low == overlap_up {
                    TransmissionRange::Single(overlap_low)
                } else {
                    TransmissionRange::Multiple(overlap_low, overlap_up)
                }
            },
        },
    }
}

#[cfg(test)]
mod test {
    use crate::operators::data_structures::satisfaction_sequence::satisfaction_sequence::{
        find_join_index, JoinPlacing, SatisfactionSequence, SatisfactionSequenceData,
    };
    use crate::operators::data_structures::satisfaction_sequence::shared_functions::range_to_transmission_range;
    use crate::types::Intervals::{Interval, Literal};
    use crate::types::TransmissionRange;
    use itertools::Itertools;
    use std::ops::Range;

    fn range_to_tr(x: Vec<Range<usize>>) -> Vec<TransmissionRange> {
        x.iter()
            .flat_map(|x| range_to_transmission_range(x))
            .collect()
    }

    #[test]
    fn insert_property_test_1() {
        let items: Vec<Range<usize>> = vec![0..1, 0..3, 4..5, 5..6, 8..11];
        let correct_state = vec![Interval(0, 2), Interval(4, 5), Interval(8, 10)];
        let correct_output: Vec<usize> = vec![0, 1, 2, 4, 5, 8, 9, 10];

        let mut c = 1usize;
        for perm in items.iter().permutations(items.len()) {
            println!("-----------Iter {c}---------------------");
            let mut x = SatisfactionSequenceData {
                satisfactions: vec![],
                min: usize::MAX,
                max: usize::MIN,
            };
            let mut result = Vec::new();

            for i in perm {
                let res = x.insert(range_to_tr(vec![i.clone()]));
                for re in res {
                    for r in re.points() {
                        result.push(r);
                    }
                }
            }
            result.sort();
            assert_eq!(x.satisfactions, correct_state);
            assert_eq!(result, correct_output);
            assert_eq!(x.min, 0);
            assert_eq!(x.max, 10);
            c += 1;
        }
    }

    #[test]
    fn insert_property_test_2() {
        let items: Vec<Range<usize>> = vec![0..1, 0..3, 4..5, 5..6, 2..11];
        let correct_state = vec![Interval(0, 10)];
        let correct_output: Vec<usize> = vec![0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10];

        let mut c = 1usize;
        for perm in items.iter().permutations(items.len()) {
            println!("-----------Iter {c}---------------------");
            let mut x = SatisfactionSequenceData {
                satisfactions: vec![],
                min: usize::MAX,
                max: usize::MIN,
            };
            let mut result = Vec::new();

            for i in perm {
                let res = x.insert(range_to_tr(vec![i.clone()]));
                for re in res {
                    for r in re.points() {
                        result.push(r);
                    }
                }
            }
            result.sort();
            assert_eq!(x.satisfactions, correct_state);
            assert_eq!(result, correct_output);
            assert_eq!(x.min, 0);
            assert_eq!(x.max, 10);
            c += 1;
        }
    }

    #[test]
    fn insert_property_test_3() {
        let items: Vec<Range<usize>> = vec![0..1, 2..3, 4..5, 6..7, 8..9];
        let correct_state = vec![Literal(0), Literal(2), Literal(4), Literal(6), Literal(8)];
        let correct_output: Vec<usize> = vec![0, 2, 4, 6, 8];

        let mut c = 1usize;
        for perm in items.iter().permutations(items.len()) {
            println!("-----------Iter {c}---------------------");
            let mut x = SatisfactionSequenceData {
                satisfactions: vec![],
                min: usize::MAX,
                max: usize::MIN,
            };
            let mut result = Vec::new();

            for i in perm {
                let res = x.insert(range_to_tr(vec![i.clone()]));
                for re in res {
                    for r in re.points() {
                        result.push(r);
                    }
                }
            }
            result.sort();
            assert_eq!(x.satisfactions, correct_state);
            assert_eq!(result, correct_output);
            assert_eq!(x.min, 0);
            assert_eq!(x.max, 8);
            c += 1;
        }
    }

    #[test]
    fn insert_property_test_4() {
        let items: Vec<Range<usize>> = vec![0..1, 1..2, 2..3, 3..4, 4..5, 5..6];
        let correct_state = vec![Interval(0, 5)];
        let correct_output: Vec<usize> = vec![0, 1, 2, 3, 4, 5];

        let mut c = 1usize;
        for perm in items.iter().permutations(items.len()) {
            println!("-----------Iter {c}---------------------");
            let mut x = SatisfactionSequenceData {
                satisfactions: vec![],
                min: usize::MAX,
                max: usize::MIN,
            };
            let mut result = Vec::new();

            for i in perm {
                let res = x.insert(range_to_tr(vec![i.clone()]));
                for re in res {
                    for r in re.points() {
                        result.push(r);
                    }
                }
            }
            result.sort();
            assert_eq!(x.satisfactions, correct_state);
            assert_eq!(result, correct_output);
            assert_eq!(x.min, 0);
            assert_eq!(x.max, 5);
            c += 1;
        }
    }

    #[test]
    fn insert_property_test_5() {
        let items: Vec<Range<usize>> = vec![0..2, 2..4, 4..6];
        let correct_state = vec![Interval(0, 5)];
        let correct_output: Vec<usize> = vec![0, 1, 2, 3, 4, 5];

        let mut c = 1usize;
        for perm in items.iter().permutations(items.len()) {
            println!("-----------Iter {c}---------------------");
            let mut x = SatisfactionSequenceData {
                satisfactions: vec![],
                min: usize::MAX,
                max: usize::MIN,
            };
            let mut result = Vec::new();

            for i in perm {
                let res = x.insert(range_to_tr(vec![i.clone()]));
                for re in res {
                    for r in re.points() {
                        result.push(r);
                    }
                }
            }
            result.sort();
            assert_eq!(x.satisfactions, correct_state);
            assert_eq!(result, correct_output);
            assert_eq!(x.min, 0);
            assert_eq!(x.max, 5);
            c += 1;
        }
    }

    #[test]
    fn insert_batch_property_test() {
        let items: Vec<Vec<Range<usize>>> = vec![vec![0..2, 2..3, 4..6]];
        let correct_state = vec![Interval(0, 2), Interval(4, 5)];
        let correct_output: Vec<usize> = vec![0, 1, 2, 4, 5];

        let mut c = 1usize;
        for perm in items.iter().permutations(items.len()) {
            println!("-----------Iter {c}---------------------");
            let mut x = SatisfactionSequenceData {
                satisfactions: vec![],
                min: usize::MAX,
                max: usize::MIN,
            };
            let mut result = Vec::new();

            for i in perm {
                let res = x.insert(range_to_tr(i.clone()));
                for re in res {
                    for r in re.points() {
                        result.push(r);
                    }
                }
            }
            result.sort();
            assert_eq!(x.satisfactions, correct_state);
            assert_eq!(result, correct_output);
            assert_eq!(x.min, 0);
            assert_eq!(x.max, 5);
            c += 1;
        }
    }

    #[test]
    fn insert_batch_property_test_1() {
        let items: Vec<Vec<Range<usize>>> =
            vec![vec![0..2, 2..3, 4..6], vec![8..9], vec![7..12, 14..15]];
        let correct_state = vec![Interval(0, 2), Interval(4, 5), Interval(7, 11), Literal(14)];
        let correct_output: Vec<usize> = vec![0, 1, 2, 4, 5, 7, 8, 9, 10, 11, 14];

        let mut c = 1usize;
        for perm in items.iter().permutations(items.len()) {
            println!("-----------Iter {c}---------------------");
            let mut x = SatisfactionSequenceData {
                satisfactions: vec![],
                min: usize::MAX,
                max: usize::MIN,
            };
            let mut result = Vec::new();

            for i in perm {
                let res = x.insert(range_to_tr(i.clone()));
                for re in res {
                    for r in re.points() {
                        result.push(r);
                    }
                }
            }
            result.sort();
            assert_eq!(x.satisfactions, correct_state);
            assert_eq!(result, correct_output);
            assert_eq!(x.min, 0);
            assert_eq!(x.max, 14);
            c += 1;
        }
    }

    #[test]
    fn property_join() {
        let items: Vec<Range<usize>> = vec![0..5, 5..11];
        let correct_output: Vec<usize> = vec![0, 1, 2, 4, 5, 8, 9, 10];

        let mut c = 1usize;
        for perm in items.iter().permutations(items.len()) {
            println!("-----------Iter {c}---------------------");
            let mut x = SatisfactionSequenceData {
                satisfactions: vec![],
                min: usize::MAX,
                max: usize::MIN,
            };
            x.insert(range_to_tr(vec![0..3, 4..6, 8..11]));

            let mut result = Vec::new();
            for i in perm {
                let res = x.join(&range_to_tr(vec![i.clone()]));
                for re in res {
                    for r in re.points() {
                        result.push(r);
                    }
                }
            }
            result.sort();
            assert_eq!(result, correct_output);
            c += 1;
        }
    }

    #[test]
    fn property_join_1() {
        let items: Vec<Range<usize>> = vec![0..4, 10..11, 14..20];
        let correct_output: Vec<usize> = vec![0, 1, 2, 10];

        let mut c = 1usize;
        for perm in items.iter().permutations(items.len()) {
            println!("-----------Iter {c}---------------------");
            let mut x = SatisfactionSequenceData {
                satisfactions: vec![],
                min: usize::MAX,
                max: usize::MIN,
            };
            x.insert(range_to_tr(vec![0..3, 4..6, 8..11]));

            let mut result = Vec::new();
            for i in perm {
                let res = x.join(&range_to_tr(vec![i.clone()]));
                for re in res {
                    for r in re.points() {
                        result.push(r);
                    }
                }
            }
            result.sort();
            assert_eq!(result, correct_output);
            c += 1;
        }
    }

    #[test]
    fn property_join_2() {
        let items: Vec<Vec<Range<usize>>> = vec![vec![0..4, 10..11], vec![12..20]];
        let correct_output: Vec<usize> = vec![0, 1, 2, 10, 12];

        let mut c = 1usize;
        for perm in items.iter().permutations(items.len()) {
            println!("-----------Iter {c}---------------------");
            let mut x = SatisfactionSequenceData {
                satisfactions: vec![],
                min: usize::MAX,
                max: usize::MIN,
            };
            x.insert(range_to_tr(vec![0..3, 4..6, 8..11, 12..13]));

            let mut result = Vec::new();
            for i in perm {
                let res = x.join(&range_to_tr(i.clone()));
                for re in res {
                    for r in re.points() {
                        result.push(r);
                    }
                }
            }
            result.sort();
            assert_eq!(result, correct_output);
            c += 1;
        }
    }

    #[test]
    fn property_join_3() {
        let items: Vec<Vec<Range<usize>>> = vec![vec![3..4, 11..12], vec![13..20]];
        let correct_output: Vec<usize> = vec![];

        let mut c = 1usize;
        for perm in items.iter().permutations(items.len()) {
            println!("-----------Iter {c}---------------------");
            let mut x = SatisfactionSequenceData {
                satisfactions: vec![],
                min: usize::MAX,
                max: usize::MIN,
            };
            x.satisfactions = vec![Interval(0, 2), Interval(4, 5), Interval(8, 10), Literal(12)];

            let mut result = Vec::new();
            for i in perm {
                let res = x.join(&range_to_tr(i.clone()));
                for re in res {
                    for r in re.points() {
                        result.push(r);
                    }
                }
            }
            result.sort();
            assert_eq!(result, correct_output);
            c += 1;
        }
    }

    /// A range that overlaps the start of a stored interval reports only the
    /// time points below it as new, and the two merge into one interval.
    #[test]
    fn an_insert_overlapping_an_interval_from_below_adds_the_part_below() {
        let mut x = SatisfactionSequenceData {
            satisfactions: vec![],
            min: usize::MAX,
            max: usize::MIN,
        };
        x.satisfactions = vec![Interval(64, 99)];

        let val = x.insert(vec![TransmissionRange::Multiple(53, 66)]);

        assert_eq!(val, vec![TransmissionRange::Multiple(53, 63)]);
        assert_eq!(x.satisfactions, vec![Interval(53, 99)]);
    }

    // Regression (S1 / merge_left): a `new` range that spans the gap between two
    // existing intervals AND overlaps the predecessor must report only the
    // genuinely newly-covered timepoints as its delta, never the already-covered
    // prefix, otherwise the same (tp, tuple) verdict is emitted twice downstream.
    // Requires >= 3 intervals so the binary search lands on a middle interval
    // whose predecessor `new` also overlaps.
    #[test]
    fn merge_left_overlap_no_duplicate_delta() {
        let mut x = SatisfactionSequenceData {
            satisfactions: vec![],
            min: usize::MAX,
            max: usize::MIN,
        };
        // Build three disjoint intervals: [0,2], [6,8], [20,22].
        x.insert(vec![TransmissionRange::Multiple(0, 2)]);
        x.insert(vec![TransmissionRange::Multiple(6, 8)]);
        x.insert(vec![TransmissionRange::Multiple(20, 22)]);
        // Insert a range overlapping [0,2] (at 1,2) and left-extending [6,8].
        let delta = x.insert(vec![TransmissionRange::Multiple(1, 7)]);
        // Timepoints 1 and 2 were already covered by [0,2]; only {3,4,5} are new.
        assert_eq!(
            delta,
            vec![TransmissionRange::Multiple(3, 5)],
            "merge_left re-emitted already-covered timepoints as new (duplicate verdicts)"
        );
        // The merged state itself must be correct: [0,8], [20,22].
        assert_eq!(x.satisfactions, vec![Interval(0, 8), Interval(20, 22)]);
    }

    use crate::types::Intervals;

    /// Canonical form of a time-point set: singletons as `Literal`, runs as
    /// `Interval`. This is the invariant `insert` is supposed to preserve.
    fn canon(set: &std::collections::BTreeSet<usize>) -> Vec<Intervals> {
        let mut out: Vec<Intervals> = Vec::new();
        let mut it = set.iter().copied().peekable();
        while let Some(a) = it.next() {
            let mut b = a;
            while it.peek() == Some(&(b + 1)) {
                b = it.next().unwrap();
            }
            out.push(if a == b { Literal(a) } else { Interval(a, b) });
        }
        out
    }

    fn canon_tr(set: &std::collections::BTreeSet<usize>) -> Vec<TransmissionRange> {
        canon(set)
            .into_iter()
            .map(|i| match i {
                Literal(a) => TransmissionRange::Single(a),
                Interval(a, b) => TransmissionRange::Multiple(a, b),
            })
            .collect()
    }

    /// EXHAUSTIVE reference check of a single-range `insert` over a small
    /// universe. `insert` must (a) leave the state equal to the set union in
    /// canonical form and (b) return exactly the newly-covered time-points.
    /// Both halves matter: the state feeds every later query, and the delta IS
    /// the downstream message.
    #[test]
    fn insert_matches_set_union_exhaustively() {
        use std::collections::BTreeSet;
        const N: usize = 9;
        let mut failures: Vec<String> = Vec::new();
        let mut checked = 0usize;
        for mask in 0u32..(1 << N) {
            let old: BTreeSet<usize> = (0..N).filter(|i| mask >> i & 1 == 1).collect();
            if old.is_empty() {
                continue; // the empty-state path is a separate branch
            }
            let state = canon(&old);
            let min = old.iter().copied().min().unwrap();
            let max = old.iter().copied().max().unwrap();
            for a in 0..N {
                for b in a..N {
                    checked += 1;
                    let mut x = SatisfactionSequenceData {
                        satisfactions: state.clone(),
                        min,
                        max,
                    };
                    let inserted: BTreeSet<usize> = (a..=b).collect();
                    let range = if a == b {
                        TransmissionRange::Single(a)
                    } else {
                        TransmissionRange::Multiple(a, b)
                    };
                    let delta = x.insert(vec![range.clone()]);

                    let want_state: BTreeSet<usize> = old.union(&inserted).copied().collect();
                    let want_delta: BTreeSet<usize> =
                        inserted.difference(&old).copied().collect();
                    let got_state = x.satisfactions.clone();
                    if got_state != canon(&want_state) || delta != canon_tr(&want_delta) {
                        if failures.len() < 12 {
                            failures.push(format!(
                                "old={:?} insert={:?}\n     state got={:?} want={:?}\n     delta got={:?} want={:?}",
                                state, range, got_state, canon(&want_state),
                                delta, canon_tr(&want_delta)
                            ));
                        } else {
                            failures.push(String::new());
                        }
                    }
                }
            }
        }
        if !failures.is_empty() {
            let shown: Vec<&String> = failures.iter().filter(|f| !f.is_empty()).collect();
            panic!(
                "{}/{} single-range inserts disagree with set union; first {}:\n  {}",
                failures.len(),
                checked,
                shown.len(),
                shown
                    .iter()
                    .map(|s| s.as_str())
                    .collect::<Vec<_>>()
                    .join("\n  ")
            );
        }
    }

    /// The same reference check for a MULTI-range insert, and including the
    /// empty initial state (a separate branch in `insert_inner`, which pushes
    /// `ranges[0]` without consulting the rest). Both the old set and the
    /// inserted set range over every subset of a 7-point universe, handed in
    /// as the canonical sorted, gap-separated range list a producer emits.
    #[test]
    fn multi_range_insert_matches_set_union_exhaustively() {
        use std::collections::BTreeSet;
        const N: usize = 7;
        let mut failures: Vec<String> = Vec::new();
        let mut checked = 0usize;
        for old_mask in 0u32..(1 << N) {
            let old: BTreeSet<usize> = (0..N).filter(|i| old_mask >> i & 1 == 1).collect();
            let state = canon(&old);
            let min = old.iter().copied().min().unwrap_or(usize::MAX);
            let max = old.iter().copied().max().unwrap_or(usize::MIN);
            for ins_mask in 1u32..(1 << N) {
                let ins: BTreeSet<usize> = (0..N).filter(|i| ins_mask >> i & 1 == 1).collect();
                checked += 1;
                let mut x = SatisfactionSequenceData {
                    satisfactions: state.clone(),
                    min,
                    max,
                };
                let delta = x.insert(canon_tr(&ins));
                let want_state: BTreeSet<usize> = old.union(&ins).copied().collect();
                let want_delta: BTreeSet<usize> = ins.difference(&old).copied().collect();
                // The delta is a set of newly covered points; producers merge
                // before sending, so compare as sets rather than by grouping.
                let got_delta: BTreeSet<usize> = delta
                    .iter()
                    .flat_map(|r| r.start()..=r.end())
                    .collect();
                if x.satisfactions != canon(&want_state) || got_delta != want_delta {
                    if failures.len() < 10 {
                        failures.push(format!(
                            "old={:?} insert={:?}\n     state got={:?} want={:?}\n     delta got={:?} want={:?}",
                            state, canon_tr(&ins), x.satisfactions, canon(&want_state),
                            got_delta, want_delta
                        ));
                    } else {
                        failures.push(String::new());
                    }
                }
            }
        }
        if !failures.is_empty() {
            let shown: Vec<&String> = failures.iter().filter(|f| !f.is_empty()).collect();
            panic!(
                "{}/{} multi-range inserts disagree with set union; first {}:\n  {}",
                failures.len(), checked, shown.len(),
                shown.iter().map(|s| s.as_str()).collect::<Vec<_>>().join("\n  ")
            );
        }
    }

    /// `join` is the same interval family as `insert` (the `*_left/_full/_right`
    /// pair), and it feeds the positive relational join, so a lost piece there
    /// is a lost verdict just the same. Exhaustive against set intersection.
    #[test]
    fn join_matches_set_intersection_exhaustively() {
        use std::collections::BTreeSet;
        const N: usize = 7;
        let mut failures: Vec<String> = Vec::new();
        let mut checked = 0usize;
        for old_mask in 1u32..(1 << N) {
            let old: BTreeSet<usize> = (0..N).filter(|i| old_mask >> i & 1 == 1).collect();
            let state = canon(&old);
            let min = old.iter().copied().min().unwrap();
            let max = old.iter().copied().max().unwrap();
            for q_mask in 1u32..(1 << N) {
                let q: BTreeSet<usize> = (0..N).filter(|i| q_mask >> i & 1 == 1).collect();
                checked += 1;
                let mut x = SatisfactionSequenceData {
                    satisfactions: state.clone(),
                    min,
                    max,
                };
                let got = x.join(&canon_tr(&q));
                let got_set: BTreeSet<usize> =
                    got.iter().flat_map(|r| r.start()..=r.end()).collect();
                let want: BTreeSet<usize> = old.intersection(&q).copied().collect();
                if got_set != want || x.satisfactions != state {
                    if failures.len() < 10 {
                        failures.push(format!(
                            "state={:?} query={:?}\n     got={:?} want={:?}{}",
                            state, canon_tr(&q), got_set, want,
                            if x.satisfactions != state {
                                format!("\n     STATE MUTATED to {:?}", x.satisfactions)
                            } else {
                                String::new()
                            }
                        ));
                    } else {
                        failures.push(String::new());
                    }
                }
            }
        }
        if !failures.is_empty() {
            let shown: Vec<&String> = failures.iter().filter(|f| !f.is_empty()).collect();
            panic!(
                "{}/{} joins disagree with set intersection; first {}:\n  {}",
                failures.len(), checked, shown.len(),
                shown.iter().map(|s| s.as_str()).collect::<Vec<_>>().join("\n  ")
            );
        }
    }

    fn resolve_reference_join(
        input1: &[Range<usize>],
        input2: &[Range<usize>],
    ) -> Vec<usize> {
        use std::collections::HashSet;
        let mut set1 = HashSet::new();
        for r in input1 {
            for i in r.clone() {
                set1.insert(i);
            }
        }
        let mut set2 = HashSet::new();
        for r in input2 {
            for i in r.clone() {
                set2.insert(i);
            }
        }
        let mut intersection: Vec<_> = set1.intersection(&set2).cloned().collect();
        intersection.sort();
        intersection
    }

    fn test_join_permutations(max_range: usize, intervals1: Vec<Range<usize>>, intervals2: Vec<Range<usize>>) {
        let expected = resolve_reference_join(&intervals1, &intervals2);

        use itertools::Itertools;
        for p1 in intervals1.clone().into_iter().permutations(intervals1.len()) {
            for p2 in intervals2.clone().into_iter().permutations(intervals2.len()) {
                let mut seq1 = SatisfactionSequenceData {
                    satisfactions: vec![],
                    min: usize::MAX,
                    max: usize::MIN,
                };
                let mut seq2 = SatisfactionSequenceData {
                    satisfactions: vec![],
                    min: usize::MAX,
                    max: usize::MIN,
                };

                for r in &p1 {
                    seq1.insert(range_to_tr(vec![r.clone()]));
                }

                for r in &p2 {
                    seq2.insert(range_to_tr(vec![r.clone()]));
                }

                let mut seq2_as_tr: Vec<TransmissionRange> = Vec::new();
                for x in &seq2.satisfactions {
                    seq2_as_tr.push(x.intervals_to_transmission_ranges());
                }

                let joined = seq1.join(&seq2_as_tr);

                let mut result_points = Vec::new();
                for tr in joined {
                    match tr {
                        TransmissionRange::Single(p) => result_points.push(p),
                        TransmissionRange::Multiple(start, end) => {
                            for pt in start..=end {
                                result_points.push(pt);
                            }
                        }
                    }
                }
                result_points.sort();
                result_points.dedup(); // Ensure uniqueness for equivalence check

                if result_points != expected {
                    panic!(
                        "Merge failed!\nRange Limit: {}\nPermutation 1: {:?}\nPermutation 2: {:?}\nSeq1 State: {:?}\nSeq2 State: {:?}\nExpected Joined Points: {:?}\nGot Points: {:?}",
                        max_range, p1, p2, seq1.satisfactions, seq2.satisfactions, expected, result_points
                    );
                }
            }
        }
    }

    #[test]
    fn comprehensive_join_test_range_10() {
        test_join_permutations(10, vec![0..5, 6..8], vec![2..7, 8..10]);
    }

    #[test]
    fn comprehensive_join_test_range_20() {
        test_join_permutations(20, vec![0..2, 5..10, 15..20], vec![1..3, 10..15]);
    }

    #[test]
    fn comprehensive_join_test_range_15() {
        test_join_permutations(15, vec![0..15], vec![2..4, 6..8, 12..14]);
    }

    /// One interval joined with several pieces answers the pieces, whichever
    /// side the sequence stores, the piece at 0 included.
    #[test]
    fn one_interval_joined_with_pieces_answers_the_pieces_either_way() {
        let pieces = vec![
            TransmissionRange::Multiple(0, 2),
            TransmissionRange::Multiple(4, 5),
            TransmissionRange::Multiple(7, 8),
            TransmissionRange::Multiple(10, 13),
            TransmissionRange::Single(15),
        ];
        let whole = vec![TransmissionRange::Multiple(0, 15)];
        let points = |ranges: Vec<TransmissionRange>| ranges.iter().flat_map(|r| r.points()).collect::<Vec<usize>>();
        let want = points(pieces.clone());
        for (stored, probe) in [(&whole, &pieces), (&pieces, &whole)] {
            let mut x = SatisfactionSequenceData {
                satisfactions: vec![],
                min: usize::MAX,
                max: usize::MIN,
            };
            x.insert(stored.clone());
            assert_eq!(points(x.join(probe)), want, "{stored:?} joined with {probe:?}");
        }
    }

    // S17 regression: find_join_index_inner used `(len - 1) as i64`, which
    // underflowed on an empty satisfaction vector (debug panic).
    #[test]
    fn find_join_index_on_empty_returns_ignore() {
        let empty: Vec<crate::types::Intervals> = vec![];
        assert!(matches!(
            find_join_index(&empty, Literal(0)),
            JoinPlacing::Ignore
        ));
        assert!(matches!(
            find_join_index(&empty, Interval(0, 4)),
            JoinPlacing::Ignore
        ));
    }

    // Production repro shape: init_satisfaction_sequence() starts with
    // satisfactions = [] and min = max = 0, so a join range touching 0 passes
    // the min/max pre-filter and hits the binary search on the empty vector.
    #[test]
    fn join_on_empty_initial_sequence_returns_nothing() {
        let mut x = SatisfactionSequenceData {
            satisfactions: vec![],
            min: 0,
            max: 0,
        };
        assert!(x.join(&vec![TransmissionRange::Single(0)]).is_empty());
        assert!(x.join(&vec![TransmissionRange::Multiple(0, 3)]).is_empty());
    }
}
