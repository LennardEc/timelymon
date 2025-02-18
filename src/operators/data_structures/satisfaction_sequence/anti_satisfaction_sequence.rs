use crate::operators::data_structures::satisfaction_sequence::satisfaction_sequence::{find_join_index, JoinPlacing};
use crate::operators::data_structures::satisfaction_sequence::shared_functions::insert_inner;
use crate::operators::data_structures::satisfaction_sequence::types::SatsIntervals;
use crate::operators::data_structures::satisfaction_sequence::types::SatsIntervals::Literal;
use crate::types::{TDataTime, TransmissionRange};
use crate::types::TransmissionRange::{Multiple, Single};

// compute beta frontier on the fly and for each alpha sats below frontier, check set member ship else stash

// up on beta advancement unpark alpha stash and attempt join

// beta is a subset of alpha
 // hence alphas query beta

pub struct AntiSatisfactionSequenceAlphaData {
    satisfactions: Vec<SatsIntervals>,
    stash: Vec<SatsIntervals>,
    min: usize,
    max: usize
}

pub struct AntiSatisfactionSequenceBeta {
    satisfactions: Vec<SatsIntervals>,
    min: usize,
    max: usize
}

pub trait AntiSatisfactionSequenceAlpha {
    fn insert_alpha(self: &mut Self, ranges: Vec<TransmissionRange>, beta_frontier: Option<&TDataTime>) -> Vec<TransmissionRange>;
    fn unpark_stashed_alphas(self: &mut Self, beta_frontier: Option<&TDataTime>) -> Vec<TransmissionRange>;
    fn contains_time_point(self: &mut Self, to_find: usize) -> bool;
    fn clean_up_to(self: &mut Self, inclusive_cut_off: usize) -> bool;
    fn has_stashed_data(self: &mut Self) -> bool;
}

impl AntiSatisfactionSequenceAlpha for AntiSatisfactionSequenceAlphaData {
    fn insert_alpha(self: &mut Self, ranges: Vec<TransmissionRange>, beta_frontier: Option<&TDataTime>) -> Vec<TransmissionRange> {
        if let Some(TDataTime::TimePoint(tp)) = beta_frontier {
            // if beta_frontier inside split ranges and
            // else add all if below beta_frontier
            let (new_sats, new_stash) = split_ranges_at(ranges, *tp);
            insert_into_alpha_stashed(self, new_stash);
            insert_into_alpha_satisfaction(self, new_sats)
        } else {
            // all beta data received
            let mut res = self.unpark_stashed_alphas(None);
            res.append(&mut insert_into_alpha_satisfaction(self, ranges));
            res
        }
    }

    fn unpark_stashed_alphas(self: &mut Self, beta_frontier: Option<&TDataTime>) -> Vec<TransmissionRange> {
        // unpark_inner    that returns SatsInterval
        let tmp_res = if let Some(TDataTime::TimePoint(tp)) = beta_frontier {
            split_stash_at(&mut self.stash, *tp)
        } else { self.stash.drain(..).collect() };

        let ranges = tmp_res.iter()
            .map(|x| x.intervals_to_transmission_ranges())
            .collect::<Vec<TransmissionRange>>();

        self.insert_alpha(ranges, beta_frontier)
    }

    fn contains_time_point(self: &mut Self, to_find: usize) -> bool {
        if to_find < self.min || to_find > self.max { false } else {
            match find_join_index(&self.satisfactions, Literal(to_find)) {
                JoinPlacing::Identical | JoinPlacing::Overlap(_) => { true }
                JoinPlacing::Ignore => { false }
            }
        }
    }

    fn clean_up_to(self: &mut Self, inclusive_cut_off: usize) -> bool {
        let index = 0usize;
        loop {
            if let Some(elem) = self.satisfactions.get(index) {
                if inclusive_cut_off < elem.get_low() { break } else {
                    if elem.get_up() < inclusive_cut_off {
                        let _ = self.satisfactions.remove(index);
                    } else {
                        if elem.get_low() > inclusive_cut_off {
                            break
                        } else {
                            if elem.is_literal() {
                                let _ = self.satisfactions.remove(index);
                                break
                            } else {
                                if inclusive_cut_off+1 <= elem.get_up() {
                                    self.satisfactions[index] = elem.set_low(inclusive_cut_off+1);
                                } else {
                                    let _ = self.satisfactions.remove(index);
                                }
                                break
                            }
                        }
                    }
                }
            } else { break }
        }

        if self.satisfactions.is_empty() {
            self.max = usize::MIN;
            self.min = usize::MAX;
        } else {
            self.min = self.satisfactions[0].get_low();
        }

        self.satisfactions.is_empty()
    }

    fn has_stashed_data(self: &mut Self) -> bool { !self.stash.is_empty() }
}



fn insert_into_alpha_satisfaction(sats: &mut AntiSatisfactionSequenceAlphaData, ranges: Vec<TransmissionRange>) -> Vec<TransmissionRange> {
    insert_inner(&mut sats.satisfactions, &mut sats.min, &mut sats.max, ranges)
}

fn insert_into_alpha_stashed(stash: &mut AntiSatisfactionSequenceAlphaData, ranges: Vec<TransmissionRange>) {
    let _ = insert_inner(&mut stash.stash, &mut 0, &mut 0, ranges);
}

fn split_stash_at(sats: &mut Vec<SatsIntervals>, inclusive_cut_off: usize) -> Vec<SatsIntervals> {
    let mut below = Vec::new();
    loop {
        if let Some(sats_interval) = sats.get(0usize) {
            if inclusive_cut_off < sats_interval.get_low() { break } else if sats_interval.get_up() < inclusive_cut_off {
                below.push(sats.remove(0));
            } else {
                // inside
                if sats_interval.is_literal() {
                    below.push(sats.remove(0));
                } else {
                    sats[0] = sats_interval.set_low(inclusive_cut_off+1);
                }
                break
            }
        } else { break }
    }

    below
}

fn split_ranges_at(ranges: Vec<TransmissionRange>, inclusive_cut_off: usize) -> (Vec<TransmissionRange>, Vec<TransmissionRange>) {
    let mut ranges = ranges;
    let mut below = Vec::new();
    loop {
        if let Some(range) = ranges.get(0usize) {
            if inclusive_cut_off < range.start() { break } else if range.end() < inclusive_cut_off {
                below.push(ranges.remove(0));
            } else {
                // inside
                if range.clone().is_single() {
                    below.push(ranges.remove(0));
                } else {
                    let new_low = inclusive_cut_off+1;
                    let new_up = range.end();
                    let res = if new_low == new_up { Single(new_low) } else { Multiple((new_low, new_up)) };
                    ranges[0] = res;
                }
                break
            }
        } else { break }
    }

    (below, ranges)
}

