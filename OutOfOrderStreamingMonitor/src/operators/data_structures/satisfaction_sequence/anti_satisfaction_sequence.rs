use crate::operators::data_structures::satisfaction_sequence::satisfaction_sequence::{find_join_index, JoinPlacing};
use crate::operators::data_structures::satisfaction_sequence::shared_functions::insert_inner;
use crate::operators::data_structures::satisfaction_sequence::types::{BetaFrontierInfo, SatsIntervals};
use crate::operators::data_structures::satisfaction_sequence::types::BetaFrontierInfo::{AllElapsed, ElapsedUpTo};
use crate::operators::data_structures::satisfaction_sequence::types::SatsIntervals::{Interval, Literal};
use crate::operators::data_structures::shared_functionalities::to_clean_up_or_not_to_clean_up;
use crate::operators::data_structures::types::CleanUp;
use crate::types::{TransmissionRange};
use crate::types::TransmissionRange::{Multiple, Single};

#[derive(Debug)]
pub struct AntiSatisfactionSequenceAlphaData {
    satisfactions: Vec<SatsIntervals>,
    stash: Vec<SatsIntervals>,
    min: usize,
    max: usize,
    processed_until: usize
}

pub trait AntiSatisfactionSequenceAlpha {
    fn insert_alpha(self: &mut Self, ranges: Vec<TransmissionRange>, beta_frontier: BetaFrontierInfo) -> Vec<TransmissionRange>;
    fn unpark_stashed_alphas(self: &mut Self, beta_frontier: BetaFrontierInfo) -> Vec<TransmissionRange>;
    fn contains_time_point(self: &mut Self, to_find: usize) -> bool;
    fn clean_up_to(self: &mut Self, inclusive_cut_off: usize) -> CleanUp;
    fn has_stashed_data(self: &mut Self) -> bool;
}

impl AntiSatisfactionSequenceAlpha for AntiSatisfactionSequenceAlphaData {
    fn insert_alpha(self: &mut Self, ranges: Vec<TransmissionRange>, beta_frontier: BetaFrontierInfo) -> Vec<TransmissionRange> {
        match beta_frontier {
            AllElapsed => {
                //println!("All elapsed");
                let mut res = self.unpark_stashed_alphas(AllElapsed);
                res.append(&mut insert_into_alpha_satisfaction(self, ranges));
                res
            }
            BetaFrontierInfo::NoneElapsed => {
                //println!("None elapsed");
                insert_into_alpha_stashed(self, ranges);
                vec![]
            }
            ElapsedUpTo(tp) => {
                //println!("Elapsed upto {tp}");
                let mut res = if self.processed_until < tp {
                    self.processed_until = tp;
                    self.unpark_stashed_alphas(ElapsedUpTo(tp))
                } else { vec![] };
                let (new_sats, new_stash) = split_ranges_at(ranges, tp);
                //println!("New sats {:?}      New stash {:?}", new_sats, new_stash);
                insert_into_alpha_stashed(self, new_stash);
                res.append(&mut insert_into_alpha_satisfaction(self, new_sats));
                res
            }
        }
    }

    fn unpark_stashed_alphas(self: &mut Self, beta_frontier: BetaFrontierInfo) -> Vec<TransmissionRange> {
        // unpark_inner    that returns SatsInterval
        //println!("  Beta frontier {:?}", beta_frontier);
        let tmp_res = match beta_frontier {
            AllElapsed => { self.stash.drain(..).collect() }
            ElapsedUpTo(tp) => { split_stash_at(&mut self.stash, tp) }
            _ => { vec![] }
        };

        if tmp_res.is_empty() { return vec![] }
        //println!("UNPARK");
        //println!("  tmp_res {:?}", tmp_res);
        let ranges = tmp_res.iter()
            .map(|x| x.intervals_to_transmission_ranges())
            .collect::<Vec<TransmissionRange>>();

        //println!("Insert into stash {:?}", ranges);
        let x = insert_from_stash(self, ranges);
        //println!("  x {:?}", x);
        x
    }

    fn contains_time_point(self: &mut Self, to_find: usize) -> bool {
        if to_find < self.min || to_find > self.max { false } else {
            match find_join_index(&self.satisfactions, Literal(to_find)) {
                JoinPlacing::Identical | JoinPlacing::Overlap(_) => { true }
                JoinPlacing::Ignore => { false }
            }
        }
    }

    fn clean_up_to(self: &mut Self, inclusive_cut_off: usize) -> CleanUp {
        if to_clean_up_or_not_to_clean_up(Some(self.min), Some(self.max), inclusive_cut_off, self.satisfactions.len()) { return CleanUp::Keep }

        let mut opt_up: Option<usize> = None;
        let mut index = 0usize;
        loop {
            if let Some(elem) = self.satisfactions.get(index) {
                if inclusive_cut_off < elem.get_low() { break } else {
                    if elem.get_up() < inclusive_cut_off {
                        opt_up = Some(index);
                    } else {
                        if elem.get_low() > inclusive_cut_off { break } else {
                            if elem.is_literal() {
                                opt_up = Some(index);
                                break
                            } else {
                                if inclusive_cut_off+1 <= elem.get_up() {
                                    self.satisfactions[index] = elem.set_low(inclusive_cut_off+1);
                                } else {
                                    opt_up = Some(index);
                                }
                                break
                            }
                        }
                    }
                }
            } else { break }
            if index < self.satisfactions.len() { index += 1usize } else { break }
        }

        if let Some(up) = opt_up {
            if up+1 == self.satisfactions.len() {
                CleanUp::CleanUp
            } else {
                let _ = self.satisfactions.drain(0..=up);
                self.min = self.satisfactions[0].get_low();
                CleanUp::Keep
            }
        } else {
            CleanUp::Keep
        }
    }

    fn has_stashed_data(self: &mut Self) -> bool { !self.stash.is_empty() }
}


fn insert_from_stash(alpha: &mut AntiSatisfactionSequenceAlphaData, ranges: Vec<TransmissionRange>) -> Vec<TransmissionRange> {
    insert_into_alpha_satisfaction(alpha, ranges)
}


pub fn init_anti_satisfaction_sequence_alpha() -> Box<dyn AntiSatisfactionSequenceAlpha> {
    Box::new(AntiSatisfactionSequenceAlphaData {
        satisfactions: vec![],
        stash: vec![],
        min: 0,
        max: 0,
        processed_until: 0,
    })
}



#[derive(Debug)]
pub struct AntiSatisfactionSequenceBetaData {
    satisfactions: Vec<SatsIntervals>,
    min: usize,
    max: usize
}


pub trait AntiSatisfactionSequenceBeta {
    fn insert_beta(self: &mut Self, ranges: Vec<TransmissionRange>);
    fn anti_join(self: &mut Self, alphas: Vec<TransmissionRange>) -> Vec<TransmissionRange>;
    fn clean_up_to(self: &mut Self, inclusive_cut_off: usize) -> CleanUp;
}

impl AntiSatisfactionSequenceBeta for AntiSatisfactionSequenceBetaData {
    fn insert_beta(self: &mut Self, ranges: Vec<TransmissionRange>) {
        let _ = insert_inner(&mut self.satisfactions, &mut self.min, &mut self.max, ranges);
    }

    fn anti_join(self: &mut Self, alphas: Vec<TransmissionRange>) -> Vec<TransmissionRange> {
        insert_inner(&mut self.satisfactions.clone(), &mut 0, &mut 0, alphas)
    }

    fn clean_up_to(self: &mut Self, inclusive_cut_off: usize) -> CleanUp {
        if to_clean_up_or_not_to_clean_up(Some(self.min), Some(self.max), inclusive_cut_off, self.satisfactions.len()) { return CleanUp::Keep }

        let mut opt_up: Option<usize> = None;
        let mut index = 0usize;
        loop {
            if let Some(elem) = self.satisfactions.get(index) {
                if inclusive_cut_off < elem.get_low() { break } else {
                    if elem.get_up() < inclusive_cut_off {
                        opt_up = Some(index);
                    } else {
                        if elem.get_low() > inclusive_cut_off { break } else {
                            if elem.is_literal() {
                                opt_up = Some(index);
                                break
                            } else {
                                if inclusive_cut_off+1 <= elem.get_up() {
                                    self.satisfactions[index] = elem.set_low(inclusive_cut_off+1);
                                } else {
                                    opt_up = Some(index);
                                }
                                break
                            }
                        }
                    }
                }
            } else { break }
            if index < self.satisfactions.len() { index += 1usize } else { break }
        }

        if let Some(up) = opt_up {
            if up+1 == self.satisfactions.len() {
                CleanUp::CleanUp
            } else {
                let _ = self.satisfactions.drain(0..=up);
                self.min = self.satisfactions[0].get_low();
                CleanUp::Keep
            }
        } else {
            CleanUp::Keep
        }
    }
}

pub fn init_anti_satisfaction_sequence_beta() -> Box<dyn AntiSatisfactionSequenceBeta> {
    Box::new(AntiSatisfactionSequenceBetaData {
        satisfactions: vec![],
        min: 0,
        max: 0,
    })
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
                } else if inclusive_cut_off == sats_interval.get_up() {
                    below.push(sats.remove(0));
                } else {
                    let prev_low = sats_interval.get_low();
                    if prev_low == inclusive_cut_off {
                        below.push(Literal(inclusive_cut_off))
                    } else {
                        below.push(Interval(prev_low, inclusive_cut_off))
                    }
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
            if inclusive_cut_off < range.start() { break } else if range.end() <= inclusive_cut_off {
                below.push(ranges.remove(0));
            } else {
                // inside
                if range.clone().is_single() {
                    below.push(ranges.remove(0));
                } else {
                    let new_low = inclusive_cut_off+1;
                    let new_up = range.end();
                    let res = if new_low == new_up { Single(new_low) } else { Multiple(new_low, new_up) };
                    ranges[0] = res;
                }
                break
            }
        } else { break }
    }

    (below, ranges)
}