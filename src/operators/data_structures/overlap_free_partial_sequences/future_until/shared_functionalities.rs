use crate::operators::data_structures::overlap_free_partial_sequences::partial_sequence::PartialSequence;
use crate::operators::data_structures::overlap_free_partial_sequences::types::{FutureSat0, FutureSatA};
use crate::types::Intervals;
use crate::types::Intervals::{Interval, Literal};

pub fn insert_beta_relevant_sequence(beta_alpha: &PartialSequence, tp: usize) -> Intervals {
    match beta_alpha.get_seq_prefix(tp) {
        None => Literal(tp),
        Some(intervals) => match intervals {
            Literal(a) => {
                if a == tp { Literal(tp) } else {
                    if a+1 == tp { Interval(a, tp) } else { Literal(tp) }
                }
            }
            Interval(a, b) => {
                if tp == b || (b+1) == tp { Interval(a, tp) } else { Literal(tp) }
            }
        }
    }
}



pub fn init_sat_0(tp: usize, lowest_seq: usize, lowest_out: usize, highest_seq: usize, highest_out: usize) -> FutureSat0 {
    FutureSat0 { tp, lowest_seq, lowest_out, highest_seq, highest_out, init: true}
}

pub fn init_sat_a(tp: usize, lowest_seq: usize, lowest_out: usize, highest_seq: usize, highest_out: usize, init: bool) -> FutureSatA {
    FutureSatA { prev_tp: tp, current_tp: tp, lowest_seq, lowest_out, highest_seq, highest_out, init,}
}
