use crate::operators::data_structures::overlap_free_partial_sequences::partial_sequence::PartialSequence;
use crate::operators::data_structures::overlap_free_partial_sequences::types::{
    FutureSat0, FutureSatA,
};
use crate::types::Intervals;
use crate::types::Intervals::{Interval, Literal};

pub fn insert_beta_relevant_sequence(beta_alpha: &PartialSequence, tp: usize) -> Intervals {
    match beta_alpha.get_seq_prefix(tp) {
        None => Literal(tp),
        Some(intervals) => match intervals {
            Literal(a) => {
                if a == tp {
                    Literal(tp)
                } else {
                    if a + 1 == tp {
                        Interval(a, tp)
                    } else {
                        Literal(tp)
                    }
                }
            }
            Interval(a, b) => {
                if tp == b || (b + 1) == tp {
                    Interval(a, tp)
                } else {
                    Literal(tp)
                }
            }
        },
    }
}

pub fn init_sat_0(tp: usize, seq: usize, lowest_out: usize, highest_out: usize) -> FutureSat0 {
    FutureSat0 {
        tp,
        seq,
        lowest_out,
        highest_out,
    }
}

pub fn init_sat_a(tp: usize, seq: usize, lowest_out: usize, highest_out: usize) -> FutureSatA {
    FutureSatA {
        prev_tp: tp,
        current_tp: tp,
        seq,
        lowest_out,
        highest_out,
    }
}
