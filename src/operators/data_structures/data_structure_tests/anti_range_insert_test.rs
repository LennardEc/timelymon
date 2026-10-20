//! `AntiPartialSequence::insert_range` against inserting the same alphas one
//! by one, upwards (`insert`), on every state that a NOT SINCE or NOT UNTIL
//! key reaches in a few steps on 0..=12: fresh, after inserts, after the
//! clean-ups `clean_up`, `trim_dead` and `forget_alpha_through`, cut before
//! its first insert, and with a watermark below its first run. Every range on
//! 0..=12 goes in on each, and the two sequences must agree field by field.
#![cfg(test)]

use crate::operators::data_structures::overlap_free_partial_sequences::anti_partial_sequence::{
    AntiPartialSequence, AntiSatisfactionDs,
};
use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};
use std::collections::BTreeSet;

const TOP: usize = 12;

/// One of the steps a key takes on its alphas, and its name.
fn step(seq: &mut AntiPartialSequence, rng: &mut StdRng) -> String {
    match rng.random_range(0..10) {
        0..=4 => {
            let tp = rng.random_range(0..=TOP);
            seq.insert(tp);
            format!("insert {tp}")
        }
        5 | 6 => {
            let x = rng.random_range(0..=TOP);
            seq.clean_up(x);
            format!("clean_up {x}")
        }
        7 | 8 => {
            let (oldest, cut) = (rng.random_range(0..=TOP + 1), rng.random_range(0..=TOP));
            seq.trim_dead(oldest, cut);
            format!("trim_dead {oldest} {cut}")
        }
        _ => {
            let x = rng.random_range(0..=TOP);
            seq.forget_alpha_through(x);
            format!("forget_alpha_through {x}")
        }
    }
}

#[test]
fn a_range_of_alphas_goes_in_as_its_alphas_one_by_one() {
    let mut seen: BTreeSet<String> = BTreeSet::new();
    let mut states: Vec<(AntiPartialSequence, Vec<String>)> = Vec::new();
    for seed in 0..40_000u64 {
        let mut rng = StdRng::seed_from_u64(seed);
        let mut seq = AntiPartialSequence::empty();
        let log: Vec<String> = (0..rng.random_range(0..5)).map(|_| step(&mut seq, &mut rng)).collect();
        if seen.insert(format!("{seq:?}")) {
            states.push((seq, log));
        }
    }
    let (mut watermarked, mut cut_before_started) = (0, 0);
    for (start, log) in &states {
        watermarked += usize::from(start.first_run_orig_low.is_some());
        cut_before_started += usize::from(!start.init && !start.holds_no_alpha());
        for lo in 0..=TOP {
            for hi in lo..=TOP {
                let mut by_point = start.clone();
                (lo..=hi).for_each(|tp| by_point.insert(tp));
                let mut by_range = start.clone();
                by_range.insert_range(lo, hi);
                assert_eq!(by_range, by_point, "{lo}..={hi} after {log:?} from {start:?}");
            }
        }
    }
    assert!(
        states.len() > 1000 && watermarked > 50 && cut_before_started > 5,
        "{} states, {watermarked} with a watermark, {cut_before_started} cut before they started",
        states.len()
    );
}
