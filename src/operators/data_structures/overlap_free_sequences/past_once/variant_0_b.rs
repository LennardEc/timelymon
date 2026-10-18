use std::ops::Range;
use crate::operators::data_structures::observation_sequence::{ObservationSequence, TimeSeq};
use crate::operators::data_structures::observation_sequence::InfinityIntervalsReturn::{Interval, Literal};
use crate::operators::data_structures::observation_sequence::TimeMode::Past;
use crate::operators::data_structures::overlap_free_sequences::past_once::overlap_free_sequence::{BetaSatisfaction0, OverlapFreeSequencesPast};
use crate::operators::data_structures::overlap_free_sequences::past_once::shared_functionalities::{
    once_handle_pred_succ_generic, once_insert_handle_pred_generic, run_band,
};
use crate::operators::data_structures::runs::record::{neighbours, Band};
use crate::operators::data_structures::overlap_free_sequences::shared_logic::compress_updates_0b;
use crate::operators::data_structures::overlap_free_sequences::types::{PastSat0};
use crate::operators::data_structures::shared_functionalities::{max_tp, min_tp, overlaps_or_adjacent, remove_loop_past_generic};
use crate::timeunits::TimeInterval;

pub fn insert_variant_0_b(
    betas: &mut BetaSatisfaction0,
    tp: usize,
    time_interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
) -> Vec<Range<usize>> {
    let tmp_sats = process_data_once_0_b(tp, time_interval, obs_seq);
    betas.min_tp = min_tp(betas.min_tp, tmp_sats.start);
    betas.max_tp = max_tp(betas.max_tp, tmp_sats.end);
    once_insert_0_b(betas, tp, tmp_sats.start, tmp_sats.end)
}

fn process_data_once_0_b(
    tp: usize,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
) -> Range<usize> {
    match handle_once_time_0_b(tp, obs_seq, interval) {
        Some(b) => tp..b,
        None => tp..tp,
    }
}

pub fn update_variant_0_b(
    betas: &mut BetaSatisfaction0,
    time_interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    relevant_tp: Range<usize>,
) -> Vec<Range<usize>> {
    if let Some(span) = run_band(
        relevant_tp.start,
        relevant_tp.end,
        &betas.satisfactions,
        Band::Key,
        betas.min_tp,
        betas.max_tp,
    ) {
        process_time_once_0_b(betas, time_interval, obs_seq, span)
    } else {
        vec![]
    }
}

fn once_insert_0_b_handle_succ(
    betas: &mut BetaSatisfaction0,
    lowest: usize,
    highest: usize,
    index: usize,
) -> Vec<Range<usize>> {
    let mut ranges = Vec::new();
    let mut succ = betas.satisfactions.get(index).unwrap().clone();

    if lowest < succ.lowest {
        ranges.push(lowest..succ.lowest);
        succ.lowest = lowest;
    }

    for next_succ in remove_loop_past_generic(&mut betas.satisfactions, index + 1, highest).0 {
        ranges.push(succ.highest + 1..next_succ.lowest);
        succ.tp = next_succ.tp;
        succ.highest = next_succ.highest;
    }

    if succ.highest < highest {
        ranges.push(succ.highest + 1..highest + 1);
        succ.highest = highest;
    }

    betas.satisfactions[index] = succ;
    ranges
}

fn once_insert_0_b(
    betas: &mut BetaSatisfaction0,
    tp: usize,
    lowest: usize,
    highest: usize,
) -> Vec<Range<usize>> {
    let (opt_pred, opt_succ) = neighbours(&betas.satisfactions, tp);
    let pred_overlap = opt_pred.map_or(false, |pred_idx| {
        overlaps_or_adjacent(betas.satisfactions[pred_idx].highest, lowest)
    });

    let succ_overlap = opt_succ.map_or(false, |succ_idx| {
        overlaps_or_adjacent(highest, betas.satisfactions[succ_idx].lowest)
    });

    if !pred_overlap && !succ_overlap {
        let index = if betas.satisfactions.is_empty() {
            0
        } else {
            opt_succ.unwrap_or_else(|| opt_pred.unwrap() + 1)
        };
        betas
            .satisfactions
            .insert(index, PastSat0::new((tp, lowest, highest)));
        vec![lowest..highest + 1]
    } else if pred_overlap && !succ_overlap {
        once_insert_handle_pred_generic(&mut betas.satisfactions, tp, highest, opt_pred.unwrap())
    } else if !pred_overlap && succ_overlap {
        once_insert_0_b_handle_succ(betas, lowest, highest, opt_succ.unwrap())
    } else {
        once_handle_pred_succ_generic(&mut betas.satisfactions, highest, opt_pred.unwrap(), opt_succ.unwrap())
    }
}

fn process_time_once_0_b(
    betas: &mut BetaSatisfaction0,
    time_interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    range: Range<usize>,
) -> Vec<Range<usize>> {
    let mut pending_updates_raw = Vec::new();
    for index in range {
        if let Some(new_upper) =
            handle_once_time_0_b(betas.satisfactions[index].tp, obs_seq, time_interval)
        {
            pending_updates_raw.push((index, new_upper));
        }
    }

    if pending_updates_raw.is_empty() {
        return vec![];
    }
    betas.set_max_tp(pending_updates_raw.last().unwrap().1);
    let (pending_updates, mut decompression_results) =
        compress_updates_0b(pending_updates_raw, &mut betas.satisfactions);

    if pending_updates.is_empty() {
        return decompression_results;
    }

    let number_of_updates = pending_updates.len() - 1;
    let mut update_counter = 0;

    // pending updates are consecutive
    let mut off_set = 0usize;
    let mut results = Vec::new();

    while number_of_updates >= update_counter {
        let (beta_index, new_highest) = pending_updates[update_counter];
        let adjusted_beta_index = beta_index.saturating_sub(off_set);

        let (remove_stack, new_off_set, new_update_counter) = remove_loop_past_generic(
            &mut betas.satisfactions,
            adjusted_beta_index + 1,
            new_highest,
        );
        off_set += new_off_set;
        update_counter += new_update_counter;

        let new_beta = &mut betas.satisfactions[adjusted_beta_index];
        if remove_stack.is_empty() {
            update_counter += 1
        }

        for next_succ in remove_stack {
            results.push(new_beta.highest + 1..next_succ.lowest);
            new_beta.tp = next_succ.tp;
            new_beta.highest = next_succ.highest;
        }

        if new_beta.highest < new_highest {
            results.push(new_beta.highest + 1..new_highest + 1);
            new_beta.highest = new_highest;
        }
    }

    results.append(&mut decompression_results);
    results
}

fn handle_once_time_0_b(
    beta_tp: usize,
    obs_seq: &mut ObservationSequence,
    interval: TimeInterval,
) -> Option<usize> {
    let (low_ts, up_ts) = obs_seq.new_associated_interval_tp(beta_tp)?;
    match obs_seq.associated_interval_ts_exact(
        up_ts + interval.get_start(),
        low_ts + interval.get_raw_end(),
        Past,
    ) {
        Literal(b) | Interval(_, b) => Some(b),
        _ => None,
    }
}

#[cfg(test)]
mod test {
    use super::{insert_variant_0_b, update_variant_0_b};
    use crate::operators::data_structures::observation_sequence::{
        ObservationSequence, TimeSeq,
    };
    use crate::operators::data_structures::overlap_free_sequences::past_once::overlap_free_sequence::BetaSatisfaction0;
    use crate::operators::past_temporal::past_shared_functionalities::once_relevant_range_0_b;
    use crate::timeunits::{TimeInterval, TS};
    use std::collections::BTreeSet;

    fn empty_betas(interval: TimeInterval) -> BetaSatisfaction0 {
        BetaSatisfaction0 {
            satisfactions: Vec::new(),
            min_tp: None,
            max_tp: None,
            interval,
        }
    }

    /// One time event, exactly as `once_finite` drives it.
    fn time_event(
        betas: &mut BetaSatisfaction0,
        obs_seq: &mut ObservationSequence,
        interval: TimeInterval,
        tp: usize,
        ts: usize,
    ) -> Vec<std::ops::Range<usize>> {
        obs_seq.insert(tp, ts);
        let a = interval.get_start();
        let b = interval.get_raw_end();
        let lower = if a > ts { None } else { Some(ts - a) };
        let upper = if b > ts { None } else { Some(ts - b) };
        match once_relevant_range_0_b(lower, upper, obs_seq, tp) {
            Some(r) => update_variant_0_b(betas, interval, obs_seq, r),
            None => vec![],
        }
    }

    fn covered(ranges: &[std::ops::Range<usize>]) -> BTreeSet<usize> {
        ranges.iter().flat_map(|r| r.clone()).collect()
    }

    /// Alphas that land BEFORE their time events, then two of their runs merge.
    ///
    /// This is the >1-worker arrival order: the alpha stream and the broadcast
    /// time stream are separate edges, so a worker can see both alphas before
    /// any time event. Both then fall back to the `tp..tp` "reach unknown yet"
    /// shape, and the time events have to grow them afterwards.
    ///
    /// tps 33 / 36 / 38 at ts == tp with ONCE [0,3]: the tp-33 run reaches 36
    /// and merges with the tp-36 run, and the merged run must keep tp 36 so
    /// that the tp-38 time event (relevant window 36..39) still selects it and
    /// extends it to 38. Collapsing the merged run onto tp 33 hides it from
    /// that window and strands tps 37 and 38.
    #[test]
    fn merged_run_keeps_latest_tp_and_still_extends() {
        let interval = TimeInterval::new(0, TS::new(3));
        let mut obs = ObservationSequence::init();
        let mut betas = empty_betas(interval);
        let mut out = Vec::new();

        // Phase 1: both alphas arrive with an empty observation sequence.
        out.extend(insert_variant_0_b(&mut betas, 33, interval, &mut obs));
        out.extend(insert_variant_0_b(&mut betas, 36, interval, &mut obs));

        // Phase 2: the time events catch up.
        for tp in [33usize, 36, 38] {
            out.extend(time_event(&mut betas, &mut obs, interval, tp, tp));
        }

        assert_eq!(
            (33..=38).collect::<BTreeSet<usize>>(),
            covered(&out),
            "alpha-before-time arrival must still emit the full ONCE [0,3] reach"
        );
        assert_eq!(
            1,
            betas.satisfactions.len(),
            "the two runs must have merged into one"
        );
        assert_eq!(
            36, betas.satisfactions[0].tp,
            "a merged past-ONCE run must keep the LATEST source tp"
        );
    }

    /// Same reach, time events first: the order that single-worker input
    /// happens to produce. Pins that the fix did not move this baseline.
    #[test]
    fn time_before_alpha_is_unchanged() {
        let interval = TimeInterval::new(0, TS::new(3));
        let mut obs = ObservationSequence::init();
        let mut betas = empty_betas(interval);
        let mut out = Vec::new();

        for tp in [33usize, 36, 38] {
            out.extend(time_event(&mut betas, &mut obs, interval, tp, tp));
            if tp == 33 || tp == 36 {
                out.extend(insert_variant_0_b(&mut betas, tp, interval, &mut obs));
            }
        }

        assert_eq!((33..=38).collect::<BTreeSet<usize>>(), covered(&out));
    }

    /// Three runs collapsing at once: `compress_updates_0b` drains a whole
    /// group, so the survivor must end up at the group's maximum tp, not at
    /// the first drained one.
    #[test]
    fn multi_run_merge_keeps_group_maximum_tp() {
        let interval = TimeInterval::new(0, TS::new(3));
        let mut obs = ObservationSequence::init();
        let mut betas = empty_betas(interval);
        let mut out = Vec::new();

        for tp in [10usize, 12, 14] {
            out.extend(insert_variant_0_b(&mut betas, tp, interval, &mut obs));
        }
        for (tp, ts) in [(10usize, 10usize), (12, 12), (14, 14), (17, 17)] {
            out.extend(time_event(&mut betas, &mut obs, interval, tp, ts));
        }

        assert_eq!((10..=17).collect::<BTreeSet<usize>>(), covered(&out));
        assert_eq!(1, betas.satisfactions.len());
        assert_eq!(14, betas.satisfactions[0].tp);
    }

    /// The runs stay well-formed (the check that ends every operation) on
    /// 3,000 seeded scripts: up to 14 time points with timestamps that step
    /// by 0..=2, each a beta with probability one half, timestamps and betas
    /// arriving in a random order, and a clean-up below every
    /// time point whose timestamp and betas, and those of every earlier one,
    /// have all arrived.
    #[test]
    fn seeded_arrivals_keep_the_runs_well_formed() {
        use crate::operators::data_structures::overlap_free_sequences::past_once::overlap_free_sequence::OverlapFreeSequencesPast;
        use crate::operators::test_infrastructure::test_seeds;
        use crate::tools::seed::DerivedSeed;
        use rand::RngExt;

        let seeds = test_seeds!();
        let mut rng = DerivedSeed::new(seeds.base()).label(seeds.test()).rng();
        let (mut emitted, mut most_runs) = (0, 0);
        for _ in 0..3_000 {
            let interval = TimeInterval::new(0, TS::new(rng.random_range(0..=4usize)));
            let n = rng.random_range(2..=14usize);
            let mut ts = 0;
            let stamps: Vec<usize> = (0..n).map(|_| { ts += rng.random_range(0..=2usize); ts }).collect();
            // (key, tp, is_time), in the order of a key drawn for each: the
            // timestamps out of order too, a beta before or after its own
            let mut events: Vec<(usize, usize, bool)> = Vec::new();
            for tp in 0..n {
                events.push((rng.random_range(0..4 * n), tp, true));
                if rng.random_range(0..2) == 0 {
                    events.push((rng.random_range(0..4 * n), tp, false));
                }
            }
            events.sort();
            let betas_left = |done: &[(usize, usize, bool)], tp: usize| {
                events.iter().any(|e| !e.2 && e.1 <= tp && !done.contains(e))
            };
            let mut runs = empty_betas(interval);
            let mut obs = ObservationSequence::init();
            for (i, &(_, tp, is_time)) in events.iter().enumerate() {
                let out = if is_time {
                    time_event_via_trait(&mut runs, &mut obs, interval, tp, stamps[tp])
                } else {
                    runs.insert_beta(tp, &mut obs)
                };
                emitted += covered(&out).len();
                most_runs = most_runs.max(runs.satisfactions.len());
                let done = &events[..=i];
                let timed = (0..n).take_while(|&t| done.iter().any(|e| e.2 && e.1 == t)).last();
                if let Some(f) = timed.filter(|&f| !betas_left(done, f)) {
                    if rng.random_range(0..4) == 0 {
                        runs.clean_below(f, &mut obs);
                    }
                }
            }
        }
        // not vacuous: the scripts emit and keep several runs apart
        assert!(emitted > 10_000 && most_runs >= 4, "{emitted} positions, at most {most_runs} runs");
    }

    /// `time_event`, through the trait (whose operations end with the check).
    fn time_event_via_trait(
        betas: &mut BetaSatisfaction0,
        obs_seq: &mut ObservationSequence,
        interval: TimeInterval,
        tp: usize,
        ts: usize,
    ) -> Vec<std::ops::Range<usize>> {
        use crate::operators::data_structures::overlap_free_sequences::past_once::overlap_free_sequence::OverlapFreeSequencesPast;
        obs_seq.insert(tp, ts);
        let a = interval.get_start();
        let b = interval.get_raw_end();
        let lower = if a > ts { None } else { Some(ts - a) };
        let upper = if b > ts { None } else { Some(ts - b) };
        match once_relevant_range_0_b(lower, upper, obs_seq, tp) {
            Some(r) => betas.update(obs_seq, r),
            None => vec![],
        }
    }
}
