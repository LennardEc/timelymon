use std::ops::Range;
use crate::operators::data_structures::observation_sequence::{InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::data_structures::observation_sequence::InfinityIntervalsReturn::{Interval, Literal};
use crate::operators::data_structures::observation_sequence::TimeMode::Future;
use crate::operators::data_structures::overlap_free_sequences::future_eventually::overlap_free_sequence::BetaSatisfaction0;
use crate::operators::data_structures::overlap_free_sequences::past_once::shared_functionalities::run_band;
use crate::operators::data_structures::runs::fold::{fold_grouped, insert_run, Pending};
use crate::operators::data_structures::runs::record::Band;
use crate::operators::data_structures::runs::rules::Eventually;
use crate::operators::data_structures::overlap_free_sequences::types::FutureSat0;
use crate::operators::data_structures::shared_functionalities::{max_tp, min_tp};
use crate::timeunits::TimeInterval;

pub fn insert_variant_0_b(
    betas: &mut BetaSatisfaction0,
    tp: usize,
    time_interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
) -> Vec<Range<usize>> {
    let tmp_sats = process_data_eventually_0_b(tp, time_interval, obs_seq);
    betas.min_tp = min_tp(betas.min_tp, tmp_sats.start);
    betas.max_tp = max_tp(betas.max_tp, tp);
    insert_run::<_, Eventually>(&mut betas.satisfactions, FutureSat0::new((tp, tmp_sats.start, tmp_sats.end)))
}

fn process_data_eventually_0_b(
    tp: usize,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
) -> Range<usize> {
    match handle_eventually_time_0_b(tp, obs_seq, interval) {
        Some(a) => a..tp,
        None => tp..tp,
    }
}

pub fn update_variant_0_b(
    betas: &mut BetaSatisfaction0,
    time_interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    relevant_tp: Range<usize>,
) -> Vec<Range<usize>> {
    match run_band(
        relevant_tp.start,
        relevant_tp.end,
        &betas.satisfactions,
        Band::Key,
        betas.min_tp,
        betas.max_tp,
    ) {
        Some(span) => process_time_eventually_0_b(betas, time_interval, obs_seq, span),
        None => vec![],
    }
}

fn process_time_eventually_0_b(
    betas: &mut BetaSatisfaction0,
    time_interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    range: Range<usize>,
) -> Vec<Range<usize>> {
    let mut pending = Vec::new();
    for index in range {
        if let Some(new_lower) =
            handle_eventually_time_0_b(betas.satisfactions[index].tp, obs_seq, time_interval)
        {
            pending.push(Pending::down(index, new_lower));
        }
    }

    let Some(&Pending { lowest: Some(first_lower), .. }) = pending.first() else {
        return vec![];
    };
    betas.min_tp = min_tp(betas.min_tp, first_lower);
    fold_grouped::<_, Eventually>(&mut betas.satisfactions, &pending)
}

fn handle_eventually_time_0_b(
    beta_tp: usize,
    obs_seq: &mut ObservationSequence,
    interval: TimeInterval,
) -> Option<usize> {
    let (low_ts, up_ts) = obs_seq.new_associated_interval_tp(beta_tp)?;
    let up_low = up_ts.saturating_sub(interval.get_raw_end());
    // Zero-width escape hatch (mirrors future_until variant_0_b): when the
    // timestamp is exact and the window collapses (EVENTUALLY[0,0], or the
    // subtraction saturated at ts 0), equal-timestamp positions below the
    // beta are still valid outputs; fall through to the exact-ts query.
    // Some(beta_tp) (no downward extension) is only the right answer while
    // the timestamp is unresolved (low_ts < up_ts).
    if up_low >= low_ts && up_ts != low_ts {
        return Some(beta_tp);
    }
    match obs_seq.associated_interval_ts_exact(up_low, up_ts, Future) {
        Literal(a) | Interval(a, _) => Some(a),
        InfinityIntervalsReturn::Empty => None,
    }
}

#[cfg(test)]
mod test {
    use super::handle_eventually_time_0_b;
    use crate::operators::data_structures::observation_sequence::InfinityIntervals::{InfInterval, Interval, Literal};
    use crate::operators::data_structures::observation_sequence::ObservationSequence;
    use crate::timeunits::{TimeInterval, TS};

    // Sibling of the NegUntil 0_b zero-width hatch (2026-07-16): resolved
    // collapse must fall through to the exact-ts query, not short-circuit.
    #[test]
    fn eventually_saturated_ts0_extends_down() {
        let mut obs = ObservationSequence::from_flat(vec![
            Literal(0, 0), Literal(1, 0), Literal(2, 0), InfInterval(3, 0),
        ]);
        let interval = TimeInterval::new(0, TS::new(7));
        assert_eq!(Some(0), handle_eventually_time_0_b(2, &mut obs, interval));
    }

    #[test]
    fn eventually_zero_zero_extends_down() {
        let mut obs = ObservationSequence::from_flat(vec![
            Literal(0, 5), Literal(1, 5), Literal(2, 5), InfInterval(3, 5),
        ]);
        let interval = TimeInterval::new(0, TS::new(0));
        assert_eq!(Some(0), handle_eventually_time_0_b(2, &mut obs, interval));
    }

    // Unresolved timestamp keeps the conservative no-extension answer.
    #[test]
    fn eventually_unresolved_keeps_conservative_answer() {
        let mut obs = ObservationSequence::from_flat(vec![
            Literal(0, 0), Interval(1, 2, 0, 3), Literal(3, 3), InfInterval(4, 3),
        ]);
        let interval = TimeInterval::new(0, TS::new(7));
        assert_eq!(Some(2), handle_eventually_time_0_b(2, &mut obs, interval));
    }

    /// The runs stay well-formed on 3,000 seeded scripts: up to 14 time
    /// points with timestamps that step by 0..=2 and arrive in order, each a
    /// beta with probability one half, every beta arriving before or after its
    /// time point's timestamp. (The structure does not check itself yet, see
    /// its `CheckedRuns`; the test checks after every operation.)
    #[test]
    fn seeded_arrivals_keep_the_runs_well_formed() {
        use crate::operators::data_structures::overlap_free_sequences::future_eventually::overlap_free_sequence::{
            BetaSatisfaction0, OverlapFreeSequencesFuture,
        };
        use crate::operators::data_structures::observation_sequence::TimeSeq;
        use crate::operators::data_structures::runs::record::{check_runs, Stretch};
        use crate::operators::future_temporal::future_shared_functionalities::eventually_relevant_range_0_b;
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
            // (key, tp, is_time), in the order of a key drawn for each beta,
            // around the timestamps, which arrive in order: a beta that arrives
            // before its own timestamp but after a later one still builds a run
            // whose outputs start above it, which the check rejects
            let mut events: Vec<(usize, usize, bool)> = (0..n).map(|tp| (2 * tp + 1, tp, true)).collect();
            for tp in 0..n {
                if rng.random_range(0..2) == 0 {
                    events.push((rng.random_range(0..2 * n + 1), tp, false));
                }
            }
            events.sort();
            let mut runs = BetaSatisfaction0 { satisfactions: Vec::new(), min_tp: None, max_tp: None, interval };
            let mut obs = ObservationSequence::init();
            for &(_, tp, is_time) in &events {
                let out = if is_time {
                    let ts = stamps[tp];
                    obs.insert(tp, ts);
                    match eventually_relevant_range_0_b(ts + interval.get_start(), ts + interval.get_raw_end(), &mut obs, tp) {
                        Some(r) => runs.update(&mut obs, r),
                        None => vec![],
                    }
                } else {
                    runs.insert_beta(tp, &mut obs)
                };
                check_runs(&runs.satisfactions, Stretch::Unused);
                emitted += out.iter().map(|r| r.len()).sum::<usize>();
                most_runs = most_runs.max(runs.satisfactions.len());
            }
        }
        // not vacuous: the scripts emit and keep several runs apart
        assert!(emitted > 10_000 && most_runs >= 4, "{emitted} positions, at most {most_runs} runs");
    }
}
