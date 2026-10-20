use std::ops::Range;
use crate::operators::data_structures::observation_sequence::{ObservationSequence, TimeSeq};
use crate::operators::data_structures::observation_sequence::InfinityIntervalsReturn::{Interval, Literal};
use crate::operators::data_structures::observation_sequence::TimeMode::Past;
use crate::operators::data_structures::overlap_free_sequences::past_once::overlap_free_sequence::{BetaSatisfaction0, OverlapFreeSequencesPast};
use crate::operators::data_structures::overlap_free_sequences::past_once::shared_functionalities::run_band;
use crate::operators::data_structures::runs::fold::{fold_grouped, Pending};
use crate::operators::data_structures::runs::parked::Parked;
use crate::operators::data_structures::runs::range_insert::{Placement, RecordInsert};
use crate::operators::data_structures::runs::record::Band;
use crate::operators::data_structures::runs::rules::Once;
use crate::operators::data_structures::overlap_free_sequences::types::PastSat0;
use crate::operators::data_structures::shared_functionalities::{max_tp, min_tp};
use crate::timeunits::TimeInterval;

/// Every beta holds a record: its positions run from the beta to the last
/// time point that its window certainly reaches, or are the beta alone while
/// the timestamps known now place no such time point. The last time points
/// that the interval reaches from the betas are equal inside a timestamp span
/// and move with the betas inside a piece of a span answered by number, so
/// the betas above a run's last beta whose positions stop short of the next
/// run extend that run alone, one after the other, and go in as one run of
/// betas.
impl RecordInsert for BetaSatisfaction0 {
    type Record = PastSat0;
    type Rules = Once;
    type Bound = ();

    fn place(&mut self, tp: usize, obs_seq: &mut ObservationSequence) -> Placement<PastSat0, ()> {
        let reach = process_data_once_0_b(tp, self.interval, obs_seq);
        Placement::Places(PastSat0::new((tp, reach.start, reach.end)))
    }

    /// `min_tp` and `max_tp` take in the record's first and last position.
    fn fold(&mut self, _tp: usize, p: &Placement<PastSat0, ()>) {
        if let Placement::Places(sat) = p {
            self.min_tp = min_tp(self.min_tp, sat.lowest);
            self.max_tp = max_tp(self.max_tp, sat.highest);
        }
    }

    fn runs_mut(&mut self) -> &mut Vec<PastSat0> {
        &mut self.satisfactions
    }

    fn parked_mut(&mut self) -> Option<&mut Parked> {
        None
    }

    /// A beta's positions read the timestamps of its own time point and of
    /// the last time point that its timestamp plus b reaches.
    fn alike_until(&mut self, from: usize, to: usize, obs_seq: &mut ObservationSequence) -> usize {
        obs_seq.window_piece_end(from, to, &[0, self.interval.get_raw_end() as isize])
    }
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

fn process_time_once_0_b(
    betas: &mut BetaSatisfaction0,
    time_interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    range: Range<usize>,
) -> Vec<Range<usize>> {
    let mut pending = Vec::new();
    for index in range {
        if let Some(new_upper) =
            handle_once_time_0_b(betas.satisfactions[index].tp, obs_seq, time_interval)
        {
            pending.push(Pending::up(index, new_upper));
        }
    }

    let Some(&Pending { highest: Some(last_upper), .. }) = pending.last() else {
        return vec![];
    };
    betas.set_max_tp(last_upper);
    fold_grouped::<_, Once>(&mut betas.satisfactions, &pending)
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
    use super::update_variant_0_b;
    use crate::operators::data_structures::observation_sequence::{
        ObservationSequence, TimeSeq,
    };
    use crate::operators::data_structures::overlap_free_sequences::past_once::overlap_free_sequence::BetaSatisfaction0;
    use crate::operators::data_structures::runs::range_insert::RangeInsert;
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
        out.extend(betas.insert_one(33, &mut obs));
        out.extend(betas.insert_one(36, &mut obs));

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
                out.extend(betas.insert_one(tp, &mut obs));
            }
        }

        assert_eq!((33..=38).collect::<BTreeSet<usize>>(), covered(&out));
    }

    /// Three runs collapsing at once: the grouping of the time update drains a whole
    /// group, so the survivor must end up at the group's maximum tp, not at
    /// the first drained one.
    #[test]
    fn multi_run_merge_keeps_group_maximum_tp() {
        let interval = TimeInterval::new(0, TS::new(3));
        let mut obs = ObservationSequence::init();
        let mut betas = empty_betas(interval);
        let mut out = Vec::new();

        for tp in [10usize, 12, 14] {
            out.extend(betas.insert_one(tp, &mut obs));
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
