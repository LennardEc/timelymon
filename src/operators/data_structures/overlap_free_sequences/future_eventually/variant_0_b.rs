use std::ops::Range;
use crate::operators::data_structures::observation_sequence::{InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::data_structures::observation_sequence::InfinityIntervalsReturn::{Interval, Literal};
use crate::operators::data_structures::observation_sequence::TimeMode::Future;
use crate::operators::data_structures::overlap_free_sequences::future_eventually::overlap_free_sequence::BetaSatisfaction0;
use crate::operators::data_structures::overlap_free_sequences::past_once::shared_functionalities::run_band;
use crate::operators::data_structures::runs::fold::{fold_grouped, Pending};
use crate::operators::data_structures::runs::parked::Parked;
use crate::operators::data_structures::runs::range_insert::{Placement, RecordInsert};
use crate::operators::data_structures::runs::record::Band;
use crate::operators::data_structures::runs::rules::Eventually;
use crate::operators::data_structures::overlap_free_sequences::types::FutureSat0;
use crate::operators::data_structures::shared_functionalities::{max_tp, min_tp, window_start_at_most_beta};
use crate::timeunits::TimeInterval;

/// Every beta holds a record: its positions run up to the beta from the first
/// time point that its window certainly reaches by the timestamps known now,
/// and from the beta at the latest (`process_data_eventually_0_b`). Inside a
/// window piece (`alike_until`) the first time points that the betas' windows
/// reach are equal or move with the betas, so the records' first positions,
/// the lower of that time point and the beta, rise with the betas: betas
/// whose positions start inside one run, no lower than its first position,
/// and reach no other run extend that run alone, one after the other, and go
/// in as one run of betas.
impl RecordInsert for BetaSatisfaction0 {
    type Record = FutureSat0;
    type Rules = Eventually;
    type Bound = ();

    fn place(&mut self, tp: usize, obs_seq: &mut ObservationSequence) -> Placement<FutureSat0, ()> {
        let reach = process_data_eventually_0_b(tp, self.interval, obs_seq);
        Placement::Places(FutureSat0::new((tp, reach.start, reach.end)))
    }

    /// `min_tp` takes in the record's first position and `max_tp` the beta.
    fn fold(&mut self, tp: usize, p: &Placement<FutureSat0, ()>) {
        if let Placement::Places(sat) = p {
            self.min_tp = min_tp(self.min_tp, sat.lowest);
            self.max_tp = max_tp(self.max_tp, tp);
        }
    }

    fn runs_mut(&mut self) -> &mut Vec<FutureSat0> {
        &mut self.satisfactions
    }

    fn parked_mut(&mut self) -> Option<&mut Parked> {
        None
    }

    /// A beta's positions read the timestamps of its own time point and of
    /// the first time point that its timestamp less b reaches.
    fn alike_until(&mut self, from: usize, to: usize, obs_seq: &mut ObservationSequence) -> usize {
        obs_seq.window_piece_end(from, to, &[0, -(self.interval.get_raw_end() as isize)])
    }
}

/// The positions of the record of the beta at `tp`, from the range's start
/// up to its end, the beta, both included: from the first time point the
/// beta's window certainly reaches, and from the beta at the latest
/// (`window_start_at_most_beta`), so the record is never empty.
fn process_data_eventually_0_b(
    tp: usize,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
) -> Range<usize> {
    window_start_at_most_beta(tp, handle_eventually_time_0_b(tp, obs_seq, interval))..tp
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

/// The runs at `range` lower to the window start of their earliest beta. A
/// run starts at or below that beta already, so a window start above the beta
/// lowers nothing; it is not cut back to the beta here, because runs whose
/// window starts are equal first merge into one (`fold_grouped`) and emit the
/// time points between them, which lie in the upper run's window.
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

/// The first time point that the window of the beta at `beta_tp` certainly
/// reaches, by the timestamps known now; `None` while no timestamp bounds the
/// beta's timestamp from above, or no time point with a timestamp lies in the
/// window.
/// Only time points with a timestamp count, so the answer can lie above the
/// beta while the beta's own time point has none.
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

    /// On 3,000 seeded scripts the runs stay well-formed and every verdict
    /// comes out once: up to 14 time points with timestamps that step by
    /// 0..=2, each a beta with probability one half, the time messages and
    /// the betas arriving in any order, so a beta can arrive before its own
    /// timestamp and after a later one. Each time message is swept as the
    /// operator sweeps it. Every operation ends with the structure's own run
    /// check; once every timestamp and every beta is in, the positions emitted
    /// are the time points where the formula holds, each once.
    #[test]
    fn seeded_arrivals_keep_the_runs_well_formed() {
        use crate::operators::data_structures::overlap_free_sequences::future_eventually::overlap_free_sequence::{
            BetaSatisfaction0, OverlapFreeSequencesFuture,
        };
        use crate::operators::data_structures::observation_sequence::TimeSeq;
        use crate::operators::future_temporal::future_shared_functionalities::eventually_message_selector;
        use crate::operators::test_infrastructure::test_seeds;
        use crate::progress::time_message::TimeMessage;
        use crate::tools::seed::DerivedSeed;
        use rand::RngExt;

        let seeds = test_seeds!();
        let mut rng = DerivedSeed::new(seeds.base()).label(seeds.test()).rng();
        let (mut emitted, mut most_runs) = (0, 0);
        for _ in 0..3_000 {
            let b = rng.random_range(0..=4usize);
            let interval = TimeInterval::new(0, TS::new(b));
            let n = rng.random_range(2..=14usize);
            let mut ts = 0;
            let stamps: Vec<usize> = (0..n).map(|_| { ts += rng.random_range(0..=2usize); ts }).collect();
            let betas: Vec<usize> = (0..n).filter(|_| rng.random_range(0..2) == 0).collect();
            // (key, tp, is_time), in the order of a key drawn for each event
            let mut events: Vec<(usize, usize, bool)> = (0..n).map(|tp| (rng.random_range(0..4 * n), tp, true)).collect();
            events.extend(betas.iter().map(|&tp| (rng.random_range(0..4 * n), tp, false)));
            events.sort();
            let mut runs = BetaSatisfaction0 { satisfactions: Vec::new(), min_tp: None, max_tp: None, interval };
            let mut obs = ObservationSequence::init();
            let mut times = vec![0usize; n];
            for &(_, tp, is_time) in &events {
                let out = if is_time {
                    let m = TimeMessage { lo: tp, hi: tp, ts: stamps[tp] };
                    obs.name(&m);
                    match eventually_message_selector(&m, interval, &mut obs) {
                        Some(r) => runs.update(&mut obs, r),
                        None => vec![],
                    }
                } else {
                    runs.insert_beta(tp, &mut obs)
                };
                out.into_iter().flatten().for_each(|p| times[p] += 1);
                most_runs = most_runs.max(runs.satisfactions.len());
            }
            // the formula holds at i when a beta at some j >= i lies at most b after it
            let holds: Vec<usize> =
                (0..n).map(|i| usize::from(betas.iter().any(|&j| j >= i && stamps[j] - stamps[i] <= b))).collect();
            assert_eq!(times, holds, "b {b}, timestamps {stamps:?}, events (key, tp, is_time) {events:?}");
            emitted += times.iter().sum::<usize>();
        }
        // not vacuous: the scripts emit and keep several runs apart
        assert!(emitted > 10_000 && most_runs >= 4, "{emitted} positions, at most {most_runs} runs");
    }

    /// Betas whose window holds no time point with a timestamp at or below
    /// them: the store names a later time point first, at timestamp 0, or
    /// keeps only the history from a clean-up on (with the betas of the
    /// records [3,4], [1,6] and 4, [2,3]), or the identity keeps the history
    /// from a clean-up on. Every beta goes in on its own and its record passes
    /// the run check, which ends every insert and update; once a beta is in,
    /// its own position has come out.
    #[test]
    fn a_beta_whose_window_start_lies_above_it_gets_its_own_position() {
        use crate::operators::data_structures::observation_sequence::{TimeSeq, TimestampLookup};
        use crate::operators::data_structures::overlap_free_sequences::future_eventually::overlap_free_sequence::{
            BetaSatisfaction0, OverlapFreeSequencesFuture,
        };
        use crate::operators::data_structures::overlap_free_sequences::types::FutureSat0;
        use crate::operators::future_temporal::future_shared_functionalities::eventually_message_selector;
        use crate::progress::time_message::TimeMessage;

        #[derive(Clone, Copy, Debug)]
        enum Op {
            /// A time message: the time point and its timestamp.
            Name(usize, usize),
            /// The betas at the time points of `lo..=hi`, one by one.
            Betas(usize, usize),
            /// The store's clean-up: it keeps the history from this time
            /// point on.
            CleanStore(usize),
        }
        use Op::{Betas, CleanStore, Name};
        let store = [Name(0, 0), Name(2, 3), Name(4, 5), CleanStore(2)];
        let after_store = |records: &[Op]| store.iter().chain(records).copied().collect::<Vec<Op>>();
        let scripts: Vec<(TimestampLookup, Vec<Op>)> = vec![
            (TimestampLookup::Given, vec![Name(1, 0), Betas(0, 0)]),
            (TimestampLookup::Given, after_store(&[Betas(3, 4)])),
            (TimestampLookup::Given, after_store(&[Betas(1, 6)])),
            (TimestampLookup::Given, after_store(&[Betas(4, 4), Betas(2, 3)])),
            (TimestampLookup::Identity, vec![CleanStore(2), Betas(3, 12), Betas(0, 14)]),
        ];
        for b in [0, 1, 2, 3, 5] {
            let interval = TimeInterval::new(0, TS::new(b));
            for (lookup, script) in &scripts {
                let mut runs = BetaSatisfaction0 { satisfactions: Vec::new(), min_tp: None, max_tp: None, interval };
                let mut obs = ObservationSequence::new(*lookup);
                let mut out: Vec<usize> = Vec::new();
                for op in script {
                    match *op {
                        Name(tp, ts) => {
                            let m = TimeMessage { lo: tp, hi: tp, ts };
                            obs.name(&m);
                            if let Some(r) = eventually_message_selector(&m, interval, &mut obs) {
                                out.extend(runs.update(&mut obs, r).into_iter().flatten());
                            }
                        }
                        Betas(lo, hi) => {
                            for tp in lo..=hi {
                                out.extend(runs.insert_beta(tp, &mut obs).into_iter().flatten());
                                assert!(out.contains(&tp), "b {b}, {script:?}: the beta at {tp} has not come out: {out:?}");
                            }
                        }
                        CleanStore(edge) => obs.clean_up_tp(edge),
                    }
                }
                if matches!(script[..], [Name(1, 0), Betas(0, 0)]) {
                    // the beta alone, emitted once
                    assert_eq!(out, vec![0], "b {b}");
                    let only = &runs.satisfactions[..];
                    assert!(matches!(only, [FutureSat0 { tp: 0, lowest: 0, highest: 0 }]), "b {b}: {only:?}");
                }
            }
        }
    }
}
