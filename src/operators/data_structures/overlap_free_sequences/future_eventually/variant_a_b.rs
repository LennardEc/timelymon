use std::ops::Range;
use crate::operators::data_structures::observation_sequence::{InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::data_structures::observation_sequence::InfinityIntervalsReturn::{Interval, Literal};
use crate::operators::data_structures::observation_sequence::TimeMode::Future;
use crate::operators::data_structures::overlap_free_sequences::future_eventually::overlap_free_sequence::{BetaSatisfactionA};
use crate::operators::data_structures::overlap_free_sequences::past_once::shared_functionalities::run_band;
use crate::operators::data_structures::runs::fold::{fold_grouped, Pending};
use crate::operators::data_structures::runs::parked::{Parked, Probe};
use crate::operators::data_structures::runs::range_insert::{
    alike_in_window_piece, alike_run_by_run, insert_ranges, Placement, RecordInsert,
};
use crate::operators::data_structures::runs::record::Band;
use crate::operators::data_structures::runs::rules::Eventually;
use crate::operators::data_structures::overlap_free_sequences::types::FutureSatA;
use crate::operators::data_structures::shared_functionalities::{max_tp, min_tp};
use crate::timeunits::TimeInterval;

/// A beta goes in as it probes (`probe`): placed, it holds the record of the
/// positions whose timestamp lies certainly in its window; waiting, it parks;
/// dead, it drops. The beta at time point 0 drops: a window that starts
/// above 0 holds only time points below the beta. The betas of a piece
/// (`alike_until`) are placed alike but for those that drop, which come
/// first: the beta at 0 and those whose timestamp lies below a. The records
/// of placed ones rise with them: their positions are equal inside a
/// timestamp span and move with the betas inside a piece of a span answered
/// by number.
impl RecordInsert for BetaSatisfactionA {
    type Record = FutureSatA;
    type Rules = Eventually;
    type Bound = ();

    fn place(&mut self, tp: usize, obs_seq: &mut ObservationSequence) -> Placement<FutureSatA, ()> {
        if tp == 0 {
            return Placement::Drops;
        }
        Placement::probed(self.probe(tp, obs_seq), |reach| FutureSatA::new((tp, reach.start, reach.end)))
    }

    /// `min_tp` takes in the record's first position and `max_tp` the beta.
    fn fold(&mut self, tp: usize, p: &Placement<FutureSatA, ()>) {
        if let Placement::Places(sat) = p {
            self.min_tp = min_tp(self.min_tp, sat.lowest);
            self.max_tp = max_tp(self.max_tp, tp);
        }
    }

    fn runs_mut(&mut self) -> &mut Vec<FutureSatA> {
        &mut self.satisfactions
    }

    fn parked_mut(&mut self) -> Option<&mut Parked> {
        Some(&mut self.parked)
    }

    /// A beta's probe reads the timestamp of its own time point and asks
    /// about that timestamp less a and less b (`window_offsets`).
    fn alike_until(&mut self, from: usize, to: usize, obs_seq: &mut ObservationSequence) -> usize {
        obs_seq.window_piece_end(from, to, &window_offsets(self.interval))
    }
}

/// The timestamps a beta's window reads, as offsets from the timestamp of
/// its time point: that timestamp, and that timestamp less a and less b.
fn window_offsets(interval: TimeInterval) -> [isize; 3] {
    [0, -(interval.get_start() as isize), -(interval.get_raw_end() as isize)]
}

/// The beta at `tp` against the timestamps known now: placed with the
/// positions whose timestamp lies certainly in its window; dead when its own
/// timestamp is known and no time point can carry a timestamp in the window
/// (the window lies below timestamp 0, or two neighbouring known timestamps
/// bracket it, or time point 0's known timestamp lies above it); waiting
/// otherwise.
pub(crate) fn probe(tp: usize, interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Probe<Range<usize>> {
    if let Some(reach) = handle_eventually_time_a_b(tp, obs_seq, interval) {
        return Probe::Placed(reach);
    }
    match obs_seq.new_associated_interval_tp(tp) {
        Some((ts, up)) if ts == up => match ts.checked_sub(interval.get_start()) {
            None => Probe::Dead,
            Some(last) if obs_seq.holds_no_time_point(ts.saturating_sub(interval.get_raw_end()), last) => Probe::Dead,
            Some(_) => Probe::Waiting,
        },
        _ => Probe::Waiting,
    }
}

/// The last of the parked members from `first` up to `last` up to which
/// they probe as the member at `first` does, and that probe
/// ([`alike_in_window_piece`]): the time path releases the parked betas, and
/// the clean-up drops the dead ones, an alike run at a time. Inside a piece
/// the members whose timestamp lies below a, which are dead, come first.
pub(crate) fn alike_probes(first: usize, last: usize, interval: TimeInterval, obs_seq: &mut ObservationSequence) -> (usize, Probe<()>) {
    alike_in_window_piece(first, last, &window_offsets(interval), obs_seq, |tp, obs| probe(tp, interval, obs))
}

/// The runs the relevant range selects take the time message first; then
/// the parked betas the band selects are released an alike run at a time
/// (`alike_probes`, `Parked::release_ranges`), and the range insert takes
/// the placed ones.
pub fn update_variant_a_b(
    betas: &mut BetaSatisfactionA,
    time_interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    relevant_tp: Range<usize>,
) -> Vec<Range<usize>> {
    let parked = if betas.parked.band_rejects(relevant_tp.start, relevant_tp.end) {
        None
    } else {
        betas.parked.band(Band::Witnesses, relevant_tp.start, relevant_tp.end)
    };
    let mut res = update_runs_a_b(betas, time_interval, obs_seq, &relevant_tp);
    if let Some(members) = parked {
        let placed = betas.parked.release_ranges(members, alike_run_by_run(alike_probes, time_interval, obs_seq));
        res.extend(insert_ranges(betas, &placed, obs_seq));
    }
    res
}

/// The runs the relevant range selects take the time message.
pub(crate) fn update_runs_a_b(
    betas: &mut BetaSatisfactionA,
    time_interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    relevant_tp: &Range<usize>,
) -> Vec<Range<usize>> {
    match run_band(relevant_tp.start, relevant_tp.end, &betas.satisfactions, Band::Witnesses, betas.min_tp, betas.max_tp) {
        Some(span) => process_time_eventually_a_b(betas, time_interval, obs_seq, span),
        None => Vec::new(),
    }
}

fn process_time_eventually_a_b(
    betas: &mut BetaSatisfactionA,
    time_interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    range: Range<usize>,
) -> Vec<Range<usize>> {
    let mut pending = Vec::new();
    for index in range {
        let sat = betas.satisfactions[index].clone();
        let reach = if sat.lowest_tp == sat.highest_tp {
            handle_eventually_time_a_b(sat.highest_tp, obs_seq, time_interval)
        } else {
            handle_eventually_time_a_b_2(sat, obs_seq, time_interval)
        };
        if let Some(r) = reach {
            pending.push(Pending::both(index, r.start, r.end));
        }
    }

    let Some(&Pending { lowest: Some(first_lower), .. }) = pending.first() else {
        return vec![];
    };
    betas.min_tp = min_tp(betas.min_tp, first_lower);
    fold_grouped::<_, Eventually>(&mut betas.satisfactions, &pending)
}

fn handle_eventually_time_a_b(
    beta_tp: usize,
    obs_seq: &mut ObservationSequence,
    interval: TimeInterval,
) -> Option<Range<usize>> {
    let (low_ts, up_ts) = obs_seq.new_associated_interval_tp(beta_tp)?;
    if low_ts < interval.get_start() {
        return None;
    }
    let lowest = up_ts.saturating_sub(interval.get_raw_end());
    let highest = low_ts - interval.get_start();
    if lowest > highest {
        return None;
    }
    match obs_seq.associated_interval_ts_exact(lowest, highest, Future) {
        Literal(b) => Some(b..b),
        Interval(a, b) => Some(a..b),
        InfinityIntervalsReturn::Empty => None,
    }
}

fn handle_eventually_time_a_b_2(
    beta: FutureSatA,
    obs_seq: &mut ObservationSequence,
    interval: TimeInterval,
) -> Option<Range<usize>> {
    match (
        handle_eventually_time_a_b(beta.lowest_tp, obs_seq, interval),
        handle_eventually_time_a_b(beta.highest_tp, obs_seq, interval),
    ) {
        (None, None) => None,
        (Some(lower_range), None) => Some(lower_range),
        (None, Some(upper_range)) => Some(upper_range),
        (Some(i), Some(j)) => Some(i.start..j.end),
    }
}

#[cfg(test)]
mod merge_bridged_tests {
    use crate::operators::data_structures::overlap_free_sequences::types::FutureSatA;
    use crate::operators::data_structures::runs::fold::extend_run;
    use crate::operators::data_structures::runs::rules::Eventually;

    fn run(lowest_tp: usize, highest_tp: usize, lowest: usize, highest: usize) -> FutureSatA {
        FutureSatA { lowest_tp, highest_tp, lowest, highest }
    }

    /// An extension of the top run to `[lowest, highest]`; returns the
    /// emitted ranges and the merged run.
    fn extend(lowest: usize, highest: usize) -> (Vec<std::ops::Range<usize>>, FutureSatA) {
        let mut runs = vec![run(1, 1, 2, 3), run(6, 6, 6, 7), run(9, 10, 10, 12)];
        let mut out = Vec::new();
        let at = extend_run::<_, Eventually>(&mut runs, 2, Some(lowest), Some(highest), &mut out).at;
        assert_eq!((at, runs.len()), (0, 1));
        (out, runs[0].clone())
    }

    // Bridge over two disjoint runs with the extension landing inside the
    // deepest one: exactly the two inter-run gaps are emitted (the old seed
    // loop emitted {3,4,5,6} — re-covering already-emitted positions and
    // missing the beta-adjacent gap {8,9} entirely), and the merged run keeps
    // the deepest run's bottom anchor.
    #[test]
    fn two_pred_bridge_emits_exact_gaps_and_keeps_deepest_anchor() {
        let (res, beta) = extend(3, 12);
        assert_eq!(res, vec![8..10, 4..6]);
        assert_eq!(
            (beta.lowest_tp, beta.highest_tp, beta.lowest, beta.highest),
            (1, 10, 2, 12)
        );
    }

    // Extension in both directions: below every bridged run and above the beta.
    #[test]
    fn extension_below_all_and_above_beta() {
        let (res, beta) = extend(0, 14);
        assert_eq!(res, vec![13..15, 8..10, 4..6, 0..2]);
        assert_eq!(
            (beta.lowest_tp, beta.highest_tp, beta.lowest, beta.highest),
            (1, 10, 0, 14)
        );
    }
}
