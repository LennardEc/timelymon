use std::ops::Range;
use crate::operators::data_structures::observation_sequence::{ObservationSequence, TimeSeq};
use crate::operators::data_structures::observation_sequence::InfinityIntervalsReturn::{Interval, Literal};
use crate::operators::data_structures::observation_sequence::TimeMode::Past;
use crate::operators::data_structures::overlap_free_sequences::past_once::overlap_free_sequence::{BetaSatisfactionA, OverlapFreeSequencesPast};
use crate::operators::data_structures::overlap_free_sequences::past_once::shared_functionalities::run_band;
use crate::operators::data_structures::runs::fold::{fold_grouped, Pending};
use crate::operators::data_structures::runs::parked::{Parked, Probe};
use crate::operators::data_structures::runs::range_insert::{
    alike_in_window_piece, alike_run_by_run, insert_ranges, Placement, RecordInsert,
};
use crate::operators::data_structures::runs::record::Band;
use crate::operators::data_structures::runs::rules::Once;
use crate::operators::data_structures::overlap_free_sequences::types::PastSatA;
use crate::operators::data_structures::shared_functionalities::{max_tp, min_tp};
use crate::timeunits::TimeInterval;

/// A beta goes in as it probes (`probe`): placed, it holds the record of the
/// positions whose timestamp lies certainly in its window; waiting, it parks;
/// dead, it drops. The betas of a piece (`alike_until`) are placed alike, and
/// the records of placed ones rise with them: their positions are equal
/// inside a timestamp span and move with the betas inside a piece of a span
/// answered by number.
impl RecordInsert for BetaSatisfactionA {
    type Record = PastSatA;
    type Rules = Once;
    type Bound = ();

    fn place(&mut self, tp: usize, obs_seq: &mut ObservationSequence) -> Placement<PastSatA, ()> {
        Placement::probed(self.probe(tp, obs_seq), |reach| PastSatA::new((tp, reach.start, reach.end)))
    }

    /// `min_tp` takes in the beta and `max_tp` the record's last position.
    fn fold(&mut self, tp: usize, p: &Placement<PastSatA, ()>) {
        if let Placement::Places(sat) = p {
            self.min_tp = min_tp(self.min_tp, tp);
            self.max_tp = max_tp(self.max_tp, sat.highest);
        }
    }

    fn runs_mut(&mut self) -> &mut Vec<PastSatA> {
        &mut self.satisfactions
    }

    fn parked_mut(&mut self) -> Option<&mut Parked> {
        Some(&mut self.parked)
    }

    /// A beta's probe reads the timestamp of its own time point and asks
    /// about that timestamp plus a and plus b (`window_offsets`).
    fn alike_until(&mut self, from: usize, to: usize, obs_seq: &mut ObservationSequence) -> usize {
        obs_seq.window_piece_end(from, to, &window_offsets(self.interval))
    }
}

/// The timestamps a beta's window reads, as offsets from the timestamp of
/// its time point: that timestamp, and that timestamp plus a and plus b.
fn window_offsets(interval: TimeInterval) -> [isize; 3] {
    [0, interval.get_start() as isize, interval.get_raw_end() as isize]
}

/// The beta at `tp` against the timestamps known now: placed with the
/// positions whose timestamp lies certainly in its window; dead when its own
/// timestamp is known and no time point can carry a timestamp in the window
/// (two neighbouring known timestamps bracket it); waiting otherwise.
pub(crate) fn probe(tp: usize, interval: TimeInterval, obs_seq: &mut ObservationSequence) -> Probe<Range<usize>> {
    if let Some(reach) = handle_once_time_a_b(tp, obs_seq, interval) {
        return Probe::Placed(reach);
    }
    match obs_seq.new_associated_interval_tp(tp) {
        Some((ts, up))
            if ts == up && obs_seq.holds_no_time_point(ts + interval.get_start(), ts + interval.get_raw_end()) =>
        {
            Probe::Dead
        }
        _ => Probe::Waiting,
    }
}

/// The last of the parked members from `first` up to `last` up to which
/// they probe as the member at `first` does, and that probe
/// ([`alike_in_window_piece`]): the time path releases the parked betas, and
/// the clean-up drops the dead ones, an alike run at a time. Inside a piece
/// every member probes alike.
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
        Some(span) => process_time_once_a_b(betas, time_interval, obs_seq, span),
        None => Vec::new(),
    }
}

fn process_time_once_a_b(
    betas: &mut BetaSatisfactionA,
    time_interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    range: Range<usize>,
) -> Vec<Range<usize>> {
    let mut pending = Vec::new();
    for index in range {
        let sat = betas.satisfactions[index].clone();
        let reach = if sat.lowest_tp == sat.highest_tp {
            handle_once_time_a_b(sat.highest_tp, obs_seq, time_interval)
        } else {
            handle_once_time_a_b_2(sat, obs_seq, time_interval)
        };
        if let Some(r) = reach {
            pending.push(Pending::both(index, r.start, r.end));
        }
    }

    let Some(&Pending { highest: Some(last_upper), .. }) = pending.last() else {
        return vec![];
    };
    betas.set_max_tp(last_upper);
    fold_grouped::<_, Once>(&mut betas.satisfactions, &pending)
}

fn handle_once_time_a_b(
    beta_tp: usize,
    obs_seq: &mut ObservationSequence,
    interval: TimeInterval,
) -> Option<Range<usize>> {
    let (low_ts, up_ts) = obs_seq.new_associated_interval_tp(beta_tp)?;
    match obs_seq.associated_interval_ts_exact(
        up_ts + interval.get_start(),
        low_ts + interval.get_raw_end(),
        Past,
    ) {
        Literal(b) => Some(b..b),
        Interval(a, b) => Some(a..b),
        _ => None,
    }
}

fn handle_once_time_a_b_2(
    beta: PastSatA,
    obs_seq: &mut ObservationSequence,
    interval: TimeInterval,
) -> Option<Range<usize>> {
    let lower_range = handle_once_time_a_b(beta.lowest_tp, obs_seq, interval);
    let upper_range = handle_once_time_a_b(beta.highest_tp, obs_seq, interval);
    match (lower_range.clone(), upper_range.clone()) {
        (None, None) => None,
        (Some(_), None) => lower_range,
        (None, Some(_)) => upper_range,
        (Some(i), Some(j)) => Some(i.start..j.end),
    }
}
