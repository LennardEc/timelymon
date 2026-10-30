use std::cmp::{max};
use std::ops::Range;
use crate::core::gallop::prefix_end;
use crate::core::run::Run;
use crate::operators::data_structures::observation_sequence::{ObservationSequence, TimeSeq};
use crate::operators::data_structures::runs::range_insert::{Alike, AlikeKind, RangeInsert};
use crate::operators::data_structures::observation_sequence::InfinityIntervalsReturn::{Interval, Literal};
use crate::operators::data_structures::overlap_free_sequences::future_eventually::overlap_free_sequence::{BetaSatisfactionAInf};
use crate::operators::data_structures::overlap_free_sequences::types::{FutureSatAInf};
use crate::operators::data_structures::shared_functionalities::{max_tp};
use crate::operators::past_temporal::past_operators::resolved_ts;
use crate::timeunits::TimeInterval;

pub fn insert_variant_a_inf(
    betas: &mut BetaSatisfactionAInf,
    tp: usize,
    time_interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
) -> Vec<Range<usize>> {
    if tp == 0 {
        return vec![];
    }
    let (end, init) = process_data_eventually_a_inf(tp, time_interval, obs_seq);
    eventually_insert_a_inf(betas, tp, end, init)
}

fn process_data_eventually_a_inf(
    tp: usize,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
) -> (usize, bool) {
    match process_time_eventually_a_inf_in(tp, obs_seq, interval) {
        Some(up) => (up, true),
        None => (0, false),
    }
}

fn eventually_insert_a_inf(
    betas: &mut BetaSatisfactionAInf,
    tp: usize,
    highest: usize,
    init: bool,
) -> Vec<Range<usize>> {
    if !betas.initialized {
        betas.satisfactions = FutureSatAInf::new((tp, highest, init));
        betas.initialized = true;
        return if init {
            betas.min_tp = Some(0usize);
            betas.max_tp = max_tp(betas.max_tp, tp);
            vec![0..highest + 1]
        } else {
            vec![]
        };
    }

    betas.max_tp = max_tp(betas.max_tp, tp);

    let mut result = Vec::new();
    if betas.satisfactions.init && init {
        if tp > betas.satisfactions.tp {
            betas.satisfactions.tp = tp;
            if highest > betas.satisfactions.highest {
                result.push(betas.satisfactions.highest + 1..highest + 1);
                betas.satisfactions.highest = highest;
            }
        }
        return result;
    }

    if betas.satisfactions.init && !init {
        betas.satisfactions.tp = max(betas.satisfactions.tp, tp);
        return result;
    }

    if !betas.satisfactions.init && init {
        result.push(0..highest + 1);
        betas.satisfactions.tp = max(betas.satisfactions.tp, tp);
        betas.satisfactions.highest = highest;
        betas.satisfactions.init = true;
        return result;
    }

    if !betas.satisfactions.init && !init {
        betas.satisfactions.tp = max(betas.satisfactions.tp, tp);
        return result;
    }
    result
}

pub fn update_variant_a_inf(
    betas: &mut BetaSatisfactionAInf,
    time_interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    _relevant_tp: Range<usize>,
) -> Vec<Range<usize>> {
    let mut res = Vec::new();
    if !betas.initialized {
        return res;
    }
    if let Some(new_highest) =
        process_time_eventually_a_inf_in(betas.satisfactions.tp, obs_seq, time_interval)
    {
        if !betas.satisfactions.init {
            res.push(0..new_highest + 1);
            betas.satisfactions.init = true;
            betas.satisfactions.highest = new_highest;
        } else {
            if new_highest > betas.satisfactions.highest {
                res.push(betas.satisfactions.highest + 1..new_highest + 1);
                betas.satisfactions.highest = new_highest;
            }
        }
    }
    res
}

/// Whether no timestamp still to come can give `betas` another verdict
/// (`OverlapFreeSequencesFuture::note_complete`). A key without a beta that
/// can count (none yet, or only at time point 0) waits for nothing. Otherwise
/// its latest beta must have its timestamp, and the next time point after
/// those it covers must lie past that beta, or have a timestamp more than a
/// before the beta's: then no later timestamp can bring a time point within a
/// before it, since timestamps never decrease.
pub(crate) fn complete_a_inf(betas: &BetaSatisfactionAInf, obs_seq: &mut ObservationSequence) -> bool {
    if !betas.initialized {
        return true;
    }
    let FutureSatAInf { tp: beta, highest, init } = &betas.satisfactions;
    let (beta, next) = (*beta, if *init { highest + 1 } else { 0 });
    if next > beta {
        return true;
    }
    let Some(beta_ts) = resolved_ts(obs_seq, beta) else {
        return false;
    };
    let Some(bound) = beta_ts.checked_sub(betas.interval.get_start()) else {
        return true;
    };
    resolved_ts(obs_seq, next).is_some_and(|next_ts| next_ts > bound)
}

fn process_time_eventually_a_inf_in(
    beta_tp: usize,
    obs_seq: &mut ObservationSequence,
    interval: TimeInterval,
) -> Option<usize> {
    if let Some((low_ts, _)) = obs_seq.new_associated_interval_tp(beta_tp) {
        if low_ts < interval.get_start() {
            return None;
        }
        match obs_seq.associated_upper_bound_ts(low_ts - interval.get_start()) {
            Literal(b) | Interval(_, b) => Some(b),
            _ => None,
        }
    } else {
        None
    }
}

/// EVENTUALLY [a,*) covers the positions up to the window end of its latest
/// beta, once a beta has one, and only a beta above the key's latest beta
/// raises them. A beta reads the timestamps of its own time point and of the
/// last time point that its timestamp less a reaches, so inside a window
/// piece (`ObservationSequence::window_piece_end`) the betas without a window
/// end come first, and the window ends rise with the betas. A run of betas
/// without one changes only the latest beta and the highest time point,
/// which the beta right after the run sets again, so it is skipped; so are
/// the betas of a piece with window ends but its last, which reaches as far
/// as all of them, once the key covers anything. The beta at 0, the first
/// beta of a key, the first beta with a window end while the key covers
/// nothing (it covers from 0 whatever the latest beta), the last beta of a
/// piece with window ends, and the last beta of the range go in on their
/// own.
impl RangeInsert for BetaSatisfactionAInf {
    fn insert_one(&mut self, tp: usize, obs: &mut ObservationSequence) -> Vec<Range<usize>> {
        insert_variant_a_inf(self, tp, self.interval, obs)
    }

    fn run_from(&mut self, from: usize, to: usize, obs: &mut ObservationSequence) -> Option<Alike> {
        if from == 0 || from == to || !self.initialized {
            return None;
        }
        let end = obs.window_piece_end(from, to - 1, &[0, -(self.interval.get_start() as isize)]);
        let interval = self.interval;
        let mut has_end = |tp| process_time_eventually_a_inf_in(tp, obs, interval).is_some();
        let last = if has_end(from) {
            // the last beta of the piece goes in for the ones before it
            if !self.satisfactions.init || end == from {
                return None;
            }
            end - 1
        } else {
            prefix_end(from, end, |tp| !has_end(tp))
        };
        Some(Alike { betas: Run::new(from, last), kind: AlikeKind::Skip })
    }

    /// The first and the last beta of a skipped run both lack a window end,
    /// or both have one, as the beta right after the run does, while the key
    /// covers something already, and the window ends of the three rise.
    #[cfg(any(test, debug_assertions, feature = "checks"))]
    fn check_alike(&mut self, a: &Alike, obs: &mut ObservationSequence) {
        let Run { lo, hi } = a.betas;
        let ends = [lo, hi, hi + 1].map(|tp| process_time_eventually_a_inf_in(tp, obs, self.interval));
        match ends {
            [None, None, _] => {}
            [Some(first), Some(last), Some(next)] => {
                assert!(self.satisfactions.init, "{a:?} skips while the key covers nothing");
                assert!(first <= last && last <= next, "{a:?}: window ends {ends:?}");
            }
            _ => panic!("{a:?}: window ends {ends:?}"),
        }
    }
}
