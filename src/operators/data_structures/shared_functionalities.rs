use std::cmp::min;

use crate::operators::data_structures::observation_sequence::TimeMode::Future;
use crate::operators::data_structures::observation_sequence::{InfinityIntervalsReturn, ObservationSequence, TimeSeq};

// The folds of an optional highest and lowest time point, under the names
// the temporal structures call them by.
pub use crate::core::high_water::{fold_max as max_tp, fold_min as min_tp};

/// `opt` with `tp` folded in as a maximum (`max_tp`), and whether `tp` lies
/// above every value folded in before.
pub fn new_max_tp(opt: Option<usize>, tp: usize) -> (bool, Option<usize>) {
    (opt.is_none_or(|x| tp > x), max_tp(opt, tp))
}

/// The lowest position at which the window lets the record of the beta at
/// `beta_tp` start, under a future window that starts at 0, given the first
/// time point the beta's window certainly reaches by the timestamps known
/// now, if any: that time point, but the beta at the latest. EVENTUALLY
/// [0,b] starts its record there. UNTIL [0,b] starts it there, or at the
/// start of the alpha stretch below the beta if that lies higher. Such a
/// window always holds the beta's own time point, but only time points with
/// a timestamp count for it, so its first one can lie above the beta while
/// no time point at or below the beta has a timestamp yet; the record then
/// still holds the beta, its verdict comes out at once, and a later
/// timestamp can lower it.
pub fn window_start_at_most_beta(beta_tp: usize, window_start: Option<usize>) -> usize {
    window_start.map_or(beta_tp, |start| min(start, beta_tp))
}

/// Where the window of a beta starts under a future window from 0 to b, by
/// the timestamps known now (`window_start_0_b`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WindowStart {
    /// The beta's timestamp is not known exactly, and the window read from
    /// its highest possible value does not reach below its lowest one: where
    /// the window starts is not known yet.
    Unresolved,
    /// No timestamp bounds the beta's timestamp from above, or no time point
    /// with a timestamp lies in the window.
    Empty,
    /// The window starts at this time point.
    At(usize),
}

/// The first time point that the window of the beta at `beta_tp` certainly
/// reaches under a future window from 0 to `b`, by the timestamps known now:
/// the first one whose timestamp lies between the beta's highest possible
/// timestamp less `b` and that timestamp. With the beta's timestamp known
/// exactly every window answers, also one that holds that timestamp alone
/// (`b` is 0, or the timestamp is 0); otherwise only a window that reaches
/// below the lowest timestamp the beta can have. Only time points with a
/// timestamp count, so the start can lie above the beta while the beta's own
/// time point has none.
pub fn window_start_0_b(obs_seq: &mut ObservationSequence, b: usize, beta_tp: usize) -> WindowStart {
    let Some((low_ts, up_ts)) = obs_seq.new_associated_interval_tp(beta_tp) else {
        return WindowStart::Empty;
    };
    let up_low = up_ts.saturating_sub(b);
    if !(up_low < low_ts || up_ts == low_ts) {
        return WindowStart::Unresolved;
    }
    match obs_seq.associated_interval_ts_exact(up_low, up_ts, Future) {
        InfinityIntervalsReturn::Literal(a) | InfinityIntervalsReturn::Interval(a, _) => WindowStart::At(a),
        InfinityIntervalsReturn::Empty => WindowStart::Empty,
    }
}

/// The window-start queries of EVENTUALLY, UNTIL and NOT UNTIL from 0 to b,
/// as each was written before `window_start_0_b`, frozen: the oracles of
/// their tests, with the traces those run on.
#[cfg(test)]
pub(crate) mod legacy {
    use crate::operators::data_structures::observation_sequence::InfinityIntervalsReturn::{self, Interval, Literal};
    use crate::operators::data_structures::observation_sequence::TimeMode::Future;
    use crate::operators::data_structures::observation_sequence::{ObservationSequence, TimeSeq};
    use crate::operators::data_structures::overlap_free_partial_sequences::anti_partial_sequence::AntiIntervals;
    use crate::progress::time_message::TimeMessage;
    use crate::timeunits::{TimeInterval, TS};

    /// EVENTUALLY's `handle_eventually_time_0_b`.
    pub(crate) fn handle_eventually_time_0_b(
        beta_tp: usize,
        obs_seq: &mut ObservationSequence,
        interval: TimeInterval,
    ) -> Option<usize> {
        let (low_ts, up_ts) = obs_seq.new_associated_interval_tp(beta_tp)?;
        let up_low = up_ts.saturating_sub(interval.get_raw_end());
        if up_low >= low_ts && up_ts != low_ts {
            return Some(beta_tp);
        }
        match obs_seq.associated_interval_ts_exact(up_low, up_ts, Future) {
            Literal(a) | Interval(a, _) => Some(a),
            InfinityIntervalsReturn::Empty => None,
        }
    }

    /// UNTIL's `insert_alpha_compute_sat`.
    pub(crate) fn insert_alpha_compute_sat(
        obs_seq: &mut ObservationSequence,
        interval: TimeInterval,
        tp: usize,
    ) -> Option<usize> {
        let (low_ts, up_ts) = obs_seq.new_associated_interval_tp(tp)?;
        let up_low = up_ts.saturating_sub(interval.get_raw_end());
        let valid = (up_low < low_ts) || (up_ts == low_ts);
        if !valid {
            return None;
        }
        match obs_seq.associated_interval_ts_exact(up_low, up_ts, Future) {
            InfinityIntervalsReturn::Literal(a) | InfinityIntervalsReturn::Interval(a, _) => Some(a),
            _ => None,
        }
    }

    /// NOT UNTIL's `time_updates`.
    pub(crate) fn time_updates(
        tp: usize,
        extension: AntiIntervals,
        interval: TimeInterval,
        obs_seq: &mut ObservationSequence,
    ) -> Option<usize> {
        let Some((low_ts, up_ts)) = obs_seq.new_associated_interval_tp(tp) else {
            return None;
        };
        let up_low = up_ts.saturating_sub(interval.get_raw_end());
        let valid = (up_low < low_ts) || (up_ts == low_ts);
        if !valid {
            return None;
        }
        match obs_seq.associated_interval_ts_exact(up_low, up_ts, Future) {
            InfinityIntervalsReturn::Literal(a) | InfinityIntervalsReturn::Interval(a, _) => {
                Some(a.max(extension.lower()))
            }
            _ => None,
        }
    }

    /// Every trace of at most four time points from 0 whose timestamps start
    /// at 0 or 1 and rise by 0, 1 or 2, each time point named or not (1,037
    /// traces), under each window from 0 to b for b in 0..=3, with a beta at
    /// each time point up to two past the trace: `query` gets the time points
    /// named with their timestamps, the window and the beta's time point.
    pub(crate) fn for_each_query(mut query: impl FnMut(&[(usize, usize)], TimeInterval, usize)) {
        let mut stamps: Vec<Vec<usize>> = vec![Vec::new()];
        let mut longest: Vec<Vec<usize>> = vec![Vec::new()];
        for _ in 0..4 {
            longest = longest
                .iter()
                .flat_map(|s: &Vec<usize>| {
                    let next = match s.last() {
                        None => vec![0, 1],
                        Some(&ts) => vec![ts, ts + 1, ts + 2],
                    };
                    next.into_iter().map(move |ts| s.iter().copied().chain([ts]).collect::<Vec<usize>>())
                })
                .collect();
            stamps.extend(longest.iter().cloned());
        }
        let mut traces = 0;
        for s in &stamps {
            for named in 0..1usize << s.len() {
                let named: Vec<(usize, usize)> =
                    (0..s.len()).filter(|tp| named >> tp & 1 == 1).map(|tp| (tp, s[tp])).collect();
                traces += 1;
                for b in 0..=3 {
                    for tp in 0..s.len() + 2 {
                        query(&named, TimeInterval::new(0, TS::new(b)), tp);
                    }
                }
            }
        }
        assert_eq!(traces, 1037);
    }

    /// The observation sequence of the time points `named`, each with its
    /// timestamp, named in increasing order.
    pub(crate) fn observed(named: &[(usize, usize)]) -> ObservationSequence {
        let mut obs = ObservationSequence::init();
        for &(tp, ts) in named {
            obs.name(&TimeMessage { lo: tp, hi: tp, ts });
        }
        obs
    }
}

#[cfg(test)]
mod tests {
    use super::{legacy, window_start_0_b, WindowStart};

    /// The traces the three queries are compared on reach every answer of
    /// `window_start_0_b`.
    #[test]
    fn the_traces_reach_every_window_start() {
        let mut seen = [false; 3];
        legacy::for_each_query(|named, interval, tp| {
            let answer = window_start_0_b(&mut legacy::observed(named), interval.get_raw_end(), tp);
            seen[match answer {
                WindowStart::Unresolved => 0,
                WindowStart::Empty => 1,
                WindowStart::At(_) => 2,
            }] = true;
        });
        assert_eq!(seen, [true; 3]);
    }
}
