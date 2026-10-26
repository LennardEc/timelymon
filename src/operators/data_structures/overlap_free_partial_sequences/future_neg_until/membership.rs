//! The membership mode of a NOT UNTIL key: where each of its subscribers
//! holds, read off the betas once A, C and the timestamps are complete below
//! them, and told once (future_temporal::not_until_family, for the sinks that
//! read membership).
//!
//! `(NOT A) UNTIL_[a,b] C` holds at i for a valuation v of C when a C of v at
//! some j >= i lies in the window (ts(j) - ts(i) in [a, b]) and no A of v's key
//! lies in [i, j). So a C of v at j makes v hold on one stretch, its REACH:
//! from the later of the first time point dated at ts(j) - b or later and the
//! one after the last A of the key before j, up to the last time point at or
//! before j dated at ts(j) - a or earlier (j itself for a = 0). A reach reads
//! nothing at or after j, so once everything is complete below j it is final:
//! the key tells it and forgets the beta. A beta without a timestamp there
//! reaches nothing, and a time point without one is surely in no window.
//!
//! Windows from 0 keep a subscriber's betas as runs of adjacent ones
//! (`negated_beta_0`); windows starting above 0 park them. Either way the
//! betas below the complete prefix are read one by one and leave.

use crate::building_blocks::fast_hash::FastMap as HashMap;
use crate::core::run::Run;
use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::data_structures::overlap_free_partial_sequences::anti_partial_sequence::AntiPartialSequence;
use crate::operators::data_structures::overlap_free_partial_sequences::future_shared_types::{FutureSats0, FutureSatsA};
use crate::operators::data_structures::runs::parked::{Probe, StretchBound};
use crate::operators::framework::family::Holding;
use crate::operators::past_temporal::past_operators::resolved_ts;
use crate::types::Valuation;

/// The reach of the beta at `j` over [a,b] (`b` of `None`: [a,*)), first and
/// last time point; `None` where it is empty.
fn reach(j: usize, alphas: &AntiPartialSequence, a: usize, b: Option<usize>, obs: &mut ObservationSequence) -> Option<(usize, usize)> {
    let after_alpha = j.checked_sub(1).and_then(|before| alphas.alpha_at_or_below(before)).map_or(0, |alpha| alpha + 1);
    let ts = resolved_ts(obs, j)?;
    let last = if a == 0 {
        j
    } else {
        // The last time point dated at ts - a or earlier.
        let at_most = ts.checked_sub(a)?;
        let dated = match obs.first_resolved_beyond(at_most) {
            Some(q) => obs.undated_run_below(q).checked_sub(1)?,
            None => obs.highest_resolved_tp()?,
        };
        resolved_ts(obs, dated).filter(|&t| t <= at_most)?;
        dated.min(j)
    };
    let first = match b {
        None => 0,
        Some(b) => match ts.checked_sub(b) {
            Some(from) if from > 0 => obs.first_resolved_beyond(from - 1).unwrap_or(j),
            _ => obs.first_resolved_tp(0).unwrap_or(j),
        },
    };
    let first = first.max(after_alpha);
    (first <= last).then_some((first, last))
}

/// The union of the stretches `[start, stop)` in ascending order of start.
fn union(mut stretches: Vec<(usize, usize)>) -> Holding {
    stretches.sort_unstable();
    let mut out: Vec<(usize, usize)> = Vec::new();
    for (start, stop) in stretches {
        match out.last_mut() {
            Some((_, last)) if *last >= start => *last = (*last).max(stop),
            _ => out.push((start, stop)),
        }
    }
    out.into_iter().map(|(start, stop)| (start, Some(stop))).collect()
}

/// The reaches of the betas below `complete` (every one: `None`), per
/// subscriber, windows from 0; those betas leave their runs.
pub(crate) fn tell_below_0(
    subscribers: &mut HashMap<Valuation, FutureSats0>,
    alphas: &AntiPartialSequence,
    b: Option<usize>,
    complete: Option<usize>,
    obs: &mut ObservationSequence,
) -> Vec<(Valuation, Holding)> {
    let below = complete.unwrap_or(usize::MAX);
    let mut told = Vec::new();
    subscribers.retain(|tuple, subs| {
        let mut stretches = Vec::new();
        // A run's betas are its witnesses `tp..=highest_out`; unextended, its
        // outputs start at its first witness, and a cut moves both.
        subs.satisfactions.retain_mut(|run| {
            if run.tp >= below {
                return true;
            }
            let to = run.highest_out.min(below - 1);
            for j in run.tp..=to {
                stretches.extend(reach(j, alphas, 0, b, obs).map(|(first, last)| (first, last + 1)));
            }
            if to < run.highest_out {
                run.tp = to + 1;
                run.lowest_out = to + 1;
                true
            } else {
                false
            }
        });
        subs.min_tp = subs.satisfactions.iter().map(|run| run.tp).min();
        if !stretches.is_empty() {
            told.push((tuple.clone(), union(stretches)));
        }
        !subs.satisfactions.is_empty()
    });
    told
}

/// The same for a window starting above 0: the parked betas below
/// `complete` leave the list.
pub(crate) fn tell_below_a(
    subscribers: &mut HashMap<Valuation, FutureSatsA>,
    alphas: &AntiPartialSequence,
    a: usize,
    b: Option<usize>,
    complete: Option<usize>,
    obs: &mut ObservationSequence,
) -> Vec<(Valuation, Holding)> {
    let below = complete.unwrap_or(usize::MAX);
    let mut told = Vec::new();
    subscribers.retain(|tuple, subs| {
        let mut stretches = Vec::new();
        subs.parked.drop_dead(|rest: Run, _: &mut StretchBound| {
            if rest.lo >= below {
                return (rest.hi, Probe::<()>::Waiting);
            }
            let to = rest.hi.min(below - 1);
            for j in rest.lo..=to {
                stretches.extend(reach(j, alphas, a, b, obs).map(|(first, last)| (first, last + 1)));
            }
            (to, Probe::Dead)
        });
        subs.min_tp = subs.parked.first().map(|(tp, _)| tp);
        if !stretches.is_empty() {
            told.push((tuple.clone(), union(stretches)));
        }
        !subs.parked.is_empty()
    });
    told
}

/// Forgets the alphas no beta still to come reads: a beta at or above
/// `complete` reads only the last alpha before it, which lies at or above
/// `complete` or is the last one below it.
pub(crate) fn forget_alphas_below(alphas: &mut AntiPartialSequence, complete: usize) {
    if let Some(latest) = complete.checked_sub(1).and_then(|last| alphas.alpha_at_or_below(last)).filter(|&l| l > 0) {
        alphas.forget_alpha_through(latest - 1);
    }
}
