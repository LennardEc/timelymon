//! The membership mode of a NOT SINCE key, windows from 0: where each of its
//! subscribers holds, read off the records and the key's alphas without
//! extending the records (past_temporal::not_since_family, for the sinks that
//! read membership).
//!
//! A record holds from its first output, the first of the adjacent betas it
//! merged, and its latest beta `tp` witnesses every later position: p > tp
//! holds while no alpha lies in (tp, p] and, for [0,b], ts(p) <= ts(tp) + b.
//! So the record stops at the first alpha after `tp` or at the first time
//! point whose timestamp exceeds ts(tp) + b, whichever comes first. Both are
//! monotone in `tp`, so the stops of a subscriber's records ascend with them.
//!
//! As the plain NOT SINCE, a record holds only where every timestamp the time
//! points can still have puts them within the window: one without a timestamp
//! lies between its dated neighbours, and a `tp` without one has the lowest
//! timestamp it can have. Where the timestamps cannot tell yet:
//! - no time point is dated beyond the deadline ts(tp) + b yet: the record is
//!   open, and the key is asked again once a timestamp passes it
//!   (`Membership::deadline`); until then every time point up to the highest
//!   dated one holds, and the sink releases nothing beyond it;
//! - time points without a timestamp lie right below the first dated beyond
//!   the deadline, or `tp` has none: the record stops where it surely holds no
//!   more, and the key is asked again from there (`Membership::next_change`),
//!   for as long as the timestamps can still move that.
//!
//! An alpha within where the window surely reaches decides the stop either
//! way; one beyond it is asked about again from there, since no deadline tells
//! when the timestamps reach it. An alpha that arrives later visits its key,
//! and a stop at or below what the sink released rests on settled evidence
//! only.
//!
//! A window starting above 0 places nothing: its betas stay parked, and each
//! parked beta j witnesses alone (`reach_a`). It holds from the first time
//! point surely dated at least ts(j) + a after it, to its stop as above, and
//! nowhere if an alpha comes first. As the plain NOT SINCE's, a beta without a
//! timestamp waits for its own. Where no time point is dated at ts(j) + a or
//! later yet, the key is asked again once one is; until then the sink releases
//! nothing beyond the highest dated one.

use crate::building_blocks::fast_hash::FastMap as HashMap;
use crate::operators::data_structures::observation_sequence::{ObservationSequence, TimeSeq};
use crate::operators::data_structures::overlap_free_partial_sequences::anti_partial_sequence::AntiPartialSequence;
use crate::operators::data_structures::overlap_free_partial_sequences::past_shared_types::{PastSats0, PastSatsA};
use crate::core::run::Run;
use crate::operators::data_structures::runs::parked::{Probe, StretchBound};
use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::drain_expired_sats_prefix;
use crate::operators::data_structures::types::CleanUp;
use crate::operators::framework::family::Holding;
use crate::operators::past_temporal::past_operators::resolved_ts;
use crate::progress::settled::SettledCut;
use crate::types::Valuation;

/// Where a key's subscribers hold, and when to ask the key again.
#[derive(Debug, Default)]
pub struct Membership {
    pub(crate) holding: Vec<(Valuation, Holding)>,
    /// The lowest time point from which a record's stop may become known
    /// without a deadline passing.
    pub(crate) next_change: Option<usize>,
    /// The earliest deadline, ts(tp) + b or ts(j) + a - 1, of a record waiting
    /// for a time point dated beyond it: a passing one asks the key again,
    /// which tells the next.
    pub(crate) deadline: Option<usize>,
    /// Told for every subscriber: the earliest decided stop of a subscriber's
    /// first record, from where `prune_0` can drop something (0 without
    /// subscribers: the alphas may go); `None` while every first record is
    /// open.
    pub(crate) first_stop: Option<usize>,
}

/// Where one record stops.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Stop {
    /// `None` while the record is open.
    at: Option<usize>,
    recheck: Option<usize>,
    deadline: Option<usize>,
}

/// The stop of the record whose latest beta is `tp`, over the window [0,b]
/// (`b` of `None`: [0,*)).
fn stop_of(tp: usize, alphas: &AntiPartialSequence, b: Option<usize>, obs: &mut ObservationSequence) -> Stop {
    let alpha = alphas.first_alpha_after(tp);
    let decided = |at| Stop { at, recheck: None, deadline: None };
    let Some(b) = b else {
        return decided(alpha);
    };
    // The deadline from tp's timestamp, or from the lowest it can have, which
    // can still rise.
    let (low, dated) = match resolved_ts(obs, tp) {
        Some(ts) => (ts, true),
        None => match obs.new_associated_interval_tp(tp) {
            Some((low, _)) => (low, false),
            None => return Stop { at: None, recheck: Some(tp + 1), deadline: None },
        },
    };
    let Some(d) = low.checked_add(b) else {
        return decided(alpha);
    };
    // Every time point below `surely_in` lies within the window; the first
    // dated beyond the deadline, if any, is `beyond`.
    let (surely_in, beyond) = match obs.first_resolved_beyond(d) {
        None => (obs.highest_resolved_tp().map_or(tp, |h| h.max(tp)) + 1, None),
        Some(q) => (obs.undated_run_below(q).max(tp + 1), Some(q)),
    };
    if let Some(a) = alpha.filter(|&a| a <= surely_in) {
        return decided(Some(a));
    }
    match beyond {
        Some(q) if dated && surely_in == q => decided(Some(alpha.map_or(q, |a| a.min(q)))),
        // Where it surely holds no more, until the timestamps tell.
        Some(_) => Stop { at: Some(surely_in), recheck: Some(surely_in), deadline: None },
        None => {
            let recheck = (alpha.is_some() || !dated).then_some(surely_in);
            Stop { at: None, recheck, deadline: Some(d) }
        }
    }
}

/// The union of the stretches `[start, stop)` in ascending order of start.
fn union(stretches: impl IntoIterator<Item = (usize, Option<usize>)>) -> Holding {
    let mut out: Holding = Vec::new();
    for (start, stop) in stretches {
        match out.last_mut() {
            Some((_, last)) if last.map_or(true, |e| e >= start) => {
                *last = match (*last, stop) {
                    (Some(e), Some(s)) => Some(e.max(s)),
                    _ => None,
                };
            }
            _ => out.push((start, stop)),
        }
    }
    out
}

/// The membership of `tuple`'s subscriber, or of every subscriber.
pub(crate) fn membership_0(
    subscribers: &HashMap<Valuation, PastSats0>,
    alphas: &AntiPartialSequence,
    b: Option<usize>,
    tuple: Option<&Valuation>,
    obs: &mut ObservationSequence,
) -> Membership {
    let mut out = Membership::default();
    let mut one = |tuple: &Valuation, subs: &PastSats0, out: &mut Membership| {
        let mut stretches = Vec::with_capacity(subs.satisfactions.len());
        for (n, record) in subs.satisfactions.iter().enumerate() {
            let stop = stop_of(record.tp, alphas, b, obs);
            out.next_change = match (out.next_change, stop.recheck) {
                (Some(n), Some(r)) => Some(n.min(r)),
                (n, r) => n.or(r),
            };
            out.deadline = min_present(out.deadline, stop.deadline);
            if n == 0 && stop.recheck.is_none() {
                out.first_stop = match (out.first_stop, stop.at) {
                    (Some(f), Some(at)) => Some(f.min(at)),
                    (f, at) => f.or(at),
                };
            }
            stretches.push((record.lowest_out, stop.at));
        }
        out.holding.push((tuple.clone(), union(stretches)));
    };
    match tuple {
        Some(t) => {
            if let Some(subs) = subscribers.get(t) {
                one(t, subs, &mut out);
            }
        }
        None => {
            for (t, subs) in subscribers {
                one(t, subs, &mut out);
            }
            if subscribers.is_empty() {
                out.first_stop = Some(0);
            }
        }
    }
    out
}

/// Drops the records whose stop is decided and whose stretch
/// `[lowest_out, stop)` holds no time point the sink still owes (`owed`): no
/// question can read them, and the sink asks or is told only at owed time
/// points. The drop is a prefix of each subscriber's records, so a record
/// that holds an owed time point keeps the later ones too. Then the
/// subscribers left without one go, and the alphas that no record left and
/// no beta still to come reads: those at or below the lowest record left and
/// at or below `read_floor`, below which no beta can still come and no owed
/// time point lies, since a beta still to come reads only the alphas after
/// it. Also returns the key's `Membership::first_stop` afterwards.
pub(crate) fn prune_0(
    subscribers: &mut HashMap<Valuation, PastSats0>,
    alphas: &mut AntiPartialSequence,
    b: Option<usize>,
    owed: &SettledCut<'_>,
    read_floor: usize,
    obs: &mut ObservationSequence,
) -> (CleanUp, Option<usize>) {
    let mut first_stop: Option<usize> = None;
    subscribers.retain(|_, subs| {
        // The stop of the first record kept: the last one the drain asks.
        let mut kept = None;
        drain_expired_sats_prefix(
            &mut subs.satisfactions,
            &mut subs.min_tp,
            |record| {
                // A stop the timestamps can still move stays.
                let stop = stop_of(record.tp, alphas, b, obs);
                let drop = stop.recheck.is_none() && stop.at.is_some_and(|at| owed.bound_from(record.lowest_out) >= at);
                kept = (!drop).then_some(stop);
                drop
            },
            |record| record.tp,
        );
        if let Some(Stop { at: Some(at), recheck: None, .. }) = kept {
            first_stop = Some(first_stop.map_or(at, |f| f.min(at)));
        }
        !subs.satisfactions.is_empty()
    });
    let lowest = subscribers.values().filter_map(|subs| subs.satisfactions.first().map(|r| r.tp)).min();
    let through = lowest.map_or(read_floor, |l| l.min(read_floor));
    if through > 0 {
        alphas.forget_alpha_through(through);
    }
    if subscribers.is_empty() && alphas.holds_no_alpha() {
        (CleanUp::CleanUp, None)
    } else if subscribers.is_empty() {
        (CleanUp::Keep, Some(0))
    } else {
        (CleanUp::Keep, first_stop)
    }
}

fn min_present(a: Option<usize>, b: Option<usize>) -> Option<usize> {
    match (a, b) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    }
}

/// Where the parked beta at `j` makes its subscriber hold, a window [a,b]
/// with a > 0 (`b` of `None`: [a,*)), and when to ask again.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Reach {
    /// `[start, stop)`, a stop of `None` while it has not stopped; `None`
    /// where the beta holds nowhere (yet).
    stretch: Option<(usize, Option<usize>)>,
    recheck: Option<usize>,
    /// The start's deadline ts(j) + a - 1 and the stop's ts(j) + b.
    deadlines: [Option<usize>; 2],
}

impl Reach {
    /// For a reach the timestamps can no longer move: where it has ended at
    /// the latest (0 for one that holds nowhere).
    fn ended_by(&self) -> Option<usize> {
        if self.recheck.is_some() || self.deadlines.iter().any(Option::is_some) {
            return None;
        }
        match self.stretch {
            None => Some(0),
            Some((_, stop)) => stop,
        }
    }
}

/// The reach of the parked beta at `j` (module doc).
fn reach_a(j: usize, alphas: &AntiPartialSequence, a: usize, b: Option<usize>, obs: &mut ObservationSequence) -> Reach {
    let never = Reach { stretch: None, recheck: None, deadlines: [None, None] };
    let Some(ts) = resolved_ts(obs, j) else {
        return Reach { recheck: Some(j + 1), ..never };
    };
    let Some(from) = ts.checked_add(a - 1) else {
        return never;
    };
    // The first time point dated at ts + a or later; time points without a
    // timestamp right below it may still be, and are asked about again.
    let (start, start_recheck) = match obs.first_resolved_beyond(from) {
        None => return Reach { deadlines: [Some(from), None], ..never },
        Some(q) => {
            let undated_from = obs.undated_run_below(q).max(j + 1);
            (q, (undated_from < q).then_some(undated_from))
        }
    };
    let stop = stop_of(j, alphas, b, obs);
    let stretch = match stop.at {
        Some(at) if at <= start => None,
        at => Some((start, at)),
    };
    Reach { stretch, recheck: min_present(start_recheck, stop.recheck), deadlines: [None, stop.deadline] }
}

/// The membership of `tuple`'s subscriber, or of every subscriber, a window
/// starting above 0: from its parked betas.
pub(crate) fn membership_a(
    subscribers: &HashMap<Valuation, PastSatsA>,
    alphas: &AntiPartialSequence,
    a: usize,
    b: Option<usize>,
    tuple: Option<&Valuation>,
    obs: &mut ObservationSequence,
) -> Membership {
    let mut out = Membership::default();
    // A parked beta beyond the highest dated time point holds nowhere yet
    // (its start lies beyond it too): the members of a run are read up to
    // there, which under the identities is the highest time point named, and
    // the key is asked again from the first one beyond.
    let dated_to = obs.highest_resolved_tp();
    let mut one = |tuple: &Valuation, subs: &PastSatsA, out: &mut Membership| {
        let mut stretches = Vec::new();
        for run in subs.parked.runs() {
            let (lo, hi) = (run.betas.lo, run.betas.hi);
            let read_to = dated_to.and_then(|d| (d >= lo).then_some(hi.min(d)));
            if let Some(to) = read_to {
                for j in lo..=to {
                    let reach = reach_a(j, alphas, a, b, obs);
                    out.next_change = min_present(out.next_change, reach.recheck);
                    out.deadline = reach.deadlines.into_iter().fold(out.deadline, min_present);
                    out.first_stop = min_present(out.first_stop, reach.ended_by());
                    stretches.extend(reach.stretch);
                }
            }
            if read_to.map_or(true, |to| to < hi) {
                let beyond = read_to.map_or(lo, |to| to + 1);
                out.next_change = min_present(out.next_change, Some(beyond + 1));
            }
        }
        stretches.sort_unstable();
        out.holding.push((tuple.clone(), union(stretches)));
    };
    match tuple {
        Some(t) => {
            if let Some(subs) = subscribers.get(t) {
                one(t, subs, &mut out);
            }
        }
        None => {
            for (t, subs) in subscribers {
                one(t, subs, &mut out);
            }
            if subscribers.is_empty() {
                out.first_stop = Some(0);
            }
        }
    }
    out
}

/// `prune_0` for a window starting above 0: the parked betas whose reach has
/// ended and holds no time point the sink still owes go, wherever they lie
/// in the list, and so do those that hold nowhere.
pub(crate) fn prune_a(
    subscribers: &mut HashMap<Valuation, PastSatsA>,
    alphas: &mut AntiPartialSequence,
    a: usize,
    b: Option<usize>,
    owed: &SettledCut<'_>,
    read_floor: usize,
    obs: &mut ObservationSequence,
) -> (CleanUp, Option<usize>) {
    let mut first_stop: Option<usize> = None;
    // The members beyond the highest dated time point are kept whole
    // (`membership_a`).
    let dated_to = obs.highest_resolved_tp();
    subscribers.retain(|_, subs| {
        subs.parked.drop_dead(|rest: Run, _: &mut StretchBound| {
            let j = rest.lo;
            if dated_to.map_or(true, |d| j > d) {
                return (rest.hi, Probe::<()>::Waiting);
            }
            let reach = reach_a(j, alphas, a, b, obs);
            let ended = reach.ended_by();
            let unread = |e: usize| reach.stretch.map_or(true, |(start, _)| owed.bound_from(start) >= e);
            if ended.is_some_and(unread) {
                (j, Probe::Dead)
            } else {
                first_stop = min_present(first_stop, ended);
                (j, Probe::Waiting)
            }
        });
        subs.min_tp = subs.parked.first().map(|(tp, _)| tp);
        !subs.parked.is_empty()
    });
    let lowest = subscribers.values().filter_map(|subs| subs.parked.first().map(|(tp, _)| tp)).min();
    let through = lowest.map_or(read_floor, |l| l.min(read_floor));
    if through > 0 {
        alphas.forget_alpha_through(through);
    }
    if subscribers.is_empty() && alphas.holds_no_alpha() {
        (CleanUp::CleanUp, None)
    } else if subscribers.is_empty() {
        (CleanUp::Keep, Some(0))
    } else {
        (CleanUp::Keep, first_stop)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn alphas(at: &[usize]) -> AntiPartialSequence {
        use crate::operators::data_structures::overlap_free_partial_sequences::anti_partial_sequence::AntiSatisfactionDs;
        let mut seq = AntiPartialSequence::empty();
        for &tp in at {
            seq.insert(tp);
        }
        seq
    }

    #[test]
    fn the_first_alpha_after_a_time_point() {
        let seq = alphas(&[3, 4, 9]);
        assert_eq!(seq.first_alpha_after(0), Some(3));
        assert_eq!(seq.first_alpha_after(2), Some(3));
        assert_eq!(seq.first_alpha_after(3), Some(4));
        assert_eq!(seq.first_alpha_after(4), Some(9));
        assert_eq!(seq.first_alpha_after(9), None);
        assert_eq!(alphas(&[]).first_alpha_after(5), None);
        assert_eq!(alphas(&[0]).first_alpha_after(0), None);
    }

    /// ts = tp on `0..n`.
    fn stamped(n: usize) -> ObservationSequence {
        use crate::operators::data_structures::observation_sequence::TimeSeq;
        let mut obs = ObservationSequence::init();
        for tp in 0..n {
            obs.insert(tp, tp);
        }
        obs
    }

    /// One subscriber's records at the latest betas `tps`, each from its own
    /// beta.
    fn records(tps: &[usize]) -> PastSats0 {
        use crate::operators::data_structures::overlap_free_partial_sequences::types::PastSat0;
        let satisfactions: Vec<PastSat0> = tps.iter().map(|&tp| PastSat0 { tp, lowest_out: tp, seq: tp, highest_out: tp }).collect();
        PastSats0 { min_tp: tps.first().copied(), max_tp: tps.last().copied(), satisfactions }
    }

    /// [0,5], ts = tp, one subscriber with records at 1 (to the alpha at 3:
    /// it holds on [1, 3)) and at 8 (to the alpha at 12: [8, 12)). The sink
    /// owes 0, 10 and everything from 30 on: the first record holds no owed
    /// time point and goes, the second holds 10 and stays, for the question
    /// at 10. Owing everything from 0 on, as a prefix at 0 does, both stay.
    #[test]
    fn a_record_goes_once_no_owed_time_point_reads_it() {
        use crate::progress::settled::SettledView;
        use crate::types::TDataTime;
        use timely::progress::Antichain;
        let owed = SettledView::read(&[Antichain::from(vec![TDataTime::TimePoint(0), TDataTime::TimePoint(10), TDataTime::open(30)]).borrow()]);
        let v: Valuation = vec![crate::parser::formula_syntax_tree::Constant::Int(1)];
        for (owed, kept) in [(owed, vec![8]), (SettledView::scalar(0), vec![1, 8])] {
            let mut subscribers: HashMap<Valuation, PastSats0> = HashMap::default();
            subscribers.insert(v.clone(), records(&[1, 8]));
            let mut seq = alphas(&[3, 12]);
            let mut obs = stamped(40);
            let floor = owed.floor().unwrap_or(usize::MAX);
            let (clean, _) = prune_0(&mut subscribers, &mut seq, Some(5), &owed.cut(usize::MAX), floor, &mut obs);
            assert_eq!(clean, CleanUp::Keep);
            let left: Vec<usize> = subscribers[&v].satisfactions.iter().map(|r| r.tp).collect();
            assert_eq!(left, kept, "owed {owed:?}");
        }
    }

    /// `prune_0` as it was, with a released prefix: the records that
    /// stopped at or below `released` go, and the alphas through the lowest
    /// record left and `released`.
    fn prune_0_released(
        subscribers: &mut HashMap<Valuation, PastSats0>,
        alphas: &mut AntiPartialSequence,
        b: Option<usize>,
        released: usize,
        obs: &mut ObservationSequence,
    ) -> (CleanUp, Option<usize>) {
        let mut first_stop: Option<usize> = None;
        subscribers.retain(|_, subs| {
            let mut kept = None;
            drain_expired_sats_prefix(
                &mut subs.satisfactions,
                &mut subs.min_tp,
                |record| {
                    let stop = stop_of(record.tp, alphas, b, obs);
                    let drop = stop.recheck.is_none() && stop.at.is_some_and(|at| at <= released);
                    kept = (!drop).then_some(stop);
                    drop
                },
                |record| record.tp,
            );
            if let Some(Stop { at: Some(at), recheck: None, .. }) = kept {
                first_stop = Some(first_stop.map_or(at, |f| f.min(at)));
            }
            !subs.satisfactions.is_empty()
        });
        let lowest = subscribers.values().filter_map(|subs| subs.satisfactions.first().map(|r| r.tp)).min();
        let through = lowest.map_or(released, |l| l.min(released));
        if through > 0 {
            alphas.forget_alpha_through(through);
        }
        if subscribers.is_empty() && alphas.holds_no_alpha() {
            (CleanUp::CleanUp, None)
        } else if subscribers.is_empty() {
            (CleanUp::Keep, Some(0))
        } else {
            (CleanUp::Keep, first_stop)
        }
    }

    /// Owing the open tail from `released`, as a sink that releases a prefix
    /// does, `prune_0` drops exactly what it dropped with that prefix: random
    /// subscribers, records, alphas and timestamps (some missing), windows
    /// [0,b] and [0,*), and every `released` up to past the last time point.
    #[test]
    fn owing_the_tail_from_released_drops_what_the_released_prefix_dropped() {
        use crate::operators::data_structures::observation_sequence::TimeSeq;
        use crate::progress::settled::SettledView;
        let mut state = 0x2f6b_9d1e_5a37_c481u64;
        let mut next = move |m: usize| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state % m as u64) as usize
        };
        const N: usize = 30;
        for _ in 0..3_000 {
            let b = [None, Some(0), Some(2), Some(5)][next(4)];
            let mut subscribers: HashMap<Valuation, PastSats0> = HashMap::default();
            for s in 0..next(4) {
                let mut tps: Vec<usize> = (0..next(5)).map(|_| next(N)).collect();
                tps.sort_unstable();
                tps.dedup();
                if !tps.is_empty() {
                    subscribers.insert(vec![crate::parser::formula_syntax_tree::Constant::Int(s as i64)], records(&tps));
                }
            }
            let alpha_at: Vec<usize> = {
                let mut a: Vec<usize> = (0..next(6)).map(|_| next(N)).collect();
                a.sort_unstable();
                a.dedup();
                a
            };
            let mut stamps = Vec::new();
            let mut ts = 0;
            for tp in 0..N {
                ts += next(3);
                if next(6) != 0 {
                    stamps.push((tp, ts));
                }
            }
            let observed = || {
                let mut obs = ObservationSequence::init();
                for &(tp, ts) in &stamps {
                    obs.insert(tp, ts);
                }
                obs
            };
            let released = next(N + 4);
            let (mut subs_new, mut subs_old) = (subscribers.clone(), subscribers);
            let (mut alphas_new, mut alphas_old) = (alphas(&alpha_at), alphas(&alpha_at));
            let (mut obs_new, mut obs_old) = (observed(), observed());
            let owed = SettledView::scalar(released);
            let got = prune_0(&mut subs_new, &mut alphas_new, b, &owed.cut(usize::MAX), released, &mut obs_new);
            let expected = prune_0_released(&mut subs_old, &mut alphas_old, b, released, &mut obs_old);
            assert_eq!(got, expected, "released {released}, b {b:?}");
            assert_eq!(alphas_new, alphas_old, "released {released}, b {b:?}");
            let tps = |subs: &HashMap<Valuation, PastSats0>| {
                let mut all: Vec<(Valuation, Vec<usize>)> = subs.iter().map(|(k, s)| (k.clone(), s.satisfactions.iter().map(|r| r.tp).collect())).collect();
                all.sort();
                all
            };
            assert_eq!(tps(&subs_new), tps(&subs_old), "released {released}, b {b:?}");
        }
    }

    #[test]
    fn stretches_merge_where_they_meet() {
        assert_eq!(union([(1, Some(3)), (3, Some(5)), (7, Some(8))]), vec![(1, Some(5)), (7, Some(8))]);
        assert_eq!(union([(1, Some(4)), (2, None), (9, Some(10))]), vec![(1, None)]);
        assert_eq!(union([(1, Some(9)), (2, Some(4))]), vec![(1, Some(9))]);
    }
}
