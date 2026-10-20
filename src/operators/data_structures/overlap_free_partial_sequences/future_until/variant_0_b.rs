use std::ops::Range;
use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::{overlap_0, update_time_subscribers};
use crate::operators::data_structures::observation_sequence::{InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::data_structures::observation_sequence::TimeMode::Future;
use crate::operators::data_structures::overlap_free_partial_sequences::future_shared_types::FutureSats0;
use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::select;
use crate::operators::data_structures::runs::record::Band;
use crate::operators::data_structures::overlap_free_partial_sequences::future_until::overlap_free_partial_sequence::{BetaAlphaSequence0};
use crate::operators::data_structures::overlap_free_partial_sequences::future_until::shared_functionalities::{init_sat_0, insert_beta_relevant_sequence};
use crate::operators::data_structures::overlap_free_partial_sequences::partial_sequence::PartialSequence;
use crate::operators::data_structures::runs::range_insert::{Placement, SubscriberKey};
use crate::building_blocks::fast_hash::FastMap as HashMap;
use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::drain_expired_sats_prefix;
use crate::operators::data_structures::overlap_free_partial_sequences::types::{FutureSat0};
use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::insert_alpha_subscribers_generic;
use crate::operators::data_structures::runs::fold::{fold_extend, Pending};
use crate::operators::data_structures::runs::rules::Until;
use crate::operators::data_structures::shared_functionalities::window_start_at_most_beta;
use crate::operators::data_structures::types::{CleanUp, combined_verdict};
use crate::operators::data_structures::types::CleanUp::Keep;
use crate::timeunits::TimeInterval;
use crate::types::{Intervals, TransmissionRange, Valuation};
use crate::types::Intervals::{Interval};

/// Every beta holds a record: its positions run from the first time point
/// that both its window and the alpha stretch before it reach up to the
/// beta. Inside a piece (`alike_until`) the first time points that the
/// betas' windows reach are equal or move with the betas, and so are the
/// starts of their alpha stretches, so the records rise with the betas.
impl SubscriberKey for BetaAlphaSequence0 {
    type Entry = FutureSats0;
    type Rules = Until;
    /// The alpha runs, the interval and the agenda ceiling.
    type Shared<'a> = (&'a PartialSequence, TimeInterval, &'a mut usize);

    fn split(&mut self) -> (Self::Shared<'_>, &mut HashMap<Valuation, FutureSats0>) {
        ((&self.satisfactions, self.interval, &mut self.tp_ceiling), &mut self.subscribers)
    }

    fn place((alpha, interval, _): &Self::Shared<'_>, tp: usize, obs_seq: &mut ObservationSequence) -> Placement<FutureSat0, ()> {
        let relevant_seq = insert_beta_relevant_sequence(alpha, tp);
        Placement::Places(insert_beta_compute_sat(relevant_seq, obs_seq, *interval, tp))
    }

    /// The agenda ceiling takes in every beta's time point, the anchor of its
    /// record.
    fn fold((_, _, tp_ceiling): &mut Self::Shared<'_>, tp: usize, _p: &Placement<FutureSat0, ()>) {
        **tp_ceiling = (**tp_ceiling).max(tp);
    }

    /// A beta's record reads the alpha stretch before it, the timestamp of
    /// its time point and that of the first time point its timestamp less b
    /// reaches.
    fn alike_until((alpha, interval, _): &Self::Shared<'_>, from: usize, to: usize, obs_seq: &mut ObservationSequence) -> usize {
        obs_seq.window_piece_end(from, to, &[0, -(interval.get_raw_end() as isize)]).min(alpha.piece_end(from))
    }
}

/// The record of the beta at `tp`: its positions end at the beta and start
/// at the lowest position its window lets them (`window_start_at_most_beta`),
/// or where the alpha stretch below it starts if that lies higher. Both
/// starts lie at or below the beta, so the record always holds the beta's
/// own position.
fn insert_beta_compute_sat(
    relevant_seq: Intervals,
    obs_seq: &mut ObservationSequence,
    interval: TimeInterval,
    tp: usize,
) -> FutureSat0 {
    let seq_low = if let Interval(seq_low, _) = relevant_seq {
        seq_low
    } else {
        tp
    };
    let capped_start = window_start_at_most_beta(tp, insert_alpha_compute_sat(obs_seq, interval, tp));
    let actual_out = overlap_0(seq_low, tp, capped_start, tp);
    init_sat_0(tp, seq_low, actual_out.start, actual_out.end)
}

pub fn insert_alpha_variant(
    beta_alpha: &mut BetaAlphaSequence0,
    tps: Vec<TransmissionRange>,
    obs_seq: &mut ObservationSequence,
) -> Vec<(Valuation, Vec<Range<usize>>)> {
    let new_intervals: Vec<_> = tps
        .into_iter()
        .filter_map(|range| beta_alpha.satisfactions.range_insert(range))
        .collect();

    let interval = beta_alpha.interval;
    insert_alpha_subscribers_generic(
        &mut beta_alpha.subscribers,
        new_intervals,
        |sats, new_interval| select(&sats.satisfactions, Band::UntilReach, new_interval),
        |sats, span, new_interval| insert_alpha_sats(sats, span, new_interval, interval, obs_seq),
    )
}

fn insert_alpha_sats(
    sats: &mut FutureSats0,
    span: Range<usize>,
    new_interval: Intervals,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
) -> Vec<Range<usize>> {
    let mut pending = Vec::with_capacity(span.len());
    for index in span {
        if let Some(new_lower) =
            insert_alpha_sats_update(sats, new_interval, interval, obs_seq, index)
        {
            pending.push(Pending::down(index, new_lower));
        }
    }
    fold_extend::<_, Until>(&mut sats.satisfactions, &pending).emitted
}

fn insert_alpha_sats_update(
    sats: &mut FutureSats0,
    new_interval: Intervals,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    index: usize,
) -> Option<usize> {
    let sat = sats.satisfactions.get_mut(index)?;
    let (lower, upper) = new_interval.flatten();
    if (lower >= sat.seq) || (sat.tp > upper && sat.tp != upper + 1) {
        return None;
    }

    sat.seq = lower;
    insert_alpha_compute_sat(obs_seq, interval, sat.tp)
        .filter(|&new_low| sat.lowest_out > sat.seq && new_low < sat.lowest_out)
        .map(|new_low| new_low.max(sat.seq))
}

/// The first time point that the window of the beta at `tp` certainly
/// reaches, by the timestamps known now; `None` while those leave the
/// window's start open, or no time point with a timestamp lies in the window.
/// Only time points with a timestamp count, so the answer can lie above the
/// beta. The alpha and time updates lower a record only below its lowest
/// output, which lies at or below its earliest beta, so such an answer lowers
/// nothing there.
fn insert_alpha_compute_sat(
    obs_seq: &mut ObservationSequence,
    interval: TimeInterval,
    tp: usize,
) -> Option<usize> {
    let (low_ts, up_ts) = obs_seq.new_associated_interval_tp(tp)?;
    let up_low = up_ts.saturating_sub(interval.get_raw_end());
    // Zero-width escape hatch (mirrors the a_b sibling's `up_ts == low_ts`
    // arm): when the timestamp is exact and the window collapses (UNTIL[0,0],
    // or the subtraction saturated at ts 0), equal-timestamp positions below
    // the beta are still valid outputs — query [up_low, up_ts] degenerates to
    // the exact-ts run.
    let valid = (up_low < low_ts) || (up_ts == low_ts);
    if !valid {
        return None;
    }
    match obs_seq.associated_interval_ts_exact(up_low, up_ts, Future) {
        InfinityIntervalsReturn::Literal(a) | InfinityIntervalsReturn::Interval(a, _) => Some(a),
        _ => None,
    }
}

pub fn update_time_variant(
    beta_alpha: &mut BetaAlphaSequence0,
    obs_seq: &mut ObservationSequence,
    relevant_range: Range<usize>,
    _tp: usize,
) -> Vec<(Valuation, Vec<Range<usize>>)> {
    if beta_alpha.satisfactions.is_empty() {
        return Vec::new();
    }
    let interval = beta_alpha.interval;
    update_time_subscribers(
        &mut beta_alpha.subscribers,
        |_| false,
        |sats| update_time_sats(sats, interval, obs_seq, &relevant_range),
    )
}

fn update_time_sats(
    sats: &mut FutureSats0,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    relevant_range: &Range<usize>,
) -> Vec<Range<usize>> {
    let new_interval = Interval(relevant_range.start, relevant_range.end);
    let Some(span) = select(&sats.satisfactions, Band::UntilReach, new_interval) else {
        return vec![];
    };
    let mut pending = Vec::with_capacity(span.len());
    for index in span {
        if let Some(new_lower) = time_update(sats, new_interval, interval, obs_seq, index) {
            pending.push(Pending::down(index, new_lower));
        }
    }
    fold_extend::<_, Until>(&mut sats.satisfactions, &pending).emitted
}

fn time_update(
    sats: &mut FutureSats0,
    new_interval: Intervals,
    interval: TimeInterval,
    obs_seq: &mut ObservationSequence,
    index: usize,
) -> Option<usize> {
    let sat = sats.satisfactions.get(index)?;
    let (lower, _) = new_interval.flatten();

    (lower <= sat.tp && sat.seq < sat.lowest_out)
        .then(|| insert_alpha_compute_sat(obs_seq, interval, sat.tp))
        .flatten()
        .filter(|&new_low| new_low < sat.lowest_out)
        .map(|new_low| new_low.max(sat.seq))
}

pub fn clean_up(
    beta_alpha: &mut BetaAlphaSequence0,
    frontier_tp: usize,
) -> CleanUp {
    beta_alpha.subscribers.retain(|_, subs| {
        drain_expired_sats_prefix(
            &mut subs.satisfactions,
            &mut subs.min_tp,
            // Expire on the OUTPUT top, not on `tp` (see FutureSat0): a merged
            // entry min-folds `tp` to the group's lowest beta while its emitted
            // output reaches `highest_out`. Dropping it early loses the record
            // of what was already emitted for those positions.
            |beta| beta.highest_out < frontier_tp,
            |fs| fs.tp,
        );
        !subs.satisfactions.is_empty()
    });

    let verdict = if beta_alpha.subscribers.is_empty() {
        CleanUp::CleanUp
    } else {
        Keep
    };
    if frontier_tp > 0 {
        beta_alpha.satisfactions.clean_up(frontier_tp - 1);
    }
    combined_verdict(
        verdict,
        if beta_alpha.satisfactions.satisfactions.is_empty() {
            CleanUp::CleanUp
        } else {
            Keep
        },
    )
}

#[cfg(test)]
mod test {
    use crate::operators::data_structures::observation_sequence::{ObservationSequence, TimeSeq, TimestampLookup};
    use crate::operators::data_structures::overlap_free_partial_sequences::future_until::overlap_free_partial_sequence::{
        BetaAlphaSequence0, OverlapFreePartialSequencesFuture,
    };
    use crate::operators::data_structures::overlap_free_partial_sequences::partial_sequence::PartialSequence;
    use crate::operators::data_structures::overlap_free_partial_sequences::types::FutureSat0;
    use crate::operators::future_temporal::future_shared_functionalities::until_message_selector;
    use crate::progress::time_message::TimeMessage;
    use crate::timeunits::{TimeInterval, TS};
    use crate::types::TransmissionRange::{Multiple, Single};
    use crate::types::Valuation;
    use std::collections::BTreeMap;

    /// Betas above alphas whose window start, by the timestamps known when
    /// they arrive, can lie above them: no time point at or below the beta
    /// has a timestamp yet and the first one above it carries timestamp 0;
    /// the store keeps only the history from a clean-up on (the betas of the
    /// records [3,4], [1,6] and 4, [2,3] above the alphas 0 to 2); the
    /// identity keeps the history from a clean-up on, without and with
    /// alphas. Every operation ends with the structure's run check. Once a
    /// beta is in, its own position has come out, and no position comes out
    /// twice. Where every timestamp is named in the end, the positions
    /// emitted are the time points where the formula holds.
    #[test]
    fn a_beta_whose_window_start_lies_above_it_gets_its_own_position() {
        #[derive(Clone, Copy, Debug)]
        enum Op {
            /// A time message: the time point and its timestamp.
            Name(usize, usize),
            /// The alphas at the time points of `lo..=hi`, as one range.
            Alphas(usize, usize),
            /// The betas at the time points of `lo..=hi`, one by one.
            Betas(usize, usize),
            /// The store's clean-up: it keeps the history from this time
            /// point on.
            CleanStore(usize),
        }
        use Op::{Alphas, Betas, CleanStore, Name};
        let store = [Name(0, 0), Name(2, 3), Name(4, 5), CleanStore(2)];
        let after_store = |records: &[Op]| store.iter().chain(records).copied().collect::<Vec<Op>>();
        // (lookup, script, the timestamps of every time point if the script
        // names them all and cleans nothing up)
        let scripts: Vec<(TimestampLookup, Vec<Op>, Option<Vec<usize>>)> = vec![
            (
                TimestampLookup::Given,
                vec![Name(2, 0), Alphas(0, 0), Betas(1, 1), Name(1, 0), Name(0, 0)],
                Some(vec![0, 0, 0]),
            ),
            (
                TimestampLookup::Given,
                vec![Name(3, 0), Alphas(0, 1), Betas(2, 2), Name(2, 0), Name(1, 0), Name(0, 0)],
                Some(vec![0, 0, 0, 0]),
            ),
            (TimestampLookup::Given, after_store(&[Alphas(0, 2), Betas(3, 4)]), None),
            (TimestampLookup::Given, after_store(&[Alphas(0, 2), Betas(1, 6)]), None),
            (TimestampLookup::Given, after_store(&[Alphas(0, 2), Betas(4, 4), Betas(2, 3)]), None),
            (TimestampLookup::Identity, vec![CleanStore(2), Betas(3, 12), Betas(0, 14)], None),
            (TimestampLookup::Identity, vec![CleanStore(2), Alphas(0, 14), Betas(3, 12), Betas(0, 14)], None),
        ];
        let tuple: Valuation = vec![];
        for b in [0, 1, 2, 3, 5] {
            let interval = TimeInterval::new(0, TS::new(b));
            for (lookup, script, stamps) in &scripts {
                let mut key = BetaAlphaSequence0 {
                    satisfactions: PartialSequence::empty(),
                    subscribers: Default::default(),
                    interval,
                    tp_ceiling: 0,
                };
                let mut obs = ObservationSequence::new(*lookup);
                let (mut alphas, mut betas) = (Vec::new(), Vec::new());
                let mut out: Vec<usize> = Vec::new();
                for op in script {
                    match *op {
                        Name(tp, ts) => {
                            let m = TimeMessage { lo: tp, hi: tp, ts };
                            obs.name(&m);
                            if let Some(r) = until_message_selector(&m, interval, &mut obs) {
                                let swept = key.insert_time_message(&mut obs, r, &m);
                                out.extend(swept.into_iter().flat_map(|(_, ranges)| ranges).flatten());
                            }
                        }
                        Alphas(lo, hi) => {
                            alphas.extend(lo..=hi);
                            let range = if lo == hi { Single(lo) } else { Multiple(lo, hi) };
                            let swept = key.insert_alpha(vec![range], &mut obs);
                            out.extend(swept.into_iter().flat_map(|(_, ranges)| ranges).flatten());
                        }
                        Betas(lo, hi) => {
                            for tp in lo..=hi {
                                betas.push(tp);
                                out.extend(key.insert_beta(&tuple, tp, &mut obs).into_iter().flatten());
                                assert!(out.contains(&tp), "b {b}, {script:?}: the beta at {tp} has not come out: {out:?}");
                            }
                        }
                        CleanStore(edge) => obs.clean_up_tp(edge),
                    }
                }
                let mut times: BTreeMap<usize, usize> = BTreeMap::new();
                out.iter().for_each(|&p| *times.entry(p).or_default() += 1);
                assert!(times.values().all(|&n| n == 1), "b {b}, {script:?}: a position came out twice: {times:?}");
                if let Some(stamps) = stamps {
                    // the formula holds at i when a beta at some j >= i lies
                    // at most b after it and every time point from i up to
                    // j, j excluded, is an alpha
                    let holds: Vec<usize> = (0..stamps.len())
                        .filter(|&i| {
                            betas.iter().any(|&j| {
                                j >= i && stamps[j] - stamps[i] <= b && (i..j).all(|k| alphas.contains(&k))
                            })
                        })
                        .collect();
                    assert_eq!(times.keys().copied().collect::<Vec<_>>(), holds, "b {b}, {script:?}");
                }
                if matches!(script[..], [Name(2, 0), Alphas(0, 0), ..]) {
                    // the beta's own position at once, the alpha's once its
                    // timestamp is known
                    assert_eq!(out, vec![1, 0], "b {b}");
                    let only = &key.subscribers[&tuple].satisfactions[..];
                    assert!(
                        matches!(only, [FutureSat0 { tp: 1, seq: 0, lowest_out: 0, highest_out: 1 }]),
                        "b {b}: {only:?}"
                    );
                }
            }
        }
    }
}
