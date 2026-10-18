use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::data_structures::overlap_free_partial_sequences::anti_partial_sequence::{
    AntiIntervals, AntiPartialSequence, AntiSatisfactionDs,
};
use crate::operators::data_structures::overlap_free_partial_sequences::past_shared_types::{
    PastSats0, PastSatsA,
};
use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::time_update_neg;
use crate::operators::data_structures::overlap_free_partial_sequences::types::{PastSat0, PastSatA, PastSeqA};
use crate::parser::formula_syntax_tree::Constant;
use crate::timeunits::TimeInterval;
use crate::types::Valuation;
use crate::building_blocks::fast_hash::FastMap as HashMap;
use crate::operators::data_structures::shared_functionalities::{max_tp, min_tp};
use std::cmp::max;
use std::ops::Range;
use crate::operators::data_structures::runs::fold::{fold_extend, insert_run, Pending};
use crate::operators::data_structures::runs::record::insertion_point;
use crate::operators::data_structures::runs::rules::{NotSince, Since};
use crate::progress::settled::SettledCut;

/// Shared insert-beta for the negative-Since 0-shape variants (0_b, 0_inf).
#[inline]
pub fn insert_beta_neg_0(
    subscribers: &mut HashMap<Valuation, PastSats0>,
    tuple: &Valuation,
    tp: usize,
) -> Vec<Range<usize>> {
    let Some(beta) = subscribers.get_mut(tuple) else {
        let p = PastSats0 {
            satisfactions: vec![PastSat0 {
                tp,
                lowest_out: tp,
                seq: 0,
                highest_out: tp,
            }],
            min_tp: Some(tp),
            max_tp: Some(tp),
        };
        subscribers.insert(tuple.clone(), p);
        return vec![tp..tp + 1];
    };

    beta.min_tp = min_tp(beta.min_tp, tp);
    beta.max_tp = max_tp(beta.max_tp, tp);
    insert_run::<_, Since>(
        &mut beta.satisfactions,
        PastSat0 {
            tp,
            lowest_out: tp,
            seq: 0,
            highest_out: tp,
        },
    )
}

/// Shared insert-beta for the negative-Since a-shape variants (a_b, a_inf).
/// Fresh parked entries anchor their alpha-sequence at their own `tp` (no
/// alpha coverage observed yet), matching the positive a-variants'
/// `insert_beta_compute_sat` fallback (`seq = tp` when no adjacent alpha).
/// The a-variant `clean_up` reads this via `p.tp.min(p.seq)` to bound the
/// alpha anti-sequence GC; a `0` here would pin `min_tps` to 0 and disable
/// that GC whenever any parked entry exists.
#[inline]
pub fn insert_beta_neg_a(
    subscribers: &mut HashMap<Valuation, PastSatsA>,
    tuple: &Valuation,
    tp: usize,
) -> Vec<Range<usize>> {
    if let Some(beta) = subscribers.get_mut(tuple) {
        beta.min_tp = min_tp(beta.min_tp, tp);
        beta.max_tp = max_tp(beta.max_tp, tp);
        let res = insert_into_park(beta, PastSeqA { tp, seq: tp });
        res
    } else {
        let p = PastSatsA {
            satisfactions: vec![],
            min_tp: Some(tp),
            max_tp: Some(tp),
            parked: vec![PastSeqA { tp, seq: tp }],
        };
        subscribers.insert(tuple.clone(), p);
        vec![]
    }
}

pub fn insert_into_park(sats: &mut PastSatsA, sat: PastSeqA) -> Vec<Range<usize>> {
    sats.parked.insert(insertion_point(&sats.parked, sat.tp), sat);
    vec![]
}

/// Shared negative-Since compute_beta for the 0-lower-bound variants (0_b / 0_inf).
/// `make_update` maps (beta tp, alpha anti-interval) to the run's new
/// highest output (0_b: capped by the time window; 0_inf: the end of the
/// anti-interval).
pub(crate) fn compute_beta_neg_0<F>(
    subscribers: &mut HashMap<Vec<Constant>, PastSats0>,
    alpha_sats: &mut AntiPartialSequence,
    cut: &SettledCut,
    cursor: Option<&mut usize>,
    mut make_update: F,
) -> Vec<(Valuation, Vec<Range<usize>>)>
where
    F: FnMut(usize, AntiIntervals) -> Option<usize>,
{
    // Frontier-finality scan cursor (0_inf only; 0_b passes None because its
    // make_update consults obs_seq, whose answers refine as timestamps
    // resolve). The anti-sequence only ever punches alpha holes and alpha
    // data below the frontier is complete, so after a pass at frontier F
    // every scanned entry ends with lower = max(tp, highest_out) either at
    // F - 1 (frontier-capped, still live) or hole-capped: alpha holds at
    // lower + 1 < F, permanently, so past_from_to(lower + 1, _) is None on
    // every later pass. Skipping entries with lower < cursor is therefore
    // output-equivalent. Sole exception: a merge that swallowed a successor
    // whose own pending update was skipped by the index-matching cursor
    // leaves a live entity below F - 1; the fold reports that, and the
    // per-tuple fixpoint loop below immediately rescans until no pending
    // update is dropped, restoring the invariant within this call.
    let skip_below = cursor.as_ref().map_or(0, |c| **c);
    let mut result = Vec::new();
    for (tuple, beta) in subscribers.iter_mut() {
        // Scan + apply to a FIXPOINT within this call: when an extension
        // merges away a successor that had its own pending update, the fold
        // skips that update and reports it (`skipped`).
        // Deferring the redo to a later invocation is unsound under frontier
        // jumps (reverse delivery is one 0 -> EOS jump): the retained
        // capability is released and clean_up_0_b's gap-gated drain runs
        // before any rescan, silently losing the swallowed anchor's verdicts
        // (missing tp4-6 on data/OpenBugs/t12_min.csv), or a post-EOS rescan
        // emits with `cap = None` and panics. Rescanning re-reads only alpha
        // absence below alpha_frontier - evidence that is already complete -
        // so extra passes can never over-claim; each pass is equivalent to
        // one more invocation at a stationary frontier. Termination: a
        // dropped pass strictly shrank beta.satisfactions (>= 1 successor
        // merged away), so at most len() passes run.
        let mut res = Vec::new();
        loop {
            let mut updates = Vec::new();
            // Entries are sorted with pairwise-disjoint ascending output ranges
            // and ascending tp, so max(tp, highest_out) is monotone and the dead
            // prefix is a true prefix: resume via partition_point (a VALUE
            // cursor, immune to index shifts from merges and cleanup drains).
            let start = beta
                .satisfactions
                .partition_point(|b| max(b.tp, b.highest_out) < skip_below);
            for (index, b) in beta.satisfactions.iter().enumerate().skip(start) {
                let lower = max(b.tp, b.highest_out);
                // PER-RECORD bound. This entry's evidence window starts at
                // `lower + 1`, so its bound is the first live time-point at or
                // above that, and only entries whose window actually crosses a
                // gap are held back. `scan_end` is the tail: `lower` is monotone
                // ascending over the entries, so once it reaches the tail no
                // later entry can progress either and the scan may stop. An
                // entry whose window is empty (`bound == lower + 1`, i.e.
                // `lower + 1` is itself live) is skipped by `past_from_to`
                // returning None, which is how the old `lower >= frontier`
                // guard already handled its boundary case.
                if lower >= cut.scan_end() {
                    break;
                }

                let Some(intervals) = alpha_sats.past_from_to(lower + 1, cut.bound_from(lower + 1))
                else {
                    continue;
                };
                let Some(new_high) = make_update(b.tp, intervals) else {
                    continue;
                };
                updates.push(Pending::up(index, new_high));
            }
            let folded = fold_extend::<_, NotSince>(&mut beta.satisfactions, &updates);
            res.extend(folded.emitted);
            if !folded.skipped {
                break;
            }
        }
        if !res.is_empty() {
            result.push((tuple.clone(), res));
        }
    }
    if let Some(c) = cursor {
        // Every per-tuple loop above ran to a no-drop fixpoint, so the
        // swallowed-pending-update exception to frontier-finality cannot
        // survive this call and the cursor may always advance.
        // The cursor is PERMANENT, so it may only advance below the lowest
        // live time-point: an entry capped at an island can still progress
        // once that island clears, and skipping it forever would lose its
        // verdicts. With no islands `floor()` is the frontier, unchanged.
        *c = max(*c, cut.floor().saturating_sub(1));
    }
    result
}

/// Shared negative-Since compute_beta for the a-lower-bound variants (a_b / a_inf),
/// parameterized by the variant-specific `compute_sats` window computation.
/// The parked scan breaks early on `tp >= cut.scan_end()`: parked is sorted by
/// tp (binary insertion in insert_into_park), so all later entries fail too.
pub(crate) fn compute_beta_neg_a<F>(
    subscribers: &mut HashMap<Vec<Constant>, PastSatsA>,
    alpha_sats: &mut AntiPartialSequence,
    interval: TimeInterval,
    cut: &SettledCut,
    obs_seq: &mut ObservationSequence,
    compute_sats: F,
) -> Vec<(Valuation, Vec<Range<usize>>)>
where
    F: Fn(&mut ObservationSequence, TimeInterval, usize, AntiIntervals) -> Option<(usize, usize)>,
{
    let mut result = Vec::new();
    for (tuple, beta) in subscribers.iter_mut() {
        let mut remove: Vec<(usize, usize, usize)> = Vec::new();
        for (index, b) in beta.parked.iter().enumerate() {
            if b.tp >= cut.scan_end() {
                break;
            }
            let Some(intervals) = alpha_sats.past_from_to(b.tp + 1, cut.bound_from(b.tp + 1))
            else {
                continue;
            };
            let Some((new_low, new_up)) = compute_sats(obs_seq, interval, b.tp, intervals) else {
                continue;
            };
            remove.push((index, new_low, new_up));
        }

        // Single-pass drain: `remove` holds strictly ascending parked
        // indices, so one retain pass extracts the matched entries (PastSeqA
        // is Copy) and compacts the vec in O(n) — same removed set, same
        // survivor order, and the same ascending emission order as the old
        // remove(index - offset) loop, without its O(n) shift per removal.
        // inserting a run only touches beta.satisfactions, so
        // extracting first and inserting after is behaviorally identical to
        // the old interleaving.
        let mut extracted = Vec::with_capacity(remove.len());
        let mut hit = 0;
        let mut pos = 0;
        beta.parked.retain(|p| {
            let matched = hit < remove.len() && remove[hit].0 == pos;
            if matched {
                hit += 1;
                extracted.push(*p);
            }
            pos += 1;
            !matched
        });
        for ((_, new_low, new_high), seq) in remove.into_iter().zip(extracted) {
            let sat = PastSatA {
                prev_tp: seq.tp,
                current_tp: seq.tp,
                lowest_out: new_low,
                highest_out: new_high,
                seq: seq.seq,
            };
            result.push((tuple.clone(), insert_run::<_, Since>(&mut beta.satisfactions, sat)));
        }

        // Scan + apply to a fixpoint within this call (same reasoning as the
        // 0-shape compute_beta_neg_0): a dropped pending update leaves a
        // merged run under-extended below the frontier, and under a frontier
        // jump no later invocation can still emit for it (capability
        // released) nor will it survive GC's gap-gated drain. Rescanning
        // re-reads only alpha absence below each entry's own bound (complete
        // evidence), so extra passes cannot over-claim; a dropped pass
        // strictly shrank beta.satisfactions, so at most len() passes run.
        let mut res = Vec::new();
        loop {
            let mut updates = Vec::new();
            for (index, b) in beta.satisfactions.iter().enumerate() {
                let lower = max(b.current_tp, b.highest_out);
                if lower >= cut.scan_end() {
                    break;
                }
                let Some(intervals) = alpha_sats.past_from_to(lower + 1, cut.bound_from(lower + 1))
                else {
                    continue;
                };
                let Some((new_low, new_high)) =
                    time_update_neg(b.prev_tp, b.current_tp, intervals, interval, obs_seq, &compute_sats)
                else {
                    continue;
                };
                updates.push(Pending::both(index, new_low, new_high));
            }

            let folded = fold_extend::<_, NotSince>(&mut beta.satisfactions, &updates);
            res.extend(folded.emitted);
            if !folded.skipped {
                break;
            }
        }
        if !res.is_empty() {
            result.push((tuple.clone(), res));
        }
    }
    result
}

#[cfg(test)]
mod insert_merge_seq_tests {
    use super::*;

    // Regression for the 2026-07-15 missing-verdict bug: every insert's
    // merge must fold the merging sat's (and any absorbed successor's) `seq`
    // with max. Dropping it left merged runs with seq < tp whenever a beta
    // landed on an alpha gap adjacent to the predecessor's output range, and
    // the since band's reach test `seq + 1 >= lower` then skipped the run
    // for every later alpha — permanently losing all verdicts derivable via
    // that beta (repro: data/Regression/since_0b_beta_on_alpha_gap.csv).
    //
    // The records have no `==`: the tests compare fields.

    fn sats0(v: Vec<PastSat0>) -> PastSats0 {
        PastSats0 { satisfactions: v, min_tp: None, max_tp: None }
    }

    // The repro state: pred is the beta@0 run with alphas up to 3 (alpha gap
    // at 4), the fresh sat is beta@4 whose own alpha reach is 4. Adjacency
    // (3 + 1 == 4) makes it meet the run below it.
    #[test]
    fn pred_merge_keeps_fresh_sats_seq() {
        let mut betas = sats0(vec![PastSat0 { tp: 0, lowest_out: 0, seq: 3, highest_out: 3 }]);
        let ranges = insert_run::<_, Since>(
            &mut betas.satisfactions,
            PastSat0 { tp: 4, lowest_out: 4, seq: 4, highest_out: 4 },
        );
        assert_eq!(ranges, vec![4..5]);
        assert_eq!(betas.satisfactions.len(), 1);
        let run = &betas.satisfactions[0];
        assert_eq!((run.tp, run.lowest_out, run.highest_out), (4, 0, 4));
        // Pre-fix this stayed 3 (< tp): the run never connected to alpha 5.
        assert_eq!(run.seq, 4);
        assert!(run.seq >= run.tp, "merged run must keep seq >= tp");
    }

    // Succ merge: the fresh sat's alpha reach (8) exceeds the successor
    // run's (6); the merged run must adopt it.
    #[test]
    fn succ_merge_keeps_fresh_sats_seq() {
        let mut betas = sats0(vec![PastSat0 { tp: 6, lowest_out: 5, seq: 6, highest_out: 6 }]);
        let ranges = insert_run::<_, Since>(
            &mut betas.satisfactions,
            PastSat0 { tp: 2, lowest_out: 2, seq: 8, highest_out: 4 },
        );
        assert_eq!(ranges, vec![2..5]);
        assert_eq!(betas.satisfactions.len(), 1);
        let run = &betas.satisfactions[0];
        assert_eq!((run.tp, run.lowest_out, run.highest_out), (6, 2, 6));
        assert_eq!(run.seq, 8);
    }

    // Succ merge absorbing a further successor: the absorb loop must carry
    // the absorbed run's seq (9), not leave the first successor's (3).
    #[test]
    fn succ_absorb_loop_carries_absorbed_seq() {
        let mut betas = sats0(vec![
            PastSat0 { tp: 3, lowest_out: 3, seq: 3, highest_out: 3 },
            PastSat0 { tp: 8, lowest_out: 6, seq: 9, highest_out: 8 },
        ]);
        let ranges = insert_run::<_, Since>(
            &mut betas.satisfactions,
            PastSat0 { tp: 1, lowest_out: 1, seq: 7, highest_out: 7 },
        );
        assert_eq!(ranges, vec![1..3, 4..6]);
        assert_eq!(betas.satisfactions.len(), 1);
        let run = &betas.satisfactions[0];
        assert_eq!((run.tp, run.lowest_out, run.highest_out), (8, 1, 8));
        assert_eq!(run.seq, 9);
        assert!(run.seq >= run.tp, "merged run must keep seq >= tp");
    }

    // Bridging merge (pred + succ): the surviving element adopts the
    // successor chain's tp, so it must adopt its seq as well.
    #[test]
    fn pred_succ_bridge_carries_succ_seq() {
        let mut betas = sats0(vec![
            PastSat0 { tp: 0, lowest_out: 0, seq: 1, highest_out: 1 },
            PastSat0 { tp: 4, lowest_out: 3, seq: 6, highest_out: 6 },
        ]);
        let ranges = insert_run::<_, Since>(
            &mut betas.satisfactions,
            PastSat0 { tp: 2, lowest_out: 2, seq: 2, highest_out: 2 },
        );
        assert_eq!(ranges, vec![2..3]);
        assert_eq!(betas.satisfactions.len(), 1);
        let run = &betas.satisfactions[0];
        assert_eq!((run.tp, run.lowest_out, run.highest_out), (4, 0, 6));
        // Pre-fix this stayed 1 (the removed pred's seq): seq < tp again.
        assert_eq!(run.seq, 6);
        assert!(run.seq >= run.tp, "merged run must keep seq >= tp");
    }

    fn satsa(v: Vec<PastSatA>) -> PastSatsA {
        PastSatsA { satisfactions: v, parked: vec![], min_tp: None, max_tp: None }
    }

    // Bug 4 twin (2026-07-15): a pending extension that bridges into a
    // successor which ALSO has a pending update must report skipped=true so
    // compute_beta_neg_a rescans to a fixpoint within the same invocation —
    // the deferred-rescan design lost verdicts under frontier jumps (the
    // rescan never came: capability released + GC drained the
    // under-extended run in the same invocation).
    #[test]
    fn not_since_fold_reports_a_skipped_swallowed_extension() {
        let mut sats = satsa(vec![
            PastSatA { prev_tp: 1, current_tp: 1, lowest_out: 1, seq: 1, highest_out: 1 },
            PastSatA { prev_tp: 3, current_tp: 3, lowest_out: 3, seq: 3, highest_out: 3 },
            PastSatA { prev_tp: 7, current_tp: 7, lowest_out: 7, seq: 7, highest_out: 7 },
        ]);
        // (index, new_lowest, new_highest): extending run0 to 2 is adjacent to
        // run1 (lowest_out 3) -> run1 swallowed together with its pending (1,3,6).
        let folded = fold_extend::<_, NotSince>(&mut sats.satisfactions, &[Pending::both(0, 1, 2), Pending::both(1, 3, 6)]);
        let (ranges, skipped) = (folded.emitted, folded.skipped);
        assert!(skipped, "swallowed successor's pending update must be reported");
        assert_eq!(ranges, vec![2..3]);
        assert_eq!(sats.satisfactions.len(), 2);
        assert_eq!(sats.satisfactions[0].current_tp, 3);
        assert_eq!(sats.satisfactions[0].highest_out, 3);
    }

    #[test]
    fn not_since_fold_skips_nothing_on_disjoint_updates() {
        let mut sats = satsa(vec![
            PastSatA { prev_tp: 1, current_tp: 1, lowest_out: 1, seq: 1, highest_out: 1 },
            PastSatA { prev_tp: 7, current_tp: 7, lowest_out: 7, seq: 7, highest_out: 7 },
        ]);
        let folded = fold_extend::<_, NotSince>(&mut sats.satisfactions, &[Pending::both(0, 1, 3), Pending::both(1, 7, 8)]);
        let (ranges, skipped) = (folded.emitted, folded.skipped);
        assert!(!skipped);
        assert_eq!(ranges, vec![2..4, 8..9]);
        assert_eq!(sats.satisfactions.len(), 2);
    }
}
