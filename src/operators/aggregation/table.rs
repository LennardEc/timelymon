//! The groups of an aggregation, the plain grouped one and the temporal ones
//! (SINCE, ONCE and their LETPAST twins, UNTIL and EVENTUALLY): one
//! aggregation sequence of the term per group, the insert of a record's
//! verdicts into its group, and the passes that release the aggregates of
//! settled time points.
//!
//! The map is the operators' own `FastMap`, and every pass touches it in the
//! order the operators did, so the order the groups are released in, and with
//! it SUM's and AVG's folds and the batches' order, stay as they were.

use crate::building_blocks::fast_hash::FastMap as HashMap;
use crate::core::run::Run;
use crate::operators::data_structures::aggregations::aggregation_sequences::group_aggregations_sequence::GroupAggregationSeqs;
use crate::operators::data_structures::observation_sequence::{InfinityIntervalsReturn, ObservationSequence, TimeSeq};
use crate::operators::data_structures::satisfaction_sequence::shared_functions::ranges_to_transmission_range;
use crate::operators::data_structures::types::CleanUp;
use crate::operators::future_temporal::future_shared_functionalities::release_cut_off;
use crate::parser::formula_syntax_tree::{AggFunc, Constant};
use crate::progress::output::{OutputStage, EMISSION_CHECKS};
use crate::types::{TransmissionRange, Valuation};
use std::ops::Range;

/// The timestamp a past erosion measures a settled stretch's releasable part
/// from, given the stretch's first time point: the time point below it
/// (`erosion_anchor_ts`), or the stretch's own first time point in the
/// LETPAST twins (`resolved_ts`).
pub(crate) type Anchor = fn(&mut ObservationSequence, usize) -> Option<usize>;

/// Which time points of a settled stretch an erosion releases.
#[derive(Clone, Copy)]
pub(crate) enum Erosion {
    /// A past window ending at `b`: those whose timestamp lies more than `b`
    /// above the stretch's anchor, to the stretch's end. No beta still to come
    /// below the stretch reaches them.
    Past { b: usize, anchor: Anchor },
    /// A future window ending at `b`: those from the stretch's start below its
    /// release cut-off (`release_cut_off`), whose whole window lies in the
    /// stretch.
    Future { b: usize },
}

/// The groups of an aggregation (module doc).
pub(crate) struct AggregationTable {
    groups: HashMap<Valuation, GroupAggregationSeqs>,
    agg_f: AggFunc,
    /// The groups the current batch inserted into without merging
    /// (`insert_batched`).
    unmerged: Vec<Valuation>,
}

impl AggregationTable {
    pub(crate) fn new(agg_f: AggFunc) -> Self {
        Self { groups: HashMap::default(), agg_f, unmerged: Vec::new() }
    }

    /// The term `cst` of a record of `group` holds at the time points `vals`.
    pub(crate) fn insert(&mut self, group: Valuation, cst: Constant, vals: Vec<Range<usize>>) {
        self.insert_ranges(group, cst, ranges_to_transmission_range(vals));
    }

    /// `insert` of the time points `ranges`, as a record of the operand
    /// stream names them.
    pub(crate) fn insert_ranges(&mut self, group: Valuation, cst: Constant, ranges: Vec<TransmissionRange>) {
        self.check_unreleased(&group, ranges.iter().map(|r| (r.start(), r.end())));
        let agg_f = self.agg_f;
        self.groups.entry(group).or_insert_with(|| GroupAggregationSeqs::init(agg_f)).range_insert(cst, ranges);
    }

    /// `insert` within a batch whose records reach many keys of one group (ONCE's
    /// time walk): each group merges once, at `finish_batch`.
    pub(crate) fn insert_batched(&mut self, group: Valuation, cst: Constant, vals: Vec<Range<usize>>) {
        self.check_unreleased(&group, vals.iter().filter(|r| r.start < r.end).map(|r| (r.start, r.end - 1)));
        let agg_f = self.agg_f;
        let seqs = self.groups.entry(group.clone()).or_insert_with(|| GroupAggregationSeqs::init(agg_f));
        if seqs.insert_unmerged(cst, vals) {
            self.unmerged.push(group);
        }
    }

    /// Debug and checks builds refuse a verdict of the operand at a time point
    /// of `spans` (each `(lo, hi)`, both ends included) that `group` has
    /// released (`GroupAggregationSeqs::check_unreleased`). A group the table
    /// does not hold, never created or dropped once empty, has released
    /// nothing.
    fn check_unreleased(&self, group: &Valuation, spans: impl IntoIterator<Item = (usize, usize)>) {
        if !EMISSION_CHECKS {
            return;
        }
        let Some(seqs) = self.groups.get(group) else {
            return;
        };
        for (lo, hi) in spans {
            seqs.check_unreleased(group, lo, hi);
        }
    }

    /// Merges every group the batch inserted into.
    pub(crate) fn finish_batch(&mut self) {
        for group in self.unmerged.drain(..) {
            self.groups.get_mut(&group).expect("a group the batch inserted into").merge_pending();
        }
    }

    /// The lowest time point any group still holds an aggregate at: the
    /// operator's capabilities must not pass it.
    pub(crate) fn lowest_pending(&self) -> Option<usize> {
        self.groups.values().filter_map(|a| a.lowest_pending_tp()).min()
    }

    /// The positions still held, one span per aggregate, with their groups.
    #[cfg(any(test, debug_assertions, feature = "checks"))]
    pub(crate) fn pending_spans(&self) -> impl Iterator<Item = (&Valuation, (usize, usize))> + '_ {
        self.groups.iter().flat_map(|(group, agg)| agg.pending_spans().map(move |span| (group, span)))
    }

    /// Releases from every group what `rule` releases of each settled stretch
    /// in `stretches` (ascending), group by group in the map's order inside a
    /// stretch, and drops the groups left empty. `released` gets each run
    /// released.
    pub(crate) fn release_eroded(
        &mut self,
        stretches: impl IntoIterator<Item = Run>,
        rule: Erosion,
        obs_seq: &mut ObservationSequence,
        out: &mut OutputStage,
        mut released: impl FnMut(Run),
    ) {
        for Run { lo: stretch_lo, hi: stretch_hi } in stretches {
            let run = match rule {
                Erosion::Past { b, anchor } => {
                    let Some(ts_lo) = anchor(obs_seq, stretch_lo) else {
                        continue;
                    };
                    let bound = ts_lo.saturating_add(b).saturating_add(1);
                    let InfinityIntervalsReturn::Literal(first) = obs_seq.associated_lower_bound_ts(bound) else {
                        continue;
                    };
                    let first = first.max(stretch_lo);
                    if first > stretch_hi {
                        continue;
                    }
                    Run::new(first, stretch_hi)
                }
                Erosion::Future { b } => {
                    let Some(a) = release_cut_off(stretch_hi, b, obs_seq) else {
                        continue;
                    };
                    if a <= stretch_lo {
                        continue;
                    }
                    Run::new(stretch_lo, a - 1)
                }
            };
            self.release_range(run.lo, run.hi, out);
            released(run);
        }
    }

    /// Releases every group's aggregates at the time points `lo..=hi` and
    /// drops the groups left empty.
    pub(crate) fn release_range(&mut self, lo: usize, hi: usize, out: &mut OutputStage) {
        self.groups.retain(|group, agg| CleanUp::Keep == agg.release_range(lo, hi, group.clone(), out));
    }

    /// Releases every group's aggregates up to `tp` and drops the groups left
    /// empty.
    pub(crate) fn release(&mut self, tp: usize, out: &mut OutputStage) {
        self.groups.retain(|group, agg| CleanUp::Keep == agg.release(tp, group.clone(), out));
    }

    /// At the end of input: releases every aggregate still held. The groups
    /// stay.
    pub(crate) fn release_all(&mut self, out: &mut OutputStage) {
        for (group, agg) in self.groups.iter_mut() {
            agg.release_all(group.clone(), out);
        }
    }
}

/// The passes the table replaces, as the operators had them, for the tests.
#[cfg(test)]
pub(crate) mod legacy {
    use super::Anchor;
    use crate::building_blocks::fast_hash::FastMap as HashMap;
    use crate::core::run::Run;
    use crate::operators::data_structures::aggregations::aggregation_sequences::group_aggregations_sequence::GroupAggregationSeqs;
    use crate::operators::data_structures::observation_sequence::{InfinityIntervalsReturn, ObservationSequence, TimeSeq};
    use crate::operators::data_structures::types::CleanUp;
    use crate::operators::future_temporal::future_shared_functionalities::release_cut_off;
    use crate::progress::output::OutputStage;
    use crate::types::Valuation;

    /// The past erosion of since_agg, once_agg and their LETPAST twins.
    pub(crate) fn past_erosion(
        aggreg: &mut HashMap<Valuation, GroupAggregationSeqs>,
        stretches: &[Run],
        b: usize,
        anchor: Anchor,
        obs_seq: &mut ObservationSequence,
        results: &mut OutputStage,
    ) {
        for &Run { lo: stretch_lo, hi: stretch_hi } in stretches {
            let Some(ts_lo) = anchor(obs_seq, stretch_lo) else {
                continue;
            };
            let bound = ts_lo.saturating_add(b).saturating_add(1);
            let InfinityIntervalsReturn::Literal(first) = obs_seq.associated_lower_bound_ts(bound) else {
                continue;
            };
            let first = first.max(stretch_lo);
            if first <= stretch_hi {
                aggreg.retain(|tup, agg| CleanUp::Keep == agg.release_range(first, stretch_hi, tup.clone(), results));
            }
        }
    }

    /// The future erosion of until_agg (with `released`, its rule floor) and
    /// eventually_agg.
    pub(crate) fn future_erosion(
        aggreg: &mut HashMap<Valuation, GroupAggregationSeqs>,
        stretches: &[Run],
        b: usize,
        obs_seq: &mut ObservationSequence,
        results: &mut OutputStage,
        released: &mut Vec<Run>,
    ) {
        for &Run { lo: stretch_lo, hi: stretch_hi } in stretches {
            let Some(a) = release_cut_off(stretch_hi, b, obs_seq) else {
                continue;
            };
            if a > stretch_lo {
                aggreg.retain(|tup, agg| CleanUp::Keep == agg.release_range(stretch_lo, a - 1, tup.clone(), results));
                released.push(Run::new(stretch_lo, a - 1));
            }
        }
    }
}

#[cfg(test)]
mod table_tests {
    use super::{legacy, AggregationTable, Erosion};
    use crate::building_blocks::fast_hash::FastMap as HashMap;
    use crate::core::run::Run;
    use crate::operators::data_structures::aggregations::aggregation_sequences::group_aggregations_sequence::GroupAggregationSeqs;
    use crate::operators::data_structures::observation_sequence::{ObservationSequence, TimeSeq};
    use crate::operators::past_temporal::past_operators::resolved_ts;
    use crate::operators::test_infrastructure::test_seeds;
    use crate::parser::formula_syntax_tree::{AggFunc, Constant::Int};
    use crate::progress::output::{OutputStage, EMISSION_CHECKS};
    use crate::types::{TransmissionType, Valuation};

    /// What a release staged, in the stage's order.
    fn staged(out: &mut OutputStage) -> Vec<TransmissionType> {
        out.drain().collect()
    }

    /// A random case: up to 20 time points, about two in three with a
    /// timestamp rising by 0 to 2, and up to 12 records of 3 groups, each at
    /// one or two ranges, inserted into a table and into the operators' map
    /// alike; and some stretches, ascending and disjoint.
    struct Case {
        /// The dated time points, (tp, ts).
        dated: Vec<(usize, usize)>,
        records: Vec<(Valuation, i64, Vec<std::ops::Range<usize>>)>,
        stretches: Vec<Run>,
    }

    fn case(rng: &mut impl FnMut(usize) -> usize) -> Case {
        let n = 2 + rng(19);
        let mut dated = Vec::new();
        let mut ts = 0;
        for tp in 0..n {
            ts += rng(3);
            if rng(3) != 0 {
                dated.push((tp, ts));
            }
        }
        let records = (0..rng(13))
            .map(|_| {
                let ranges = (0..1 + rng(2))
                    .map(|_| {
                        let lo = rng(n);
                        lo..(lo + 1 + rng(3)).min(n)
                    })
                    .collect();
                (vec![Int(rng(3) as i64)], rng(5) as i64, ranges)
            })
            .collect();
        let mut stretches = Vec::new();
        let mut at = rng(3);
        while at < n {
            let hi = (at + rng(5)).min(n - 1);
            stretches.push(Run::new(at, hi));
            at = hi + 2 + rng(3);
        }
        Case { dated, records, stretches }
    }

    fn sequence(dated: &[(usize, usize)]) -> ObservationSequence {
        let mut obs_seq = ObservationSequence::init();
        for &(tp, ts) in dated {
            obs_seq.insert(tp, ts);
        }
        obs_seq
    }

    fn filled(agg_f: AggFunc, records: &[(Valuation, i64, Vec<std::ops::Range<usize>>)]) -> (AggregationTable, HashMap<Valuation, GroupAggregationSeqs>) {
        let mut table = AggregationTable::new(agg_f);
        let mut map: HashMap<Valuation, GroupAggregationSeqs> = HashMap::default();
        for (group, term, ranges) in records {
            table.insert(group.clone(), Int(*term), ranges.clone());
            map.entry(group.clone()).or_insert(GroupAggregationSeqs::init(agg_f)).insert(Int(*term), ranges.clone());
        }
        (table, map)
    }

    fn rng_of(seed: u64) -> impl FnMut(usize) -> usize {
        let mut x = seed | 1;
        move |m: usize| {
            x = x.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            ((x >> 33) as usize) % m
        }
    }

    /// The past and the future erosion stage what the operators' passes
    /// staged, in their order, and leave the same groups holding the same
    /// aggregates (`lowest_pending`, a later `release_all`), on 500 random
    /// cases for CNT and SUM, windows ending at 0 to 3, under both anchors.
    #[test]
    fn the_erosions_are_the_operators_passes() {
        let seeds = test_seeds!();
        let mut rng = rng_of(seeds.base());
        for _ in 0..500 {
            let Case { dated, records, stretches } = case(&mut rng);
            let b = rng(4);
            for agg_f in [AggFunc::Cnt, AggFunc::Sum] {
                for (past, anchor) in [(true, resolved_ts as super::Anchor), (true, first_dated as super::Anchor), (false, resolved_ts as super::Anchor)] {
                    let (mut table, mut map) = filled(agg_f, &records);
                    let (mut obs_a, mut obs_b) = (sequence(&dated), sequence(&dated));
                    let (mut out_a, mut out_b) = (OutputStage::default(), OutputStage::default());
                    let mut released_a = Vec::new();
                    let mut released_b = Vec::new();
                    if past {
                        table.release_eroded(stretches.iter().copied(), Erosion::Past { b, anchor }, &mut obs_a, &mut out_a, |r| released_a.push(r));
                        legacy::past_erosion(&mut map, &stretches, b, anchor, &mut obs_b, &mut out_b);
                    } else {
                        table.release_eroded(stretches.iter().copied(), Erosion::Future { b }, &mut obs_a, &mut out_a, |r| released_a.push(r));
                        legacy::future_erosion(&mut map, &stretches, b, &mut obs_b, &mut out_b, &mut released_b);
                        assert_eq!(released_a, released_b, "released runs");
                    }
                    assert_eq!(staged(&mut out_a), staged(&mut out_b), "staged, b {b}, past {past}");
                    assert_eq!(table.lowest_pending(), map.values().filter_map(|a| a.lowest_pending_tp()).min());
                    table.release_all(&mut out_a);
                    for (group, agg) in map.iter_mut() {
                        agg.release_all(group.clone(), &mut out_b);
                    }
                    assert_eq!(staged(&mut out_a), staged(&mut out_b), "release_all after the erosion");
                }
            }
        }
    }

    /// An operand verdict at a time point its group has released: debug and
    /// checks builds refuse it, and release builds drop it as the group's
    /// sequence clips it. A group the table does not hold has released
    /// nothing, so nothing refuses its first verdicts.
    #[test]
    fn an_insert_at_a_released_time_point_is_refused_in_debug_and_checks_builds() {
        let mut table = AggregationTable::new(AggFunc::Cnt);
        table.insert(vec![Int(1)], Int(5), vec![0..4]);
        let mut out = OutputStage::default();
        // releases 0 and 1; the aggregates at 2 and 3 keep the group
        table.release(1, &mut out);
        let refused = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            table.insert(vec![Int(1)], Int(6), vec![1..3]);
        }));
        match refused {
            Err(e) => {
                assert!(EMISSION_CHECKS, "release builds refuse nothing");
                let message = e.downcast_ref::<String>().cloned().unwrap_or_default();
                assert!(message.starts_with("an aggregation got its operand's verdict at time point 1 of group"), "{message}");
            }
            Ok(()) => assert!(!EMISSION_CHECKS, "debug and checks builds refuse the insert at 1"),
        }
        table.insert(vec![Int(2)], Int(7), vec![0..2]);
        table.release(1, &mut out);
        assert!(!staged(&mut out).is_empty(), "the first release of group 1, and group 2's");
    }

    /// An anchor other than the operators' two, so the table takes the
    /// function it is given: the first dated time point at or above the
    /// stretch's start.
    fn first_dated(obs_seq: &mut ObservationSequence, tp: usize) -> Option<usize> {
        let u = obs_seq.first_resolved_tp(tp)?;
        resolved_ts(obs_seq, u)
    }

    /// The prefix release and the batched insert are the operators': a batch
    /// of unmerged inserts merged once per group equals inserting one by one,
    /// and `release` stages and keeps what the operators' `retain` did.
    #[test]
    fn the_batch_and_the_prefix_release_are_the_operators() {
        let seeds = test_seeds!();
        let mut rng = rng_of(seeds.base() ^ 0x9e37);
        for _ in 0..500 {
            let Case { records, .. } = case(&mut rng);
            for agg_f in [AggFunc::Cnt, AggFunc::Sum] {
                let (mut table, mut map) = filled(agg_f, &[]);
                for (group, term, ranges) in &records {
                    table.insert_batched(group.clone(), Int(*term), ranges.clone());
                    map.entry(group.clone()).or_insert(GroupAggregationSeqs::init(agg_f)).insert(Int(*term), ranges.clone());
                }
                table.finish_batch();
                let tp = rng(22);
                let (mut out_a, mut out_b) = (OutputStage::default(), OutputStage::default());
                table.release(tp, &mut out_a);
                map.retain(|group, agg| {
                    crate::operators::data_structures::types::CleanUp::Keep == agg.release(tp, group.clone(), &mut out_b)
                });
                assert_eq!(staged(&mut out_a), staged(&mut out_b), "prefix release at {tp}");
                table.release_all(&mut out_a);
                for (group, agg) in map.iter_mut() {
                    agg.release_all(group.clone(), &mut out_b);
                }
                assert_eq!(staged(&mut out_a), staged(&mut out_b), "release_all after the prefix release");
            }
        }
    }
}
