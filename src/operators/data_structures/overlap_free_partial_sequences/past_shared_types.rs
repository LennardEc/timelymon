use crate::operators::data_structures::runs::parked::{Parked, Probe, StretchBound};
use crate::operators::data_structures::runs::range_insert::SubscriberEntry;
use crate::operators::data_structures::runs::record::{check_runs, Stretch};
use crate::operators::data_structures::overlap_free_partial_sequences::types::{PastSat0, PastSatA};
use crate::parser::formula_syntax_tree::Constant;
use crate::building_blocks::fast_hash::FastMap as HashMap;

pub fn inner_past_min_tp(subs: &mut HashMap<Vec<Constant>, PastSats0>) -> Option<usize> {
    subs.iter()
        .filter(|(_, past)| past.min_tp.is_some())
        .map(|(_, past)| past.min_tp.unwrap())
        .min()
}

pub fn inner_past_a_min_tp(subs: &mut HashMap<Vec<Constant>, PastSatsA>) -> Option<usize> {
    subs.iter()
        .filter(|(_, past)| past.min_tp.is_some())
        .map(|(_, past)| past.min_tp.unwrap())
        .min()
}

#[derive(Clone, Debug)]
pub struct PastSats0 {
    pub(crate) satisfactions: Vec<PastSat0>,
    pub(crate) min_tp: Option<usize>,
    pub(crate) max_tp: Option<usize>,
}

#[derive(Clone, Debug)]
pub struct PastSatsA {
    pub(crate) satisfactions: Vec<PastSatA>,
    pub(crate) parked: Parked<StretchBound>,
    pub(crate) min_tp: Option<usize>,
    pub(crate) max_tp: Option<usize>,
}

impl SubscriberEntry for PastSats0 {
    type Record = PastSat0;
    type Bound = ();

    fn with_room(records: usize) -> Self {
        PastSats0 { satisfactions: Vec::with_capacity(records), min_tp: None, max_tp: None }
    }

    fn runs_mut(&mut self) -> &mut Vec<PastSat0> {
        &mut self.satisfactions
    }

    fn parked_mut(&mut self) -> Option<&mut Parked> {
        None
    }

    fn tps_mut(&mut self) -> (&mut Option<usize>, &mut Option<usize>) {
        (&mut self.min_tp, &mut self.max_tp)
    }
}

impl SubscriberEntry for PastSatsA {
    type Record = PastSatA;
    type Bound = StretchBound;

    fn with_room(records: usize) -> Self {
        PastSatsA { satisfactions: Vec::with_capacity(records), parked: Parked::new(), min_tp: None, max_tp: None }
    }

    fn runs_mut(&mut self) -> &mut Vec<PastSatA> {
        &mut self.satisfactions
    }

    fn parked_mut(&mut self) -> Option<&mut Parked<StretchBound>> {
        Some(&mut self.parked)
    }

    fn tps_mut(&mut self) -> (&mut Option<usize>, &mut Option<usize>) {
        (&mut self.min_tp, &mut self.max_tp)
    }
}

impl PastSats0 {
    /// Asserts that the subscriber's runs are well-formed (see
    /// `check_runs`); `stretch` says whether a run's `seq` is the end of its
    /// alpha stretch.
    pub(crate) fn check(&self, stretch: Stretch) {
        check_runs(&self.satisfactions, stretch);
    }
}

impl PastSatsA {
    /// Asserts that the subscriber's runs are well-formed (its parked list
    /// checks itself on every change).
    pub(crate) fn check(&self, stretch: Stretch) {
        check_runs(&self.satisfactions, stretch);
    }

    /// The earliest tp over the runs and the parked betas, computed exactly:
    /// run anchors ascend along the run list and the parked list ascends by
    /// tp. For callers that drop parked betas, since folding the survivors'
    /// minimum into `min_tp` can only lower it.
    pub(crate) fn exact_min_tp(&self) -> Option<usize> {
        self.satisfactions
            .first()
            .map(|s| s.prev_tp)
            .into_iter()
            .chain(self.parked.first().map(|(tp, _)| tp))
            .min()
    }

    /// Drops the parked betas that an earlier beta of the subscriber
    /// dominates, with a window [a,*): the earlier beta derives every
    /// position the later one can. It is a parked beta that stays, or the
    /// last beta of a run, whose record emits all that beta derives; it
    /// dominates every later beta up to its `reach`, final, which the family
    /// argues. `reach(tp)` is at least `tp`; `own_until(tp)`, for a member
    /// whose reach is its own time point, is the last time point up to which
    /// every member reaches only itself, so the members up to there stay
    /// together. Copies of one time point do not dominate each other. The
    /// parked list is answered a run of members at a time
    /// (`Parked::drop_dead`).
    pub(crate) fn drop_dominated(&mut self, mut reach: impl FnMut(usize) -> usize, mut own_until: impl FnMut(usize) -> usize) {
        let PastSatsA { satisfactions, parked, .. } = self;
        if parked.is_empty() || (satisfactions.is_empty() && parked.len() < 2) {
            return;
        }
        let mut runs = satisfactions.iter().peekable();
        // The furthest reach of the betas below the member asked about, and of
        // the kept members at the last time point asked about.
        let mut below: Option<usize> = None;
        let mut at: Option<(usize, usize)> = None;
        parked.drop_dead(|rest, _bound| {
            let tp = rest.lo;
            if let Some((_, r)) = at.filter(|(t, _)| *t < tp) {
                below = below.max(Some(r));
                at = None;
            }
            while let Some(run) = runs.next_if(|run| run.current_tp < tp) {
                below = below.max(Some(reach(run.current_tp)));
            }
            if let Some(r) = below.filter(|r| *r >= tp) {
                return (rest.hi.min(r), Probe::<()>::Dead);
            }
            let last = if reach(tp) > tp { tp } else { rest.hi.min(own_until(tp)) };
            let r = reach(last);
            at = Some((last, at.map_or(r, |(_, kept)| kept.max(r))));
            (last, Probe::Waiting)
        });
    }
}

/// What the due window of a SINCE or NOT SINCE key is built from (see
/// past_temporal::since_due): the earliest stored items of its subscribers and
/// its first stored alpha. A subscriber's runs are disjoint and ascending, so
/// its first run holds its lowest output and its earliest witnesses; over
/// several subscribers every field is the least of theirs.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SinceDueState {
    /// The end of the window (b); `None` for an unbounded window.
    pub window_end: Option<usize>,
    /// Whether the clean-up rule reads timestamps: every window but [0,*).
    pub reads_ts: bool,
    /// Lowest output of a first run.
    pub first_out: Option<usize>,
    /// Earliest last witness of a first run.
    pub first_top: Option<usize>,
    /// Earliest end of a first run: its witness, or the end of its alpha run
    /// (SINCE) or of its outputs (NOT SINCE) when later.
    pub first_end: Option<usize>,
    /// Earliest parked beta (a > 0) and the end of its alpha run.
    pub first_parked: Option<(usize, usize)>,
    /// The clean-up rule's oldest beta: the alpha below it can go.
    pub oldest: Option<usize>,
    /// First stored alpha: SINCE's first alpha, NOT SINCE's first presence.
    pub first_alpha: Option<usize>,
    /// The breaker at or below `first_out`: no beta below it reaches the
    /// output. SINCE: the hole there or right below its alpha run; NOT SINCE:
    /// the alpha there or right below its NOT-alpha run.
    pub out_breaker: Option<usize>,
    /// The breaker right below the first stored alpha's run (SINCE).
    pub alpha_breaker: Option<usize>,
}

impl SinceDueState {
    /// The state of a key holding the items of both.
    pub fn merged(self, other: SinceDueState) -> SinceDueState {
        fn least(a: Option<usize>, b: Option<usize>) -> Option<usize> {
            a.into_iter().chain(b).min()
        }
        SinceDueState {
            window_end: self.window_end,
            reads_ts: self.reads_ts,
            first_out: least(self.first_out, other.first_out),
            first_top: least(self.first_top, other.first_top),
            first_end: least(self.first_end, other.first_end),
            first_parked: self.first_parked.into_iter().chain(other.first_parked).min(),
            oldest: least(self.oldest, other.oldest),
            first_alpha: least(self.first_alpha, other.first_alpha),
            // a breaker belongs to its position
            out_breaker: if other.first_out.is_none() || self.first_out.is_some_and(|o| Some(o) <= other.first_out) {
                self.out_breaker
            } else {
                other.out_breaker
            },
            alpha_breaker: if other.first_alpha.is_none() || self.first_alpha.is_some_and(|a| Some(a) <= other.first_alpha) {
                self.alpha_breaker
            } else {
                other.alpha_breaker
            },
        }
    }
}

/// One [0,b] or [0,*) subscriber's part: its first run, whose last witness is
/// also the clean-up rule's oldest beta. `end` is the end of a run's reach.
pub fn due_state_0(s: &PastSats0, end: fn(&PastSat0) -> usize) -> SinceDueState {
    let Some(first) = s.satisfactions.first() else {
        return SinceDueState::default();
    };
    SinceDueState {
        first_out: Some(first.lowest_out),
        first_top: Some(first.tp),
        first_end: Some(end(first)),
        oldest: Some(first.tp),
        ..SinceDueState::default()
    }
}

/// One [a,b] or [a,*) subscriber's part: its first run and its first parked
/// beta; the rule's oldest beta is the first run's earliest witness or any
/// parked beta's anchor.
pub fn due_state_a(s: &PastSatsA, end: fn(&PastSatA) -> usize) -> SinceDueState {
    let first = s.satisfactions.first();
    let parked = s.parked.first().map(|(tp, bound)| (tp, tp.max(bound.at(tp))));
    let oldest = first.map(|f| f.prev_tp).into_iter().chain(s.parked.min_anchor()).min();
    SinceDueState {
        first_out: first.map(|f| f.lowest_out),
        first_top: first.map(|f| f.current_tp),
        first_end: first.map(end),
        first_parked: parked,
        oldest,
        ..SinceDueState::default()
    }
}

/// The subscribers' part of a key's state, or `tuple`'s alone.
pub fn due_state_of<T>(
    subscribers: &HashMap<Vec<Constant>, T>,
    tuple: Option<&Vec<Constant>>,
    of: impl Fn(&T) -> SinceDueState,
) -> SinceDueState {
    match tuple {
        Some(t) => subscribers.get(t).map_or_else(SinceDueState::default, of),
        None => subscribers
            .values()
            .map(of)
            .fold(SinceDueState::default(), SinceDueState::merged),
    }
}

/// O(1) key-level fast-reject for the positive-since agenda. Given the
/// ceiling rule (`seq_ceiling` is at least every `seq` across every
/// subscriber's satisfactions and parked entries), `true` implies the bounded
/// since band (`Band::SinceReach`) selects nothing for Interval(lower, _):
/// every per-entry connect test `seq + 1 >= lower` fails. The emptiness arms
/// are the structure's own bail lines. The upper axis is deliberately absent
/// (see EXPIRY_AGENDA_DESIGN decision record); callers pass no upper.
#[inline]
pub fn since_band_rejects(
    alpha_seq_empty: bool,
    subscribers_empty: bool,
    seq_ceiling: usize,
    lower: usize,
) -> bool {
    alpha_seq_empty || subscribers_empty || lower > seq_ceiling.saturating_add(1)
}

/// The slot that matches `since_band_rejects`: every band that starts above
/// it is rejected, so a state that does not reject a band is filed at the
/// band's start or above, where the agenda's walk over the band finds it.
#[inline]
pub fn since_band_edge(
    alpha_seq_empty: bool,
    subscribers_empty: bool,
    seq_ceiling: usize,
) -> usize {
    if alpha_seq_empty || subscribers_empty {
        0
    } else {
        seq_ceiling.saturating_add(1)
    }
}

#[cfg(test)]
mod relevant_search_tests {
    use super::*;
    use crate::operators::data_structures::overlap_free_partial_sequences::types::PastSeqA;
    use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::{
        _maximum, _minimum,
    };
    use crate::operators::data_structures::runs::record::{band_span, Band, BetaRecord};
    use crate::types::Intervals;

    /// The bounded SINCE band of a window starting at 0 as the (first, last)
    /// pair the oracles answer.
    fn since<R: BetaRecord>(runs: &[R], iv: Intervals) -> Option<(usize, usize)> {
        let (lower, upper) = iv.flatten();
        band_span(runs, Band::SinceReach, lower, upper).map(|m| (m.first.run, m.last.run))
    }

    /// The same for a window starting above 0: runs and parked betas.
    fn since_a<R: BetaRecord>(runs: &[R], iv: Intervals) -> Option<(usize, usize)> {
        let (lower, upper) = iv.flatten();
        band_span(runs, Band::SinceReachByFirst, lower, upper).map(|m| (m.first.run, m.last.run))
    }

    // Pre-conversion linear scans, kept as oracles; the one for a window
    // starting above 0 cuts at the first witness.
    fn oracle_sats_0(sats: &[PastSat0], relevant_range: Intervals) -> Option<(usize, usize)> {
        if sats.is_empty() {
            return None;
        }
        let (lower, upper) = relevant_range.flatten();
        let mut start: Option<usize> = None;
        let mut end: Option<usize> = None;
        for (ind, sat) in sats.iter().enumerate() {
            if upper < sat.tp {
                break;
            }
            if sat.seq + 1 < lower {
                continue;
            }
            _minimum(&mut start, ind);
            _maximum(&mut end, ind);
        }
        match (start, end) {
            (None, None) => None,
            (None, x) | (x, None) => x.map(|idx| (idx, idx)),
            (Some(l), Some(u)) => Some((l, u)),
        }
    }

    /// A run of a window starting above 0 takes part through its earliest
    /// beta: every run up to the last whose first witness is at most `upper`.
    fn oracle_sats_a(sats: &[PastSatA], relevant_range: Intervals) -> Option<(usize, usize)> {
        if sats.is_empty() {
            return None;
        }
        let (lower, upper) = relevant_range.flatten();
        let last = sats.iter().rposition(|sat| sat.prev_tp <= upper)?;
        let mut start: Option<usize> = None;
        let mut end: Option<usize> = None;
        for (ind, sat) in sats.iter().enumerate().take(last + 1) {
            if sat.seq + 1 < lower {
                continue;
            }
            _minimum(&mut start, ind);
            _maximum(&mut end, ind);
        }
        match (start, end) {
            (None, None) => None,
            (None, x) | (x, None) => x.map(|idx| (idx, idx)),
            (Some(l), Some(u)) => Some((l, u)),
        }
    }

    fn oracle_seqs_a(sats: &[PastSeqA], relevant_range: Intervals) -> Option<(usize, usize)> {
        if sats.is_empty() {
            return None;
        }
        let (lower, upper) = relevant_range.flatten();
        let mut start: Option<usize> = None;
        let mut end: Option<usize> = None;
        for (ind, sat) in sats.iter().enumerate() {
            if upper < sat.tp {
                break;
            }
            if sat.seq + 1 < lower {
                continue;
            }
            _minimum(&mut start, ind);
            _maximum(&mut end, ind);
        }
        match (start, end) {
            (None, None) => None,
            (None, x) | (x, None) => x.map(|idx| (idx, idx)),
            (Some(l), Some(u)) => Some((l, u)),
        }
    }

    struct Lcg(u64);
    impl Lcg {
        fn next(&mut self) -> usize {
            self.0 = self
                .0
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            (self.0 >> 33) as usize
        }
    }

    // tp non-strictly ascending (ties legal); seq DELIBERATELY unconstrained
    // relative to neighbours — cross-run seq monotonicity is refuted (see the
    // module comment), so inversions and stale reaches must be covered.
    fn gen_runs(lcg: &mut Lcg) -> Vec<(usize, usize)> {
        let n = lcg.next() % 8;
        let mut tp = lcg.next() % 3;
        let mut out = Vec::with_capacity(n);
        for _ in 0..n {
            let seq = lcg.next() % 24;
            out.push((tp, seq));
            tp += lcg.next() % 4;
        }
        out
    }

    #[test]
    fn converted_searches_match_linear_oracles() {
        let mut lcg = Lcg(0x9a57);
        for _ in 0..600 {
            let runs = gen_runs(&mut lcg);
            let bound = runs.iter().map(|&(tp, seq)| tp.max(seq)).max().unwrap_or(0) + 3;

            let sats0: Vec<PastSat0> = runs
                .iter()
                .map(|&(tp, seq)| PastSat0 { tp, lowest_out: 0, seq, highest_out: 0 })
                .collect();
            // merged runs too: up to three betas past the first
            let satsa: Vec<PastSatA> = runs
                .iter()
                .map(|&(tp, seq)| PastSatA {
                    prev_tp: tp,
                    current_tp: tp + lcg.next() % 4,
                    lowest_out: 0,
                    seq,
                    highest_out: 0,
                })
                .collect();
            let seqsa: Vec<PastSeqA> =
                runs.iter().map(|&(tp, seq)| PastSeqA { tp, seq }).collect();

            for lower in 0..=bound {
                for upper in lower..=bound {
                    for iv in [Intervals::Interval(lower, upper), Intervals::Literal(lower)] {
                        assert_eq!(oracle_sats_0(&sats0, iv), since(&sats0, iv));
                        assert_eq!(oracle_sats_a(&satsa, iv), since_a(&satsa, iv));
                        assert_eq!(oracle_seqs_a(&seqsa, iv), since_a(&seqsa, iv));
                    }
                }
            }
        }
    }

    /// One merged run with betas 2 to 9 whose alpha reach covers the band: a
    /// time update whose relevant betas end at 5 selects it, since beta 2
    /// decides positions that update dates. A run whose earliest beta lies
    /// above the band stays out.
    #[test]
    fn a_merged_run_takes_part_through_its_earliest_beta() {
        let sats = vec![PastSatA { prev_tp: 2, current_tp: 9, lowest_out: 4, seq: 12, highest_out: 6 }];
        assert_eq!(since_a(&sats, Intervals::Interval(1, 5)), Some((0, 0)));
        let later = vec![PastSatA { prev_tp: 7, current_tp: 9, lowest_out: 9, seq: 12, highest_out: 10 }];
        assert_eq!(since_a(&later, Intervals::Interval(1, 5)), None);
    }

    #[test]
    fn reachable_seq_inversion_regression() {
        // Directly constructed seq-inversion state (an early run raised past a
        // later run — seq strictly DECREASES). The writer path that produced
        // this via the insert into the run below was a bug and is fixed, but the scan
        // must stay correct on arbitrary states as long as cross-run seq
        // monotonicity remains unproven (see module comment).
        let sats = vec![
            PastSat0 { tp: 2, lowest_out: 2, seq: 11, highest_out: 2 },
            PastSat0 { tp: 12, lowest_out: 5, seq: 9, highest_out: 12 },
        ];
        for lower in 0..=15 {
            for upper in lower..=15 {
                let iv = Intervals::Interval(lower, upper);
                assert_eq!(oracle_sats_0(&sats, iv), since(&sats, iv));
            }
        }
        // lower = 11: the later run is skipped while the earlier one is kept —
        // the skip set is not a prefix, which is exactly why the seq side
        // cannot be a partition_point.
        assert_eq!(since(&sats, Intervals::Interval(11, 20)), Some((0, 0)));
    }

    // Property grid for the since agenda predicate, over the same
    // adversarial layouts (incl. cross-run seq inversions): a rejecting band
    // must make all three selectors answer None, and a non-rejecting band
    // must satisfy the superset lemma edge >= lower. A ceiling that is too
    // high must stay sound: it rejects less, never more.
    #[test]
    fn since_band_predicate_properties() {
        let mut lcg = Lcg(0x51ce);
        for _ in 0..600 {
            let runs = gen_runs(&mut lcg);
            let bound = runs.iter().map(|&(tp, seq)| tp.max(seq)).max().unwrap_or(0) + 3;
            let exact_ceiling = runs.iter().map(|&(_, seq)| seq).max().unwrap_or(0);
            let stale_high = exact_ceiling + (lcg.next() % 5);

            let sats0: Vec<PastSat0> = runs
                .iter()
                .map(|&(tp, seq)| PastSat0 { tp, lowest_out: 0, seq, highest_out: 0 })
                .collect();
            let satsa: Vec<PastSatA> = runs
                .iter()
                .map(|&(tp, seq)| PastSatA {
                    prev_tp: tp,
                    current_tp: tp,
                    lowest_out: 0,
                    seq,
                    highest_out: 0,
                })
                .collect();
            let seqsa: Vec<PastSeqA> =
                runs.iter().map(|&(tp, seq)| PastSeqA { tp, seq }).collect();

            for ceiling in [exact_ceiling, stale_high] {
                for lower in 0..=bound {
                    for subs_empty in [false, true] {
                        let rejects =
                            since_band_rejects(runs.is_empty(), subs_empty, ceiling, lower);
                        if rejects && !runs.is_empty() && !subs_empty {
                            // Rejection via the ceiling arm: every selector
                            // must answer None for any upper.
                            for upper in lower..=bound {
                                let iv = Intervals::Interval(lower, upper);
                                assert_eq!(since(&sats0, iv), None);
                                assert_eq!(since_a(&satsa, iv), None);
                                assert_eq!(since_a(&seqsa, iv), None);
                            }
                        }
                        if !rejects {
                            assert!(
                                since_band_edge(runs.is_empty(), subs_empty, ceiling) >= lower,
                                "superset lemma: edge >= lower when not rejected"
                            );
                        }
                    }
                }
            }
        }
    }
}
