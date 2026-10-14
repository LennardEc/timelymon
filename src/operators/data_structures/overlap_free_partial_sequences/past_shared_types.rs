use crate::operators::data_structures::overlap_free_partial_sequences::types::{PastSat0, PastSatA, PastSeqA};
use crate::operators::data_structures::overlap_free_sequences::types::PastSatBounds;
use crate::parser::formula_syntax_tree::Constant;
use crate::types::Intervals;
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

#[derive(Eq, PartialEq, Clone, Debug, Hash, Ord, PartialOrd)]
pub struct PastSats0 {
    pub(crate) satisfactions: Vec<PastSat0>,
    pub(crate) min_tp: Option<usize>,
    pub(crate) max_tp: Option<usize>,
}

#[derive(Eq, PartialEq, Clone, Debug, Hash, Ord, PartialOrd)]
pub struct PastSatsA {
    pub(crate) satisfactions: Vec<PastSatA>,
    pub(crate) parked: Vec<PastSeqA>,
    pub(crate) min_tp: Option<usize>,
    pub(crate) max_tp: Option<usize>,
}

impl PastSatsA {
    /// The earliest tp over the runs and the parked betas, computed exactly:
    /// run anchors ascend along the run list and `parked` is sorted by tp.
    /// For callers that drop parked betas, since folding the survivors'
    /// minimum into `min_tp` can only lower it.
    pub(crate) fn exact_min_tp(&self) -> Option<usize> {
        self.satisfactions
            .first()
            .map(|s| s.prev_tp)
            .into_iter()
            .chain(self.parked.first().map(|p| p.tp))
            .min()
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
    let parked = s.parked.first().map(|p| (p.tp, p.tp.max(p.seq)));
    let oldest = first
        .map(|f| f.prev_tp)
        .into_iter()
        .chain(s.parked.iter().map(|p| p.tp.min(p.seq)).min())
        .min();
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

impl PastSatBounds for PastSat0 {
    fn lowest(&self) -> usize {
        self.lowest_out
    }

    fn highest(&self) -> usize {
        self.highest_out
    }
}

impl PastSatBounds for PastSatA {
    fn lowest(&self) -> usize {
        self.lowest_out
    }

    fn highest(&self) -> usize {
        self.highest_out
    }
}

// Past-side conversion status (writer audit 2026-07-15):
//
// BREAK side (converted): every writer of these vectors keeps them
// (non-strictly) sorted by `tp` (PastSat0 / PastSeqA) resp. `current_tp`
// (PastSatA) — insertions are positioned by the binary searches
// find_index_sat_0 / find_index_sat_a / find_index_seq_a, and every merge
// writes either max(self, value-bounded-by-succ) or an absorbed successor's
// tp (perform_alpha_merge_updates_0, update_loop_a, perform_time_updates_a,
// perform_alpha_updates_a, compressed_updates_past_ab, the insert_handle_*
// family); clean_up only drains prefixes and unpark only removes. So the
// linear loop's break at the first `upper < tp` entry IS the partition point
// of `tp <= upper` — the same sortedness those binary searches already
// require, no new precondition. Inside that prefix the loop's result is just
// the (first, last) non-skipped index, so the scans below meet in the middle
// instead of walking every entry.
//
// SKIP side (stays linear — UNPROVEN): the skip is on `seq` (alpha reach
// ahead of the beta), and a binary prefix-skip needs cross-run seq
// monotonicity. The original refutation trace here built a seq inversion
// through insert_handle_pred dropping the merging sat's seq — that was a
// BUG (a beta on an alpha gap merged in with its alpha reach discarded,
// permanently starving the run; fixed 2026-07-15, the insert_handle_*
// family now folds seq with max). Post-fix no concrete inversion generator
// is known: per-run seq >= tp is restored for the positive 0-family, and
// mixed-run traces we retried end seq-sorted. But "no known generator" is
// not a proof — cross-run monotonicity (or the weaker
// "seq_i <= max(tp_j, seq_j) for all i < j" that a prefix bound on
// `max(tp, seq) + 1 < lower` would need) still requires a global
// alpha-block/merge argument covering the a-variant unpark writes, so the
// seq side stays a conservative linear scan. The same missing proof blocks
// binary first-hit conversion of relevant_sats_inf / relevant_seqs_inf
// (their connect condition is tp-OR-seq). The relevant_search_tests below
// use the verbatim pre-conversion loops as oracles on directly constructed
// states, including seq inversions, so the scans stay correct even on
// states no current writer produces.
/// O(1) key-level fast-reject for the positive-since agenda. Given the
/// ceiling invariant (PO-S1: seq_ceiling >= every `seq` across every
/// subscriber's satisfactions AND parked entries), `true` implies
/// relevant_sats_0 / relevant_sats_a / relevant_seqs_a all return None for
/// Interval(lower, _): every per-entry connect test `seq + 1 >= lower`
/// fails. The emptiness arms are the structure's own bail lines. The upper
/// axis is deliberately absent (see EXPIRY_AGENDA_DESIGN decision record);
/// callers pass no upper.
#[inline]
pub fn since_band_rejects(
    alpha_seq_empty: bool,
    subscribers_empty: bool,
    seq_ceiling: usize,
    lower: usize,
) -> bool {
    alpha_seq_empty || subscribers_empty || lower > seq_ceiling.saturating_add(1)
}

/// Index slot matching since_band_rejects: an E such that every query with
/// `lower > E` is rejected. Contract (PO-S3): !reject(l, _) => edge >= l.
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

pub fn relevant_sats_0(sats: &[PastSat0], relevant_range: Intervals) -> Option<(usize, usize)> {
    if sats.is_empty() {
        return None;
    }
    let (lower, upper) = relevant_range.flatten();

    // Runs are sorted by tp, so the linear break at the first `upper < sat.tp`
    // entry is a partition point (see module comment for the writer audit).
    let last = sats.partition_point(|sat| sat.tp <= upper);
    // Within the prefix only `seq + 1 < lower` entries are skipped and the
    // result is the (first, last) non-skipped index — nothing in between is
    // inspected, so scan in from both ends instead of walking the middle.
    let start = sats[..last].iter().position(|sat| sat.seq + 1 >= lower)?;
    let end = sats[..last].iter().rposition(|sat| sat.seq + 1 >= lower)?;
    Some((start, end))
}

pub fn relevant_sats_a(sats: &[PastSatA], relevant_range: Intervals) -> Option<(usize, usize)> {
    if sats.is_empty() {
        return None;
    }
    let (lower, upper) = relevant_range.flatten();

    // Runs are sorted by current_tp (writer audit in the module comment), so
    // the linear break at the first `upper < current_tp` is a partition point;
    // the result is the (first, last) non-skipped index inside that prefix.
    let last = sats.partition_point(|sat| sat.current_tp <= upper);
    let start = sats[..last].iter().position(|sat| sat.seq + 1 >= lower)?;
    let end = sats[..last].iter().rposition(|sat| sat.seq + 1 >= lower)?;
    Some((start, end))
}

pub fn relevant_seqs_a(sats: &[PastSeqA], relevant_range: Intervals) -> Option<(usize, usize)> {
    if sats.is_empty() {
        return None;
    }
    let (lower, upper) = relevant_range.flatten();

    // `parked` is inserted solely via insert_into_park (binary by tp) and tp
    // is never mutated afterwards, so it is sorted by tp: the linear break at
    // the first `upper < tp` is a partition point.
    let last = sats.partition_point(|sat| sat.tp <= upper);
    let start = sats[..last].iter().position(|sat| sat.seq + 1 >= lower)?;
    let end = sats[..last].iter().rposition(|sat| sat.seq + 1 >= lower)?;
    Some((start, end))
}

pub fn relevant_sats_inf(sats: &[PastSatA], relevant_range: Intervals) -> Option<(usize, usize)> {
    if sats.is_empty() {
        return None;
    }
    let lower = relevant_range.minimum_of();
    let mut lower_op = None;
    for (ind, p) in sats.iter().enumerate() {
        let connect_tp = p.current_tp >= lower || p.current_tp + 1 == lower;
        let connect_seq = p.seq >= lower || p.seq + 1 == lower;
        if connect_tp || connect_seq {
            lower_op = Some(ind);
            break;
        }
    }
    if let Some(l_id) = lower_op {
        Some((l_id, sats.len()))
    } else {
        None
    }
}

pub fn relevant_seqs_inf(sats: &[PastSeqA], relevant_range: Intervals) -> Option<(usize, usize)> {
    if sats.is_empty() {
        return None;
    }
    let lower = relevant_range.minimum_of();
    let mut lower_op = None;
    for (ind, p) in sats.iter().enumerate() {
        let connect_tp = p.tp >= lower || p.tp + 1 == lower;
        let connect_seq = p.seq >= lower || p.seq + 1 == lower;
        if connect_tp || connect_seq {
            lower_op = Some(ind);
            break;
        }
    }
    if let Some(l_id) = lower_op {
        Some((l_id, sats.len()))
    } else {
        None
    }
}

#[cfg(test)]
mod relevant_search_tests {
    use super::*;
    use crate::operators::data_structures::overlap_free_partial_sequences::shared_logic::{
        _maximum, _minimum,
    };

    // Pre-conversion linear scans, kept verbatim as oracles.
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

    fn oracle_sats_a(sats: &[PastSatA], relevant_range: Intervals) -> Option<(usize, usize)> {
        if sats.is_empty() {
            return None;
        }
        let (lower, upper) = relevant_range.flatten();
        let mut start: Option<usize> = None;
        let mut end: Option<usize> = None;
        for (ind, sat) in sats.iter().enumerate() {
            if upper < sat.current_tp {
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

            for lower in 0..=bound {
                for upper in lower..=bound {
                    for iv in [Intervals::Interval(lower, upper), Intervals::Literal(lower)] {
                        assert_eq!(oracle_sats_0(&sats0, iv), relevant_sats_0(&sats0, iv));
                        assert_eq!(oracle_sats_a(&satsa, iv), relevant_sats_a(&satsa, iv));
                        assert_eq!(oracle_seqs_a(&seqsa, iv), relevant_seqs_a(&seqsa, iv));
                    }
                }
            }
        }
    }

    #[test]
    fn reachable_seq_inversion_regression() {
        // Directly constructed seq-inversion state (an early run raised past a
        // later run — seq strictly DECREASES). The writer path that produced
        // this via insert_handle_pred was a bug and is fixed, but the scan
        // must stay correct on arbitrary states as long as cross-run seq
        // monotonicity remains unproven (see module comment).
        let sats = vec![
            PastSat0 { tp: 2, lowest_out: 2, seq: 11, highest_out: 2 },
            PastSat0 { tp: 12, lowest_out: 5, seq: 9, highest_out: 12 },
        ];
        for lower in 0..=15 {
            for upper in lower..=15 {
                let iv = Intervals::Interval(lower, upper);
                assert_eq!(oracle_sats_0(&sats, iv), relevant_sats_0(&sats, iv));
            }
        }
        // lower = 11: the later run is skipped while the earlier one is kept —
        // the skip set is not a prefix, which is exactly why the seq side
        // cannot be a partition_point.
        assert_eq!(relevant_sats_0(&sats, Intervals::Interval(11, 20)), Some((0, 0)));
    }

    // PO-S2/PO-S3 property grid for the since agenda predicate, over the same
    // adversarial layouts (incl. cross-run seq inversions): a rejecting band
    // must make all three selectors answer None, and a non-rejecting band
    // must satisfy the superset lemma edge >= lower. Deliberately stale-HIGH
    // ceilings must stay sound (reject only MORE conservatively... i.e. less).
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
                                assert_eq!(relevant_sats_0(&sats0, iv), None);
                                assert_eq!(relevant_sats_a(&satsa, iv), None);
                                assert_eq!(relevant_seqs_a(&seqsa, iv), None);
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
