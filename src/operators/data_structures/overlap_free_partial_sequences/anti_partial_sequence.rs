#![allow(dead_code)]
use crate::operators::data_structures::overlap_free_partial_sequences::anti_partial_sequence::AntiIntervals::{InfInterval, Interval, Literal};
use crate::core::run::Run;
use crate::operators::data_structures::runs::record::{search, RunKey};
use crate::types::TransmissionRange;

#[derive(Hash, Clone, Eq, PartialEq, PartialOrd, Ord, Debug)]
pub enum AntiIntervals {
    Literal(usize),
    Interval(usize, usize),
    InfInterval(usize),
}

impl AntiIntervals {
    /// The first position of the run.
    pub fn low(&self) -> usize {
        match *self {
            Literal(a) | Interval(a, _) | InfInterval(a) => a,
        }
    }

    /// The first position of a bounded run; no caller asks an unbounded one.
    pub fn lower(self) -> usize {
        match self {
            InfInterval(_) => unreachable!(),
            run => run.low(),
        }
    }

    /// The run read down from its top, cut off below `low`: positions under
    /// `low` are not settled yet, so an absent alpha there is not evidence.
    /// The top (the reading record) is always kept.
    pub fn clamp_lower(self, low: usize) -> AntiIntervals {
        match self {
            Interval(_, b) if low >= b => Literal(b),
            Interval(a, b) => Interval(a.max(low), b),
            InfInterval(a) => InfInterval(a.max(low)),
            literal => literal,
        }
    }
}

pub fn compare(interval: &AntiIntervals, time_point: usize) -> i8 {
    match interval {
        Interval(a, b) => {
            if time_point < *a {
                -1
            } else if time_point > *b {
                1
            } else {
                0
            }
        }
        Literal(a) => {
            if time_point < *a {
                -1
            } else if time_point > *a {
                1
            } else {
                0
            }
        }
        InfInterval(a) => {
            if time_point < *a {
                -1
            } else {
                0
            }
        }
    }
}

/// NOT-alpha runs are searched by their last time point, the open last run
/// by none; a run alone in its list is the run every search lands on.
impl RunKey for AntiIntervals {
    fn search_key(&self) -> usize {
        match self {
            Literal(b) | Interval(_, b) => *b,
            InfInterval(_) => usize::MAX,
        }
    }
    fn single_is_succ(&self, _tp: usize) -> bool {
        true
    }
}

/// The run a search for `k` lands on.
pub fn find_index_neg(tmp: &Vec<AntiIntervals>, k: usize) -> Option<usize> {
    Some(search(tmp, k))
}

/// The run that holds `k`. A run alone in its list is answered without
/// looking at `k`.
pub fn find_existing_element(tmp: &Vec<AntiIntervals>, k: usize) -> Option<usize> {
    if tmp.len() == 1 {
        return Some(0);
    }
    if let Some(index) = find_index_neg(tmp, k) {
        return match tmp[index] {
            Literal(a) => {
                if k == a {
                    Some(index)
                } else {
                    None
                }
            }
            Interval(a, b) => {
                if k >= a && k <= b {
                    Some(index)
                } else {
                    None
                }
            }
            InfInterval(a) => {
                if k >= a {
                    Some(index)
                } else {
                    None
                }
            }
        };
    } else {
        None
    }
}

pub trait AntiSatisfactionDs {
    fn empty() -> Self;
    fn insert(self: &mut Self, time_point: usize);
    fn get_seq_suffix(self: &Self, time_point: usize) -> Option<AntiIntervals>;
    fn get_suffix(self: &mut Self, tp: usize) -> Option<AntiIntervals>;
    fn get_seq_prefix(self: &Self, tp: usize) -> Option<AntiIntervals>;
    fn get_prefix(self: &mut Self, tp: usize) -> Option<AntiIntervals>;
    fn past_from_to(self: &mut Self, start: usize, end: usize) -> Option<AntiIntervals>;
    fn future_from_to(self: &mut Self, end: usize) -> Option<AntiIntervals>;
    fn contains(self: &mut Self, tp: usize) -> bool;
    fn has_gap(self: &mut Self, tp: usize) -> Option<usize>;
    fn clean_up(self: &mut Self, time_point: usize);
}

#[derive(Hash, Default, Clone, Eq, PartialEq, PartialOrd, Ord, Debug)]
pub struct AntiPartialSequence {
    pub(crate) satisfactions: Vec<AntiIntervals>,
    pub(crate) init: bool,
    /// Evidence watermark: the UNCLEANED low bound of the current first run,
    /// set iff `clean_up` truncated that run's low end. `has_gap` answers
    /// queries landing in the first run as if the run still started here, so
    /// gap-gated cleanup never sees fabricated gap evidence: without it,
    /// [InfInterval(0)] -> clean_up(4) -> [InfInterval(5)] turns has_gap(20)
    /// from None into Some(4), which lets the neg-since drain legs delete
    /// live subscribers.
    pub(crate) first_run_orig_low: Option<usize>,
}
impl AntiPartialSequence {
    /// Drops the alpha positions no verdict can still use (the NOT SINCE
    /// counterpart of past_since trim_dead_alpha). A retained beta at tp j
    /// reads only the NOT-alpha run after j, and every beta that can still
    /// arrive lies above the cut, so everything at or below
    /// min(oldest retained beta - 1, cut) is dead. `oldest_beta` is
    /// usize::MAX when no beta is retained.
    pub(crate) fn trim_dead(&mut self, oldest_beta: usize, cut: usize) {
        if oldest_beta == 0 {
            return;
        }
        self.clean_up((oldest_beta - 1).min(cut));
    }

    /// True when no alpha is known above `cut`: a single unbounded NOT-alpha
    /// run that starts at or below cut + 1. The start matters: an alpha is
    /// stored as the hole before a run, so after trimming, [InfInterval(c)]
    /// with c > cut + 1 still records the alpha at c - 1. The sequence always
    /// ends in an unbounded run, so it is never empty, and a test for
    /// emptiness never let a NOT SINCE key go. With no alpha above the cut,
    /// the sequence answers like a fresh one for every beta still to come.
    pub(crate) fn holds_no_alpha_above(&self, cut: usize) -> bool {
        matches!(self.satisfactions.as_slice(), [InfInterval(start)] if *start <= cut + 1)
    }

    /// Forgets every alpha at or below `x`: afterwards those positions read as
    /// NOT-alpha, as in a fresh sequence, instead of being cut off as
    /// `trim_dead` does. A truncated position reads as unknown, which loses
    /// the verdicts of a beta that arrives below the cut and reads it; that is
    /// sound only where no beta can arrive below the cut at all (the settled
    /// prefix). Forgetting suits a caller that has shown that no beta which
    /// can still arrive reads any alpha at or below `x` (the due windows of
    /// NOT SINCE, past_temporal::since_due): a forgotten position is then read
    /// only where it is NOT-alpha anyway.
    pub(crate) fn forget_alpha_through(&mut self, x: usize) {
        if !self.init {
            return;
        }
        let first_kept = self
            .satisfactions
            .iter()
            .position(|run| match run {
                Literal(a) => *a > x,
                Interval(_, b) => *b > x,
                InfInterval(_) => true,
            })
            .unwrap_or(self.satisfactions.len());
        self.satisfactions.drain(..first_kept);
        // Every position up to the first run kept is NOT-alpha now: the run
        // reaches down to 0 when it starts at or below x + 1, otherwise the
        // alpha from x + 1 up to its start stays, below a new run [0, x].
        match self.satisfactions.first().cloned() {
            Some(Literal(a)) if a <= x + 1 => self.satisfactions[0] = Interval(0, a),
            Some(Interval(a, b)) if a <= x + 1 => self.satisfactions[0] = Interval(0, b),
            Some(InfInterval(a)) if a <= x + 1 => self.satisfactions[0] = InfInterval(0),
            Some(_) => self.satisfactions.insert(0, if x == 0 { Literal(0) } else { Interval(0, x) }),
            None => self.satisfactions.push(InfInterval(0)),
        }
        self.first_run_orig_low = None;
    }

    /// True when the sequence knows no alpha at all: it answers like a fresh
    /// one.
    pub(crate) fn holds_no_alpha(&self) -> bool {
        matches!(self.satisfactions.as_slice(), [InfInterval(0)])
    }

    /// The last alpha the sequence knows at or below `tp`: `tp` itself outside
    /// every NOT-alpha run, else the one right below its run; `None` when that
    /// run starts at 0, or when a cut removed what lay below it (`trim_dead`).
    pub(crate) fn alpha_at_or_below(&self, tp: usize) -> Option<usize> {
        let index = self.satisfactions.partition_point(|run| match run {
            Literal(a) => *a < tp,
            Interval(_, b) => *b < tp,
            InfInterval(_) => false,
        });
        match self.satisfactions.get(index) {
            Some(Literal(a)) | Some(Interval(a, _)) | Some(InfInterval(a)) if *a <= tp => {
                if index == 0 && self.first_run_orig_low.is_some() {
                    return None;
                }
                a.checked_sub(1)
            }
            _ => Some(tp),
        }
    }

    /// The first alpha the sequence knows. Positions below its first run are
    /// alpha, unless a cut removed them (`trim_dead`): then the lowest one
    /// they can be.
    pub(crate) fn first_alpha(&self) -> Option<usize> {
        match self.satisfactions.first()? {
            InfInterval(0) => None,
            Literal(0) => Some(1),
            Interval(0, b) => Some(b + 1),
            _ => Some(0),
        }
    }

    /// The first alpha the sequence knows after `tp`: `tp + 1` itself outside
    /// every NOT-alpha run, else the one right after its run; `None` when that
    /// run has no end. Positions forgotten (`forget_alpha_through`) read as
    /// NOT-alpha.
    pub(crate) fn first_alpha_after(&self, tp: usize) -> Option<usize> {
        let next = tp.checked_add(1)?;
        let index = self.satisfactions.partition_point(|run| match run {
            Literal(a) => *a < next,
            Interval(_, b) => *b < next,
            InfInterval(_) => false,
        });
        match self.satisfactions.get(index) {
            Some(Literal(a)) if *a <= next => Some(a + 1),
            Some(Interval(a, b)) if *a <= next => Some(b + 1),
            Some(InfInterval(a)) if *a <= next => None,
            _ => Some(next),
        }
    }

    /// The alphas of `ranges`, a range at a time (`insert_range`), ranges in
    /// order.
    pub(crate) fn insert_ranges(&mut self, ranges: &[TransmissionRange]) {
        for Run { lo, hi } in ranges.iter().filter_map(TransmissionRange::time_points) {
            self.insert_range(lo, hi);
        }
    }

    /// The alphas `lo..=hi`, as inserting them one by one, upwards, leaves
    /// the sequence. The first goes in on its own: it may start the sequence
    /// afresh. On a started sequence an alpha's insert moves the watermark
    /// and takes its position out of the runs, so the others move the
    /// watermark as their inserts would one after the other
    /// (`move_watermark`) and take their positions out in one step.
    pub(crate) fn insert_range(&mut self, lo: usize, hi: usize) {
        self.insert(lo);
        if lo == hi {
            return;
        }
        self.move_watermark(lo + 1, hi);
        self.remove_from_runs(lo + 1, hi);
    }

    /// Keeps the evidence watermark equal to the uncleaned low of the first
    /// run while the alphas `lo..=hi` punch their holes, one after the other,
    /// upwards, before the holes are taken out of the runs. Holes from the
    /// watermark on, below the stored low of the first run, move the
    /// uncleaned low up to the last of them plus one, and make the stored low
    /// exact again once that is the stored low itself; so does a hole at the
    /// stored low. Holes below the watermark or above the stored low leave the
    /// watermark as it is: a split inside a run keeps its lower piece first,
    /// so the watermark still applies to it.
    fn move_watermark(&mut self, lo: usize, hi: usize) {
        let Some(watermark) = self.first_run_orig_low else {
            return;
        };
        let first_low = self.satisfactions[0].low();
        self.first_run_orig_low = if lo <= first_low && first_low <= hi {
            None
        } else if first_low > hi && lo.max(watermark) <= hi {
            (first_low > hi + 1).then_some(hi + 1)
        } else {
            Some(watermark)
        };
    }

    /// Takes the positions `lo..=hi` out of the runs.
    fn remove_from_runs(&mut self, lo: usize, hi: usize) {
        let first = self.satisfactions.partition_point(|run| match run {
            Literal(b) | Interval(_, b) => *b < lo,
            InfInterval(_) => false,
        });
        let end = self.satisfactions.partition_point(|run| run.low() <= hi);
        if first >= end {
            return;
        }
        let run = |a: usize, b: usize| if a == b { Literal(a) } else { Interval(a, b) };
        let mut pieces = Vec::with_capacity(2);
        let first_low = self.satisfactions[first].low();
        if first_low < lo {
            pieces.push(run(first_low, lo - 1));
        }
        match self.satisfactions[end - 1] {
            InfInterval(_) => pieces.push(InfInterval(hi + 1)),
            Literal(b) | Interval(_, b) if b > hi => pieces.push(run(hi + 1, b)),
            _ => {}
        }
        self.satisfactions.splice(first..end, pieces);
    }
}

impl AntiSatisfactionDs for AntiPartialSequence {
    fn empty() -> Self {
        let mut vec = Vec::with_capacity(8);
        vec.push(InfInterval(0));
        AntiPartialSequence {
            satisfactions: vec,
            init: false,
            first_run_orig_low: None,
        }
    }

    fn insert(&mut self, time_point: usize) {
        // The alpha punches a hole at `time_point`: if clean_up truncated the
        // first run's low end, the watermark follows the uncleaned sequence.
        self.move_watermark(time_point, time_point);

        // add directly if empty
        if !self.init {
            self.init = true;
            return if time_point == 0 {
                self.satisfactions[0] = InfInterval(1);
            } else {
                if time_point == 1 {
                    self.satisfactions[0] = Literal(0);
                    self.satisfactions.push(InfInterval(2));
                } else {
                    self.satisfactions[0] = Interval(0, time_point - 1);
                    self.satisfactions.push(InfInterval(time_point + 1));
                }
            };
        }

        let length = self.satisfactions.len() - 1;
        let prev_max = &&self.satisfactions[length];
        let max_elem = compare(prev_max, time_point);
        // if new tp is bigger than prev max
        // and new tp is prev_max+1 merge
        // else append literal at the end
        if max_elem == 1 || max_elem == 0 {
            return if let InfInterval(new_elem) = prev_max {
                if *new_elem == time_point {
                    self.satisfactions[length] = InfInterval(time_point + 1)
                } else {
                    if *new_elem + 1 == time_point {
                        self.satisfactions[length] = Literal(*new_elem);
                        self.satisfactions.push(InfInterval(time_point + 1))
                    } else {
                        self.satisfactions[length] = Interval(*new_elem, time_point - 1);
                        self.satisfactions.push(InfInterval(time_point + 1))
                    }
                }
            };
        }

        let prev_min = &&self.satisfactions[0].clone();
        let min_elem = compare(prev_min, time_point);
        // if new tp is smaller than curr_min
        // and new tp is prev_min-1 then merge
        // else insert literal
        if min_elem == -1 || min_elem == 0 {
            return match prev_min {
                Literal(a) => {
                    if time_point == *a {
                        self.satisfactions.remove(0);
                    }
                }
                Interval(a, b) => {
                    if time_point >= *a && time_point <= *b {
                        if a + 1 == *b {
                            if *a == time_point {
                                self.satisfactions[0] = Literal(*b);
                            } else {
                                self.satisfactions[0] = Literal(*a);
                            }
                        } else {
                            if *a == time_point {
                                self.satisfactions[0] = Interval(time_point + 1, *b);
                            } else if *b == time_point {
                                self.satisfactions[0] = Interval(*a, time_point - 1);
                            } else {
                                let lower = if *a == time_point - 1 {
                                    Literal(*a)
                                } else {
                                    Interval(*a, time_point - 1)
                                };
                                self.satisfactions.insert(0, lower);
                                let upper = if *b == time_point + 1 {
                                    Literal(*b)
                                } else {
                                    Interval(time_point + 1, *b)
                                };
                                self.satisfactions[1] = upper;
                            }
                        }
                    }
                }
                _ => {}
            };
        }

        // all index should be in the interval (0, n)
        if let Some(index) = find_existing_element(&self.satisfactions, time_point) {
            match self.satisfactions[index].clone() {
                Literal(a) => {
                    if a == time_point {
                        let _ = self.satisfactions.remove(index);
                    }
                }
                Interval(a, b) => {
                    if a + 1 == b {
                        if a == time_point {
                            self.satisfactions[index] = Literal(b);
                        } else {
                            self.satisfactions[index] = Literal(a);
                        }
                    } else {
                        if a + 1 == time_point {
                            self.satisfactions[index] = Literal(a);
                            let upper = if time_point + 1 == b {
                                Literal(b)
                            } else {
                                Interval(time_point + 1, b)
                            };
                            self.satisfactions.insert(index + 1, upper);
                        } else if time_point + 1 == b {
                            self.satisfactions[index] = Interval(a, time_point - 1);
                            self.satisfactions.insert(index + 1, Literal(b));
                        } else if time_point == b {
                            self.satisfactions[index] = Interval(a, time_point - 1);
                        } else if a == time_point {
                            self.satisfactions[index] = Interval(time_point + 1, b);
                        } else {
                            self.satisfactions[index] = Interval(a, time_point - 1);
                            self.satisfactions
                                .insert(index + 1, Interval(time_point + 1, b));
                        }
                    }
                }
                InfInterval(a) => {
                    if a == time_point {
                        self.satisfactions[index] = InfInterval(time_point + 1);
                    } else {
                        if a + 1 == time_point {
                            self.satisfactions[index] = Literal(a);
                            self.satisfactions.push(InfInterval(time_point + 1));
                        } else {
                            self.satisfactions[index] = Interval(a, time_point - 1);
                            self.satisfactions.push(InfInterval(time_point + 1));
                        }
                    }
                }
            }
        }
    }

    // Negative Since: cutoff at tp and connect
    fn get_seq_suffix(self: &Self, tp: usize) -> Option<AntiIntervals> {
        if let Some(index) = find_index_neg(&self.satisfactions, tp) {
            match self.satisfactions[index] {
                Literal(a) => {
                    if tp == a {
                        Some(Literal(a))
                    } else if tp + 1 == a {
                        Some(Interval(tp, a))
                    } else {
                        None
                    }
                }
                Interval(a, b) => {
                    if tp >= a && tp <= b {
                        Some(Interval(a, b))
                    } else if tp + 1 == a {
                        Some(Interval(tp, b))
                    } else {
                        None
                    }
                }
                InfInterval(_) => None,
            }
        } else {
            None
        }
    }

    // Negative Since: cutoff at tp but do not connect
    fn get_suffix(self: &mut Self, tp: usize) -> Option<AntiIntervals> {
        if let Some(index) = find_existing_element(&self.satisfactions, tp) {
            Some(self.satisfactions[index].clone())
        } else {
            None
        }
    }

    // Negative Until: cutoff at tp
    fn get_seq_prefix(self: &Self, tp: usize) -> Option<AntiIntervals> {
        if let Some(ind) = find_index_neg(&self.satisfactions, tp) {
            let index = if ind == self.satisfactions.len() {
                ind - 1
            } else {
                ind
            };
            let has_pred = index > 0;

            match self.satisfactions[index] {
                Literal(a) => {
                    if tp == a {
                        return Some(Literal(a));
                    }

                    if (a + 1) == tp {
                        return Some(Interval(a, tp));
                    }

                    if tp < a && has_pred {
                        match self.satisfactions[index - 1] {
                            Literal(a) => {
                                if a == tp {
                                    return Some(Literal(a));
                                }
                                if (a + 1) == tp {
                                    return Some(Interval(a, tp));
                                }
                            }
                            Interval(a, b) => {
                                if b == tp || (b + 1) == tp {
                                    return Some(Interval(a, tp));
                                }
                            }
                            _ => {}
                        }
                    }
                }
                Interval(a, b) => {
                    if tp >= a && (tp <= b || (b + 1) == tp) {
                        return Some(if a == tp { Literal(a) } else { Interval(a, tp) });
                    }
                    if tp < a && has_pred {
                        match self.satisfactions[index - 1] {
                            Literal(a) => {
                                if a == tp {
                                    return Some(Literal(a));
                                }
                                if (a + 1) == tp {
                                    return Some(Interval(a, tp));
                                }
                            }
                            Interval(a, b) => {
                                if b == tp || (b + 1) == tp {
                                    return Some(Interval(a, tp));
                                }
                            }
                            _ => {}
                        }
                    }
                }
                InfInterval(a) => {
                    if tp < a {
                        match self.satisfactions[index - 1] {
                            Literal(a) => {
                                if a == tp {
                                    return Some(Literal(a));
                                }
                                if (a + 1) == tp {
                                    return Some(Interval(a, tp));
                                }
                            }
                            Interval(a, b) => {
                                if b == tp || (b + 1) == tp {
                                    return Some(Interval(a, tp));
                                }
                            }
                            _ => {}
                        }
                    } else {
                        if tp == a {
                            return Some(Literal(a));
                        } else {
                            return Some(Interval(a, tp));
                        }
                    }
                }
            }
            None
        } else {
            None
        }
    }

    // Negative Until cutoff at tp but do not connect
    fn get_prefix(self: &mut Self, tp: usize) -> Option<AntiIntervals> {
        if let Some(index) = find_existing_element(&self.satisfactions, tp) {
            Some(self.satisfactions[index].clone())
        } else {
            None
        }
    }

    // find the sequence of not alpha between to time-points if any f
    fn past_from_to(self: &mut Self, start: usize, end: usize) -> Option<AntiIntervals> {
        if let Some(interval) = self.get_suffix(start) {
            match interval {
                Literal(a) => {
                    //println!("     1");
                    if start == end {
                        None
                    } else {
                        Some(Literal(a))
                    }
                }
                Interval(a, b) => {
                    //println!("     2");
                    if end == start {
                        None
                    } else {
                        let new_start = if start > a { start } else { a };
                        let new_end = if b >= end { end - 1 } else { b };
                        Some(if new_start == new_end {
                            Literal(new_start)
                        } else {
                            Interval(new_start, new_end)
                        })
                    }
                }
                InfInterval(a) => {
                    //println!("     3");
                    if start == end {
                        None
                    } else {
                        if start >= a {
                            let new_end = end - 1;
                            Some(if start == new_end {
                                Literal(start)
                            } else {
                                Interval(start, new_end)
                            })
                        } else {
                            None
                        }
                    }
                }
            }
        } else {
            None
        }
    }

    fn future_from_to(self: &mut Self, start: usize) -> Option<AntiIntervals> {
        if let Some(interval) = self.get_suffix(start) {
            match interval {
                Literal(a) => {
                    if a == start {
                        Some(Literal(start))
                    } else {
                        None
                    }
                }
                Interval(a, b) => {
                    if start <= b {
                        Some(if start == a {
                            Literal(a)
                        } else {
                            Interval(a, start)
                        })
                    } else {
                        None
                    }
                }
                InfInterval(a) => Some(if start == a {
                    Literal(a)
                } else {
                    Interval(a, start)
                }),
            }
        } else {
            if start > 0 {
                self.get_suffix(start - 1).map(|interval| Interval(interval.low(), start))
            } else {
                None
            }
        }
    }

    fn contains(self: &mut Self, tp: usize) -> bool {
        if let Some(index) = find_index_neg(&self.satisfactions, tp) {
            if index == self.satisfactions.len() {
                false
            } else {
                match self.satisfactions[index] {
                    Literal(a) => tp == a,
                    Interval(a, b) => tp >= a && tp <= b,
                    InfInterval(a) => tp >= a,
                }
            }
        } else {
            false
        }
    }

    fn has_gap(self: &mut Self, tp: usize) -> Option<usize> {
        // Defensive: an emptied sequence would mean every retained position was
        // cleaned away, so the query position itself is the gap. Unreachable
        // through the public API (the trailing InfInterval survives every
        // insert/clean_up), but the old code indexed out of bounds here.
        if self.satisfactions.is_empty() {
            return Some(tp);
        }

        // Strict containment instead of find_existing_element: its len()==1
        // shortcut reports containment unconditionally, which diverges from
        // the multi-run answer once clean_up collapses the vec to a single
        // run (e.g. [InfInterval(26)]: has_gap(24) must be Some(24), the
        // answer the uncleaned two-run sequence gives, not Some(25)).
        let index = find_index_neg(&self.satisfactions, tp).unwrap_or(0);
        let contained = index < self.satisfactions.len()
            && match self.satisfactions[index] {
                Literal(a) => tp == a,
                Interval(a, b) => tp >= a && tp <= b,
                InfInterval(a) => tp >= a,
            };
        if !contained {
            return Some(tp);
        }

        // Evidence watermark: if clean_up truncated the first run, answer with
        // its uncleaned low so cleanup never manufactures gap evidence.
        let low = self.satisfactions[index].low();
        let low = if index == 0 {
            self.first_run_orig_low.unwrap_or(low)
        } else {
            low
        };
        if low == 0 {
            None
        } else {
            Some(low - 1)
        }
    }

    fn clean_up(self: &mut Self, tp: usize) {
        if let Some(index) = find_index_neg(&self.satisfactions, tp) {
            // handle index
            if index == self.satisfactions.len() {
                self.satisfactions.clear();
                self.first_run_orig_low = None;
                return;
            }

            // Evidence watermark: the uncleaned low of the run at `index` (the
            // run that becomes the first run after the drain). If that run is
            // already the watermarked first run, its uncleaned low is the
            // existing watermark, not its stored low.
            let stored_low = self.satisfactions[index].low();
            let orig_low = if index == 0 {
                self.first_run_orig_low.unwrap_or(stored_low)
            } else {
                stored_low
            };

            let (update_index, new_elem) = match self.satisfactions[index] {
                Literal(a) => {
                    if tp < a {
                        (true, Literal(a))
                    } else {
                        (false, Literal(0))
                    }
                }
                Interval(a, b) => {
                    if b == tp || tp > b {
                        (false, Literal(0))
                    } else if tp + 1 == b {
                        (true, Literal(b))
                    } else if tp < a {
                        (true, Interval(a, b))
                    } else {
                        (true, Interval(tp + 1, b))
                    }
                }
                InfInterval(a) => {
                    if tp > a {
                        (true, InfInterval(tp + 1))
                    } else {
                        (true, InfInterval(a))
                    }
                }
            };

            let _ = self.satisfactions.drain(..=index);

            if update_index {
                let new_low = new_elem.low();
                self.first_run_orig_low = if new_low != orig_low {
                    Some(orig_low)
                } else {
                    None
                };
                self.satisfactions.insert(0, new_elem);
            } else {
                // the run at `index` was dropped entirely; the next run (the
                // new first run) keeps its true low
                self.first_run_orig_low = None;
            }
        }
    }
}

#[cfg(test)]
mod test {
    use itertools::Itertools;
    use crate::operators::data_structures::overlap_free_partial_sequences::anti_partial_sequence::{AntiIntervals, AntiPartialSequence, AntiSatisfactionDs, find_existing_element, find_index_neg};
    use crate::operators::data_structures::overlap_free_partial_sequences::anti_partial_sequence::AntiIntervals::{InfInterval, Interval, Literal};
    use crate::operators::data_structures::overlap_free_partial_sequences::partial_sequence::PartialSequence;

    #[test]
    fn past_from_to_test() {
        let mut p = AntiPartialSequence::empty();
        p.satisfactions = vec![
            Interval(5, 10),
            Interval(12, 20),
            Literal(23),
            InfInterval(25),
        ];

        assert_eq!(None, p.past_from_to(0, 10));

        assert_eq!(None, p.past_from_to(2, 9));
        assert_eq!(None, p.past_from_to(1, 9));
        assert_eq!(Some(Interval(5, 10)), p.past_from_to(5, 12));
        assert_eq!(Some(Interval(5, 8)), p.past_from_to(5, 9));

        assert_eq!(None, p.past_from_to(7, 7));
        assert_eq!(Some(Interval(6, 8)), p.past_from_to(6, 9));

        assert_eq!(Some(Interval(26, 99)), p.past_from_to(26, 100));
        assert_eq!(None, p.past_from_to(30, 30));
        assert_eq!(None, p.past_from_to(24, 30));

        assert_eq!(None, p.past_from_to(22, 23));
        assert_eq!(None, p.past_from_to(22, 24));
        assert_eq!(None, p.past_from_to(23, 23));
        assert_eq!(Some(Literal(23)), p.past_from_to(23, 50));
    }

    #[test]
    fn future_from_to_test() {
        let mut p = AntiPartialSequence::empty();
        p.satisfactions = vec![
            Interval(5, 10),
            Interval(12, 20),
            Literal(23),
            InfInterval(25),
        ];

        assert_eq!(Some(Interval(5, 10)), p.future_from_to(10));
        assert_eq!(Some(Interval(5, 9)), p.future_from_to(9));
        assert_eq!(Some(Interval(5, 8)), p.future_from_to(8));

        assert_eq!(Some(Literal(5)), p.future_from_to(5));
        assert_eq!(None, p.future_from_to(4));

        assert_eq!(Some(Interval(12, 20)), p.future_from_to(20));
        assert_eq!(Some(Interval(12, 21)), p.future_from_to(21));
        assert_eq!(None, p.future_from_to(22));

        assert_eq!(Some(Literal(12)), p.future_from_to(12));
        assert_eq!(Some(Interval(12, 13)), p.future_from_to(13));

        assert_eq!(Some(Literal(23)), p.future_from_to(23));
        assert_eq!(Some(Interval(23, 24)), p.future_from_to(24));

        assert_eq!(Some(Literal(25)), p.future_from_to(25));
        assert_eq!(Some(Interval(25, 27)), p.future_from_to(27));
        assert_eq!(Some(Interval(25, 29)), p.future_from_to(29));
    }

    #[test]
    fn find_index_negn() {
        let mut p = AntiPartialSequence::empty();
        p.satisfactions = vec![
            AntiIntervals::Interval(5, 10),
            AntiIntervals::Interval(12, 20),
            AntiIntervals::InfInterval(25),
        ];

        assert_eq!(Some(0), find_index_neg(&p.satisfactions, 0));

        assert_eq!(Some(0), find_index_neg(&p.satisfactions, 5));
        assert_eq!(Some(0), find_index_neg(&p.satisfactions, 6));
        assert_eq!(Some(0), find_index_neg(&p.satisfactions, 10));

        assert_eq!(Some(1), find_index_neg(&p.satisfactions, 11));

        assert_eq!(Some(1), find_index_neg(&p.satisfactions, 12));
        assert_eq!(Some(1), find_index_neg(&p.satisfactions, 15));
        assert_eq!(Some(1), find_index_neg(&p.satisfactions, 20));

        assert_eq!(Some(2), find_index_neg(&p.satisfactions, 23));

        assert_eq!(Some(2), find_index_neg(&p.satisfactions, 25));
        assert_eq!(Some(2), find_index_neg(&p.satisfactions, 30));
        assert_eq!(Some(2), find_index_neg(&p.satisfactions, 200));
    }

    #[test]
    fn find_existing_elmentn() {
        let mut p = AntiPartialSequence::empty();
        p.satisfactions = vec![
            AntiIntervals::Interval(5, 10),
            AntiIntervals::Interval(12, 20),
            AntiIntervals::InfInterval(25),
        ];

        assert_eq!(None, find_existing_element(&p.satisfactions, 0));

        assert_eq!(Some(0), find_existing_element(&p.satisfactions, 5));
        assert_eq!(Some(0), find_existing_element(&p.satisfactions, 6));
        assert_eq!(Some(0), find_existing_element(&p.satisfactions, 10));

        assert_eq!(None, find_existing_element(&p.satisfactions, 11));

        assert_eq!(Some(1), find_existing_element(&p.satisfactions, 12));
        assert_eq!(Some(1), find_existing_element(&p.satisfactions, 15));
        assert_eq!(Some(1), find_existing_element(&p.satisfactions, 20));

        assert_eq!(None, find_existing_element(&p.satisfactions, 23));

        assert_eq!(Some(2), find_existing_element(&p.satisfactions, 25));
        assert_eq!(Some(2), find_existing_element(&p.satisfactions, 30));
        assert_eq!(Some(2), find_existing_element(&p.satisfactions, 200));
    }

    #[test]
    fn find_existing_elmentn1() {
        let mut p = AntiPartialSequence::empty();
        p.satisfactions = vec![
            AntiIntervals::Interval(5, 10),
            AntiIntervals::Interval(12, 20),
            AntiIntervals::Literal(23),
            AntiIntervals::InfInterval(25),
        ];

        assert_eq!(None, find_existing_element(&p.satisfactions, 0));

        assert_eq!(Some(0), find_existing_element(&p.satisfactions, 5));
        assert_eq!(Some(0), find_existing_element(&p.satisfactions, 6));
        assert_eq!(Some(0), find_existing_element(&p.satisfactions, 10));

        assert_eq!(None, find_existing_element(&p.satisfactions, 11));

        assert_eq!(Some(1), find_existing_element(&p.satisfactions, 12));
        assert_eq!(Some(1), find_existing_element(&p.satisfactions, 15));
        assert_eq!(Some(1), find_existing_element(&p.satisfactions, 20));

        assert_eq!(None, find_existing_element(&p.satisfactions, 22));
        assert_eq!(Some(2), find_existing_element(&p.satisfactions, 23));
        assert_eq!(None, find_existing_element(&p.satisfactions, 24));

        assert_eq!(Some(3), find_existing_element(&p.satisfactions, 25));
        assert_eq!(Some(3), find_existing_element(&p.satisfactions, 30));
        assert_eq!(Some(3), find_existing_element(&p.satisfactions, 200));
    }

    #[test]
    fn get_suffix() {
        let mut p = AntiPartialSequence::empty();
        p.satisfactions = vec![
            Interval(5, 9),
            Literal(11),
            Interval(13, 20),
            InfInterval(25),
        ];

        assert_eq!(Some(Literal(11)), p.get_suffix(11));

        assert_eq!(Some(Interval(13, 20)), p.get_suffix(13));
        assert_eq!(Some(Interval(13, 20)), p.get_suffix(15));
        assert_eq!(Some(Interval(13, 20)), p.get_suffix(20));

        assert_eq!(None, p.get_suffix(3));
        assert_eq!(Some(Interval(5, 9)), p.get_suffix(5));

        assert_eq!(None, p.get_suffix(0));
        assert_eq!(Some(InfInterval(25)), p.get_suffix(25));
        assert_eq!(Some(InfInterval(25)), p.get_suffix(30));
    }

    #[test]
    fn get_seq_prefix() {
        let mut p = AntiPartialSequence::empty();
        p.satisfactions = vec![Interval(5, 10), Interval(12, 20), InfInterval(22)];
        assert_eq!(Some(Interval(5, 11)), p.get_seq_prefix(11));
        assert_eq!(Some(Literal(12)), p.get_seq_prefix(12));
        assert_eq!(Some(Literal(5)), p.get_seq_prefix(5));
        assert_eq!(None, p.get_seq_prefix(4));
        assert_eq!(Some(Interval(12, 21)), p.get_seq_prefix(21));
        assert_eq!(Some(Interval(12, 15)), p.get_seq_prefix(15));

        let mut p = AntiPartialSequence::empty();
        p.satisfactions = vec![Interval(5, 8), Literal(10), Interval(12, 20)];
        assert_eq!(Some(Interval(10, 11)), p.get_seq_prefix(11));
        assert_eq!(Some(Literal(10)), p.get_seq_prefix(10));
        assert_eq!(Some(Literal(5)), p.get_seq_prefix(5));
    }

    #[test]
    fn get_prefix() {
        let mut p = AntiPartialSequence::empty();
        p.satisfactions = vec![Interval(5, 9), Literal(11), Interval(13, 20)];

        assert_eq!(Some(Literal(11)), p.get_prefix(11));

        assert_eq!(Some(Interval(13, 20)), p.get_prefix(13));
        assert_eq!(Some(Interval(13, 20)), p.get_prefix(15));
        assert_eq!(Some(Interval(13, 20)), p.get_prefix(20));

        assert_eq!(None, p.get_prefix(3));
        assert_eq!(Some(Interval(5, 9)), p.get_prefix(5));
    }

    #[test]
    fn dedup() {
        let mut p = PartialSequence::empty();
        p.insert(0);
        for _ in 0..10 {
            p.insert(2);
        }
        println!("{:?}", p.satisfactions);

        let mut p = PartialSequence::empty();
        p.insert(2);
        for _ in 0..10 {
            p.insert(0);
        }
        println!("{:?}", p.satisfactions);
    }

    #[test]
    fn clean_up_test() {
        // given a time point of an advanced frontier or gap remove every satisfaction <= the given time point
        let data = vec![
            AntiIntervals::Interval(1, 7),
            AntiIntervals::Literal(9),
            AntiIntervals::Interval(15, 56),
            AntiIntervals::Literal(58),
            AntiIntervals::Interval(60, 78),
            InfInterval(90),
        ];
        let mut ds_since = AntiPartialSequence::empty();
        ds_since.satisfactions = data.clone();

        // both receive it is safe to drop everything including 0
        ds_since.clean_up(0);
        println!("After clean up 0: {:?}", ds_since.satisfactions);
        assert_eq!(ds_since.satisfactions, data.clone());

        // both receive the notification that time point 8 is a gap
        ds_since.clean_up(8);
        println!("After clean up 8: {:?}", ds_since.satisfactions);
        assert_eq!(
            ds_since.satisfactions,
            vec![
                AntiIntervals::Literal(9),
                AntiIntervals::Interval(15, 56),
                AntiIntervals::Literal(58),
                AntiIntervals::Interval(60, 78),
                InfInterval(90)
            ]
        );

        // both receive it is safe to drop everything including 20
        ds_since.clean_up(20);
        println!("After clean up 20: {:?}", ds_since.satisfactions);
        assert_eq!(
            ds_since.satisfactions,
            vec![
                AntiIntervals::Interval(21, 56),
                AntiIntervals::Literal(58),
                AntiIntervals::Interval(60, 78),
                InfInterval(90)
            ]
        );

        // both receive it is safe to drop everything including 100
        ds_since.clean_up(100);
        println!("After clean up 100: {:?}", ds_since.satisfactions);
        assert_eq!(ds_since.satisfactions, vec![InfInterval(101)]);
    }

    #[test]
    fn contains_test() {
        let data = vec![
            AntiIntervals::Interval(1, 7),
            AntiIntervals::Literal(9),
            AntiIntervals::Interval(15, 56),
            AntiIntervals::Literal(58),
            AntiIntervals::Interval(60, 78),
            InfInterval(100),
        ];
        let mut ds = AntiPartialSequence::empty();
        ds.satisfactions = data.clone();

        assert!(!ds.contains(0));

        assert!(ds.contains(1));
        assert!(ds.contains(5));
        assert!(ds.contains(7));

        assert!(!ds.contains(8));

        assert!(ds.contains(9));

        assert!(ds.contains(30));
        assert!(!ds.contains(57));
        assert!(ds.contains(58));

        assert!(ds.contains(65));
        assert!(ds.contains(78));

        assert!(!ds.contains(99));

        assert!(ds.contains(100));
        assert!(ds.contains(101));
    }

    #[test]
    fn insert_property_in_order_gap_6() {
        let correct = vec![AntiIntervals::Literal(3), InfInterval(7)];

        let items = [0, 1, 2, 4, 5, 6];
        for perm in items.iter().permutations(items.len()) {
            let mut ds = AntiPartialSequence::empty();
            for i in perm {
                ds.insert(i.clone());
                println!("After Sats {:?}\n", ds.satisfactions);
            }
            println!("---------------------------------");
            assert_eq!(ds.satisfactions, correct);
        }
    }

    #[test]
    fn insert_property_in_order_gap2_6() {
        let correct = vec![
            AntiIntervals::Literal(1),
            AntiIntervals::Literal(3),
            AntiIntervals::Interval(7, 9),
            InfInterval(11),
        ];

        let items = [0, 2, 4, 5, 6, 10];
        for perm in items.iter().permutations(items.len()) {
            let mut ds = AntiPartialSequence::empty();
            for i in perm {
                ds.insert(i.clone());
            }
            assert_eq!(ds.satisfactions, correct);
        }
    }

    #[test]
    fn insert_property_in_order_8() {
        let correct = vec![InfInterval(8)];

        let items = [0, 1, 2, 3, 4, 5, 6, 7];
        for perm in items.iter().permutations(items.len()) {
            let mut ds = AntiPartialSequence::empty();
            for i in perm {
                ds.insert(i.clone());
            }
            assert_eq!(ds.satisfactions, correct);
        }
    }

    #[test]
    fn insert_property_in_order_gap_8() {
        let correct = vec![
            AntiIntervals::Literal(3),
            AntiIntervals::Interval(7, 8),
            InfInterval(10),
        ];

        let items = [0, 1, 2, 4, 5, 6, 9];
        for perm in items.iter().permutations(items.len()) {
            let mut ds = AntiPartialSequence::empty();
            for i in perm {
                ds.insert(i.clone());
            }
            assert_eq!(ds.satisfactions, correct);
        }
    }

    #[test]
    fn insert_property_in_order_gap2_8() {
        let correct = vec![
            AntiIntervals::Literal(1),
            AntiIntervals::Literal(3),
            AntiIntervals::Interval(7, 9),
            InfInterval(13),
        ];

        let items = [0, 2, 4, 5, 6, 10, 11, 12];
        for perm in items.iter().permutations(items.len()) {
            let mut ds = AntiPartialSequence::empty();
            for i in perm {
                ds.insert(i.clone());
            }
            assert_eq!(ds.satisfactions, correct);
        }
    }

    #[test]
    fn insert_property_in_order_10() {
        let correct = vec![InfInterval(10)];

        let items = [0, 1, 2, 3, 4, 5, 6, 7, 8, 9];
        for perm in items.iter().permutations(items.len()) {
            let mut ds = AntiPartialSequence::empty();
            for i in perm {
                ds.insert(i.clone());
            }
            assert_eq!(ds.satisfactions, correct);
        }
    }

    #[test]
    fn insert_property_in_order_gap_10() {
        let correct = vec![
            AntiIntervals::Literal(3),
            AntiIntervals::Literal(7),
            AntiIntervals::Interval(10, 99),
            InfInterval(102),
        ];

        let items = [0, 1, 2, 4, 5, 6, 8, 9, 100, 101];
        for perm in items.iter().permutations(items.len()) {
            let mut ds = AntiPartialSequence::empty();
            for i in perm {
                ds.insert(i.clone());
            }
            assert_eq!(ds.satisfactions, correct);
        }
    }

    #[test]
    fn insert_property_in_order_gap2_10() {
        let correct = vec![
            AntiIntervals::Literal(1),
            AntiIntervals::Literal(3),
            AntiIntervals::Interval(7, 9),
            AntiIntervals::Literal(13),
            AntiIntervals::Literal(15),
            InfInterval(17),
        ];

        let items = [0, 2, 4, 5, 6, 10, 11, 12, 14, 16];
        for perm in items.iter().permutations(items.len()) {
            let mut ds = AntiPartialSequence::empty();
            for i in perm {
                ds.insert(i.clone());
            }
            assert_eq!(ds.satisfactions, correct);
        }
    }

    // --- evidence-watermark tests: has_gap exactness across clean_up ---

    #[test]
    fn anti_never_empties_and_keeps_trailing_infinterval() {
        let mut s = AntiPartialSequence::empty();
        let inserts = [3usize, 7, 8, 20, 21, 40];
        let cleanups = [0usize, 5, 9, 22, 39, 41, 100];
        for (i, tp) in inserts.iter().enumerate() {
            s.insert(*tp);
            s.clean_up(cleanups[i]);
            assert!(!s.satisfactions.is_empty());
            assert!(matches!(s.satisfactions.last().unwrap(), InfInterval(_)));
        }
        s.clean_up(cleanups[6]);
        assert!(!s.satisfactions.is_empty());
        assert!(matches!(s.satisfactions.last().unwrap(), InfInterval(_)));
    }

    #[test]
    fn truncating_clean_up_must_not_fabricate_gap_evidence() {
        // past_neg_since regime: no alpha ever observed, the min_tps leg runs
        // clean_up(4) and truncates [InfInterval(0)] -> [InfInterval(5)].
        // has_gap must keep answering None, exactly like the uncleaned
        // sequence, not Some(4).
        let mut cleaned = AntiPartialSequence::empty();
        let mut uncleaned = AntiPartialSequence::empty();
        cleaned.clean_up(4);
        assert_eq!(uncleaned.has_gap(20), None);
        assert_eq!(cleaned.has_gap(20), None);
        assert_eq!(cleaned.has_gap(5), None);
    }

    #[test]
    fn truncating_clean_up_preserves_has_gap_value() {
        // anti run [3,30] (alpha at 0,1,2 and 31): truncation at 9 must not
        // inflate the reported gap from Some(2) to Some(9).
        let mut cleaned = AntiPartialSequence::empty();
        let mut uncleaned = AntiPartialSequence::empty();
        for s in [&mut cleaned, &mut uncleaned] {
            for tp in [0usize, 1, 2, 31] {
                s.insert(tp);
            }
        }
        cleaned.clean_up(9);
        assert_eq!(uncleaned.has_gap(15), Some(2));
        assert_eq!(cleaned.has_gap(15), Some(2));
        assert_eq!(cleaned.has_gap(10), Some(2));
        // at and above the anti run: identical too
        assert_eq!(uncleaned.has_gap(31), Some(31));
        assert_eq!(cleaned.has_gap(31), Some(31));
    }

    #[test]
    fn hole_bound_clean_up_keeps_exact_answers() {
        // future_neg_until regime: cleanup bounds always come from has_gap
        // (holes); answers above the bound must be untouched.
        let mut cleaned = AntiPartialSequence::empty();
        let mut uncleaned = AntiPartialSequence::empty();
        for s in [&mut cleaned, &mut uncleaned] {
            for tp in [2usize, 8, 9, 10, 25] {
                s.insert(tp);
            }
        }
        // anti runs: [0,1],[3,7],[11,24],[26,inf)
        let g = cleaned.has_gap(15).unwrap();
        assert_eq!(g, 10);
        cleaned.clean_up(g);
        for q in [11usize, 20, 24, 25, 26, 40] {
            assert_eq!(cleaned.has_gap(q), uncleaned.has_gap(q), "q={}", q);
        }
    }

    #[test]
    fn has_gap_single_run_boundary_matches_multi_run_answer() {
        // find_existing_element's len()==1 shortcut must not leak into
        // has_gap: dropping [0,23] entirely leaves [InfInterval(26)]; queries
        // in the hole 24..=25 must answer Some(q) like the uncleaned sequence.
        let mut cleaned = AntiPartialSequence::empty();
        let mut uncleaned = AntiPartialSequence::empty();
        for s in [&mut cleaned, &mut uncleaned] {
            for tp in [24usize, 25] {
                s.insert(tp);
            }
        }
        // anti: [Interval(0,23), InfInterval(26)]
        cleaned.clean_up(23);
        assert_eq!(uncleaned.has_gap(24), Some(24));
        assert_eq!(cleaned.has_gap(24), Some(24));
        assert_eq!(cleaned.has_gap(25), Some(25));
        assert_eq!(uncleaned.has_gap(30), Some(25));
        assert_eq!(cleaned.has_gap(30), Some(25));
    }

    #[test]
    fn watermark_cleared_when_hole_punched_at_first_run_start() {
        let mut cleaned = AntiPartialSequence::empty();
        let mut uncleaned = AntiPartialSequence::empty();
        for s in [&mut cleaned, &mut uncleaned] {
            for tp in [0usize, 1, 2, 31] {
                s.insert(tp);
            }
        }
        cleaned.clean_up(9); // [Interval(10,30), ...], watermark = 3
        for s in [&mut cleaned, &mut uncleaned] {
            s.insert(10);
        }
        // uncleaned: [Interval(3,9), Interval(11,30), InfInterval(32)]
        assert_eq!(uncleaned.has_gap(15), Some(10));
        assert_eq!(cleaned.has_gap(15), Some(10));
    }

    #[test]
    fn watermark_survives_first_alpha_after_truncation() {
        // clean_up before any alpha (beta-only key), then the first alpha
        // insert takes the !init path and rebuilds the uncleaned shape;
        // answers stay exact throughout.
        let mut cleaned = AntiPartialSequence::empty();
        let mut uncleaned = AntiPartialSequence::empty();
        cleaned.clean_up(4); // [InfInterval(5)], watermark = 0
        for s in [&mut cleaned, &mut uncleaned] {
            s.insert(30);
        }
        assert_eq!(uncleaned.has_gap(15), None);
        assert_eq!(cleaned.has_gap(15), None);
        assert_eq!(cleaned.has_gap(30), Some(30));
        assert_eq!(uncleaned.has_gap(35), Some(30));
        assert_eq!(cleaned.has_gap(35), Some(30));
    }
}
