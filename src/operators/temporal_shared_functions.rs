use crate::parser::formula_syntax_tree::Constant;
use crate::types::{range_to_transmission_range, TransmissionRange, Valuation};
use crate::building_blocks::fast_hash::FastMap as HashMap;
use crate::operators::data_structures::observation_sequence::{InfinityIntervals, ObservationSequence};
use crate::progress::time_message::TimeMessage;
use std::ops::Range;

pub fn ranges_to_result(
    tuple: Vec<Constant>,
    vals: Vec<Range<usize>>,
    results: &mut HashMap<Valuation, Vec<TransmissionRange>>,
) {
    let ranges = vals
        .into_iter()
        .filter_map(|val| range_to_transmission_range(val))
        .collect::<Vec<TransmissionRange>>();
    if ranges.is_empty() {
        return;
    }
    let existing_ranges = results.entry(tuple).or_insert_with(Vec::new);
    merge_new_ranges(existing_ranges, ranges);
}

pub fn transmission_ranges_to_result(
    tuple: Vec<Constant>,
    ranges: Vec<TransmissionRange>,
    results: &mut HashMap<Valuation, Vec<TransmissionRange>>,
) {
    if ranges.is_empty() {
        return;
    }
    let existing_ranges = results.entry(tuple).or_insert_with(Vec::new);
    merge_new_ranges(existing_ranges, ranges);
}

// Merges a small batch of new ranges into an already sorted, overlap-free vector,
// keeping that invariant. Linear in existing + new, unlike re-running
// merge_and_sort_ranges over the whole accumulated vector per insertion.
fn merge_new_ranges(existing: &mut Vec<TransmissionRange>, mut new_ranges: Vec<TransmissionRange>) {
    fn push_merged(out: &mut Vec<TransmissionRange>, range: TransmissionRange) {
        if let Some(last) = out.last_mut() {
            if range.start() <= last.end() + 1 {
                let new_end = last.end().max(range.end());
                last.set_range(last.start(), new_end);
                return;
            }
        }
        out.push(range);
    }

    new_ranges.sort_unstable_by_key(|r| r.start());
    let old = std::mem::take(existing);
    existing.reserve(old.len() + new_ranges.len());

    let mut it_old = old.into_iter().peekable();
    let mut it_new = new_ranges.into_iter().peekable();
    loop {
        let take_old = match (it_old.peek(), it_new.peek()) {
            (Some(a), Some(b)) => a.start() <= b.start(),
            (Some(_), None) => true,
            (None, Some(_)) => false,
            (None, None) => break,
        };
        let range = if take_old {
            it_old.next().unwrap()
        } else {
            it_new.next().unwrap()
        };
        push_merged(existing, range);
    }
}

/// The time points a date at `tp` updates: `range`, the betas whose window
/// reaches the date, widened to the undated time points next to `tp`. The
/// date bounds their timestamps, from above below `tp` and from below above
/// it, which can put a position into the window of a beta there or place a
/// parked one. Undated time points further away keep their bounds (a nearer
/// date bounds them), and so do those above the last date (no date bounds
/// them from above, so none of their betas is placed by it).
pub fn with_undated_neighbours(range: Range<usize>, tp: usize, obs_seq: &ObservationSequence) -> Range<usize> {
    let below = match tp.checked_sub(1).map(|t| obs_seq.interval_at(t)) {
        Some(InfinityIntervals::Interval(first, last, ..)) if last + 1 == tp => first,
        _ => tp,
    };
    let above = match obs_seq.interval_at(tp + 1) {
        InfinityIntervals::Interval(first, last, ..) if first == tp + 1 => last + 1,
        _ => tp + 1,
    };
    range.start.min(below)..range.end.max(above)
}

/// The selector of one sweep over the time points of the time message `m`:
/// `select(t)` is the selector of a sweep at the time point `t` alone, and the
/// sweep over `m` looks at the hull of its first and its last time point's.
/// Both ends of a time point's selector move up with it, so the hull holds the
/// selector of every time point in between; a selector only chooses which
/// records to look at again, so a wider one is sound. For one time point it is
/// that time point's selector.
pub fn message_selector(
    m: &TimeMessage,
    mut select: impl FnMut(usize) -> Option<Range<usize>>,
) -> Option<Range<usize>> {
    let first = select(m.lo);
    if m.lo == m.hi {
        return first;
    }
    match (first, select(m.hi)) {
        (Some(a), Some(b)) => Some(a.start.min(b.start)..a.end.max(b.end)),
        (one, other) => one.or(other),
    }
}

/// The selector of a PREVIOUS or NEXT sweep over the time message `m`: from
/// the time point before its first one to its last one, each of whose
/// verdicts a timestamp of `m` can decide.
pub fn step_selector(m: &TimeMessage) -> Range<usize> {
    m.lo.saturating_sub(1)..m.hi + 1
}

pub fn build_range(range: Range<usize>, tp: usize) -> Range<usize> {
    if tp < range.end {
        tp..range.end
    } else if tp > range.end {
        range.start..tp
    } else {
        range
    }
}
