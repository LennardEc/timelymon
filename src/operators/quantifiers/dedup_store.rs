//! Verdict dedup for an operator that can derive a verdict it already sent:
//! per valuation, the time points it was sent at (`DedupSequence`), and the
//! parts of new verdicts not sent before. The projection derives a projected
//! value once per tuple that projects to it; NOT UNTIL derives a position
//! again from each beta whose window reaches it.
//!
//! The two forget their records by different rules, so the rule is the
//! store's parameter (`DedupPolicy`):
//! - the projection files each key under the due window of its earliest
//!   interval and visits only the keys the settled set covers (`DueRecords`);
//! - NOT UNTIL walks all its records once as many records and intervals were
//!   added since the last walk as it held then (`AmortisedWalk`).

use crate::building_blocks::fast_hash::FastMap as HashMap;
use crate::building_blocks::state_cleaner_data_structures::due_index::DueWindow;
use crate::operators::data_structures::types::CleanUp;
use crate::operators::due_windows::reach::moved_down;
use crate::operators::quantifiers::dedup_sequence::DedupSequence;
use crate::operators::relational::rel_due::RelDue;
use crate::progress::settled::SettledView;
use crate::types::{TDataTime, TransmissionRange, Valuation};

/// How a dedup store forgets its records: it hears of every record filed and
/// changed, and of how many intervals each dedup kept.
pub(crate) trait DedupPolicy {
    /// `key`'s first record is `seq`.
    fn filed(&mut self, _key: &Valuation, _seq: &DedupSequence) {}
    /// `key`'s record `seq` changed; its earliest interval was `before`.
    fn touched(&mut self, _key: &Valuation, _before: Option<(usize, usize)>, _seq: &DedupSequence) {}
    /// A dedup kept `n` intervals.
    fn kept(&mut self, _n: usize) {}
}

/// The records of a verdict dedup and the rule that forgets them (module doc).
pub(crate) struct DedupStore<P> {
    stash: HashMap<Valuation, DedupSequence>,
    policy: P,
}

impl<P: DedupPolicy> DedupStore<P> {
    pub(crate) fn with_policy(policy: P) -> Self {
        Self { stash: HashMap::default(), policy }
    }

    /// The parts of `ranges` not sent for `key` before. The key is cloned only
    /// when its first record is stored; nothing to send stores nothing, since
    /// an empty record holds nothing to dedup against.
    pub(crate) fn dedup(&mut self, key: &Valuation, ranges: Vec<TransmissionRange>) -> Vec<TransmissionRange> {
        if ranges.is_empty() {
            return ranges;
        }
        let out = match self.stash.get_mut(key) {
            Some(seq) => {
                let before = seq.first_range();
                let out = seq.dedup(ranges);
                self.policy.touched(key, before, seq);
                out
            }
            None => {
                let mut seq = DedupSequence::new();
                let out = seq.dedup(ranges);
                self.policy.filed(key, &seq);
                self.stash.insert(key.clone(), seq);
                out
            }
        };
        self.policy.kept(out.len());
        out
    }

    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.stash.len()
    }
}

/// The projection's records, filed at due windows (see rel_due): every key
/// under the due window of its earliest recorded interval, the interval
/// itself, and visited only once the settled set covers it. No input can
/// arrive at a settled time point any more, so a visit forgets only intervals
/// no later input can overlap, and no pass walks all keys. A record is read
/// only by input at its own time point and reads no timestamp, so the input's
/// frontier is all the settled set needs.
///
/// The window is checked against the settled SET: under the interval order a
/// frontier of `{[4, 6], open(10)}` has settled 7..=9 while 4..=6 are live, and
/// the history of 7..=9 can go while the island stays. The history of a live
/// time point stays: forgetting it would let its duplicates through (MFOTL
/// verdicts are a set per time point, with no downstream dedup).
pub(crate) struct DueRecords {
    due: RelDue,
}

impl DedupPolicy for DueRecords {
    fn filed(&mut self, key: &Valuation, seq: &DedupSequence) {
        self.due.file(key.clone(), window_of(seq.first_range()));
    }

    fn touched(&mut self, key: &Valuation, before: Option<(usize, usize)>, seq: &DedupSequence) {
        let after = seq.first_range();
        if starts_or_ends_sooner(before, after) {
            self.due.touch(key, window_of(after));
        }
    }
}

impl DedupStore<DueRecords> {
    pub(crate) fn new() -> Self {
        Self::with_policy(DueRecords { due: RelDue::new() })
    }

    pub(crate) fn register_time(&mut self, time: &TDataTime) {
        self.policy.due.register_time(time);
    }

    /// Visit the keys whose window the settled set of the input (`view`)
    /// covers. A visit applies the store's clean-up rule below the first live
    /// time point at or after the earliest interval: everything from the
    /// interval up to there is settled.
    pub(crate) fn clean(&mut self, view: &SettledView) {
        self.policy.due.clean(view, &mut self.stash, |seqs, cut| {
            let before = seqs.len();
            let verdict = match seqs.first_range() {
                Some((start, _)) => seqs.clean_up(cut.bound_from(start)),
                // An empty record holds nothing to dedup against.
                None => CleanUp::CleanUp,
            };
            (verdict, seqs.len() < before, window_of(seqs.first_range()))
        });
    }

    /// `clean` under the frontiers `fs`, for the tests, which drive the
    /// passes from raw frontiers.
    #[cfg(test)]
    pub(crate) fn clean_frontiers(&mut self, fs: &[timely::progress::frontier::AntichainRef<'_, TDataTime>]) {
        self.clean(&SettledView::read(fs));
    }
}

fn window_of(range: Option<(usize, usize)>) -> Option<DueWindow> {
    range.map(|(start, end)| DueWindow::new(start, end))
}

/// Whether the earliest interval moved earlier at either end: one arrived out
/// of order ahead of it, or merged into it from below.
fn starts_or_ends_sooner(before: Option<(usize, usize)>, after: Option<(usize, usize)>) -> bool {
    moved_down(before.map(|r| r.1), after.map(|r| r.1))
        || matches!((before, after), (Some((b, _)), Some((a, _))) if a < b)
}

/// NOT UNTIL's records, forgotten by a walk over all of them once as many
/// records and intervals were added since the last walk as the store held
/// then (at least 1,024). The walk visits each record and each of its
/// intervals, so it is paid for by the additions.
pub(crate) struct AmortisedWalk {
    added: usize,
    walk_at: usize,
}

impl Default for AmortisedWalk {
    fn default() -> Self {
        Self { added: 0, walk_at: 1024 }
    }
}

impl DedupPolicy for AmortisedWalk {
    fn filed(&mut self, _key: &Valuation, _seq: &DedupSequence) {
        self.added += 1;
    }

    fn kept(&mut self, n: usize) {
        self.added += n;
    }
}

impl DedupStore<AmortisedWalk> {
    /// Whether enough was added since the last walk to pay for the next.
    pub(crate) fn walk_due(&self) -> bool {
        self.policy.added >= self.policy.walk_at
    }

    /// Visits every record: `keep(key, record)` keeps the record's intervals
    /// its rule keeps (`DedupSequence::retain_ranges`) and says whether any is
    /// left; a record left empty goes.
    pub(crate) fn walk(&mut self, mut keep: impl FnMut(&Valuation, &mut DedupSequence) -> bool) {
        self.stash.retain(|key, emitted| keep(key, emitted));
        let intervals = self.stash.values().map(DedupSequence::len).sum::<usize>();
        self.policy.walk_at = (self.stash.len() + intervals).max(1024);
        self.policy.added = 0;
    }

    /// Makes the next walk due, for the tests that drive an operator's visits
    /// on a few records.
    #[cfg(test)]
    pub(crate) fn make_walk_due(&mut self) {
        self.policy.added = self.policy.walk_at;
    }
}

#[cfg(test)]
mod amortised_walk_tests {
    use super::{AmortisedWalk, DedupStore};
    use crate::parser::formula_syntax_tree::Constant::Int;
    use crate::types::TransmissionRange::{Multiple, Single};

    // A dedup of nothing stores nothing: NOT UNTIL [a,*) parks every beta it
    // inserts and asked the dedup with no verdict, which kept an empty record
    // per tuple that no walk counted.
    #[test]
    fn nothing_to_send_stores_no_record() {
        let mut store = DedupStore::with_policy(AmortisedWalk::default());
        for k in 0..2_000 {
            assert!(store.dedup(&vec![Int(k)], vec![]).is_empty());
        }
        assert_eq!(store.len(), 0);
        assert!(!store.walk_due());
    }

    // The walk visits records and intervals, and both pay for it: 512 new
    // records of one interval each make it due, as 1,024 intervals do, and
    // the next walk is due once as many were added as the last one kept,
    // records and intervals.
    #[test]
    fn records_and_intervals_pay_for_the_walk() {
        let mut store = DedupStore::with_policy(AmortisedWalk::default());
        for k in 0..511 {
            store.dedup(&vec![Int(k)], vec![Single(0)]);
        }
        assert!(!store.walk_due());
        store.dedup(&vec![Int(511)], vec![Single(0)]);
        assert!(store.walk_due());
        // the walk keeps 700 records of one interval: 1,400 records and
        // intervals, above the least threshold of 1,024
        for k in 512..700 {
            store.dedup(&vec![Int(k)], vec![Single(0)]);
        }
        store.walk(|_, _| true);
        assert!(!store.walk_due());
        for k in 0..700 {
            store.dedup(&vec![Int(k)], vec![Single(2)]);
        }
        for k in 0..699 {
            store.dedup(&vec![Int(k)], vec![Multiple(4, 5)]);
        }
        assert!(!store.walk_due(), "1,399 intervals added");
        store.dedup(&vec![Int(699)], vec![Single(4)]);
        assert!(store.walk_due(), "1,400 intervals added");
        // a record whose every interval its rule refuses goes
        store.walk(|key, emitted| emitted.retain_ranges(|first, _| key[0] != Int(0) || first > 3));
        assert_eq!(store.len(), 700);
        store.walk(|key, emitted| emitted.retain_ranges(|_, _| key[0] != Int(0)));
        assert_eq!(store.len(), 699);
    }
}
