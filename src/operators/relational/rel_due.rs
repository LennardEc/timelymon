//! Clean-up of the projection's dedup store through due points. (Joins, unions
//! and anti-joins keep the statistics trigger.)
//!
//! A relational operator keeps, per key, the ranges of time points at which a
//! tuple holds until no later input can need them: a range is dead once the
//! cut, the last time point below every open input frontier, has reached its
//! end. Every key is filed under a due point, the cut at which its earliest
//! range is dead, and an advance of the cut visits only the due keys. A visit
//! that frees no whole range (the earliest range grew, or was only cut back)
//! makes the key wait as long again as it has gone without freeing one, so a
//! key whose range keeps growing is visited a logarithmic number of times.
//!
//! Under the interval order the cut is the end of the settled PREFIX, the time
//! point below the frontiers' floor: a time point settled above a live island
//! is not cut until the island settles, which keeps its ranges longer, never
//! too short.
//!
//! What a visit removes is decided by the store's clean-up rule at the cut, as
//! before. The due point only decides when a key is looked at: a late one
//! keeps dead ranges longer, an early one costs a visit; neither changes a
//! verdict.

use crate::building_blocks::fast_hash::FastMap as HashMap;
use crate::building_blocks::state_cleaner_data_structures::due_index::DueIndex;
use crate::operators::data_structures::types::CleanUp;
use crate::types::{TDataTime, Valuation};

/// The cut of a relational operator.
pub(crate) struct RelCut {
    notified_until: Option<usize>,
    highest_time_point: Option<usize>,
}

impl RelCut {
    pub(crate) fn new() -> Self {
        Self { notified_until: None, highest_time_point: None }
    }

    /// By bounds, not by variant: a covering stamp `Interval(lo, hi)` bounds
    /// its payload, so `hi` is the highest time point it can carry.
    pub(crate) fn register_time(&mut self, time: TDataTime) {
        if let Some((_, hi)) = time.bounds() {
            self.highest_time_point = Some(self.highest_time_point.map_or(hi, |h| h.max(hi)));
        }
    }

    /// The last time point below every input frontier still holding a time
    /// point (a frontier at Top delivers no more time-point data), or the
    /// highest time point seen once every input is closed; `Some` only when it
    /// advanced since the last call. Each frontier comes as its `scalar()`
    /// floor, so the cut ends the settled prefix.
    pub(crate) fn advance(&mut self, frontier: Vec<Option<TDataTime>>) -> Option<usize> {
        if frontier.is_empty() {
            return None;
        }
        let cut = if frontier.iter().all(|f| f.is_none()) {
            self.highest_time_point?
        } else {
            let min = frontier
                .iter()
                .filter_map(|f| f.as_ref().and_then(|t| t.bounds()).map(|(lo, _)| lo))
                .min()?;
            if min == 0 {
                return None;
            }
            min - 1
        };
        if self.notified_until.map_or(false, |old| cut <= old) {
            return None;
        }
        self.notified_until = Some(cut);
        Some(cut)
    }
}

/// The outcome of a due-point visit.
pub(crate) enum Visit {
    /// The store has no entry for the key.
    Missing,
    /// The clean-up rule let the entry go, and it was removed.
    Removed,
    /// The entry stays: whether the visit freed a whole range, and where its
    /// earliest remaining range ends.
    Kept { freed: bool, first_end: Option<usize> },
}

/// Due points over one store of the operator.
pub(crate) struct RelDue {
    index: DueIndex,
    ids: Vec<u32>,
    id_of: HashMap<Valuation, u32>,
}

impl RelDue {
    pub(crate) fn new() -> Self {
        Self { index: DueIndex::new(), ids: Vec::new(), id_of: HashMap::default() }
    }

    fn due_for(&self, first_end: Option<usize>, pace: usize) -> usize {
        let floor = self.index.last_cut() + pace;
        first_end.map_or(floor, |end| end.max(floor))
    }

    /// File a new key whose earliest stored range ends at `first_end`; returns
    /// its id.
    pub(crate) fn file(&mut self, key: Valuation, first_end: Option<usize>) -> u32 {
        let due = self.due_for(first_end, 1);
        let id = self.index.file_new(key.clone(), due);
        self.id_of.insert(key, id);
        id
    }

    /// A stored key's earliest range now ends sooner than before (ranges arrived
    /// out of order): move its due point forward. Callers touch only then;
    /// touching on every insert would undo the doubling wait of a key whose
    /// range keeps growing.
    pub(crate) fn touch(&mut self, key: &Valuation, first_end: Option<usize>) {
        if let (Some(&id), Some(end)) = (self.id_of.get(key), first_end) {
            let due = end.max(self.index.last_cut() + 1);
            self.index.lower(id, due);
        }
    }

    /// Visit the keys due at `cut` of a store keyed like the index. `visit`
    /// applies the clean-up rule at the cut and reports whether the key may go,
    /// whether it freed a whole range and where its earliest remaining range
    /// ends; a key that may go is removed from the store.
    pub(crate) fn clean<V>(
        &mut self,
        cut: usize,
        store: &mut HashMap<Valuation, V>,
        mut visit: impl FnMut(&mut V) -> (CleanUp, bool, Option<usize>),
    ) {
        self.clean_with(cut, |key| {
            let Some(entry) = store.get_mut(key) else {
                return Visit::Missing;
            };
            match visit(entry) {
                (CleanUp::CleanUp, _, _) => {
                    store.remove(key);
                    Visit::Removed
                }
                (CleanUp::Keep, freed, first_end) => Visit::Kept { freed, first_end },
            }
        });
    }

    /// Visit the keys due at `cut`; `visit` finds the key's entry, applies the
    /// clean-up rule and removes the entry itself when the rule lets it go.
    pub(crate) fn clean_with(&mut self, cut: usize, mut visit: impl FnMut(&Valuation) -> Visit) {
        self.index.set_last_cut(cut);
        let mut ids = std::mem::take(&mut self.ids);
        self.index.take_due(cut, &mut ids);
        for id in ids.drain(..) {
            match visit(self.index.key(id)) {
                Visit::Missing => {
                    let key = self.index.release(id);
                    self.id_of.remove(&key);
                }
                Visit::Removed => {
                    let key = self.index.release(id);
                    self.id_of.remove(&key);
                }
                Visit::Kept { freed, first_end } => {
                    let pace = if freed {
                        self.index.renew(id, cut);
                        1
                    } else {
                        self.index.age(id, cut).max(1)
                    };
                    let due = self.due_for(first_end, pace);
                    self.index.refile(id, due);
                }
            }
        }
        self.ids = ids;
    }
}

#[cfg(test)]
mod rel_due_tests {
    use super::{RelCut, RelDue};
    use crate::building_blocks::fast_hash::FastMap as HashMap;
    use crate::operators::data_structures::types::CleanUp;
    use crate::parser::formula_syntax_tree::Constant::Int;
    use crate::types::TDataTime::{self, TimePoint, Top};
    use crate::types::FrontierScalar;
    use timely::progress::Antichain;

    /// A frontier's `scalar()` floor from its live bounds: `(lo, usize::MAX)`
    /// is the open tail at `lo`, `(t, t)` the single live time point `t`.
    fn floor(live: &[(usize, usize)]) -> Option<TDataTime> {
        let mut a = Antichain::new();
        for &(lo, hi) in live {
            a.insert(TDataTime::covering(lo, hi));
        }
        a.scalar()
    }

    fn open(tp: usize) -> (usize, usize) {
        (tp, usize::MAX)
    }

    #[test]
    fn the_cut_skips_top_and_waits_for_all_closed() {
        let mut c = RelCut::new();
        c.register_time(TimePoint(7));
        let (a, b) = (floor(&[open(5)]), floor(&[open(3)]));
        assert_eq!(c.advance(vec![a.clone(), b.clone()]), Some(2));
        assert_eq!(c.advance(vec![a.clone(), b]), None);
        assert_eq!(c.advance(vec![a, Some(Top)]), Some(4));
        assert_eq!(c.advance(vec![floor(&[]), floor(&[])]), Some(7));
    }

    /// A gapped frontier cuts at its floor: the time points settled above the
    /// live island wait until it settles.
    #[test]
    fn the_cut_ends_the_settled_prefix() {
        let mut c = RelCut::new();
        // a covering stamp counts with its last time point
        c.register_time(TDataTime::covering(8, 13));
        assert_eq!(c.advance(vec![floor(&[(0, 0), open(5)])]), None);
        assert_eq!(c.advance(vec![floor(&[(4, 6), open(10)])]), Some(3));
        assert_eq!(c.advance(vec![floor(&[open(10)])]), Some(9));
        // the tail went, one time point stays live
        assert_eq!(c.advance(vec![floor(&[(12, 12)])]), Some(11));
        assert_eq!(c.advance(vec![floor(&[])]), Some(13));
    }

    #[test]
    fn a_key_is_visited_when_its_first_range_is_dead() {
        let mut d = RelDue::new();
        let mut store: HashMap<Vec<_>, (usize, usize)> = HashMap::default();
        // (first range end, ranges stored)
        store.insert(vec![Int(1)], (10, 2));
        store.insert(vec![Int(2)], (4, 1));
        d.file(vec![Int(1)], Some(10));
        d.file(vec![Int(2)], Some(4));
        let mut seen = Vec::new();
        d.clean(5, &mut store, |v| {
            seen.push(v.0);
            (CleanUp::CleanUp, true, None)
        });
        assert_eq!(seen, vec![4]);
        assert_eq!(store.len(), 1);
    }

    #[test]
    fn fruitless_visits_double_the_wait() {
        let mut d = RelDue::new();
        let mut store: HashMap<Vec<_>, usize> = HashMap::default();
        store.insert(vec![Int(1)], 0);
        d.file(vec![Int(1)], None);
        let mut visits = Vec::new();
        for cut in 1..=40 {
            d.clean(cut, &mut store, |v| {
                *v += 1;
                visits.push(cut);
                // the range keeps growing: nothing whole is freed
                (CleanUp::Keep, false, Some(cut + 1))
            });
        }
        assert!(visits.len() <= 8, "visits {:?}", visits);
    }
}
