//! Clean-up of the projection's dedup store through due windows. (Joins,
//! unions and anti-joins keep the statistics trigger.) The merged join and
//! anti-join use it too, under a prefix: they are not set-aware and clean to a
//! cut, which they hand over as `SettledView::scalar(cut + 1)`, and file each
//! key under its earliest stored point.
//!
//! A relational operator keeps, per key, the ranges of time points at which a
//! tuple holds until no later input can need them: a range is dead once every
//! time point in it is settled, since no input can arrive there any more.
//! Every key is filed under the due window of its earliest range, the range
//! itself, and a change of the settled set visits only the keys whose window
//! it can have settled (see `DueIndex`). A visit that frees no whole range
//! (the earliest range grew, or was only cut back) makes the key wait as long
//! again as it has gone without freeing one, so a key whose range keeps
//! growing is visited a logarithmic number of times.
//!
//! The window is checked against the settled SET, not its prefix: a key whose
//! ranges lie above a live island is cleaned as soon as they are settled,
//! however long the island stays live. The records are per time point: the
//! record at c is read and changed only by input at c, so its window is
//! `[c, c]` (a range of such records, the earliest range) and an island below
//! or above it holds nothing back. Neither the window nor the rule reads a
//! timestamp, so the input frontiers alone decide it: the projection has no
//! time input (a temporal operator's windows need its time input's frontier
//! too, see `DueIndex::settled`).
//!
//! What a visit removes is decided by the store's clean-up rule, as before,
//! applied at the settled stretch that starts at the key's earliest range. The
//! window only decides when a key is looked at: a late one keeps dead ranges
//! longer, an early one costs a visit; neither changes a verdict.

use std::rc::Rc;

use crate::building_blocks::fast_hash::FastMap as HashMap;
use crate::building_blocks::state_cleaner_data_structures::due_index::{DueIndex, DueWindow, Finish};
use crate::operators::data_structures::types::CleanUp;
use crate::progress::settled::{SettledCut, SettledView};
use crate::types::{TDataTime, Valuation};

/// The outcome of a due-window visit.
pub(crate) enum Visit {
    /// The store has no entry for the key.
    Missing,
    /// The clean-up rule let the entry go, and it was removed.
    Removed,
    /// The entry stays: whether the visit freed a whole range, and the window
    /// of its earliest remaining range.
    Kept { freed: bool, window: Option<DueWindow> },
}

/// Due windows over one store of the operator.
pub(crate) struct RelDue {
    index: DueIndex,
    ids: Vec<u32>,
    /// Key -> id; the key is the index's, shared.
    id_of: HashMap<Rc<Valuation>, u32>,
}

impl RelDue {
    pub(crate) fn new() -> Self {
        Self { index: DueIndex::new(), ids: Vec::new(), id_of: HashMap::default() }
    }

    pub(crate) fn register_time(&mut self, time: &TDataTime) {
        self.index.register_time(time);
    }

    /// File a new key whose earliest stored range has the due window `window`;
    /// returns its id.
    pub(crate) fn file(&mut self, key: Valuation, window: Option<DueWindow>) -> u32 {
        let since = window.map_or(0, |w| w.start);
        let key = Rc::new(key);
        let id = self.index.file_new(Rc::clone(&key), window, since);
        self.id_of.insert(key, id);
        id
    }

    /// A stored key's earliest range now starts or ends sooner than before
    /// (ranges arrived out of order): lower its window. Callers touch only
    /// then; touching on every insert would undo the doubling wait of a key
    /// whose range keeps growing.
    pub(crate) fn touch(&mut self, key: &Valuation, window: Option<DueWindow>) {
        if let (Some(&id), Some(window)) = (self.id_of.get(key), window) {
            self.index.lower(id, window);
        }
    }

    /// Visit the due keys of a store keyed like the index, under the settled
    /// set `view` reads (every input of the store; per-time-point records
    /// need no time input, see the module doc). Call
    /// it after the activation's outputs are given. `visit` applies the
    /// clean-up rule under the settled set and reports whether the key may go,
    /// whether it freed a whole range and the window of its earliest remaining
    /// range; a key that may go is removed from the store.
    pub(crate) fn clean<V>(
        &mut self,
        view: &SettledView,
        store: &mut HashMap<Valuation, V>,
        mut visit: impl FnMut(&mut V, &SettledCut) -> (CleanUp, bool, Option<DueWindow>),
    ) {
        self.clean_with(view, |key, cut| {
            let Some(entry) = store.get_mut(key) else {
                return Visit::Missing;
            };
            match visit(entry, cut) {
                (CleanUp::CleanUp, _, _) => {
                    store.remove(key);
                    Visit::Removed
                }
                (CleanUp::Keep, freed, window) => Visit::Kept { freed, window },
            }
        });
    }

    /// Visit the due keys; `visit` finds the key's entry, applies the clean-up
    /// rule and removes the entry itself when the rule lets it go.
    pub(crate) fn clean_with(
        &mut self,
        view: &SettledView,
        mut visit: impl FnMut(&Valuation, &SettledCut) -> Visit,
    ) {
        let Some(cut) = self.index.settled(view) else {
            return;
        };
        let mut ids = std::mem::take(&mut self.ids);
        self.index.take_due(&cut, &mut ids);
        for id in ids.drain(..) {
            // The last time point of the settled stretch from the window's
            // start: the visit's position, which the pacing counts from.
            let reach = self.index.window(id).map(|w| cut.bound_from(w.start) - 1);
            match visit(self.index.key(id), &cut) {
                Visit::Missing | Visit::Removed => {
                    let key = self.index.release(id);
                    self.id_of.remove(&key);
                }
                Visit::Kept { freed, window } => {
                    let window = match reach {
                        Some(reach) => {
                            let pace = if freed {
                                self.index.renew(id, reach);
                                1
                            } else {
                                self.index.age(id, reach).max(1)
                            };
                            window.map(|w| w.reaching(Finish::At(reach + pace)))
                        }
                        None => window,
                    };
                    self.index.refile(id, window);
                }
            }
        }
        self.ids = ids;
    }

    /// `clean` under the frontiers `fs`, for the tests, which drive the
    /// passes from raw frontiers.
    #[cfg(test)]
    pub(crate) fn clean_frontiers<V>(
        &mut self,
        fs: &[timely::progress::frontier::AntichainRef<'_, TDataTime>],
        store: &mut HashMap<Valuation, V>,
        visit: impl FnMut(&mut V, &SettledCut) -> (CleanUp, bool, Option<DueWindow>),
    ) {
        self.clean(&SettledView::read(fs), store, visit);
    }
}

#[cfg(test)]
mod rel_due_tests {
    use super::RelDue;
    use crate::building_blocks::fast_hash::FastMap as HashMap;
    use crate::building_blocks::state_cleaner_data_structures::due_index::DueWindow;
    use crate::building_blocks::state_cleaner_data_structures::due_test_support::{frontier, open};
    use crate::operators::data_structures::types::CleanUp;
    use crate::parser::formula_syntax_tree::Constant::{self, Int};

    #[test]
    fn a_key_is_visited_when_its_first_range_is_settled() {
        let mut d = RelDue::new();
        let mut store: HashMap<Vec<_>, (usize, usize)> = HashMap::default();
        // (first range end, ranges stored)
        store.insert(vec![Int(1)], (10, 2));
        store.insert(vec![Int(2)], (4, 1));
        d.file(vec![Int(1)], Some(DueWindow::new(8, 10)));
        d.file(vec![Int(2)], Some(DueWindow::new(3, 4)));
        let mut seen = Vec::new();
        d.clean_frontiers(&[frontier(&[open(6)]).borrow()], &mut store, |v, _| {
            seen.push(v.0);
            (CleanUp::CleanUp, true, None)
        });
        assert_eq!(seen, vec![4]);
        assert_eq!(store.len(), 1);
    }

    /// The window is checked against the settled set: a live island below the
    /// first range does not hold the key, one inside it does (per-time-point
    /// records, whose window is their own time points).
    #[test]
    fn a_live_island_below_holds_nothing_back() {
        let mut d = RelDue::new();
        let mut store: HashMap<Vec<_>, usize> = HashMap::default();
        store.insert(vec![Int(1)], 20);
        store.insert(vec![Int(2)], 30);
        d.file(vec![Int(1)], Some(DueWindow::new(20, 22)));
        d.file(vec![Int(2)], Some(DueWindow::new(30, 32)));
        fn run(d: &mut RelDue, store: &mut HashMap<Vec<Constant>, usize>, live: &[(usize, usize)], seen: &mut Vec<usize>) {
            d.clean_frontiers(&[frontier(live).borrow()], store, |v, cut| {
                // the rule sees the settled stretch from the window's start
                assert!(cut.bound_from(*v) > *v + 2);
                seen.push(*v);
                (CleanUp::CleanUp, true, None)
            });
        }
        let mut seen = Vec::new();
        run(&mut d, &mut store, &[(0, 0), (31, 31), open(40)], &mut seen);
        assert_eq!(seen, vec![20]);
        run(&mut d, &mut store, &[(0, 0), open(40)], &mut seen);
        assert_eq!(seen, vec![20, 30]);
        assert!(store.is_empty());
    }

    #[test]
    fn fruitless_visits_double_the_wait() {
        let mut d = RelDue::new();
        let mut store: HashMap<Vec<_>, usize> = HashMap::default();
        store.insert(vec![Int(1)], 0);
        d.file(vec![Int(1)], Some(DueWindow::new(0, 0)));
        let mut visits = Vec::new();
        for tail in 1..=41 {
            d.clean_frontiers(&[frontier(&[open(tail)]).borrow()], &mut store, |v, _| {
                *v += 1;
                visits.push(tail);
                // the range keeps growing: nothing whole is freed
                (CleanUp::Keep, false, Some(DueWindow::new(0, tail)))
            });
        }
        assert!(visits.len() <= 8, "visits {:?}", visits);
        // and the waits double: each gap at least as long as the one before
        let gaps: Vec<usize> = visits.windows(2).map(|w| w[1] - w[0]).collect();
        assert!(gaps.windows(2).all(|g| g[1] >= g[0]), "gaps {:?}", gaps);
    }

    /// A visit that freed a range waits only for the next one.
    #[test]
    fn a_visit_that_frees_a_range_waits_for_the_next() {
        let mut d = RelDue::new();
        let mut store: HashMap<Vec<_>, Vec<(usize, usize)>> = HashMap::default();
        store.insert(vec![Int(1)], vec![(0, 1), (5, 6), (9, 9)]);
        d.file(vec![Int(1)], Some(DueWindow::new(0, 1)));
        let mut visits = Vec::new();
        for tail in 1..=12 {
            d.clean_frontiers(&[frontier(&[open(tail)]).borrow()], &mut store, |ranges, cut| {
                visits.push(tail);
                let bound = cut.bound_from(ranges[0].0);
                let before = ranges.len();
                ranges.retain(|&(_, hi)| hi >= bound);
                let window = ranges.first().map(|&(lo, hi)| DueWindow::new(lo, hi));
                let verdict = if ranges.is_empty() { CleanUp::CleanUp } else { CleanUp::Keep };
                (verdict, ranges.len() < before, window)
            });
        }
        assert_eq!(visits, vec![2, 7, 10]);
        assert!(store.is_empty());
    }
}
