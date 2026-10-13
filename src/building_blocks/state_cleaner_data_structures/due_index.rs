//! Due points for clean-up.
//!
//! Every key an operator holds is filed under a due point, the cut position at
//! which visiting the key pays: something it stores is dead by then, and the key
//! has not been looked at too recently. A key is paced by its last wait, so a
//! key whose state keeps living costs a logarithmic number of visits, and a
//! short-lived key is visited once, when it dies. Each advance of the cut takes
//! out only the due keys, so no pass walks all keys.
//!
//! The due point only decides when a key is looked at. What a visit removes is
//! decided by the operator's clean-up rule, which is safe at any cut. A late due
//! point keeps dead state longer and an early one costs a visit that files the
//! key again; neither changes a verdict.

use crate::parser::formula_syntax_tree::Constant;
use std::collections::BTreeSet;

pub struct DueIndex {
    /// (due point, key id): the keys in the order they fall due.
    due: BTreeSet<(usize, u32)>,
    /// Key id -> key; `None` marks a free id.
    keys: Vec<Option<Vec<Constant>>>,
    /// Key id -> the due point it is filed under.
    due_of: Vec<usize>,
    free: Vec<u32>,
    live: usize,
    /// Key id -> position of the cut at which a visit last removed something
    /// from it (or at which it was filed).
    changed: Vec<usize>,
    /// Position of the last cut: new keys are paced from it.
    last_cut: usize,
}

impl DueIndex {
    pub fn new() -> Self {
        Self {
            due: BTreeSet::new(),
            keys: Vec::new(),
            due_of: Vec::new(),
            free: Vec::new(),
            changed: Vec::new(),
            live: 0,
            last_cut: 0,
        }
    }

    /// Record the position of the cut being cleaned up to.
    pub fn set_last_cut(&mut self, pos: usize) {
        self.last_cut = self.last_cut.max(pos);
    }

    pub fn last_cut(&self) -> usize {
        self.last_cut
    }

    /// File a new key under `due`.
    pub fn file_new(&mut self, key: Vec<Constant>, due: usize) -> u32 {
        let id = match self.free.pop() {
            Some(id) => {
                self.keys[id as usize] = Some(key);
                self.changed[id as usize] = self.last_cut;
                id
            }
            None => {
                self.keys.push(Some(key));
                self.changed.push(self.last_cut);
                self.due_of.push(0);
                (self.keys.len() - 1) as u32
            }
        };
        self.live += 1;
        self.due_of[id as usize] = due;
        self.due.insert((due, id));
        id
    }

    /// How long a key has gone without a visit removing anything, measured to
    /// `now`. Pacing a fruitless visit by this age doubles the key's interval.
    pub fn age(&self, id: u32, now: usize) -> usize {
        now.saturating_sub(self.changed[id as usize])
    }

    /// A visit at `now` removed something from the key.
    pub fn renew(&mut self, id: u32, now: usize) {
        self.changed[id as usize] = now;
    }

    /// Move every key due at cut position `pos` into `out`.
    pub fn take_due(&mut self, pos: usize, out: &mut Vec<u32>) {
        while let Some(&(due, id)) = self.due.first() {
            if due > pos {
                break;
            }
            self.due.pop_first();
            out.push(id);
        }
    }

    pub fn key(&self, id: u32) -> &Vec<Constant> {
        self.keys[id as usize].as_ref().expect("due index: stale key id")
    }

    /// File a visited key again under its next due point.
    pub fn refile(&mut self, id: u32, due: usize) {
        self.due_of[id as usize] = due;
        self.due.insert((due, id));
    }

    /// Move a filed key to an earlier due point. A key that is not filed at
    /// the moment (taken out for a visit) keeps its place.
    pub fn lower(&mut self, id: u32, due: usize) {
        let filed = self.due_of[id as usize];
        if due < filed && self.due.remove(&(filed, id)) {
            self.due_of[id as usize] = due;
            self.due.insert((due, id));
        }
    }

    /// Drop a visited key the operator removed, handing back the key.
    pub fn release(&mut self, id: u32) -> Vec<Constant> {
        let key = self.keys[id as usize].take().expect("due index: stale key id");
        self.free.push(id);
        self.live -= 1;
        key
    }

    /// Number of keys held; equals the operator's key count between visits.
    pub fn len(&self) -> usize {
        self.live
    }

    /// Filed entries; equals `len()` between visits.
    pub fn filed(&self) -> usize {
        self.due.len()
    }
}

#[cfg(test)]
mod due_index_tests {
    use super::DueIndex;
    use crate::parser::formula_syntax_tree::Constant::Int;

    #[test]
    fn keys_come_out_in_due_order_and_only_when_due() {
        let mut d = DueIndex::new();
        let a = d.file_new(vec![Int(1)], 30);
        let b = d.file_new(vec![Int(2)], 10);
        let c = d.file_new(vec![Int(3)], 20);
        let mut out = Vec::new();
        d.take_due(9, &mut out);
        assert!(out.is_empty());
        d.take_due(20, &mut out);
        assert_eq!(out, vec![b, c]);
        out.clear();
        d.refile(b, 40);
        d.take_due(35, &mut out);
        assert_eq!(out, vec![a]);
        // only b is filed: a and c were taken and not filed again
        assert_eq!(d.filed(), 1);
        assert_eq!(d.len(), 3);
    }

    #[test]
    fn a_key_can_be_moved_earlier_but_not_later() {
        let mut d = DueIndex::new();
        let a = d.file_new(vec![Int(1)], 30);
        let b = d.file_new(vec![Int(2)], 20);
        d.lower(a, 40);
        d.lower(a, 10);
        let mut out = Vec::new();
        d.take_due(15, &mut out);
        assert_eq!(out, vec![a]);
        // taken out for a visit: lowering does not file it again
        d.lower(a, 5);
        assert_eq!(d.filed(), 1);
        d.take_due(20, &mut out);
        assert_eq!(out, vec![a, b]);
    }

    #[test]
    fn released_ids_are_reused_and_counted() {
        let mut d = DueIndex::new();
        let a = d.file_new(vec![Int(1)], 5);
        let mut out = Vec::new();
        d.take_due(5, &mut out);
        assert_eq!(d.release(a), vec![Int(1)]);
        assert_eq!(d.len(), 0);
        let b = d.file_new(vec![Int(7)], 8);
        assert_eq!(a, b);
        assert_eq!(d.key(b), &vec![Int(7)]);
        assert_eq!(d.len(), 1);
    }

    #[test]
    fn age_counts_from_the_last_change() {
        let mut d = DueIndex::new();
        d.set_last_cut(4);
        let a = d.file_new(vec![Int(1)], 5);
        // fruitless visits leave the age growing, so the intervals double
        assert_eq!(d.age(a, 5), 1);
        assert_eq!(d.age(a, 6), 2);
        assert_eq!(d.age(a, 8), 4);
        d.renew(a, 8);
        assert_eq!(d.age(a, 9), 1);
        d.set_last_cut(9);
        let mut out = Vec::new();
        d.take_due(9, &mut out);
        let _ = d.release(a);
        // a reused id starts from the last cut, not from the old key's change
        let b = d.file_new(vec![Int(2)], 12);
        assert_eq!(d.age(b, 12), 3);
    }
}
