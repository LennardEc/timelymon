//! The keys and states that the tests of the agenda and of the store file: a
//! key is a small number; a state is its slot, whether it rejects the band
//! of the walk under test (the rule makes it reject when its slot lies below
//! the band) and the slot a visit moves it to.

use crate::state::agenda::{AgendaKey, AgendaSlot, Banded};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(super) struct Key(pub(super) u8);

impl AgendaKey for Key {
    const LEAST: Self = Key(0);
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Cell {
    pub(super) slot: Option<usize>,
    pub(super) rejects: bool,
    pub(super) next: Option<usize>,
}

impl AgendaSlot for Cell {
    fn slot(&self) -> Option<usize> {
        self.slot
    }
}

impl Banded for Cell {
    fn band_reject(&self, lo: usize, _hi: usize) -> bool {
        self.slot < Some(lo) || self.rejects
    }
}

/// The visit of the tests: records the key and moves it to its next slot.
pub(super) fn visit(visited: &mut Vec<Key>) -> impl FnMut(&Key, &mut Cell) + '_ {
    move |key, cell| {
        visited.push(*key);
        cell.slot = cell.next;
    }
}
