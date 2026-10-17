//! Test support for the due core: an input frontier written as its live
//! bounds, and the settled view of such an input.

use crate::progress::settled::SettledView;
use crate::types::TDataTime;
use timely::progress::Antichain;

/// An input frontier from its live bounds: `(lo, usize::MAX)` is the open
/// tail at `lo`, `(t, t)` the single live time point `t`.
pub(crate) fn frontier(live: &[(usize, usize)]) -> Antichain<TDataTime> {
    let mut a = Antichain::new();
    for &(lo, hi) in live {
        a.insert(TDataTime::covering(lo, hi));
    }
    a
}

/// The open tail at `tp`: live from `tp` on.
pub(crate) fn open(tp: usize) -> (usize, usize) {
    (tp, usize::MAX)
}

/// The settled view of one input whose live bounds are `live`; its
/// `cut(eos)` is what the due core reads.
pub(crate) fn view_of(live: &[(usize, usize)]) -> SettledView {
    SettledView::read(&[frontier(live).borrow()])
}
