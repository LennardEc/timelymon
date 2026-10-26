//! `HoldingProbe`: the sink of `B AND ((NOT A) SINCE C)` read off NOT SINCE's
//! family (`PastOperators::neg_since_join`): B's facts ask, at their own time
//! points, whether their valuation of C holds there.
//!
//! B's facts come on the sink's own input (`TemporalOp::on_probe`) and wait at
//! their time point. A step lets go of those below its end, and the family
//! answers each off its records (`Sink::answer`, `Family::holds`): below the
//! end the records and the timestamps are what they will ever be. The end is
//! the lowest floor of the family's inputs and B's, and, for a window with an
//! end or one starting above 0, the last dated time point: a time point beyond
//! it is confirmed in no window yet. Once every input is closed, the facts left
//! below that are answered and the others hold nowhere.
//!
//! The sink keeps no membership of its own: the family tells it nothing, files
//! no key, and prunes its records below what the sink released.
//!
//! Each answered time point goes out as its own batch, stamped there
//! (`TailProgress::per_point`), as the lazy join sent them.

use std::collections::BTreeMap;
use std::ops::Range;

use timely::progress::frontier::AntichainRef;

use super::{Clocks, Sink};
use crate::core::projection::Projection;
use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::progress::output::OutputStage;
use crate::progress::settled::TimedView;
use crate::types::{TDataTime, TransmissionRange, Valuation};

pub(crate) struct HoldingProbe {
    /// The valuation of C a fact of B asks about.
    beta_in_b: Projection,
    /// The output's columns off B's, `None` where they are B's.
    out_in_b: Option<Projection>,
    /// The window has an end or starts above 0: a step ends after the last
    /// dated time point.
    dated_end: bool,
    /// B's facts by time point, until a step lets them go.
    waiting: BTreeMap<usize, Vec<Valuation>>,
    /// The facts the last step let go, until they are answered.
    asking: Vec<(usize, Vec<Valuation>)>,
    /// Every fact of B below it is answered or asking.
    released: usize,
    /// B's floor; `None` once B is closed.
    probe_floor: Option<usize>,
    /// Every input is closed and every fact answered.
    done: bool,
}

impl HoldingProbe {
    pub(crate) fn new(beta_in_b: Projection, out_in_b: Option<Projection>, dated_end: bool) -> Self {
        HoldingProbe {
            beta_in_b,
            out_in_b,
            dated_end,
            waiting: BTreeMap::new(),
            asking: Vec::new(),
            released: 0,
            probe_floor: Some(0),
            done: false,
        }
    }
}

impl Sink for HoldingProbe {
    fn put(&mut self, _stage: &mut OutputStage, _obs: &ObservationSequence, _tuple: Valuation, _verdicts: Vec<Range<usize>>) {
        unreachable!("a sink that asks takes no verdicts");
    }

    fn released(&self) -> usize {
        self.released
    }

    fn put_probe(&mut self, tuple: Valuation, ranges: Vec<TransmissionRange>) {
        for tp in ranges.iter().flat_map(TransmissionRange::points) {
            self.waiting.entry(tp).or_default().push(tuple.clone());
        }
    }

    fn bound_probe(&mut self, floor: Option<usize>) {
        self.probe_floor = floor;
    }

    /// One step: the facts of B below its end are let go (module doc).
    fn release(
        &mut self,
        _stage: &mut OutputStage,
        obs: &mut ObservationSequence,
        _time: AntichainRef<'_, TDataTime>,
        view: &TimedView,
        _clocks: &Clocks,
    ) {
        if self.done {
            return;
        }
        let data_floor = if view.at_top() { None } else { view.floor() };
        let closed = data_floor.is_none() && self.probe_floor.is_none();
        let end = match (data_floor, self.probe_floor) {
            (Some(d), Some(p)) => d.min(p),
            (d, p) => d.or(p).unwrap_or(usize::MAX),
        };
        // A time point after the last dated one lies within no window that
        // has an end or starts above 0: none confirms its timestamp, now or,
        // once the time input is closed, ever.
        let answered_below = if self.dated_end { end.min(obs.undated_run_below(end)) } else { end };
        if closed || answered_below > self.released {
            let later = self.waiting.split_off(&answered_below);
            self.asking.extend(std::mem::replace(&mut self.waiting, later));
            self.released = self.released.max(answered_below);
        }
        if closed {
            self.waiting.clear();
            self.done = true;
        }
    }

    fn asks(&self) -> bool {
        true
    }

    fn answer(&mut self, stage: &mut OutputStage, holds: &mut dyn FnMut(&Valuation, usize) -> bool) {
        for (tp, mut tuples) in self.asking.drain(..) {
            tuples.sort_unstable();
            tuples.dedup();
            for tuple in tuples {
                if holds(&self.beta_in_b.gather(&tuple), tp) {
                    let out = match &self.out_in_b {
                        Some(projection) => projection.gather(&tuple),
                        None => tuple,
                    };
                    stage.push_ranges(out, vec![tp..tp + 1]);
                }
            }
        }
    }

    /// Every fact still to be answered lies at or above the released bound.
    fn pending_floor(&self) -> Option<usize> {
        (!self.done).then_some(self.released)
    }
}
