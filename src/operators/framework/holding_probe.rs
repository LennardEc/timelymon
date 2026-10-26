//! `HoldingProbe`: the sink of `B AND ((NOT A) SINCE C)` read off NOT SINCE's
//! family (`PastOperators::neg_since_join`): where each valuation of C holds,
//! asked by the facts of B at their own time points.
//!
//! The family tells it, per valuation of C, the stretches it holds on
//! (`Sink::reads_membership`), again whenever they change; B's facts come on
//! the sink's own input (`TemporalOp::on_probe`) and wait at their time point.
//! A step answers the facts waiting below its end: a fact of B holds where its
//! valuation of C does. The end is the lowest floor of the family's inputs and
//! B's, where the family may still change a membership (`bound_membership`),
//! and, for a window with an end or one starting above 0, the last dated time
//! point: a time point beyond it is confirmed in no window yet. Once every
//! input is closed, the facts left below that are answered and the others
//! hold nowhere.
//!
//! Each answered time point goes out as its own batch, stamped there
//! (`TailProgress::per_point`), as the lazy join sent them.

use std::collections::BTreeMap;
use std::ops::Range;

use timely::progress::frontier::AntichainRef;

use super::{Clocks, Sink};
use crate::building_blocks::fast_hash::FastMap as HashMap;
use crate::core::projection::Projection;
use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::framework::family::Holding;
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
    /// Per valuation of C, where it holds from `released` on.
    members: HashMap<Valuation, Holding>,
    /// B's facts by time point, until a step answers them.
    waiting: BTreeMap<usize, Vec<Valuation>>,
    /// Every fact of B below it is answered.
    released: usize,
    /// The lowest time point where the family may still change a membership.
    hold: Option<usize>,
    /// B's floor; `None` once B is closed.
    probe_floor: Option<usize>,
    /// The tellings since the members were last pruned.
    told: usize,
    /// Every input is closed and every fact answered.
    done: bool,
}

impl HoldingProbe {
    pub(crate) fn new(beta_in_b: Projection, out_in_b: Option<Projection>, dated_end: bool) -> Self {
        HoldingProbe {
            beta_in_b,
            out_in_b,
            dated_end,
            members: HashMap::default(),
            waiting: BTreeMap::new(),
            released: 0,
            hold: None,
            probe_floor: Some(0),
            told: 0,
            done: false,
        }
    }

    fn holds(&self, valuation: &Valuation, tp: usize) -> bool {
        self.members
            .get(valuation)
            .is_some_and(|stretches| stretches.iter().any(|&(s, e)| s <= tp && e.map_or(true, |e| tp < e)))
    }
}

impl Sink for HoldingProbe {
    fn put(&mut self, _stage: &mut OutputStage, _obs: &ObservationSequence, _tuple: Valuation, _verdicts: Vec<Range<usize>>) {
        unreachable!("a sink that reads membership takes no verdicts");
    }

    fn reads_membership(&self) -> bool {
        true
    }

    fn put_membership(&mut self, tuple: &Valuation, holding: Holding) {
        let released = self.released;
        let holding: Holding = holding.into_iter().filter(|&(_, e)| e.map_or(true, |e| e > released)).collect();
        if holding.is_empty() {
            self.members.remove(tuple);
        } else if let Some(was) = self.members.get_mut(tuple) {
            *was = holding;
        } else {
            self.members.insert(tuple.clone(), holding);
        }
        self.told += 1;
    }

    fn bound_membership(&mut self, hold: Option<usize>, _seen: Option<usize>) {
        self.hold = hold;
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

    /// One step: the facts of B below its end are answered (module doc).
    fn release(
        &mut self,
        stage: &mut OutputStage,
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
        let mut end = match (data_floor, self.probe_floor) {
            (Some(d), Some(p)) => d.min(p),
            (d, p) => d.or(p).unwrap_or(usize::MAX),
        };
        // While the family's inputs are open, a membership it may still change
        // holds the step back.
        if data_floor.is_some() {
            end = end.min(self.hold.unwrap_or(usize::MAX));
        }
        // A time point after the last dated one lies within no window that
        // has an end or starts above 0: none confirms its timestamp, now or,
        // once the time input is closed, ever.
        let answered_below = if self.dated_end { end.min(obs.undated_run_below(end)) } else { end };
        if closed || answered_below > self.released {
            let later = self.waiting.split_off(&answered_below);
            for (tp, mut tuples) in std::mem::replace(&mut self.waiting, later) {
                tuples.sort_unstable();
                tuples.dedup();
                for tuple in tuples {
                    if self.holds(&self.beta_in_b.gather(&tuple), tp) {
                        let out = match &self.out_in_b {
                            Some(projection) => projection.gather(&tuple),
                            None => tuple,
                        };
                        stage.push_ranges(out, vec![tp..tp + 1]);
                    }
                }
            }
            self.released = self.released.max(answered_below);
        }
        if closed {
            self.waiting.clear();
            self.members.clear();
            self.done = true;
            return;
        }
        // What stopped below the release is asked about no more; pruned once
        // the tellings since the last pass reach the number of valuations.
        if self.told >= self.members.len().max(1024) {
            self.told = 0;
            let released = self.released;
            self.members.retain(|_, stretches| {
                stretches.retain(|&(_, e)| e.map_or(true, |e| e > released));
                !stretches.is_empty()
            });
        }
    }

    /// Every fact still to be answered lies at or above the released bound.
    fn pending_floor(&self) -> Option<usize> {
        (!self.done).then_some(self.released)
    }
}
