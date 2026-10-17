//! A LETPAST operator's inputs: which are deadlock-safe evidence and which
//! carry the loop's feedback, and their reading in one activation.
//!
//! On a feedback input an OPEN element is the operator's own published
//! capability coming back through `connect_loop` (raised by the guard's
//! `By(1)`), so its floor is no evidence that anything is settled: waiting on
//! it is the LETPAST deadlock. A BOUNDED element there is a round still
//! travelling. The safe inputs' floor, the feedback inputs' floor (the loop
//! floor) and whether a round is in flight are what the quiescence tests of
//! the LETPAST operators read; each operator keeps its own quiescence rule.

use crate::progress::frontiers::{Frontiers, InputSet};
use crate::progress::settled::SettledView;

/// The split of a LETPAST operator's inputs into safe and feedback inputs,
/// which each operator fixes when it is built, and the activation's view of
/// each side.
#[derive(Clone, Debug)]
pub struct CycleInputs {
    safe_inputs: InputSet,
    feedback_inputs: InputSet,
    safe: SettledView,
    feedback: SettledView,
}

impl CycleInputs {
    /// `inputs` split by `on_cycle`, the data ports that lie on the cycle.
    /// The time input is never on it.
    pub fn new(inputs: InputSet, on_cycle: InputSet) -> CycleInputs {
        #[cfg(any(test, debug_assertions, feature = "checks"))]
        {
            use crate::progress::frontiers::Input;
            assert!(!on_cycle.has(Input::Time), "the time input is never on the LETPAST cycle");
            assert_eq!(on_cycle.minus(inputs), InputSet::NONE, "{on_cycle:?} is not among {inputs:?}");
        }
        CycleInputs {
            safe_inputs: inputs.minus(on_cycle),
            feedback_inputs: on_cycle,
            safe: SettledView::new(),
            feedback: SettledView::new(),
        }
    }

    /// Reads both sides of `fr` afresh.
    pub fn reread(&mut self, fr: Frontiers<'_>) {
        self.safe.reread(fr.select(self.safe_inputs));
        self.feedback.reread(fr.select(self.feedback_inputs));
    }

    /// The deadlock-safe inputs.
    pub fn safe_inputs(&self) -> InputSet {
        self.safe_inputs
    }

    /// The inputs on the cycle.
    pub fn feedback_inputs(&self) -> InputSet {
        self.feedback_inputs
    }

    /// The deadlock-safe inputs as last read.
    pub fn safe(&self) -> &SettledView {
        &self.safe
    }

    /// The inputs on the cycle as last read; their floor is the loop floor.
    pub fn feedback(&self) -> &SettledView {
        &self.feedback
    }

    /// A bounded element on an input on the cycle, wherever it lies (also
    /// above another input's tail): a round still in flight.
    pub fn round_in_flight(&self) -> bool {
        self.feedback.stretch_elements().next().is_some()
    }
}

#[cfg(test)]
mod tests {
    use super::CycleInputs;
    use crate::progress::frontier_domain::antichains;
    use crate::progress::frontiers::{Frontiers, InputSet};
    use crate::types::legacy::settled_floor;
    use crate::types::TDataTime;
    use timely::progress::frontier::AntichainRef;
    use timely::progress::Antichain;

    /// The four LETPAST quiescence blocks' readings, frozen: the safe and
    /// feedback frontier lists split per site (past since_agg_let_past and
    /// once_agg_let_past put time among the safe inputs, the relational
    /// twins leave it out), the safe floor and loop floor through
    /// `settled_floor`, and the round in flight spelled inline.
    struct Frozen {
        safe_empty: bool,
        safe_floor: Option<usize>,
        loop_floor: Option<usize>,
        round_in_flight: bool,
        feedback_empty: bool,
    }

    fn frozen(
        time: Option<AntichainRef<'_, TDataTime>>,
        data: &[(AntichainRef<'_, TDataTime>, bool)],
    ) -> Frozen {
        let mut safe_fs: Vec<AntichainRef<'_, TDataTime>> = time.into_iter().collect();
        let mut feedback_fs = Vec::new();
        for (f, on_cycle) in data {
            if *on_cycle {
                feedback_fs.push(*f);
            } else {
                safe_fs.push(*f);
            }
        }
        Frozen {
            safe_empty: safe_fs.is_empty(),
            safe_floor: settled_floor(safe_fs.iter().copied()),
            loop_floor: settled_floor(feedback_fs.iter().copied()),
            round_in_flight: feedback_fs
                .iter()
                .any(|f| f.iter().filter_map(|el| el.bounds()).any(|(_, hi)| hi != usize::MAX)),
            feedback_empty: feedback_fs.is_empty(),
        }
    }

    fn assert_reads_like(cycle: &CycleInputs, want: Frozen, at: &str) {
        assert_eq!(cycle.safe_inputs().is_empty(), want.safe_empty, "safe set empty, {at}");
        assert_eq!(cycle.safe().floor(), want.safe_floor, "safe floor, {at}");
        assert_eq!(cycle.feedback().floor(), want.loop_floor, "loop floor, {at}");
        assert_eq!(cycle.round_in_flight(), want.round_in_flight, "round in flight, {at}");
        assert_eq!(cycle.feedback_inputs().is_empty(), want.feedback_empty, "feedback set empty, {at}");
    }

    /// Every on-cycle combination of the binary operators (time safe, as in
    /// since_agg_let_past, and time in neither set, as in the relational
    /// twins) over every triple of frontiers of at most one element on 0..=5,
    /// the empty one and `{Top}` included, and over every pair of data
    /// frontiers of at most two elements on 0..=4 with two time frontiers;
    /// and the unary once_agg_let_past (time safe, the data port on or off
    /// the cycle) over every pair of at most two elements on 0..=4.
    #[test]
    fn cycle_inputs_read_like_the_four_frozen_splits() {
        let mut check = |time: &Antichain<TDataTime>, lhs: &Antichain<TDataTime>, rhs: &Antichain<TDataTime>| {
            let ports = [lhs.borrow(), rhs.borrow()];
            let fr = Frontiers { time: time.borrow(), data: &ports };
            for (lhs_cyc, rhs_cyc) in [(false, false), (true, false), (false, true), (true, true)] {
                let on_cycle = InputSet::ALPHA.when(lhs_cyc).union(InputSet::BETA.when(rhs_cyc));
                let data = [(lhs.borrow(), lhs_cyc), (rhs.borrow(), rhs_cyc)];
                let at = format!("{time:?} {lhs:?} {rhs:?} on cycle {lhs_cyc}/{rhs_cyc}");
                let mut past = CycleInputs::new(InputSet::ALL, on_cycle);
                past.reread(fr);
                assert_reads_like(&past, frozen(Some(time.borrow()), &data), &format!("past {at}"));
                let mut relational = CycleInputs::new(InputSet::DATA, on_cycle);
                relational.reread(fr);
                assert_reads_like(&relational, frozen(None, &data), &format!("relational {at}"));
            }
            let unary = [lhs.borrow()];
            let fr = Frontiers { time: time.borrow(), data: &unary };
            for on_cycle in [false, true] {
                let mut once = CycleInputs::new(InputSet::TIME.union(InputSet::ALPHA), InputSet::ALPHA.when(on_cycle));
                once.reread(fr);
                let at = format!("unary {time:?} {lhs:?} on cycle {on_cycle}");
                assert_reads_like(&once, frozen(Some(time.borrow()), &[(lhs.borrow(), on_cycle)]), &at);
            }
        };
        let ones = antichains(5, 1);
        for time in &ones {
            for lhs in &ones {
                for rhs in &ones {
                    check(time, lhs, rhs);
                }
            }
        }
        let pairs = antichains(4, 2);
        for time in [Antichain::from_elem(TDataTime::open(2)), Antichain::new()] {
            for lhs in &pairs {
                for rhs in &pairs {
                    check(&time, lhs, rhs);
                }
            }
        }
    }

    #[test]
    #[should_panic(expected = "never on the LETPAST cycle")]
    fn the_time_input_is_never_on_the_cycle() {
        let _ = CycleInputs::new(InputSet::ALL, InputSet::TIME);
    }
}
