//! One activation's input frontiers, and which of them a reading covers.
//!
//! An operator's inputs are the TIME input and one or two data ports (a
//! unary operator's data input is `Alpha`). A consumer's selection is an
//! [`InputSet`], fixed when the operator is built; [`Frontiers`] holds the
//! activation's antichains with `time` as a field of its own, so a reading
//! that must include the time input (COND2 G3) can say so by type
//! (`TimedView::reread`).

use crate::types::TDataTime;
use timely::progress::frontier::AntichainRef;

/// A data port: the lhs (`Alpha`) or the rhs (`Beta`) of a binary operator.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum Port {
    Alpha,
    Beta,
}

impl Port {
    const ALL: [Port; 2] = [Port::Alpha, Port::Beta];

    /// Its place in [`Frontiers::data`].
    const fn index(self) -> usize {
        match self {
            Port::Alpha => 0,
            Port::Beta => 1,
        }
    }
}

/// One input of an operator.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum Input {
    Time,
    Data(Port),
}

impl Input {
    const fn bit(self) -> u8 {
        match self {
            Input::Time => 1,
            Input::Data(Port::Alpha) => 2,
            Input::Data(Port::Beta) => 4,
        }
    }
}

/// Which inputs a reading covers.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct InputSet(u8);

impl InputSet {
    pub const TIME: InputSet = InputSet(Input::Time.bit());
    pub const ALPHA: InputSet = InputSet(Input::Data(Port::Alpha).bit());
    pub const BETA: InputSet = InputSet(Input::Data(Port::Beta).bit());
    /// Both data ports of a binary operator.
    pub const DATA: InputSet = InputSet::ALPHA.union(InputSet::BETA);
    pub const ALL: InputSet = InputSet::TIME.union(InputSet::DATA);

    pub const fn union(self, other: InputSet) -> InputSet {
        InputSet(self.0 | other.0)
    }

    pub const fn has(self, input: Input) -> bool {
        self.0 & input.bit() != 0
    }
}

/// One activation's input frontiers: the time input and the data ports in
/// [`Port`] order (one for a unary operator, two for a binary one).
#[derive(Copy, Clone)]
pub struct Frontiers<'a> {
    pub time: AntichainRef<'a, TDataTime>,
    pub data: &'a [AntichainRef<'a, TDataTime>],
}

impl<'a> Frontiers<'a> {
    /// The selected inputs' frontiers, time first. Selecting a data port the
    /// operator does not have is a construction error.
    pub fn select(self, inputs: InputSet) -> impl Iterator<Item = AntichainRef<'a, TDataTime>> {
        #[cfg(any(test, debug_assertions, feature = "checks"))]
        for port in Port::ALL {
            assert!(
                !inputs.has(Input::Data(port)) || port.index() < self.data.len(),
                "{inputs:?} selects {port:?} of an operator with {} data input(s)",
                self.data.len()
            );
        }
        let time = inputs.has(Input::Time).then_some(self.time);
        let data = Port::ALL
            .into_iter()
            .filter(move |port| inputs.has(Input::Data(*port)))
            .filter_map(move |port| self.data.get(port.index()).copied());
        time.into_iter().chain(data)
    }

    /// Whether a selected input holds a bounded (not open) element: a live
    /// stretch, wherever it lies, also above another input's tail. On a
    /// LETPAST feedback input that is a round still in flight; an open
    /// element there is the operator's own declaration coming back.
    pub fn any_live_stretch(self, inputs: InputSet) -> bool {
        self.select(inputs)
            .any(|f| f.iter().filter_map(TDataTime::bounds).any(|(_, hi)| hi != usize::MAX))
    }
}

#[cfg(test)]
mod tests {
    use super::{Frontiers, Input, InputSet, Port};
    use crate::types::TDataTime;
    use timely::progress::frontier::AntichainRef;
    use timely::progress::Antichain;

    fn spelled(f: AntichainRef<'_, TDataTime>) -> Vec<TDataTime> {
        f.iter().cloned().collect()
    }

    #[test]
    fn input_sets_select_their_inputs_time_first() {
        let time = Antichain::from_elem(TDataTime::open(1));
        let (alpha, beta) = (Antichain::from_elem(TDataTime::open(2)), Antichain::from_elem(TDataTime::open(3)));
        let data = [alpha.borrow(), beta.borrow()];
        let fr = Frontiers { time: time.borrow(), data: &data };
        let picked = |s: InputSet| fr.select(s).map(spelled).collect::<Vec<_>>();
        let (t, a, b) = (spelled(time.borrow()), spelled(alpha.borrow()), spelled(beta.borrow()));
        assert_eq!(picked(InputSet::TIME), [t.clone()]);
        assert_eq!(picked(InputSet::ALPHA), [a.clone()]);
        assert_eq!(picked(InputSet::BETA), [b.clone()]);
        assert_eq!(picked(InputSet::DATA), [a.clone(), b.clone()]);
        assert_eq!(picked(InputSet::ALL), [t.clone(), a.clone(), b.clone()]);
        assert_eq!(picked(InputSet::BETA.union(InputSet::TIME)), [t, b]);
        assert!(InputSet::ALL.has(Input::Data(Port::Beta)) && !InputSet::DATA.has(Input::Time));

        let unary = [alpha.borrow()];
        let fr = Frontiers { time: time.borrow(), data: &unary };
        assert_eq!(fr.select(InputSet::TIME.union(InputSet::ALPHA)).count(), 2);
    }

    #[test]
    #[should_panic(expected = "selects Beta")]
    fn selecting_a_missing_port_is_refused() {
        let time = Antichain::from_elem(TDataTime::open(1));
        let alpha = Antichain::from_elem(TDataTime::open(2));
        let unary = [alpha.borrow()];
        let _ = Frontiers { time: time.borrow(), data: &unary }.select(InputSet::DATA).count();
    }

    /// `any_live_stretch` is the round-in-flight test the four LETPAST
    /// operators spell inline (past 2028-2032 and 3619-3624, relational
    /// 1729-1733 and 2058-2062), over every pair of frontiers of at most two
    /// elements on 0..=4, the domain top and `{Top}` included.
    #[test]
    fn any_live_stretch_is_the_round_in_flight_test() {
        let inline = |fs: &[AntichainRef<'_, TDataTime>]| {
            fs.iter().any(|f| f.iter().filter_map(|el| el.bounds()).any(|(_, hi)| hi != usize::MAX))
        };
        let mut els: Vec<TDataTime> = vec![TDataTime::Top, TDataTime::TimePoint(usize::MAX)];
        for lo in 0..=4 {
            els.push(TDataTime::TimePoint(lo));
            els.push(TDataTime::open(lo));
            els.extend((lo + 1..=4).map(|hi| TDataTime::Interval(lo, hi)));
        }
        let mut frontiers: Vec<Antichain<TDataTime>> = vec![Antichain::new()];
        for a in &els {
            frontiers.push(Antichain::from_elem(a.clone()));
            for b in &els {
                frontiers.push(Antichain::from(vec![a.clone(), b.clone()]));
            }
        }
        let time = Antichain::from_elem(TDataTime::TimePoint(9));
        for a in &frontiers {
            for b in &frontiers {
                let data = [a.borrow(), b.borrow()];
                let fr = Frontiers { time: time.borrow(), data: &data };
                assert_eq!(fr.any_live_stretch(InputSet::DATA), inline(&data));
                assert_eq!(fr.any_live_stretch(InputSet::BETA), inline(&data[1..]));
                assert!(fr.any_live_stretch(InputSet::TIME));
            }
        }
    }
}
