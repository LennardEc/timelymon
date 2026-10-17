//! One activation's input frontiers, which of them a reading covers, and the
//! ceiling of the time domain the TIME input still allows.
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

/// The highest time point the trace can still contain, `None` while the
/// time domain is open.
///
/// While the TIME frontier holds an open element, new time points may still
/// arrive above everything seen, and nothing is capped. Once it holds none,
/// no time point above its bounded elements and `highest` can be delivered.
/// `Top` carries no bounds and contributes nothing. The time stream is
/// broadcast, so the answer is the same on every worker.
///
/// `highest` is the caller's source (D30), called only once the domain is
/// closed: the past operators' highest time point with a timestamp in their
/// observation sequence (the identity clock under `--tp-eq-ts`), the LETPAST
/// relational operators' highest time point delivered on the time input.
/// The bound has to come from the time input: a data-derived one terminates
/// too, but caps far too early, because a frontier legitimately runs ahead of
/// every message delivered (measured with the anti-join's `rel_max_tp`
/// standing in: 2 verdicts where the uncapped run gave 92). It is also the
/// only non-circular authority inside a LETPAST cycle, where a feedback
/// input's floor is the operator's own published capability raised by the
/// guard's `By(1)`; read as evidence, the owed tail chases itself one time
/// point per activation (2.9M `SETTLED` lines on a 24-time-point trace). A
/// claim wholly above the ceiling is vacuous, since an operator emits only at
/// time points that exist, so dropping it loses nothing and breaks that
/// recurrence. Each caller keeps its own strictness against the ceiling.
pub fn time_domain_ceiling(
    time: AntichainRef<'_, TDataTime>,
    highest: impl FnOnce() -> Option<usize>,
) -> Option<usize> {
    let mut pending_hi: Option<usize> = None;
    for (_, hi) in time.iter().filter_map(TDataTime::bounds) {
        if hi == usize::MAX {
            return None;
        }
        pending_hi = Some(pending_hi.map_or(hi, |p| p.max(hi)));
    }
    highest().into_iter().chain(pending_hi).max()
}

#[cfg(test)]
mod tests {
    use super::{time_domain_ceiling, Frontiers, Input, InputSet, Port};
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

    /// The one ceiling is both frozen copies (past: the observation
    /// sequence's highest time point with a timestamp; relational: the highest
    /// delivered time point) over every time frontier of at most three
    /// elements on 0..=10, the empty one and `{Top}`, for every source value
    /// in {None} and 0..=12.
    #[test]
    fn the_time_domain_ceiling_is_both_frozen_copies() {
        use crate::operators::data_structures::observation_sequence::{ObservationSequence, TimeSeq};
        use crate::operators::past_temporal::past_operators::legacy as past;
        use crate::operators::relational::relational_operators::legacy as relational;
        use crate::progress::frontier_domain::antichains;

        let sources: Vec<(Option<usize>, ObservationSequence)> = std::iter::once(None)
            .chain((0..=12).map(Some))
            .map(|highest| {
                let mut obs = ObservationSequence::init();
                for tp in highest.map_or(0..0, |h| 0..h + 1) {
                    obs.insert(tp, 10 * tp);
                }
                assert_eq!(obs.highest_resolved_tp(), highest);
                (highest, obs)
            })
            .collect();
        for time in &antichains(10, 3) {
            for (highest, obs) in &sources {
                let new = time_domain_ceiling(time.borrow(), || *highest);
                assert_eq!(new, relational::time_domain_ceiling(time.borrow(), *highest), "{time:?}, {highest:?}");
                assert_eq!(new, past::time_domain_ceiling(time.borrow(), obs), "{time:?}, {highest:?}");
            }
        }
    }

    /// The source is not read while the time domain is open.
    #[test]
    fn an_open_time_domain_does_not_read_the_source() {
        let time = Antichain::from(vec![TDataTime::TimePoint(2), TDataTime::open(5)]);
        assert_eq!(time_domain_ceiling(time.borrow(), || unreachable!("source read")), None);
        let point_at_max = Antichain::from_elem(TDataTime::TimePoint(usize::MAX));
        assert_eq!(time_domain_ceiling(point_at_max.borrow(), || unreachable!("source read")), None);
        let closed = Antichain::from(vec![TDataTime::TimePoint(2), TDataTime::Interval(4, 6)]);
        assert_eq!(time_domain_ceiling(closed.borrow(), || Some(3)), Some(6));
        assert_eq!(time_domain_ceiling(closed.borrow(), || Some(9)), Some(9));
        assert_eq!(time_domain_ceiling(Antichain::new().borrow(), || None), None);
    }
}
