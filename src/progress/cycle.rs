//! A LETPAST operator's inputs: which data ports read the loop's feedback,
//! how the operator treats each port, and their reading in one activation.
//!
//! Which ports read the feedback is a fact of the plan ([`CyclePorts`], set by
//! the dataflow constructor). How the operator treats a port follows from that
//! fact and from the time points at which the operator reads the port
//! ([`port_lag`]): [`CycleInputs`] fixes both once, when the operator is
//! built, and every summary, arrival mint and owed-set split of the operator
//! reads them from there.
//!
//! A feedback input's frontier holds the operator's own published capability
//! coming back through `connect_loop` (raised by the guards on the way), so
//! its floor is no evidence that anything is settled: waiting for it is the
//! LETPAST deadlock. Its other elements are what can still arrive there: a
//! round still travelling (bounded, or open once it has passed a guard
//! inside the operand), another operator's capability or claim on the loop,
//! a live stretch joined into the loop (from a base predicate joined in after
//! the guard, or from the time input through a two-input guard's time input).
//! The shape of an element does not tell these apart: a live stretch is
//! bounded like a round, and a round past a guard inside the operand is open
//! like the operator's own capability. Its position does: the own capability
//! comes back at or above the floor the operator published, raised by at
//! least the guards on the loop, so whatever lies below that is something
//! else still to come ([`CycleInputs::loop_busy`]). The safe inputs' floor
//! and that test are what the end-of-input tests of the LETPAST operators
//! read; each operator keeps its own end-of-input rule. Which output time
//! points nothing still to come on the cycle can change is read from every
//! element of every feedback input, bounded or open
//! ([`CycleInputs::final_below`]).

use crate::progress::frontiers::{Frontiers, Input, InputSet, Port};
use crate::progress::settled::{Prefix, SettledView};
use crate::types::{TDataTime, TpOffset};
use timely::dataflow::operators::{Capability, CapabilitySet, InputCapability};
use timely::progress::frontier::AntichainRef;

/// An operator as the LETPAST loop sees it: at which time points it reads
/// each data port, and how it owes the output a port can cause.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CycleOperator {
    /// PREVIOUS: reads its operand only at the time point before its output.
    Previous,
    /// ONCE: reads its operand over its window, which includes the output
    /// time point itself only when it starts at 0.
    Once { starts_at_zero: bool },
    /// SINCE: reads its left operand at the output time point and at every
    /// time point back to the witness, and its right operand over its window.
    Since { starts_at_zero: bool },
    /// NOT SINCE: reads like SINCE, its left operand negated.
    NegSince { starts_at_zero: bool },
    /// The fused ONCE aggregation: reads like ONCE. It owes its output
    /// through its parked aggregates, so a port off the cycle never mints.
    OnceAggregation { starts_at_zero: bool },
    /// The fused SINCE aggregation: reads like SINCE, and owes like the ONCE
    /// aggregation.
    SinceAggregation { starts_at_zero: bool },
    /// Every other operator (anti-join, cross product, join, union,
    /// projection, the non-temporal aggregation): reads its operands at its
    /// output time point and owes everything its operands have not settled.
    /// A future operator is never on the loop: VeriMon's condition rejects
    /// it there.
    Pointwise,
}

/// The strict-past guards a read through `port` of `op` adds: 1 when `op`
/// reads that port only strictly before its output time point, 0 when it
/// reads it at the output time point itself.
///
/// A 1 is exactly a strict-past guard of VeriMon's LETPAST condition:
/// PREVIOUS with any interval, ONCE whose window starts at 1 or later, and the
/// right operand of SINCE (and NOT SINCE) whose window starts at 1 or later.
/// The dataflow constructor counts guards with it, and the operators take
/// their summaries from it.
pub fn port_lag(op: CycleOperator, port: Port) -> usize {
    use CycleOperator::*;
    match (op, port) {
        (Previous, Port::Alpha) => 1,
        (Once { starts_at_zero } | OnceAggregation { starts_at_zero }, Port::Alpha)
        | (
            Since { starts_at_zero } | NegSince { starts_at_zero } | SinceAggregation { starts_at_zero },
            Port::Beta,
        ) => usize::from(!starts_at_zero),
        _ => 0,
    }
}

/// The data ports of one operator that read the LETPAST feedback, and for
/// each the fewest strict-past guards between a read of the feedback and the
/// port. Set by the dataflow constructor for the operator it is building.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CyclePorts {
    on_cycle: InputSet,
    guards_below: [usize; 2],
}

impl CyclePorts {
    /// No port reads the feedback.
    pub const NONE: CyclePorts = CyclePorts { on_cycle: InputSet::NONE, guards_below: [0; 2] };

    /// `self` with `port` reading the feedback through `guards` guards.
    pub fn with(self, port: Port, guards: usize) -> CyclePorts {
        let mut ports = self;
        ports.on_cycle = ports.on_cycle.union(InputSet::port(port));
        ports.guards_below[port.index()] = guards;
        ports
    }

    /// The ports that read the feedback.
    pub fn on_cycle(self) -> InputSet {
        self.on_cycle
    }

    /// Does `port` read the feedback?
    pub fn reads_feedback(self, port: Port) -> bool {
        self.on_cycle.has(Input::Data(port))
    }

    /// The fewest guards between a read of the feedback and `port`, `None`
    /// when the port does not read it.
    pub fn guards_below(self, port: Port) -> Option<usize> {
        self.reads_feedback(port).then_some(self.guards_below[port.index()])
    }
}

impl Default for CyclePorts {
    fn default() -> CyclePorts {
        CyclePorts::NONE
    }
}

/// How an operator treats one data port.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PortRole {
    /// Joins the owed open tail; its bounded elements are claims bounded by
    /// their own timestamps. Every port that does not read the feedback, so
    /// the owed set covers whatever an arrival there can cause and the port
    /// mints nothing.
    Tail,
    /// On the cycle and read positively (SINCE's left operand excepted, see
    /// [`CycleInputs::new`]): kept out of the owed open tail (its
    /// floor holds this operator's own capability coming back round the
    /// loop), an arrival mints `open(lo + lag)`, and its bounded elements are
    /// best-effort claims, never bounded by their own timestamp (bounded so,
    /// a reflected capability of this operator would parent its own claim and
    /// hold itself for ever).
    Feedback { lag: usize },
}

/// A LETPAST operator's inputs: the role and the lag of each data port, the
/// summary of everything that is not a feedback port, the split into
/// deadlock-safe and feedback inputs, and the activation's view of the safe
/// inputs and of each feedback input.
#[derive(Clone, Debug)]
pub struct CycleInputs {
    roles: [PortRole; 2],
    /// [`port_lag`] of each port, in port order.
    lags: [usize; 2],
    /// For each port on the cycle, the fewest time points by which this
    /// operator's own published capability is raised on its way round the
    /// loop back to the port ([`reflection`]); 0 for a port off the cycle.
    reflections: [usize; 2],
    base: TpOffset,
    safe_inputs: InputSet,
    feedback_inputs: InputSet,
    safe: SettledView,
    /// Each data port on the cycle as last read, in port order; a port off
    /// the cycle is never read and stays empty.
    feedback: [SettledView; 2],
    /// The lowest capability the operator held at the start of the
    /// activation of the last reread ([`published_floor`]), `None` when it
    /// held none.
    published: Option<usize>,
}

impl CycleInputs {
    /// The inputs `inputs` of `op`, of which `ports` read the feedback. The
    /// time input is never on the cycle.
    ///
    /// A port on the cycle is a feedback port when `op` reads it positively
    /// and emits what an arrival there causes in the arrival's activation or
    /// under a capability of its own. It stays in the owed set when it is
    /// read negated (the left operand of NOT SINCE: its settledness decides
    /// which verdicts can be given), when the operator owes everything its
    /// operands have not settled, and for the left operand of SINCE: SINCE
    /// keeps what an alpha contributes until a later beta or timestamp
    /// completes the run, and only the open tail covers those later
    /// emissions (out of the tail, they fell below every capability and lost
    /// or relabelled verdicts on a definition with PREVIOUS in the left
    /// operand). A port off the cycle joins the owed open tail, as outside
    /// LETPAST: waiting on it cannot hold the loop, and only the owed set
    /// covers what an arrival there causes above its own time point (a
    /// window starting at 0 reaches the time points after an arrival too).
    pub fn new(op: CycleOperator, inputs: InputSet, ports: CyclePorts) -> CycleInputs {
        let on_cycle = ports.on_cycle();
        #[cfg(any(test, debug_assertions, feature = "checks"))]
        {
            assert!(!on_cycle.has(Input::Time), "the time input is never on the LETPAST cycle");
            assert_eq!(on_cycle.minus(inputs), InputSet::NONE, "{on_cycle:?} is not among {inputs:?}");
        }
        CycleInputs {
            roles: Port::ALL.map(|port| role(op, port, ports.reads_feedback(port))),
            lags: Port::ALL.map(|port| port_lag(op, port)),
            reflections: Port::ALL.map(|port| reflection(port_lag(op, port), ports.guards_below(port))),
            base: base_summary(op, on_cycle),
            safe_inputs: inputs.minus(on_cycle),
            feedback_inputs: on_cycle,
            safe: SettledView::new(),
            feedback: [SettledView::new(), SettledView::new()],
            published: None,
        }
    }

    /// The summary from `input` to the output: `By(1)` for a feedback port
    /// read only before the output time point, `Onward` for one read at it,
    /// and for the time input and every other port the operator's own
    /// summary (`By(0)` for a window starting at 0, `By(1)` on the cycle,
    /// `Never` off it, where the owed set covers every arrival).
    pub fn summary(&self, input: Input) -> TpOffset {
        match input {
            Input::Data(port) => match self.roles[port.index()] {
                PortRole::Feedback { lag: 0 } => TpOffset::Onward,
                PortRole::Feedback { lag } => TpOffset::By(lag),
                PortRole::Tail => self.base,
            },
            Input::Time => self.base,
        }
    }

    /// The summaries of a binary operator's time input, lhs and rhs, in the
    /// order its template takes them.
    pub fn summaries(&self) -> [TpOffset; 3] {
        [Input::Time, Input::Data(Port::Alpha), Input::Data(Port::Beta)].map(|input| self.summary(input))
    }

    /// The capability an arrival on `port` mints for this activation's
    /// emissions, `None` when the owed set already covers what it can cause:
    /// only a feedback port mints. Every time point a feedback arrival at
    /// `lo` can reach lies at or above `lo + lag`, so one open capability
    /// covers any batch it causes; an exact one could not carry a span (a
    /// batch covered by the union of exact capabilities but by no single one
    /// is dropped).
    pub fn mint(&self, port: Port, message: &InputCapability<TDataTime>) -> Option<Capability<TDataTime>> {
        let (lo, _) = message.time().bounds()?;
        match self.roles[port.index()] {
            PortRole::Tail => None,
            PortRole::Feedback { lag } => Some(message.delayed(&TDataTime::open(lo + lag), 0)),
        }
    }

    /// Of `ports` (the data ports' frontiers in port order), the ones that
    /// join the owed open tail.
    pub fn tail_ports<'a, 'f>(
        &self,
        ports: &'a [AntichainRef<'f, TDataTime>],
    ) -> impl Iterator<Item = &'a AntichainRef<'f, TDataTime>> + Clone {
        self.ports_where(ports, |role| role == PortRole::Tail)
    }

    /// Of `ports`, the ones whose bounded elements are best-effort claims.
    pub fn claim_ports<'a, 'f>(
        &self,
        ports: &'a [AntichainRef<'f, TDataTime>],
    ) -> impl Iterator<Item = &'a AntichainRef<'f, TDataTime>> + Clone {
        self.ports_where(ports, |role| role != PortRole::Tail)
    }

    fn ports_where<'a, 'f>(
        &self,
        ports: &'a [AntichainRef<'f, TDataTime>],
        keep: fn(PortRole) -> bool,
    ) -> impl Iterator<Item = &'a AntichainRef<'f, TDataTime>> + Clone {
        ports.iter().zip(self.roles).filter(move |(_, role)| keep(*role)).map(|(f, _)| f)
    }

    /// Does `port` read the feedback?
    pub fn reads_feedback(&self, port: Port) -> bool {
        self.feedback_inputs.has(Input::Data(port))
    }

    /// Reads the safe inputs and each feedback input of `fr` afresh, with
    /// `published` the lowest capability the operator held at the start of
    /// this activation, before any arrival minted ([`published_floor`]).
    pub fn reread(&mut self, fr: Frontiers<'_>, published: Option<usize>) {
        self.published = published;
        self.safe.reread(fr.select(self.safe_inputs));
        for port in Port::ALL {
            if self.reads_feedback(port) {
                self.feedback[port.index()].reread(fr.select(InputSet::port(port)));
            }
        }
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

    /// The feedback input `port` as last read (empty for a port off the
    /// cycle).
    pub fn feedback(&self, port: Port) -> &SettledView {
        &self.feedback[port.index()]
    }

    /// The lowest output time point that something still to come on the
    /// cycle can change, `None` when nothing can come on any feedback input.
    ///
    /// A message on a feedback input lies at or above that input's floor, the
    /// lowest time point any element of its frontier admits, bounded or open:
    /// an open element there need not be this operator's own capability
    /// coming back, it may be a round that has not yet passed a guard inside
    /// the operand. An output at `p` reads that input at `p - lag` and below
    /// ([`port_lag`]: 1 for a read strictly before the output time point, 0
    /// for one at it), so a message at the floor reaches outputs from
    /// `floor + lag` on. Below the least of these over the feedback inputs,
    /// no output time point reads anything that can still arrive on the
    /// cycle.
    pub fn final_below(&self) -> Option<usize> {
        Port::ALL
            .into_iter()
            .filter(|port| self.reads_feedback(*port))
            .filter_map(|port| {
                let floor = self.feedback[port.index()].floor()?;
                Some(floor.saturating_add(self.lags[port.index()]))
            })
            .min()
    }

    /// What a LETPAST aggregation on the cycle may release in this
    /// activation: its lowest parked position `p` alone (`Below(p + 1)`, as a
    /// release drains a prefix) once the aggregate at `p` is final, else
    /// nothing.
    ///
    /// The aggregate at `p` is final when (a) the deadlock-safe inputs are
    /// drained (`safe_drained`; a floor above the time domain's ceiling
    /// counts as drained) and (b) nothing that can still arrive on a feedback
    /// input lies at a time point `p` reads: `p` lies below
    /// [`final_below`](Self::final_below). (b) reads every element, so it
    /// needs no telling of a round from this operator's own capability.
    ///
    /// It cannot hold back for ever: the operator's own capability at `p`
    /// comes back to a feedback input raised by the guards on the loop from
    /// its output to that input, and these with the input's own lag are at
    /// least one guard (VeriMon's condition on LETPAST), so it comes back at
    /// `p + 1 - lag` or above, which leaves `p` below the bound once nothing
    /// else on the cycle is pending. Of two aggregations on one cycle, the
    /// one parked lower is released first.
    pub fn release_gate(&self, safe_drained: bool, lowest_parked: Option<usize>) -> Prefix {
        match lowest_parked {
            Some(p) if safe_drained && self.final_below().map_or(true, |below| p < below) => Prefix::Below(p + 1),
            _ => Prefix::Blocked,
        }
    }

    /// Is something other than this operator's own capability still to come
    /// on a feedback input?
    ///
    /// The capability the operator published comes back to a feedback input
    /// at or above the published floor raised by that input's
    /// [`reflection`], so an element lying below that is something else: a
    /// round still travelling (bounded, or open once it has passed a guard
    /// inside the operand), a live stretch joined into the loop, or another
    /// operator's capability or claim on the loop. An element at or above it
    /// counts as the own capability; in an antichain that also holds the own
    /// capability nothing else lies there. With nothing published, every
    /// element is something else. An input with nothing to come (empty, or
    /// only `Top`) is not busy.
    pub fn loop_busy(&self) -> bool {
        Port::ALL.into_iter().filter(|port| self.reads_feedback(*port)).any(|port| {
            self.feedback[port.index()].floor().is_some_and(|floor| {
                self.published.map_or(true, |p| floor < p.saturating_add(self.reflections[port.index()]))
            })
        })
    }
}

/// The lowest time point among the capabilities in `caps`: the floor the
/// operator has published, which comes back on its feedback inputs. Read at
/// the start of an activation, before an arrival mints, and passed to
/// [`CycleInputs::reread`].
pub fn published_floor(caps: &CapabilitySet<TDataTime>) -> Option<usize> {
    caps.iter().filter_map(|c| c.time().bounds()).map(|(lo, _)| lo).min()
}

/// The fewest time points by which an operator's own capability is raised on
/// its way round the loop back to a port with lag `lag`, `guards_below` the
/// fewest guards between a read of the feedback and the port (`None`: the
/// port is off the cycle, 0). Every way back passes at least `guards_below`
/// guards, and together with the port's own lag at least one (VeriMon's
/// condition on LETPAST); each guard raises a time point by one.
fn reflection(lag: usize, guards_below: Option<usize>) -> usize {
    guards_below.map_or(0, |guards| guards.max(1usize.saturating_sub(lag)))
}

/// The role of `port` of `op`; see [`CycleInputs::new`].
fn role(op: CycleOperator, port: Port, on_cycle: bool) -> PortRole {
    use CycleOperator::*;
    match (op, port, on_cycle) {
        (Since { .. } | NegSince { .. }, Port::Alpha, true) | (Pointwise, _, true) => PortRole::Tail,
        (_, _, true) => PortRole::Feedback { lag: port_lag(op, port) },
        (_, _, false) => PortRole::Tail,
    }
}

/// The summary of the time input and of every port that is not a feedback
/// port. A window starting at 0 reaches its output time point from every
/// input, `By(0)`; off the cycle the owed set covers every arrival as well,
/// so the identity adds nothing it does not hold. A window starting at 1 or
/// later: on the cycle `By(1)`, which also gives the loop its strictly
/// advancing summary; off it `Never`, because there every input joins the
/// owed set and the capability set alone declares what the operator may
/// emit. PREVIOUS shifts by one wherever it is; an operator that owes
/// everything its operands have not settled is the identity.
fn base_summary(op: CycleOperator, on_cycle: InputSet) -> TpOffset {
    use CycleOperator::*;
    match op {
        Previous => TpOffset::By(1),
        Pointwise => TpOffset::By(0),
        Once { starts_at_zero }
        | Since { starts_at_zero }
        | NegSince { starts_at_zero }
        | OnceAggregation { starts_at_zero }
        | SinceAggregation { starts_at_zero } => {
            if starts_at_zero {
                TpOffset::By(0)
            } else if !on_cycle.is_empty() {
                TpOffset::By(1)
            } else {
                TpOffset::Never
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{port_lag, CycleInputs, CycleOperator, CyclePorts, PortRole};
    use crate::progress::frontier_domain::antichains;
    use crate::progress::frontiers::{Frontiers, Input, InputSet, Port};
    use crate::types::legacy::settled_floor;
    use crate::types::{TDataTime, TpOffset};
    use timely::progress::frontier::AntichainRef;
    use timely::progress::Antichain;

    /// The four LETPAST end-of-input blocks' readings, frozen: the safe and
    /// feedback frontier lists split per site (the SINCE and ONCE aggregations
    /// on the cycle put time among the safe inputs, the relational
    /// twins leave it out), and the safe floor and loop floor through
    /// `settled_floor`.
    struct Frozen {
        safe_empty: bool,
        safe_floor: Option<usize>,
        loop_floor: Option<usize>,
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
            feedback_empty: feedback_fs.is_empty(),
        }
    }

    fn assert_reads_like(cycle: &CycleInputs, want: Frozen, at: &str) {
        assert_eq!(cycle.safe_inputs().is_empty(), want.safe_empty, "safe set empty, {at}");
        assert_eq!(cycle.safe().floor(), want.safe_floor, "safe floor, {at}");
        let loop_floor = Port::ALL.into_iter().filter_map(|port| cycle.feedback(port).floor()).min();
        assert_eq!(loop_floor, want.loop_floor, "loop floor, {at}");
        assert_eq!(cycle.feedback_inputs().is_empty(), want.feedback_empty, "feedback set empty, {at}");
    }

    /// `final_below` against each port on the cycle read on its own by the
    /// frozen floor reader, plus that port's lag.
    fn assert_final_below(cycle: &CycleInputs, op: CycleOperator, data: &[(AntichainRef<'_, TDataTime>, bool)], at: &str) {
        let want = Port::ALL
            .into_iter()
            .zip(data)
            .filter(|(_, (_, on_cycle))| *on_cycle)
            .filter_map(|(port, (f, _))| settled_floor(std::iter::once(*f)).map(|floor| floor + port_lag(op, port)))
            .min();
        assert_eq!(cycle.final_below(), want, "final below, {at}");
    }

    /// `ports` with the ports given by `alpha` / `beta` on the cycle.
    fn ports(alpha: bool, beta: bool) -> CyclePorts {
        let mut ports = CyclePorts::NONE;
        if alpha {
            ports = ports.with(Port::Alpha, 1);
        }
        if beta {
            ports = ports.with(Port::Beta, 1);
        }
        ports
    }

    /// Every on-cycle combination of the binary operators (time safe, as in
    /// the SINCE aggregation on the cycle, and time in neither set, as in the
    /// relational twins) over every triple of frontiers of at most one element
    /// on 0..=5, the empty one and `{Top}` included, and over every pair of
    /// data frontiers of at most two elements on 0..=4 with two time
    /// frontiers; and the unary ONCE aggregation on the cycle (time safe, the
    /// data port on or off the cycle) over every pair of at most two elements
    /// on 0..=4.
    #[test]
    fn cycle_inputs_read_like_the_four_frozen_splits() {
        let mut check = |time: &Antichain<TDataTime>, lhs: &Antichain<TDataTime>, rhs: &Antichain<TDataTime>| {
            let data_ports = [lhs.borrow(), rhs.borrow()];
            let fr = Frontiers { time: time.borrow(), data: &data_ports };
            for (lhs_cyc, rhs_cyc) in [(false, false), (true, false), (false, true), (true, true)] {
                let data = [(lhs.borrow(), lhs_cyc), (rhs.borrow(), rhs_cyc)];
                let at = format!("{time:?} {lhs:?} {rhs:?} on cycle {lhs_cyc}/{rhs_cyc}");
                for starts_at_zero in [false, true] {
                    let since_agg = CycleOperator::SinceAggregation { starts_at_zero };
                    let mut past = CycleInputs::new(since_agg, InputSet::ALL, ports(lhs_cyc, rhs_cyc));
                    past.reread(fr, None);
                    let at = format!("{since_agg:?} {at}");
                    assert_reads_like(&past, frozen(Some(time.borrow()), &data), &at);
                    assert_final_below(&past, since_agg, &data, &at);
                }
                let mut relational =
                    CycleInputs::new(CycleOperator::Pointwise, InputSet::DATA, ports(lhs_cyc, rhs_cyc));
                relational.reread(fr, None);
                assert_reads_like(&relational, frozen(None, &data), &format!("relational {at}"));
                assert_final_below(&relational, CycleOperator::Pointwise, &data, &format!("relational {at}"));
            }
            let unary = [lhs.borrow()];
            let fr = Frontiers { time: time.borrow(), data: &unary };
            for on_cycle in [false, true] {
                for starts_at_zero in [false, true] {
                    let once_agg = CycleOperator::OnceAggregation { starts_at_zero };
                    let mut once =
                        CycleInputs::new(once_agg, InputSet::TIME.union(InputSet::ALPHA), ports(on_cycle, false));
                    once.reread(fr, None);
                    let at = format!("{once_agg:?} {time:?} {lhs:?} on cycle {on_cycle}");
                    let data = [(lhs.borrow(), on_cycle)];
                    assert_reads_like(&once, frozen(Some(time.borrow()), &data), &at);
                    assert_final_below(&once, once_agg, &data, &at);
                }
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
    #[should_panic(expected = "is not among")]
    fn a_port_the_operator_lacks_is_never_on_the_cycle() {
        let _ = CycleInputs::new(
            CycleOperator::Once { starts_at_zero: false },
            InputSet::TIME.union(InputSet::ALPHA),
            CyclePorts::NONE.with(Port::Beta, 1),
        );
    }

    /// The guards are VeriMon's strict-past factors, port by port.
    #[test]
    fn port_lags_are_the_strict_past_guards() {
        use CycleOperator::*;
        for z in [false, true] {
            let guard = usize::from(!z);
            for op in [Once { starts_at_zero: z }, OnceAggregation { starts_at_zero: z }] {
                assert_eq!((port_lag(op, Port::Alpha), port_lag(op, Port::Beta)), (guard, 0), "{op:?}");
            }
            for op in [Since { starts_at_zero: z }, NegSince { starts_at_zero: z }, SinceAggregation { starts_at_zero: z }] {
                assert_eq!((port_lag(op, Port::Alpha), port_lag(op, Port::Beta)), (0, guard), "{op:?}");
            }
        }
        assert_eq!(port_lag(Previous, Port::Alpha), 1);
        assert_eq!((port_lag(Pointwise, Port::Alpha), port_lag(Pointwise, Port::Beta)), (0, 0));
    }

    /// The ports reading the feedback are recorded with their guards.
    #[test]
    fn cycle_ports_record_their_guards() {
        let ports = CyclePorts::NONE.with(Port::Beta, 2);
        assert_eq!(ports.on_cycle(), InputSet::BETA);
        assert_eq!((ports.guards_below(Port::Alpha), ports.guards_below(Port::Beta)), (None, Some(2)));
        assert!(!ports.reads_feedback(Port::Alpha) && ports.reads_feedback(Port::Beta));
        assert_eq!(CyclePorts::default(), CyclePorts::NONE);
    }

    /// Off the cycle every operator keeps the summaries it has outside
    /// LETPAST (the choice the past operators made from `is_in_let_past`
    /// before, with it false), and every port joins the owed tail; on the
    /// cycle a positively read port is a feedback port with its own summary,
    /// and every other input takes `By(1)` once the window starts at 1 or
    /// later.
    #[test]
    fn roles_and_summaries() {
        use CycleOperator::*;
        use PortRole::*;
        use TpOffset::{By, Never, Onward};
        let ternary = InputSet::ALL;
        let unary = InputSet::TIME.union(InputSet::ALPHA);
        // (operator, inputs, alpha on cycle, beta on cycle,
        //  summaries of time, alpha, beta, roles of alpha, beta)
        let rows: &[(CycleOperator, InputSet, bool, bool, [TpOffset; 3], [PortRole; 2])] = &[
            // off the cycle
            (Since { starts_at_zero: false }, ternary, false, false, [Never; 3], [Tail, Tail]),
            (Since { starts_at_zero: true }, ternary, false, false, [By(0); 3], [Tail, Tail]),
            (NegSince { starts_at_zero: false }, ternary, false, false, [Never; 3], [Tail, Tail]),
            (NegSince { starts_at_zero: true }, ternary, false, false, [By(0); 3], [Tail, Tail]),
            (Once { starts_at_zero: false }, unary, false, false, [Never; 3], [Tail, Tail]),
            (Once { starts_at_zero: true }, unary, false, false, [By(0); 3], [Tail, Tail]),
            (Previous, unary, false, false, [By(1); 3], [Tail, Tail]),
            (Pointwise, InputSet::DATA, false, false, [By(0); 3], [Tail, Tail]),
            // the right operand on the cycle
            (Since { starts_at_zero: false }, ternary, false, true, [By(1); 3], [Tail, Feedback { lag: 1 }]),
            (Since { starts_at_zero: true }, ternary, false, true, [By(0), By(0), Onward], [Tail, Feedback { lag: 0 }]),
            (NegSince { starts_at_zero: false }, ternary, false, true, [By(1); 3], [Tail, Feedback { lag: 1 }]),
            (SinceAggregation { starts_at_zero: false }, ternary, false, true, [By(1); 3], [Tail, Feedback { lag: 1 }]),
            (SinceAggregation { starts_at_zero: true }, ternary, false, true, [By(0), By(0), Onward], [Tail, Feedback { lag: 0 }]),
            // the left operand on the cycle
            (Since { starts_at_zero: false }, ternary, true, false, [By(1); 3], [Tail, Tail]),
            (Since { starts_at_zero: true }, ternary, true, false, [By(0); 3], [Tail, Tail]),
            (NegSince { starts_at_zero: false }, ternary, true, false, [By(1); 3], [Tail, Tail]),
            (SinceAggregation { starts_at_zero: true }, ternary, true, false, [By(0), Onward, By(0)], [Feedback { lag: 0 }, Tail]),
            // both
            (Since { starts_at_zero: false }, ternary, true, true, [By(1); 3], [Tail, Feedback { lag: 1 }]),
            (SinceAggregation { starts_at_zero: false }, ternary, true, true, [By(1), Onward, By(1)], [Feedback { lag: 0 }, Feedback { lag: 1 }]),
            (Pointwise, InputSet::DATA, true, true, [By(0); 3], [Tail, Tail]),
            // the one data port on the cycle
            (Once { starts_at_zero: false }, unary, true, false, [By(1); 3], [Feedback { lag: 1 }, Tail]),
            (Once { starts_at_zero: true }, unary, true, false, [By(0), Onward, By(0)], [Feedback { lag: 0 }, Tail]),
            (OnceAggregation { starts_at_zero: false }, unary, true, false, [By(1); 3], [Feedback { lag: 1 }, Tail]),
            (OnceAggregation { starts_at_zero: true }, unary, true, false, [By(0), Onward, By(0)], [Feedback { lag: 0 }, Tail]),
            (Previous, unary, true, false, [By(1); 3], [Feedback { lag: 1 }, Tail]),
        ];
        let inputs = [Input::Time, Input::Data(Port::Alpha), Input::Data(Port::Beta)];
        for &(op, set, alpha, beta, summaries, roles) in rows {
            let cycle = CycleInputs::new(op, set, ports(alpha, beta));
            let at = format!("{op:?} on cycle {alpha}/{beta}");
            assert_eq!(inputs.map(|i| cycle.summary(i)), summaries, "summaries, {at}");
            assert_eq!(cycle.roles, roles, "roles, {at}");
            assert_eq!(cycle.reads_feedback(Port::Alpha), alpha, "{at}");
            // The owed split takes every port exactly once, tail ports first.
            let (a, b) = (Antichain::from_elem(TDataTime::open(1)), Antichain::from_elem(TDataTime::open(2)));
            let fs = [a.borrow(), b.borrow()];
            let tail: Vec<_> = cycle.tail_ports(&fs).map(|f| f.to_vec()).collect();
            let claims: Vec<_> = cycle.claim_ports(&fs).map(|f| f.to_vec()).collect();
            let want = |keep: fn(PortRole) -> bool| {
                fs.iter().zip(roles).filter(|(_, r)| keep(*r)).map(|(f, _)| f.to_vec()).collect::<Vec<_>>()
            };
            assert_eq!(tail, want(|r| r == Tail), "tail ports, {at}");
            assert_eq!(claims, want(|r| r != Tail), "claim ports, {at}");
        }
    }

    /// The release bound of the LETPAST aggregations on the frontiers they
    /// meet. A window starting at 0 reads its operand at the output time
    /// point itself: an open element at `p` there may be a round that has
    /// not yet passed the guard inside the operand, so `p` can still change.
    /// The operator's own capability at `p` comes back through that guard at
    /// `p + 1` or above and leaves `p` final. A window starting at 1 or later
    /// reads only strictly before `p`, so the open element at `p` changes
    /// nothing at `p`. Of two ports the lower bound counts, and an input with
    /// nothing to come (empty, or only `Top`) bounds nothing.
    #[test]
    fn final_below_counts_every_element_and_the_lag() {
        use CycleOperator::*;
        let open = |lo| Antichain::from_elem(TDataTime::open(lo));
        let once = |starts_at_zero, data: &Antichain<TDataTime>| {
            let mut cycle =
                CycleInputs::new(OnceAggregation { starts_at_zero }, InputSet::TIME.union(InputSet::ALPHA), ports(true, false));
            let time = Antichain::new();
            cycle.reread(Frontiers { time: time.borrow(), data: &[data.borrow()] }, None);
            cycle.final_below()
        };
        assert_eq!(once(true, &open(4)), Some(4), "a round at 4 before the inner guard holds 4");
        assert_eq!(once(true, &open(5)), Some(5), "the own capability at 4 comes back through the guard");
        assert_eq!(once(false, &open(4)), Some(5), "a strict-past window does not read 4 at 4");
        assert_eq!(once(true, &Antichain::from_elem(TDataTime::Interval(2, 3))), Some(2), "a bounded element counts");
        assert_eq!(once(true, &Antichain::new()), None, "nothing to come");
        assert_eq!(once(true, &Antichain::from_elem(TDataTime::Top)), None, "only Top");

        let mut since = CycleInputs::new(SinceAggregation { starts_at_zero: false }, InputSet::ALL, ports(true, true));
        let (alpha, beta, time) = (open(6), Antichain::from_elem(TDataTime::Interval(3, 4)), Antichain::new());
        since.reread(Frontiers { time: time.borrow(), data: &[alpha.borrow(), beta.borrow()] }, None);
        assert_eq!(since.final_below(), Some(4), "the right operand at 3 reaches 4, below the left operand's 6");
        let mut off = CycleInputs::new(SinceAggregation { starts_at_zero: false }, InputSet::ALL, ports(false, true));
        let alpha = open(0);
        off.reread(Frontiers { time: time.borrow(), data: &[alpha.borrow(), beta.borrow()] }, None);
        assert_eq!(off.final_below(), Some(4), "a port off the cycle bounds nothing");
    }

    /// A port that does not read the feedback joins the owed open tail,
    /// whatever the operator, its window and the other port: it is a tail
    /// port, never a claim port, and mints nothing (only a feedback port
    /// mints, and always an open capability, which the LETPAST aggregations'
    /// downgrade relies on).
    #[test]
    fn every_port_off_the_cycle_joins_the_owed_tail() {
        use CycleOperator::*;
        let unary = InputSet::TIME.union(InputSet::ALPHA);
        for z in [false, true] {
            let ops = [
                (Previous, unary),
                (Once { starts_at_zero: z }, unary),
                (OnceAggregation { starts_at_zero: z }, unary),
                (Since { starts_at_zero: z }, InputSet::ALL),
                (NegSince { starts_at_zero: z }, InputSet::ALL),
                (SinceAggregation { starts_at_zero: z }, InputSet::ALL),
                (Pointwise, InputSet::DATA),
            ];
            for (op, inputs) in ops {
                for (alpha, beta) in [(false, false), (true, false), (false, true), (true, true)] {
                    if beta && inputs == unary {
                        continue;
                    }
                    let cycle = CycleInputs::new(op, inputs, ports(alpha, beta));
                    for port in Port::ALL.into_iter().filter(|port| !cycle.reads_feedback(*port)) {
                        assert_eq!(cycle.roles[port.index()], PortRole::Tail, "{op:?} on cycle {alpha}/{beta}, {port:?}");
                    }
                }
            }
        }
    }

    /// The release gate: the lowest parked position alone, once the safe
    /// inputs are drained and it lies below `final_below`.
    #[test]
    fn the_release_gate_releases_the_lowest_parked_position_once_final() {
        use crate::progress::settled::Prefix;
        let mut cycle = CycleInputs::new(
            CycleOperator::OnceAggregation { starts_at_zero: true },
            InputSet::TIME.union(InputSet::ALPHA),
            ports(true, false),
        );
        let time = Antichain::new();
        let data = Antichain::from_elem(TDataTime::open(5));
        cycle.reread(Frontiers { time: time.borrow(), data: &[data.borrow()] }, None);
        assert_eq!(cycle.release_gate(true, Some(4)), Prefix::Below(5));
        assert_eq!(cycle.release_gate(true, Some(5)), Prefix::Blocked, "a message at 5 is read at 5");
        assert_eq!(cycle.release_gate(false, Some(4)), Prefix::Blocked, "the safe inputs are live");
        assert_eq!(cycle.release_gate(true, None), Prefix::Blocked, "nothing parked");
        let drained = Antichain::new();
        cycle.reread(Frontiers { time: time.borrow(), data: &[drained.borrow()] }, None);
        assert_eq!(cycle.release_gate(true, Some(9)), Prefix::Below(10), "nothing can come on the cycle");
    }

    /// `loop_busy` against the frontiers spelled out: some element of a port
    /// on the cycle starts below the published floor plus that port's
    /// reflection (the guards below the port, and at least one with the
    /// port's own lag), or, with nothing published, some element at all.
    /// Over every pair of data frontiers of at most one element on 0..=5
    /// (the empty one and `{Top}` included) and of at most two elements on
    /// 0..=3, every on-cycle combination, 0 to 2 guards below each port and
    /// every published floor on 0..=5 or none, for the SINCE aggregation of
    /// both windows (whose ports have both lags) and an operator that reads
    /// both ports at its output time point; and for the ONCE aggregation of
    /// both windows over the one-element frontiers.
    #[test]
    fn loop_busy_reads_what_lies_below_the_own_capability() {
        use CycleOperator::*;
        let time = Antichain::from_elem(TDataTime::open(0));
        let oracle = |op: CycleOperator, data: &[(AntichainRef<'_, TDataTime>, bool)], guards: usize, published: Option<usize>| {
            Port::ALL.into_iter().zip(data).filter(|(_, (_, on_cycle))| *on_cycle).any(|(port, (f, _))| {
                let reflection = guards.max(1 - port_lag(op, port));
                f.iter()
                    .filter_map(|el| el.bounds())
                    .any(|(lo, _)| published.map_or(true, |p| lo < p + reflection))
            })
        };
        let published_floors: Vec<Option<usize>> = std::iter::once(None).chain((0..=5).map(Some)).collect();
        let mut check = |lhs: &Antichain<TDataTime>, rhs: &Antichain<TDataTime>| {
            let data_ports = [lhs.borrow(), rhs.borrow()];
            let fr = Frontiers { time: time.borrow(), data: &data_ports };
            for (lhs_cyc, rhs_cyc) in [(false, false), (true, false), (false, true), (true, true)] {
                let data = [(lhs.borrow(), lhs_cyc), (rhs.borrow(), rhs_cyc)];
                for guards in 0..=2 {
                    let mut ports = CyclePorts::NONE;
                    if lhs_cyc {
                        ports = ports.with(Port::Alpha, guards);
                    }
                    if rhs_cyc {
                        ports = ports.with(Port::Beta, guards);
                    }
                    for (op, inputs) in [
                        (SinceAggregation { starts_at_zero: false }, InputSet::ALL),
                        (SinceAggregation { starts_at_zero: true }, InputSet::ALL),
                        (Pointwise, InputSet::DATA),
                    ] {
                        let mut cycle = CycleInputs::new(op, inputs, ports);
                        for &published in &published_floors {
                            cycle.reread(fr, published);
                            assert_eq!(
                                cycle.loop_busy(),
                                oracle(op, &data, guards, published),
                                "{op:?} {lhs:?} {rhs:?} on cycle {lhs_cyc}/{rhs_cyc}, {guards} guards, published {published:?}"
                            );
                        }
                    }
                }
            }
            let unary = [lhs.borrow()];
            let fr = Frontiers { time: time.borrow(), data: &unary };
            for guards in 0..=2 {
                for starts_at_zero in [false, true] {
                    let op = OnceAggregation { starts_at_zero };
                    let mut cycle =
                        CycleInputs::new(op, InputSet::TIME.union(InputSet::ALPHA), CyclePorts::NONE.with(Port::Alpha, guards));
                    for &published in &published_floors {
                        cycle.reread(fr, published);
                        let data = [(lhs.borrow(), true)];
                        assert_eq!(
                            cycle.loop_busy(),
                            oracle(op, &data, guards, published),
                            "{op:?} {lhs:?}, {guards} guards, published {published:?}"
                        );
                    }
                }
            }
        };
        let ones = antichains(5, 1);
        for lhs in &ones {
            for rhs in &ones {
                check(lhs, rhs);
            }
        }
        let pairs = antichains(3, 2);
        for lhs in &pairs {
            for rhs in &pairs {
                check(lhs, rhs);
            }
        }
    }

    /// `loop_busy` on the frontiers the LETPAST operators meet at the end of
    /// their input, for an operator that reads its feedback input at its
    /// output time point (a window starting at 0) with one guard inside the
    /// operand, having published `open(4)`: its own capability comes back
    /// through that guard as `open(5)` and is not busy; a round at 3 that has
    /// passed the guard comes back open below it and is busy (the shape that
    /// tells it from a live stretch is gone: bounded or open, below the own
    /// capability is busy); a live stretch below it is busy too. A port read
    /// strictly before the output time point with no guard inside the
    /// operand gets its own capability back unraised.
    #[test]
    fn loop_busy_tells_the_own_capability_from_what_is_still_to_come() {
        use CycleOperator::*;
        let busy = |starts_at_zero, guards, published, data: Antichain<TDataTime>| {
            let mut cycle = CycleInputs::new(
                OnceAggregation { starts_at_zero },
                InputSet::TIME.union(InputSet::ALPHA),
                CyclePorts::NONE.with(Port::Alpha, guards),
            );
            let time = Antichain::new();
            cycle.reread(Frontiers { time: time.borrow(), data: &[data.borrow()] }, published);
            cycle.loop_busy()
        };
        let open = |lo| Antichain::from_elem(TDataTime::open(lo));
        assert!(!busy(true, 1, Some(4), open(5)), "the own capability back through the guard");
        assert!(busy(true, 1, Some(4), open(4)), "a round past the guard, open below the own capability");
        assert!(busy(true, 1, Some(4), Antichain::from_elem(TDataTime::Interval(2, 3))), "a live stretch below it");
        let mut both = Antichain::from_elem(TDataTime::TimePoint(3));
        both.insert(TDataTime::open(5));
        assert!(busy(true, 1, Some(4), both), "a round in flight next to the own capability");
        assert!(!busy(true, 1, Some(4), Antichain::new()), "nothing to come");
        assert!(!busy(true, 1, Some(4), Antichain::from_elem(TDataTime::Top)), "only Top");
        assert!(busy(true, 1, None, open(9)), "nothing published: every element is still to come");
        assert!(!busy(false, 0, Some(4), open(4)), "a strict-past window with no guard inside");
        assert!(busy(false, 0, Some(4), open(3)), "below the unraised own capability");
        assert!(!busy(true, 2, Some(4), open(6)), "two guards inside the operand raise by two");
        assert!(busy(true, 2, Some(4), open(5)), "below the own capability raised by two");
    }

    #[test]
    #[should_panic(expected = "never on the LETPAST cycle")]
    fn the_time_input_is_never_on_the_cycle() {
        let mut ports = CyclePorts::NONE;
        ports.on_cycle = InputSet::TIME;
        let _ = CycleInputs::new(CycleOperator::Pointwise, InputSet::ALL, ports);
    }
}
