//! Tier 2: a temporal operator as a type.
//!
//! What every past and future temporal operator does in an activation is the
//! same sequence: the time path (each time message names time points and
//! their timestamps, and reaches the keys whose state it can change; under
//! `SweepMode::Activation` the messages of an activation reach them once,
//! together, before its first fact), the data
//! path (each fact goes into its key's state), then the cut at the time
//! domain's ceiling, the flush of the staged verdicts, the due visit, and the
//! downgrade of the held capabilities, last. [`TemporalOp`] runs that
//! sequence once; what differs per operator is a value ([`TimePath`],
//! [`EndPath`]) or a part:
//! - the [`Family`]: a key's state and what a time message, a fact and the
//!   frontiers do to it, through the context [`Cx`] (the observation
//!   sequence, the due windows, the inputs' clocks and settled sets, the
//!   sink);
//! - the family's due windows ([`DueVisits`]), or none;
//! - the [`Sink`], where a key's verdicts go;
//! - the [`Progress`], which holds the capabilities and publishes what is
//!   still owed.

pub(crate) mod aggregate;
pub(crate) mod family;
pub(crate) mod final_rule;
pub(crate) mod holding_aggregate;
pub(crate) mod holding_probe;
#[cfg(test)]
pub(crate) mod hooks;
pub(crate) mod progress;
pub(crate) mod temporal;

pub(crate) use family::{Clocks, Cx, DueVisits, Emitted, Family, FromStart, Sink, Verdicts};
pub(crate) use aggregate::Aggregate;
pub(crate) use final_rule::{Erosion, PendingWindow};
pub(crate) use holding_aggregate::HoldingAggregate;
pub(crate) use holding_probe::HoldingProbe;
pub(crate) use progress::{
    past_window_capability, Entitlement, Eos, FutureProgress, HeldProgress, HeldRead, HullsProgress, LetPastProgress,
    PastAggregationProgress, Progress, RuleFloorProgress, TailProgress,
};
pub(crate) use temporal::TemporalOp;

/// When the due windows learn a time message's timestamp: before the walk
/// over the keys the message reaches, or after it (per operator).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DatedOrder {
    BeforeWalk,
    AfterWalk,
}

/// Whether a time message is swept over the keys.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum SweepMode {
    /// The keys the message reaches are swept.
    Sweep,
    /// The time messages of an activation are swept once, over the hull of
    /// their bands, after every one of them has named its time points and
    /// timestamp and before the activation's facts (`PendingSweep`). A band
    /// only selects the records a sweep looks at again, and each record's
    /// update reads its reach from the timestamps known, so one sweep with
    /// all of them known emits at least what the sweeps one message at a
    /// time would. Only for a family whose sweep reads its band alone
    /// (`Family::SWEEPS_BAND_ALONE`).
    Activation,
    /// tp = ts: every timestamp is known before the data, so a sweep cannot
    /// change a key and is skipped; with `check` (test builds) it runs anyway
    /// and checks that it changes nothing (`check_skipped_sweep`).
    Identity { check: bool },
}

/// Which keys a sweep visits.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum WalkRule {
    /// Every key when the band starts at 0, in the map's order; otherwise the
    /// keys the agenda files in the band.
    FullAtZero,
    /// Every key, at every time message.
    FullAlways,
    /// The keys the agenda files in the band, also from 0: the agenda leaves
    /// out the keys no time message can change for now (a window [a,*),
    /// a > 0: the keys that wait for a timestamp, or that are complete). A
    /// sink that takes the verdicts in order still visits the keys in the
    /// map's order, passing over those the agenda leaves out. Test, debug and
    /// checks builds check the keys left out (`Family::check_left_out`).
    Filed,
}

/// The time path's values.
#[derive(Clone, Copy, Debug)]
pub(crate) struct TimePath {
    pub dated: DatedOrder,
    pub sweep: SweepMode,
    pub walk: WalkRule,
    /// Whether the store keeps an agenda, which files each key at its slot: a
    /// sweep over the keys of a band reads it, and so can `resolve`.
    pub agenda: bool,
}

/// Where in the end of an activation the due visit runs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum VisitOrder {
    /// Before the flush, so the verdicts the visits convert go out in this
    /// activation (UNTIL).
    BeforeFlush,
    /// After the flush.
    AfterFlush,
}

/// What the end of the stream does.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum EosGate {
    /// Nothing beyond the activation's own steps.
    Never,
    /// Once every input is at the top, while capabilities are still held, the
    /// end of the stream's verdicts (`Family::on_eos`, `Sink::on_eos`) go out,
    /// before the downgrade.
    WhileHeld,
    /// Once every input is at the top, held or not.
    Always,
}

/// The end of an activation's values.
#[derive(Clone, Copy, Debug)]
pub(crate) struct EndPath {
    /// Verdicts above the time domain's ceiling go before the flush (a
    /// bounded window that answers by arithmetic answers past the trace).
    pub cut_at_ceiling: bool,
    pub visit: VisitOrder,
    pub eos: EosGate,
}
