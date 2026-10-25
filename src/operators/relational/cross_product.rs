//! `CrossProduct`: a conjunction of operands with no shared variable, as a
//! type, off the LETPAST cycle or on it.
//!
//! An activation joins each arriving tuple with the other side's tuples at
//! the same time point (both sides keep their tuples per time point,
//! `TpStash`, which also dedups), sends the time points joined in it sorted
//! and merged per valuation under the owed set, forgets every time point
//! both inputs have settled, and publishes last what it still owes: the
//! complement of what both inputs have settled (`relational_owed`), or on the
//! cycle `downgrade_letpast_relational`'s, which also reads the time input for
//! the time domain's bound.

use timely::dataflow::channels::pact::Pipeline;
use timely::dataflow::operators::{Capability, CapabilitySet, Operator};
use timely::progress::frontier::AntichainRef;

use crate::core::high_water::{EmittedHighs, HighWater, TimeInput};
use crate::core::run::RunSet;
use crate::building_blocks::progress_data_structures::tp_notifier::TpNotifier;
use crate::core::tp_stash::TpStash;
use crate::dataflow_constructor::dataflow_constructor::{MonitorStream, TimeStream};
use crate::operators::data_structures::satisfaction_sequence::anti_satisfaction_sequence::AntiSatisfactionSequenceAlpha;
use crate::operators::operator_templates::past_operators_template::PastOperatorsTemplate;
use crate::operators::relational::relational_operators::{downgrade_letpast_relational, relational_owed};
use crate::progress::frontiers::time_domain_ceiling;
use crate::progress::output::OutputStage;
use crate::progress::owed::OwedSet;
use crate::progress::settled::SettledView;
use crate::progress::time_message::TimeMessage;
use crate::types::{TDataTime, TpOffset, TransmissionRange, TransmissionType, Valuation};

/// `lhs AND rhs` with no shared variable, off the LETPAST cycle.
pub(crate) fn cross_product_stream<'scope>(
    lhs: MonitorStream<'scope, TDataTime>,
    rhs: MonitorStream<'scope, TDataTime>,
) -> MonitorStream<'scope, TDataTime> {
    lhs.binary_frontier(rhs, Pipeline, Pipeline, "Cartesian Product", |capability, _| {
        let mut op = CrossProduct::new(capability, false);
        move |(lhs_input, lhs_frontier), (rhs_input, rhs_frontier), output| {
            lhs_input.for_each_time(|_, data| op.on_lhs(data.flat_map(|d| d.drain(..))));
            rhs_input.for_each_time(|_, data| op.on_rhs(data.flat_map(|d| d.drain(..))));
            op.end_activation(lhs_frontier.frontier(), rhs_frontier.frontier(), None, |cap, part| {
                output.session(cap).give_container(part)
            });
        }
    })
}

/// `lhs AND rhs` with no shared variable, on a LETPAST cycle. It takes the
/// time stream for the time domain's bound: a cross product parks nothing,
/// so the bound is the whole of what it needs to stop the owed-tail ratchet.
pub(crate) fn cross_product_let_past_stream<'scope>(
    lhs: MonitorStream<'scope, TDataTime>,
    rhs: MonitorStream<'scope, TDataTime>,
    time_stream: TimeStream<'scope, TDataTime>,
) -> MonitorStream<'scope, TDataTime> {
    lhs.past_ternary_frontier(
        rhs,
        time_stream,
        Pipeline,
        Pipeline,
        Pipeline,
        "Cartesian Product",
        [TpOffset::By(0); 3],
        |capability, _| {
            let mut op = CrossProduct::new(capability, true);
            move |(time_input, time_frontier), (lhs_input, lhs_frontier), (rhs_input, rhs_frontier), output| {
                time_input.for_each_time(|time, data| op.on_time(time.time(), data.flat_map(|d| d.drain(..))));
                lhs_input.for_each_time(|_, data| op.on_lhs(data.flat_map(|d| d.drain(..))));
                rhs_input.for_each_time(|_, data| op.on_rhs(data.flat_map(|d| d.drain(..))));
                op.end_activation(
                    lhs_frontier.frontier(),
                    rhs_frontier.frontier(),
                    Some(time_frontier.frontier()),
                    |cap, part| output.session(cap).give_container(part),
                );
            }
        },
    )
}

/// A cross product, off the LETPAST cycle or on it.
pub(crate) struct CrossProduct {
    lhs: TpStash<Valuation>,
    rhs: TpStash<Valuation>,
    /// The time points joined in this activation.
    results: OutputStage,
    /// The time points either stash holds, each forgotten once both inputs
    /// have settled it.
    stashed: TpNotifier,
    /// The highest time point it has emitted, its end of stream.
    high: HighWater<EmittedHighs>,
    /// On the cycle, the highest time point the time input delivered: the
    /// time domain's bound, which ends the stream there.
    named: Option<HighWater<TimeInput>>,
    /// Both inputs' frontiers, read once per activation.
    data: SettledView,
    owed: OwedSet,
    /// The owed-islands capability set, tail-only form: the set IS the
    /// declaration of what this operator still owes. It starts as the root
    /// capability (open at `Timestamp::minimum()`) and is downgraded, as the
    /// LAST statement of every activation, to what is owed -- or emptied once
    /// no input has a floor left, which closes the output frontier. That
    /// replaces the single held capability, the message-capability retainer,
    /// AND the post-EOS fallback emission: "results derivable but no
    /// capability" is unrepresentable, not guarded.
    caps: CapabilitySet<TDataTime>,
}

impl CrossProduct {
    pub(crate) fn new(capability: Capability<TDataTime>, on_cycle: bool) -> Self {
        CrossProduct {
            lhs: TpStash::new(0),
            rhs: TpStash::new(0),
            results: OutputStage::with_capacity(8),
            stashed: TpNotifier::default(),
            high: HighWater::default(),
            named: on_cycle.then(HighWater::default),
            data: SettledView::new(),
            owed: OwedSet::default(),
            caps: CapabilitySet::from_elem(capability),
        }
    }

    /// A time message at `time` on the cycle: only which time points exist
    /// matters here, not their timestamps. Drained at every activation, so
    /// that the time frontier keeps advancing.
    pub(crate) fn on_time(&mut self, time: &TDataTime, timestamps: impl Iterator<Item = usize>) {
        if let (Some(named), Some(m)) = (&mut self.named, TimeMessage::read(time, timestamps)) {
            named.name_range(m.lo, m.hi);
        }
    }

    /// The left operand's facts, each joined with the right operand's tuples
    /// at its time points.
    pub(crate) fn on_lhs(&mut self, facts: impl Iterator<Item = TransmissionType>) {
        for (lhs_key, ranges) in facts {
            for tp in ranges.iter().flat_map(TransmissionRange::points) {
                if self.lhs.insert(tp, lhs_key.clone()) {
                    self.stashed.notify_at(tp);
                    if let Some(rhs_vals) = self.rhs.get(tp) {
                        for rhs in rhs_vals {
                            let mut x = lhs_key.clone();
                            x.append(&mut rhs.clone());
                            self.results.push_point_unmerged(x, tp);
                        }
                    }
                }
            }
        }
    }

    /// The right operand's facts, each joined with the left operand's tuples
    /// at its time points.
    pub(crate) fn on_rhs(&mut self, facts: impl Iterator<Item = TransmissionType>) {
        for (rhs_key, ranges) in facts {
            for tp in ranges.iter().flat_map(TransmissionRange::points) {
                if self.rhs.insert(tp, rhs_key.clone()) {
                    self.stashed.notify_at(tp);
                    if let Some(lhs_vals) = self.lhs.get(tp) {
                        for lhs in lhs_vals {
                            let mut x = lhs.clone();
                            x.append(&mut rhs_key.clone());
                            self.results.push_point_unmerged(x, tp);
                        }
                    }
                }
            }
        }
    }

    /// The end of an activation: what was joined goes out, the stashes are
    /// cleaned, and the owed set is published last. `time` is the time
    /// frontier, on the cycle only.
    pub(crate) fn end_activation(
        &mut self,
        lhs: AntichainRef<'_, TDataTime>,
        rhs: AntichainRef<'_, TDataTime>,
        time: Option<AntichainRef<'_, TDataTime>>,
        give: impl FnMut(&Capability<TDataTime>, &mut Vec<TransmissionType>),
    ) {
        self.data.reread([lhs, rhs]);
        // The time points joined in this activation, sorted and merged per
        // valuation, go out under the owed set. PARTITIONED, not a single
        // cover. Once the owed set below has gaps, a batch spanning its lowest
        // and highest time point can straddle one, and a single cover would
        // then clamp it under the tail -- relabelling the batch and detaching
        // its time from its contents, the defect that broke `prev`.
        if !self.results.is_empty() {
            self.results.coalesce_all();
            self.high.observe(self.results.highest().unwrap());
            if self.caps.is_empty() {
                debug_assert!(false, "cross_product: emission from an empty owed set");
            }
            self.results.flush_partitioned(&self.caps, give);
        }
        // GC: an entry at time point tp is only read, or dedup-written, by a
        // message whose payload holds tp, and an input's frontier covers
        // every time point a message can still carry. Once both inputs have
        // settled tp, its entries are dead: above a live island too, as the
        // source forgets its dedup records.
        if self.stashed.has_pending() {
            let (lhs, rhs) = (&mut self.lhs, &mut self.rhs);
            self.stashed.for_each_settled(&self.data, |tp| {
                lhs.remove(tp);
                rhs.remove(tp);
            });
        }
        // Last statement on purpose: every emission above minted from the
        // pre-downgrade set. Owed = complement of the settled INTERSECTION of
        // both inputs, the same rule as the anti-joins (`compl_set (Join a b)
        // = compl_set a INTER compl_set b`; a cross product is a join on no
        // shared variables, and parks nothing).
        match &self.named {
            None => {
                relational_owed(&self.data, self.high.eos(), &RunSet::new(), std::iter::empty(), &mut self.owed);
                self.owed.downgrade(&mut self.caps);
            }
            Some(named) => {
                // Inside a LETPAST cycle a feedback input never drains -- its
                // floor includes this operator's own published capability
                // reflected back and raised by the guards on the loop -- so
                // `drained` alone leaves the tail chasing itself for ever. The
                // time input is the non-circular authority that ends it.
                let time = time.expect("a cross product on the cycle reads the time input");
                let ceiling = time_domain_ceiling(time, || named.highest());
                downgrade_letpast_relational(
                    &mut self.caps,
                    &mut self.owed,
                    &self.data,
                    self.high.eos(),
                    std::iter::empty::<&dyn AntiSatisfactionSequenceAlpha>(),
                    ceiling,
                    self.data.drained(),
                );
            }
        }
    }
}
