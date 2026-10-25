//! `AntiJoin`: an anti-join, `A AND NOT B`, as a type.
//!
//! An activation reads the negated side's settled set, takes the alphas (each
//! anti-joined against what the betas say now and sent at once, unstaged:
//! staging would merge a tuple's adjacent ranges) and the betas, releases the
//! parked alphas a change of the negated side lets go (`ParkedAlphas`), cleans
//! each side at its own cut, unparks every alpha at the end of both inputs,
//! and publishes last what it still owes. The store is one part that differs
//! (`AntiStash`): the alphas and betas in maps of their own, keyed apart
//! (`KeyedHalves`), or both halves of a key in one entry when the attributes
//! match (`PairedHalves`). Where the operator sits is the other (`Place`):
//! off the LETPAST cycle it releases through the park index and owes what
//! `relational_owed` gives; on it, it also reads the time input, walks every
//! key at an advance, and owes what `downgrade_letpast_relational` gives.

use timely::dataflow::channels::pact::Pipeline;
use timely::dataflow::operators::{Capability, CapabilitySet, Operator};
use std::rc::Rc;

use timely::progress::frontier::AntichainRef;

use crate::building_blocks::fast_hash::FastMap as HashMap;
use crate::dataflow_constructor::dataflow_constructor::{MonitorStream, TimeStream};
use crate::building_blocks::progress_data_structures::tp_notifier::StampNotifier;
use crate::building_blocks::state_cleaner_data_structures::relational_state_cleaner::RelationalStateCleaner;
use crate::core::high_water::{HighWater, StampLows, TimeInput};
use crate::core::projection::KeySplit;
use crate::core::run::RunSet;
use crate::operators::data_structures::satisfaction_sequence::anti_satisfaction_sequence::{
    init_anti_satisfaction_sequence_alpha, init_anti_satisfaction_sequence_beta, AntiSatisfactionSequenceAlpha,
    AntiSatisfactionSequenceBeta,
};
use crate::operators::data_structures::satisfaction_sequence::types::BetaFrontierInfo;
use crate::operators::data_structures::types::CleanUp;
use crate::operators::relational::parked_alphas::{HasAlpha, ParkedAlphas, SharedKey};
use crate::operators::operator_templates::past_operators_template::PastOperatorsTemplate;
use crate::operators::relational::relational_operators::{
    beta_frontier_to_info, downgrade_letpast_relational, insert_into_alpha_stash, insert_into_beta_stash,
    relational_owed, span_of,
};
#[cfg(any(test, debug_assertions, feature = "checks"))]
use crate::operators::relational::relational_operators::check_parked_held;
use crate::progress::cycle::{published_floor, CycleInputs, CycleOperator};
use crate::progress::frontiers::{time_domain_ceiling, Frontiers, InputSet, Port};
use crate::progress::output::OutputStage;
use crate::progress::owed::OwedSet;
use crate::progress::settled::{SettledView, TopRule};
use crate::progress::time_message::TimeMessage;
use crate::types::{
    FrontierScalar, Intervals, OperatorOptions, TDataTime, TpOffset, TransmissionRange, TransmissionType, Valuation,
};

type Alpha = Box<dyn AntiSatisfactionSequenceAlpha>;
type Beta = Box<dyn AntiSatisfactionSequenceBeta>;

/// The store of an anti-join: its alphas and betas.
pub(crate) trait AntiStash {
    /// What the store holds per alpha key.
    type Entry: HasAlpha;

    /// Every alpha key's entry, by the key the park index shares.
    fn alphas(&self) -> &HashMap<SharedKey, Self::Entry>;

    /// The alpha record `tuple` at `ranges` goes in; its alphas the negated
    /// side has settled (`frontier`) come back anti-joined, the others park
    /// (filed with `parked`, if any).
    fn insert_alpha(
        &mut self,
        tuple: &Valuation,
        ranges: Vec<TransmissionRange>,
        parked: Option<&mut ParkedAlphas>,
        frontier: BetaFrontierInfo,
        cleaner: &mut RelationalStateCleaner,
    ) -> Vec<TransmissionRange>;

    /// The beta record `tuple` at `ranges` goes in.
    fn insert_beta(&mut self, tuple: Valuation, ranges: Vec<TransmissionRange>, cleaner: &mut RelationalStateCleaner);

    /// The parked alphas a change of the negated side lets go (`parked`),
    /// anti-joined, per alpha key.
    fn release_parked(
        &mut self,
        parked: &mut ParkedAlphas,
        settled: &[Intervals],
        send: impl FnMut(Valuation, Vec<TransmissionRange>),
    );

    /// Every parked alpha `frontier` lets go, anti-joined, per alpha key, in
    /// the map's order.
    fn unpark_all(&mut self, frontier: BetaFrontierInfo, send: impl FnMut(Valuation, Vec<TransmissionRange>));

    /// Each side at its own cut, if its trigger fired (`cuts`: alphas,
    /// betas); a trigger that fires has reset its statistics.
    fn clean(&mut self, cuts: [Option<usize>; 2], cleaners: &mut [RelationalStateCleaner; 2]);
}

/// The alphas and the betas in maps of their own. An alpha's key in the beta
/// map is its key columns scattered to their positions in the right operand's
/// column order (`KeySplit`): a gather would read them in the inverse order,
/// which differs under a cycle of three or more shared variables, as in
/// `A(x0,x1,x2) AND NOT B(x1,x2,x0)`, and the negation would miss.
pub(crate) struct KeyedHalves {
    alphas: HashMap<SharedKey, Alpha>,
    betas: HashMap<Valuation, Beta>,
    splitter: KeySplit,
}

impl KeyedHalves {
    pub(crate) fn new(splitter: KeySplit) -> Self {
        KeyedHalves { alphas: HashMap::default(), betas: HashMap::default(), splitter }
    }
}

/// `alphas` anti-joined against the betas of `alpha_key`, if any.
fn anti_join_keyed(
    betas: &mut HashMap<Valuation, Beta>,
    splitter: &KeySplit,
    alpha_key: &Valuation,
    alphas: Vec<TransmissionRange>,
) -> Vec<TransmissionRange> {
    match betas.get_mut(&splitter.split(alpha_key)) {
        Some(beta) => beta.anti_join(alphas),
        None => alphas,
    }
}

impl AntiStash for KeyedHalves {
    type Entry = Alpha;

    fn alphas(&self) -> &HashMap<SharedKey, Alpha> {
        &self.alphas
    }

    fn insert_alpha(
        &mut self,
        tuple: &Valuation,
        ranges: Vec<TransmissionRange>,
        parked: Option<&mut ParkedAlphas>,
        frontier: BetaFrontierInfo,
        cleaner: &mut RelationalStateCleaner,
    ) -> Vec<TransmissionRange> {
        let settled = insert_into_alpha_stash(tuple, ranges, &mut self.alphas, cleaner, parked, frontier);
        if settled.is_empty() {
            return settled;
        }
        anti_join_keyed(&mut self.betas, &self.splitter, tuple, settled)
    }

    fn insert_beta(&mut self, tuple: Valuation, ranges: Vec<TransmissionRange>, cleaner: &mut RelationalStateCleaner) {
        insert_into_beta_stash(tuple, ranges, &mut self.betas, cleaner);
    }

    fn release_parked(
        &mut self,
        parked: &mut ParkedAlphas,
        settled: &[Intervals],
        mut send: impl FnMut(Valuation, Vec<TransmissionRange>),
    ) {
        let KeyedHalves { alphas, betas, splitter } = self;
        parked.release(settled, alphas, |alpha_key, _, released| {
            let joined = anti_join_keyed(betas, splitter, &alpha_key, released);
            if !joined.is_empty() {
                send(Valuation::clone(&alpha_key), joined);
            }
        });
    }

    fn unpark_all(&mut self, frontier: BetaFrontierInfo, mut send: impl FnMut(Valuation, Vec<TransmissionRange>)) {
        for (alpha_key, alpha) in self.alphas.iter_mut() {
            let released = alpha.unpark_stashed_alphas(frontier);
            if released.is_empty() {
                continue;
            }
            let joined = anti_join_keyed(&mut self.betas, &self.splitter, alpha_key, released);
            if !joined.is_empty() {
                send(Valuation::clone(alpha_key), joined);
            }
        }
    }

    fn clean(&mut self, cuts: [Option<usize>; 2], cleaners: &mut [RelationalStateCleaner; 2]) {
        let [alpha_cleaner, beta_cleaner] = cleaners;
        if let Some(tp) = cuts[0] {
            self.alphas.retain(|_, alpha| CleanUp::Keep == alpha.clean_up_to(tp, alpha_cleaner));
            alpha_cleaner.dynamic_adapting();
        }
        if let Some(tp) = cuts[1] {
            self.betas.retain(|_, beta| CleanUp::Keep == beta.clean_up_to(tp, beta_cleaner));
            beta_cleaner.dynamic_adapting();
        }
    }
}

/// Both halves of a key in one entry: the operands' attributes match, so an
/// alpha's key is its beta key.
pub(crate) struct PairedHalves {
    pairs: HashMap<SharedKey, (Alpha, Beta)>,
}

impl PairedHalves {
    pub(crate) fn new() -> Self {
        PairedHalves { pairs: HashMap::default() }
    }

    /// `tuple`'s entry, and whether it is new; the key is copied only then.
    fn entry(&mut self, tuple: &Valuation) -> (&mut (Alpha, Beta), bool) {
        let new_key = !self.pairs.contains_key(tuple);
        if new_key {
            let halves = (init_anti_satisfaction_sequence_alpha(), init_anti_satisfaction_sequence_beta());
            self.pairs.insert(Rc::new(tuple.clone()), halves);
        }
        (self.pairs.get_mut(tuple).expect("the entry was just made"), new_key)
    }
}

impl AntiStash for PairedHalves {
    type Entry = (Alpha, Beta);

    fn alphas(&self) -> &HashMap<SharedKey, (Alpha, Beta)> {
        &self.pairs
    }

    fn insert_alpha(
        &mut self,
        tuple: &Valuation,
        ranges: Vec<TransmissionRange>,
        parked: Option<&mut ParkedAlphas>,
        frontier: BetaFrontierInfo,
        cleaner: &mut RelationalStateCleaner,
    ) -> Vec<TransmissionRange> {
        let ((alpha, beta), new_key) = self.entry(tuple);
        let (old_min, old_max, old_n) = alpha.min_max_len();
        let span = span_of(&ranges);
        let settled = alpha.insert_alpha(ranges, frontier);
        let (new_min, new_max, new_n) = alpha.min_max_len();
        if new_key {
            cleaner.insert_range(new_min, new_max, new_n);
        } else {
            cleaner.update_range(old_min, old_max, new_min, new_max, old_n, new_n);
        }
        // The beta half and the park index are apart: the anti-join first, then
        // the filing under the shared key.
        let joined = if settled.is_empty() { settled } else { beta.anti_join(settled) };
        if let (Some(parked), Some((lo, hi))) = (parked, span) {
            let (shared, (alpha, _)) = self.pairs.get_key_value(tuple).expect("the entry was just made");
            parked.file_inserted(shared, &**alpha, lo, hi, frontier);
        }
        joined
    }

    fn insert_beta(&mut self, tuple: Valuation, ranges: Vec<TransmissionRange>, cleaner: &mut RelationalStateCleaner) {
        let ((_, beta), new_key) = self.entry(&tuple);
        let (old_min, old_max, old_n) = beta.min_max_len();
        beta.insert_beta(ranges);
        let (new_min, new_max, new_n) = beta.min_max_len();
        if new_key {
            cleaner.insert_range(new_min, new_max, new_n);
        } else {
            cleaner.update_range(old_min, old_max, new_min, new_max, old_n, new_n);
        }
    }

    fn release_parked(
        &mut self,
        parked: &mut ParkedAlphas,
        settled: &[Intervals],
        mut send: impl FnMut(Valuation, Vec<TransmissionRange>),
    ) {
        parked.release(settled, &mut self.pairs, |alpha_key, (_, beta), released| {
            let joined = beta.anti_join(released);
            if !joined.is_empty() {
                send(Valuation::clone(&alpha_key), joined);
            }
        });
    }

    fn unpark_all(&mut self, frontier: BetaFrontierInfo, mut send: impl FnMut(Valuation, Vec<TransmissionRange>)) {
        for (alpha_key, (alpha, beta)) in self.pairs.iter_mut() {
            let released = alpha.unpark_stashed_alphas(frontier);
            if released.is_empty() {
                continue;
            }
            let joined = beta.anti_join(released);
            if !joined.is_empty() {
                send(Valuation::clone(alpha_key), joined);
            }
        }
    }

    /// An entry goes once both sides are cleaned out in one pass.
    fn clean(&mut self, cuts: [Option<usize>; 2], cleaners: &mut [RelationalStateCleaner; 2]) {
        let [alpha_cleaner, beta_cleaner] = cleaners;
        if cuts[0].is_none() && cuts[1].is_none() {
            return;
        }
        self.pairs.retain(|_, (alpha, beta)| {
            let alpha_out = cuts[0].is_some_and(|tp| alpha.clean_up_to(tp, alpha_cleaner) == CleanUp::CleanUp);
            let beta_out = cuts[1].is_some_and(|tp| beta.clean_up_to(tp, beta_cleaner) == CleanUp::CleanUp);
            !(alpha_out && beta_out)
        });
        if cuts[0].is_some() {
            alpha_cleaner.dynamic_adapting();
        }
        if cuts[1].is_some() {
            beta_cleaner.dynamic_adapting();
        }
    }
}

/// `lhs AND NOT rhs` off the LETPAST cycle, over the store `stash`.
pub(crate) fn anti_join_stream<'scope, St: AntiStash + 'static>(
    lhs: MonitorStream<'scope, TDataTime>,
    rhs: MonitorStream<'scope, TDataTime>,
    stash: St,
    option: OperatorOptions,
) -> MonitorStream<'scope, TDataTime> {
    lhs.binary_frontier(rhs, Pipeline, Pipeline, "Anti Join", move |capability, _| {
        let mut op = AntiJoin::new(capability, stash, &option);
        move |(lhs_input, lhs_frontier), (rhs_input, rhs_frontier), output| {
            op.begin(rhs_frontier.frontier());
            lhs_input.for_each_time(|time, data| {
                op.on_alpha(time.time(), data.flat_map(|d| d.drain(..)), |cap, part| {
                    output.session(cap).give_container(part)
                });
            });
            rhs_input.for_each_time(|time, data| op.on_beta(time.time(), data.flat_map(|d| d.drain(..))));
            op.end_activation(lhs_frontier.frontier(), rhs_frontier.frontier(), None, |cap, part| {
                output.session(cap).give_container(part)
            });
        }
    })
}

/// `lhs AND NOT rhs` on a LETPAST cycle, over the store `stash`. It takes the
/// time stream, which the anti-join off the cycle has no use for: it is the
/// only non-circular source of the domain bound that ends the owed-tail
/// ratchet (`time_domain_ceiling`).
pub(crate) fn anti_join_let_past_stream<'scope, St: AntiStash + 'static>(
    lhs: MonitorStream<'scope, TDataTime>,
    rhs: MonitorStream<'scope, TDataTime>,
    time_stream: TimeStream<'scope, TDataTime>,
    stash: St,
    option: OperatorOptions,
) -> MonitorStream<'scope, TDataTime> {
    lhs.past_ternary_frontier(
        rhs,
        time_stream,
        Pipeline,
        Pipeline,
        Pipeline,
        "Anti Join",
        [TpOffset::By(0); 3],
        move |capability, _| {
            let mut op = AntiJoin::on_cycle(capability, stash, &option);
            move |(time_input, time_frontier), (lhs_input, lhs_frontier), (rhs_input, rhs_frontier), output| {
                op.begin(rhs_frontier.frontier());
                time_input.for_each_time(|time, data| op.on_time(time.time(), data.flat_map(|d| d.drain(..))));
                lhs_input.for_each_time(|time, data| {
                    op.on_alpha(time.time(), data.flat_map(|d| d.drain(..)), |cap, part| {
                        output.session(cap).give_container(part)
                    });
                });
                rhs_input.for_each_time(|time, data| op.on_beta(time.time(), data.flat_map(|d| d.drain(..))));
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

/// Where an anti-join sits, off the LETPAST cycle or on it.
enum Place {
    /// Off the cycle: the parked alphas are filed by their intervals, and the
    /// operator owes what `relational_owed` gives, with the time points it
    /// holds parked alphas at where the inputs have settled (`parked_at`).
    Off { parked_at: RunSet },
    /// On the cycle: an advance of the negated side walks every key, and the
    /// operator owes what `downgrade_letpast_relational` gives, which ends the
    /// stream once the alpha side is off the cycle and drained with nothing
    /// parked (`cycle`), or at the time domain's bound (`named`, the highest
    /// time point the time input delivered).
    On {
        cycle: CycleInputs,
        named: HighWater<TimeInput>,
        /// What the operator had published when the activation began, which
        /// comes back on a feedback input (`CycleInputs::loop_busy`).
        published: Option<usize>,
    },
}

/// An anti-join over the store `St`, off the LETPAST cycle or on it (`Place`).
pub(crate) struct AntiJoin<St: AntiStash> {
    stash: St,
    place: Place,
    /// Off the cycle, the keys with parked alphas by their parked intervals,
    /// so an advance of the negated side visits only the keys it releases;
    /// on it, nothing is filed, and the advance and release are the same.
    parked: ParkedAlphas,
    /// Release against the negated side's settled set rather than its
    /// prefix (the option `settled_set_release`).
    set_release: bool,
    /// The statistics triggers of the alphas' and the betas' clean-up.
    cleaners: [RelationalStateCleaner; 2],
    /// Stamps whose lowest time point feeds `high` once no input frontier is
    /// at or below them, without a capability per request: the operator
    /// emits only through its owed set, and a pending request lies inside an
    /// input frontier element, which its By(0) summary carries to the output.
    notifier: StampNotifier,
    high: HighWater<StampLows>,
    /// Both operands' frontiers, read once per activation.
    data: SettledView,
    /// The negated side's frontier alone, and its settled set in the spelling
    /// the alphas read, and its least time point.
    beta_view: SettledView,
    beta_settled: Vec<Intervals>,
    beta_scalar: Option<TDataTime>,
    owed: OwedSet,
    caps: CapabilitySet<TDataTime>,
    /// Sends each tuple's verdicts as they are computed (see the module doc).
    stage: OutputStage,
}

impl<St: AntiStash> AntiJoin<St> {
    pub(crate) fn new(capability: Capability<TDataTime>, stash: St, option: &OperatorOptions) -> Self {
        Self::at(capability, stash, option, Place::Off { parked_at: RunSet::new() })
    }

    pub(crate) fn on_cycle(capability: Capability<TDataTime>, stash: St, option: &OperatorOptions) -> Self {
        let cycle = CycleInputs::new(CycleOperator::Pointwise, InputSet::DATA, option.cycle_ports());
        Self::at(capability, stash, option, Place::On { cycle, named: HighWater::default(), published: None })
    }

    fn at(capability: Capability<TDataTime>, stash: St, option: &OperatorOptions, place: Place) -> Self {
        let cleaner = || RelationalStateCleaner::init(option.get_relational_clean_up(), option.get_clean_up_step());
        let set_release = option.get_settled_set_release();
        AntiJoin {
            stash,
            place,
            parked: ParkedAlphas::new(set_release),
            set_release,
            cleaners: [cleaner(), cleaner()],
            notifier: StampNotifier::default(),
            high: HighWater::default(),
            data: SettledView::new(),
            beta_view: SettledView::new(),
            beta_settled: Vec::new(),
            beta_scalar: None,
            owed: OwedSet::default(),
            caps: CapabilitySet::from_elem(capability),
            stage: OutputStage::default(),
        }
    }

    /// The start of an activation: on the cycle, what the operator has
    /// published; the negated side's settled set, the complement of its
    /// frontier, which carries the gaps `scalar()` drops.
    pub(crate) fn begin(&mut self, beta: AntichainRef<'_, TDataTime>) {
        if let Place::On { published, .. } = &mut self.place {
            *published = published_floor(&self.caps);
        }
        if self.set_release {
            self.beta_view.reread([beta]);
            self.beta_view.intervals_into(&mut self.beta_settled);
        }
        self.beta_scalar = beta.scalar();
    }

    /// A time message at `time` on the cycle: only which time points exist
    /// matters here, not their timestamps. Drained at every activation, so
    /// that the time frontier keeps advancing.
    pub(crate) fn on_time(&mut self, time: &TDataTime, timestamps: impl Iterator<Item = usize>) {
        if let Place::On { named, .. } = &mut self.place {
            if let Some(m) = TimeMessage::read(time, timestamps) {
                named.name_range(m.lo, m.hi);
            }
        }
    }

    /// The alphas of a message at `time`, each anti-joined and sent at once.
    pub(crate) fn on_alpha(
        &mut self,
        time: &TDataTime,
        facts: impl Iterator<Item = TransmissionType>,
        mut give: impl FnMut(&Capability<TDataTime>, &mut Vec<TransmissionType>),
    ) {
        let AntiJoin { stash, place, parked, set_release, cleaners, notifier, beta_settled, beta_scalar, caps, stage, .. } =
            self;
        let frontier = if *set_release {
            BetaFrontierInfo::Elapsed(beta_settled.as_slice())
        } else {
            beta_frontier_to_info(beta_scalar.clone())
        };
        let filed = matches!(place, Place::Off { .. });
        for (tuple, ranges) in facts {
            let joined = stash.insert_alpha(&tuple, ranges, filed.then_some(&mut *parked), frontier, &mut cleaners[0]);
            if !joined.is_empty() {
                stage.send_now(caps, [(tuple, joined)], &mut give);
            }
        }
        notifier.notify_at(time);
        cleaners[0].register_time(time.clone());
    }

    /// The betas of a message at `time`.
    pub(crate) fn on_beta(&mut self, time: &TDataTime, facts: impl Iterator<Item = TransmissionType>) {
        for (tuple, ranges) in facts {
            self.stash.insert_beta(tuple, ranges, &mut self.cleaners[1]);
        }
        self.notifier.notify_at(time);
        self.cleaners[1].register_time(time.clone());
    }

    /// The end of an activation: the parked alphas the negated side lets go,
    /// the clean-up, the stamps both inputs have passed, everything at the end
    /// of both inputs, and the owed set last. `time` is the time frontier, on
    /// the cycle only.
    pub(crate) fn end_activation(
        &mut self,
        alpha: AntichainRef<'_, TDataTime>,
        beta: AntichainRef<'_, TDataTime>,
        time: Option<AntichainRef<'_, TDataTime>>,
        mut give: impl FnMut(&Capability<TDataTime>, &mut Vec<TransmissionType>),
    ) {
        let AntiJoin { stash, place, parked, cleaners, notifier, high, data, beta_settled, beta_scalar, owed, caps, stage, .. } =
            self;
        data.reread([alpha, beta]);
        let settled = beta_settled.as_slice();
        if parked.advance(settled, beta_scalar.clone()) {
            let send = |key: Valuation, joined: Vec<TransmissionRange>| stage.send_now(caps, [(key, joined)], &mut give);
            match place {
                // Only the keys with an alpha parked inside a region the change
                // newly settles have anything to release, plus the keys parked
                // lower in the same unsettled stretch (see `released_ranges`); a
                // live stretch of its own is never taken.
                Place::Off { .. } => stash.release_parked(parked, settled, send),
                Place::On { .. } => stash.unpark_all(parked.release_info(settled), send),
            }
        }
        let cuts = [
            cleaners[0].highest_tp_to_clean_up(data.prefix(TopRule::Block)),
            cleaners[1].highest_tp_to_clean_up(data.prefix(TopRule::Block)),
        ];
        stash.clean(cuts, cleaners);
        notifier.for_each(data, |lo| high.observe(lo));
        if data.at_top() {
            stash.unpark_all(parked.release_info(settled), |key, joined| stage.send_now(caps, [(key, joined)], &mut give));
        }
        // Last, so every emission above minted from the pre-downgrade set.
        // With both inputs drained the owed set is empty and the capability set
        // empties itself.
        match place {
            Place::Off { parked_at } => {
                parked.parked_time_points(stash.alphas(), parked_at);
                let held = caps.iter().filter_map(|c| c.time().bounds());
                relational_owed(data, high.eos(), parked_at, held, owed);
                owed.downgrade(caps);
                #[cfg(any(test, debug_assertions, feature = "checks"))]
                check_parked_held(caps, stash.alphas().values().map(|entry| entry.alpha()), "an anti-join");
            }
            Place::On { cycle, named, published } => {
                let time = time.expect("an anti-join on the cycle reads the time input");
                // The settled stretches are still those of both inputs: a time
                // point is settled for an anti-join only when settled on both,
                // so dropping the feedback input from the view enlarges the
                // settled set and over-claims (measured: one verdict lost
                // against the oracle).
                //
                // What is added is an honest end-of-input signal. An off-cycle
                // operand is non-circular: once it drains no further alpha can
                // arrive and no further verdict is possible, whatever the loop
                // edge still claims. The loop edge cannot serve, because its
                // floor includes this operator's own published capability
                // reflected back through `connect_loop` and raised by the
                // guards on the loop: publish `open(c)`, receive `open(c+1)`.
                // That ratchet needs no message -- 2.9M SETTLED lines on a
                // 24-tp trace while every verdict stayed complete and correct.
                let ports = [alpha, beta];
                cycle.reread(Frontiers { time, data: &ports }, *published);
                // What lies on a feedback input below the own capability
                // coming back is still to come there, bounded or open: a round,
                // a live stretch, another operator's capability or claim
                // (`CycleInputs::loop_busy`). Parked alphas are what no
                // frontier describes, so they gate teardown too. Only the
                // ALPHA side can be concluded from: draining the negated side
                // says nothing about termination when the loop feeds alpha,
                // because more alphas keep arriving and each may still emit
                // (measured: reverse delivery lost 30 verdicts that way). So
                // the emitting side must be off-cycle and drained. That, with
                // nothing parked, is what makes emptying the owed set sound.
                //
                // Quiescence is the fast path. It does not fire when the loop
                // feeds alpha, and with both operands on the cycle the safe set
                // is empty, so it cannot fire at all; the domain bound closes
                // those two shapes, and needs no input to be drained.
                let quiescent = !cycle.reads_feedback(Port::Alpha)
                    && !cycle.safe_inputs().is_empty()
                    && cycle.safe().floor().is_none()
                    && !cycle.loop_busy()
                    && !stash.alphas().values().any(|entry| entry.alpha().lowest_stashed_tp().is_some());
                let ceiling = time_domain_ceiling(time, || named.highest());
                downgrade_letpast_relational(
                    caps,
                    owed,
                    data,
                    high.eos(),
                    stash.alphas().values().map(|entry| entry.alpha()),
                    ceiling,
                    data.drained() || quiescent,
                );
            }
        }
    }
}
