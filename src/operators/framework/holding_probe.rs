//! `HoldingProbe`: the sink of a join or an anti-join with a past formula
//! whose family the other operand's facts ask (`Sink::asks`), at their own
//! time points, whether the formula holds there for their valuation:
//! - `B AND ((NOT A) SINCE C)`, NOT SINCE's family asked by B's facts
//!   (`PastOperators::neg_since_join`);
//! - `A AND NOT ONCE_I B`, ONCE's family asked by A's facts
//!   (`PastOperators::once_join`).
//!
//! The asker's facts come on the sink's own input (`TemporalOp::on_probe`) and
//! wait at their time point. A question at t is let go once three things
//! hold: t is final for the family (`FinalRule`: by the prefix of the
//! family's inputs and the time input, or, for a bounded ONCE over a covering
//! operand, by the erosion above a live time point); t is settled on the
//! asker, so every question at t is in; and the family's answer is known
//! (`Family::holds` gives `Some`). The family answers each off its records:
//! where t is final no fact still to come can change the answer. The join
//! keeps a question where the formula holds, the anti-join where it does not
//! (`Keep`). A question the family cannot answer yet (a timestamp it reads is
//! missing, out of the timestamp contract only) waits, and is asked again at
//! the next step. Once every input has drained, the questions left go without
//! an answer: a time point that never got its timestamp gives no verdict.
//!
//! The sink keeps no membership of its own: the family tells it nothing.
//! Below what the sink released (`released`) every question is answered and
//! the family's inputs are settled, so the family may forget what only such
//! questions read: NOT SINCE prunes its records below it, and an asked ONCE's
//! due windows count only that as settled (`TemporalOp::visit`).
//!
//! Each answered time point goes out as its own batch, stamped there
//! (`TailProgress::per_point`); the progress keeps owed everything from the
//! released bound on (`pending_floor`).

use std::collections::BTreeMap;
use std::ops::Range;

use timely::progress::frontier::AntichainRef;

use super::final_rule::{FinalRule, PendingWindow};
use super::{Clocks, Sink};
use crate::core::projection::Projection;
use crate::core::run::Run;
use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::progress::output::OutputStage;
use crate::progress::settled::{SettledView, TimedView};
use crate::types::{TDataTime, TransmissionRange, Valuation};

/// Which of the asker's facts the join keeps.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Keep {
    /// Those where the asked formula holds (a join).
    Holding,
    /// Those where it does not (an anti-join): (v, i) of the asker with
    /// (proj v, i) not in the asked formula.
    NotHolding,
}

pub(crate) struct HoldingProbe {
    /// The asked formula's valuation a fact of the asker asks about.
    asked_in_asker: Projection,
    /// The output's columns off the asker's, `None` where they are the
    /// asker's.
    out_in_asker: Option<Projection>,
    keep: Keep,
    /// When the family's answer at a time point is final.
    rule: FinalRule,
    /// The asker's settled set, reread from its frontier.
    asker: SettledView,
    /// The asker's facts by time point, until a step lets them go.
    waiting: BTreeMap<usize, Vec<Valuation>>,
    /// The facts the last step let go, until they are answered.
    asking: Vec<(usize, Vec<Valuation>)>,
    /// Every question below it is answered, and the family's inputs are
    /// settled below it. It never decreases.
    released: usize,
    /// Every input has drained: the questions left go without an answer.
    closed: bool,
    /// Closed, and every question answered or gone.
    done: bool,
}

impl HoldingProbe {
    pub(crate) fn new(asked_in_asker: Projection, out_in_asker: Option<Projection>, keep: Keep, window: PendingWindow) -> Self {
        HoldingProbe {
            asked_in_asker,
            out_in_asker,
            keep,
            rule: FinalRule::new(window),
            asker: SettledView::new(),
            waiting: BTreeMap::new(),
            asking: Vec::new(),
            released: 0,
            closed: false,
            done: false,
        }
    }
}

/// The questions of `waiting` at the time points of `run` that are settled on
/// the asker (`asker`), from `from` on, move to `asking`.
fn take(
    run: Run,
    from: usize,
    asker: &SettledView,
    waiting: &mut BTreeMap<usize, Vec<Valuation>>,
    asking: &mut Vec<(usize, Vec<Valuation>)>,
) {
    let lo = run.lo.max(from);
    let to = run.hi.saturating_add(1).min(asker.tail().unwrap_or(usize::MAX));
    if lo >= to || waiting.is_empty() {
        return;
    }
    for gap in asker.live_stretches().gaps_in(lo, to) {
        while let Some(tp) = waiting.range(gap.lo..=gap.hi).next().map(|(tp, _)| *tp) {
            let tuples = waiting.remove(&tp).expect("a waiting time point");
            asking.push((tp, tuples));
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

    fn bound_probe(&mut self, frontier: AntichainRef<'_, TDataTime>) {
        self.asker.reread([frontier]);
    }

    /// One step: the questions at the time points the rule finds final and
    /// the asker has settled are let go (module doc).
    fn release(
        &mut self,
        _stage: &mut OutputStage,
        obs: &mut ObservationSequence,
        _time: AntichainRef<'_, TDataTime>,
        view: &TimedView,
        clocks: &Clocks,
    ) {
        if self.done {
            return;
        }
        self.closed = view.drained() && self.asker.drained();
        let HoldingProbe { rule, asker, waiting, asking, released, .. } = self;
        let from = *released;
        rule.step(obs, view, clocks, |run| take(run, from, asker, waiting, asking));
        if let Some(end) = rule.prefix_end().filter(|end| *end >= from) {
            take(Run::new(from, end), from, asker, waiting, asking);
        }
    }

    fn asks(&self) -> bool {
        true
    }

    /// The questions let go are answered; one the family cannot answer yet
    /// waits again, unless every input has drained. Then the released bound
    /// moves up to the first question still waiting, the asker's floor and
    /// the end of the rule's prefix, whichever is lowest.
    fn answer(&mut self, stage: &mut OutputStage, holds: &mut dyn FnMut(&Valuation, usize) -> Option<bool>) {
        let keep_holding = self.keep == Keep::Holding;
        for (tp, mut tuples) in std::mem::take(&mut self.asking) {
            tuples.sort_unstable();
            tuples.dedup();
            let mut open = Vec::new();
            for tuple in tuples {
                match holds(&self.asked_in_asker.gather(&tuple), tp) {
                    Some(h) if h == keep_holding => {
                        let out = match &self.out_in_asker {
                            Some(projection) => projection.gather(&tuple),
                            None => tuple,
                        };
                        stage.push_ranges(out, vec![tp..tp + 1]);
                    }
                    Some(_) => {}
                    None => open.push(tuple),
                }
            }
            if !open.is_empty() && !self.closed {
                self.waiting.entry(tp).or_default().extend(open);
            }
        }
        if self.closed {
            self.waiting.clear();
            self.done = true;
            self.released = usize::MAX;
            return;
        }
        let prefix = self.rule.prefix_end().map_or(0, |end| end.saturating_add(1));
        let released = [self.waiting.keys().next().copied(), self.asker.floor(), Some(prefix)].into_iter().flatten().min();
        let released = released.expect("the prefix bounds the release");
        #[cfg(any(test, debug_assertions, feature = "checks"))]
        assert!(released >= self.released, "the released bound came down from {} to {released}", self.released);
        self.released = released;
    }

    /// Every question still to be answered lies at or above the released
    /// bound.
    fn pending_floor(&self) -> Option<usize> {
        (!self.done).then_some(self.released)
    }
}

#[cfg(test)]
mod tests {
    use super::{HoldingProbe, Keep};
    use crate::core::projection::{OutOfRange, Projection};
    use crate::core::run::Run;
    use crate::operators::data_structures::observation_sequence::{ObservationSequence, TimeSeq};
    use crate::operators::framework::final_rule::{Erosion, PendingWindow};
    use crate::operators::framework::{Clocks, Sink};
    use crate::operators::past_temporal::past_operators::resolved_ts;
    use crate::operators::test_infrastructure::test_seeds;
    use crate::parser::formula_syntax_tree::Constant::Int;
    use crate::progress::output::OutputStage;
    use crate::progress::settled::{SettledView, TimedView};
    use crate::types::{TDataTime, TransmissionRange};
    use std::collections::BTreeSet;
    use timely::progress::Antichain;

    fn rng_of(seed: u64) -> impl FnMut(usize) -> usize {
        let mut x = seed | 1;
        move |m: usize| {
            x = x.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
            ((x >> 33) as usize) % m
        }
    }

    /// An input's live set over `0..n`, with everything from `n` on live
    /// until it drains: its frontier spells each live run below `n` as a
    /// bounded element and the rest as an open tail.
    struct Live {
        live: Vec<bool>,
        drained: bool,
    }

    impl Live {
        fn new(n: usize) -> Live {
            Live { live: vec![true; n], drained: false }
        }

        /// Settles a random prefix and some random time points: the live set
        /// only shrinks, as a frontier only advances.
        fn advance(&mut self, rng: &mut impl FnMut(usize) -> usize) {
            let n = self.live.len();
            let prefix = rng(4);
            let floor = self.live.iter().position(|l| *l).unwrap_or(n);
            for tp in floor..(floor + prefix).min(n) {
                self.live[tp] = false;
            }
            for _ in 0..rng(4) {
                self.live[rng(n)] = false;
            }
        }

        fn frontier(&self) -> Antichain<TDataTime> {
            let mut f = Antichain::new();
            if self.drained {
                return f;
            }
            let n = self.live.len();
            let mut tp = 0;
            while tp < n {
                if !self.live[tp] {
                    tp += 1;
                    continue;
                }
                let end = self.live[tp..].iter().position(|l| !l).map_or(n, |k| tp + k);
                if end == n {
                    f.insert(TDataTime::open(tp));
                    return f;
                }
                f.insert(TDataTime::covering(tp, end - 1));
                tp = end;
            }
            f.insert(TDataTime::open(n));
            f
        }
    }

    fn probe(keep: Keep, window: PendingWindow) -> HoldingProbe {
        HoldingProbe::new(Projection::new(vec![0], 1, OutOfRange::Panic), None, keep, window)
    }

    fn question(sink: &mut HoldingProbe, x: i64, tp: usize) {
        sink.put_probe(vec![Int(x)], vec![TransmissionRange::Single(tp)]);
    }

    /// Every output staged, as (x, tp).
    fn staged(stage: &mut OutputStage) -> BTreeSet<(i64, usize)> {
        stage
            .drain()
            .flat_map(|(tuple, ranges)| {
                let Int(x) = tuple[0] else { panic!("an Int") };
                ranges.into_iter().flat_map(|r| r.points().collect::<Vec<_>>()).map(move |tp| (x, tp))
            })
            .collect()
    }

    /// The questions a step lets go are exactly those at the time points the
    /// rule finds final (its prefix, and with an erosion its part of each
    /// settled stretch) that the asker has settled: on random live sets of
    /// the time input, the family's input and the asker that only shrink,
    /// questions only at time points live on the asker, and random windows,
    /// every question answered at once. The released bound never comes down
    /// and never passes a question still open.
    #[test]
    fn it_lets_go_what_the_rule_and_the_asker_settle() {
        let seeds = test_seeds!();
        let mut rng = rng_of(seeds.base());
        let n = 24;
        for _ in 0..300 {
            let b = rng(5);
            let erosion = (rng(2) == 0).then_some(Erosion::Past { b, anchor: resolved_ts });
            let own_timestamp = rng(2) == 0;
            let window = PendingWindow::Past { erosion, own_timestamp };
            let mut sink = probe(Keep::NotHolding, window);
            let mut oracle = crate::operators::framework::final_rule::FinalRule::new(window);
            let mut obs = ObservationSequence::init();
            let mut clocks = Clocks::default();
            let mut ts = 0;
            for tp in 0..n {
                ts += rng(3);
                obs.insert(tp, ts);
                clocks.time.name(tp);
            }
            let (mut time, mut data, mut asker) = (Live::new(n), Live::new(n), Live::new(n));
            let mut asked: BTreeSet<(i64, usize)> = BTreeSet::new();
            let mut answered: BTreeSet<(i64, usize)> = BTreeSet::new();
            let mut released = 0;
            for step in 0..14 {
                for _ in 0..rng(4) {
                    let tp = rng(n);
                    if asker.live[tp] {
                        let x = rng(3) as i64;
                        question(&mut sink, x, tp);
                        asked.insert((x, tp));
                    }
                }
                for input in [&mut time, &mut data, &mut asker] {
                    input.advance(&mut rng);
                    input.drained |= step == 13;
                }
                let (time_f, data_f, asker_f) = (time.frontier(), data.frontier(), asker.frontier());
                let view = TimedView::read(&[time_f.borrow(), data_f.borrow()]);
                let asker_view = SettledView::read(&[asker_f.borrow()]);
                sink.bound_probe(asker_f.borrow());
                let mut stage = OutputStage::default();
                sink.release(&mut stage, &mut obs, time_f.borrow(), &view, &clocks);
                // the family's answer: x = 0 holds everywhere, the others nowhere
                sink.answer(&mut stage, &mut |tuple, _| Some(tuple[0] == Int(0)));
                let out = staged(&mut stage);
                let mut finals: Vec<Run> = Vec::new();
                oracle.step(&mut obs, &view, &clocks, |run| finals.push(run));
                if let Some(end) = oracle.prefix_end() {
                    finals.push(Run::new(0, end));
                }
                let cut = asker_view.cut(usize::MAX);
                let let_go: BTreeSet<(i64, usize)> = asked
                    .difference(&answered)
                    .filter(|(_, tp)| finals.iter().any(|r| r.contains(*tp)) && cut.is_settled(*tp))
                    .copied()
                    .collect();
                let expected: BTreeSet<(i64, usize)> = let_go.iter().filter(|(x, _)| *x != 0).copied().collect();
                assert_eq!(out, expected, "step {step}: what goes out");
                answered.extend(let_go);
                if step == 13 {
                    assert_eq!(sink.pending_floor(), None, "done once every input drained");
                    break;
                }
                assert!(sink.released() >= released, "the released bound came down");
                released = sink.released();
                if let Some(first) = asked.difference(&answered).map(|(_, tp)| *tp).min() {
                    assert!(released <= first, "step {step}: released {released} passes the open question at {first}");
                }
            }
        }
    }

    /// The join keeps the questions where the formula holds, the anti-join
    /// those where it does not.
    #[test]
    fn the_anti_join_keeps_what_does_not_hold() {
        for keep in [Keep::Holding, Keep::NotHolding] {
            let mut sink = probe(keep, PendingWindow::Past { erosion: None, own_timestamp: false });
            let mut obs = ObservationSequence::init();
            let mut clocks = Clocks::default();
            for tp in 0..4 {
                obs.insert(tp, tp);
                clocks.time.name(tp);
            }
            question(&mut sink, 1, 1);
            question(&mut sink, 2, 1);
            let settled = Antichain::from_elem(TDataTime::open(3));
            let view = TimedView::read(&[settled.borrow(), settled.borrow()]);
            sink.bound_probe(settled.borrow());
            let mut stage = OutputStage::default();
            sink.release(&mut stage, &mut obs, settled.borrow(), &view, &clocks);
            sink.answer(&mut stage, &mut |tuple, _| Some(tuple[0] == Int(1)));
            let expected = if keep == Keep::Holding { (1, 1) } else { (2, 1) };
            assert_eq!(staged(&mut stage), BTreeSet::from([expected]), "{keep:?}");
            assert_eq!(sink.released(), 3);
        }
    }

    /// A question the family cannot answer yet waits at its time point and
    /// holds the released bound there; it is asked again at the next step,
    /// and answered once the family can.
    #[test]
    fn an_open_answer_waits_and_holds_released() {
        let mut sink = probe(Keep::NotHolding, PendingWindow::Past { erosion: None, own_timestamp: false });
        let mut obs = ObservationSequence::init();
        let mut clocks = Clocks::default();
        for tp in 0..6 {
            obs.insert(tp, tp);
            clocks.time.name(tp);
        }
        question(&mut sink, 1, 2);
        question(&mut sink, 2, 3);
        let steps: [(Option<usize>, bool, &[(i64, usize)]); 3] = [(Some(5), true, &[(2, 3)]), (Some(6), true, &[]), (None, false, &[(1, 2)])];
        for (frontier, open, expected) in steps {
            let settled = frontier.map_or_else(Antichain::new, |f| Antichain::from_elem(TDataTime::open(f)));
            let view = TimedView::read(&[settled.borrow(), settled.borrow()]);
            sink.bound_probe(settled.borrow());
            let mut stage = OutputStage::default();
            sink.release(&mut stage, &mut obs, settled.borrow(), &view, &clocks);
            let mut asked = Vec::new();
            sink.answer(&mut stage, &mut |tuple, tp| {
                asked.push(tp);
                (!(tuple[0] == Int(1) && open)).then_some(false)
            });
            assert!(asked.contains(&2), "the question at 2 is asked at every step");
            assert_eq!(staged(&mut stage), expected.iter().copied().collect(), "{frontier:?}");
            let floor = frontier.map(|_| 2);
            assert_eq!(sink.pending_floor(), floor, "the open question at 2 holds the bound");
        }
    }

    /// At the end, a question the family leaves open gives nothing, and a
    /// question at a time point the rule never found final is dropped.
    #[test]
    fn at_the_end_the_unanswerable_give_nothing() {
        let mut sink = probe(Keep::NotHolding, PendingWindow::Past { erosion: None, own_timestamp: true });
        let mut obs = ObservationSequence::init();
        let mut clocks = Clocks::default();
        // tp 2 never gets its timestamp; tp 4 is the last one named
        for tp in [0, 1, 3, 4] {
            obs.insert(tp, tp);
        }
        clocks.time.name(4);
        question(&mut sink, 1, 2);
        question(&mut sink, 2, 6);
        question(&mut sink, 3, 1);
        let drained: Antichain<TDataTime> = Antichain::new();
        let view = TimedView::read(&[drained.borrow(), drained.borrow()]);
        sink.bound_probe(drained.borrow());
        let mut stage = OutputStage::default();
        sink.release(&mut stage, &mut obs, drained.borrow(), &view, &clocks);
        sink.answer(&mut stage, &mut |_, tp| (tp != 2).then_some(false));
        assert_eq!(staged(&mut stage), BTreeSet::from([(3, 1)]));
        assert_eq!(sink.pending_floor(), None);
    }

    /// A question waits while the asker is live at its time point, even when
    /// the family's inputs are settled far above it.
    #[test]
    fn a_question_waits_while_the_asker_is_live_at_its_time_point() {
        let mut sink = probe(Keep::NotHolding, PendingWindow::Past { erosion: None, own_timestamp: false });
        let mut obs = ObservationSequence::init();
        let mut clocks = Clocks::default();
        for tp in 0..10 {
            obs.insert(tp, tp);
            clocks.time.name(tp);
        }
        question(&mut sink, 1, 3);
        question(&mut sink, 2, 6);
        let family = Antichain::from_elem(TDataTime::open(10));
        let view = TimedView::read(&[family.borrow(), family.borrow()]);
        let mut asker = Antichain::from_elem(TDataTime::covering(3, 3));
        asker.insert(TDataTime::open(8));
        sink.bound_probe(asker.borrow());
        let mut stage = OutputStage::default();
        sink.release(&mut stage, &mut obs, family.borrow(), &view, &clocks);
        sink.answer(&mut stage, &mut |_, _| Some(false));
        assert_eq!(staged(&mut stage), BTreeSet::from([(2, 6)]), "6 is settled on the asker, 3 is not");
        assert_eq!(sink.released(), 3);
    }

    /// An input at `{Top}` alone holds the questions: the rule reads it as
    /// blocked, not as closed.
    #[test]
    fn a_top_only_input_holds_the_questions() {
        let mut sink = probe(Keep::NotHolding, PendingWindow::Past { erosion: None, own_timestamp: false });
        let mut obs = ObservationSequence::init();
        let mut clocks = Clocks::default();
        obs.insert(0, 0);
        clocks.time.name(0);
        question(&mut sink, 1, 0);
        let top = Antichain::from_elem(TDataTime::Top);
        let view = TimedView::read(&[top.borrow(), top.borrow()]);
        let drained: Antichain<TDataTime> = Antichain::new();
        sink.bound_probe(drained.borrow());
        let mut stage = OutputStage::default();
        sink.release(&mut stage, &mut obs, top.borrow(), &view, &clocks);
        sink.answer(&mut stage, &mut |_, _| Some(false));
        assert!(staged(&mut stage).is_empty());
        assert_eq!(sink.pending_floor(), Some(0));
    }
}
