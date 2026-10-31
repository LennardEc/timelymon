//! The owed set of the off-cycle relational operators once both input tails
//! are gone while islands remain (`relational_owed`).
//!
//! Without a tail the open owed element is the `eos` fallback (highest
//! delivered stamp or emitted time-point + 1), which can lie below the open
//! capability already held. Folding the remaining islands into it let
//! `OwedSet::downgrade` clip the fold to that open capability and drop the
//! bounded capabilities the islands were held under. The operator's later
//! emission at such an island then went through the waiver: relabelled
//! upward, its stamp no longer covering its payload, and a consumer behind an
//! exchange could clean the time-point before it arrived (duplicate verdicts
//! at four workers).
//!
//! Every test here checks the invariant the waiver breaks: each output batch
//! is stamped by a time that covers every time-point in its payload. The
//! deterministic tests drive exactly the transition; the randomized one
//! drives random island schedules through both anti-joins and the cross
//! product and also checks the verdict set against a direct evaluation.
#[cfg(test)]
mod owed_islands_test {
    use crate::operators::relational::relational_operators::RelationalOperators;
    use crate::parser::formula_syntax_tree::Constant::Int;
    use crate::types::TDataTime::TimePoint;
    use crate::types::TransmissionRange::Single;
    use crate::types::{
        default_options, flatten_transmission_ranges, TDataTime, TransmissionType, Valuation,
    };
    use std::collections::{BTreeMap, BTreeSet};
    use timely::dataflow::operators::capture::Event;
    use timely::dataflow::operators::vec::UnorderedInput;
    use timely::dataflow::operators::Capture;

    #[derive(Clone, Copy, Debug)]
    enum Op {
        /// `anti_join`, attributes (x, y) on both sides: the paired store
        AntiJoinEqual,
        /// `anti_join`, lhs (x, y), rhs (x): the rhs tuples' first value
        AntiJoin,
        /// `cross_product`, lhs (a, b), rhs (c, d)
        CrossProduct,
    }

    type Batch = (TDataTime, Vec<TransmissionType>);

    /// One input's schedule: per time-point the tuples it carries, and the
    /// time-points it keeps live as islands after its open tail has gone
    /// (their tuples are sent just before the island is released).
    #[derive(Clone, Debug, Default)]
    struct Side {
        data: BTreeMap<usize, Vec<Valuation>>,
        late: Vec<usize>,
    }

    /// Feeds `lhs` and `rhs` through `op` at one worker and returns every
    /// output batch with its stamp.
    ///
    /// Phase 1 walks time-points `0..horizon`: each input sends its tuples at
    /// a time-point it does not keep late, keeps a `TimePoint` capability on
    /// each late one, and raises its tail. Phase 2 drops the tails, `lhs`
    /// first or both at once. Phase 3 releases the islands in `release`
    /// order, sending their tuples first. `steps` gives the number of worker
    /// steps after each action, cycled.
    fn run(
        op: Op,
        covering: bool,
        lhs: &Side,
        rhs: &Side,
        horizon: usize,
        release: &[(bool, usize)],
        tails_together: bool,
        steps: &[usize],
    ) -> Vec<Batch> {
        let (send, recv) = std::sync::mpsc::channel();
        let send = std::sync::Arc::new(std::sync::Mutex::new(send));
        let lhs = lhs.clone();
        let mut rhs = rhs.clone();
        if let Op::AntiJoin = op {
            // the negated side binds x only
            for tuples in rhs.data.values_mut() {
                for t in tuples.iter_mut() {
                    t.truncate(1);
                }
                tuples.dedup();
            }
        }
        let release = release.to_vec();
        let steps = steps.to_vec();
        timely::execute(crate::progress::timely_config(1), move |worker| {
            let send = send.lock().unwrap().clone();
            let ((mut lhs_in, lhs_cap), (mut rhs_in, rhs_cap)) =
                worker.dataflow::<TDataTime, _, _>(|scope| {
                    let (lhs_in, lhs_stream) = scope.new_unordered_input::<TransmissionType>();
                    let (rhs_in, rhs_stream) = scope.new_unordered_input::<TransmissionType>();
                    let mut options = default_options();
                    options.set_rhs_is_covering(covering);
                    let xy: Vec<String> = vec!["x".into(), "y".into()];
                    let output = match op {
                        Op::AntiJoinEqual => {
                            lhs_stream.anti_join(rhs_stream, &xy, &xy, options).1
                        }
                        Op::AntiJoin => {
                            lhs_stream
                                .anti_join(rhs_stream, &xy, &vec!["x".into()], options)
                                .1
                        }
                        Op::CrossProduct => {
                            lhs_stream
                                .cross_product(
                                    rhs_stream,
                                    &xy,
                                    &vec!["c".into(), "d".into()],
                                )
                                .1
                        }
                    };
                    output.capture_into(send);
                    (lhs_in, rhs_in)
                });
            let mut step_ix = 0usize;
            let mut next_steps = || {
                step_ix += 1;
                steps[(step_ix - 1) % steps.len()]
            };

            let mut lhs_tail = Some(lhs_cap);
            let mut rhs_tail = Some(rhs_cap);
            let mut islands: BTreeMap<(bool, usize), _> = BTreeMap::new();
            for tp in 0..horizon {
                for (is_lhs, side) in [(true, &lhs), (false, &rhs)] {
                    let (input, tail) = if is_lhs {
                        (&mut lhs_in, &mut lhs_tail)
                    } else {
                        (&mut rhs_in, &mut rhs_tail)
                    };
                    let cap = tail.as_ref().unwrap();
                    if side.late.contains(&tp) {
                        islands.insert((is_lhs, tp), cap.delayed(&TimePoint(tp)));
                    } else if let Some(tuples) = side.data.get(&tp) {
                        let at = cap.delayed(&TimePoint(tp));
                        let mut session = input.activate();
                        let mut session = session.session(&at);
                        for t in tuples {
                            session.give((t.clone(), vec![Single(tp)]));
                        }
                    }
                    let next = cap.delayed(&TDataTime::open(tp + 1));
                    *tail = Some(next);
                }
                for _ in 0..next_steps() {
                    worker.step();
                }
            }

            drop(lhs_tail.take());
            if !tails_together {
                for _ in 0..next_steps() {
                    worker.step();
                }
            }
            drop(rhs_tail.take());
            for _ in 0..next_steps() {
                worker.step();
            }

            for key in release.iter() {
                let Some(cap) = islands.remove(key) else { continue };
                let (is_lhs, tp) = *key;
                let (input, side) = if is_lhs { (&mut lhs_in, &lhs) } else { (&mut rhs_in, &rhs) };
                if let Some(tuples) = side.data.get(&tp) {
                    let mut session = input.activate();
                    let mut session = session.session(&cap);
                    for t in tuples {
                        session.give((t.clone(), vec![Single(tp)]));
                    }
                }
                drop(cap);
                for _ in 0..next_steps() {
                    worker.step();
                }
            }
            drop(islands);
            for _ in 0..4 {
                worker.step();
            }
        })
        .unwrap();

        recv.into_iter()
            .filter_map(|event| match event {
                Event::Messages(time, data) => Some((time, data)),
                _ => None,
            })
            .collect()
    }

    /// Every batch's stamp covers every time-point of its payload, i.e. no
    /// emission went through the waiver.
    fn assert_stamps_cover(batches: &[Batch], ctx: &str) {
        for (time, data) in batches {
            for (val, ranges) in data {
                for tp in flatten_transmission_ranges(ranges.clone()) {
                    assert!(
                        time.covers(tp),
                        "{ctx}: {val:?} at tp {tp} was stamped {time:?}, which does not cover \
                         it (relabelled: no capability held the time-point)"
                    );
                }
            }
        }
    }

    fn verdicts(batches: &[Batch]) -> BTreeSet<(usize, Valuation)> {
        let mut out = BTreeSet::new();
        for (_, data) in batches {
            for (val, ranges) in data {
                for tp in flatten_transmission_ranges(ranges.clone()) {
                    out.insert((tp, val.clone()));
                }
            }
        }
        out
    }

    /// The direct evaluation of `op` per time-point.
    fn expected(op: Op, lhs: &Side, rhs: &Side) -> BTreeSet<(usize, Valuation)> {
        let mut out = BTreeSet::new();
        for (tp, alphas) in lhs.data.iter() {
            let betas = rhs.data.get(tp).cloned().unwrap_or_default();
            for a in alphas {
                match op {
                    Op::AntiJoinEqual => {
                        if !betas.contains(a) {
                            out.insert((*tp, a.clone()));
                        }
                    }
                    Op::AntiJoin => {
                        if !betas.iter().any(|b| b[0] == a[0]) {
                            out.insert((*tp, a.clone()));
                        }
                    }
                    Op::CrossProduct => {
                        for b in betas.iter() {
                            let mut t = a.clone();
                            t.extend(b.iter().cloned());
                            out.insert((*tp, t));
                        }
                    }
                }
            }
        }
        out
    }

    /// The transition itself, deterministic. An alpha (cross product: the
    /// lhs partner) arrives at 3 while the rhs holds 3 as an island; both
    /// tails then go with nothing delivered yet, so `eos` is 0 and the owed
    /// fold is `open(0)` against held `{3, open(6)}`. Before the fix the clip
    /// kept `open(6)` alone, and when the rhs island settled the verdict at 3
    /// was relabelled to `TimePoint(6)`.
    #[test]
    fn island_left_when_both_tails_close_keeps_its_claim() {
        let alpha: Valuation = vec![Int(1), Int(1)];
        for (op, rhs_tuple) in [
            (Op::AntiJoinEqual, None),
            (Op::AntiJoin, None),
            (Op::CrossProduct, Some(vec![Int(2), Int(2)])),
        ] {
            for covering in [true, false] {
                let lhs = Side { data: BTreeMap::from([(3, vec![alpha.clone()])]), late: vec![] };
                let rhs = Side {
                    data: rhs_tuple.iter().map(|t| (3, vec![t.clone()])).collect(),
                    late: vec![3],
                };
                let batches = run(op, covering, &lhs, &rhs, 6, &[(false, 3)], true, &[8]);
                let ctx = format!("{op:?} covering={covering}");
                assert_stamps_cover(&batches, &ctx);
                assert_eq!(verdicts(&batches), expected(op, &lhs, &rhs), "{ctx}");
                assert!(!batches.is_empty(), "{ctx}: vacuous, no verdict emitted");
            }
        }
    }

    /// The t11_rand shape: islands below and above the last tail, an `eos`
    /// below all of them, and the islands released one by one, lowest
    /// first, each with data.
    #[test]
    fn islands_on_both_inputs_keep_their_claims_while_released() {
        let a = |x: i64| vec![Int(x), Int(x)];
        let lhs = Side {
            data: BTreeMap::from([(1, vec![a(1)]), (4, vec![a(4)]), (6, vec![a(6)]), (7, vec![a(7)])]),
            late: vec![6, 7],
        };
        let rhs = Side {
            data: BTreeMap::from([(3, vec![a(9)]), (4, vec![a(8)]), (7, vec![a(7)])]),
            late: vec![3, 4, 7],
        };
        let release = [(false, 3), (false, 4), (true, 6), (true, 7), (false, 7)];
        for op in [Op::AntiJoinEqual, Op::AntiJoin, Op::CrossProduct] {
            for covering in [true, false] {
                let batches = run(op, covering, &lhs, &rhs, 8, &release, true, &[3]);
                let ctx = format!("{op:?} covering={covering}");
                assert_stamps_cover(&batches, &ctx);
                assert_eq!(verdicts(&batches), expected(op, &lhs, &rhs), "{ctx}");
            }
        }
    }

    /// The prefix release of a negated side that is not covering holds an
    /// alpha until the negated side's floor passes it. Here the alpha at 3
    /// waits behind time point 2, which the rhs holds live while both inputs
    /// settle 3, and goes out once the rhs settles 2. The owed set keeps 3
    /// until then: it gave 3 up with the inputs, and the verdict at 3 went
    /// out relabelled to the open floor. The release against the settled set
    /// answers the alpha at once.
    #[test]
    fn a_parked_alpha_keeps_its_claim_until_it_is_released() {
        let lhs = Side { data: BTreeMap::from([(3, vec![vec![Int(1), Int(0)]])]), late: vec![] };
        let rhs = Side { data: BTreeMap::new(), late: vec![2] };
        for op in [Op::AntiJoinEqual, Op::AntiJoin] {
            for covering in [false, true] {
                let batches = run(op, covering, &lhs, &rhs, 6, &[(false, 2)], true, &[1]);
                let ctx = format!("{op:?} covering={covering}");
                assert_stamps_cover(&batches, &ctx);
                assert_eq!(verdicts(&batches), expected(op, &lhs, &rhs), "{ctx}");
                assert!(!batches.is_empty(), "{ctx}: vacuous, no verdict emitted");
            }
        }
    }

    /// xorshift64*: deterministic, no seed from the environment.
    struct Rng(u64);
    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 >> 12;
            self.0 ^= self.0 << 25;
            self.0 ^= self.0 >> 27;
            self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
        }
        fn below(&mut self, n: u64) -> u64 {
            self.next() % n
        }
    }

    /// Random island schedules through all three operators, both anti-join
    /// release modes. Islands are drawn mostly from the top time-points, where `eos`
    /// lies below them; data is sparse, values from a small domain so that
    /// anti-join betas hit. Stamps must cover payloads, in the prefix release
    /// of a negated side that is not covering as in the release against the
    /// settled set, and the verdict set must equal the direct evaluation.
    #[test]
    fn random_island_schedules_never_relabel() {
        let mut rng = Rng(0x7469_6d65_6c79_6d6f);
        for case in 0..240u32 {
            let horizon = 4 + rng.below(6) as usize;
            let mut sides = [Side::default(), Side::default()];
            for side in sides.iter_mut() {
                for tp in 0..horizon {
                    if rng.below(3) == 0 {
                        continue;
                    }
                    let n = 1 + rng.below(2);
                    let mut tuples: Vec<Valuation> = (0..n)
                        .map(|_| vec![Int(rng.below(2) as i64), Int(rng.below(2) as i64)])
                        .collect();
                    tuples.sort();
                    tuples.dedup();
                    side.data.insert(tp, tuples);
                }
                for tp in 0..horizon {
                    let near_top = tp + 3 >= horizon;
                    if rng.below(if near_top { 2 } else { 6 }) == 0 {
                        side.late.push(tp);
                    }
                }
            }
            let [lhs, rhs] = sides;
            let mut release: Vec<(bool, usize)> = lhs
                .late
                .iter()
                .map(|t| (true, *t))
                .chain(rhs.late.iter().map(|t| (false, *t)))
                .collect();
            for i in (1..release.len()).rev() {
                release.swap(i, rng.below(i as u64 + 1) as usize);
            }
            let tails_together = rng.below(2) == 0;
            let steps: Vec<usize> = (0..5).map(|_| 1 + rng.below(3) as usize).collect();
            for (op, covering) in [
                (Op::AntiJoinEqual, true),
                (Op::AntiJoinEqual, false),
                (Op::AntiJoin, true),
                (Op::AntiJoin, false),
                (Op::CrossProduct, true),
            ] {
                let batches =
                    run(op, covering, &lhs, &rhs, horizon, &release, tails_together, &steps);
                let ctx = format!(
                    "case {case} {op:?} covering={covering} lhs={lhs:?} rhs={rhs:?} \
                     release={release:?} tails_together={tails_together} steps={steps:?}"
                );
                assert_stamps_cover(&batches, &ctx);
                assert_eq!(verdicts(&batches), expected(op, &lhs, &rhs), "{ctx}");
            }
        }
    }
}
