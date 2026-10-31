use crate::parser::formula_syntax_tree::Arg;
use crate::types::Intervals;
use crate::types::Intervals::{Interval, Literal};
use crate::types::{TDataTime, Valuation};

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[allow(unused)]
pub enum StreamData {
    D(usize, Vec<i32>),
    M(usize, bool),
}
#[allow(unused)]
pub const NUM_WORKERS: usize = 2;
#[allow(unused)]
pub const NUMBER_OF_ROUNDS: usize = 100;

#[allow(unused)]
pub fn print_output_result(res: Vec<(usize, Vec<Arg>)>) {
    println!("Output: ");
    for (tp, rs) in res.clone() {
        print!("TP: {}  ", tp);
        print_rec(rs.clone());
    }
    println!();
}

#[allow(unused)]
pub fn print_rec(rec: Vec<Arg>) {
    for r in rec.clone() {
        print!("{}  ", r);
    }
    println!()
}

#[allow(unused)]
pub fn record_eq(rec1: Vec<Arg>, rec2: Vec<Arg>) -> bool {
    if rec1.len() != rec2.len() {
        return false;
    }
    for i in 0..rec1.len() {
        if rec1[i] != rec2[i] {
            return false;
        }
    }
    return true;
}

#[allow(unused)]
pub fn ts_vec_eq(
    res: Vec<(usize, usize, Vec<Arg>)>,
    expected: Vec<(usize, usize, Vec<Arg>)>,
) -> bool {
    if res.len() != expected.len() {
        return false;
    }

    for i in 0..res.len() {
        if res[i].0 != res[i].0 {
            return false;
        }
        if res[i].1 != res[i].1 {
            return false;
        }
        if !record_eq(res[i].2.clone(), res[i].2.clone()) {
            return false;
        }
    }
    return true;
}

#[allow(unused)]
pub fn sort_operator_result(res: &mut Vec<(TDataTime, Vec<Valuation>)>) {
    res.sort();
    for (_ts, tuples) in res.iter_mut() {
        tuples.sort();
    }
}

#[allow(unused)]
pub fn print_operator_result(res: &Vec<(usize, Vec<Valuation>)>) {
    res.iter().for_each(|(time, tuples)| {
        println!("Tp {}: ", time.to_string());
        for tuple in tuples {
            tuple.into_iter().for_each(|d| {
                print!(" {}", d.to_string());
            });
            println!();
        }
    });
}

#[allow(unused)]
pub fn print_operator_result_t(res: &Vec<(TDataTime, Vec<Valuation>)>) {
    let mut res = res.clone();
    res.sort();
    res.iter().for_each(|(time, tuples)| {
        println!("Tp {:?}: ", time);
        for tuple in tuples {
            tuple.into_iter().for_each(|d| {
                print!(" {}", d.to_string());
            });
            println!();
        }
    });
}

#[allow(unused)]
pub fn interval_eq(int1: Intervals, int2: Intervals) -> bool {
    let res = match int1 {
        Literal(a) => match int2 {
            Literal(a_) => a == a_,
            Interval(_, _) => false,
        },
        Interval(a, b) => match int2 {
            Literal(_) => false,
            Interval(a_, b_) => a == a_ && b == b_,
        },
    };

    return res;
}

#[allow(unused)]
pub fn interval_vec_eq(vec1: Vec<Intervals>, vec2: Vec<Intervals>) -> bool {
    let l1 = vec1.len();
    let l2 = vec2.len();

    if l1 != l2 {
        return false;
    };

    for i in 0..l1 {
        if !interval_eq(vec1[i].clone(), vec2[i].clone()) {
            return false;
        }
    }

    return true;
}

#[allow(unused)]
pub fn permutations(v: &[usize]) -> Vec<Vec<usize>> {
    if v.len() == 0 {
        vec![]
    } else if v.len() == 1 {
        vec![v.to_vec()]
    } else {
        permutations(&v[1..])
            .iter()
            .map(|p| {
                let mut perms = vec![];
                for i in 0..p.len() + 1 {
                    let mut perm = p.clone();
                    perm.insert(i, v[0]);
                    perms.push(perm);
                }
                perms
            })
            .flatten()
            .collect()
    }
}

/// Deterministic subsample of `permutations(v)` for the order-sweep tests.
///
/// The property sweeps assert verdict-equality regardless of the arrival ORDER
/// of the lhs/rhs feed, by iterating `permutations(vecs)` (720 orders for a
/// 6-element vec) -- and many nest two such loops, i.e. a 720x720 = 518,400
/// cross-product. Each iteration spins up a fresh `timely::execute` runtime for
/// a microsecond feed, so those spin-ups were ~430s of the suite (the rest is
/// under 5s). Sampling ~45 orders per factor keeps ~2000 order PAIRS per sweep:
/// the identity and full-reverse orders always run (corner regression anchors),
/// then a fixed-seed LCG fills the rest deterministically. A bug that fails on
/// a non-rare fraction f of orders is still caught with near-certainty
/// (1-(1-0.01)^2000 ~= 1); the historical order-sensitivity bugs these tests
/// caught all failed on a non-rare fraction. Set TIMELYMON_FULL_SWEEP=1 to
/// restore the exhaustive product for nightly / pre-release re-validation.
pub fn sampled_perms(v: &[usize]) -> Vec<Vec<usize>> {
    const CAP: usize = 45;
    const SEED: u64 = 0x5EED_0FF1_CE_u64;
    let all = permutations(v);
    if std::env::var_os("TIMELYMON_FULL_SWEEP").is_some() || all.len() <= CAP {
        return all;
    }
    let n = v.len();
    let id: Vec<usize> = (0..n).collect();
    let rev: Vec<usize> = (0..n).rev().collect();
    let mut seen: std::collections::HashSet<Vec<usize>> = std::collections::HashSet::new();
    let mut out: Vec<Vec<usize>> = Vec::with_capacity(CAP);
    for anchor in [id, rev] {
        if seen.insert(anchor.clone()) {
            out.push(anchor);
        }
    }
    let mut x = SEED | 1;
    while out.len() < CAP {
        x = x
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        let idx = (x >> 11) as usize % all.len();
        let cand = all[idx].clone();
        if seen.insert(cand.clone()) {
            out.push(cand);
        }
    }
    out
}

use timely::dataflow::operators::vec::unordered_input::UnorderedHandle;

/// The element bound `new_unordered_input` needs.
pub trait TimelyData: Clone + 'static {}
impl<T: Clone + 'static> TimelyData for T {}

/// `new_input` for a partially ordered timestamp.
///
/// Timely's `InputHandle` is gated on `T: TotalOrder`, and `TDataTime` deliberately
/// is not one any more: the handle keeps a single scalar time and advances it,
/// which is exactly the reading the interval order removes. The tests still want
/// that shape, so this rebuilds it on `new_unordered_input`. The handle holds one
/// capability at `Interval(cur, usize::MAX)`, the "cur and everything above is
/// still live" island, and stamps each message at the exact `TimePoint(cur)`.
///
/// So `advance_to(TimePoint(n))` keeps meaning what it meant: settled below `n`,
/// open from `n` on. A test that wants a GAP does not use this; it mints
/// capabilities itself.
#[allow(unused)]
pub struct TestInput<D: TimelyData> {
    handle: UnorderedHandle<TDataTime, D>,
    cap: Option<timely::dataflow::operators::ActivateCapability<TDataTime>>,
    cur: usize,
}

#[allow(unused)]
impl<D: TimelyData> TestInput<D> {
    pub fn advance_to(&mut self, t: TDataTime) {
        match t.bounds() {
            Some((lo, _)) => {
                self.cur = lo;
                self.cap = self
                    .cap
                    .as_ref()
                    .map(|c| c.delayed(&TDataTime::Interval(lo, usize::MAX)));
            }
            // Top: nothing is live any more, which is what closing does.
            None => self.cap = None,
        }
    }

    pub fn send(&mut self, d: D) {
        if let Some(cap) = self.cap.as_ref() {
            let at = cap.delayed(&TDataTime::TimePoint(self.cur));
            self.handle.activate().session(&at).give(d);
        }
    }

    pub fn send_batch(&mut self, batch: &mut Vec<D>) {
        for d in batch.drain(..) {
            self.send(d);
        }
    }

    /// The lowest time-point this input may still produce.
    pub fn tp(&self) -> usize {
        self.cur
    }

    pub fn close(mut self) {
        self.cap = None;
    }
}

/// The drop-in for `scope.new_input::<Vec<D>>()`; note the type argument is the
/// ELEMENT, not the container.
#[allow(unused)]
pub fn new_test_input<'s, D: TimelyData>(
    scope: &timely::dataflow::Scope<'s, TDataTime>,
) -> (
    TestInput<D>,
    timely::dataflow::StreamVec<'s, TDataTime, D>,
) {
    use timely::dataflow::operators::vec::UnorderedInput;
    let ((handle, cap), stream) = scope.new_unordered_input::<D>();
    (
        TestInput {
            handle,
            cap: Some(cap),
            cur: 0,
        },
        stream,
    )
}

/// "Is anything still live strictly below `tp`?", the interval-order replacement
/// for `probe.less_than(input.time())`.
///
/// The scalar idiom asked whether the probe frontier was below a scalar time,
/// which under the interval order answers the wrong question twice over: an
/// island `Interval(cur, MAX)` IS strictly below `TimePoint(cur)` (it is wider),
/// so the old spelling spins forever, and a `TimePoint(k)` for `k < cur` is
/// INCOMPARABLE with the island, so the obvious repair returns false at once and
/// the test reads its output too early. The question the tests actually mean is
/// about coverage, so ask it directly.
#[allow(unused)]
pub fn probe_live_below(
    probe: &timely::dataflow::operators::probe::Handle<TDataTime>,
    tp: usize,
) -> bool {
    probe.with_frontier(|f| f.iter().any(|t| t.bounds().is_some_and(|(lo, _)| lo < tp)))
}

#[cfg(test)]
pub use seeds::{ArrivalOrder, TestSeeds};
#[cfg(test)]
pub(crate) use seeds::test_seeds;

/// Seeded arrival orders for the reorder harnesses.
///
/// A harness takes an `ArrivalOrder` and asks it for the order of its lhs
/// (stream 0) and rhs (stream 1) time points. Shuffled orders come from the
/// test's `TestSeeds`, so every run of `cargo test` feeds the same orders
/// unless `TIMELYMON_TEST_SEED` names another base, and a failing test prints
/// the line that replays it.
#[cfg(test)]
mod seeds {
    use crate::tools::seed::{DerivedSeed, SeedBase};
    use rand::seq::SliceRandom;
    use std::cell::Cell;
    use std::io::Write as _;
    use std::sync::OnceLock;

    /// Names the base seed of a test process: a decimal u64, a `0x`-hex u64, or
    /// `random` (drawn from the clock and printed once to the terminal).
    pub const TEST_SEED_ENV: &str = "TIMELYMON_TEST_SEED";
    /// The base when `TIMELYMON_TEST_SEED` is unset, so a plain `cargo test`
    /// feeds the same orders every time.
    pub const DEFAULT_TEST_SEED: u64 = 0x7E57_5EED_0000_0001;

    /// The base of this test process, resolved once: `TIMELYMON_TEST_SEED`
    /// if set, else `DEFAULT_TEST_SEED`. An unparsable value fails every test
    /// that draws a seed.
    pub fn process_base() -> u64 {
        static BASE: OnceLock<u64> = OnceLock::new();
        *BASE.get_or_init(|| {
            let setting = match std::env::var(TEST_SEED_ENV) {
                Ok(text) => SeedBase::parse(&text).unwrap_or_else(|e| panic!("{TEST_SEED_ENV}={e}")),
                Err(std::env::VarError::NotPresent) => SeedBase::Fixed(DEFAULT_TEST_SEED),
                Err(e) => panic!("{TEST_SEED_ENV}: {e}"),
            };
            // Written to the terminal directly: libtest captures eprintln! per
            // test and shows it only on failure.
            setting.resolve(|base| {
                let _ = writeln!(std::io::stderr(), "{TEST_SEED_ENV}=random drew {TEST_SEED_ENV}={base:#018X}");
            })
        })
    }

    /// The order in which a harness delivers its time points.
    #[derive(Clone, Copy, Debug)]
    pub enum ArrivalOrder {
        Identity,
        Reverse,
        /// A uniform shuffle drawn from `seed`; tests get one from `TestSeeds::shuffled`.
        Shuffled { seed: u64 },
        /// An order written out by the test.
        Custom(fn(Vec<usize>) -> Vec<usize>),
    }

    impl ArrivalOrder {
        /// The arrival order of `len` items, as a permutation of `0..len`
        /// (asserted, which also checks a `Custom` order against the test's
        /// data). `stream` separates the independent shuffles of one harness
        /// call (0 = lhs, 1 = rhs); only `Shuffled` depends on it.
        pub fn apply(self, stream: u64, len: usize) -> Vec<usize> {
            let identity: Vec<usize> = (0..len).collect();
            let order = match self {
                ArrivalOrder::Identity => identity,
                ArrivalOrder::Reverse => identity.into_iter().rev().collect(),
                ArrivalOrder::Shuffled { seed } => {
                    let mut order = identity;
                    order.shuffle(&mut DerivedSeed::new(seed).index(stream).rng());
                    order
                }
                ArrivalOrder::Custom(order_of) => order_of(identity),
            };
            let mut seen = vec![false; len];
            let permutation = order.len() == len
                && order.iter().all(|&i| i < len && !std::mem::replace(&mut seen[i], true));
            assert!(permutation, "{self:?} (stream {stream}) gave {order:?}, not a permutation of 0..{len}");
            order
        }
    }

    /// The seeds of one test. Call k of `shuffled` draws from (base, the test's
    /// libtest name, k), so a test's orders depend neither on thread scheduling
    /// nor on which tests run before it. Build it with `test_seeds!()` in the
    /// test fn's body; when the test thread panics, dropping it prints the
    /// command that replays the test (libtest shows it with the failure).
    pub struct TestSeeds {
        test: &'static str,
        base: u64,
        issued: Cell<u64>,
    }

    impl TestSeeds {
        /// `test` is the libtest name, `operators::...::test::name`.
        pub fn for_test(test: &'static str) -> TestSeeds {
            TestSeeds::with_base(test, process_base())
        }

        pub fn with_base(test: &'static str, base: u64) -> TestSeeds {
            assert!(
                !test.is_empty() && !test.contains("{{"),
                "TestSeeds: {test:?} is not a test fn; call test_seeds!() in the fn's body, outside closures"
            );
            TestSeeds { test, base, issued: Cell::new(0) }
        }

        /// The libtest name of the fn whose local marker `fn here` has the type
        /// name `marker`: the path without the crate and without `::here`.
        pub fn test_name(marker: &'static str) -> &'static str {
            marker
                .strip_prefix(concat!(env!("CARGO_CRATE_NAME"), "::"))
                .and_then(|path| path.strip_suffix("::here"))
                .unwrap_or_else(|| panic!("TestSeeds: {marker:?} is not a test_seeds!() marker"))
        }

        pub fn test(&self) -> &'static str {
            self.test
        }

        pub fn base(&self) -> u64 {
            self.base
        }

        /// The next shuffled order of this test.
        pub fn shuffled(&self) -> ArrivalOrder {
            let call = self.issued.get() + 1;
            self.issued.set(call);
            ArrivalOrder::Shuffled { seed: self.seed_of_call(call) }
        }

        fn seed_of_call(&self, call: u64) -> u64 {
            DerivedSeed::new(self.base).label(self.test).index(call).value()
        }

        /// The command that replays this test, and the last order drawn (the one
        /// in flight when a harness call fails).
        pub fn replay_hint(&self) -> String {
            let replay = format!(
                "{TEST_SEED_ENV}={:#018X} cargo test --release --lib {} -- --exact",
                self.base, self.test
            );
            match self.issued.get() {
                0 => format!("{replay} (no shuffled order drawn)"),
                call => format!("{replay} (call #{call}, seed {:#018X})", self.seed_of_call(call)),
            }
        }
    }

    impl Drop for TestSeeds {
        fn drop(&mut self) {
            if std::thread::panicking() {
                eprintln!("{}", self.replay_hint());
            }
        }
    }

    /// `let seeds = test_seeds!();` in a test fn's body: the `TestSeeds` of that test.
    macro_rules! test_seeds {
        () => {{
            fn here() {}
            $crate::operators::test_infrastructure::TestSeeds::for_test(
                $crate::operators::test_infrastructure::TestSeeds::test_name(std::any::type_name_of_val(&here)),
            )
        }};
    }
    pub(crate) use test_seeds;

    mod tests {
        use super::*;

        fn draws(seeds: &TestSeeds, n: usize) -> Vec<u64> {
            (0..n)
                .map(|_| match seeds.shuffled() {
                    ArrivalOrder::Shuffled { seed } => seed,
                    other => panic!("shuffled() gave {other:?}"),
                })
                .collect()
        }

        #[test]
        fn same_test_and_base_same_sequence() {
            let a = draws(&TestSeeds::with_base("m::t", 7), 5);
            assert_eq!(a, draws(&TestSeeds::with_base("m::t", 7), 5));
            assert_eq!(a.iter().collect::<std::collections::HashSet<_>>().len(), 5, "calls repeat: {a:?}");
            assert_ne!(a, draws(&TestSeeds::with_base("m::u", 7), 5));
            assert_ne!(a, draws(&TestSeeds::with_base("m::t", 8), 5));
        }

        #[test]
        fn apply_gives_permutations_and_streams_differ() {
            let order = TestSeeds::with_base("m::t", 7).shuffled();
            let lhs = order.apply(0, 20);
            let rhs = order.apply(1, 20);
            for o in [&lhs, &rhs] {
                let mut sorted = o.clone();
                sorted.sort();
                assert_eq!(sorted, (0..20).collect::<Vec<_>>());
            }
            assert_ne!(lhs, rhs);
            assert_eq!(lhs, order.apply(0, 20), "a seeded order is the same on every worker");
            assert_eq!(ArrivalOrder::Identity.apply(5, 4), vec![0, 1, 2, 3]);
            assert_eq!(ArrivalOrder::Reverse.apply(5, 4), vec![3, 2, 1, 0]);
            assert_eq!(ArrivalOrder::Reverse.apply(0, 0), Vec::<usize>::new());
            fn rotate(mut x: Vec<usize>) -> Vec<usize> {
                x.rotate_left(1);
                x
            }
            assert_eq!(ArrivalOrder::Custom(rotate).apply(0, 3), vec![1, 2, 0]);
        }

        #[test]
        #[should_panic(expected = "not a permutation")]
        fn apply_rejects_a_custom_order_that_is_not_a_permutation() {
            fn fixed(_: Vec<usize>) -> Vec<usize> {
                vec![0, 0, 1]
            }
            ArrivalOrder::Custom(fixed).apply(0, 3);
        }

        #[test]
        fn replay_hint_names_base_test_call_and_seed() {
            let seeds = TestSeeds::with_base("m::t", 0x2A);
            assert!(seeds.replay_hint().ends_with("(no shuffled order drawn)"));
            seeds.shuffled();
            let seed = match seeds.shuffled() {
                ArrivalOrder::Shuffled { seed } => seed,
                other => panic!("{other:?}"),
            };
            let hint = seeds.replay_hint();
            assert!(hint.starts_with("TIMELYMON_TEST_SEED=0x000000000000002A cargo test --release --lib m::t -- --exact"), "{hint}");
            assert!(hint.contains("call #2"), "{hint}");
            assert!(hint.contains(&format!("seed {seed:#018X}")), "{hint}");
            assert_eq!(
                SeedBase::parse(&format!("{seed:#018X}")),
                Ok(SeedBase::Fixed(seed)),
                "the printed seed parses back"
            );
        }

        #[test]
        fn macro_names_the_test_as_libtest_does() {
            let seeds = test_seeds!();
            let module = module_path!().split_once("::").unwrap().1;
            assert_eq!(seeds.test(), format!("{module}::macro_names_the_test_as_libtest_does"));
            assert_eq!(seeds.base(), process_base());
        }

        #[test]
        fn a_panicking_test_drops_its_seeds_cleanly() {
            let result = std::panic::catch_unwind(|| {
                let seeds = TestSeeds::with_base("m::t", 1);
                seeds.shuffled();
                panic!("the test fails");
            });
            assert!(result.is_err());
        }
    }
}

#[cfg(test)]
pub use scripted::*;

/// Scripted runs: an operator fed in a chosen order, including orders that
/// only runs across workers produce.
#[cfg(test)]
mod scripted {
    use crate::operators::future_temporal::future_operators::FutureOperators;
    use crate::operators::past_temporal::past_operators::PastOperators;
    use crate::operators::support::support_operators::SupportOperators;
    use crate::parser::formula_syntax_tree::Constant;
    use crate::parser::formula_syntax_tree::Constant::Int;
    use crate::parser::formula_syntax_tree::AggFunc;
    use crate::timeunits::TimeInterval;
    use crate::types::DistributeOperator::Temporal;
    use crate::types::DistributeSide::{LHS, RHS};
    use crate::types::TDataTime::TimePoint;
    use crate::types::{
        default_options, flatten_transmission_ranges, DistributeOperatorType, TDataTime, TransmissionRange,
        TransmissionType,
    };
    use std::collections::BTreeSet;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::mpsc::Sender;
    use std::sync::{Arc, Mutex};
    use timely::dataflow::operators::capture::{Event, EventPusher};
    use timely::dataflow::operators::vec::{Broadcast, UnorderedInput};
    use timely::dataflow::operators::Capture;

    /// One step of a scripted run of a temporal operator (see
    /// `run_scripted`).
    #[derive(Clone, Debug, PartialEq)]
    pub enum ScriptStep {
        /// A time point's timestamp.
        Time(usize, usize),
        /// A fact at a time point (the right operand of a binary operator).
        Fact(usize, Vec<i32>),
        /// A fact of the left operand of a binary operator at a time point.
        Left(usize, Vec<i32>),
        /// Every time point up to this one is complete.
        Complete(usize),
    }

    /// The temporal operators a script can drive: the unary ones, their
    /// aggregations (the first attribute the term, the others the group), and
    /// NOT SINCE, whose left operand has the attributes of its right one.
    #[derive(Clone, Copy, Debug)]
    pub enum ScriptedOperator {
        Once(TimeInterval),
        OnceAgg(TimeInterval, AggFunc),
        Eventually(TimeInterval),
        EventuallyAgg(TimeInterval, AggFunc),
        NotSince(TimeInterval),
    }

    /// The timestamps of the time points `tps`, one step each, the last
    /// stepped `after` times.
    pub fn times(tps: impl IntoIterator<Item = (usize, usize)>, after: usize) -> Vec<(ScriptStep, usize)> {
        let mut steps: Vec<(ScriptStep, usize)> = tps.into_iter().map(|(tp, ts)| (ScriptStep::Time(tp, ts), 0)).collect();
        if let Some(last) = steps.last_mut() {
            last.1 = after;
        }
        steps
    }

    /// Where `step` is in `steps`.
    pub fn step_of(steps: &[(ScriptStep, usize)], step: &ScriptStep) -> usize {
        steps.iter().position(|(s, _)| s == step).unwrap_or_else(|| panic!("{step:?} is no step of the script"))
    }

    /// Each of `verdicts` came out (`run_scripted_by_step`) no later
    /// than step `by`.
    pub fn came_by(by_step: &[(usize, usize, Vec<Constant>)], verdicts: &[(usize, Vec<Constant>)], by: usize) {
        for (tp, val) in verdicts {
            let at = by_step.iter().find(|(_, t, v)| t == tp && v == val).map(|(at, _, _)| *at);
            assert!(at.is_some_and(|at| at <= by), "{val:?} at {tp} came out at step {at:?}, not by step {by}");
        }
    }

    /// The first breach of the timestamp contract in `steps`: a completion
    /// that settles a time point before its timestamp, or a time point up to
    /// the highest one the script names that never gets one (the trace starts
    /// at time point 0, and the end of the script settles every time point).
    fn contract_breach(steps: &[(ScriptStep, usize)]) -> Option<String> {
        let mut timed = BTreeSet::new();
        let mut highest = None;
        for (i, (step, _)) in steps.iter().enumerate() {
            match step {
                ScriptStep::Time(tp, _) => {
                    timed.insert(*tp);
                    highest = highest.max(Some(*tp));
                }
                ScriptStep::Fact(tp, _) | ScriptStep::Left(tp, _) => highest = highest.max(Some(*tp)),
                ScriptStep::Complete(tp) => {
                    if let Some(missing) = (0..=*tp).find(|t| !timed.contains(t)) {
                        return Some(format!("step {i} completes time point {missing} before its timestamp"));
                    }
                    highest = highest.max(Some(*tp));
                }
            }
        }
        let missing = (0..=highest?).find(|t| !timed.contains(t))?;
        Some(format!("time point {missing} never gets its timestamp"))
    }

    /// The captured output of a scripted run, each event with the step the
    /// script was at when it came out (the number of steps once the script
    /// has ended).
    struct AtStep {
        step: Arc<AtomicUsize>,
        tx: Sender<(usize, Event<TDataTime, Vec<TransmissionType>>)>,
    }

    impl EventPusher<TDataTime, Vec<TransmissionType>> for AtStep {
        fn push(&mut self, event: Event<TDataTime, Vec<TransmissionType>>) {
            // The receiver lives until the run is collected.
            let _ = self.tx.send((self.step.load(Ordering::SeqCst), event));
        }
    }

    /// Runs `op` over the steps in order, wired as the dataflow constructor wires
    /// it. Worker 0 gives each timestamp and fact, every worker advances its
    /// capabilities at a completion (to the open tail above it), and after each
    /// step the workers step `after` times (0 puts the step into one activation
    /// with the next). So the operator sees what a run across workers can
    /// deliver: a fact before its time point's timestamp, and frontier advances
    /// one by one or coalesced. The script keeps the timestamp contract: no
    /// completion settles a time point before its timestamp, and every time
    /// point up to the highest one named gets one. Returns the sorted (tp,
    /// tuple) verdicts, or the error of a panicking worker (its message goes
    /// to stderr).
    pub fn run_scripted(
        op: ScriptedOperator,
        attrs: Vec<String>,
        steps: Vec<(ScriptStep, usize)>,
        workers: usize,
    ) -> Result<Vec<(usize, Vec<Constant>)>, String> {
        let mut verdicts: Vec<(usize, Vec<Constant>)> =
            run_scripted_by_step(op, attrs, steps, workers)?.into_iter().map(|(_, tp, val)| (tp, val)).collect();
        verdicts.sort();
        Ok(verdicts)
    }

    /// `run_scripted`, each verdict with the step after whose input it
    /// came out (the number of steps for those that came at the end of the
    /// script), in the order they came. Exact at one worker.
    pub fn run_scripted_by_step(
        op: ScriptedOperator,
        attrs: Vec<String>,
        steps: Vec<(ScriptStep, usize)>,
        workers: usize,
    ) -> Result<Vec<(usize, usize, Vec<Constant>)>, String> {
        if let Some(breach) = contract_breach(&steps) {
            panic!("the script breaks the timestamp contract, {breach}: {steps:?}");
        }
        let at = Arc::new(AtomicUsize::new(0));
        let (send, recv) = std::sync::mpsc::channel();
        let send = Arc::new(Mutex::new(send));
        let guards = timely::execute(crate::progress::timely_config(workers), move |worker| {
            let tx = send.lock().unwrap().clone();
            let attrs = attrs.clone();
            let ((mut fact_input, mut cap_fact), (mut left_input, mut cap_left), (mut time_input, mut cap_time)) =
                worker.dataflow::<TDataTime, _, _>(|scope| {
                    let (time_input, time_stream) = scope.new_unordered_input::<usize>();
                    let (fact_input, fact_stream) = scope.new_unordered_input::<TransmissionType>();
                    let (left_input, left_stream) = scope.new_unordered_input::<TransmissionType>();
                    let (term, group_by) = (attrs[0].clone(), attrs[1..].to_vec());
                    let out = match op {
                        ScriptedOperator::Once(interval) => {
                            let facts = fact_stream.distribute(RHS, Temporal, DistributeOperatorType::Other, &vec![], &attrs);
                            facts.once(time_stream.broadcast(), &attrs, interval, default_options()).1
                        }
                        ScriptedOperator::OnceAgg(interval, agg) => {
                            let facts = fact_stream.distribute_agg(RHS, &vec![], &attrs, &group_by);
                            let options = default_options();
                            facts.once_agg(time_stream.broadcast(), &attrs, interval, options, agg, "r".into(), term, group_by).1
                        }
                        ScriptedOperator::Eventually(interval) => {
                            let facts = fact_stream.distribute(RHS, Temporal, DistributeOperatorType::Other, &vec![], &attrs);
                            facts.eventually(time_stream.broadcast(), &attrs, interval, default_options()).1
                        }
                        ScriptedOperator::EventuallyAgg(interval, agg) => {
                            let facts = fact_stream.distribute_agg(RHS, &vec![], &attrs, &group_by);
                            let options = default_options();
                            facts.eventually_agg(time_stream.broadcast(), &attrs, interval, options, agg, "r".into(), term, group_by).1
                        }
                        ScriptedOperator::NotSince(interval) => {
                            let left = left_stream.distribute(LHS, Temporal, DistributeOperatorType::Other, &attrs, &attrs);
                            let right = fact_stream.distribute(RHS, Temporal, DistributeOperatorType::Other, &attrs, &attrs);
                            left.neg_since(right, time_stream.broadcast(), &attrs, &attrs, interval, default_options()).1
                        }
                    };
                    out.sink_costume(default_options()).capture_into(AtStep { step: at.clone(), tx });
                    (fact_input, left_input, time_input)
                });
            for (i, (step, after)) in steps.iter().enumerate() {
                if worker.index() == 0 {
                    at.store(i, Ordering::SeqCst);
                }
                match step {
                    ScriptStep::Time(tp, ts) if worker.index() == 0 => {
                        time_input.activate().session(&cap_time.delayed(&TimePoint(*tp))).give(*ts);
                    }
                    ScriptStep::Fact(tp, values) if worker.index() == 0 => {
                        let fact: Vec<Constant> = values.iter().map(|v| Int(*v as i64)).collect();
                        fact_input
                            .activate()
                            .session(&cap_fact.delayed(&TimePoint(*tp)))
                            .give((fact, vec![TransmissionRange::Single(*tp)]));
                    }
                    ScriptStep::Left(tp, values) if worker.index() == 0 => {
                        let fact: Vec<Constant> = values.iter().map(|v| Int(*v as i64)).collect();
                        left_input
                            .activate()
                            .session(&cap_left.delayed(&TimePoint(*tp)))
                            .give((fact, vec![TransmissionRange::Single(*tp)]));
                    }
                    ScriptStep::Complete(tp) => {
                        cap_time.downgrade(&TDataTime::open(tp + 1));
                        cap_fact.downgrade(&TDataTime::open(tp + 1));
                        cap_left.downgrade(&TDataTime::open(tp + 1));
                    }
                    _ => {}
                }
                for _ in 0..*after {
                    worker.step();
                }
            }
            if worker.index() == 0 {
                at.store(steps.len(), Ordering::SeqCst);
            }
        })?;
        for r in guards.join() {
            r?;
        }
        let mut verdicts = Vec::new();
        for (step, event) in recv {
            if let Event::Messages(_time, data) = event {
                for (val, tps) in data {
                    for tp in flatten_transmission_ranges(tps) {
                        verdicts.push((step, tp, val.clone()));
                    }
                }
            }
        }
        Ok(verdicts)
    }
}
