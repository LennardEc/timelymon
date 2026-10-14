use crate::parser::formula_syntax_tree::Arg;
use crate::types::Intervals;
use crate::types::Intervals::{Interval, Literal};
use crate::types::{TDataTime, Valuation};
use rand::prelude::SliceRandom;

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
pub fn new_order_reverse(x: Vec<usize>) -> Vec<usize> {
    let mut tmp = x.clone();
    tmp.reverse();
    tmp
}

#[allow(unused)]
pub fn new_order_shuffle(x: Vec<usize>) -> Vec<usize> {
    let mut t = x.clone();
    let mut rng = rand::rng();
    t.shuffle(&mut rng);
    t
}

#[allow(unused)]
pub fn id(x: Vec<usize>) -> Vec<usize> {
    x
}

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
    use crate::timeunits::TimeInterval;
    use crate::types::DistributeOperator::Temporal;
    use crate::types::DistributeSide::RHS;
    use crate::types::TDataTime::TimePoint;
    use crate::types::{
        default_options, flatten_transmission_ranges, DistributeOperatorType, TDataTime, TransmissionRange,
        TransmissionType,
    };
    use timely::dataflow::operators::capture::Event;
    use timely::dataflow::operators::vec::{Broadcast, UnorderedInput};
    use timely::dataflow::operators::Capture;

    /// One step of a scripted run of a unary temporal operator (see
    /// `run_unary_scripted`).
    #[derive(Clone, Debug)]
    pub enum ScriptStep {
        /// A time point's timestamp.
        Time(usize, usize),
        /// A fact at a time point.
        Fact(usize, Vec<i32>),
        /// Every time point up to this one is complete.
        Complete(usize),
    }

    /// The unary temporal operators a script can drive.
    #[derive(Clone, Copy, Debug)]
    pub enum ScriptedOperator {
        Once(TimeInterval),
        Eventually(TimeInterval),
    }

    /// Runs `op` over the steps in order, wired as the dataflow constructor wires
    /// it. Worker 0 gives each timestamp and fact, every worker advances its
    /// capabilities at a completion (to the open tail above it), and after each
    /// step the workers step `after` times (0 puts the step into one activation
    /// with the next). So the operator sees what a run across workers can
    /// deliver: a fact before its time point's timestamp, and frontier advances
    /// one by one or coalesced. Returns the sorted (tp, tuple) verdicts, or the
    /// error of a panicking worker (its message goes to stderr).
    pub fn run_unary_scripted(
        op: ScriptedOperator,
        attrs: Vec<String>,
        steps: Vec<(ScriptStep, usize)>,
        workers: usize,
    ) -> Result<Vec<(usize, Vec<Constant>)>, String> {
        let (send, recv) = std::sync::mpsc::channel();
        let send = std::sync::Arc::new(std::sync::Mutex::new(send));
        let guards = timely::execute(timely::Config::process(workers), move |worker| {
            let send = send.lock().unwrap().clone();
            let attrs = attrs.clone();
            let ((mut fact_input, mut cap_fact), (mut time_input, mut cap_time)) =
                worker.dataflow::<TDataTime, _, _>(|scope| {
                    let (time_input, time_stream) = scope.new_unordered_input::<usize>();
                    let (fact_input, fact_stream) = scope.new_unordered_input::<TransmissionType>();
                    let facts =
                        fact_stream.distribute(RHS, Temporal, DistributeOperatorType::Other, &vec![], &attrs);
                    let out = match op {
                        ScriptedOperator::Once(interval) => {
                            facts.once_finite(time_stream.broadcast(), &attrs, interval, default_options()).1
                        }
                        ScriptedOperator::Eventually(interval) => {
                            facts.eventually_finite(time_stream.broadcast(), &attrs, interval, default_options()).1
                        }
                    };
                    out.sink_costume(default_options()).capture_into(send);
                    (fact_input, time_input)
                });
            for (step, after) in &steps {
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
                    ScriptStep::Complete(tp) => {
                        cap_time.downgrade(&TDataTime::open(tp + 1));
                        cap_fact.downgrade(&TDataTime::open(tp + 1));
                    }
                    _ => {}
                }
                for _ in 0..*after {
                    worker.step();
                }
            }
        })?;
        for r in guards.join() {
            r?;
        }
        let mut verdicts: Vec<(usize, Vec<Constant>)> = Vec::new();
        for event in recv {
            if let Event::Messages(_time, data) = event {
                for (val, tps) in data {
                    for tp in flatten_transmission_ranges(tps) {
                        verdicts.push((tp, val.clone()));
                    }
                }
            }
        }
        verdicts.sort();
        Ok(verdicts)
    }
}
