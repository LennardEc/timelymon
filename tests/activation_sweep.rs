//! Outside tp = ts, ONCE and EVENTUALLY (and their aggregations) sweep the
//! time messages of an activation once, over the hull of their bands, after
//! every one of them has named its timestamp. One sweep per activation must
//! give the verdicts of one sweep per time message.
//!
//! The trace: timestamps that repeat and jump; per window of eight time
//! points, the timestamp lines (`tp=x, ts=y`) and the facts shuffled, a fact
//! without `ts=` before its time point's timestamp line, and a WATERMARK
//! above the window after its lines. Each formula runs line by line (`-S 1`,
//! about one time message per activation), with 7 and 1000 lines per step at
//! one worker, and with 1000 at two. Every run gives the same verdicts, none
//! twice and none after the SETTLED line that covers its time point; the
//! verdicts of the past formulas, and of the bounded future ones wherever
//! the trace closes their window, are those of a per-time-point evaluation.
//! SINCE and UNTIL, swept one message at a time, are the controls.

mod common;

use std::collections::{BTreeMap, BTreeSet};

use common::capped_run;

struct Lcg(u64);

impl Lcg {
    fn below(&mut self, n: usize) -> usize {
        self.0 = self.0.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        ((self.0 >> 33) % n as u64) as usize
    }
}

const N: usize = 240;
const WINDOW: usize = 8;

/// A fact: its predicate and its two values.
type Fact = (&'static str, i64, i64);

struct Trace {
    ts: Vec<usize>,
    facts: Vec<BTreeSet<Fact>>,
}

impl Trace {
    fn generate(seed: u64) -> Trace {
        let mut rng = Lcg(seed);
        let (mut ts, mut facts) = (Vec::with_capacity(N), Vec::with_capacity(N));
        let mut t = 100;
        for _ in 0..N {
            t += [0, 0, 1, 1, 2, 3, 7][rng.below(7)];
            ts.push(t);
            let mut here = BTreeSet::new();
            for _ in 0..rng.below(3) {
                here.insert(("A", rng.below(4) as i64, rng.below(2) as i64));
            }
            if rng.below(3) == 0 {
                here.insert(("B", rng.below(4) as i64, rng.below(2) as i64));
            }
            facts.push(here);
        }
        Trace { ts, facts }
    }

    /// The stdin input (module doc).
    fn input(&self, seed: u64) -> String {
        let mut rng = Lcg(seed ^ 0x5eed);
        let mut out = String::new();
        for first in (0..N).step_by(WINDOW) {
            let last = (first + WINDOW).min(N);
            // Each time point: its timestamp line, and its facts, some
            // without a timestamp, which must come before the line.
            let mut lines: Vec<(usize, String)> = Vec::new();
            for tp in first..last {
                let mut order = 0;
                for &(p, x0, x1) in &self.facts[tp] {
                    if rng.below(2) == 0 {
                        lines.push((rng.below(1000), format!("{p}, tp={tp}, x0={x0}, x1={x1}")));
                        order = order.max(lines.last().unwrap().0);
                    } else {
                        lines.push((rng.below(1000), format!("{p}, tp={tp}, ts={}, x0={x0}, x1={x1}", self.ts[tp])));
                    }
                }
                lines.push((order + rng.below(1000 - order.min(999)), format!("tp={tp}, ts={}", self.ts[tp])));
            }
            lines.sort_by_key(|(at, _)| *at);
            for (_, line) in lines {
                out.push_str(&line);
                out.push('\n');
            }
            out.push_str(&format!(">WATERMARK {last}<\n"));
        }
        out
    }

    /// The `A` tuples at `tp`, and the `B` ones.
    fn at(&self, p: &str, tp: usize) -> BTreeSet<(i64, i64)> {
        self.facts[tp].iter().filter(|f| f.0 == p).map(|f| (f.1, f.2)).collect()
    }
}

/// A window: `[a, b]`, `b` `None` for one without an end.
#[derive(Clone, Copy)]
struct Window(usize, Option<usize>);

impl Window {
    fn holds(self, d: usize) -> bool {
        d >= self.0 && self.1.map_or(true, |b| d <= b)
    }
}

/// What a formula gives at a time point, by a per-time-point evaluation:
/// `None` where the trace does not decide it (a future window it does not
/// close), and for the controls, whose verdicts are only compared across
/// runs.
enum Expected {
    Once(Window),
    Eventually(Window),
    /// `z <- SUM x0; x1` (CNT with `count`) over `ONCE w A(x0,x1)`.
    OnceAgg(Window, bool),
    EventuallySum(Window),
    Control,
}

impl Expected {
    fn at(&self, trace: &Trace, t: usize) -> Option<BTreeSet<Vec<i64>>> {
        let pairs = |w: Window, past: bool| -> Option<BTreeSet<(i64, i64)>> {
            let in_reach: Vec<usize> = if past {
                (0..=t).filter(|s| w.holds(trace.ts[t] - trace.ts[*s])).collect()
            } else {
                // The trace must close the window: a later timestamp past it.
                let b = w.1?;
                if trace.ts[N - 1] <= trace.ts[t] + b {
                    return None;
                }
                (t..N).filter(|s| w.holds(trace.ts[*s] - trace.ts[t])).collect()
            };
            Some(in_reach.into_iter().flat_map(|s| trace.at("A", s)).collect())
        };
        let aggregate = |pairs: BTreeSet<(i64, i64)>, count: bool| -> BTreeSet<Vec<i64>> {
            let mut groups: BTreeMap<i64, BTreeSet<i64>> = BTreeMap::new();
            for (x0, x1) in pairs {
                groups.entry(x1).or_default().insert(x0);
            }
            groups
                .into_iter()
                .map(|(x1, x0s)| vec![if count { x0s.len() as i64 } else { x0s.iter().sum() }, x1])
                .collect()
        };
        let tuples = |pairs: BTreeSet<(i64, i64)>| pairs.into_iter().map(|(x0, x1)| vec![x0, x1]).collect();
        match *self {
            Expected::Once(w) => pairs(w, true).map(tuples),
            Expected::Eventually(w) => pairs(w, false).map(tuples),
            Expected::OnceAgg(w, count) => pairs(w, true).map(|p| aggregate(p, count)),
            Expected::EventuallySum(w) => pairs(w, false).map(|p| aggregate(p, false)),
            Expected::Control => None,
        }
    }
}

/// Per time point, the verdict tuples.
type Verdicts = BTreeMap<usize, BTreeSet<Vec<i64>>>;

/// One run of `formula` on `input` at `workers` workers and `-S step`,
/// through memcap: its verdicts, each checked to come once and before the
/// SETTLED line that covers its time point.
fn run(formula: &str, input: &str, workers: &str, step: &str) -> Verdicts {
    let sig = format!("{}/data/Linear/sig.sig", env!("CARGO_MANIFEST_DIR"));
    let run = capped_run(formula, &sig, &["-m", "1", "-w", workers, "-S", step], input, "60");
    assert_eq!(run.code, Some(0), "{formula} -w {workers} -S {step}: {}", run.stderr);
    let mut verdicts = Verdicts::new();
    let mut settled = BTreeSet::new();
    for line in run.stdout.lines() {
        let Some((valuation, tps)) = line.split_once(": Time point(s) ") else { continue };
        let tps: Vec<usize> = tps
            .split(',')
            .map(str::trim)
            .filter(|p| !p.is_empty())
            .flat_map(|p| match p.split_once('-') {
                Some((lo, hi)) => lo.parse().unwrap()..=hi.parse().unwrap(),
                None => p.parse().unwrap()..=p.parse().unwrap(),
            })
            .collect();
        if valuation == "SETTLED" {
            settled.extend(tps);
            continue;
        }
        let tuple: Vec<i64> = valuation
            .trim_start_matches('(')
            .trim_end_matches(')')
            .split(',')
            .map(|v| v.trim().parse().unwrap())
            .collect();
        for tp in tps {
            assert!(!settled.contains(&tp), "{formula} -w {workers} -S {step}: {tuple:?} at {tp} after its SETTLED line");
            assert!(verdicts.entry(tp).or_default().insert(tuple.clone()), "{formula} -w {workers} -S {step}: {tuple:?} twice at {tp}");
        }
    }
    verdicts
}

fn check(formula: &str, expected: Expected) {
    for seed in [1, 2, 3] {
        let trace = Trace::generate(seed);
        let input = trace.input(seed);
        let lines = run(formula, &input, "1", "1");
        for t in 0..N {
            if let Some(want) = expected.at(&trace, t) {
                let got = lines.get(&t).cloned().unwrap_or_default();
                assert_eq!(got, want, "{formula}, seed {seed}, -S 1: tp {t}");
            }
        }
        for (workers, step) in [("1", "7"), ("1", "1000"), ("2", "1000")] {
            let got = run(formula, &input, workers, step);
            assert_eq!(got, lines, "{formula}, seed {seed}: -w {workers} -S {step} against -w 1 -S 1");
        }
    }
}

#[test]
fn once_bounded() {
    check("ONCE [0,4] A(x0,x1)", Expected::Once(Window(0, Some(4))));
    check("ONCE [2,5] A(x0,x1)", Expected::Once(Window(2, Some(5))));
}

#[test]
fn once_unbounded() {
    check("ONCE [0,*) A(x0,x1)", Expected::Once(Window(0, None)));
    check("ONCE [3,*) A(x0,x1)", Expected::Once(Window(3, None)));
}

#[test]
fn once_aggregations() {
    check("z <- SUM x0; x1 (ONCE [2,6] A(x0,x1))", Expected::OnceAgg(Window(2, Some(6)), false));
    check("z <- CNT x0; x1 (ONCE [3,*) A(x0,x1))", Expected::OnceAgg(Window(3, None), true));
}

#[test]
fn eventually_windows() {
    check("EVENTUALLY [0,3] A(x0,x1)", Expected::Eventually(Window(0, Some(3))));
    check("EVENTUALLY [2,5] A(x0,x1)", Expected::Eventually(Window(2, Some(5))));
    check("EVENTUALLY [2,*) A(x0,x1)", Expected::Control);
}

#[test]
fn eventually_aggregation() {
    check("z <- SUM x0; x1 (EVENTUALLY [1,4] A(x0,x1))", Expected::EventuallySum(Window(1, Some(4))));
}

/// SINCE and UNTIL sweep one time message at a time.
#[test]
fn since_and_until_controls() {
    check("A(x0,x1) SINCE [1,4] B(x0,x1)", Expected::Control);
    check("A(x0,x1) UNTIL [1,4] B(x0,x1)", Expected::Control);
}
