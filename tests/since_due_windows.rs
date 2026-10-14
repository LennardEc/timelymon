//! SINCE, NOT SINCE and the SINCE aggregations clean their keys up once a
//! key's due window is settled (operators::past_temporal::since_due) and prune
//! the timestamp history below every window. On a trace whose keys churn,
//! under claims that settle it as it goes, nearly every key is filed, visited
//! and dropped while facts still arrive out of order above the settled part.
//! The verdict set must equal an independent per-tp evaluation of the formula,
//! and no verdict may come twice.
//!
//! Each trace starts at time point 1000 (the lower time points carry no line,
//! as on the Wikimedia lanes, which start at a Unix time, and a first
//! WATERMARK settles them) and dates every later time point with a C fact;
//! timestamps grow by 0 to 3. Its time points are delivered shuffled within
//! windows of six, each window settled after its lines: by a WATERMARK above
//! it, at one and four workers, or by an ELAPSED claim per time point, at one
//! worker. Two more schedules keep one time point live in an island, unclaimed
//! until the end of input, while everything above it settles by ELAPSED
//! claims: its lines arrive at the end (it is undated until then), or its date
//! arrives in order and its A and B facts at the end. The windows above the
//! island are cleaned while it stays; the island's late betas must merge into
//! the runs they reach, not emit them again, and its late alphas must find the
//! state they extend or break.

use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::process::{Command, Stdio};

/// Per tp, the set of verdict tuples.
type Verdicts = BTreeMap<usize, BTreeSet<Vec<i64>>>;

struct Lcg(u64);

impl Lcg {
    fn below(&mut self, n: u64) -> u64 {
        self.0 = self.0.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        (self.0 >> 33) % n
    }
}

struct Trace {
    /// tp -> ts
    ts: BTreeMap<usize, usize>,
    /// tp -> the A(x, y) facts (alpha)
    a: BTreeMap<usize, BTreeSet<(i64, i64)>>,
    /// tp -> the B(x, y) facts (beta)
    b: BTreeMap<usize, BTreeSet<(i64, i64)>>,
}

#[derive(Clone, Copy, Debug)]
enum Claims {
    Watermark,
    Elapsed,
    /// ELAPSED claims, the island's lines all at the end.
    IslandUndated,
    /// ELAPSED claims, the island's date in order, its A and B facts at the end.
    IslandDated,
}

const FIRST_TP: usize = 1000;
const WINDOW: usize = 6;
/// The time point that stays live under the island schedules.
const ISLAND: usize = FIRST_TP + 50;

impl Trace {
    fn generate(seed: u64, n: usize) -> Trace {
        let mut rng = Lcg(seed);
        let mut trace = Trace { ts: BTreeMap::new(), a: BTreeMap::new(), b: BTreeMap::new() };
        let mut ts = 4000;
        for i in 0..n {
            let tp = FIRST_TP + i;
            ts += rng.below(4) as usize;
            trace.ts.insert(tp, ts);
            // x drifts upwards, so keys appear, recur for a while and die; an
            // alpha holds at half of a key's time points
            let base = (i / 4) as i64;
            let mut a: BTreeSet<(i64, i64)> = BTreeSet::new();
            for x in base..base + 6 {
                for y in 0..2 {
                    if rng.below(2) == 0 {
                        a.insert((x, y));
                    }
                }
            }
            let mut b: BTreeSet<(i64, i64)> =
                (0..rng.below(3)).map(|_| (base + rng.below(6) as i64, rng.below(2) as i64)).collect();
            if tp == ISLAND {
                // keys that recur above the island, so its late facts merge
                b.extend([(base + 1, 0), (base + 2, 1)]);
                a.extend([(base + 1, 0), (base + 2, 1), (base + 3, 0)]);
            }
            // a key with betas right above the island and no alpha at all: no
            // state of it reaches below the island, only the reach of its runs
            // does, and the island's late beta derives their outputs again
            if tp == ISLAND || tp == ISLAND + 2 || tp == ISLAND + 3 {
                b.insert((1_000, 0));
            }
            trace.a.insert(tp, a);
            trace.b.insert(tp, b);
        }
        trace
    }

    fn lines(&self, tp: usize, out: &mut String, date: bool, facts: bool) {
        let ts = self.ts[&tp];
        if date {
            out.push_str(&format!("C, tp={tp}, ts={ts}, x0=0, x1=0\n"));
        }
        if facts {
            for (x, y) in &self.a[&tp] {
                out.push_str(&format!("A, tp={tp}, ts={ts}, x0={x}, x1={y}\n"));
            }
            for (x, y) in &self.b[&tp] {
                out.push_str(&format!("B, tp={tp}, ts={ts}, x0={x}, x1={y}\n"));
            }
        }
    }

    /// The stdin input: windows of `WINDOW` time points, shuffled inside, each
    /// settled after its lines. Every time point carries a C fact, so every
    /// one is dated.
    fn input(&self, seed: u64, claims: Claims) -> String {
        let mut rng = Lcg(seed ^ 0x5eed);
        let tps: Vec<usize> = self.ts.keys().copied().collect();
        let island = matches!(claims, Claims::IslandUndated | Claims::IslandDated);
        // the time points below the trace carry nothing and never elapse
        let mut out = format!(">WATERMARK {FIRST_TP}<\n");
        for window in tps.chunks(WINDOW) {
            let mut order = window.to_vec();
            for i in (1..order.len()).rev() {
                order.swap(i, rng.below(i as u64 + 1) as usize);
            }
            for &tp in &order {
                if island && tp == ISLAND {
                    if let Claims::IslandDated = claims {
                        self.lines(tp, &mut out, true, false);
                    }
                    continue;
                }
                self.lines(tp, &mut out, true, true);
                if !matches!(claims, Claims::Watermark) {
                    out.push_str(&format!(">ELAPSED {tp} @ {}<\n", self.ts[&tp]));
                }
            }
            if let Claims::Watermark = claims {
                out.push_str(&format!(">WATERMARK {}<\n", window.last().unwrap() + 1));
            }
        }
        if island {
            let undated = matches!(claims, Claims::IslandUndated);
            self.lines(ISLAND, &mut out, undated, true);
            out.push_str(&format!(">ELAPSED {ISLAND} @ {}<\n", self.ts[&ISLAND]));
        }
        out
    }

    /// The tuples of `(x, y)`'s alpha at `k`: `A(x, y)` there, or with
    /// `exists`, `A(x, _)` there.
    fn alpha(&self, k: usize, (x, y): (i64, i64), exists: bool) -> bool {
        let a = &self.a[&k];
        if exists {
            a.iter().any(|&(x2, _)| x2 == x)
        } else {
            a.contains(&(x, y))
        }
    }

    /// `(lhs) SINCE [a,b] B(x,y)` at `t`, lhs `A(x,y)` (`negated`: `NOT
    /// A(x,y)`; `exists`: `EXISTS y . A(x,y)`), `b` `None` for an unbounded
    /// window.
    fn since(&self, t: usize, a: usize, b: Option<usize>, negated: bool, exists: bool) -> BTreeSet<(i64, i64)> {
        let ts_t = self.ts[&t];
        let mut out = BTreeSet::new();
        for (&s, &ts_s) in self.ts.range(..=t) {
            let d = ts_t - ts_s;
            if d < a || b.is_some_and(|b| d > b) {
                continue;
            }
            for &v in &self.b[&s] {
                let chain = self.ts.range(s + 1..t + 1).all(|(&k, _)| self.alpha(k, v, exists) != negated);
                if chain {
                    out.insert(v);
                }
            }
        }
        out
    }
}

#[derive(Clone, Copy)]
enum Agg {
    /// The plain SINCE: its tuples.
    None,
    Cnt,
}

/// `z <- CNT y; x (...)`: one `(z, x)` per non-empty group, over distinct `y`.
fn aggregate(tuples: BTreeSet<(i64, i64)>, agg: Agg) -> BTreeSet<Vec<i64>> {
    if let Agg::None = agg {
        return tuples.into_iter().map(|(x, y)| vec![x, y]).collect();
    }
    let mut groups: BTreeMap<i64, BTreeSet<i64>> = BTreeMap::new();
    for (x, y) in tuples {
        groups.entry(x).or_default().insert(y);
    }
    groups.into_iter().map(|(x, ys)| vec![ys.len() as i64, x]).collect()
}

/// The verdicts of `formula` on `input`, fed on stdin.
fn run(formula: &str, input: &str, workers: usize, step: usize) -> Verdicts {
    let sig = format!("{}/data/Linear/sig.sig", env!("CARGO_MANIFEST_DIR"));
    let (workers, step) = (workers.to_string(), step.to_string());
    let mut child = Command::new(env!("CARGO_BIN_EXE_timelymon"))
        .arg(formula)
        .args(["-s", &sig, "-m", "1", "-S", &step, "-w", &workers])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .spawn()
        .expect("timelymon binary");
    child.stdin.take().unwrap().write_all(input.as_bytes()).unwrap();
    let out = child.wait_with_output().unwrap();
    assert!(out.status.success(), "{formula}: exit {:?}", out.status);
    let mut verdicts = Verdicts::new();
    // `(3,1): Time point(s) 4-6, 9`; SETTLED lines carry no tuple
    for line in String::from_utf8(out.stdout).unwrap().lines() {
        let Some(rest) = line.strip_prefix('(') else { continue };
        let (tuple, tps) = rest.split_once("): Time point(s) ").unwrap();
        let tuple: Vec<i64> = tuple.split(',').map(|v| v.trim().parse().unwrap()).collect();
        for part in tps.split(',').map(str::trim).filter(|p| !p.is_empty()) {
            let (lo, hi) = match part.split_once('-') {
                Some((lo, hi)) => (lo.parse().unwrap(), hi.parse().unwrap()),
                None => (part.parse().unwrap(), part.parse().unwrap()),
            };
            for t in lo..=hi {
                assert!(
                    verdicts.entry(t).or_default().insert(tuple.clone()),
                    "{formula}: {tuple:?} twice at tp {t}"
                );
            }
        }
    }
    verdicts
}

fn check(formula: &str, a: usize, b: Option<usize>, negated: bool, exists: bool, agg: Agg) {
    for seed in [1, 2] {
        let trace = Trace::generate(seed, 300);
        let want: Verdicts = trace
            .ts
            .keys()
            .map(|&t| (t, aggregate(trace.since(t, a, b, negated, exists), agg)))
            .filter(|(_, v)| !v.is_empty())
            .collect();
        assert!(!want.is_empty(), "{formula}: vacuous reference");
        for claims in [Claims::Watermark, Claims::Elapsed, Claims::IslandUndated, Claims::IslandDated] {
            let input = trace.input(seed, claims);
            let configs: &[(usize, usize)] = match claims {
                Claims::Watermark => &[(1, 1), (4, 1), (4, 7)],
                Claims::Elapsed => &[(1, 1), (1, 7)],
                Claims::IslandUndated | Claims::IslandDated => &[(1, 1), (1, 5)],
            };
            for &(workers, step) in configs {
                let got = run(formula, &input, workers, step);
                let wrong: Vec<usize> = want
                    .keys()
                    .chain(got.keys())
                    .copied()
                    .collect::<BTreeSet<usize>>()
                    .into_iter()
                    .filter(|t| want.get(t) != got.get(t))
                    .collect();
                assert!(
                    wrong.is_empty(),
                    "{formula}, seed {seed}, {claims:?} claims, -w {workers} -S {step}: verdicts \
                     differ at tps {wrong:?}, e.g. tp {}: expected {:?}, got {:?}",
                    wrong[0],
                    want.get(&wrong[0]),
                    got.get(&wrong[0])
                );
            }
        }
    }
}

#[test]
fn since_from_zero() {
    check("A(x,y) SINCE [0,5] B(x,y)", 0, Some(5), false, false, Agg::None);
}

#[test]
fn since_from_a_positive_lower_bound() {
    check("A(x,y) SINCE [2,7] B(x,y)", 2, Some(7), false, false, Agg::None);
}

/// Several subscribers per key: the key is `x`, the subscribers `(x, y)`.
#[test]
fn since_with_subscribers() {
    check("(EXISTS z . A(x,z)) SINCE [0,5] B(x,y)", 0, Some(5), false, true, Agg::None);
}

#[test]
fn since_unbounded() {
    check("A(x,y) SINCE [0,*) B(x,y)", 0, None, false, false, Agg::None);
}

#[test]
fn since_unbounded_from_a_positive_lower_bound() {
    check("A(x,y) SINCE [2,*) B(x,y)", 2, None, false, false, Agg::None);
}

#[test]
fn neg_since_from_zero() {
    check("(NOT A(x,y)) SINCE [0,5] B(x,y)", 0, Some(5), true, false, Agg::None);
}

#[test]
fn neg_since_from_a_positive_lower_bound() {
    check("(NOT A(x,y)) SINCE [2,7] B(x,y)", 2, Some(7), true, false, Agg::None);
}

#[test]
fn neg_since_unbounded() {
    check("(NOT A(x,y)) SINCE [0,*) B(x,y)", 0, None, true, false, Agg::None);
}

#[test]
fn cnt_since_from_zero() {
    check("z <- CNT y; x (A(x,y) SINCE [0,5] B(x,y))", 0, Some(5), false, false, Agg::Cnt);
}

#[test]
fn cnt_neg_since_from_zero() {
    check("z <- CNT y; x ((NOT A(x,y)) SINCE [0,5] B(x,y))", 0, Some(5), true, false, Agg::Cnt);
}
