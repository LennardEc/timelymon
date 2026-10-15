//! Bounded ONCE and the ONCE aggregations clean their keys up once a key's due
//! window is settled (operators::past_temporal::once_due) and prune the
//! timestamp history below every window. On a trace whose keys churn, under
//! claims that settle it as it goes, nearly every key is filed, visited and
//! dropped while facts still arrive out of order above the settled part. The
//! verdict set must equal an independent per-tp evaluation of the formula, and
//! no verdict may come twice.
//!
//! Each trace starts at time point 1000 (the lower time points carry no line,
//! as on the Wikimedia lanes, which start at a Unix time, and a first
//! WATERMARK settles them) and dates every later time point; timestamps grow
//! by 0 to 3. Its time points are delivered shuffled within windows of six,
//! each window settled after its lines: by a WATERMARK above it, at one and
//! four workers, or by an ELAPSED claim per time point, at one worker. Two
//! more schedules keep one time point live in an island, unclaimed until the
//! end of input, while everything above it settles by ELAPSED claims: its
//! lines arrive at the end (it is undated until then), or its date arrives in
//! order and its A facts at the end. The windows above the island are cleaned
//! while it stays; the late facts below them must merge into the runs they
//! reach, not emit them again. (Across workers, ELAPSED islands can lose ONCE
//! aggregation verdicts on this line with or without due windows: an open
//! defect of the owed hulls.) A variant adds a key with a fact at every time
//! point, island included: its run never breaks, so its window's start stays
//! where the run began, and the history must still be pruned under it while
//! its dates and the late island fact's merge stay exact.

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
    /// tp -> the A(x, y) facts
    a: BTreeMap<usize, BTreeSet<(i64, i64)>>,
}

#[derive(Clone, Copy, Debug)]
enum Claims {
    Watermark,
    Elapsed,
    /// ELAPSED claims, the island's lines all at the end.
    IslandUndated,
    /// ELAPSED claims, the island's date in order, its A facts at the end.
    IslandDated,
}

const FIRST_TP: usize = 1000;
const WINDOW: usize = 6;
/// The time point that stays live under the island schedules.
const ISLAND: usize = FIRST_TP + 50;
/// The key of the steady variant: `A(STEADY, 0)` at every time point.
const STEADY: i64 = 1_000_000;

impl Trace {
    /// `steady`: `A(STEADY, 0)` at every time point too.
    fn generate(seed: u64, n: usize, steady: bool) -> Trace {
        let mut rng = Lcg(seed);
        let mut trace = Trace { ts: BTreeMap::new(), a: BTreeMap::new() };
        let mut ts = 4000;
        for i in 0..n {
            let tp = FIRST_TP + i;
            ts += rng.below(4) as usize;
            trace.ts.insert(tp, ts);
            // x drifts upwards, so keys appear, recur for a while and die
            let mut facts: BTreeSet<(i64, i64)> = (0..rng.below(4))
                .map(|_| ((i / 4) as i64 + rng.below(6) as i64, rng.below(3) as i64))
                .collect();
            if tp == ISLAND {
                // keys that recur above the island, so its late facts merge
                facts.extend([((i / 4) as i64 + 1, 0), ((i / 4) as i64 + 2, 1)]);
            }
            if steady {
                facts.insert((STEADY, 0));
            }
            trace.a.insert(tp, facts);
        }
        trace
    }

    fn lines(&self, tp: usize, out: &mut String, date: bool, facts: bool) {
        let ts = self.ts[&tp];
        if date {
            out.push_str(&format!("B, tp={tp}, ts={ts}, x0=0, x1=0\n"));
        }
        if facts {
            for (x, y) in &self.a[&tp] {
                out.push_str(&format!("A, tp={tp}, ts={ts}, x0={x}, x1={y}\n"));
            }
        }
    }

    /// The stdin input: windows of `WINDOW` time points, shuffled inside, each
    /// settled after its lines. Every time point carries a `B` fact, so every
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

    /// `ONCE [a,b] A(x,y)` at `t`.
    fn once(&self, t: usize, a: usize, b: usize) -> BTreeSet<(i64, i64)> {
        let ts_t = self.ts[&t];
        self.ts
            .range(..=t)
            .filter(|(_, &ts_s)| ts_t - ts_s >= a && ts_t - ts_s <= b)
            .flat_map(|(s, _)| self.a[s].iter().copied())
            .collect()
    }
}

#[derive(Clone, Copy)]
enum Agg {
    /// The plain ONCE: its tuples.
    None,
    Cnt,
    Sum,
    Max,
}

/// `z <- AGG x; y (...)`: one `(z, y)` per non-empty group, over distinct `x`.
fn aggregate(tuples: BTreeSet<(i64, i64)>, agg: Agg) -> BTreeSet<Vec<i64>> {
    if let Agg::None = agg {
        return tuples.into_iter().map(|(x, y)| vec![x, y]).collect();
    }
    let mut groups: BTreeMap<i64, BTreeSet<i64>> = BTreeMap::new();
    for (x, y) in tuples {
        groups.entry(y).or_default().insert(x);
    }
    groups
        .into_iter()
        .map(|(y, xs)| {
            let z = match agg {
                Agg::Cnt => xs.len() as i64,
                Agg::Sum => xs.iter().sum(),
                Agg::Max => *xs.iter().max().unwrap(),
                Agg::None => unreachable!(),
            };
            vec![z, y]
        })
        .collect()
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

fn check(formula: &str, a: usize, b: usize, agg: Agg) {
    check_traces(formula, a, b, agg, false);
}

fn check_traces(formula: &str, a: usize, b: usize, agg: Agg, steady: bool) {
    for seed in [1, 2] {
        let trace = Trace::generate(seed, 400, steady);
        let want: Verdicts = trace
            .ts
            .keys()
            .map(|&t| (t, aggregate(trace.once(t, a, b), agg)))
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
                    "{formula}, seed {seed}, steady {steady}, {claims:?} claims, -w {workers} -S {step}: \
                     verdicts differ at tps {wrong:?}, e.g. tp {}: expected {:?}, got {:?}",
                    wrong[0],
                    want.get(&wrong[0]),
                    got.get(&wrong[0])
                );
            }
        }
    }
}

#[test]
fn once_from_zero() {
    check("ONCE [0,5] A(x,y)", 0, 5, Agg::None);
}

#[test]
fn once_from_a_positive_lower_bound() {
    check("ONCE [2,9] A(x,y)", 2, 9, Agg::None);
}

#[test]
fn cnt_once_from_zero() {
    check("z <- CNT x; y (ONCE [0,5] A(x,y))", 0, 5, Agg::Cnt);
}

#[test]
fn sum_once_from_a_positive_lower_bound() {
    check("z <- SUM x; y (ONCE [2,9] A(x,y))", 2, 9, Agg::Sum);
}

/// A window of one timestamp: a key is due as soon as its last beta is read.
#[test]
fn max_once_over_one_timestamp() {
    check("z <- MAX x; y (ONCE [0,0] A(x,y))", 0, 0, Agg::Max);
}

/// A run that never breaks (`STEADY`) next to the churning keys: its window's
/// start stays where it began and is filed from its deciding beta instead.
#[test]
fn once_with_a_key_at_every_time_point() {
    check_traces("ONCE [0,5] A(x,y)", 0, 5, Agg::None, true);
    check_traces("ONCE [2,9] A(x,y)", 2, 9, Agg::None, true);
}

#[test]
fn cnt_once_with_a_key_at_every_time_point() {
    check_traces("z <- CNT x; y (ONCE [0,5] A(x,y))", 0, 5, Agg::Cnt, true);
}

/// The evaluation's j12 reproduction (round 2, dr-13). A at 0 carries no
/// timestamp, so its beta stays parked; 2 is dated 3 and emits (2,3) from the
/// beta at 1; a WATERMARK settles 0 to 6 without dating 0, which settles the
/// window of the run at 2; the date of 11 then places the beta at 0 into
/// position 2. The run had been removed, and (2,3) came twice at 2. With the
/// A facts under an anti-join, as the differential found it, and under CNT.
#[test]
fn a_parked_undated_beta_does_not_emit_a_removed_run_again() {
    let plain = "A, tp=0, x0=2, x1=3\n\
                 A, tp=1, ts=1, x0=2, x1=3\n\
                 A, tp=5, ts=7, x0=2, x1=1\n\
                 B, tp=2, ts=3, x0=2, x1=3\n\
                 >WATERMARK 7<\n\
                 B, tp=11, ts=19, x0=2, x1=2\n";
    let negated = "A, tp=0, x0=2, x1=3\n\
                   A, tp=1, ts=1, x0=2, x1=3\n\
                   >WATERMARK 1<\n\
                   A, tp=5, ts=7, x0=2, x1=1\n\
                   B, tp=2, ts=3, x0=2, x1=3\n\
                   >WATERMARK 7<\n\
                   B, tp=11, ts=19, x0=2, x1=2\n";
    let cases = [
        ("ONCE [1,3] A(x,y)", plain, vec![2, 3]),
        ("ONCE [1,3] (A(x,y) AND NOT B(x,y))", negated, vec![2, 3]),
        ("z <- CNT x; y (ONCE [1,3] A(x,y))", plain, vec![1, 3]),
    ];
    for (formula, input, tuple) in cases {
        let want: Verdicts = [(2, BTreeSet::from([tuple]))].into_iter().collect();
        for step in [1, 7] {
            // `run` fails on a verdict that comes twice
            assert_eq!(run(formula, input, 1, step), want, "{formula}, -S {step}");
        }
    }
}
