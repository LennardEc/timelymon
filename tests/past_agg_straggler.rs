//! Past aggregations behind a straggler: the verdict set equals an independent
//! per-tp evaluation of the formula on the whole trace. Regression for the
//! islands-aware release of `once_agg` / `since_agg`, which eroded a settled
//! region from its own first date while `owed_hulls` dilated the island below
//! it from that island's own date. The positions between the two were parked
//! outside every claim; once an upstream per-batch capability kept a data
//! island open past the end of the input, their release found no capability
//! and every verdict at ts(straggler) + window_end + 1 was dropped (tp 5 / 7 /
//! 7 on pf_straggler, 155 / 157 / 157 on pf_straggler_mid).
//!
//! Each case feeds a fixture on stdin (`-m 1 -S 1`), at one and four workers.
//! The reference reads the same fixture with set semantics and groups by `y`.

use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::process::{Command, Stdio};

type Pair = (i64, i64);
/// Per tp, the set of verdict tuples.
type Verdicts = BTreeMap<usize, BTreeSet<Vec<i64>>>;

struct Trace {
    /// tp -> ts, from facts and ELAPSED claims
    ts: BTreeMap<usize, usize>,
    /// predicate -> tp -> tuples
    facts: BTreeMap<String, BTreeMap<usize, BTreeSet<Pair>>>,
}

impl Trace {
    fn read(fixture: &str) -> (Trace, String) {
        let path = format!("{}/data/Regression/{}", env!("CARGO_MANIFEST_DIR"), fixture);
        let text = std::fs::read_to_string(&path).unwrap();
        let mut trace = Trace { ts: BTreeMap::new(), facts: BTreeMap::new() };
        for line in text.lines() {
            if let Some(claim) = line.strip_prefix(">ELAPSED ") {
                let claim = claim.trim_end_matches('<');
                let (tp, ts) = claim.split_once(" @ ").unwrap();
                trace.ts.insert(tp.trim().parse().unwrap(), ts.trim().parse().unwrap());
                continue;
            }
            // `A, tp=0, ts=0, x0=2, x1=1`
            let fields: Vec<&str> = line.split(", ").collect();
            if fields.len() != 5 {
                continue;
            }
            let value = |f: &str| f.split_once('=').unwrap().1.parse::<usize>().unwrap();
            let (tp, ts) = (value(fields[1]), value(fields[2]));
            let pair = (value(fields[3]) as i64, value(fields[4]) as i64);
            trace.ts.insert(tp, ts);
            trace
                .facts
                .entry(fields[0].to_string())
                .or_default()
                .entry(tp)
                .or_default()
                .insert(pair);
        }
        (trace, text)
    }

    fn at(&self, pred: &str, tp: usize) -> BTreeSet<Pair> {
        self.facts.get(pred).and_then(|m| m.get(&tp)).cloned().unwrap_or_default()
    }

    /// The tps `s <= t` with `a <= ts(t) - ts(s) <= b`.
    fn window(&self, t: usize, a: usize, b: usize) -> Vec<usize> {
        let ts_t = self.ts[&t];
        self.ts
            .range(..=t)
            .filter(|(_, &ts_s)| ts_t - ts_s >= a && ts_t - ts_s <= b)
            .map(|(&s, _)| s)
            .collect()
    }

    /// `ONCE [a,b] A(x,y)`
    fn once(&self, t: usize, a: usize, b: usize) -> BTreeSet<Pair> {
        self.window(t, a, b).into_iter().flat_map(|s| self.at("A", s)).collect()
    }

    /// `ONCE [a,b] (EXISTS u. (A(x,y) AND B(u,y)))`
    fn once_projected(&self, t: usize, a: usize, b: usize) -> BTreeSet<Pair> {
        self.window(t, a, b)
            .into_iter()
            .flat_map(|s| {
                let ys: BTreeSet<i64> = self.at("B", s).into_iter().map(|(_, y)| y).collect();
                self.at("A", s).into_iter().filter(move |(_, y)| ys.contains(y))
            })
            .collect()
    }

    /// `B(x,y) SINCE [a,b] A(x,y)`
    fn since(&self, t: usize, a: usize, b: usize) -> BTreeSet<Pair> {
        let mut out = BTreeSet::new();
        for s in self.window(t, a, b) {
            for v in self.at("A", s) {
                let lhs_holds = self
                    .ts
                    .range(s + 1..)
                    .take_while(|(&u, _)| u <= t)
                    .all(|(&u, _)| self.at("B", u).contains(&v));
                if lhs_holds {
                    out.insert(v);
                }
            }
        }
        out
    }
}

#[derive(Clone, Copy)]
enum Agg {
    Cnt,
    Sum,
}

/// `z <- AGG x; y (...)`: one `(z, y)` per non-empty group, over distinct `x`.
fn aggregate(tuples: BTreeSet<Pair>, agg: Agg) -> BTreeSet<Vec<i64>> {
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
            };
            vec![z, y]
        })
        .collect()
}

fn expected(trace: &Trace, eval: impl Fn(&Trace, usize) -> BTreeSet<Vec<i64>>) -> Verdicts {
    trace
        .ts
        .keys()
        .map(|&t| (t, eval(trace, t)))
        .filter(|(_, v)| !v.is_empty())
        .collect()
}

/// The verdicts of `formula` on `input`, fed on stdin.
fn run(formula: &str, input: &str, workers: usize) -> Verdicts {
    let sig = format!("{}/data/Linear/sig.sig", env!("CARGO_MANIFEST_DIR"));
    let workers = workers.to_string();
    let mut child = Command::new(env!("CARGO_BIN_EXE_timelymon"))
        .arg(formula)
        .args(["-s", &sig, "-m", "1", "-S", "1", "-w", &workers])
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

fn check(fixture: &str, formula: &str, eval: impl Fn(&Trace, usize) -> BTreeSet<Vec<i64>>) {
    let (trace, input) = Trace::read(fixture);
    let want = expected(&trace, eval);
    assert!(!want.is_empty(), "{formula} on {fixture}: vacuous reference");
    for workers in [1, 4] {
        let got = run(formula, &input, workers);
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
            "{formula} on {fixture} at {workers} workers: verdicts differ at tps {wrong:?}, \
             e.g. tp {}: expected {:?}, got {:?}",
            wrong[0],
            want.get(&wrong[0]),
            got.get(&wrong[0])
        );
    }
}

const FIXTURES: [&str; 2] = ["pf_straggler.csv", "pf_straggler_mid.csv"];

#[test]
fn cnt_once_over_a_projection() {
    for fx in FIXTURES {
        check(fx, "z <- CNT x; y (ONCE [0,4] (EXISTS u. (A(x,y) AND B(u,y))))", |tr, t| {
            aggregate(tr.once_projected(t, 0, 4), Agg::Cnt)
        });
    }
}

#[test]
fn cnt_once() {
    for fx in FIXTURES {
        check(fx, "z <- CNT x; y (ONCE [0,4] A(x,y))", |tr, t| {
            aggregate(tr.once(t, 0, 4), Agg::Cnt)
        });
    }
}

#[test]
fn sum_once_from_a_positive_lower_bound() {
    for fx in FIXTURES {
        check(fx, "z <- SUM x; y (ONCE [2,6] A(x,y))", |tr, t| {
            aggregate(tr.once(t, 2, 6), Agg::Sum)
        });
    }
}

#[test]
fn sum_since() {
    for fx in FIXTURES {
        check(fx, "z <- SUM x; y (B(x,y) SINCE [0,6] A(x,y))", |tr, t| {
            aggregate(tr.since(t, 0, 6), Agg::Sum)
        });
    }
}
