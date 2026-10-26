//! Multi-worker stress for the relational owed set once the input tails are
//! gone (`relational_owed`): both anti-joins and the cross product, plain and
//! under a projection, at four workers on `data/OpenBugs/t11_rand.csv`.
//!
//! At end of input with four workers, messages still in flight leave islands
//! on an operator's inputs after both open tails have closed. Folding those
//! islands into the `eos` fallback lost their claims, so the operator's later
//! emission at such a time-point was relabelled upward (the waiver bucket of
//! the partitioned send, `OutputStage`), and a projection behind the
//! exchange could clean the time-point up before the relabelled batch arrived
//! and print the verdict again. Measured before the fix, under load: waivers
//! in about one run in eight for `A AND NOT B` and one in twelve for the
//! cross product, and duplicate verdicts for the closed projection in about
//! one run in a thousand.
//!
//! Each shape runs several times on parallel threads (the races need
//! contention), with `TIMELYMON_COVERPROBE` on: a run fails on any
//! `[WAIVER]`, `[CLAMP]` or `[DROPPED]` line, a nonzero exit, a verdict printed
//! twice, or a verdict set different from a direct evaluation of the fixture.

use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::process::{Command, Stdio};

const FIXTURE: &str = "data/OpenBugs/t11_rand.csv";
const THREADS: usize = 4;
const RUNS_PER_THREAD: usize = 10;

type Pair = (i64, i64);
/// (tp, tuple) -> how often it was printed
type Printed = BTreeMap<(usize, Vec<i64>), usize>;

/// predicate -> tp -> tuples. The fixture is in time-point order with a
/// watermark after every time-point, so nothing in it is late.
struct Trace(BTreeMap<String, BTreeMap<usize, BTreeSet<Pair>>>);

impl Trace {
    fn read() -> (Trace, String) {
        let path = format!("{}/{}", env!("CARGO_MANIFEST_DIR"), FIXTURE);
        let text = std::fs::read_to_string(&path).unwrap();
        let mut facts: BTreeMap<String, BTreeMap<usize, BTreeSet<Pair>>> = BTreeMap::new();
        for line in text.lines() {
            // `A, tp=0, ts=1, x0=7, x1=8`; watermark lines have one field
            let fields: Vec<&str> = line.split(", ").collect();
            if fields.len() != 5 {
                continue;
            }
            let value = |f: &str| f.split_once('=').unwrap().1.parse::<i64>().unwrap();
            facts
                .entry(fields[0].to_string())
                .or_default()
                .entry(value(fields[1]) as usize)
                .or_default()
                .insert((value(fields[3]), value(fields[4])));
        }
        (Trace(facts), text)
    }

    fn at(&self, pred: &str, tp: usize) -> BTreeSet<Pair> {
        self.0.get(pred).and_then(|m| m.get(&tp)).cloned().unwrap_or_default()
    }

    fn tps(&self) -> BTreeSet<usize> {
        self.0.values().flat_map(|m| m.keys().copied()).collect()
    }
}

/// The verdicts of `formula` and the cover-probe lines it printed.
fn run(formula: &str, input: &str, workers: usize, step: usize) -> Result<(Printed, Vec<String>), String> {
    let sig = format!("{}/data/Linear/sig.sig", env!("CARGO_MANIFEST_DIR"));
    let mut child = Command::new(env!("CARGO_BIN_EXE_timelymon"))
        .arg(formula)
        .args(["-s", &sig, "-m", "1", "-S", &step.to_string(), "-w", &workers.to_string()])
        .env("TIMELYMON_COVERPROBE", "1")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("timelymon binary");
    let mut stdin = child.stdin.take().unwrap();
    let input = input.to_string();
    let writer = std::thread::spawn(move || stdin.write_all(input.as_bytes()));
    let out = child.wait_with_output().unwrap();
    writer.join().unwrap().unwrap();
    if !out.status.success() {
        return Err(format!("exit {:?}", out.status));
    }
    let probe: Vec<String> = String::from_utf8_lossy(&out.stderr)
        .lines()
        .filter(|l| l.starts_with("[WAIVER]") || l.starts_with("[CLAMP]") || l.starts_with("[DROPPED]"))
        .map(str::to_string)
        .collect();
    let mut printed = Printed::new();
    // `(3,1): Time point(s) 4-6, 9`, `(): Time point(s) 6`; SETTLED lines carry no tuple
    for line in String::from_utf8(out.stdout).unwrap().lines() {
        let Some(rest) = line.strip_prefix('(') else { continue };
        let (tuple, tps) = rest.split_once("): Time point(s) ").unwrap();
        let tuple: Vec<i64> = tuple
            .split(',')
            .map(str::trim)
            .filter(|v| !v.is_empty())
            .map(|v| v.parse().unwrap())
            .collect();
        for part in tps.split(',').map(str::trim).filter(|p| !p.is_empty()) {
            let (lo, hi): (usize, usize) = match part.split_once('-') {
                Some((lo, hi)) => (lo.parse().unwrap(), hi.parse().unwrap()),
                None => (part.parse().unwrap(), part.parse().unwrap()),
            };
            for t in lo..=hi {
                *printed.entry((t, tuple.clone())).or_default() += 1;
            }
        }
    }
    Ok((printed, probe))
}

fn expected(trace: &Trace, eval: &dyn Fn(&Trace, usize) -> BTreeSet<Vec<i64>>) -> BTreeSet<(usize, Vec<i64>)> {
    trace
        .tps()
        .into_iter()
        .flat_map(|t| eval(trace, t).into_iter().map(move |v| (t, v)))
        .collect()
}

/// Every failing run of `formula`, as text; empty when all pass.
fn stress(formula: &'static str, eval: &dyn Fn(&Trace, usize) -> BTreeSet<Vec<i64>>) -> Vec<String> {
    let (trace, input) = Trace::read();
    let want = expected(&trace, eval);
    assert!(!want.is_empty(), "{formula}: vacuous reference");

    // one worker first: the reference must hold where no race can occur
    let (printed, probe) = run(formula, &input, 1, 1).unwrap();
    let got: BTreeSet<(usize, Vec<i64>)> = printed.keys().cloned().collect();
    assert_eq!(got, want, "{formula} at one worker differs from the direct evaluation");
    assert!(probe.is_empty(), "{formula} at one worker: {probe:?}");

    let handles: Vec<_> = (0..THREADS)
        .map(|th| {
            let input = input.clone();
            let want = want.clone();
            std::thread::spawn(move || {
                let mut failures = Vec::new();
                for r in 0..RUNS_PER_THREAD {
                    let step = if (th + r) % 2 == 0 { 1 } else { 7 };
                    let ctx = format!("{formula} -w 4 -S {step} (thread {th}, run {r})");
                    match run(formula, &input, 4, step) {
                        Err(e) => failures.push(format!("{ctx}: {e}")),
                        Ok((printed, probe)) => {
                            if let Some(first) = probe.first() {
                                failures.push(format!("{ctx}: {} cover-probe lines, e.g. {first}", probe.len()));
                            }
                            let twice: Vec<_> = printed.iter().filter(|(_, n)| **n > 1).map(|(k, _)| k).collect();
                            if !twice.is_empty() {
                                failures.push(format!("{ctx}: printed more than once: {twice:?}"));
                            }
                            let got: BTreeSet<(usize, Vec<i64>)> = printed.keys().cloned().collect();
                            if got != want {
                                let missing: Vec<_> = want.difference(&got).take(5).collect();
                                let extra: Vec<_> = got.difference(&want).take(5).collect();
                                failures.push(format!("{ctx}: missing {missing:?}, extra {extra:?}"));
                            }
                        }
                    }
                }
                failures
            })
        })
        .collect();
    handles.into_iter().flat_map(|h| h.join().unwrap()).collect()
}

fn check(formula: &'static str, eval: &dyn Fn(&Trace, usize) -> BTreeSet<Vec<i64>>) {
    let failures = stress(formula, eval);
    assert!(
        failures.is_empty(),
        "{} of {} runs failed:\n{}",
        failures.len(),
        THREADS * RUNS_PER_THREAD,
        failures.join("\n")
    );
}

fn pair(p: &Pair) -> Vec<i64> {
    vec![p.0, p.1]
}

/// `anti_join` on equal attributes: the paired store
#[test]
fn anti_join_paired_keeps_its_island_claims_at_four_workers() {
    check("A(x0,x1) AND NOT B(x0,x1)", &|tr, t| {
        tr.at("A", t).difference(&tr.at("B", t)).map(pair).collect()
    });
}

/// `anti_join`: the negated side binds x0 only
#[test]
fn anti_join_keeps_its_island_claims_at_four_workers() {
    check("A(x0,x1) AND NOT (EXISTS x2. B(x0,x2))", &|tr, t| {
        let b: BTreeSet<i64> = tr.at("B", t).iter().map(|p| p.0).collect();
        tr.at("A", t).iter().filter(|p| !b.contains(&p.0)).map(pair).collect()
    });
}

/// The duplicate-verdict reproduction: a closed projection behind the
/// exchange cleans a time-point up once its frontier passes it.
#[test]
fn closed_projection_over_an_anti_join_prints_each_verdict_once() {
    check("EXISTS x0. EXISTS x1. (A(x0,x1) AND NOT B(x0,x1))", &|tr, t| {
        if tr.at("A", t).difference(&tr.at("B", t)).next().is_some() {
            BTreeSet::from([vec![]])
        } else {
            BTreeSet::new()
        }
    });
}

/// `cross_product`
#[test]
fn cross_product_keeps_its_island_claims_at_four_workers() {
    check("A(x0,x1) AND B(x2,x3)", &|tr, t| {
        let b = tr.at("B", t);
        tr.at("A", t)
            .iter()
            .flat_map(|a| b.iter().map(move |b| vec![a.0, a.1, b.0, b.1]))
            .collect()
    });
}

/// `cross_product` behind a projection
#[test]
fn projection_over_a_cross_product_prints_each_verdict_once() {
    check("EXISTS x1. EXISTS x3. (A(x0,x1) AND B(x2,x3))", &|tr, t| {
        let b = tr.at("B", t);
        tr.at("A", t)
            .iter()
            .flat_map(|a| b.iter().map(move |b| vec![a.0, b.0]))
            .collect()
    });
}
