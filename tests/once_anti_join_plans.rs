//! `A AND NOT ONCE_I B` through the binary under its three plans: the default
//! asked join (ONCE's family asked by A's facts at their own time points), the
//! plain plan of ONCE followed by the anti-join (`--eager-asked-joins`), and
//! the fused anti-join of `--merged-connectives`, which takes the asked join
//! too. Each case runs line by line (`-l`, stdin), reading after which input
//! line each verdict and each SETTLED line appears (`Event count n`). The
//! verdicts are the same under every plan at one and two workers; none comes
//! after the SETTLED line that covers its time point; and at one worker the
//! asked join gives each verdict no later than the plain plan does.
//!
//! The asked join owes only the time points where it may still emit: where
//! the asker is live and where a question waits. So it settles a time point
//! without a question while a time point below it is still live, which the
//! operators above it read (a count, an outer anti-join), and so do the
//! SETTLED lines. It keeps that set to 8 stretches below an open one
//! (`OWED_STRETCHES`), and owes more than it once the time points form more
//! stretches; the plain plan keeps every stretch. So on a fragmented asker
//! it settles some time points later than the plain plan, and the operators
//! above it give their verdicts there later too: on the fragmented trace
//! below, 23 of its 101 time points. Its own verdicts come no later.

mod common;

use std::collections::BTreeMap;

use common::{capped_run, time_points};

/// (time point, rendered valuation) -> the input line after which it came.
type Timed = BTreeMap<(usize, String), usize>;

/// What a lockstep run printed: each verdict and each time point's SETTLED
/// line with the input line it followed (`usize::MAX`: at the end of input).
struct Lockstep {
    verdicts: Timed,
    settled: BTreeMap<usize, usize>,
}

/// One lockstep run of `formula` over the signature file `sig` on `input`,
/// with the flags `flags`. Checks that each verdict comes once, and before
/// its SETTLED line, and that each time point is settled once.
fn lockstep_run(formula: &str, sig: &str, input: &str, workers: &str, flags: &[&str]) -> Lockstep {
    let mut args = vec!["-w", workers, "-m", "1", "-l"];
    args.extend(flags);
    let run = capped_run(formula, sig, &args, input, "60");
    assert_eq!(run.code, Some(0), "`{formula}` {flags:?} -w {workers}: {}", run.stderr);
    let (mut verdicts, mut pending) = (Timed::new(), Vec::new());
    let (mut settled, mut pending_settled) = (BTreeMap::new(), Vec::new());
    for line in run.stdout.lines() {
        if let Some(n) = line.strip_prefix("Event count ") {
            let n: usize = n.trim().parse().unwrap();
            for verdict in pending.drain(..) {
                assert!(verdicts.insert(verdict, n).is_none(), "`{formula}` {flags:?}: a verdict twice");
            }
            for tp in pending_settled.drain(..) {
                assert!(settled.insert(tp, n).is_none(), "`{formula}` {flags:?}: {tp} settled twice");
            }
            continue;
        }
        let Some((valuation, tps)) = line.split_once(": Time point(s) ") else { continue };
        if valuation == "SETTLED" {
            pending_settled.extend(time_points(tps));
            continue;
        }
        for tp in time_points(tps) {
            let after = settled.contains_key(&tp) || pending_settled.contains(&tp);
            assert!(!after, "`{formula}` {flags:?} -w {workers}: {valuation} at {tp} after its SETTLED line");
            pending.push((tp, valuation.to_string()));
        }
    }
    // What is printed after the last line (at the end of input) comes last.
    let end = usize::MAX;
    for verdict in pending {
        assert!(verdicts.insert(verdict, end).is_none(), "`{formula}` {flags:?}: a verdict twice");
    }
    for tp in pending_settled {
        assert!(settled.insert(tp, end).is_none(), "`{formula}` {flags:?}: {tp} settled twice");
    }
    Lockstep { verdicts, settled }
}

/// The verdicts of `lockstep_run`.
fn lockstep(formula: &str, sig: &str, input: &str, workers: &str, flags: &[&str]) -> Timed {
    lockstep_run(formula, sig, input, workers, flags).verdicts
}

fn verdicts(t: &Timed) -> Vec<(usize, String)> {
    t.keys().cloned().collect()
}

/// The three plans agree at one and two workers, and at one worker the
/// asked join is never later than the plain plan. Returns the verdicts.
fn check(formula: &str, sig: &str, input: &str) -> Timed {
    let asked = lockstep(formula, sig, input, "1", &[]);
    let plain = lockstep(formula, sig, input, "1", &["--eager-asked-joins"]);
    let merged = lockstep(formula, sig, input, "1", &["--merged-connectives"]);
    assert_eq!(verdicts(&asked), verdicts(&plain), "`{formula}`: the asked join and the plain plan");
    assert_eq!(verdicts(&merged), verdicts(&plain), "`{formula}`: the fused plan and the plain plan");
    for flags in [&[][..], &["--eager-asked-joins"][..], &["--merged-connectives"][..]] {
        let two = lockstep(formula, sig, input, "2", flags);
        assert_eq!(verdicts(&two), verdicts(&plain), "`{formula}` {flags:?} at two workers");
    }
    for (verdict, line) in &asked {
        let plain_line = plain[verdict];
        assert!(*line <= plain_line, "`{formula}`: {verdict:?} after line {line} asked, {plain_line} plain");
    }
    asked
}

/// The asked plan against the plain one, also above the join: equal
/// verdicts at one and two workers, and at one worker every verdict and,
/// with `settled_too`, every SETTLED line no later than the plain plan's
/// (where the owed set keeps within its bound). Returns both runs at one
/// worker.
fn check_per_point(formula: &str, sig: &str, input: &str, settled_too: bool) -> (Lockstep, Lockstep) {
    let asked = lockstep_run(formula, sig, input, "1", &[]);
    let plain = lockstep_run(formula, sig, input, "1", &["--eager-asked-joins"]);
    assert_eq!(verdicts(&asked.verdicts), verdicts(&plain.verdicts), "`{formula}`: the asked join and the plain plan");
    for flags in [&[][..], &["--eager-asked-joins"][..]] {
        let two = lockstep(formula, sig, input, "2", flags);
        assert_eq!(verdicts(&two), verdicts(&plain.verdicts), "`{formula}` {flags:?} at two workers");
    }
    if settled_too {
        for (verdict, line) in &asked.verdicts {
            let plain_line = plain.verdicts[verdict];
            assert!(*line <= plain_line, "`{formula}`: {verdict:?} after line {line} asked, {plain_line} plain");
        }
        for (tp, plain_line) in &plain.settled {
            let line = asked.settled.get(tp).copied().unwrap_or(usize::MAX);
            assert!(line <= *plain_line, "`{formula}`: {tp} settled after line {line} asked, {plain_line} plain");
        }
    }
    (asked, plain)
}

fn repo(path: &str) -> String {
    format!("{}/{path}", env!("CARGO_MANIFEST_DIR"))
}

/// The cases of past_window_dated_boundary.rs: a late fact below the
/// question's time point that lies outside its window, inside it, and below a
/// time point without its timestamp. The verdict lines are those the plain
/// plan pins there (5, none, 5).
#[test]
fn the_dated_boundary_cases() {
    let dir = std::env::temp_dir().join(format!("tm_once_anti_join_{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let sig = dir.join("pq.sig");
    std::fs::write(&sig, "p(x:int)\nq(x:int)\n").unwrap();
    let sig = sig.to_str().unwrap();
    let formula = "p(x) AND NOT ONCE[1,60] q(x)";
    let outside = "q, tp=0, ts=10, x=7\nq, tp=1, ts=50, x=5\n>ELAPSED 1<\np, tp=2, ts=100, x=1\n>ELAPSED 2<\nq, tp=0, ts=10, x=8\n>ELAPSED 0<\n";
    let inside = "q, tp=0, ts=45, x=7\nq, tp=1, ts=50, x=5\n>ELAPSED 1<\np, tp=2, ts=100, x=1\n>ELAPSED 2<\nq, tp=0, ts=45, x=1\n>ELAPSED 0<\n";
    let undated = "q, tp=1, ts=50, x=5\n>ELAPSED 1<\np, tp=2, ts=100, x=1\n>ELAPSED 2<\nq, tp=0, ts=10, x=8\n>ELAPSED 0<\n";
    let one = |line| Timed::from([((2, "(1)".to_string()), line)]);
    assert_eq!(check(formula, sig, outside), one(5));
    assert_eq!(check(formula, sig, inside), Timed::new());
    assert_eq!(check(formula, sig, undated), one(5));
}

/// once-2's fixture: late facts below settled time points.
#[test]
fn the_late_fact_fixture() {
    let input = std::fs::read_to_string(repo("data/Regression/pf_straggler.csv")).unwrap();
    let sig = repo("data/Regression/pf_straggler.sig");
    for formula in ["A(x0,x1) AND NOT (ONCE [0,3] B(x0,x1))", "A(x0,x1) AND NOT (ONCE [1,2] B(x0,x1))"] {
        assert!(!check(formula, &sig, &input).is_empty(), "`{formula}`: no verdict");
    }
}

/// A random trace with watermarks: bounded and unbounded windows.
#[test]
fn the_random_watermarked_fixture() {
    let input = std::fs::read_to_string(repo("data/OpenBugs/t11_rand.csv")).unwrap();
    let sig = repo("data/Linear/sig.sig");
    for formula in [
        "A(x0,x1) AND NOT (ONCE [1,3] B(x0,x1))",
        "A(x0,x1) AND NOT (ONCE [0,0] B(x0,x1))",
        "A(x0,x1) AND NOT (ONCE [0,*) B(x0,x1))",
        "A(x0,x1) AND NOT (ONCE [2,*) B(x0,x1))",
    ] {
        check(formula, &sig, &input);
    }
}

/// The user's example of a gap: ts = tp, one ELAPSED per time point, B(1)
/// at 1 and A(2) at 6, tp 0's line and claim last.
const GAP_TRACE: &str = "B, tp=1, ts=1, x=1\n>ELAPSED 1<\ntp=2, ts=2\n>ELAPSED 2<\ntp=3, ts=3\n>ELAPSED 3<\ntp=4, ts=4\n>ELAPSED 4<\ntp=5, ts=5\n>ELAPSED 5<\nA, tp=6, ts=6, x=2\n>ELAPSED 6<\ntp=0, ts=0\n>ELAPSED 0<\n";

/// A signature file `A(x:int)`, `B(x:int)` of this test's own.
fn ab_sig(name: &str) -> String {
    let dir = std::env::temp_dir().join(format!("tm_once_anti_join_{}_{name}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let sig = dir.join("ab.sig");
    std::fs::write(&sig, "A(x:int)\nB(x:int)\n").unwrap();
    sig.to_str().unwrap().to_string()
}

/// The asked join settles per time point. On the gap trace it owes 0 and
/// everything from 7 on once tp 6 is claimed, so tps 1 to 5 settle as they
/// are claimed, and 6 with its claim, while tp 0 is live; a count over the
/// join gives its 0 there at once. On pf_straggler (tp 0 never claimed) it
/// prints a SETTLED line wherever the plain plan does, no later. Above the
/// join (a count, an outer anti-join) the verdicts are the plain plan's, and
/// none comes later.
#[test]
fn the_asked_join_settles_per_time_point() {
    let sig = ab_sig("gap");
    let count = "c <- CNT x; (A(x) AND NOT ONCE[0,3] B(x))";
    for formula in ["A(x) AND NOT ONCE[0,3] B(x)", count, "B(x) AND NOT (A(x) AND NOT ONCE[0,3] B(x))"] {
        let (asked, _) = check_per_point(formula, &sig, GAP_TRACE, true);
        let expected: BTreeMap<usize, usize> = (1..=5).map(|tp| (tp, 2 * tp)).chain([(6, 12)]).collect();
        let during: BTreeMap<usize, usize> = asked.settled.iter().filter(|(tp, _)| **tp != 0).map(|(tp, line)| (*tp, *line)).collect();
        assert_eq!(during, expected, "`{formula}`: the SETTLED lines while tp 0 is live");
        if formula == count {
            let counts: BTreeMap<(usize, String), usize> =
                asked.verdicts.iter().filter(|((tp, _), _)| *tp != 0).map(|(v, line)| (v.clone(), *line)).collect();
            let mut pinned: Timed = (1..=5).map(|tp| ((tp, "(0)".to_string()), 2 * tp)).collect();
            pinned.insert((6, "(1)".to_string()), 12);
            assert_eq!(counts, pinned, "the counts while tp 0 is live");
        }
    }
    let input = std::fs::read_to_string(repo("data/Regression/pf_straggler.csv")).unwrap();
    let sig = repo("data/Regression/pf_straggler.sig");
    for formula in [
        "A(x0,x1) AND NOT (ONCE [0,3] B(x0,x1))",
        "c <- CNT x1; x0 (A(x0,x1) AND NOT (ONCE [0,3] B(x0,x1)))",
        "c <- CNT x0; (EXISTS x1. (A(x0,x1) AND NOT (ONCE [0,3] B(x0,x1))))",
        "C(x0,x1) AND NOT (A(x0,x1) AND NOT (ONCE [0,3] B(x0,x1)))",
    ] {
        let (asked, plain) = check_per_point(formula, &sig, &input, true);
        assert!(!asked.verdicts.is_empty(), "`{formula}`: no verdict");
        assert!(asked.settled.len() >= plain.settled.len(), "`{formula}`: {} SETTLED time points asked, {} plain", asked.settled.len(), plain.settled.len());
    }
}

/// The stress shape: A at every 8th time point with a value no B carries,
/// B at every 3rd, one ELAPSED per time point, tp 0's line and claim last.
fn sparse_trace(n: usize) -> String {
    let mut out = String::new();
    for tp in 1..=n {
        if tp % 8 == 0 {
            out.push_str(&format!("A, tp={tp}, ts={tp}, x={}\n", 1000 + tp));
        } else if tp % 3 == 0 {
            out.push_str(&format!("B, tp={tp}, ts={tp}, x={}\n", (tp / 3) % 5));
        } else {
            out.push_str(&format!("tp={tp}, ts={tp}\n"));
        }
        out.push_str(&format!(">ELAPSED {tp}<\n"));
    }
    out.push_str("tp=0, ts=0\n>ELAPSED 0<\n");
    out
}

/// The asked join keeps few owed stretches: on the stress shape every
/// question waits for tp 0 (no window erodes, or none reaches it), so the
/// owed set would have a stretch per question; it keeps 8 below its open
/// one (tp 0 and the questions at 8 to 56) and owes everything from the
/// 8th question on (64). So
/// before tp 0's lines exactly the time points of 1..63 without a question
/// are settled. The verdicts are the plain plan's at one and two workers;
/// the ONCE joins print at least as many SETTLED lines before tp 0's as the
/// plain plan, which settles nothing there. The NOT SINCE join answers by
/// the prefix alone, so its verdicts are only compared as sets.
#[test]
fn the_asked_join_keeps_few_owed_stretches() {
    let n = 2000;
    let input = sparse_trace(n);
    let sig = ab_sig("sparse");
    let before_tp0 = 2 * n;
    let expected: Vec<usize> = (1..64).filter(|tp| tp % 8 != 0).collect();
    for (formula, once) in [
        ("A(x) AND NOT ONCE[0,*) B(x)", true),
        ("c <- CNT x; (A(x) AND NOT ONCE[0,*) B(x))", true),
        ("A(x) AND ((NOT B(x)) SINCE [0,3] B(x))", false),
    ] {
        let (asked, plain) = check_per_point(formula, &sig, &input, once);
        let early = |run: &Lockstep| run.settled.iter().filter(|(_, line)| **line <= before_tp0).map(|(tp, _)| *tp).collect::<Vec<_>>();
        if once {
            assert!(early(&asked).len() >= early(&plain).len(), "`{formula}`: {} early SETTLED time points asked, {} plain", early(&asked).len(), early(&plain).len());
        }
        assert_eq!(early(&asked), expected, "`{formula}`: the time points settled before tp 0's lines");
    }
}

/// The fragmented asker: ts = tp, A at every time point with x = tp % 3, B
/// at every 4th with x = (tp / 4) % 3, one ELAPSED per time point. Tp 0's
/// claim comes last, and those of every 6th time point from 24 to 78 come
/// after tp `n`'s, in ascending order. Returns the trace and the input line
/// of each time point's claim.
fn fragmented_trace(n: usize) -> (String, BTreeMap<usize, usize>) {
    let late: Vec<usize> = (24..=78).step_by(6).collect();
    let (mut out, mut lines, mut claims) = (String::new(), 0, BTreeMap::new());
    let mut line = |out: &mut String, text: String| {
        out.push_str(&text);
        lines += 1;
        lines
    };
    for tp in 0..=n {
        line(&mut out, format!("A, tp={tp}, ts={tp}, x={}\n", tp % 3));
        if tp % 4 == 0 {
            line(&mut out, format!("B, tp={tp}, ts={tp}, x={}\n", (tp / 4) % 3));
        }
        if tp != 0 && !late.contains(&tp) {
            claims.insert(tp, line(&mut out, format!(">ELAPSED {tp}<\n")));
        }
    }
    for tp in late.into_iter().chain([0]) {
        claims.insert(tp, line(&mut out, format!(">ELAPSED {tp}<\n")));
    }
    (out, claims)
}

/// Past the bound the asked join settles later than the plain plan. On the
/// fragmented asker the late time points and the questions their windows
/// hold back (ONCE [0,3]) owe the stretches [0,3], [24,27], ..., [78,81]:
/// more than 8. The owed set keeps [0,3] to [60,63] and owes everything from
/// 66 on, though the plain plan settles 70, 71, 76, 77 and 82 to 100 at
/// their own claims. Only once the late claims of 24, 30 and 36 free stretch
/// after stretch below does the tail rise past them: to 72, 78 and the end
/// of the trace, so the asked plan settles 70 and 71 at 24's late claim, 76
/// and 77 at 30's, and 82 to 100 at 36's, and a count over the join gives
/// its counts there with them. Kept apart, those time points would settle
/// at their own claims: the bound alone holds them back. Every other
/// SETTLED line, and every verdict of the join itself, comes where the plain
/// plan's does; the verdicts are the plain plan's at one and two workers.
#[test]
fn past_the_bound_a_fragmented_asker_settles_later() {
    let n = 100;
    let (input, claims) = fragmented_trace(n);
    let sig = ab_sig("fragmented");
    let join = "A(x) AND NOT ONCE[0,3] B(x)";
    let count = "c <- CNT x; (A(x) AND NOT ONCE[0,3] B(x))";
    let freed_by = |tp: usize| match tp {
        70 | 71 => Some(24),
        76 | 77 => Some(30),
        82.. => Some(36),
        _ => None,
    };
    for formula in [join, count] {
        let (asked, plain) = check_per_point(formula, &sig, &input, false);
        assert_eq!(plain.settled.len(), n + 1, "`{formula}`: every time point is settled");
        let mut later = Vec::new();
        for (tp, plain_line) in &plain.settled {
            let line = asked.settled[tp];
            if line != *plain_line {
                later.push(*tp);
            }
            match freed_by(*tp) {
                Some(late) => {
                    assert_eq!(*plain_line, claims[tp], "`{formula}`: {tp} settled by the plain plan at its claim");
                    assert_eq!(line, claims[&late], "`{formula}`: {tp} settled by the asked plan at {late}'s late claim");
                }
                None => assert_eq!(line, *plain_line, "`{formula}`: {tp} settled where the plain plan settles it"),
            }
        }
        assert_eq!(later.len(), 23, "`{formula}`: the time points settled later, {later:?}");
        for (verdict, line) in &asked.verdicts {
            let plain_line = plain.verdicts[verdict];
            match freed_by(verdict.0).filter(|_| formula == count) {
                Some(late) => assert_eq!(*line, claims[&late], "`{formula}`: the count {verdict:?}"),
                None => assert_eq!(*line, plain_line, "`{formula}`: {verdict:?}"),
            }
        }
    }
}
