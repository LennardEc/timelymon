use super::*;
use std::collections::HashMap as StdMap;

#[derive(Clone, Debug, PartialEq)]
enum Out {
    Line(String),
    Claim(Claim),
    Violation(ViolationRec),
}

#[derive(Default)]
struct VecSink {
    out: Vec<Out>,
}

impl GenSink for VecSink {
    fn line(&mut self, line: &str) -> std::io::Result<()> {
        self.out.push(Out::Line(line.to_string()));
        Ok(())
    }
    fn claim(&mut self, claim: &Claim) -> std::io::Result<()> {
        self.out.push(Out::Claim(claim.clone()));
        Ok(())
    }
    fn violation(&mut self, v: &ViolationRec) -> std::io::Result<()> {
        self.out.push(Out::Violation(v.clone()));
        Ok(())
    }
}

impl VecSink {
    fn claim_texts(&self) -> Vec<String> {
        self.out
            .iter()
            .filter_map(|o| match o {
                Out::Claim(c) => Some(c.text.clone()),
                _ => None,
            })
            .collect()
    }
    /// The trace as a monitor would read it: lines and claims interleaved.
    fn trace(&self) -> Vec<String> {
        self.out
            .iter()
            .filter_map(|o| match o {
                Out::Line(l) => Some(l.clone()),
                Out::Claim(c) => Some(c.text.clone()),
                Out::Violation(_) => None,
            })
            .collect()
    }
}

fn fact(tp: usize, ts: usize) -> String {
    format!("e, tp={tp}, ts={ts}, x=1")
}

fn ok_input(v: &[(String, u64)]) -> impl Iterator<Item = Result<(String, u64), String>> + '_ {
    v.iter().cloned().map(Ok)
}

fn run(stream: &[(String, u64)], u: Universe, cfg: &GenConfig) -> (VecSink, GenReport) {
    let mut sink = VecSink::default();
    let report = run_generate(ok_input(stream), u, cfg, &mut sink).expect("generate");
    (sink, report)
}

fn elapsed_only() -> GenConfig {
    GenConfig { emit_elapsed: true, ..Default::default() }
}

#[test]
fn classifies_facts_and_claims() {
    assert_eq!(classify("edit, tp=5, ts=6, a=1"), Line::Data { tp: 5, ts: 6, pred: "edit" });
    assert_eq!(classify("12'edit, tp=5, ts=6"), Line::Data { tp: 5, ts: 6, pred: "edit" });
    // the predicate name as the monitor reads it
    assert_eq!(classify("edit , tp=5, ts=6"), Line::Data { tp: 5, ts: 6, pred: "edit" });
    assert_eq!(classify("2fa, tp=5, ts=6"), Line::Data { tp: 5, ts: 6, pred: "2fa" });
    assert_eq!(classify("edit, tp=5"), Line::Untimed { tp: 5 });
    // a timestamp line names its time point and timestamp, with no predicate
    assert_eq!(classify("tp=5, ts=6"), Line::Data { tp: 5, ts: 6, pred: "" });
    assert_eq!(classify("12' tp = 5 , ts = 6"), Line::Data { tp: 5, ts: 6, pred: "" });
    for (s, want) in [
        ("watermark 7", ClaimLine::Watermark(7)),
        (">WATERMARK 7<", ClaimLine::Watermark(7)),
        ("3'watermark -2", ClaimLine::Watermark(-2)),
        ("elapsed 4", ClaimLine::Elapsed(4)),
        (">elapsed 4<", ClaimLine::Elapsed(4)),
    ] {
        assert_eq!(classify(s), Line::Claim(want), "{s}");
    }
    for s in ["elapsed 4 @ 9", ">elapsed 4@9<"] {
        assert_eq!(classify(s), Line::Refused(crate::parser::csv_parser::ELAPSED_WITH_TIMESTAMP), "{s}");
    }
    for s in ["watermarks 5", "watermark", "watermark 5x", "elapsed", "elapsed @ 9", "elapsed 4 @", "", "nothing here", "tp=5", "tp=5, ts=6, a=1"] {
        assert_eq!(classify(s), Line::Other, "{s}");
    }
}

/// The decorated spelling round-trips through the claim parser and through
/// the monitor's own line parser.
#[test]
fn claim_line_display_round_trips() {
    use crate::parser::csv_parser::{parser_extended_wrapper, ParserReturn};
    for c in [
        ClaimLine::Watermark(0),
        ClaimLine::Watermark(-3),
        ClaimLine::Watermark(1_789_000_000),
        ClaimLine::Elapsed(0),
        ClaimLine::Elapsed(41),
    ] {
        let text = c.to_string();
        assert_eq!(parse_claim_line(&text), Ok(Some(c)), "{text}");
        let monitor = match c {
            ClaimLine::Watermark(w) => ParserReturn::Watermark(w),
            ClaimLine::Elapsed(tp) => ParserReturn::Elapsed(tp),
        };
        assert_eq!(parser_extended_wrapper(&text), monitor, "{text}");
    }
    assert_eq!(ClaimLine::Watermark(7).to_string(), ">WATERMARK 7<");
    assert_eq!(ClaimLine::Elapsed(4).to_string(), ">ELAPSED 4<");
}

#[test]
fn arrival_claims_follow_receipt_order() {
    // tp 102 is received before tp 100, so it settles first: out of order in tp
    let s = vec![(fact(102, 102), 1000), (fact(100, 100), 1500), (fact(104, 104), 5000)];
    let cfg = GenConfig { arrival_grace_ms: Some(1000), ..elapsed_only() };
    let (sink, r) = run(&s, Universe::seconds(100, 110, &[]).unwrap(), &cfg);
    let claims: Vec<&Claim> = sink.out.iter().filter_map(|o| if let Out::Claim(c) = o { Some(c) } else { None }).collect();
    assert_eq!(claims.len(), 2);
    assert_eq!((claims[0].text.as_str(), claims[0].pos, claims[0].utter_ms), (">ELAPSED 102<", 2, 2000));
    assert_eq!((claims[1].text.as_str(), claims[1].pos, claims[1].utter_ms), (">ELAPSED 100<", 2, 2500));
    // empty seconds are never claimed by this rule; 104's timer outlives the trace
    assert_eq!(r.open_at_eof, 8);
    assert_eq!(r.total_violations(), 0);
}

#[test]
fn straggler_beyond_the_grace_violates_once() {
    // deadline 2000: the fact at exactly 2000 is in time, the one at 2001 is not
    let s = vec![(fact(100, 100), 1000), (fact(100, 100), 2000), (fact(100, 100), 2001)];
    let cfg = GenConfig { arrival_grace_ms: Some(1000), ..elapsed_only() };
    let (sink, r) = run(&s, Universe::seconds(100, 101, &[]).unwrap(), &cfg);
    assert_eq!(r.violations[Rule::Arrival.slot()], 1);
    let v: Vec<&ViolationRec> = sink.out.iter().filter_map(|o| if let Out::Violation(v) = o { Some(v) } else { None }).collect();
    assert_eq!((v[0].pos, v[0].rx_ms, v[0].claim_utter_ms), (2, 2001, 2000));
    let m = run_measure(ok_input(&s), Universe::seconds(100, 101, &[]).unwrap(), None).unwrap();
    assert_eq!(m.predicted_arrival(1000), 1);
    assert_eq!(m.predicted_arrival(1001), 0);
    assert_eq!(m.zero_violation().0, 1001);
}

#[test]
fn frontier_settles_empty_seconds_and_watermark_names_first_open_tp() {
    let s = vec![
        (fact(100, 100), 1),
        (fact(101, 101), 2),
        (fact(105, 105), 3),
        (fact(103, 103), 4), // depth 2 = Y: in time
        (fact(106, 106), 5),
    ];
    let cfg = GenConfig { frontier_grace_s: Some(2), emit_elapsed: true, emit_watermark: true, ..Default::default() };
    let (sink, r) = run(&s, Universe::seconds(100, 110, &[]).unwrap(), &cfg);
    assert_eq!(
        sink.claim_texts(),
        vec![">ELAPSED 100<", ">ELAPSED 101<", ">ELAPSED 102<", ">WATERMARK 103<", ">ELAPSED 103<", ">WATERMARK 104<"]
    );
    assert_eq!(r.total_violations(), 0);
    // the claims for 100..102 follow line 3 (frontier 105), 103 follows line 5
    let trace = sink.trace();
    assert_eq!(trace[3], ">ELAPSED 100<");
    assert_eq!(trace[7], fact(103, 103));
    assert_eq!(trace[9], ">ELAPSED 103<");
}

#[test]
fn excluded_range_is_never_claimed_and_stops_the_watermark() {
    let mut s: Vec<(String, u64)> = (100..110)
        .filter(|t| !(102..104).contains(t))
        .enumerate()
        .map(|(i, t)| (fact(t, t), 1000 * i as u64))
        .collect();
    s.push((fact(103, 103), 99_000)); // a late fact inside the excluded range
    let cfg = GenConfig { frontier_grace_s: Some(0), flush: true, emit_elapsed: true, emit_watermark: true, ..Default::default() };
    let (sink, r) = run(&s, Universe::seconds(100, 110, &[(102, 104)]).unwrap(), &cfg);
    let texts = sink.claim_texts();
    assert!(!texts.iter().any(|t| *t == ">ELAPSED 102<" || *t == ">ELAPSED 103<"));
    assert_eq!(r.last_watermark, Some(102));
    assert!(texts.contains(&">ELAPSED 109<".to_string())); // per-tp claims pass over the hole
    assert_eq!(r.open_at_eof, 0);
    assert_eq!((r.in_excluded, r.total_violations()), (1, 0));
    assert_eq!(r.excluded, 2);
}

#[test]
fn publication_rule_settles_after_the_lateness_bound() {
    let s = vec![(fact(100, 100), 100_500), (fact(101, 101), 102_000), (fact(100, 100), 102_100)];
    let cfg = GenConfig { publication_grace_s: Some(1), ..elapsed_only() };
    let (sink, r) = run(&s, Universe::seconds(100, 106, &[]).unwrap(), &cfg);
    let first = sink.out.iter().find_map(|o| if let Out::Claim(c) = o { Some(c.clone()) } else { None }).unwrap();
    assert_eq!((first.text.as_str(), first.pos, first.utter_ms), (">ELAPSED 100<", 1, 102_000));
    assert_eq!(r.violations[Rule::Publication.slot()], 1);
    let m = run_measure(ok_input(&s), Universe::seconds(100, 106, &[]).unwrap(), None).unwrap();
    assert_eq!((m.predicted_publication(1), m.predicted_publication(2)), (1, 0));
}

#[test]
fn receipt_time_regression_is_rejected() {
    let s = vec![(fact(100, 100), 2000), (fact(101, 101), 1999)];
    let cfg = GenConfig { frontier_grace_s: Some(1), ..elapsed_only() };
    let mut sink = VecSink::default();
    let err = run_generate(ok_input(&s), Universe::seconds(100, 110, &[]).unwrap(), &cfg, &mut sink).unwrap_err();
    assert!(err.contains("ingestion order"), "{err}");
    let err = run_measure(ok_input(&s), Universe::seconds(100, 110, &[]).unwrap(), None).unwrap_err();
    assert!(err.contains("ingestion order"), "{err}");
}

#[test]
fn seconds_universe_requires_tp_equal_ts() {
    let s = vec![(fact(0, 100), 1)];
    let mut sink = VecSink::default();
    let cfg = GenConfig { frontier_grace_s: Some(1), ..elapsed_only() };
    let err = run_generate(ok_input(&s), Universe::seconds(100, 110, &[]).unwrap(), &cfg, &mut sink).unwrap_err();
    assert!(err.contains("--universe trace"), "{err}");
}

#[test]
fn trace_universe_with_dense_time_points() {
    // dense tps 0, 1, 2 over seconds 100, 103, 104
    let u = || Universe::from_trace_pairs(&[(0, 100), (1, 103), (2, 104)], 0, 1000, &[]).unwrap();
    let s = vec![(fact(1, 103), 1), (fact(0, 100), 2), (fact(2, 104), 3)];
    let cfg = GenConfig { frontier_grace_s: Some(0), emit_elapsed: true, emit_watermark: true, ..Default::default() };
    let (sink, r) = run(&s, u(), &cfg);
    // frontier 103 settles tp 0 (ts 100) before its fact arrives
    assert_eq!(&sink.claim_texts()[..2], &[">ELAPSED 0<", ">WATERMARK 1<"]);
    assert_eq!(r.violations[Rule::Frontier.slot()], 1);
    let m = run_measure(ok_input(&s), u(), None).unwrap();
    assert_eq!(m.predicted_frontier(0), 1);
    assert!(Universe::from_trace_pairs(&[(0, 105), (1, 100)], 0, 1000, &[]).is_err());
    assert!(Universe::from_trace_pairs(&[(0, 105), (0, 106)], 0, 1000, &[]).is_err());
}

#[test]
fn audit_counts_facts_below_claims() {
    let lines = [
        "e, tp=1, ts=1",
        "watermark 2",
        "e, tp=1, ts=1", // below the watermark
        "elapsed 5",
        "e, tp=5, ts=5", // at an elapsed tp
        "e, tp=3, ts=3",
        "watermark 1", // regression: ignored
    ];
    let r = run_audit(lines.iter().map(|l| Ok(l.to_string()))).unwrap();
    assert_eq!((r.violations_below_watermark, r.violations_at_elapsed), (1, 1));
    assert_eq!((r.watermarks, r.regressing_watermarks, r.final_watermark), (2, 1, Some(2)));
}

/// A claim that still names a timestamp stops every claim tool with the
/// monitor's reason instead of passing as an ordinary line.
#[test]
fn an_elapse_with_a_timestamp_is_refused() {
    use crate::parser::csv_parser::ELAPSED_WITH_TIMESTAMP;
    let lines = ["e, tp=1, ts=1", ">ELAPSED 1 @ 1<"];
    let err = run_audit(lines.iter().map(|l| Ok(l.to_string()))).unwrap_err();
    assert!(err.contains(ELAPSED_WITH_TIMESTAMP), "{err}");
    let s = vec![(fact(100, 100), 1), (">ELAPSED 100 @ 100<".to_string(), 2)];
    let cfg = GenConfig { frontier_grace_s: Some(1), ..elapsed_only() };
    let mut sink = VecSink::default();
    let err = run_generate(ok_input(&s), Universe::seconds(100, 110, &[]).unwrap(), &cfg, &mut sink).unwrap_err();
    assert!(err.contains("trace line 2") && err.contains(ELAPSED_WITH_TIMESTAMP), "{err}");
    let err = run_measure(ok_input(&s), Universe::seconds(100, 110, &[]).unwrap(), None).unwrap_err();
    assert!(err.contains(ELAPSED_WITH_TIMESTAMP), "{err}");
    assert_eq!(parse_claims_record("3\t10\t>ELAPSED 4<"), Some(Ok((3, ">ELAPSED 4<".to_string()))));
    let err = parse_claims_record("3\t10\t>ELAPSED 4 @ 9<").unwrap().unwrap_err();
    assert!(err.contains(ELAPSED_WITH_TIMESTAMP), "{err}");
}

#[test]
fn zipping_positional_claims_reproduces_the_inline_trace() {
    let mut rng = XorShift(7);
    let raw = random_stream(&mut rng, 500, 60, 300);
    let stream: Vec<(String, u64)> = raw.iter().map(|&(ts, rx)| (fact(ts, ts), rx)).collect();
    let cfg = GenConfig {
        arrival_grace_ms: Some(700),
        frontier_grace_s: Some(2),
        emit_elapsed: true,
        emit_watermark: true,
        ..Default::default()
    };
    let (sink, _) = run(&stream, Universe::seconds(500, 560, &[]).unwrap(), &cfg);
    let mut claims_file = String::from("# header\n");
    for o in &sink.out {
        if let Out::Claim(c) = o {
            claims_file.push_str(&format!("{}\t{}\t{}\n", c.pos, c.utter_ms, c.text));
        }
    }
    let mut zipped = Vec::new();
    let (lines, n) = zip_claims(
        stream.iter().map(|(l, _)| Ok(l.clone())),
        claims_file.lines().filter_map(parse_claims_record),
        &mut zipped,
    )
    .unwrap();
    assert_eq!(lines, stream.len() as u64);
    assert!(n > 0);
    let expected = sink.trace().join("\n") + "\n";
    assert_eq!(String::from_utf8(zipped).unwrap(), expected);
    // a claim beyond the trace is an error
    let bad = vec![Ok((10_000u64, "watermark 5".to_string()))];
    assert!(zip_claims(stream.iter().map(|(l, _)| Ok(l.clone())), bad.into_iter(), &mut Vec::new()).is_err());
}

struct XorShift(u64);

impl XorShift {
    fn below(&mut self, n: u64) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x % n
    }
}

/// Random out-of-order stream over `[start, start + len)` with receipt ties,
/// stragglers, occasional long lateness and facts outside the window.
fn random_stream(rng: &mut XorShift, start: usize, len: usize, n: usize) -> Vec<(usize, u64)> {
    let mut rx = start as u64 * 1000;
    let mut v = Vec::with_capacity(n);
    for _ in 0..n {
        rx += rng.below(900);
        let now = (rx / 1000) as usize;
        let back = if rng.below(12) == 0 { rng.below(40) } else { rng.below(3) } as usize;
        let ts = if rng.below(60) == 0 { start + len + 3 } else { now.saturating_sub(back).clamp(start, start + len - 1) };
        v.push((ts, rx));
    }
    v
}

#[test]
fn generated_violations_equal_measured_predictions() {
    let mut rng = XorShift(0x9e37_79b9_7f4a_7c15);
    // violations seen per rule (arrival, frontier, publication): the property must not hold vacuously
    let mut exercised = [0u64; 3];
    for case in 0..60 {
        let (start, len) = (1000, 40 + rng.below(80) as usize);
        let n = 50 + rng.below(400) as usize;
        let raw = random_stream(&mut rng, start, len, n);
        let a = start + rng.below(len as u64) as usize;
        let exclude = if case % 3 == 0 { vec![(a, a + 1 + rng.below(6) as usize)] } else { vec![] };
        let dense = case % 2 == 1;
        // dense: tp = rank of the second among all seconds of the stream
        let mut secs: Vec<usize> = raw.iter().map(|p| p.0).collect();
        secs.sort_unstable();
        secs.dedup();
        let rank: StdMap<usize, usize> = secs.iter().enumerate().map(|(i, &s)| (s, i)).collect();
        let stream: Vec<(String, u64)> =
            raw.iter().map(|&(ts, rx)| (fact(if dense { rank[&ts] } else { ts }, ts), rx)).collect();
        let universe = || {
            if dense {
                let pairs: Vec<(usize, usize)> = rank.iter().map(|(&s, &r)| (r, s)).collect();
                Universe::from_trace_pairs(&pairs, start, start + len, &exclude).unwrap()
            } else {
                Universe::seconds(start, start + len, &exclude).unwrap()
            }
        };
        let m = run_measure(ok_input(&stream), universe(), None).unwrap();
        for g in [0u64, 1, 2, 3, 5, 10, 40] {
            let cases = [
                (GenConfig { arrival_grace_ms: Some(g * 250), ..elapsed_only() }, m.predicted_arrival(g * 250)),
                (GenConfig { frontier_grace_s: Some(g), ..elapsed_only() }, m.predicted_frontier(g)),
                (GenConfig { publication_grace_s: Some(g), ..elapsed_only() }, m.predicted_publication(g)),
            ];
            for (k, (cfg, predicted)) in cases.into_iter().enumerate() {
                let (sink, r) = run(&stream, universe(), &cfg);
                assert_eq!(r.total_violations(), predicted, "case {case} dense {dense} grace {g} cfg {cfg:?}");
                exercised[k] += predicted;
                // each claimable time point is claimed at most once, never inside an exclusion
                let mut seen = std::collections::HashSet::new();
                for t in sink.claim_texts() {
                    assert!(seen.insert(t.clone()), "claimed twice: {t}");
                    let ts: usize = t.rsplit(' ').next().unwrap().trim_end_matches('<').parse().unwrap();
                    assert!(!exclude.iter().any(|&(a, b)| a <= ts && ts < b), "claimed excluded {t}");
                }
            }
        }
        // all rules together: watermarks strictly increase, the audit of the
        // emitted trace finds exactly the violations the generator counted
        let cfg = GenConfig {
            arrival_grace_ms: Some(500),
            frontier_grace_s: Some(3),
            publication_grace_s: Some(4),
            flush: case % 4 == 0,
            emit_elapsed: true,
            emit_watermark: true,
        };
        let (sink, r) = run(&stream, universe(), &cfg);
        let wms: Vec<usize> = sink
            .claim_texts()
            .iter()
            .filter_map(|t| t.strip_prefix(">WATERMARK ").map(|v| v.trim_end_matches('<').parse().unwrap()))
            .collect();
        assert!(wms.windows(2).all(|w| w[0] < w[1]), "case {case}: watermarks {wms:?}");
        let audit = run_audit(sink.trace().into_iter().map(Ok)).unwrap();
        assert_eq!(audit.total_violations(), r.total_violations(), "case {case}");
        assert_eq!(audit.regressing_watermarks, 0);
        if cfg.flush && exclude.is_empty() {
            assert_eq!(r.open_at_eof, 0);
        }
    }
    assert!(exercised.iter().all(|&n| n > 100), "too few violations to test the property: {exercised:?}");
}
