//! Two runs' verdicts compared as sets of time points per valuation
//! (`range_diff`).
//!
//! Two runs of the same formula over the same input can cut their verdicts
//! into different ranges (one run extends a range step by step, another prints
//! it at once), so the lines differ while the verdicts agree. Each valuation's
//! ranges are joined, and the unions are compared, optionally only at the time
//! points that hold a fact of a trace, or within bounds ([`Scope`]).
//!
//! The runs are read as TimelyMon prints them (`-m 1`, `-m 2`), plain or in a
//! driver log (see `driver_log`), with `SETTLED` and `#progress` lines left
//! out ([`M1Line`]), and as MonPoly prints them with `-verbose`:
//! `@<ts> (time point <k>): ((..),(..))`. A MonPoly verdict is filed under its
//! timestamp `ts`, TimelyMon's time point under `--tp-eq-ts`; MonPoly's own
//! time point `k` numbers its input blocks. TimelyMon quotes strings with `'`
//! and prints quotes inside them as they are, MonPoly quotes with `"`, escapes
//! with `\` and shows a doubled trailing backslash (the Wikimedia input
//! doubles it), so [`Quotes::Ignore`] drops every `'`, `"` and `\` from a
//! valuation before comparing.

use crate::building_blocks::fast_hash::FastMap;
use crate::tools::driver_log::{parse_number, text, DriverLine, LogLines};
use crate::tools::verdicts::M1Line;

/// How valuations are compared.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Quotes {
    /// As printed.
    Exact,
    /// Without `'`, `"` and `\`.
    Ignore,
}

impl Quotes {
    /// The valuation's key, written into `key`.
    fn key_into(self, valuation: &str, key: &mut String) {
        key.clear();
        match self {
            Quotes::Exact => key.push_str(valuation),
            Quotes::Ignore => key.extend(valuation.chars().filter(|c| !matches!(c, '\'' | '"' | '\\'))),
        }
    }
}

/// What a read found besides the verdicts.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ReadStats {
    /// TimelyMon verdict lines (`<valuation>: Time point(s) a[-b]`).
    pub timelymon_lines: u64,
    /// MonPoly verdict lines with at least one tuple.
    pub monpoly_lines: u64,
    /// Every other line of the monitor: `SETTLED`, `#progress`, MonPoly's
    /// empty relations and its `At time point`/`Current timepoint` lines.
    pub other_lines: u64,
}

/// Each valuation's verdict time points as inclusive ranges; once read, they
/// are sorted, disjoint and apart (a gap between any two).
#[derive(Debug, Default)]
pub struct VerdictRanges {
    by_valuation: FastMap<String, Vec<(usize, usize)>>,
}

impl VerdictRanges {
    /// Reads every verdict of a run. A MonPoly verdict line that is not a
    /// relation is an error, so a verdict cannot be lost unseen.
    pub fn read(lines: LogLines, quotes: Quotes) -> Result<(VerdictRanges, ReadStats), String> {
        let mut ranges = VerdictRanges::default();
        let mut stats = ReadStats::default();
        let mut key = String::new();
        lines.for_each(|line| {
            let Some(monitor) = DriverLine::classify(line).monitor_text() else {
                return Ok(());
            };
            let monitor = text(monitor);
            if let Some((ts, relation)) = monpoly_verdict(&monitor) {
                let tuples = monpoly_tuples(relation)
                    .ok_or_else(|| format!("a MonPoly verdict line without a relation: {monitor}"))?;
                if tuples.is_empty() {
                    stats.other_lines += 1;
                }
                for tuple in &tuples {
                    quotes.key_into(tuple, &mut key);
                    ranges.insert(&key, ts, ts);
                }
                stats.monpoly_lines += !tuples.is_empty() as u64;
                return Ok(());
            }
            match M1Line::classify(&monitor) {
                M1Line::Verdict { valuation, range } => {
                    quotes.key_into(valuation, &mut key);
                    ranges.insert(&key, range.start(), range.end());
                    stats.timelymon_lines += 1;
                }
                M1Line::Settled | M1Line::Other => stats.other_lines += 1,
            }
            Ok(())
        })?;
        for r in ranges.by_valuation.values_mut() {
            *r = merge(std::mem::take(r));
        }
        Ok((ranges, stats))
    }

    /// Adds `lo..=hi`; a range that continues the valuation's last one joins
    /// it, so a verdict printed time point by time point takes one entry.
    fn insert(&mut self, key: &str, lo: usize, hi: usize) {
        if !self.by_valuation.contains_key(key) {
            self.by_valuation.insert(key.to_string(), Vec::new());
        }
        let ranges = self.by_valuation.get_mut(key).expect("the key was just inserted");
        match ranges.last_mut() {
            Some(last) if last.0 <= lo && lo <= last.1.saturating_add(1) => last.1 = last.1.max(hi),
            _ => ranges.push((lo, hi)),
        }
    }

    /// Valuations and verdicts (valuation, time point) in scope.
    pub fn totals(&self, scope: &Scope) -> (usize, usize) {
        let mut valuations = 0;
        let mut verdicts = 0;
        for ranges in self.by_valuation.values() {
            let n: usize = ranges.iter().map(|&(a, b)| scope.count(a, b)).sum();
            valuations += (n > 0) as usize;
            verdicts += n;
        }
        (valuations, verdicts)
    }
}

/// MonPoly's verdict line `@<ts> (time point <k>): <relation>`: the timestamp
/// and the relation.
fn monpoly_verdict(line: &str) -> Option<(usize, &str)> {
    let (ts, rest) = line.strip_prefix('@')?.split_once(' ')?;
    let (k, relation) = rest.strip_prefix("(time point ")?.split_once("): ")?;
    parse_number(k.as_bytes())?;
    Some((parse_number(ts.as_bytes())? as usize, relation))
}

/// The tuples of a MonPoly relation `((a,"b"),(c,"d"))`, each with its
/// parentheses; `true` is the one empty tuple `()`, `false` and `()` hold
/// none. Inside a quoted string a backslash keeps the next character, as in
/// MonPoly's lexer. `None` when the text is no relation.
fn monpoly_tuples(relation: &str) -> Option<Vec<&str>> {
    match relation {
        "true" => return Some(vec!["()"]),
        "false" => return Some(vec![]),
        _ => {}
    }
    let bytes = relation.as_bytes();
    if bytes.first() != Some(&b'(') {
        return None;
    }
    let mut tuples = Vec::new();
    let (mut depth, mut quoted, mut start) = (0usize, false, 0usize);
    let mut i = 0;
    while i < bytes.len() {
        match (quoted, bytes[i]) {
            (true, b'\\') => i += 1,
            (true, b'"') => quoted = false,
            (true, _) => {}
            (false, b'"') if depth == 2 => quoted = true,
            (false, b'(') => {
                depth += 1;
                if depth == 2 {
                    start = i;
                }
            }
            (false, b')') if depth > 0 => {
                if depth == 2 {
                    tuples.push(&relation[start..=i]);
                }
                depth -= 1;
                if depth == 0 && i + 1 != bytes.len() {
                    return None;
                }
            }
            (false, b',') if depth >= 1 => {}
            (false, _) if depth == 2 => {}
            _ => return None,
        }
        i += 1;
    }
    (depth == 0 && !quoted).then_some(tuples)
}

/// Sorts and joins overlapping or touching ranges.
fn merge(mut ranges: Vec<(usize, usize)>) -> Vec<(usize, usize)> {
    ranges.sort_unstable();
    let mut out: Vec<(usize, usize)> = Vec::with_capacity(ranges.len());
    for (a, b) in ranges {
        match out.last_mut() {
            Some(last) if a <= last.1.saturating_add(1) => last.1 = last.1.max(b),
            _ => out.push((a, b)),
        }
    }
    out
}

/// Ranges in `x` minus ranges in `y` (both merged).
fn minus(x: &[(usize, usize)], y: &[(usize, usize)]) -> Vec<(usize, usize)> {
    let mut out = Vec::new();
    let mut j = 0;
    for &(a, b) in x {
        let mut start = a;
        while j < y.len() && y[j].1 < start {
            j += 1;
        }
        let mut k = j;
        while start <= b {
            match y.get(k) {
                Some(&(c, d)) if c <= b => {
                    if c > start {
                        out.push((start, c - 1));
                    }
                    if d >= b {
                        break;
                    }
                    start = d + 1;
                    k += 1;
                }
                _ => {
                    out.push((start, b));
                    break;
                }
            }
        }
    }
    out
}

/// The time points compared at: those within `from..=to` and, when given,
/// among `fact_tps` (sorted).
#[derive(Debug)]
pub struct Scope {
    pub fact_tps: Option<Vec<usize>>,
    pub from: usize,
    pub to: usize,
}

impl Scope {
    /// Every time point.
    pub fn all() -> Scope {
        Scope { fact_tps: None, from: 0, to: usize::MAX }
    }

    /// Number of compared time points in [a, b].
    fn count(&self, a: usize, b: usize) -> usize {
        let (a, b) = (a.max(self.from), b.min(self.to));
        if a > b {
            return 0;
        }
        match &self.fact_tps {
            Some(d) => d.partition_point(|&t| t <= b) - d.partition_point(|&t| t < a),
            None => b - a + 1,
        }
    }

    /// First compared time point in [a, b].
    fn first(&self, a: usize, b: usize) -> Option<usize> {
        let (a, b) = (a.max(self.from), b.min(self.to));
        if a > b {
            return None;
        }
        match &self.fact_tps {
            Some(d) => d.get(d.partition_point(|&t| t < a)).copied().filter(|&t| t <= b),
            None => Some(a),
        }
    }
}

/// One valuation whose verdicts differ.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ValuationDiff {
    pub valuation: String,
    /// Verdicts only in the first run, and the first of them.
    pub only_first: usize,
    pub first_only_first: Option<usize>,
    /// Verdicts only in the second run, and the first of them.
    pub only_second: usize,
    pub first_only_second: Option<usize>,
}

/// How two runs' verdicts differ in scope.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RangeDiff {
    /// Valuations whose verdicts differ.
    pub differing: usize,
    pub only_first: usize,
    pub only_second: usize,
    /// The first differing valuations in key order, at most the cap asked for.
    pub samples: Vec<ValuationDiff>,
}

impl RangeDiff {
    pub fn equal(&self) -> bool {
        self.differing == 0
    }
}

/// Compares the verdicts of `first` and `second` in `scope`, valuation by
/// valuation in key order; keeps `cap` samples.
pub fn compare(first: &VerdictRanges, second: &VerdictRanges, scope: &Scope, cap: usize) -> RangeDiff {
    let empty = Vec::new();
    let mut keys: Vec<&String> = first.by_valuation.keys().chain(second.by_valuation.keys()).collect();
    keys.sort_unstable();
    keys.dedup();
    let mut diff = RangeDiff::default();
    for key in keys {
        let x = first.by_valuation.get(key).unwrap_or(&empty);
        let y = second.by_valuation.get(key).unwrap_or(&empty);
        let in_scope = |v: Vec<(usize, usize)>| -> Vec<(usize, usize)> {
            v.into_iter().filter(|&(p, q)| scope.count(p, q) > 0).collect()
        };
        let (a, b) = (in_scope(minus(x, y)), in_scope(minus(y, x)));
        if a.is_empty() && b.is_empty() {
            continue;
        }
        let count = |v: &[(usize, usize)]| v.iter().map(|&(p, q)| scope.count(p, q)).sum::<usize>();
        let at = |v: &[(usize, usize)]| v.iter().find_map(|&(p, q)| scope.first(p, q));
        let (na, nb) = (count(&a), count(&b));
        diff.differing += 1;
        diff.only_first += na;
        diff.only_second += nb;
        if diff.samples.len() < cap {
            diff.samples.push(ValuationDiff {
                valuation: key.clone(),
                only_first: na,
                first_only_first: at(&a),
                only_second: nb,
                first_only_second: at(&b),
            });
        }
    }
    diff
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tools::driver_log::lines_of;

    fn read(log: &str, quotes: Quotes) -> (VerdictRanges, ReadStats) {
        VerdictRanges::read(lines_of(log), quotes).unwrap()
    }

    fn ranges_of<'a>(v: &'a VerdictRanges, key: &str) -> &'a [(usize, usize)] {
        v.by_valuation.get(key).map_or(&[], |r| r.as_slice())
    }

    #[test]
    fn minus_cuts_out_overlaps() {
        assert_eq!(minus(&[(0, 10)], &[(2, 3), (5, 5), (9, 20)]), vec![(0, 1), (4, 4), (6, 8)]);
        assert_eq!(minus(&[(0, 3), (8, 9)], &[]), vec![(0, 3), (8, 9)]);
        assert_eq!(minus(&[(4, 6)], &[(0, 10)]), vec![]);
        assert_eq!(minus(&[(0, 2), (4, 6)], &[(1, 5)]), vec![(0, 0), (6, 6)]);
    }

    #[test]
    fn merge_joins_touching_ranges() {
        assert_eq!(merge(vec![(5, 6), (0, 2), (3, 4), (8, 9)]), vec![(0, 6), (8, 9)]);
        assert_eq!(merge(vec![(0, 2), (5, 6), (1, 1)]), vec![(0, 2), (5, 6)]);
    }

    #[test]
    fn ranges_cut_differently_are_equal() {
        let (step_by_step, stats) = read("('a',1): Time point(s) 3\n('a',1): Time point(s) 4-5\n('b'): Time point(s) 9\n", Quotes::Exact);
        let (at_once, _) = read("('b'): Time point(s) 9\n('a',1): Time point(s) 3-5\n", Quotes::Exact);
        assert_eq!(stats, ReadStats { timelymon_lines: 3, monpoly_lines: 0, other_lines: 0 });
        assert_eq!(ranges_of(&step_by_step, "('a',1)"), &[(3, 5)]);
        assert!(compare(&step_by_step, &at_once, &Scope::all(), 10).equal());
        assert_eq!(step_by_step.totals(&Scope::all()), (2, 4));
    }

    #[test]
    fn driver_prefixes_settled_and_progress_lines_are_left_out() {
        let log = "[Driver Protocol] 2\n[Out] 100 #progress 4\n[Out] 120 ('a'): Time point(s) 7\n\
                   [Out] 130 SETTLED: Time point(s) 0-7\n[Sent] 4 90\n[Out] 140 ('a'): Time point(s) 8\n[Total Count] 4\n";
        let (v, stats) = read(log, Quotes::Exact);
        assert_eq!(ranges_of(&v, "('a')"), &[(7, 8)]);
        assert_eq!(stats, ReadStats { timelymon_lines: 2, monpoly_lines: 0, other_lines: 2 });
        let (plain, _) = read("('a'): Time point(s) 7-8\n", Quotes::Exact);
        assert!(compare(&v, &plain, &Scope::all(), 1).equal());
    }

    #[test]
    fn monpoly_verdicts_are_filed_under_their_timestamp() {
        let log = "[Out] 1 At time point 0:\n[Out] 2 @1789247517 (time point 0): ()\n[Out] 3 Current timepoint: 0\n\
                   [Out] 4 @1789247518 (time point 1): ((1,\"ruwiki\"),(2,\"dewiki\"))\n\
                   [Out] 5 @1789247519 (time point 2): ((1,\"ruwiki\"))\n";
        let (mp, stats) = read(log, Quotes::Ignore);
        assert_eq!(stats, ReadStats { timelymon_lines: 0, monpoly_lines: 2, other_lines: 3 });
        assert_eq!(ranges_of(&mp, "(1,ruwiki)"), &[(1789247518, 1789247519)]);
        assert_eq!(ranges_of(&mp, "(2,dewiki)"), &[(1789247518, 1789247518)]);
        let tm = "[Out] 9 (1,'ruwiki'): Time point(s) 1789247518-1789247519\n[Out] 9 (2,'dewiki'): Time point(s) 1789247518\n";
        let (tm, _) = read(tm, Quotes::Ignore);
        assert!(compare(&tm, &mp, &Scope::all(), 1).equal());
        let (tm_exact, _) = read("(1,'ruwiki'): Time point(s) 1789247518-1789247519\n", Quotes::Exact);
        let (mp_exact, _) = read(log, Quotes::Exact);
        assert!(!compare(&tm_exact, &mp_exact, &Scope::all(), 1).equal());
    }

    #[test]
    fn quotes_and_backslashes_inside_strings_do_not_split_tuples() {
        // TimelyMon prints a quote inside a string as it is; MonPoly escapes
        // it, and the Wikimedia input doubles a trailing backslash.
        let mp = "@5 (time point 0): ((\"Administrators'_noticeboard\",\"say \\\"hi\\\" (1,2)\"),(\"C:\\\\\\\\\",3))\n";
        let tm = "('Administrators'_noticeboard','say \"hi\" (1,2)'): Time point(s) 5\n('C:\\',3): Time point(s) 5\n";
        let (mp, stats) = read(mp, Quotes::Ignore);
        let (tm, _) = read(tm, Quotes::Ignore);
        assert_eq!(stats.monpoly_lines, 1);
        assert_eq!(ranges_of(&mp, "(Administrators_noticeboard,say hi (1,2))"), &[(5, 5)]);
        assert!(compare(&tm, &mp, &Scope::all(), 1).equal());
    }

    #[test]
    fn monpoly_relations_are_parsed_or_refused() {
        assert_eq!(monpoly_tuples("()"), Some(vec![]));
        assert_eq!(monpoly_tuples("false"), Some(vec![]));
        assert_eq!(monpoly_tuples("true"), Some(vec!["()"]));
        assert_eq!(monpoly_tuples("((1),(\"a)\"))"), Some(vec!["(1)", "(\"a)\")"]));
        for bad in ["", "(1)x", "((1)", "((\"a)", "1", "((1)))", "((1)) "] {
            assert_eq!(monpoly_tuples(bad), None, "{bad}");
        }
        assert!(VerdictRanges::read(lines_of("@5 (time point 0): ((1)\n"), Quotes::Ignore).is_err());
        assert_eq!(monpoly_verdict("@5 (time point 0): ()"), Some((5, "()")));
        for other in ["At time point 0:", "Current timepoint: 0", "@x (time point 0): ()", "@5 (time point x): ()"] {
            assert_eq!(monpoly_verdict(other), None, "{other}");
        }
    }

    #[test]
    fn differences_are_counted_per_valuation_in_scope() {
        let (first, _) = read("('a'): Time point(s) 0-9\n('b'): Time point(s) 4\n", Quotes::Exact);
        let (second, _) = read("('a'): Time point(s) 2-11\n('c'): Time point(s) 6\n", Quotes::Exact);
        let d = compare(&first, &second, &Scope::all(), 1);
        assert_eq!((d.differing, d.only_first, d.only_second), (3, 3, 3));
        assert_eq!(
            d.samples,
            vec![ValuationDiff {
                valuation: "('a')".into(),
                only_first: 2,
                first_only_first: Some(0),
                only_second: 2,
                first_only_second: Some(10)
            }]
        );
        // Within 2..=9 and at time points 4 and 6 only 'b' and 'c' differ.
        let narrow = Scope { fact_tps: Some(vec![4, 6]), from: 2, to: 9 };
        let d = compare(&first, &second, &narrow, 5);
        assert_eq!((d.differing, d.only_first, d.only_second), (2, 1, 1));
        assert_eq!(first.totals(&narrow), (2, 3));
        let bounded = Scope { fact_tps: None, from: 2, to: 9 };
        assert_eq!(compare(&first, &second, &bounded, 0).differing, 2);
    }
}
