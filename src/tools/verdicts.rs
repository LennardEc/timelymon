//! Canonical verdicts: the `(tp, valuation)` pairs a run emits, with their
//! duplicate counts, in the form `canon.sh` writes them (one `tp\tvaluation`
//! per time point of a verdict line, ranges expanded). In-process verdicts
//! and parsed `-m 1` text give the same keys, because both render the
//! valuation with `format_record_ref`, the `-m 1` sink's own printer.

use std::collections::BTreeMap;
use std::io::{self, BufRead, Write};

use crate::operators::support::support_operators::format_record_ref;
use crate::parser::formula_syntax_tree::{Constant, Decimal, DecimalOrInf};

/// One verdict as canon.sh writes it: a time point and the valuation rendered
/// with `format_record_ref` (the text `-m 1` prints before `: Time point(s)`).
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct CanonicalVerdict {
    pub tp: usize,
    pub valuation: String,
}

/// How valuations are rendered before they become keys.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Normalize {
    /// As the monitor prints them.
    Exact,
    /// [`normalize_constant`] on every column (VeriMon's lossy float printer).
    Numeric,
}

/// Verdicts with duplicate counts. Invariant (asserted wherever a count
/// changes): no zero counts.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct VerdictMultiset {
    counts: BTreeMap<CanonicalVerdict, u32>,
}

/// What [`VerdictMultiset::from_m1_text`] saw besides verdicts.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct M1Stats {
    pub verdict_lines: u64,
    pub settled_lines: u64,
    pub other_lines: u64,
}

/// `left.diff(right)`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MultisetDiff {
    /// Distinct keys present on the left only.
    pub only_left: u64,
    /// Distinct keys present on the right only.
    pub only_right: u64,
    /// Keys on both sides with different counts.
    pub count_differs: u64,
    /// `<tp>\t<valuation>\t<left count>\t<right count>`, at most the cap.
    pub samples: Vec<String>,
}

/// The suffix of a `-m 1` verdict line before its time point range.
const VERDICT_SUFFIX: &str = ": Time point(s) ";
/// canon.sh skips (and reports) a range wider than this.
const HUGE_RANGE: usize = 10_000_000;

/// A `-m 1` line, classified by canon.sh's rules.
enum M1Line<'a> {
    Verdict { valuation: &'a str, lo: usize, hi: usize },
    Settled,
    Other,
}

impl<'a> M1Line<'a> {
    /// `^(.*): Time point\(s\) (\d+)(-(\d+))?$`; the valuation `SETTLED` is a
    /// settled line, one starting with `#` (progress notes) is other.
    fn classify(line: &'a str) -> M1Line<'a> {
        let Some(at) = line.rfind(VERDICT_SUFFIX) else { return M1Line::Other };
        let valuation = &line[..at];
        let range = &line[at + VERDICT_SUFFIX.len()..];
        let number = |s: &str| (!s.is_empty() && s.bytes().all(|b| b.is_ascii_digit())).then(|| s.parse::<usize>().ok()).flatten();
        let bounds = match range.split_once('-') {
            None => number(range).map(|tp| (tp, tp)),
            Some((lo, hi)) => number(lo).zip(number(hi)),
        };
        let Some((lo, hi)) = bounds else { return M1Line::Other };
        if valuation == "SETTLED" {
            M1Line::Settled
        } else if valuation.starts_with('#') {
            M1Line::Other
        } else {
            M1Line::Verdict { valuation, lo, hi }
        }
    }
}

impl VerdictMultiset {
    /// Adds one copy of `(tp, valuation)`.
    pub fn insert(&mut self, tp: usize, valuation: &[Constant], normalize: Normalize) {
        let rendered = match normalize {
            Normalize::Exact => format_record_ref(valuation),
            Normalize::Numeric => {
                let normalized: Vec<Constant> = valuation.iter().map(normalize_constant).collect();
                format_record_ref(&normalized)
            }
        };
        self.add(CanonicalVerdict { tp, valuation: rendered }, 1);
    }

    /// Adds `copies` copies of an already rendered valuation.
    pub fn insert_rendered(&mut self, tp: usize, valuation: &str, copies: u32) {
        self.add(CanonicalVerdict { tp, valuation: valuation.to_string() }, copies);
    }

    fn add(&mut self, key: CanonicalVerdict, copies: u32) {
        assert!(copies > 0, "a verdict is added with at least one copy ({key:?})");
        let count = self.counts.entry(key).or_insert(0);
        *count = count.checked_add(copies).expect("verdict count overflows u32");
        assert!(*count > 0);
    }

    /// canon.sh's rules: a line matching `^(.*): Time point\(s\) (\d+)(-(\d+))?$`
    /// whose valuation is not `SETTLED` and does not start with `#` adds one
    /// copy per tp in the range; SETTLED lines are counted; everything else
    /// ("Event count", "#progress", notes, and a range wider than canon.sh's
    /// limit) is counted as other.
    pub fn from_m1_text<R: BufRead>(r: R) -> io::Result<(Self, M1Stats)> {
        let mut set = VerdictMultiset::default();
        let mut stats = M1Stats::default();
        for line in r.lines() {
            let line = line?;
            match M1Line::classify(&line) {
                M1Line::Verdict { valuation, lo, hi } if hi >= lo && hi - lo <= HUGE_RANGE => {
                    stats.verdict_lines += 1;
                    for tp in lo..=hi {
                        set.insert_rendered(tp, valuation, 1);
                    }
                }
                M1Line::Settled => stats.settled_lines += 1,
                M1Line::Verdict { .. } | M1Line::Other => stats.other_lines += 1,
            }
        }
        Ok((set, stats))
    }

    /// Raw pairs, duplicates included (canon.sh's first number).
    pub fn total(&self) -> u64 {
        self.counts.values().map(|&c| c as u64).sum()
    }

    /// Distinct pairs (canon.sh's second number).
    pub fn distinct(&self) -> usize {
        self.counts.len()
    }

    /// Distinct time points with a verdict.
    pub fn time_points(&self) -> usize {
        let mut tps: Vec<usize> = self.counts.keys().map(|k| k.tp).collect();
        tps.dedup();
        tps.len()
    }

    pub fn is_empty(&self) -> bool {
        self.counts.is_empty()
    }

    pub fn count(&self, key: &CanonicalVerdict) -> u32 {
        self.counts.get(key).copied().unwrap_or(0)
    }

    /// Both maps are sorted by key, so one merge walk compares them.
    pub fn diff(&self, other: &Self, sample_cap: usize) -> MultisetDiff {
        let mut d = MultisetDiff::default();
        let sample = |d: &mut MultisetDiff, k: &CanonicalVerdict, l: u32, r: u32| {
            if d.samples.len() < sample_cap {
                d.samples.push(format!("{}\t{}\t{l}\t{r}", k.tp, k.valuation));
            }
        };
        let mut left = self.counts.iter().peekable();
        let mut right = other.counts.iter().peekable();
        loop {
            match (left.peek(), right.peek()) {
                (None, None) => break,
                (Some(&(k, &l)), None) => {
                    d.only_left += 1;
                    sample(&mut d, k, l, 0);
                    left.next();
                }
                (None, Some(&(k, &r))) => {
                    d.only_right += 1;
                    sample(&mut d, k, 0, r);
                    right.next();
                }
                (Some(&(lk, &l)), Some(&(rk, &r))) => match lk.cmp(rk) {
                    std::cmp::Ordering::Less => {
                        d.only_left += 1;
                        sample(&mut d, lk, l, 0);
                        left.next();
                    }
                    std::cmp::Ordering::Greater => {
                        d.only_right += 1;
                        sample(&mut d, rk, 0, r);
                        right.next();
                    }
                    std::cmp::Ordering::Equal => {
                        if l != r {
                            d.count_differs += 1;
                            sample(&mut d, lk, l, r);
                        }
                        left.next();
                        right.next();
                    }
                },
            }
        }
        d
    }

    /// `tp\tvaluation\n` per distinct key, sorted as bytes (canon.sh's
    /// `LC_ALL=C sort -u`), so the output is byte-comparable with canon.sh's.
    pub fn write_canon<W: Write>(&self, mut w: W) -> io::Result<()> {
        let mut lines: Vec<String> = self.counts.keys().map(|k| format!("{}\t{}\n", k.tp, k.valuation)).collect();
        lines.sort_unstable_by(|a, b| a.as_bytes().cmp(b.as_bytes()));
        for line in lines {
            w.write_all(line.as_bytes())?;
        }
        Ok(())
    }

    /// Reads canon.sh's output (`tp\tvaluation` lines); every count is 1.
    pub fn read_canon<R: BufRead>(r: R) -> io::Result<Self> {
        let mut set = VerdictMultiset::default();
        for (no, line) in r.lines().enumerate() {
            let line = line?;
            if line.is_empty() {
                continue;
            }
            let bad = || io::Error::new(io::ErrorKind::InvalidData, format!("canon line {}: `{line}`", no + 1));
            let (tp, valuation) = line.split_once('\t').ok_or_else(bad)?;
            let tp: usize = tp.parse().map_err(|_| bad())?;
            let key = CanonicalVerdict { tp, valuation: valuation.to_string() };
            if set.count(&key) == 0 {
                set.add(key, 1);
            }
        }
        Ok(set)
    }

    pub fn iter(&self) -> impl Iterator<Item = (&CanonicalVerdict, u32)> {
        self.counts.iter().map(|(k, &c)| (k, c))
    }
}

impl MultisetDiff {
    /// The same distinct pairs on both sides.
    pub fn set_equal(&self) -> bool {
        self.only_left == 0 && self.only_right == 0
    }

    /// The same pairs with the same counts.
    pub fn multiset_equal(&self) -> bool {
        self.set_equal() && self.count_differs == 0
    }
}

/// MonPoly's printer is lossy on floats: it renders 7.0 as the bare token `7`,
/// textually indistinguishable from the integer 7. A single oracle line can
/// even carry both renderings in the SAME column (e.g. "(4,2) (4.5,1)"), which
/// proves the column is float-typed and that integral floats print without a
/// point. The oracle text therefore cannot carry the Int/Flt distinction, so
/// verdicts must be compared by numeric value, not by constructor. (Moved from
/// verify's `norm_cst`.)
pub fn normalize_constant(c: &Constant) -> Constant {
    match c {
        Constant::Flt(DecimalOrInf::Decimal(d)) => {
            let f = d.clone().reverse();
            if f.fract() == 0.0 && f.abs() < 9.007_199_254_740_992e15 {
                Constant::Int(f as i64)
            } else {
                // MonPoly's printer rounds floats to ~5-6 significant digits
                // (e.g. 10/3 -> "3.33333"), while TimelyMon carries full f64
                // precision (3.3333333333333335); a raw string/value compare then
                // reads every non-integral AVG/MED verdict as both missing AND
                // spurious. Canonicalize both sides to a common rounded value so
                // they compare by numeric value. 4 decimals is coarser than
                // MonPoly's output, so its already-rounded token and TimelyMon's
                // exact value agree, while genuinely distinct small-rational
                // aggregates (which differ by >= 0.5 here) stay apart.
                let r = (f * 10_000.0).round() / 10_000.0;
                Constant::Flt(DecimalOrInf::Decimal(Decimal::new(r)))
            }
        }
        _ => c.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(s: &str) -> (VerdictMultiset, M1Stats) {
        VerdictMultiset::from_m1_text(s.as_bytes()).unwrap()
    }

    #[test]
    fn ranges_expand_and_other_lines_are_counted() {
        let (set, stats) = text(
            "('A',1): Time point(s) 3-5\n\
             SETTLED: Time point(s) 0-5\n\
             #progress 12 events\n\
             Event count: 7\n\
             ('B',2): Time point(s) 9\n\
             note without a verdict\n",
        );
        assert_eq!(stats, M1Stats { verdict_lines: 2, settled_lines: 1, other_lines: 3 });
        let keys: Vec<(usize, &str)> = set.iter().map(|(k, _)| (k.tp, k.valuation.as_str())).collect();
        assert_eq!(keys, vec![(3, "('A',1)"), (4, "('A',1)"), (5, "('A',1)"), (9, "('B',2)")]);
        assert_eq!((set.total(), set.distinct(), set.time_points()), (4, 4, 4));
    }

    #[test]
    fn duplicates_are_counted() {
        let (set, _) = text("('A'): Time point(s) 1\n('A'): Time point(s) 1-2\n");
        assert_eq!(set.total(), 3);
        assert_eq!(set.distinct(), 2);
        assert_eq!(set.count(&CanonicalVerdict { tp: 1, valuation: "('A')".into() }), 2);
    }

    #[test]
    fn write_canon_sorts_as_bytes_and_reads_back() {
        let (set, _) = text("('B'): Time point(s) 9-10\n('A'): Time point(s) 10\n");
        let mut out = Vec::new();
        set.write_canon(&mut out).unwrap();
        // LC_ALL=C sort: "10\t..." before "9\t...".
        assert_eq!(String::from_utf8(out.clone()).unwrap(), "10\t('A')\n10\t('B')\n9\t('B')\n");
        let back = VerdictMultiset::read_canon(out.as_slice()).unwrap();
        assert_eq!(back, set);
    }

    #[test]
    fn diff_separates_counts_from_set_differences() {
        let (left, _) = text("('A'): Time point(s) 1\n('A'): Time point(s) 1\n('B'): Time point(s) 2\n");
        let (right, _) = text("('A'): Time point(s) 1\n('C'): Time point(s) 3\n");
        let d = left.diff(&right, 10);
        assert_eq!((d.only_left, d.only_right, d.count_differs), (1, 1, 1));
        assert!(!d.set_equal());
        assert_eq!(d.samples, vec!["1\t('A')\t2\t1", "2\t('B')\t1\t0", "3\t('C')\t0\t1"]);
        let (dup, _) = text("('A'): Time point(s) 1\n('A'): Time point(s) 1\n");
        let (one, _) = text("('A'): Time point(s) 1\n");
        let d = dup.diff(&one, 0);
        assert!(d.set_equal() && !d.multiset_equal());
        assert!(d.samples.is_empty());
        assert!(one.diff(&one, 5).multiset_equal());
    }

    #[test]
    fn insert_renders_as_the_m1_sink() {
        let mut set = VerdictMultiset::default();
        set.insert(4, &[Constant::Str("A".into()), Constant::Int(2)], Normalize::Exact);
        let (m1, _) = text("('A',2): Time point(s) 4\n");
        assert_eq!(set, m1);
        let mut num = VerdictMultiset::default();
        num.insert(4, &[Constant::Flt(DecimalOrInf::Decimal(Decimal::new(2.0)))], Normalize::Numeric);
        num.insert(4, &[Constant::Int(2)], Normalize::Numeric);
        assert_eq!((num.total(), num.distinct()), (2, 1));
    }

    /// The constants verify's old `norm_cst` was written for.
    #[test]
    fn normalize_constant_matches_the_old_norm_cst() {
        let flt = |f: f64| Constant::Flt(DecimalOrInf::Decimal(Decimal::new(f)));
        assert_eq!(normalize_constant(&flt(7.0)), Constant::Int(7));
        assert_eq!(normalize_constant(&flt(-0.0)), Constant::Int(0));
        assert_eq!(normalize_constant(&flt(10.0 / 3.0)), flt(3.3333));
        assert_eq!(normalize_constant(&Constant::Str("x".into())), Constant::Str("x".into()));
        assert_eq!(normalize_constant(&Constant::Int(-4)), Constant::Int(-4));
    }
}
