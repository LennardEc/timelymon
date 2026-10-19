//! Canonical verdicts: the `(time point, valuation)` pairs a run produced, with
//! duplicate counts, in the form `canon.sh` writes them
//! (`TR/harness/base_scripts/canon.sh`): one `tp\tvaluation` line per distinct
//! pair, sorted as bytes. The valuation text is what `-m 1` prints before
//! `: Time point(s)`, rendered with `format_record_ref`, so verdicts collected
//! in-process and verdicts parsed from `-m 1` text give the same keys.

use std::cmp::Ordering;
use std::collections::btree_map::Entry;
use std::collections::BTreeMap;
use std::hash::Hasher;
use std::io::{self, BufRead, Write};

use crate::operators::support::support_operators::format_record_ref;
use crate::parser::formula_syntax_tree::{Constant, Decimal, DecimalOrInf};
use crate::tools::stable_hash::Fnv1a;
use crate::types::TransmissionRange;

/// One verdict as canon.sh writes it: a time point and the valuation rendered
/// with `format_record_ref` (the text `-m 1` prints before `: Time point(s)`).
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct CanonicalVerdict {
    pub tp: usize,
    pub valuation: String,
}

/// How a valuation's constants are rendered into its key.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Normalize {
    /// The constants as they are.
    Exact,
    /// `normalize_constant` on every column (MonPoly's lossy float printer).
    Numeric,
}

/// Verdicts with duplicate counts. Invariant (asserted in every `&mut` method):
/// no zero counts.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct VerdictMultiset {
    counts: BTreeMap<CanonicalVerdict, u32>,
}

/// What `from_m1_text` read besides the verdicts.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct M1Stats {
    pub verdict_lines: u64,
    pub settled_lines: u64,
    pub other_lines: u64,
}

/// The difference of two multisets.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct MultisetDiff {
    /// Distinct keys present on the left side only.
    pub only_left: u64,
    /// Distinct keys present on the right side only.
    pub only_right: u64,
    /// Keys on both sides with different counts.
    pub count_differs: u64,
    /// `"<tp>\t<valuation>\t<left>\t<right>"`, capped.
    pub samples: Vec<String>,
}

/// A digest of a verdict multiset ([`VerdictMultiset::digest`]), or of a
/// sequence of them ([`VerdictDigest::followed_by`]): FNV-1a, so it is the
/// same across runs, platforms and Rust versions. Rendered as 16 hex digits.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct VerdictDigest(u64);

impl VerdictDigest {
    /// The digest of a run that left no verdicts (a crash, an abort or a
    /// timeout); the empty multiset's digest is FNV-1a's offset basis, not 0.
    pub const NO_VERDICTS: VerdictDigest = VerdictDigest(0);

    /// The digest of `self` followed by `next` (a cell's runs in run order).
    pub fn followed_by(self, next: VerdictDigest) -> VerdictDigest {
        let mut h = Fnv1a::continuing(self.0);
        h.write(&next.0.to_le_bytes());
        VerdictDigest(h.finish())
    }

    pub fn render(self) -> String {
        format!("{:016x}", self.0)
    }

    /// Reads [`VerdictDigest::render`]'s 16 hex digits.
    pub fn parse(s: &str) -> Option<VerdictDigest> {
        if s.len() != 16 || !s.bytes().all(|b| b.is_ascii_hexdigit()) {
            return None;
        }
        u64::from_str_radix(s, 16).ok().map(VerdictDigest)
    }
}

/// The text between a valuation and its time points in a `-m 1` verdict line.
const VERDICT_SEPARATOR: &str = ": Time point(s) ";
/// The valuation of the `-m 1` printer's progress lines.
const SETTLED: &str = "SETTLED";
/// canon.sh refuses to expand a range wider than this (`hi - lo > 10000000`).
const MAX_RANGE_WIDTH: usize = 10_000_000;

/// One line of `-m 1` output, classified by canon.sh's rules.
enum M1Line<'a> {
    Verdict { valuation: &'a str, range: TransmissionRange },
    Settled,
    Other,
}

impl<'a> M1Line<'a> {
    /// canon.sh's `match($0, /: Time point\(s\) [0-9]+(-[0-9]+)?$/)`: the last
    /// separator followed by `lo` or `lo-hi` up to the end of the line.
    fn classify(line: &'a str) -> M1Line<'a> {
        let Some(at) = line.rfind(VERDICT_SEPARATOR) else {
            return M1Line::Other;
        };
        let (valuation, range) = (&line[..at], &line[at + VERDICT_SEPARATOR.len()..]);
        let Ok(range) = range.parse::<TransmissionRange>() else {
            return M1Line::Other;
        };
        if valuation == SETTLED {
            M1Line::Settled
        } else if valuation.starts_with('#') {
            M1Line::Other
        } else {
            M1Line::Verdict { valuation, range }
        }
    }
}

/// One key of a merge walk over two multisets, with its count on each side
/// (0 = absent).
struct KeyCounts<'a> {
    key: &'a CanonicalVerdict,
    left: u32,
    right: u32,
}

/// The keys of two count maps in order, each once, with both counts.
fn merge_counts<'a>(
    left: &'a BTreeMap<CanonicalVerdict, u32>,
    right: &'a BTreeMap<CanonicalVerdict, u32>,
) -> impl Iterator<Item = KeyCounts<'a>> {
    let mut left = left.iter().peekable();
    let mut right = right.iter().peekable();
    std::iter::from_fn(move || {
        let order = match (left.peek(), right.peek()) {
            (None, None) => return None,
            (Some(_), None) => Ordering::Less,
            (None, Some(_)) => Ordering::Greater,
            (Some((l, _)), Some((r, _))) => l.cmp(r),
        };
        Some(match order {
            Ordering::Less => left.next().map(|(key, &left)| KeyCounts { key, left, right: 0 })?,
            Ordering::Greater => right.next().map(|(key, &right)| KeyCounts { key, left: 0, right })?,
            Ordering::Equal => {
                let (key, &l) = left.next()?;
                let (_, &r) = right.next()?;
                KeyCounts { key, left: l, right: r }
            }
        })
    })
}

impl VerdictMultiset {
    /// Adds one copy of `(tp, valuation)`.
    pub fn insert(&mut self, tp: usize, valuation: &[Constant], normalize: Normalize) {
        let columns: Vec<Constant> = match normalize {
            Normalize::Exact => valuation.to_vec(),
            Normalize::Numeric => valuation.iter().map(normalize_constant).collect(),
        };
        self.insert_rendered(tp, &format_record_ref(&columns), 1);
    }

    /// Adds `copies` copies of a valuation that is already rendered.
    pub fn insert_rendered(&mut self, tp: usize, valuation: &str, copies: u32) {
        assert!(copies > 0, "VerdictMultiset: zero copies of ({tp}, {valuation})");
        let key = CanonicalVerdict { tp, valuation: valuation.to_string() };
        let count = self.counts.entry(key).or_insert(0);
        *count = count
            .checked_add(copies)
            .unwrap_or_else(|| panic!("VerdictMultiset: count overflow at ({tp}, {valuation})"));
    }

    /// canon.sh rules: a line matching `^(.*): Time point\(s\) (\d+)(-(\d+))?$`
    /// whose valuation is not `SETTLED` and does not start with `#` adds one
    /// copy per tp in the range; SETTLED lines are counted; everything else
    /// ("Event count", "#progress", notes) is counted as other. A range wider
    /// than canon.sh's limit (10,000,000 time points), which canon.sh skips with
    /// a warning, is an `InvalidData` error here, so it cannot go unnoticed.
    pub fn from_m1_text<R: BufRead>(r: R) -> io::Result<(Self, M1Stats)> {
        let mut verdicts = VerdictMultiset::default();
        let mut stats = M1Stats::default();
        for line in r.lines() {
            let line = line?;
            match M1Line::classify(&line) {
                M1Line::Verdict { valuation, range } => {
                    let (lo, hi) = (range.start(), range.end());
                    if hi > lo && hi - lo > MAX_RANGE_WIDTH {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            format!("verdict range wider than {MAX_RANGE_WIDTH} time points: {line}"),
                        ));
                    }
                    for tp in lo..=hi {
                        verdicts.insert_rendered(tp, valuation, 1);
                    }
                    stats.verdict_lines += 1;
                }
                M1Line::Settled => stats.settled_lines += 1,
                M1Line::Other => stats.other_lines += 1,
            }
        }
        Ok((verdicts, stats))
    }

    /// Raw pairs, duplicates included (canon.sh's first number).
    pub fn total(&self) -> u64 {
        self.counts.values().map(|&c| c as u64).sum()
    }

    /// Distinct pairs (canon.sh's second number).
    pub fn distinct(&self) -> usize {
        self.counts.len()
    }

    /// Distinct time points with a verdict. Keys are ordered by tp first, so
    /// equal tps are adjacent.
    pub fn time_points(&self) -> usize {
        let mut last = None;
        self.counts.keys().filter(|k| last.replace(k.tp) != Some(k.tp)).count()
    }

    pub fn is_empty(&self) -> bool {
        self.counts.is_empty()
    }

    /// The copies of one verdict (0 when absent).
    pub fn count(&self, key: &CanonicalVerdict) -> u32 {
        self.counts.get(key).copied().unwrap_or(0)
    }

    /// FNV-1a over every distinct verdict in key order: its tp (8 bytes),
    /// the valuation's length (8 bytes) and bytes, and its count (4 bytes),
    /// all little-endian. Equal multisets have equal digests whatever order
    /// their verdicts were inserted in; a different count changes it.
    pub fn digest(&self) -> VerdictDigest {
        let mut h = Fnv1a::default();
        for (key, &count) in &self.counts {
            h.write(&(key.tp as u64).to_le_bytes());
            h.write(&(key.valuation.len() as u64).to_le_bytes());
            h.write(key.valuation.as_bytes());
            h.write(&count.to_le_bytes());
        }
        let digest = VerdictDigest(h.finish());
        assert_ne!(digest, VerdictDigest::NO_VERDICTS, "a verdict multiset hashed to the no-verdicts marker");
        digest
    }

    /// Compares `self` (left) with `other` (right) key by key.
    pub fn diff(&self, other: &Self, sample_cap: usize) -> MultisetDiff {
        let mut diff = MultisetDiff::default();
        for KeyCounts { key, left, right } in merge_counts(&self.counts, &other.counts) {
            if left == right {
                continue;
            }
            if right == 0 {
                diff.only_left += 1;
            } else if left == 0 {
                diff.only_right += 1;
            } else {
                diff.count_differs += 1;
            }
            if diff.samples.len() < sample_cap {
                diff.samples.push(format!("{}\t{}\t{left}\t{right}", key.tp, key.valuation));
            }
        }
        diff
    }

    /// The verdicts on both sides, each with the smaller of its two counts.
    pub fn intersection(&self, other: &Self) -> Self {
        let counts = merge_counts(&self.counts, &other.counts)
            .filter(|k| k.left > 0 && k.right > 0)
            .map(|k| (k.key.clone(), k.left.min(k.right)))
            .collect();
        VerdictMultiset { counts }
    }

    /// The verdicts on either side, each with the larger of its two counts.
    pub fn union(&self, other: &Self) -> Self {
        let counts = merge_counts(&self.counts, &other.counts).map(|k| (k.key.clone(), k.left.max(k.right))).collect();
        VerdictMultiset { counts }
    }

    /// `tp\tvaluation\n` per distinct key, sorted as bytes (canon.sh's
    /// `LC_ALL=C` order), so the output is byte-comparable with
    /// `TR/harness/base_canon/R*_a`.
    pub fn write_canon<W: Write>(&self, w: W) -> io::Result<()> {
        let mut lines: Vec<String> = self
            .counts
            .keys()
            .map(|k| format!("{}\t{}\n", k.tp, k.valuation))
            .collect();
        lines.sort_unstable();
        let mut w = io::BufWriter::new(w);
        for line in &lines {
            w.write_all(line.as_bytes())?;
        }
        w.flush()
    }

    /// Reads `write_canon`'s format; every key gets count 1.
    pub fn read_canon<R: BufRead>(r: R) -> io::Result<Self> {
        let mut verdicts = VerdictMultiset::default();
        for line in r.lines() {
            let line = line?;
            let key = line.split_once('\t').and_then(|(tp, valuation)| match tp.parse() {
                Ok(TransmissionRange::Single(tp)) => Some(CanonicalVerdict { tp, valuation: valuation.to_string() }),
                _ => None,
            });
            let Some(key) = key else {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("not a canonical verdict line (tp<TAB>valuation): {line}"),
                ));
            };
            if let Entry::Vacant(slot) = verdicts.counts.entry(key) {
                slot.insert(1);
            }
        }
        Ok(verdicts)
    }

    /// Every distinct verdict with its count, in key order.
    pub fn iter(&self) -> impl Iterator<Item = (&CanonicalVerdict, u32)> {
        self.counts.iter().map(|(k, &c)| (k, c))
    }
}

impl MultisetDiff {
    /// Equal as sets: every key on one side is on the other.
    pub fn set_equal(&self) -> bool {
        self.only_left == 0 && self.only_right == 0
    }

    /// Equal as multisets: equal as sets and every count equal.
    pub fn multiset_equal(&self) -> bool {
        self.set_equal() && self.count_differs == 0
    }
}

/// MonPoly's printer is lossy on floats: it renders 7.0 as the bare token `7`,
/// textually indistinguishable from the integer 7. A single oracle line can
/// even carry both renderings in the SAME column (e.g. "(4,2) (4.5,1)"), which
/// proves the column is float-typed and that integral floats print without a
/// point. The oracle text therefore cannot carry the Int/Flt distinction, so
/// verdicts must be compared by numeric value, not by constructor.
/// (Moved verbatim from `src/bin/verify.rs`'s `norm_cst`.)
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

    fn parse(text: &str) -> (VerdictMultiset, M1Stats) {
        VerdictMultiset::from_m1_text(text.as_bytes()).expect("in-memory text reads")
    }

    fn flt(f: f64) -> Constant {
        Constant::Flt(DecimalOrInf::Decimal(Decimal::new(f)))
    }

    #[test]
    fn ranges_expand_to_one_copy_per_time_point() {
        let (v, stats) = parse("('A',1): Time point(s) 3-5\n('B',2): Time point(s) 7\n");
        let pairs: Vec<(usize, &str, u32)> =
            v.iter().map(|(k, c)| (k.tp, k.valuation.as_str(), c)).collect();
        assert_eq!(
            pairs,
            vec![(3, "('A',1)", 1), (4, "('A',1)", 1), (5, "('A',1)", 1), (7, "('B',2)", 1)]
        );
        assert_eq!(stats, M1Stats { verdict_lines: 2, settled_lines: 0, other_lines: 0 });
        assert_eq!((v.total(), v.distinct(), v.time_points()), (4, 4, 4));
    }

    #[test]
    fn settled_progress_and_event_count_lines_are_counted_not_verdicts() {
        let text = "SETTLED: Time point(s) 0-9\n#progress 12\nEvent count 3\n\
                    #note: Time point(s) 4\n('A'): Time point(s) 2\nSETTLED: Time point(s) 10\n\
                    ('A'): Time point(s) x\n";
        let (v, stats) = parse(text);
        assert_eq!(stats, M1Stats { verdict_lines: 1, settled_lines: 2, other_lines: 4 });
        assert_eq!((v.total(), v.distinct()), (1, 1));
    }

    #[test]
    fn duplicates_are_counted() {
        let (v, _) = parse("('A'): Time point(s) 1\n('A'): Time point(s) 1-2\n('B'): Time point(s) 1\n");
        let counts: Vec<u32> = v.iter().map(|(_, c)| c).collect();
        assert_eq!(counts, vec![2, 1, 1]);
        assert_eq!((v.total(), v.distinct()), (4, 3));
        assert_eq!(v.count(&CanonicalVerdict { tp: 1, valuation: "('A')".into() }), 2);
        assert_eq!((v.time_points(), v.is_empty(), VerdictMultiset::default().is_empty()), (2, false, true));
    }

    #[test]
    fn write_canon_sorts_as_bytes_like_sort_under_lc_all_c() {
        let (v, _) = parse("('B'): Time point(s) 9\n('A'): Time point(s) 10\n('A'): Time point(s) 9\n");
        let mut out = Vec::new();
        v.write_canon(&mut out).unwrap();
        assert_eq!(String::from_utf8(out.clone()).unwrap(), "10\t('A')\n9\t('A')\n9\t('B')\n");
        let back = VerdictMultiset::read_canon(out.as_slice()).unwrap();
        assert!(back.diff(&v, 4).set_equal());
        assert_eq!(back.total(), 3);
    }

    #[test]
    fn read_canon_rejects_lines_without_a_time_point() {
        assert!(VerdictMultiset::read_canon("('A')\n".as_bytes()).is_err());
        assert!(VerdictMultiset::read_canon("3-4\t('A')\n".as_bytes()).is_err());
    }

    #[test]
    fn diff_reports_count_differences_apart_from_set_differences() {
        let (left, _) = parse("('A'): Time point(s) 1\n('A'): Time point(s) 1\n('B'): Time point(s) 2\n");
        let (right, _) = parse("('A'): Time point(s) 1\n('B'): Time point(s) 3\n");
        let d = left.diff(&right, 10);
        assert_eq!((d.only_left, d.only_right, d.count_differs), (1, 1, 1));
        assert!(!d.set_equal() && !d.multiset_equal());
        assert_eq!(d.samples, vec!["1\t('A')\t2\t1", "2\t('B')\t1\t0", "3\t('B')\t0\t1"]);

        let (twice, _) = parse("('A'): Time point(s) 1\n('A'): Time point(s) 1\n");
        let (once, _) = parse("('A'): Time point(s) 1\n");
        let d = twice.diff(&once, 0);
        assert!(d.set_equal() && !d.multiset_equal());
        assert_eq!((d.count_differs, d.samples.len()), (1, 0));
        assert!(once.diff(&once, 0).multiset_equal());
    }

    #[test]
    fn intersection_keeps_shared_verdicts_and_union_every_verdict() {
        let (left, _) = parse("('A'): Time point(s) 1\n('A'): Time point(s) 1\n('B'): Time point(s) 2\n('C'): Time point(s) 4\n");
        let (right, _) = parse("('A'): Time point(s) 1\n('B'): Time point(s) 3\n('C'): Time point(s) 4\n");
        let (both, _) = parse("('A'): Time point(s) 1\n('C'): Time point(s) 4\n");
        assert!(left.intersection(&right).diff(&both, 0).multiset_equal(), "shared keys, smaller count");
        assert_eq!(left.intersection(&right), right.intersection(&left));
        let (either, _) = parse(
            "('A'): Time point(s) 1\n('A'): Time point(s) 1\n('B'): Time point(s) 2-3\n('C'): Time point(s) 4\n",
        );
        assert!(left.union(&right).diff(&either, 0).multiset_equal(), "every key, larger count");
        assert!(left.intersection(&VerdictMultiset::default()).is_empty());
        assert_eq!(left.union(&VerdictMultiset::default()), left);
    }

    #[test]
    fn insert_renders_like_the_m1_printer() {
        let mut v = VerdictMultiset::default();
        v.insert(4, &[Constant::Str("A".into()), Constant::Int(2)], Normalize::Exact);
        let (parsed, _) = parse("('A',2): Time point(s) 4\n");
        assert!(v.diff(&parsed, 0).multiset_equal());

        let mut numeric = VerdictMultiset::default();
        numeric.insert(1, &[flt(7.0)], Normalize::Numeric);
        assert_eq!(numeric.iter().next().unwrap().0.valuation, "(7)");
    }

    #[test]
    fn digests_depend_on_the_multiset_not_on_insertion_order() {
        let (a, _) = parse("('A'): Time point(s) 1\n('B',2): Time point(s) 3-4\n('A'): Time point(s) 1\n");
        let (b, _) = parse("('B',2): Time point(s) 4\n('A'): Time point(s) 1\n('B',2): Time point(s) 3\n('A'): Time point(s) 1\n");
        assert_eq!(a.digest(), b.digest());
        let (once, _) = parse("('A'): Time point(s) 1\n('B',2): Time point(s) 3-4\n");
        assert_ne!(a.digest(), once.digest(), "a count is part of the digest");
        let (moved, _) = parse("('A'): Time point(s) 2\n('A'): Time point(s) 2\n('B',2): Time point(s) 3-4\n");
        assert_ne!(a.digest(), moved.digest());
        // The valuation's length is hashed, so a tp cannot run into it.
        let (x, _) = parse("('A1'): Time point(s) 1\n");
        let (y, _) = parse("('A'): Time point(s) 11\n");
        assert_ne!(x.digest(), y.digest());
        let empty = VerdictMultiset::default().digest();
        assert_ne!(empty, VerdictDigest::NO_VERDICTS);
        assert_eq!(empty.render(), "cbf29ce484222325");
        assert_eq!(VerdictDigest::parse(&a.digest().render()), Some(a.digest()));
        for bad in ["", "-", "cbf29ce48422232", "cbf29ce4842223255", "xbf29ce484222325", "+bf29ce484222325"] {
            assert_eq!(VerdictDigest::parse(bad), None, "{bad}");
        }
    }

    #[test]
    fn followed_by_is_ordered() {
        let (a, _) = parse("('A'): Time point(s) 1\n");
        let (b, _) = parse("('B'): Time point(s) 1\n");
        let (a, b) = (a.digest(), b.digest());
        assert_ne!(a.followed_by(b), b.followed_by(a));
        assert_ne!(a.followed_by(VerdictDigest::NO_VERDICTS), a);
        assert_eq!(a.followed_by(b), a.followed_by(b));
    }

    #[test]
    #[should_panic(expected = "zero copies")]
    fn zero_copies_are_refused() {
        VerdictMultiset::default().insert_rendered(1, "('A')", 0);
    }

    #[test]
    fn time_point_ranges_parse_what_the_printer_writes() {
        for range in [TransmissionRange::Single(7), TransmissionRange::Multiple(3, 1_789_247_519)] {
            assert_eq!(range.clone().stringify().parse::<TransmissionRange>(), Ok(range));
        }
        for bad in ["", "-", "3-", "-3", "a", "3-4-5", " 3", "+3"] {
            assert!(bad.parse::<TransmissionRange>().is_err(), "{bad}");
        }
    }

    #[test]
    fn too_wide_ranges_are_an_error() {
        assert!(VerdictMultiset::from_m1_text("('A'): Time point(s) 0-10000001\n".as_bytes()).is_err());
    }

    /// `src/bin/verify.rs`'s `norm_cst` as it was before the move (292eba6d),
    /// kept as the frozen reference.
    fn old_norm_cst(c: &Constant) -> Constant {
        match c {
            Constant::Flt(DecimalOrInf::Decimal(d)) => {
                let f = d.clone().reverse();
                if f.fract() == 0.0 && f.abs() < 9.007_199_254_740_992e15 {
                    Constant::Int(f as i64)
                } else {
                    let r = (f * 10_000.0).round() / 10_000.0;
                    Constant::Flt(DecimalOrInf::Decimal(Decimal::new(r)))
                }
            }
            _ => c.clone(),
        }
    }

    #[test]
    fn normalize_constant_equals_the_old_norm_cst() {
        for c in [flt(7.0), flt(10.0 / 3.0), flt(-0.0), Constant::Int(3), Constant::Str("A".into())] {
            assert_eq!(normalize_constant(&c), old_norm_cst(&c), "{c:?}");
        }
        assert_eq!(normalize_constant(&flt(7.0)), Constant::Int(7));
        assert_eq!(normalize_constant(&flt(-0.0)), Constant::Int(0));
        assert_eq!(normalize_constant(&flt(10.0 / 3.0)), flt(3.3333));
    }
}
