//! The verify ledger (`data/Regression/verify_ledger.tsv`): for each
//! (entry, flags, cell, workers) the number of runs, failures, the failure
//! signature and the failure counts recorded at a commit, and whether the
//! runs were judged with `--strict-multiset`. A single-worker cell is
//! deterministic: its row also holds the digest of its verdict multisets,
//! and it is judged by equality with the row (digest and counts included). A
//! multi-worker cell depends on timely's scheduling, which cannot be seeded,
//! and is judged by its failure rate against the row's (Wilson 95 %
//! intervals).

use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::path::Path;

use crate::tools::verdicts::VerdictDigest;

/// The failure kinds of a run or a cell: `missing`, `spurious`, `count`,
/// `settled`, `no-oracle`, `panic:<class>`, `abort`, `timeout`, `exit:<n>`,
/// `guard`.
/// Rendered sorted and `+`-joined; empty for no failure.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Signature(BTreeSet<String>);

impl Signature {
    pub fn add(&mut self, kind: impl Into<String>) {
        let kind = kind.into();
        assert!(!kind.is_empty() && !kind.contains(['+', '\t', '\n']), "failure kind `{kind}`");
        self.0.insert(kind);
    }

    pub fn extend(&mut self, other: &Signature) {
        self.0.extend(other.0.iter().cloned());
    }

    pub fn parse(s: &str) -> Signature {
        Signature(s.split('+').filter(|k| !k.is_empty()).map(str::to_string).collect())
    }

    pub fn render(&self) -> String {
        self.0.iter().cloned().collect::<Vec<_>>().join("+")
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Every kind of `other` is one of ours.
    pub fn covers(&self, other: &Signature) -> bool {
        other.0.is_subset(&self.0)
    }
}

/// How many verdicts each failure kind of a run covers, summed over the
/// checks that found it (a verdict missing against both VeriMon and the
/// reference counts twice), and the verdicts after their time point was
/// SETTLED, counted whether or not they fail the run. A cell sums its runs':
/// at one worker an exact fact of the cell, above one worker a diagnostic.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct FailureCounts {
    /// Verdicts an oracle has and the run does not.
    pub missing: u64,
    /// Verdicts the run has and an oracle does not.
    pub spurious: u64,
    /// Verdicts whose count differs from the reference's, plus the duplicate
    /// copies when `--strict-multiset` fails duplicates.
    pub count: u64,
    /// Verdicts after their time point was SETTLED.
    pub settled: u64,
}

impl FailureCounts {
    pub const NAMES: [&'static str; 4] = ["missing", "spurious", "count", "settled"];

    /// The four counts in [`FailureCounts::NAMES`] order.
    pub fn fields(&self) -> [u64; 4] {
        [self.missing, self.spurious, self.count, self.settled]
    }

    pub fn from_fields(f: [u64; 4]) -> FailureCounts {
        let [missing, spurious, count, settled] = f;
        FailureCounts { missing, spurious, count, settled }
    }
}

impl std::ops::AddAssign for FailureCounts {
    fn add_assign(&mut self, other: FailureCounts) {
        let sum = |a: u64, b: u64| a.checked_add(b).expect("FailureCounts overflow");
        *self = FailureCounts {
            missing: sum(self.missing, other.missing),
            spurious: sum(self.spurious, other.spurious),
            count: sum(self.count, other.count),
            settled: sum(self.settled, other.settled),
        };
    }
}

/// What a ledger row is about.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct LedgerKey {
    pub entry: String,
    pub flags: String,
    pub cell: String,
    pub workers: usize,
}

/// Runs, failures and failure counts of one key, and at one worker the
/// digest of its verdicts.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CellObservation {
    pub n: u64,
    pub fails: u64,
    pub signature: Signature,
    pub counts: FailureCounts,
    /// One worker: the runs' verdict digests folded in run order (a cell of
    /// one run has that run's digest). `None` above one worker, where the
    /// verdicts depend on timely's scheduling.
    pub digest: Option<VerdictDigest>,
}

impl CellObservation {
    /// One more run with these failure kinds (none = it passed), its failure
    /// counts and, at one worker, its verdict digest
    /// ([`VerdictDigest::NO_VERDICTS`] for a run that left none). Every run
    /// of a cell carries a digest or none does.
    pub fn add_run(&mut self, kinds: &Signature, counts: FailureCounts, digest: Option<VerdictDigest>) {
        assert!(self.n == 0 || self.digest.is_some() == digest.is_some(), "a cell's runs carry digests or none does");
        self.n += 1;
        if !kinds.is_empty() {
            self.fails += 1;
            self.signature.extend(kinds);
        }
        self.counts += counts;
        self.digest = match (self.digest, digest) {
            (Some(cell), Some(run)) => Some(cell.followed_by(run)),
            (_, run) => run,
        };
        assert!(self.fails <= self.n);
    }

    pub fn rate(&self) -> f64 {
        if self.n == 0 {
            0.0
        } else {
            self.fails as f64 / self.n as f64
        }
    }

    /// The Wilson 95 % interval of the failure rate.
    pub fn wilson(&self) -> (f64, f64) {
        wilson(self.fails, self.n)
    }

    /// The digest (`-` above one worker) and the failure counts as
    /// `missing/spurious/count/settled`, for the printed summary.
    pub fn facts_text(&self) -> String {
        let counts: Vec<String> = self.counts.fields().iter().map(u64::to_string).collect();
        format!("{} {}", self.digest.map_or("-".to_string(), VerdictDigest::render), counts.join("/"))
    }

    /// The same verdict digest and failure counts: at one worker, the same
    /// verdicts judged the same way.
    pub fn same_facts(&self, other: &CellObservation) -> bool {
        self.digest == other.digest && self.counts == other.counts
    }

    /// One worker, by equality with the row: a recorded failure that is gone
    /// is FIXED; other facts (digest or counts) are CHANGED, even when both
    /// pass; the same facts are PASS, or KNOWN with the same signature and
    /// rate. More workers, by rate.
    pub fn verdict(&self, workers: usize, row: Option<&LedgerRow>) -> CellVerdict {
        if workers <= 1 {
            let Some(r) = row.map(|r| &r.observed) else {
                return if self.fails == 0 { CellVerdict::Pass } else { CellVerdict::Fail };
            };
            if r.fails > 0 && self.fails == 0 {
                CellVerdict::Fixed
            } else if !self.same_facts(r) {
                CellVerdict::Changed
            } else if self.fails == 0 && r.fails == 0 {
                CellVerdict::Pass
            } else if r.signature == self.signature && self.fails * r.n == r.fails * self.n {
                CellVerdict::Known
            } else {
                CellVerdict::Fail
            }
        } else {
            match row {
                None if self.fails > 0 => CellVerdict::FailNew,
                None => CellVerdict::Pass,
                Some(r) if !r.observed.signature.covers(&self.signature) => CellVerdict::FailNew,
                Some(r) => {
                    let (lo, hi) = self.wilson();
                    let (row_lo, row_hi) = r.observed.wilson();
                    if lo > row_hi {
                        CellVerdict::Fail
                    } else if hi < row_lo {
                        CellVerdict::Improved
                    } else {
                        CellVerdict::Pass
                    }
                }
            }
        }
    }
}

/// The Wilson score interval (95 %) of `fails` in `n`; (0, 1) for no runs.
pub fn wilson(fails: u64, n: u64) -> (f64, f64) {
    assert!(fails <= n, "{fails} failures in {n} runs");
    if n == 0 {
        return (0.0, 1.0);
    }
    let z = 1.959_963_984_540_054_f64;
    let n = n as f64;
    let p = fails as f64 / n;
    let z2 = z * z;
    let denom = 1.0 + z2 / n;
    let centre = p + z2 / (2.0 * n);
    let margin = z * (p * (1.0 - p) / n + z2 / (4.0 * n * n)).sqrt();
    (((centre - margin) / denom).max(0.0), ((centre + margin) / denom).min(1.0))
}

/// How a cell compares with its ledger row.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CellVerdict {
    Pass,
    /// The recorded failure, unchanged (one worker).
    Known,
    /// The row recorded failures; none now (one worker; a failure only under
    /// [`Expectation::Unchanged`]).
    Fixed,
    /// One worker: other verdicts or failure counts than the row's.
    Changed,
    Fail,
    /// A failure kind the row does not know, or failures without a row.
    FailNew,
    /// The failure rate is clearly below the row's (more workers).
    Improved,
    /// The entry's inputs are absent.
    Skipped,
}

/// What an invocation expects of its cells against the ledger.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Expectation {
    /// A recorded failure that is gone (FIXED) is reported, not a failure.
    FixesAllowed,
    /// `--expect-unchanged`, for a step that must not change verdicts: FIXED
    /// fails too.
    Unchanged,
}

impl CellVerdict {
    pub fn label(self) -> &'static str {
        match self {
            CellVerdict::Pass => "PASS",
            CellVerdict::Known => "KNOWN",
            CellVerdict::Fixed => "FIXED",
            CellVerdict::Changed => "CHANGED",
            CellVerdict::Fail => "FAIL",
            CellVerdict::FailNew => "FAIL(NEW)",
            CellVerdict::Improved => "IMPROVED",
            CellVerdict::Skipped => "SKIPPED",
        }
    }

    pub fn is_failure(self, expect: Expectation) -> bool {
        match self {
            CellVerdict::Fail | CellVerdict::FailNew | CellVerdict::Changed => true,
            CellVerdict::Fixed => expect == Expectation::Unchanged,
            CellVerdict::Pass | CellVerdict::Known | CellVerdict::Improved | CellVerdict::Skipped => false,
        }
    }
}

/// One ledger line.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LedgerRow {
    pub key: LedgerKey,
    pub observed: CellObservation,
    /// The runs were judged with `--strict-multiset`.
    pub strict_multiset: bool,
    pub commit: String,
    pub note: String,
}

impl LedgerRow {
    /// Asserts what every row holds: at least one worker, a digest exactly
    /// at one worker, no more failures than runs, and fields without tabs or
    /// newlines.
    fn validated(self) -> LedgerRow {
        assert!(self.key.workers >= 1, "ledger row without workers: {:?}", self.key);
        assert_eq!(self.key.workers == 1, self.observed.digest.is_some(), "a ledger row has a digest exactly at one worker: {:?}", self.key);
        assert!(self.observed.fails <= self.observed.n);
        assert!(!self.note.contains(['\t', '\n']) && !self.commit.contains(['\t', '\n']));
        self
    }
}

/// The first line of a ledger file.
const LEDGER_VERSION: &str = "# verify ledger v2";
const LEDGER_HEADER: &str =
    "entry\tflags\tcell\tworkers\tstrict_multiset\tn\tfails\tsignature\tdigest\tmissing\tspurious\tcount\tsettled\tcommit\tnote";
/// The header of the step-0 ledger, which had no digests or counts.
const LEDGER_V1_HEADER: &str = "entry\tflags\tcell\tworkers\tn\tfails\tsignature\tcommit\tnote";

fn on_off(on: bool) -> &'static str {
    if on {
        "on"
    } else {
        "off"
    }
}

/// The ledger file's rows by key.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Ledger {
    rows: BTreeMap<LedgerKey, LedgerRow>,
}

impl Ledger {
    /// A missing file is an empty ledger.
    pub fn read(path: &Path) -> Result<Ledger, String> {
        match std::fs::read_to_string(path) {
            Ok(text) => Ledger::parse(&text).map_err(|e| format!("{}: {e}", path.display())),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Ledger::default()),
            Err(e) => Err(format!("cannot read {}: {e}", path.display())),
        }
    }

    /// An empty text is an empty ledger; otherwise the first line is
    /// `# verify ledger v2`. A v1 ledger (step 0) is refused: its one-worker
    /// rows have no verdict digests to judge by.
    pub fn parse(text: &str) -> Result<Ledger, String> {
        let mut ledger = Ledger::default();
        let mut lines = text.lines().enumerate().filter(|(_, l)| !l.is_empty());
        match lines.next() {
            None => return Ok(ledger),
            Some((_, LEDGER_VERSION)) => {}
            Some((_, LEDGER_V1_HEADER)) => {
                return Err("a v1 ledger (step 0): its one-worker rows carry no verdict digests, so it cannot judge; \
                            record a new ledger with this verify (--record-ledger)"
                    .to_string())
            }
            Some((_, first)) => return Err(format!("not a verify ledger: the first line is `{first}`, not `{LEDGER_VERSION}`")),
        }
        for (no, line) in lines {
            if line == LEDGER_HEADER || line.starts_with('#') {
                continue;
            }
            let bad = || format!("line {}: `{line}`", no + 1);
            let f: Vec<&str> = line.split('\t').collect();
            let [entry, flags, cell, workers, strict, n, fails, signature, digest, missing, spurious, count, settled, commit, note] = f[..] else {
                return Err(bad());
            };
            let number = |s: &str| s.parse::<u64>().map_err(|_| bad());
            let workers: usize = workers.parse().map_err(|_| bad())?;
            let digest = match digest {
                "-" => None,
                d => Some(VerdictDigest::parse(d).ok_or_else(bad)?),
            };
            let strict_multiset = match strict {
                "on" => true,
                "off" => false,
                _ => return Err(bad()),
            };
            let (n, fails) = (number(n)?, number(fails)?);
            if workers == 0 || fails > n || (workers == 1) != digest.is_some() {
                return Err(bad());
            }
            let row = LedgerRow {
                key: LedgerKey { entry: entry.to_string(), flags: flags.to_string(), cell: cell.to_string(), workers },
                observed: CellObservation {
                    n,
                    fails,
                    signature: Signature::parse(signature),
                    counts: FailureCounts::from_fields([number(missing)?, number(spurious)?, number(count)?, number(settled)?]),
                    digest,
                },
                strict_multiset,
                commit: commit.to_string(),
                note: note.to_string(),
            };
            if ledger.rows.insert(row.key.clone(), row).is_some() {
                return Err(format!("{}: duplicate key", bad()));
            }
        }
        Ok(ledger)
    }

    pub fn get(&self, key: &LedgerKey) -> Option<&LedgerRow> {
        self.rows.get(key)
    }

    /// The keys among `keys` whose row was recorded with the other
    /// `--strict-multiset` setting (each once, in order): such a row cannot
    /// judge the cell.
    pub fn recorded_otherwise<'k>(&self, keys: impl IntoIterator<Item = &'k LedgerKey>, strict_multiset: bool) -> Vec<&'k LedgerKey> {
        let mut seen = BTreeSet::new();
        keys.into_iter()
            .filter(|k| self.rows.get(*k).is_some_and(|r| r.strict_multiset != strict_multiset))
            .filter(|k| seen.insert(*k))
            .collect()
    }

    /// Replaces the rows of these keys and keeps every other row.
    pub fn record(&mut self, rows: impl IntoIterator<Item = LedgerRow>) {
        for row in rows {
            let row = row.validated();
            self.rows.insert(row.key.clone(), row);
        }
    }

    pub fn len(&self) -> usize {
        self.rows.len()
    }

    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    pub fn render(&self) -> String {
        let mut out = format!("{LEDGER_VERSION}\n{LEDGER_HEADER}\n");
        for row in self.rows.values() {
            let o = &row.observed;
            let [missing, spurious, count, settled] = o.counts.fields();
            out.push_str(&format!(
                "{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\n",
                row.key.entry,
                row.key.flags,
                row.key.cell,
                row.key.workers,
                on_off(row.strict_multiset),
                o.n,
                o.fails,
                o.signature.render(),
                o.digest.map_or("-".to_string(), VerdictDigest::render),
                missing,
                spurious,
                count,
                settled,
                row.commit,
                row.note
            ));
        }
        out
    }

    pub fn write(&self, path: &Path) -> Result<(), String> {
        let mut f = std::fs::File::create(path).map_err(|e| format!("cannot write {}: {e}", path.display()))?;
        f.write_all(self.render().as_bytes()).map_err(|e| format!("cannot write {}: {e}", path.display()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tools::verdicts::VerdictMultiset;

    fn digest_of(text: &str) -> VerdictDigest {
        VerdictMultiset::from_m1_text(text.as_bytes()).unwrap().0.digest()
    }

    /// `n` runs at one worker (`workers` 1) or more, `fails` of them with `sig`,
    /// every run with the verdicts `verdicts` and `missing` missing verdicts.
    fn cell(workers: usize, fails: u64, n: u64, sig: &str, verdicts: &str, missing: u64) -> CellObservation {
        let mut o = CellObservation::default();
        for i in 0..n {
            let kinds = if i < fails { Signature::parse(sig) } else { Signature::default() };
            let counts = FailureCounts { missing: if i < fails { missing } else { 0 }, ..FailureCounts::default() };
            o.add_run(&kinds, counts, (workers == 1).then(|| digest_of(verdicts)));
        }
        o
    }

    fn row_of(workers: usize, observed: CellObservation) -> LedgerRow {
        LedgerRow {
            key: LedgerKey { entry: "once-1".into(), flags: "plain".into(), cell: "in-order/first/none".into(), workers },
            observed,
            strict_multiset: true,
            commit: "292eba6d".into(),
            note: String::new(),
        }
    }

    const A: &str = "('A'): Time point(s) 1\n";
    const AB: &str = "('A'): Time point(s) 1\n('B'): Time point(s) 2\n";

    #[test]
    fn wilson_bounds_match_known_values() {
        let close = |a: f64, b: f64| (a - b).abs() < 5e-4;
        let (lo, hi) = wilson(0, 10);
        assert!(close(lo, 0.0) && close(hi, 0.2775), "{lo} {hi}");
        let (lo, hi) = wilson(5, 10);
        assert!(close(lo, 0.2366) && close(hi, 0.7634), "{lo} {hi}");
        let (lo, hi) = wilson(10, 10);
        assert!(close(lo, 0.7225) && close(hi, 1.0), "{lo} {hi}");
        let (lo, hi) = wilson(1, 100);
        assert!(close(lo, 0.0018) && close(hi, 0.0545), "{lo} {hi}");
        assert_eq!(wilson(0, 0), (0.0, 1.0));
    }

    #[test]
    fn single_worker_verdicts() {
        let v = |o: CellObservation, r: Option<CellObservation>| o.verdict(1, r.map(|r| row_of(1, r)).as_ref());
        assert_eq!(v(cell(1, 0, 1, "", A, 0), None), CellVerdict::Pass);
        assert_eq!(v(cell(1, 0, 1, "", A, 0), Some(cell(1, 0, 1, "", A, 0))), CellVerdict::Pass);
        assert_eq!(v(cell(1, 1, 1, "missing", A, 1), Some(cell(1, 1, 1, "missing", A, 1))), CellVerdict::Known);
        assert_eq!(v(cell(1, 0, 1, "", AB, 0), Some(cell(1, 1, 1, "missing", A, 1))), CellVerdict::Fixed);
        assert_eq!(v(cell(1, 1, 1, "spurious", A, 0), Some(cell(1, 1, 1, "missing", A, 0))), CellVerdict::Fail);
        assert_eq!(v(cell(1, 1, 1, "missing", A, 1), None), CellVerdict::Fail);
        // The same signature and rate, but other verdicts: CHANGED (H1).
        assert_eq!(v(cell(1, 1, 1, "missing", "", 2), Some(cell(1, 1, 1, "missing", A, 1))), CellVerdict::Changed);
        // The same verdicts, other counts.
        assert_eq!(v(cell(1, 1, 1, "missing", A, 2), Some(cell(1, 1, 1, "missing", A, 1))), CellVerdict::Changed);
        // Both pass, with other verdicts (a duplicated reference, say).
        let doubled = "('A'): Time point(s) 1\n('A'): Time point(s) 1\n";
        assert_eq!(v(cell(1, 0, 1, "", doubled, 0), Some(cell(1, 0, 1, "", A, 0))), CellVerdict::Changed);
        // More runs fold more digests.
        assert_eq!(v(cell(1, 0, 2, "", A, 0), Some(cell(1, 0, 1, "", A, 0))), CellVerdict::Changed);
    }

    #[test]
    fn fixed_fails_only_when_unchanged_is_expected() {
        use Expectation::*;
        assert!(!CellVerdict::Fixed.is_failure(FixesAllowed) && CellVerdict::Fixed.is_failure(Unchanged));
        for v in [CellVerdict::Fail, CellVerdict::FailNew, CellVerdict::Changed] {
            assert!(v.is_failure(FixesAllowed) && v.is_failure(Unchanged), "{v:?}");
        }
        for v in [CellVerdict::Pass, CellVerdict::Known, CellVerdict::Improved, CellVerdict::Skipped] {
            assert!(!v.is_failure(FixesAllowed) && !v.is_failure(Unchanged), "{v:?}");
        }
    }

    #[test]
    fn multi_worker_verdicts() {
        let v = |o: CellObservation, r: Option<CellObservation>| o.verdict(4, r.map(|r| row_of(4, r)).as_ref());
        let w4 = |fails, n, sig| cell(4, fails, n, sig, "", 0);
        assert_eq!(v(w4(0, 10, ""), None), CellVerdict::Pass);
        assert_eq!(v(w4(1, 10, "missing"), None), CellVerdict::FailNew);
        assert_eq!(v(w4(1, 10, "settled"), Some(w4(1, 10, "missing"))), CellVerdict::FailNew);
        // 10/10 against 1/100: observed low 0.72 > recorded high 0.05.
        assert_eq!(v(w4(10, 10, "missing"), Some(w4(1, 100, "missing"))), CellVerdict::Fail);
        // 0/100 against 9/10: observed high 0.04 < recorded low 0.60.
        assert_eq!(v(w4(0, 100, ""), Some(w4(9, 10, "missing"))), CellVerdict::Improved);
        assert_eq!(v(w4(2, 10, "missing"), Some(w4(1, 10, "missing+count"))), CellVerdict::Pass);
        // Counts are summed above one worker but do not judge.
        assert_eq!(v(cell(4, 2, 10, "missing", "", 7), Some(cell(4, 2, 10, "missing", "", 1))), CellVerdict::Pass);
        assert_eq!(cell(4, 2, 10, "missing", "", 7).counts.missing, 14);
        assert_eq!(cell(4, 2, 10, "missing", "", 7).digest, None);
    }

    #[test]
    fn cells_fold_their_runs() {
        let one = cell(1, 0, 1, "", A, 0);
        assert_eq!(one.digest, Some(digest_of(A)), "a cell of one run has that run's digest");
        let two = cell(1, 0, 2, "", A, 0);
        assert_eq!(two.digest, Some(digest_of(A).followed_by(digest_of(A))));
        let mut crashed = CellObservation::default();
        crashed.add_run(&Signature::parse("timeout"), FailureCounts::default(), Some(VerdictDigest::NO_VERDICTS));
        assert_eq!((crashed.n, crashed.fails, crashed.digest), (1, 1, Some(VerdictDigest::NO_VERDICTS)));
        let mut sig = Signature::default();
        sig.add("spurious");
        sig.add("missing");
        assert_eq!(sig.render(), "missing+spurious");
        assert!(Signature::parse("missing+spurious+count").covers(&sig));
        let mut c = CellObservation::default();
        c.add_run(&Signature::default(), FailureCounts { settled: 2, ..FailureCounts::default() }, None);
        c.add_run(&sig, FailureCounts { missing: 1, spurious: 3, ..FailureCounts::default() }, None);
        assert_eq!((c.n, c.fails, c.signature.render().as_str()), (2, 1, "missing+spurious"));
        assert_eq!(c.counts.fields(), [1, 3, 0, 2]);
        assert_eq!(c.facts_text(), "- 1/3/0/2");
        assert_eq!(one.facts_text(), format!("{} 0/0/0/0", digest_of(A).render()));
    }

    #[test]
    #[should_panic(expected = "carry digests or none")]
    fn a_cell_mixing_digests_is_refused() {
        let mut c = CellObservation::default();
        c.add_run(&Signature::default(), FailureCounts::default(), None);
        c.add_run(&Signature::default(), FailureCounts::default(), Some(VerdictDigest::NO_VERDICTS));
    }

    #[test]
    fn ledger_parses_writes_and_records() {
        let mut ledger = Ledger::default();
        ledger.record([row_of(1, cell(1, 1, 3, "missing+panic:boom #", A, 2)), row_of(1, cell(1, 0, 1, "", AB, 0))]);
        assert_eq!(ledger.len(), 1, "the same key is replaced");
        let mut other = row_of(4, cell(4, 2, 9, "count", "", 0));
        other.observed.counts.count = 5;
        other.strict_multiset = false;
        other.note = "rate".into();
        ledger.record([other.clone()]);
        let text = ledger.render();
        assert!(text.starts_with(&format!("{LEDGER_VERSION}\n{LEDGER_HEADER}\n")), "{text}");
        let back = Ledger::parse(&text).unwrap();
        assert_eq!(back, ledger);
        assert_eq!(back.get(&other.key), Some(&other));
        assert!(Ledger::parse(&format!("{LEDGER_VERSION}\na\tb\n")).is_err());
        assert!(Ledger::parse(&format!("{LEDGER_VERSION}\n{0}\n{0}\n", text.lines().nth(2).unwrap())).unwrap_err().contains("duplicate"));
        assert_eq!(Ledger::parse("").unwrap(), Ledger::default());
        assert_eq!(Ledger::parse(&format!("{LEDGER_VERSION}\n{LEDGER_HEADER}\n")).unwrap(), Ledger::default());
    }

    #[test]
    fn malformed_and_v1_ledgers_are_refused() {
        let v1 = format!("{LEDGER_V1_HEADER}\nonce-1\tplain\tin-order/first/none\t1\t1\t0\t\t292eba6d\t\n");
        assert!(Ledger::parse(&v1).unwrap_err().contains("v1 ledger"));
        assert!(Ledger::parse("entry\tflags\n").unwrap_err().contains("not a verify ledger"));
        let line = |workers: &str, strict: &str, digest: &str| {
            format!("{LEDGER_VERSION}\nonce-1\tplain\tin-order/first/none\t{workers}\t{strict}\t1\t0\t\t{digest}\t0\t0\t0\t0\t292eba6d\t\n")
        };
        let d = digest_of(A).render();
        assert!(Ledger::parse(&line("1", "on", &d)).is_ok());
        assert!(Ledger::parse(&line("2", "off", "-")).is_ok());
        assert!(Ledger::parse(&line("1", "on", "-")).is_err(), "one worker needs a digest");
        assert!(Ledger::parse(&line("2", "on", &d)).is_err(), "more workers have none");
        assert!(Ledger::parse(&line("0", "on", "-")).is_err());
        assert!(Ledger::parse(&line("1", "yes", &d)).is_err());
        assert!(Ledger::parse(&line("1", "on", "12")).is_err());
    }

    #[test]
    fn rows_recorded_with_the_other_strict_setting_are_found() {
        let mut ledger = Ledger::default();
        let strict = row_of(1, cell(1, 0, 1, "", A, 0));
        let mut lax = row_of(2, cell(2, 0, 3, "", "", 0));
        lax.strict_multiset = false;
        ledger.record([strict.clone(), lax.clone()]);
        let absent = LedgerKey { workers: 4, ..strict.key.clone() };
        let keys = [strict.key.clone(), lax.key.clone(), lax.key.clone(), absent];
        assert_eq!(ledger.recorded_otherwise(&keys, true), vec![&lax.key]);
        assert_eq!(ledger.recorded_otherwise(&keys, false), vec![&strict.key]);
    }
}
