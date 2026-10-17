//! The verify ledger (`data/Regression/verify_ledger.tsv`): for each
//! (entry, flags, cell, workers) the number of runs, failures and the failure
//! signature recorded at a commit. A single-worker cell is deterministic and
//! judged by equality with its row; a multi-worker cell depends on timely's
//! scheduling, which cannot be seeded, and is judged by its failure rate
//! against the row's (Wilson 95 % intervals).

use std::collections::{BTreeMap, BTreeSet};
use std::io::Write;
use std::path::Path;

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

/// What a ledger row is about.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct LedgerKey {
    pub entry: String,
    pub flags: String,
    pub cell: String,
    pub workers: usize,
}

/// Runs and failures of one key.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct CellObservation {
    pub n: u64,
    pub fails: u64,
    pub signature: Signature,
}

impl CellObservation {
    /// One more run with these failure kinds (none = it passed).
    pub fn add_run(&mut self, kinds: &Signature) {
        self.n += 1;
        if !kinds.is_empty() {
            self.fails += 1;
            self.signature.extend(kinds);
        }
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

    /// The table of the spec (A2.7): one worker by equality with the row,
    /// more by rate.
    pub fn verdict(&self, workers: usize, row: Option<&LedgerRow>) -> CellVerdict {
        if workers <= 1 {
            match row {
                _ if self.fails == 0 && row.map_or(true, |r| r.observed.fails == 0) => CellVerdict::Pass,
                Some(r)
                    if r.observed.signature == self.signature
                        && self.fails * r.observed.n == r.observed.fails * self.n =>
                {
                    CellVerdict::Known
                }
                Some(r) if r.observed.fails > 0 && self.fails == 0 => CellVerdict::Fixed,
                _ => CellVerdict::Fail,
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
    /// The row recorded failures; none now (one worker; reported, not a failure).
    Fixed,
    Fail,
    /// A failure kind the row does not know, or failures without a row.
    FailNew,
    /// The failure rate is clearly below the row's (more workers).
    Improved,
    /// The entry's inputs are absent.
    Skipped,
}

impl CellVerdict {
    pub fn label(self) -> &'static str {
        match self {
            CellVerdict::Pass => "PASS",
            CellVerdict::Known => "KNOWN",
            CellVerdict::Fixed => "FIXED",
            CellVerdict::Fail => "FAIL",
            CellVerdict::FailNew => "FAIL(NEW)",
            CellVerdict::Improved => "IMPROVED",
            CellVerdict::Skipped => "SKIPPED",
        }
    }

    pub fn is_failure(self) -> bool {
        matches!(self, CellVerdict::Fail | CellVerdict::FailNew)
    }
}

/// One ledger line.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LedgerRow {
    pub key: LedgerKey,
    pub observed: CellObservation,
    pub commit: String,
    pub note: String,
}

const LEDGER_HEADER: &str = "entry\tflags\tcell\tworkers\tn\tfails\tsignature\tcommit\tnote";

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

    pub fn parse(text: &str) -> Result<Ledger, String> {
        let mut ledger = Ledger::default();
        for (no, line) in text.lines().enumerate() {
            if line.is_empty() || line == LEDGER_HEADER || line.starts_with('#') {
                continue;
            }
            let bad = || format!("line {}: `{line}`", no + 1);
            let f: Vec<&str> = line.split('\t').collect();
            let [entry, flags, cell, workers, n, fails, signature, commit, note] = f[..] else { return Err(bad()) };
            let row = LedgerRow {
                key: LedgerKey {
                    entry: entry.to_string(),
                    flags: flags.to_string(),
                    cell: cell.to_string(),
                    workers: workers.parse().map_err(|_| bad())?,
                },
                observed: CellObservation {
                    n: n.parse().map_err(|_| bad())?,
                    fails: fails.parse().map_err(|_| bad())?,
                    signature: Signature::parse(signature),
                },
                commit: commit.to_string(),
                note: note.to_string(),
            };
            if row.observed.fails > row.observed.n {
                return Err(bad());
            }
            if ledger.rows.insert(row.key.clone(), row).is_some() {
                return Err(format!("{}: duplicate key", bad()));
            }
        }
        Ok(ledger)
    }

    pub fn get(&self, key: &LedgerKey) -> Option<&LedgerRow> {
        self.rows.get(key)
    }

    /// Replaces the rows of these keys and keeps every other row.
    pub fn record(&mut self, rows: impl IntoIterator<Item = LedgerRow>) {
        for row in rows {
            assert!(!row.note.contains(['\t', '\n']) && !row.commit.contains(['\t', '\n']));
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
        let mut out = String::from(LEDGER_HEADER);
        out.push('\n');
        for row in self.rows.values() {
            out.push_str(&format!(
                "{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\n",
                row.key.entry,
                row.key.flags,
                row.key.cell,
                row.key.workers,
                row.observed.n,
                row.observed.fails,
                row.observed.signature.render(),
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

    fn obs(fails: u64, n: u64, sig: &str) -> CellObservation {
        CellObservation { n, fails, signature: Signature::parse(sig) }
    }

    fn row(fails: u64, n: u64, sig: &str) -> LedgerRow {
        LedgerRow {
            key: LedgerKey { entry: "once-1".into(), flags: "plain".into(), cell: "in-order/first/none".into(), workers: 1 },
            observed: obs(fails, n, sig),
            commit: "292eba6d".into(),
            note: String::new(),
        }
    }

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
        let v = |o: CellObservation, r: Option<LedgerRow>| o.verdict(1, r.as_ref());
        assert_eq!(v(obs(0, 1, ""), None), CellVerdict::Pass);
        assert_eq!(v(obs(0, 1, ""), Some(row(0, 1, ""))), CellVerdict::Pass);
        assert_eq!(v(obs(1, 1, "missing"), Some(row(1, 1, "missing"))), CellVerdict::Known);
        assert_eq!(v(obs(2, 4, "missing"), Some(row(1, 2, "missing"))), CellVerdict::Known);
        assert_eq!(v(obs(0, 1, ""), Some(row(1, 1, "missing"))), CellVerdict::Fixed);
        assert_eq!(v(obs(1, 1, "spurious"), Some(row(1, 1, "missing"))), CellVerdict::Fail);
        assert_eq!(v(obs(1, 2, "missing"), Some(row(2, 2, "missing"))), CellVerdict::Fail);
        assert_eq!(v(obs(1, 1, "missing"), None), CellVerdict::Fail);
    }

    #[test]
    fn multi_worker_verdicts() {
        let v = |o: CellObservation, r: Option<LedgerRow>| o.verdict(4, r.as_ref());
        assert_eq!(v(obs(0, 10, ""), None), CellVerdict::Pass);
        assert_eq!(v(obs(1, 10, "missing"), None), CellVerdict::FailNew);
        assert_eq!(v(obs(1, 10, "settled"), Some(row(1, 10, "missing"))), CellVerdict::FailNew);
        // 10/10 against 1/100: observed low 0.72 > recorded high 0.05.
        assert_eq!(v(obs(10, 10, "missing"), Some(row(1, 100, "missing"))), CellVerdict::Fail);
        // 0/100 against 9/10: observed high 0.04 < recorded low 0.60.
        assert_eq!(v(obs(0, 100, ""), Some(row(9, 10, "missing"))), CellVerdict::Improved);
        assert_eq!(v(obs(2, 10, "missing"), Some(row(1, 10, "missing+count"))), CellVerdict::Pass);
        assert!(CellVerdict::FailNew.is_failure() && CellVerdict::Fail.is_failure());
        assert!(!CellVerdict::Fixed.is_failure() && !CellVerdict::Skipped.is_failure());
    }

    #[test]
    fn ledger_parses_writes_and_records() {
        let mut ledger = Ledger::default();
        ledger.record([row(1, 3, "missing+panic:boom #"), row(0, 1, "")]);
        assert_eq!(ledger.len(), 1, "the same key is replaced");
        let mut other = row(2, 9, "count");
        other.key.workers = 4;
        other.note = "rate".into();
        ledger.record([other.clone()]);
        let text = ledger.render();
        assert!(text.starts_with(LEDGER_HEADER));
        let back = Ledger::parse(&text).unwrap();
        assert_eq!(back, ledger);
        assert_eq!(back.get(&other.key), Some(&other));
        assert!(Ledger::parse("a\tb\n").is_err());
        assert!(Ledger::parse(&format!("{0}\n{0}\n", text.lines().nth(1).unwrap())).is_err());
        let mut sig = Signature::default();
        sig.add("spurious");
        sig.add("missing");
        assert_eq!(sig.render(), "missing+spurious");
        assert!(Signature::parse("missing+spurious+count").covers(&sig));
        let mut cell = CellObservation::default();
        cell.add_run(&Signature::default());
        cell.add_run(&sig);
        assert_eq!((cell.n, cell.fails, cell.signature.render().as_str()), (2, 1, "missing+spurious"));
    }
}
