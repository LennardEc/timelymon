//! What verify reports: one [`RunRow`] per child run (its failure kinds from
//! the exit class, the run's own checks and the oracles), one [`CellRow`] per
//! (entry, flags, cell, workers) judged against the ledger, and the three
//! files `runs_<stamp>.tsv`, `cells_<stamp>.tsv` and `report_<stamp>.json`.

use std::fmt::Write as _;
use std::path::Path;

use super::check::{ExitClass, RunRecord, SettledViolation};
use super::ledger::{CellObservation, CellVerdict, Ledger, LedgerKey, LedgerRow, Signature};
use crate::progress::SourceCounters;
use crate::tools::claims::json_str;
use crate::tools::verdicts::{MultisetDiff, VerdictMultiset};

/// The numbers of a finished run.
#[derive(Clone, Debug, PartialEq)]
pub struct RunSummary {
    pub elapsed_s: f64,
    pub total: u64,
    pub distinct: usize,
    pub time_points: usize,
    pub settled_total: u64,
    /// The first few settled violations, for the report.
    pub settled: Vec<SettledViolation>,
    pub guard: SourceCounters,
    pub island_claims: usize,
}

impl RunSummary {
    /// Settled violations shown per run.
    pub const SETTLED_SHOWN: usize = 10;

    pub fn of(record: &RunRecord) -> RunSummary {
        RunSummary {
            elapsed_s: record.elapsed_s,
            total: record.verdicts.total(),
            distinct: record.verdicts.distinct(),
            time_points: record.verdicts.time_points(),
            settled_total: record.settled_total,
            settled: record.settled.iter().take(Self::SETTLED_SHOWN).cloned().collect(),
            guard: record.guard,
            island_claims: record.island_claims,
        }
    }

    pub fn duplicates(&self) -> u64 {
        self.total - self.distinct as u64
    }
}

/// What a run's verdicts are compared with.
#[derive(Clone, Copy)]
pub struct Oracles<'a> {
    /// VeriMon's verdicts, compared as sets (MonPoly deduplicates its input).
    pub verimon: Option<&'a VerdictMultiset>,
    /// The reference run's verdicts, compared as multisets.
    pub reference: Option<&'a VerdictMultiset>,
    /// `--strict-multiset`: a duplicate verdict fails the run.
    pub strict_multiset: bool,
    /// A verdict after SETTLED fails the run (`--settled-check fail`); else
    /// it is only counted.
    pub settled_fails: bool,
    /// Samples kept per diff.
    pub sample_cap: usize,
}

/// One child run, judged.
#[derive(Clone, Debug)]
pub struct RunRow {
    pub key: LedgerKey,
    pub run: usize,
    pub repeat: usize,
    pub seed: Option<u64>,
    pub reference: bool,
    pub exit: ExitClass,
    /// `None` when the run did not finish.
    pub summary: Option<RunSummary>,
    /// `expected.diff(run)`: only_left = missing, only_right = spurious.
    pub verimon: Option<MultisetDiff>,
    /// `reference.diff(run)`.
    pub invariance: Option<MultisetDiff>,
    pub kinds: Signature,
    pub schedule_file: Option<String>,
    pub order_file: Option<String>,
    pub stderr_file: Option<String>,
}

impl RunRow {
    /// Judges a run: its exit class, the guard, the settled check, and each
    /// oracle (VeriMon by set; the reference by multiset, `count` when only
    /// the counts differ).
    pub fn judge(key: LedgerKey, run: usize, repeat: usize, seed: Option<u64>, reference: bool, exit: ExitClass, record: Option<&RunRecord>, oracles: &Oracles) -> RunRow {
        let mut kinds = Signature::default();
        if let Some(k) = exit.kind() {
            kinds.add(k);
        }
        let summary = record.map(RunSummary::of);
        let (mut verimon, mut invariance) = (None, None);
        if let (Some(record), Some(s)) = (record, &summary) {
            if !s.guard.is_clean() {
                kinds.add("guard");
            }
            if s.settled_total > 0 && oracles.settled_fails {
                kinds.add("settled");
            }
            if oracles.strict_multiset && s.duplicates() > 0 {
                kinds.add("count");
            }
            if let Some(expected) = oracles.verimon {
                let d = expected.diff(&record.verdicts, oracles.sample_cap);
                if d.only_left > 0 {
                    kinds.add("missing");
                }
                if d.only_right > 0 {
                    kinds.add("spurious");
                }
                verimon = Some(d);
            }
            if let Some(reference) = oracles.reference {
                let d = reference.diff(&record.verdicts, oracles.sample_cap);
                if d.only_left > 0 {
                    kinds.add("missing");
                }
                if d.only_right > 0 {
                    kinds.add("spurious");
                }
                if d.count_differs > 0 {
                    kinds.add("count");
                }
                invariance = Some(d);
            }
        }
        RunRow { key, run, repeat, seed, reference, exit, summary, verimon, invariance, kinds, schedule_file: None, order_file: None, stderr_file: None }
    }

    pub fn pass(&self) -> bool {
        self.kinds.is_empty()
    }
}

/// One (entry, flags, cell, workers), judged against its ledger row.
#[derive(Clone, Debug)]
pub struct CellRow {
    pub key: LedgerKey,
    pub observed: CellObservation,
    pub ledger: Option<LedgerRow>,
    pub verdict: CellVerdict,
}

impl CellRow {
    /// The runs grouped by key, in first-appearance order.
    pub fn of_runs(runs: &[RunRow], ledger: &Ledger) -> Vec<CellRow> {
        let mut rows: Vec<CellRow> = Vec::new();
        let mut index: std::collections::HashMap<LedgerKey, usize> = std::collections::HashMap::new();
        for r in runs {
            let i = *index.entry(r.key.clone()).or_insert_with(|| {
                rows.push(CellRow { key: r.key.clone(), observed: CellObservation::default(), ledger: ledger.get(&r.key).cloned(), verdict: CellVerdict::Pass });
                rows.len() - 1
            });
            rows[i].observed.add_run(&r.kinds);
        }
        for row in &mut rows {
            row.verdict = row.observed.verdict(row.key.workers, row.ledger.as_ref());
        }
        rows
    }

    /// An entry whose inputs are absent.
    pub fn skipped(entry: &str) -> CellRow {
        CellRow {
            key: LedgerKey { entry: entry.to_string(), flags: "-".into(), cell: "-".into(), workers: 0 },
            observed: CellObservation::default(),
            ledger: None,
            verdict: CellVerdict::Skipped,
        }
    }

    /// The ledger row this cell records at `commit`.
    pub fn ledger_row(&self, commit: &str) -> LedgerRow {
        LedgerRow { key: self.key.clone(), observed: self.observed.clone(), commit: commit.to_string(), note: String::new() }
    }
}

fn opt<T: ToString>(v: &Option<T>) -> String {
    v.as_ref().map_or("-".to_string(), |x| x.to_string())
}

/// `runs_<stamp>.tsv`: one row per child run.
pub fn write_runs_tsv(path: &Path, rows: &[RunRow]) -> Result<(), String> {
    let mut out = String::from(
        "entry\tflags\tcell\tworkers\trun\trepeat\tseed\treference\texit\telapsed_s\ttotal\tdistinct\tduplicates\t\
         oracle\toracle_missing\toracle_spurious\tinv_only_ref\tinv_only_run\tinv_count_differs\tsettled",
    );
    for name in SourceCounters::NAMES {
        out.push('\t');
        out.push_str(name);
    }
    out.push_str("\tisland_claims\tkinds\tschedule\torder\tstderr\n");
    for r in rows {
        let s = r.summary.as_ref();
        let _ = write!(
            out,
            "{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}\t{}",
            r.key.entry,
            r.key.flags,
            r.key.cell,
            r.key.workers,
            r.run,
            r.repeat,
            opt(&r.seed),
            r.reference as u8,
            r.exit.label(),
            opt(&s.map(|s| format!("{:.4}", s.elapsed_s))),
            opt(&s.map(|s| s.total)),
            opt(&s.map(|s| s.distinct)),
            opt(&s.map(|s| s.duplicates())),
            if r.verimon.is_some() { "verimon" } else { "-" },
            opt(&r.verimon.as_ref().map(|d| d.only_left)),
            opt(&r.verimon.as_ref().map(|d| d.only_right)),
            opt(&r.invariance.as_ref().map(|d| d.only_left)),
            opt(&r.invariance.as_ref().map(|d| d.only_right)),
            opt(&r.invariance.as_ref().map(|d| d.count_differs)),
            opt(&s.map(|s| s.settled_total)),
        );
        for f in s.map_or([None; 6], |s| s.guard.fields().map(Some)) {
            let _ = write!(out, "\t{}", opt(&f));
        }
        let _ = writeln!(
            out,
            "\t{}\t{}\t{}\t{}\t{}",
            opt(&s.map(|s| s.island_claims)),
            if r.kinds.is_empty() { "-".to_string() } else { r.kinds.render() },
            opt(&r.schedule_file),
            opt(&r.order_file),
            opt(&r.stderr_file)
        );
    }
    std::fs::write(path, out).map_err(|e| format!("cannot write {}: {e}", path.display()))
}

/// `cells_<stamp>.tsv`: one row per (entry, flags, cell, workers).
pub fn write_cells_tsv(path: &Path, rows: &[CellRow]) -> Result<(), String> {
    let mut out = String::from(
        "entry\tflags\tcell\tworkers\tn\tfails\trate\twilson_lo\twilson_hi\tsignature\tledger_n\tledger_fails\tledger_signature\tverdict\n",
    );
    for c in rows {
        let (lo, hi) = c.observed.wilson();
        let _ = writeln!(
            out,
            "{}\t{}\t{}\t{}\t{}\t{}\t{:.4}\t{:.4}\t{:.4}\t{}\t{}\t{}\t{}\t{}",
            c.key.entry,
            c.key.flags,
            c.key.cell,
            c.key.workers,
            c.observed.n,
            c.observed.fails,
            c.observed.rate(),
            lo,
            hi,
            if c.observed.signature.is_empty() { "-".to_string() } else { c.observed.signature.render() },
            opt(&c.ledger.as_ref().map(|l| l.observed.n)),
            opt(&c.ledger.as_ref().map(|l| l.observed.fails)),
            c.ledger.as_ref().map_or("-".to_string(), |l| l.observed.signature.render()),
            c.verdict.label()
        );
    }
    std::fs::write(path, out).map_err(|e| format!("cannot write {}: {e}", path.display()))
}

/// The report's metadata: one entry per subject plus the invocation.
pub struct ReportMeta {
    /// `(key, value)` pairs written as JSON strings or raw numbers.
    pub fields: Vec<(String, JsonValue)>,
    pub subjects: Vec<Vec<(String, JsonValue)>>,
}

/// A JSON scalar.
#[derive(Clone, Debug)]
pub enum JsonValue {
    Str(String),
    Num(String),
    Bool(bool),
    Null,
    /// Already rendered JSON (an object or an array).
    Raw(String),
}

impl JsonValue {
    pub fn num(n: impl ToString) -> JsonValue {
        JsonValue::Num(n.to_string())
    }

    pub fn opt_str(s: Option<impl ToString>) -> JsonValue {
        s.map_or(JsonValue::Null, |s| JsonValue::Str(s.to_string()))
    }

    fn render(&self) -> String {
        match self {
            JsonValue::Str(s) => json_str(s),
            JsonValue::Num(n) => n.clone(),
            JsonValue::Bool(b) => b.to_string(),
            JsonValue::Null => "null".to_string(),
            JsonValue::Raw(r) => r.clone(),
        }
    }
}

fn object(fields: &[(String, JsonValue)], indent: &str) -> String {
    let body: Vec<String> = fields.iter().map(|(k, v)| format!("{indent}  {}: {}", json_str(k), v.render())).collect();
    format!("{{\n{}\n{indent}}}", body.join(",\n"))
}

fn diff_json(d: &MultisetDiff) -> String {
    let samples: Vec<String> = d.samples.iter().map(|s| json_str(s)).collect();
    format!(
        "{{\"only_left\": {}, \"only_right\": {}, \"count_differs\": {}, \"samples\": [{}]}}",
        d.only_left,
        d.only_right,
        d.count_differs,
        samples.join(", ")
    )
}

/// `report_<stamp>.json`: the metadata and every run (verify's historical
/// per-run keys, plus the new checks).
pub fn write_report_json(path: &Path, meta: &ReportMeta, rows: &[RunRow]) -> Result<(), String> {
    let mut j = String::from("{\n");
    for (k, v) in &meta.fields {
        let _ = writeln!(j, "  {}: {},", json_str(k), v.render());
    }
    let subjects: Vec<String> = meta.subjects.iter().map(|s| format!("    {}", object(s, "    "))).collect();
    let _ = writeln!(j, "  \"subjects\": [\n{}\n  ],", subjects.join(",\n"));
    j.push_str("  \"runs\": [\n");
    for (i, r) in rows.iter().enumerate() {
        let s = r.summary.as_ref();
        let mut fields: Vec<(String, JsonValue)> = vec![
            ("entry".into(), JsonValue::Str(r.key.entry.clone())),
            ("flags".into(), JsonValue::Str(r.key.flags.clone())),
            ("mode".into(), JsonValue::Str(r.key.cell.clone())),
            ("workers".into(), JsonValue::num(r.key.workers)),
            ("run".into(), JsonValue::num(r.run)),
            ("repeat".into(), JsonValue::num(r.repeat)),
            ("seed".into(), r.seed.map_or(JsonValue::Null, JsonValue::num)),
            ("reference".into(), JsonValue::Bool(r.reference)),
            ("exit".into(), JsonValue::Str(r.exit.label())),
            ("pass".into(), JsonValue::Bool(r.pass())),
            ("kinds".into(), JsonValue::Str(r.kinds.render())),
            ("order_file".into(), JsonValue::opt_str(r.order_file.as_ref())),
            ("schedule_file".into(), JsonValue::opt_str(r.schedule_file.as_ref())),
            ("stderr_file".into(), JsonValue::opt_str(r.stderr_file.as_ref())),
        ];
        if let Some(s) = s {
            fields.extend([
                ("elapsed_s".into(), JsonValue::num(s.elapsed_s)),
                ("tuples".into(), JsonValue::num(s.total)),
                ("distinct".into(), JsonValue::num(s.distinct)),
                ("duplicates".into(), JsonValue::num(s.duplicates())),
                ("timepoints".into(), JsonValue::num(s.time_points)),
                ("settled_violations".into(), JsonValue::num(s.settled_total)),
                ("island_claims".into(), JsonValue::num(s.island_claims)),
            ]);
            for (name, v) in SourceCounters::NAMES.iter().zip(s.guard.fields()) {
                fields.push((format!("guard_{name}"), JsonValue::num(v)));
            }
        }
        if let Some(d) = &r.verimon {
            fields.push(("verimon".into(), JsonValue::Raw(diff_json(d))));
        }
        if let Some(d) = &r.invariance {
            fields.push(("invariance".into(), JsonValue::Raw(diff_json(d))));
        }
        if let Some(s) = s.filter(|s| !s.settled.is_empty()) {
            let v: Vec<String> = s
                .settled
                .iter()
                .map(|v| format!("{{\"worker\": {}, \"tp\": {}, \"valuation\": {}}}", v.worker, v.tp, json_str(&v.valuation)))
                .collect();
            fields.push(("settled".into(), JsonValue::Raw(format!("[{}]", v.join(", ")))));
        }
        let obj = object(&fields, "    ");
        let _ = write!(j, "    {obj}{}\n", if i + 1 == rows.len() { "" } else { "," });
    }
    j.push_str("  ]\n}\n");
    std::fs::write(path, j).map_err(|e| format!("cannot write {}: {e}", path.display()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tools::verify::cell::Cell;

    fn record(text: &str) -> RunRecord {
        let (verdicts, _) = VerdictMultiset::from_m1_text(text.as_bytes()).unwrap();
        RunRecord {
            cell: Cell::parse("reverse/first/none").unwrap(),
            workers: 2,
            seed: 0,
            flags: "plain".into(),
            elapsed_s: 0.5,
            guard: SourceCounters::default(),
            verdicts,
            settled: Vec::new(),
            settled_total: 0,
            island_claims: 0,
        }
    }

    fn key(workers: usize) -> LedgerKey {
        LedgerKey { entry: "once-1".into(), flags: "plain".into(), cell: "reverse/first/none".into(), workers }
    }

    #[test]
    fn runs_are_judged_by_every_check() {
        let (reference, _) = VerdictMultiset::from_m1_text("(1): Time point(s) 1-2\n".as_bytes()).unwrap();
        let oracles = Oracles { verimon: Some(&reference), reference: Some(&reference), strict_multiset: false, settled_fails: true, sample_cap: 5 };
        let same = record("(1): Time point(s) 1-2\n");
        let row = RunRow::judge(key(2), 0, 0, None, false, ExitClass::Ok, Some(&same), &oracles);
        assert!(row.pass(), "{:?}", row.kinds);
        let doubled = record("(1): Time point(s) 1-2\n(1): Time point(s) 2\n");
        let row = RunRow::judge(key(2), 0, 0, None, false, ExitClass::Ok, Some(&doubled), &oracles);
        assert_eq!(row.kinds.render(), "count", "set-equal for VeriMon, count for the reference");
        let lost = record("(1): Time point(s) 1\n(2): Time point(s) 1\n");
        let row = RunRow::judge(key(2), 0, 0, None, false, ExitClass::Ok, Some(&lost), &oracles);
        assert_eq!(row.kinds.render(), "missing+spurious");
        let mut dirty = same.clone();
        dirty.guard.dropped_facts = 1;
        dirty.settled_total = 2;
        let row = RunRow::judge(key(2), 0, 0, None, false, ExitClass::Ok, Some(&dirty), &oracles);
        assert_eq!(row.kinds.render(), "guard+settled");
        let noted = Oracles { settled_fails: false, ..oracles };
        let row = RunRow::judge(key(2), 0, 0, None, false, ExitClass::Ok, Some(&dirty), &noted);
        assert_eq!(row.kinds.render(), "guard", "settled violations only counted");
        assert_eq!(row.summary.unwrap().settled_total, 2);
        let row = RunRow::judge(key(2), 0, 0, None, false, ExitClass::Abort { signal: 6 }, None, &oracles);
        assert_eq!(row.kinds.render(), "abort");
        let strict = Oracles { strict_multiset: true, ..oracles };
        let row = RunRow::judge(key(1), 0, 0, None, false, ExitClass::Ok, Some(&doubled), &Oracles { reference: None, ..strict });
        assert_eq!(row.kinds.render(), "count");
    }

    #[test]
    fn cells_group_runs_and_reports_are_written() {
        let (reference, _) = VerdictMultiset::from_m1_text("(1): Time point(s) 1\n".as_bytes()).unwrap();
        let oracles = Oracles { verimon: None, reference: Some(&reference), strict_multiset: false, settled_fails: true, sample_cap: 5 };
        let ok = record("(1): Time point(s) 1\n");
        let rows = vec![
            RunRow::judge(key(1), 0, 0, Some(3), true, ExitClass::Ok, Some(&ok), &oracles),
            RunRow::judge(key(2), 0, 0, Some(3), false, ExitClass::Ok, Some(&ok), &oracles),
            RunRow::judge(key(2), 0, 1, Some(3), false, ExitClass::Timeout, None, &oracles),
        ];
        let cells = CellRow::of_runs(&rows, &Ledger::default());
        assert_eq!(cells.len(), 2);
        assert_eq!((cells[0].observed.n, cells[0].verdict), (1, CellVerdict::Pass));
        assert_eq!((cells[1].observed.n, cells[1].observed.fails, cells[1].verdict), (2, 1, CellVerdict::FailNew));
        let dir = std::env::temp_dir().join(format!("verify_report_test_{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        write_runs_tsv(&dir.join("runs.tsv"), &rows).unwrap();
        write_cells_tsv(&dir.join("cells.tsv"), &cells).unwrap();
        let meta = ReportMeta { fields: vec![("base_seed".into(), JsonValue::num(1))], subjects: vec![vec![("id".into(), JsonValue::Str("once-1".into()))]] };
        write_report_json(&dir.join("report.json"), &meta, &rows).unwrap();
        let runs = std::fs::read_to_string(dir.join("runs.tsv")).unwrap();
        let header_cols = runs.lines().next().unwrap().split('\t').count();
        assert!(runs.lines().all(|l| l.split('\t').count() == header_cols), "{runs}");
        assert!(runs.lines().nth(3).unwrap().contains("\ttimeout\t"));
        let cells_text = std::fs::read_to_string(dir.join("cells.tsv")).unwrap();
        assert!(cells_text.contains("FAIL(NEW)"));
        let json = std::fs::read_to_string(dir.join("report.json")).unwrap();
        assert!(json.contains("\"mode\": \"reverse/first/none\"") && json.contains("\"invariance\": {\"only_left\": 0"));
        assert_eq!(json.matches('{').count(), json.matches('}').count());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
