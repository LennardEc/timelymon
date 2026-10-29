//! One verify run in a child process. A [`ChildJob`] is everything a run
//! needs; the parent renders it as the child's command line (`verify`'s own
//! flags plus the hidden `--child-*` ones), the child parses it back, runs it
//! and writes a [`RunRecord`]; [`ChildRunner`] spawns the child under the run
//! deadline and classifies how it ended. A panicking or hanging run is then a
//! recorded result instead of the end of the whole matrix.

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::{self, Receiver};
use std::sync::Arc;
use std::thread::JoinHandle;
use std::time::Duration;

use super::cell::Cell;
use super::check::{ExitClass, RunRecord};
use super::process::run_to_file;
use super::run::{run_in_process, MonitorFlags, StepCadence};
use super::schedule::{read_order_file, DelayModel, Schedule, ScheduleKnobs};
use super::trace::{Trace, TraceSource};
use crate::parser::signature_parser::parse_signature;

/// Everything one run needs.
#[derive(Clone, Debug)]
pub struct ChildJob {
    pub formula: String,
    pub sig: PathBuf,
    pub source: TraceSource,
    pub flags: MonitorFlags,
    pub knobs: ScheduleKnobs,
    pub cadence: StepCadence,
    /// A `.order` file replacing the drawn fact order.
    pub replay_order: Option<PathBuf>,
    /// A `.schedule` file replacing the whole schedule.
    pub replay_schedule: Option<PathBuf>,
    pub cell: Cell,
    pub workers: usize,
    pub seed: u64,
}

impl ChildJob {
    /// The trace with the signature applied.
    pub fn read_trace(&self) -> Result<Trace, String> {
        let sig = parse_signature(self.sig.to_string_lossy().to_string())
            .ok_or_else(|| format!("cannot read signature {}", self.sig.display()))?;
        Trace::read(&self.source, &sig)
    }

    /// The run's schedule: the replayed one, or the cell's under the seed
    /// (with a replayed fact order). Panics on an untruthful schedule.
    pub fn schedule(&self, trace: &Trace) -> Result<Schedule, String> {
        self.schedule_and_order(trace).map(|(schedule, _)| schedule)
    }

    /// [`ChildJob::schedule`] and, as [`Schedule::build`] gives it, the drawn
    /// fact order (a `.order` file) of a cell whose only randomness it is.
    pub fn schedule_and_order(&self, trace: &Trace) -> Result<(Schedule, Option<Vec<usize>>), String> {
        if let Some(path) = &self.replay_schedule {
            return Schedule::read(trace, path, self.flags.timestamp_source()).map(|s| (s, None));
        }
        let order = self.replay_order.as_deref().map(read_order_file).transpose()?;
        let (schedule, drawn) =
            Schedule::build(trace, &self.cell, &self.knobs, self.seed, order.as_deref(), self.flags.timestamp_source());
        Ok((schedule, drawn.filter(|_| self.cell.is_order_only_randomized())))
    }

    /// Runs the job in this process and checks it.
    pub fn run(&self) -> Result<RunRecord, String> {
        let trace = Arc::new(self.read_trace()?);
        let schedule = self.schedule(&trace)?;
        let island_claims = schedule.stats().island_claims;
        let (cell, seed) = (*schedule.cell(), schedule.seed());
        let captured =
            run_in_process(&self.formula, &self.flags, &self.sig, trace, Arc::new(schedule), self.workers, &self.cadence);
        Ok(RunRecord::of_run(cell, seed, self.flags.label(), island_claims, &captured))
    }

    /// The child's command line; the formula is read from `formula_file`
    /// (`@path`), the record is written to `out`.
    pub fn args(&self, formula_file: &Path, out: &Path, abort_for_test: bool) -> Vec<OsString> {
        let mut a: Vec<OsString> = Vec::new();
        let mut flag = |name: &str, value: &dyn AsRef<std::ffi::OsStr>| {
            a.push(name.into());
            a.push(value.as_ref().to_os_string());
        };
        flag("--formula", &format!("@{}", formula_file.display()));
        flag("--sig", &self.sig);
        flag("--log", &self.source.path);
        flag("--log-format", &self.source.format.name());
        if let Some(n) = self.source.prefix_lines {
            flag("--prefix-lines", &n.to_string());
        }
        match self.knobs.delay {
            DelayModel::Normal { mean, std } => {
                flag("--delay-model", &"normal");
                flag("--delay-mean", &mean.to_string());
                flag("--delay-std", &std.to_string());
            }
            DelayModel::Sparse { fraction, bound } => {
                flag("--delay-model", &"sparse");
                flag("--delay-fraction", &fraction.to_string());
                flag("--delay-bound", &bound.to_string());
            }
        }
        flag("--ts-lag-max", &self.knobs.ts_lag_max.to_string());
        flag("--claim-lag-max", &self.knobs.claim_lag_max.to_string());
        flag("--hold-fraction", &self.knobs.hold_fraction.to_string());
        flag("--hold-span", &self.knobs.hold_span.to_string());
        flag("--step-batch", &self.cadence.batch.to_string());
        flag("--claim-drain", &if self.cadence.drain_after_claim { "on" } else { "off" });
        if let Some(p) = &self.replay_order {
            flag("--replay-order", p);
        }
        if let Some(p) = &self.replay_schedule {
            flag("--replay-schedule", p);
        }
        flag("--child-cell", &self.cell.key());
        flag("--child-workers", &self.workers.to_string());
        flag("--child-seed", &self.seed.to_string());
        flag("--child-out", &out);
        for (on, name) in [
            (self.flags.tp_eq_ts, "--tp-eq-ts"),
            (self.flags.eager_neg_since, "--eager-neg-since"),
            (self.flags.merged_connectives, "--merged-connectives"),
            (abort_for_test, "--child-abort-for-test"),
        ] {
            if on {
                a.push(name.into());
            }
        }
        a
    }
}

/// How a child run ended and what it reported.
pub struct ChildResult {
    pub exit: ExitClass,
    /// `None` when the child did not finish its record.
    pub record: Option<RunRecord>,
    /// The child's stderr file (the caller keeps or removes it).
    pub stderr: PathBuf,
}

/// Spawns child runs of `exe` one at a time under a deadline; records and
/// stderr go to `dir`.
pub struct ChildRunner {
    exe: PathBuf,
    dir: PathBuf,
    limit: Option<Duration>,
}

impl ChildRunner {
    pub fn new(exe: PathBuf, dir: PathBuf, limit: Option<Duration>) -> Result<ChildRunner, String> {
        std::fs::create_dir_all(&dir).map_err(|e| format!("cannot create {}: {e}", dir.display()))?;
        Ok(ChildRunner { exe, dir, limit })
    }

    /// Runs `job` as child `index`. The record file is removed once read; a
    /// spawn failure or an unreadable record is appended to the stderr file.
    pub fn run(&self, job: &ChildJob, formula_file: &Path, index: usize, abort_for_test: bool) -> ChildResult {
        let out = self.dir.join(format!("{index}.record"));
        let stderr = self.dir.join(format!("{index}.stderr"));
        let _ = std::fs::remove_file(&out);
        let mut cmd = Command::new(&self.exe);
        cmd.args(job.args(formula_file, &out, abort_for_test));
        let outcome = run_to_file(cmd, &stderr, self.limit);
        let record = RunRecord::read(&out);
        let _ = std::fs::remove_file(&out);
        let mut text = std::fs::read_to_string(&stderr).unwrap_or_default();
        let notes: Vec<String> = [
            outcome.as_ref().err().map(|e| format!("verify: cannot run the child {}: {e}", self.exe.display())),
            record.as_ref().err().map(|e| format!("verify: unreadable record: {e}")),
        ]
        .into_iter()
        .flatten()
        .collect();
        if !notes.is_empty() {
            text.push_str(&format!("\n{}\n", notes.join("\n")));
            let _ = std::fs::write(&stderr, &text);
        }
        let complete = matches!(record, Ok(Some(_)));
        let exit = match outcome {
            Err(_) => ExitClass::Exit { code: -1 },
            Ok(status) => ExitClass::of_child(status, &text, complete),
        };
        let record = match record {
            Ok(Some(r)) if exit == ExitClass::Ok => Some(r),
            _ => None,
        };
        ChildResult { exit, record, stderr }
    }
}

/// One job of a [`ChildPool`].
pub struct PoolJob {
    pub job: ChildJob,
    /// The file the child reads the formula from.
    pub formula_file: PathBuf,
    pub abort_for_test: bool,
}

/// Runs jobs as children on a number of threads and hands the results back
/// in job order (a subject's reference run is judged before the runs compared
/// with it). Stopping lets running children finish and starts no new ones.
pub struct ChildPool {
    rx: Receiver<(usize, ChildResult)>,
    /// Results that arrived before an earlier job's.
    early: BTreeMap<usize, ChildResult>,
    next_out: usize,
    len: usize,
    stop: Arc<AtomicBool>,
    threads: Vec<JoinHandle<()>>,
}

impl ChildPool {
    pub fn start(runner: ChildRunner, jobs: Vec<PoolJob>, threads: usize) -> ChildPool {
        let len = jobs.len();
        let (tx, rx) = mpsc::channel();
        let runner = Arc::new(runner);
        let jobs = Arc::new(jobs);
        let next_in = Arc::new(AtomicUsize::new(0));
        let stop = Arc::new(AtomicBool::new(false));
        let threads = (0..threads.max(1))
            .map(|_| {
                let (tx, runner, jobs, next_in, stop) = (tx.clone(), runner.clone(), jobs.clone(), next_in.clone(), stop.clone());
                std::thread::spawn(move || loop {
                    let i = next_in.fetch_add(1, Ordering::SeqCst);
                    if i >= jobs.len() || stop.load(Ordering::SeqCst) {
                        break;
                    }
                    let PoolJob { job, formula_file, abort_for_test } = &jobs[i];
                    if tx.send((i, runner.run(job, formula_file, i, *abort_for_test))).is_err() {
                        break;
                    }
                })
            })
            .collect();
        ChildPool { rx, early: BTreeMap::new(), next_out: 0, len, stop, threads }
    }

    /// The next result in job order; `None` after the last.
    pub fn next_in_order(&mut self) -> Option<ChildResult> {
        if self.next_out == self.len {
            return None;
        }
        let want = self.next_out;
        let result = loop {
            if let Some(r) = self.early.remove(&want) {
                break r;
            }
            let (i, r) = self.rx.recv().expect("a pool thread ended before its job's result");
            self.early.insert(i, r);
        };
        self.next_out += 1;
        Some(result)
    }

    /// Starts no further child and waits for the running ones.
    pub fn stop(self) {
        self.stop.store(true, Ordering::SeqCst);
        drop(self.rx);
        for t in self.threads {
            let _ = t.join();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tools::verify::trace::TraceFormat;

    #[test]
    fn args_name_every_part_of_the_job() {
        let job = ChildJob {
            formula: "A(x0,x1)".into(),
            sig: "s.sig".into(),
            source: TraceSource { path: "n.prefixed".into(), format: TraceFormat::Prefixed, prefix_lines: Some(40) },
            flags: MonitorFlags { tp_eq_ts: true, ..Default::default() },
            knobs: ScheduleKnobs { delay: DelayModel::Sparse { fraction: 0.1, bound: 300 }, ..Default::default() },
            cadence: StepCadence { batch: 500, drain_after_claim: true },
            replay_order: None,
            replay_schedule: Some("x.schedule".into()),
            cell: Cell::parse("delay/with-facts/elapsed").unwrap(),
            workers: 4,
            seed: 99,
        };
        let args: Vec<String> =
            job.args(Path::new("f.mfotl"), Path::new("o.record"), false).into_iter().map(|a| a.into_string().unwrap()).collect();
        let joined = args.join(" ");
        for want in [
            "--formula @f.mfotl",
            "--log n.prefixed",
            "--log-format prefixed",
            "--prefix-lines 40",
            "--delay-model sparse --delay-fraction 0.1 --delay-bound 300",
            "--step-batch 500 --claim-drain on",
            "--replay-schedule x.schedule",
            "--child-cell delay/with-facts/elapsed --child-workers 4 --child-seed 99 --child-out o.record",
            "--tp-eq-ts",
        ] {
            assert!(joined.contains(want), "`{want}` not in `{joined}`");
        }
        assert!(!joined.contains("--child-abort-for-test") && !joined.contains("--eager-neg-since"));
    }

    /// A job run in this process gives the same record as the run itself.
    #[test]
    fn a_job_runs_and_records_its_checks() {
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
        let job = ChildJob {
            formula: "(ONCE [1,4] A(x0,x1)) AND B(x0,x1)".into(),
            sig: root.join("data/Linear/sig.sig"),
            source: TraceSource::new(root.join("data/OpenBugs/t3_ties.csv")),
            flags: MonitorFlags::default(),
            knobs: ScheduleKnobs::default(),
            cadence: StepCadence { batch: 1, drain_after_claim: true },
            replay_order: None,
            replay_schedule: None,
            cell: Cell::parse("as-is/with-facts/both").unwrap(),
            workers: 1,
            seed: 5,
        };
        let record = job.run().unwrap();
        assert_eq!((record.workers, record.cell, record.flags.as_str()), (1, job.cell, "plain"));
        assert!(record.guard.is_clean());
        assert!(record.verdicts.total() > 0);
        assert_eq!(record.settled_total, 0);
    }
}
