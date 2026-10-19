//! What one verify invocation runs: subjects (a formula over a trace, from
//! the operator matrix or the command line) x flag sets x cells x worker
//! counts x runs, with every seed derived from the base seed.

use std::path::{Path, PathBuf};

use rand::seq::SliceRandom;

use super::cell::Cell;
use super::oracle::{OracleChoice, OracleTpBase};
use super::run::MonitorFlags;
use super::schedule::{derived_seed, sub_stream, ScheduleKnobs};
use super::trace::TraceSource;
use crate::tools::external_inputs::InputRef;

/// The reference of the permutation-invariance oracle: in tp order, every
/// timestamp first, no claims, one worker. Each flag set has its own, run
/// under it: the flags may change the verdicts (`--tp-eq-ts` decides the
/// empty time points of a trace, which the run without it cannot).
pub const REFERENCE_CELL: &str = "in-order/first/none";
/// The stream shape (arrival order, timestamps on the facts, the file's
/// claims), which a cell sample always keeps.
pub const STREAM_CELL: &str = "as-is/with-facts/epoch";

/// One formula over one trace, resolved: what a plan runs and an oracle checks.
#[derive(Clone, Debug)]
pub struct Subject {
    /// The matrix entry id, or `cli` for a formula given on the command line.
    pub id: String,
    pub formula: String,
    /// The oracle's formula (VeriMon syntax), before `unbounded_as`.
    pub monpoly_formula: String,
    pub sig: PathBuf,
    pub source: TraceSource,
    /// Non-empty; each is checked against its own oracles.
    pub flag_sets: Vec<MonitorFlags>,
    pub unbounded_as: Option<String>,
    pub knobs: ScheduleKnobs,
    pub oracle: OracleChoice,
    pub tp_base: OracleTpBase,
    /// A MonPoly-format twin of the log for the oracle.
    pub verimon_log: Option<PathBuf>,
    /// Where the formula comes from (file:line).
    pub origin: String,
    /// Agreed inputs outside the repository, whose digests are checked.
    pub external: Vec<InputRef>,
}

impl Subject {
    /// Asserts the invariants: at least one flag set, an id usable in seed
    /// labels and TSV rows.
    pub fn validated(self) -> Subject {
        assert!(!self.flag_sets.is_empty(), "subject {} has no flag set", self.id);
        assert!(!self.id.is_empty() && !self.id.contains(['|', '\t', ' ']), "subject id `{}`", self.id);
        self
    }

    pub fn log(&self) -> &Path {
        &self.source.path
    }
}

/// How often a cell runs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Repeats {
    /// verify's historical matrix: every cell `runs` times at every worker count.
    Legacy,
    /// A randomized cell gets `runs` seeds, a deterministic one a single
    /// schedule; each schedule runs once at one worker and `mw_runs` times at
    /// every larger worker count (timely's scheduling is not seeded there).
    Rate { mw_runs: usize },
}

/// A cell of the plan and, for verify's historical cells given on the command
/// line, the mode as spelled there (their seeds derive from it, so old seeds
/// reproduce).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PlanCell {
    pub cell: Cell,
    pub legacy_label: Option<String>,
}

/// The dimensions of a plan.
#[derive(Clone, Debug)]
pub struct PlanDims {
    pub cells: Vec<PlanCell>,
    pub workers: Vec<usize>,
    pub runs: usize,
    pub repeats: Repeats,
    pub base_seed: u64,
    /// Add a reference run per flag set (the invariance oracle needs them).
    pub reference: bool,
    /// A replayed schedule's seed, reported for every run.
    pub replayed_seed: Option<u64>,
}

/// One child run.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PlannedRun {
    /// Index into the plan's subjects.
    pub subject: usize,
    /// Index into the subject's flag sets.
    pub flags: usize,
    pub cell: Cell,
    pub workers: usize,
    /// The seed index (0 for a deterministic cell under `Rate`).
    pub run: usize,
    /// The repetition of the same schedule at this worker count.
    pub repeat: usize,
    /// `None`: the cell draws nothing.
    pub seed: Option<u64>,
    pub reference: bool,
}

impl PlannedRun {
    /// The seed the schedule is built with.
    pub fn schedule_seed(&self) -> u64 {
        self.seed.unwrap_or(0)
    }
}

/// Every run of an invocation, subject by subject and flag set by flag set,
/// each flag set's reference run first.
#[derive(Clone, Debug, Default)]
pub struct RunPlan {
    runs: Vec<PlannedRun>,
}

impl RunPlan {
    pub fn build(subjects: &[Subject], dims: &PlanDims) -> RunPlan {
        assert!(!dims.workers.is_empty() && dims.workers.iter().all(|&w| w > 0), "worker counts {:?}", dims.workers);
        assert!(dims.runs > 0, "runs must be positive");
        let reference_cell = Cell::parse(REFERENCE_CELL).expect("the reference cell is valid");
        let mut runs = Vec::new();
        for (s, subject) in subjects.iter().enumerate() {
            for (f, flags) in subject.flag_sets.iter().enumerate() {
                let block_start = runs.len();
                for pc in dims.cells.iter().filter(|pc| flags.admits(&pc.cell)) {
                    let seeds = match dims.repeats {
                        Repeats::Legacy => dims.runs,
                        Repeats::Rate { .. } if pc.cell.is_randomized() => dims.runs,
                        Repeats::Rate { .. } => 1,
                    };
                    let label = pc.legacy_label.clone().unwrap_or_else(|| {
                        format!("{}|{}|{}", subject.id, flags.label(), pc.cell.key())
                    });
                    for run in 0..seeds {
                        let seed = dims
                            .replayed_seed
                            .or_else(|| pc.cell.is_randomized().then(|| derived_seed(dims.base_seed, &label, run)));
                        for &workers in &dims.workers {
                            let repeats = match dims.repeats {
                                Repeats::Legacy => 1,
                                Repeats::Rate { .. } if workers == 1 => 1,
                                Repeats::Rate { mw_runs } => mw_runs,
                            };
                            for repeat in 0..repeats {
                                let reference = pc.cell == reference_cell && workers == 1 && run == 0 && repeat == 0;
                                runs.push(PlannedRun { subject: s, flags: f, cell: pc.cell, workers, run, repeat, seed, reference });
                            }
                        }
                    }
                }
                match runs[block_start..].iter().position(|r| r.reference) {
                    Some(i) => runs[block_start..=block_start + i].rotate_right(1),
                    None if dims.reference => runs.insert(
                        block_start,
                        PlannedRun {
                            subject: s,
                            flags: f,
                            cell: reference_cell,
                            workers: 1,
                            run: 0,
                            repeat: 0,
                            seed: dims.replayed_seed,
                            reference: true,
                        },
                    ),
                    None => {}
                }
            }
        }
        RunPlan { runs }
    }

    pub fn runs(&self) -> &[PlannedRun] {
        &self.runs
    }

    pub fn len(&self) -> usize {
        self.runs.len()
    }

    pub fn is_empty(&self) -> bool {
        self.runs.is_empty()
    }
}

/// `k` cells by a seeded uniform draw (stream `sample` of the base seed),
/// always keeping the reference and the stream shape when present; the result
/// keeps the input order.
pub fn sample_cells(cells: &[PlanCell], k: usize, base_seed: u64) -> Vec<PlanCell> {
    let keep_always = [REFERENCE_CELL, STREAM_CELL];
    let mut chosen: Vec<bool> = cells.iter().map(|pc| keep_always.contains(&pc.cell.key().as_str())).collect();
    let mut rest: Vec<usize> = (0..cells.len()).filter(|&i| !chosen[i]).collect();
    rest.shuffle(&mut sub_stream(base_seed, "sample"));
    let room = k.saturating_sub(chosen.iter().filter(|&&c| c).count());
    for &i in rest.iter().take(room) {
        chosen[i] = true;
    }
    cells.iter().zip(chosen).filter_map(|(pc, keep)| keep.then(|| pc.clone())).collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tools::verify::oracle::OracleTpBase;
    use crate::tools::verify::TsPlacement;

    fn subject(flag_sets: Vec<MonitorFlags>) -> Subject {
        Subject {
            id: "once-1".into(),
            formula: "A(x0,x1)".into(),
            monpoly_formula: "A(x0,x1)".into(),
            sig: "s.sig".into(),
            source: TraceSource::new("t.csv".into()),
            flag_sets,
            unbounded_as: None,
            knobs: ScheduleKnobs::default(),
            oracle: OracleChoice::Auto,
            tp_base: OracleTpBase::Zero,
            verimon_log: None,
            origin: "test".into(),
            external: Vec::new(),
        }
        .validated()
    }

    fn all_cells() -> Vec<PlanCell> {
        Cell::all().into_iter().map(|cell| PlanCell { cell, legacy_label: None }).collect()
    }

    fn dims(cells: Vec<PlanCell>, workers: Vec<usize>, runs: usize, repeats: Repeats) -> PlanDims {
        PlanDims { cells, workers, runs, repeats, base_seed: 1, reference: true, replayed_seed: None }
    }

    /// 144 cells x (1 + 3 x 3) = 1,440 runs at workers 1,2,4,6 with --runs 1
    /// --mw-runs 3; the reference run comes first and is not repeated.
    #[test]
    fn the_default_plan_has_the_formula_size() {
        let plan = RunPlan::build(&[subject(vec![MonitorFlags::default()])], &dims(all_cells(), vec![1, 2, 4, 6], 1, Repeats::Rate { mw_runs: 3 }));
        assert_eq!(plan.len(), 1440);
        let first = &plan.runs()[0];
        assert!(first.reference && first.cell.key() == REFERENCE_CELL && first.workers == 1);
        assert_eq!(plan.runs().iter().filter(|r| r.reference).count(), 1);
        // --runs 2: 30 deterministic + 114 x 2 randomized schedules.
        let plan = RunPlan::build(&[subject(vec![MonitorFlags::default()])], &dims(all_cells(), vec![1, 2, 4, 6], 2, Repeats::Rate { mw_runs: 3 }));
        assert_eq!(plan.len(), (30 + 114 * 2) * 10);
        // A schedule is the same at every worker count and repeat.
        let some = plan.runs().iter().find(|r| r.cell.is_randomized() && r.workers == 6 && r.repeat == 2).unwrap();
        let w1 = plan.runs().iter().find(|r| r.cell == some.cell && r.run == some.run && r.workers == 1).unwrap();
        assert_eq!(some.seed, w1.seed);
        assert!(some.seed.is_some());
    }

    /// --tp-eq-ts keeps only the placements first and with-facts.
    #[test]
    fn tp_eq_ts_collapses_the_placements() {
        let tp_eq_ts = MonitorFlags { tp_eq_ts: true, ..Default::default() };
        let plan = RunPlan::build(&[subject(vec![MonitorFlags::default(), tp_eq_ts])], &dims(all_cells(), vec![1], 1, Repeats::Rate { mw_runs: 3 }));
        let second: Vec<&PlannedRun> = plan.runs().iter().filter(|r| r.flags == 1).collect();
        assert_eq!(second.len(), 72);
        assert!(second.iter().all(|r| matches!(r.cell.placement, TsPlacement::First | TsPlacement::WithFacts)));
        // Seeds depend on the flag set.
        let cell = Cell::parse("ooo-tuple/first/none").unwrap();
        let seed = |f: usize| plan.runs().iter().find(|r| r.flags == f && r.cell == cell).unwrap().seed;
        assert_ne!(seed(0), seed(1));
    }

    /// Every flag set has its own reference run, first among its runs, also
    /// where the plan's cells leave the reference cell out.
    #[test]
    fn every_flag_set_has_its_reference_first() {
        let tp_eq_ts = MonitorFlags { tp_eq_ts: true, ..Default::default() };
        let flag_sets = vec![MonitorFlags::default(), tp_eq_ts];
        let check = |plan: &RunPlan| {
            for f in 0..2 {
                let first = plan.runs().iter().position(|r| r.flags == f).unwrap();
                let run = &plan.runs()[first];
                assert!(run.reference && run.cell.key() == REFERENCE_CELL && run.workers == 1, "flag set {f}: {run:?}");
                assert_eq!(plan.runs().iter().filter(|r| r.flags == f && r.reference).count(), 1, "flag set {f}");
            }
            assert!(plan.runs().windows(2).all(|w| w[0].flags <= w[1].flags), "flag sets in blocks");
        };
        check(&RunPlan::build(&[subject(flag_sets.clone())], &dims(all_cells(), vec![1, 2], 1, Repeats::Rate { mw_runs: 1 })));
        let without = vec![PlanCell { cell: Cell::parse("reverse/with-facts/epoch").unwrap(), legacy_label: None }];
        let plan = RunPlan::build(&[subject(flag_sets)], &dims(without, vec![2], 1, Repeats::Rate { mw_runs: 1 }));
        check(&plan);
        assert_eq!(plan.len(), 4, "a reference inserted for each flag set");
    }

    /// Today's matrix: every cell `runs` times, with the mode-name seeds.
    #[test]
    fn legacy_plans_repeat_every_cell() {
        let cells: Vec<PlanCell> = ["in-order", "ooo-tuple"]
            .iter()
            .map(|m| PlanCell { cell: Cell::parse(&format!("{m}/first/epoch")).unwrap(), legacy_label: Some(m.to_string()) })
            .collect();
        let mut d = dims(cells, vec![4], 3, Repeats::Legacy);
        d.reference = false;
        let plan = RunPlan::build(&[subject(vec![MonitorFlags::default()])], &d);
        assert_eq!(plan.len(), 6);
        assert!(plan.runs().iter().all(|r| !r.reference && r.workers == 4));
        let tuple: Vec<Option<u64>> = plan.runs().iter().filter(|r| r.cell.order == crate::tools::verify::InputMode::OooTuple).map(|r| r.seed).collect();
        assert_eq!(tuple, (0..3).map(|run| Some(derived_seed(1, "ooo-tuple", run))).collect::<Vec<_>>());
        d.reference = true;
        let plan = RunPlan::build(&[subject(vec![MonitorFlags::default()])], &d);
        assert_eq!(plan.len(), 7);
        assert!(plan.runs()[0].reference && plan.runs()[0].workers == 1);
    }

    #[test]
    fn samples_are_seeded_and_keep_the_reference_and_the_stream_shape() {
        let cells = all_cells();
        let a = sample_cells(&cells, 10, 7);
        assert_eq!(a.len(), 10);
        assert_eq!(a, sample_cells(&cells, 10, 7));
        assert_ne!(a, sample_cells(&cells, 10, 8));
        for must in [REFERENCE_CELL, STREAM_CELL] {
            assert!(a.iter().any(|pc| pc.cell.key() == must), "{must}");
        }
        assert_eq!(sample_cells(&cells, 1, 7).len(), 2);
        assert_eq!(sample_cells(&cells, 500, 7).len(), 144);
    }
}
