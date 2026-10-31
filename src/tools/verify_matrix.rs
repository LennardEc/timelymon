//! The operator matrix: for every operator builder of the dataflow
//! constructor, existing formulas over agreed inputs that exercise it, so
//! `verify --operator <builder>` permutation-tests exactly the operators a
//! refactor step touches. Every formula comes from an existing source (named
//! in `source`); every log is a repo fixture or an agreed excerpt (a prefix of
//! a Wikimedia excerpt, the permuted Nokia stream). The self-check test reads
//! each formula's routed evaluation plan and asserts that its builders are
//! exactly the ones the entry declares.
//!
//! Gaps (reported, not invented):
//! - no existing formula over an existing signature is a GROUPED
//!   non-temporal aggregation; the only one, `c <- CNT x; y P(x,y)` in
//!   evaluation_plan_generator.rs, uses a predicate no signature declares;
//!   `agg-1` covers the ungrouped one;
//! - no existing formula reaches the SINCE aggregation on the LETPAST cycle
//!   (`since_agg_let_past`): the SINCE aggregations
//!   under LETPAST in the sources do not recurse, so the planner makes them a
//!   plain LET over `since_agg`, and the recursive one
//!   (regression_replays.sh:257) negates its SINCE, which is never fused. So
//!   `saggl-3` is written for it, the one formula no source has: oaggl-2's
//!   with SINCE for ONCE;
//! - no existing formula over an existing signature aggregates over a negated
//!   SINCE (D19 does, over the Wikimedia inputs, and has no entry): the
//!   `nsagg` entries put the NOT SINCE entries' windows under the
//!   aggregations of development's neg_since_agg_test.rs, over the repo
//!   signature; the `nuagg` entries do the same for the NOT UNTIL entries.

use std::collections::BTreeSet;
use std::path::PathBuf;

use crate::dataflow_constructor::dataflow_constructor::{asked_shape, AskedPast, AskedShape};
use crate::dataflow_constructor::evaluation_plan_generator::{
    optimize_evaluation_plan, route_merged, variable_ordering, Expr,
};
use crate::tools::external_inputs::agreed::{
    NOKIA_N1, NOKIA_N2, NOKIA_N3, NOKIA_N4, NOKIA_N5, NOKIA_N6, NOKIA_N7, NOKIA_N8, NOKIA_SIG, NOKIA_STREAM_ELAPSED_NO_TS,
    RC_1M, RC_A600_1M, RC_SIG, WM_D11, WM_D14, WM_D17, WM_D18, WM_R1, WM_R2, WM_R3, WM_R4, WM_R5, WM_R6, WM_R7,
};
use crate::tools::external_inputs::InputRef;
use crate::tools::verify::plan::Subject;
use crate::tools::verify::{DelayModel, MonitorFlags, OracleTpBase, ScheduleKnobs, TraceFormat, TraceSource};
use crate::{generate_evaluation_plan, parse_formula};

pub use crate::tools::verify::oracle::OracleChoice;

/// The operator builders, named by the constructor's trait methods as they
/// were before the merges: a merged builder keeps a name per window
/// (`once_finite`, `once_infinite` of `once`) and per place on the LETPAST
/// cycle (`once_agg_let_past` of `once_agg`), so `--operator` still selects
/// the entries that exercise each case.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Builder {
    OnceFinite,
    OnceInfinite,
    OnceAgg,
    OnceAggLetPast,
    SinceFinite,
    SinceInfinite,
    SinceAgg,
    SinceAggLetPast,
    NegSince,
    LazyNegSinceJoin,
    OnceJoin,
    NegSinceAgg,
    NegUntilAgg,
    UntilFinite,
    UntilInfinite,
    UntilAgg,
    NegUntil,
    EventuallyFinite,
    EventuallyInfinite,
    EventuallyAgg,
    Prev,
    Next,
    Aggregation,
    Join,
    AntiJoin,
    AntiJoinLetPast,
    Union,
    Projection,
    CrossProduct,
    CrossProductLetPast,
    LetPast,
    MergedConnective,
}

impl Builder {
    pub const ALL: &'static [Builder] = &[
        Builder::OnceFinite,
        Builder::OnceInfinite,
        Builder::OnceAgg,
        Builder::OnceAggLetPast,
        Builder::SinceFinite,
        Builder::SinceInfinite,
        Builder::SinceAgg,
        Builder::SinceAggLetPast,
        Builder::NegSince,
        Builder::LazyNegSinceJoin,
        Builder::OnceJoin,
        Builder::NegSinceAgg,
        Builder::NegUntilAgg,
        Builder::UntilFinite,
        Builder::UntilInfinite,
        Builder::UntilAgg,
        Builder::NegUntil,
        Builder::EventuallyFinite,
        Builder::EventuallyInfinite,
        Builder::EventuallyAgg,
        Builder::Prev,
        Builder::Next,
        Builder::Aggregation,
        Builder::Join,
        Builder::AntiJoin,
        Builder::AntiJoinLetPast,
        Builder::Union,
        Builder::Projection,
        Builder::CrossProduct,
        Builder::CrossProductLetPast,
        Builder::LetPast,
        Builder::MergedConnective,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Builder::OnceFinite => "once_finite",
            Builder::OnceInfinite => "once_infinite",
            Builder::OnceAgg => "once_agg",
            Builder::OnceAggLetPast => "once_agg_let_past",
            Builder::SinceFinite => "since_finite",
            Builder::SinceInfinite => "since_infinite",
            Builder::SinceAgg => "since_agg",
            Builder::SinceAggLetPast => "since_agg_let_past",
            Builder::NegSince => "neg_since",
            Builder::LazyNegSinceJoin => "lazy_neg_since_join",
            Builder::OnceJoin => "once_join",
            Builder::NegSinceAgg => "neg_since_agg",
            Builder::NegUntilAgg => "neg_until_agg",
            Builder::UntilFinite => "until_finite",
            Builder::UntilInfinite => "until_infinite",
            Builder::UntilAgg => "until_agg",
            Builder::NegUntil => "neg_until",
            Builder::EventuallyFinite => "eventually_finite",
            Builder::EventuallyInfinite => "eventually_infinite",
            Builder::EventuallyAgg => "eventually_agg",
            Builder::Prev => "prev",
            Builder::Next => "next",
            Builder::Aggregation => "aggregation",
            Builder::Join => "join",
            Builder::AntiJoin => "anti_join",
            Builder::AntiJoinLetPast => "anti_join_let_past",
            Builder::Union => "union",
            Builder::Projection => "projection",
            Builder::CrossProduct => "cross_product",
            Builder::CrossProductLetPast => "cross_product_let_past",
            Builder::LetPast => "let_past",
            Builder::MergedConnective => "merged_connective",
        }
    }

    pub fn parse(s: &str) -> Option<Builder> {
        Builder::ALL.iter().copied().find(|b| b.name() == s.trim())
    }

    /// `--operator` patterns: a name, `<prefix>*` (e.g. `since_*`) or `all`.
    pub fn matching(pattern: &str) -> Result<Vec<Builder>, String> {
        let p = pattern.trim();
        let found: Vec<Builder> = if p == "all" {
            Builder::ALL.to_vec()
        } else if let Some(prefix) = p.strip_suffix('*') {
            Builder::ALL.iter().copied().filter(|b| b.name().starts_with(prefix)).collect()
        } else {
            Builder::parse(p).into_iter().collect()
        };
        if found.is_empty() {
            let known: Vec<&str> = Builder::ALL.iter().map(|b| b.name()).collect();
            return Err(format!("--operator `{p}` matches no builder; known: {}, or a prefix*, or all", known.join(", ")));
        }
        Ok(found)
    }
}

/// Builders no entry reaches (see the module doc).
pub const GAPS: &[Builder] = &[];

/// Where an entry's formula comes from.
#[derive(Clone, Copy, Debug)]
pub enum FormulaSource {
    Inline(&'static str),
    File(InputRef),
}

/// A signature or log: a repo fixture (relative to the repo root, verify's
/// working directory) or an agreed input outside the repo.
#[derive(Clone, Copy, Debug)]
pub enum LogRef {
    Repo(&'static str),
    External(InputRef),
}

impl LogRef {
    pub fn path(&self) -> PathBuf {
        match self {
            LogRef::Repo(rel) => PathBuf::from(rel),
            LogRef::External(r) => r.path(),
        }
    }

    fn external(&self) -> Option<InputRef> {
        match self {
            LogRef::Repo(_) => None,
            LogRef::External(r) => Some(*r),
        }
    }
}

/// One matrix row.
#[derive(Clone, Copy, Debug)]
pub struct MatrixEntry {
    pub id: &'static str,
    /// Exactly the builders the formula's routed plan uses under every flag
    /// set (checked by the self-test).
    pub builders: &'static [Builder],
    pub formula: FormulaSource,
    pub sig: LogRef,
    pub log: LogRef,
    pub format: TraceFormat,
    pub prefix_lines: Option<usize>,
    pub flag_sets: &'static [MonitorFlags],
    pub unbounded_as: Option<&'static str>,
    pub delay: DelayModel,
    pub oracle: OracleChoice,
    pub tp_base: OracleTpBase,
    /// Where the formula comes from (file:line).
    pub source: &'static str,
}

const PLAIN_FLAGS: MonitorFlags = MonitorFlags { tp_eq_ts: false, eager_neg_since: false, merged_connectives: false };
const PLAIN: &[MonitorFlags] = &[PLAIN_FLAGS];
const WIKIMEDIA_FLAGS: &[MonitorFlags] = &[PLAIN_FLAGS, MonitorFlags { tp_eq_ts: true, ..PLAIN_FLAGS }];
const EAGER: &[MonitorFlags] = &[MonitorFlags { eager_neg_since: true, ..PLAIN_FLAGS }];
const MERGED: &[MonitorFlags] = &[MonitorFlags { merged_connectives: true, ..PLAIN_FLAGS }];
const PLAIN_AND_MERGED: &[MonitorFlags] = &[PLAIN_FLAGS, MonitorFlags { merged_connectives: true, ..PLAIN_FLAGS }];
/// verify's historical delay model.
const NORMAL: DelayModel = DelayModel::Normal { mean: 2.0, std: 5.0 };
/// The Nokia disorder (disorder.py).
const SPARSE: DelayModel = DelayModel::Sparse { fraction: 0.1, bound: 300 };

const S: LogRef = LogRef::Repo("data/Linear/sig.sig");
const T11: LogRef = LogRef::Repo("data/OpenBugs/t11_rand.csv");
const T3: LogRef = LogRef::Repo("data/OpenBugs/t3_ties.csv");
const AGG: LogRef = LogRef::Repo("data/Aggregation/agg_ab_small.csv");
const LPC: LogRef = LogRef::Repo("data/Regression/letpast_cov.csv");
const SF: LogRef = LogRef::Repo("data/OpenBugs/soak_flake_168.csv");

/// Prefixes of the Wikimedia excerpts (agreed data): RC 20,000 lines; RCA
/// 40,000 lines, which reach past its first WATERMARK at line 26,738.
const RC_LINES: usize = 20_000;
const RCA_LINES: usize = 40_000;

/// A formula over repo fixtures, compared with VeriMon and by invariance.
const fn repo(id: &'static str, builders: &'static [Builder], formula: &'static str, sig: LogRef, log: LogRef, source: &'static str) -> MatrixEntry {
    MatrixEntry {
        id,
        builders,
        formula: FormulaSource::Inline(formula),
        sig,
        log,
        format: TraceFormat::Csv,
        prefix_lines: None,
        flag_sets: PLAIN,
        unbounded_as: None,
        delay: NORMAL,
        oracle: OracleChoice::Auto,
        tp_base: OracleTpBase::Zero,
        source,
    }
}

/// A Wikimedia formula over a prefix of an excerpt: plain and --tp-eq-ts,
/// invariance only (VeriMon is too slow), MonPoly line 0 = the first tp.
const fn wikimedia(id: &'static str, builders: &'static [Builder], formula: InputRef, log: InputRef, lines: usize, source: &'static str) -> MatrixEntry {
    MatrixEntry {
        id,
        builders,
        formula: FormulaSource::File(formula),
        sig: LogRef::External(RC_SIG),
        log: LogRef::External(log),
        format: TraceFormat::Csv,
        prefix_lines: Some(lines),
        flag_sets: WIKIMEDIA_FLAGS,
        unbounded_as: None,
        delay: NORMAL,
        oracle: OracleChoice::InvarianceOnly,
        tp_base: OracleTpBase::Min,
        source,
    }
}

/// A Nokia policy over the permuted stream, with disorder.py's delay model.
const fn nokia(id: &'static str, builders: &'static [Builder], formula: InputRef) -> MatrixEntry {
    MatrixEntry {
        id,
        builders,
        formula: FormulaSource::File(formula),
        sig: LogRef::External(NOKIA_SIG),
        log: LogRef::External(NOKIA_STREAM_ELAPSED_NO_TS),
        format: TraceFormat::Prefixed,
        prefix_lines: None,
        flag_sets: PLAIN,
        unbounded_as: None,
        delay: SPARSE,
        oracle: OracleChoice::Auto,
        tp_base: OracleTpBase::Zero,
        source: "tacas_submission/scripts/nokia/run.py",
    }
}

use Builder::*;

pub const MATRIX: &[MatrixEntry] = &[
    // ONCE, finite
    repo("once-1", &[OnceFinite, Join], "(ONCE [1,4] A(x0,x1)) AND B(x0,x1)", S, T11, "tests/tp_eq_ts_binary.rs:23"),
    // An anti-join with ONCE whose left operand is free of temporal operators
    // is ONCE's family asked by its facts (`once_join`), also fused;
    // once-2-eager keeps the plain plan verified.
    MatrixEntry {
        flag_sets: PLAIN_AND_MERGED,
        ..repo(
            "once-2",
            &[OnceJoin],
            "A(x0,x1) AND NOT (ONCE [0,3] B(x0,x1))",
            LogRef::Repo("data/Regression/pf_straggler.sig"),
            LogRef::Repo("data/Regression/pf_straggler.csv"),
            "tests/tp_eq_ts_binary.rs:24; DECISIONS.md:24-26 (KI3)",
        )
    },
    MatrixEntry {
        flag_sets: EAGER,
        ..repo(
            "once-2-eager",
            &[OnceFinite, AntiJoin],
            "A(x0,x1) AND NOT (ONCE [0,3] B(x0,x1))",
            LogRef::Repo("data/Regression/pf_straggler.sig"),
            LogRef::Repo("data/Regression/pf_straggler.csv"),
            "tests/tp_eq_ts_binary.rs:24; DECISIONS.md:24-26 (KI3)",
        )
    },
    repo("oj-1", &[OnceJoin], "A(x0,x1) AND NOT (ONCE [1,3] B(x0,x1))", S, T11, "tp_eq_ts_equivalence_test.rs:873"),
    repo("oj-2", &[OnceJoin, EventuallyFinite], "A(x0,x1) AND NOT (ONCE [0,3] (EVENTUALLY [2,5] B(x0,x1)))", S, T11, "tests/tp_eq_ts_binary.rs:42"),
    repo("once-3", &[OnceFinite, Join], "B(x0,x1) AND ONCE [1,3] (ONCE [0,20] A(x0,x1))", S, T11, "tests/tp_eq_ts_binary.rs:41"),
    wikimedia("wm-R1", &[OnceFinite, Join, Projection], WM_R1, RC_1M, RC_LINES, "measure.sh (R1)"),
    wikimedia("wm-R2", &[OnceFinite, Join], WM_R2, RC_1M, RC_LINES, "measure.sh (R2)"),
    wikimedia("wm-R3", &[OnceFinite, Join, Projection], WM_R3, RC_1M, RC_LINES, "measure.sh (R3)"),
    wikimedia("wm-R4", &[OnceFinite, Join, Projection], WM_R4, RC_1M, RC_LINES, "measure.sh (R4)"),
    nokia("nk-N5", &[OnceFinite, Join, Projection], NOKIA_N5),
    nokia("nk-N6", &[OnceFinite, Join, Projection], NOKIA_N6),
    // ONCE, unbounded
    MatrixEntry {
        unbounded_as: Some("auto"),
        ..repo("oinf-1", &[OnceInfinite, EventuallyFinite, Join], "(ONCE [0,*) A(x0,x1)) AND (EVENTUALLY [2,5] B(x0,x1))", S, T11, "tests/tp_eq_ts_binary.rs:40")
    },
    repo("oinf-2", &[OnceInfinite], "ONCE [2,*) A(x0,x1)", S, T11, "tp_eq_ts_equivalence_test.rs:219"),
    // ONCE aggregation
    repo("oagg-1", &[OnceAgg], "z <- SUM x; y (ONCE [2,6] A(x,y))", S, AGG, "regression_replays.sh:77"),
    repo("oagg-2", &[OnceAgg], "z <- SUM x; y (ONCE [2,6] A(x,y))", S, SF, "regression_replays.sh:77 + DECISIONS.md:19 (KI1)"),
    repo("oagg-3", &[OnceAgg], "c <- CNT x0; x1 ONCE [0,3] A(x0,x1)", S, T11, "tp_eq_ts_equivalence_test.rs:240"),
    wikimedia("wm-R7", &[OnceAgg, Projection], WM_R7, RC_A600_1M, RCA_LINES, "measure.sh (R7)"),
    // A LETPAST whose definition does not mention itself is planned as a
    // plain LET: oaggl-1 runs once_agg, not its LETPAST twin; oaggl-2 recurses.
    repo("oaggl-1", &[OnceAgg], "LETPAST rec(z,y) = (z <- CNT x; y (ONCE [2,6] A(x,y))) IN rec(z,y)", S, LPC, "regression_replays.sh:154"),
    repo(
        "oaggl-2",
        &[OnceAggLetPast, AntiJoinLetPast, LetPast],
        "LETPAST rec(z,y) = (z <- CNT x; y (ONCE [1,5] (A(x,y) AND (NOT rec(x,y))))) IN rec(z,y)",
        S,
        LPC,
        "regression_replays.sh:218",
    ),
    // SINCE, finite
    repo("since-1", &[SinceFinite], "A(x0,x1) SINCE [0,7] B(x0,x1)", S, T11, "tests/monitorability_gate.rs:210"),
    repo("since-2", &[SinceFinite], "A(x0,x1) SINCE [1,4] B(x0,x1)", S, T11, "tp_eq_ts_equivalence_test.rs:224"),
    wikimedia("wm-D11", &[SinceFinite, Projection], WM_D11, RC_1M, RC_LINES, "open_loop_both_week/formulas/D11"),
    // SINCE, unbounded
    MatrixEntry {
        unbounded_as: Some("auto"),
        ..repo("sinf-1", &[SinceInfinite], "A(x0,x1) SINCE [2,*) B(x0,x1)", S, T11, "regression_replays.sh:51")
    },
    repo("sinf-2", &[SinceInfinite], "A(x0,x1) SINCE [0,*) B(x0,x1)", S, T11, "tests/monitorability_gate.rs:211"),
    // SINCE aggregation
    repo("sagg-1", &[SinceAgg], "z <- SUM x; y (B(x,y) SINCE [2,6] A(x,y))", S, AGG, "regression_replays.sh:80"),
    repo("sagg-2", &[SinceAgg], "z <- SUM x; y (B(x,y) SINCE [2,6] A(x,y))", S, SF, "regression_replays.sh:80 + DECISIONS.md:19 (KI1)"),
    repo("sagg-3", &[SinceAgg], "z <- SUM x; y (B(y,x) SINCE [2,6] A(x,y))", S, LogRef::Repo("data/Regression/since_agg_perm_lhs.csv"), "data/OpenBugs/README.md:272"),
    repo("sagg-4", &[SinceAgg, Projection], "z <- SUM y; x ((EXISTS w. B(w,y)) SINCE [2,6] A(x,y))", S, LogRef::Repo("data/Regression/since_agg_short_lhs.csv"), "data/OpenBugs/README.md:274"),
    // Non-recursive, so planned as a LET over since_agg.
    repo("saggl-1", &[SinceAgg], "LETPAST rec(z,y) = (z <- SUM x; y (B(x,y) SINCE [2,6] A(x,y))) IN rec(z,y)", S, LPC, "regression_replays.sh:150"),
    repo("saggl-2", &[SinceAgg], "LETPAST rec(z,y) = (z <- MED x; y (B(x,y) SINCE [2,6] A(x,y))) IN rec(z,y)", S, LPC, "regression_replays.sh:158"),
    // oaggl-2 with SINCE for ONCE: the one entry no source has (see the module doc).
    repo(
        "saggl-3",
        &[SinceAggLetPast, AntiJoinLetPast, LetPast],
        "LETPAST rec(z,y) = (z <- CNT x; y (B(x,y) SINCE [1,5] (A(x,y) AND (NOT rec(x,y))))) IN rec(z,y)",
        S,
        LPC,
        "regression_replays.sh:218, ONCE made SINCE",
    ),
    // negated SINCE
    repo("nsince-1", &[NegSince], "(NOT A(x0,x1)) SINCE [0,7] B(x0,x1)", S, LogRef::Repo("data/OpenBugs/t12_min.csv"), "regression_replays.sh:66"),
    repo("nsince-2", &[NegSince], "(NOT A(x0,x1)) SINCE [0,7] B(x0,x1)", S, T11, "regression_replays.sh:70"),
    repo("nsince-3", &[NegSince], "(NOT A(x0,x1)) SINCE [2,*) B(x0,x1)", S, T11, "tp_eq_ts_equivalence_test.rs:228"),
    // the aggregation over a negated SINCE: the nsince windows aggregated as in
    // development's neg_since_agg_test.rs (see the module doc)
    repo("nsagg-1", &[NegSinceAgg], "c <- CNT x1; x0 ((NOT A(x0,x1)) SINCE [0,7] B(x0,x1))", S, T11, "neg_since_agg_test.rs:22 over nsince-2"),
    repo("nsagg-2", &[NegSinceAgg], "s <- SUM x1; x0 ((NOT A(x0,x1)) SINCE [2,*) B(x0,x1))", S, T11, "neg_since_agg_test.rs:55 over nsince-3"),
    repo("nsagg-3", &[NegSinceAgg], "s <- MAX x0; x1 ((NOT A(x0,x1)) SINCE [1,4] B(x0,x1))", S, T11, "neg_since_agg_test.rs:59 over since-2's window"),
    // windows from 0, which NOT SINCE's family reads for membership
    repo("nsagg-4", &[NegSinceAgg], "s <- MIN x1; x0 ((NOT A(x0,x1)) SINCE [0,*) B(x0,x1))", S, T11, "neg_since_agg_test.rs:44 over [0,*)"),
    repo("nsagg-5", &[NegSinceAgg], "c <- CNT x0; x1 ((NOT A(x0,x1)) SINCE [0,2] B(x0,x1))", S, T11, "neg_since_agg_test.rs:26 over [0,2]"),
    MatrixEntry {
        flag_sets: EAGER,
        ..repo("nsince-eager", &[NegSince, Join], "B(x0,x1) AND ((NOT A(x0,x1)) SINCE [0,1] C(x0,x1))", S, T11, "tests/neg_since_join_late_timestamp.rs:18")
    },
    repo("lazy-1", &[LazyNegSinceJoin], "B(x0,x1) AND ((NOT A(x0,x1)) SINCE [0,1] C(x0,x1))", S, T11, "tests/neg_since_join_late_timestamp.rs:18"),
    repo("lazy-2", &[LazyNegSinceJoin], "B(x0,x1) AND ((NOT A(x0,x1)) SINCE [0,1] C(x0,x1))", S, SF, "tests/neg_since_join_late_timestamp.rs:18"),
    wikimedia("wm-R5", &[LazyNegSinceJoin, Projection], WM_R5, RC_A600_1M, RCA_LINES, "measure.sh (R5; KI4 under tp-eq-ts, -w 2)"),
    wikimedia("wm-D17", &[LazyNegSinceJoin, Projection], WM_D17, RC_1M, RC_LINES, "open_loop_both_week/formulas/D17"),
    // UNTIL, finite
    repo("until-1", &[UntilFinite], "A(x0,x1) UNTIL [1,7] B(x0,x1)", S, T3, "regression_replays.sh:27"),
    repo("until-2", &[UntilFinite], "A(x0,x1) UNTIL [2,5] B(x0,x1)", S, T3, "regression_replays.sh:39"),
    wikimedia("wm-D14", &[UntilFinite, Projection], WM_D14, RC_1M, RC_LINES, "open_loop_both_week/formulas/D14"),
    // UNTIL, unbounded
    MatrixEntry {
        unbounded_as: Some("auto"),
        ..repo("uinf-1", &[UntilInfinite], "A(x0,x1) UNTIL [1,*) B(x0,x1)", S, LogRef::Repo("data/OpenBugs/q0.csv"), "regression_replays.sh:30")
    },
    // UNTIL aggregation
    repo("uagg-1", &[UntilAgg], "z <- SUM x; y (B(x,y) UNTIL [2,6] A(x,y))", S, AGG, "regression_replays.sh:83"),
    repo("uagg-2", &[UntilAgg], "z <- CNT x; y (B(x,y) UNTIL [0,6] A(x,y))", S, T11, "regression_replays.sh:334"),
    // negated UNTIL
    repo("nuntil-1", &[NegUntil], "(NOT A(x0,x1)) UNTIL [3,7] B(x0,x1)", S, LogRef::Repo("data/Regression/neguntil_straddle_ooo.csv"), "regression_replays.sh:140"),
    repo("nuntil-2", &[NegUntil, OnceFinite], "(NOT A(x0,x1)) UNTIL [0,4] (ONCE [1,2] B(x0,x1))", S, T11, "tests/tp_eq_ts_binary.rs:38"),
    MatrixEntry {
        unbounded_as: Some("auto"),
        ..repo("nuntil-3", &[NegUntil], "(NOT A(x0,x1)) UNTIL [1,*) B(x0,x1)", S, T11, "tests/tp_eq_ts_binary.rs:64")
    },
    repo("nuntil-4", &[NegUntil], "(NOT A(x0,x1)) UNTIL [2,5] B(x0,x1)", S, T11, "tests/tp_eq_ts_binary.rs:63"),
    // the aggregation over a negated UNTIL: the nuntil windows aggregated as
    // the nsagg entries are (see the module doc)
    repo(
        "nuagg-1",
        &[NegUntilAgg],
        "c <- CNT x1; x0 ((NOT A(x0,x1)) UNTIL [3,7] B(x0,x1))",
        S,
        LogRef::Repo("data/Regression/neguntil_straddle_ooo.csv"),
        "nsagg-1's aggregation over nuntil-1",
    ),
    MatrixEntry {
        unbounded_as: Some("auto"),
        ..repo("nuagg-2", &[NegUntilAgg], "s <- SUM x1; x0 ((NOT A(x0,x1)) UNTIL [1,*) B(x0,x1))", S, T11, "nsagg-2's aggregation over nuntil-3")
    },
    repo("nuagg-3", &[NegUntilAgg], "s <- MIN x0; x1 ((NOT A(x0,x1)) UNTIL [2,5] B(x0,x1))", S, T11, "nsagg-3's aggregation over nuntil-4"),
    nokia("nk-N3", &[NegUntil, Join, Projection], NOKIA_N3),
    wikimedia("wm-D18", &[NegUntil, Join, Projection], WM_D18, RC_1M, RC_LINES, "open_loop_both_week/formulas/D18"),
    // EVENTUALLY, finite
    repo("ev-1", &[EventuallyFinite, Join], "B(x0,x1) AND EVENTUALLY [2,5] A(x0,x1)", S, T11, "tests/tp_eq_ts_binary.rs:27"),
    repo("ev-2", &[EventuallyFinite, AntiJoin], "B(x0,x1) AND NOT EVENTUALLY [1,3] A(x0,x1)", S, T11, "tests/tp_eq_ts_binary.rs:26"),
    wikimedia("wm-R6", &[EventuallyFinite, AntiJoin, Union, Projection], WM_R6, RC_A600_1M, RCA_LINES, "measure.sh (R6)"),
    nokia("nk-N1", &[EventuallyFinite, Join, Projection], NOKIA_N1),
    nokia("nk-N2", &[EventuallyFinite, Join, Projection], NOKIA_N2),
    nokia("nk-N4", &[EventuallyFinite, AntiJoin, Projection], NOKIA_N4),
    // EVENTUALLY, unbounded
    MatrixEntry {
        unbounded_as: Some("auto"),
        ..repo("evinf-1", &[EventuallyInfinite, EventuallyFinite, AntiJoin], "(EVENTUALLY [0,*) B(x0,x1)) AND NOT (EVENTUALLY [2,5] A(x0,x1))", S, T11, "tests/tp_eq_ts_binary.rs:32")
    },
    // EVENTUALLY aggregation
    repo("evagg-1", &[EventuallyAgg], "z <- SUM x; y (EVENTUALLY [2,6] A(x,y))", S, T11, "regression_replays.sh:338"),
    repo("evagg-2", &[EventuallyAgg, OnceFinite], "z <- SUM x; y (EVENTUALLY [0,3] (ONCE [0,2] A(x,y)))", S, T11, "tests/tp_eq_ts_binary.rs:36"),
    // PREVIOUS, NEXT
    repo("prev-1", &[Prev], "PREVIOUS [0,2] A(x0,x1)", S, T11, "tp_eq_ts_equivalence_test.rs:221"),
    repo("prev-2", &[Prev, EventuallyAgg], "PREVIOUS [0,5] (z <- CNT x; y (EVENTUALLY [2,6] A(x,y)))", S, T11, "regression_replays.sh:330"),
    repo("next-1", &[Next], "NEXT [0,2] A(x0,x1)", S, T11, "tp_eq_ts_equivalence_test.rs:233"),
    repo("next-2", &[Next, OnceFinite], "NEXT [0,3] (ONCE [2,4] A(x0,x1))", S, T11, "tp_eq_ts_equivalence_test.rs:271"),
    // non-temporal aggregation (ungrouped; see the gap above)
    repo("agg-1", &[Aggregation], "s <- SUM x (A(x,y))", S, AGG, "dataflow_constructor_test.rs:1438"),
    // relational
    repo("join-1", &[Join, OnceFinite], "(ONCE [0,20] A(x0,x1)) AND (ONCE [1,3] B(x0,x1))", S, T11, "tests/tp_eq_ts_binary.rs:39"),
    repo("join-2", &[Join, OnceFinite], "((ONCE [0,10) A(a,b)) AND B(b,c)) AND (ONCE [0,10) C(c,d))", S, T11, "verify.rs:212 (preset Linear)"),
    repo("join-3", &[Join, OnceFinite], "((ONCE [0,10) A(a,b)) AND B(b,c)) AND (ONCE [0,10) C(c,a))", S, T11, "verify.rs:214 (preset Triangle)"),
    repo("anti-1", &[AntiJoin], "A(x0,x1) AND NOT B(x0,x1)", S, T11, "tests/relational_island_claims.rs:190"),
    repo(
        "anti-2",
        &[AntiJoin],
        "A(x0,x1,x2) AND NOT B(x1,x2,x0)",
        LogRef::Repo("data/Regression/sig3_cycle.sig"),
        LogRef::Repo("data/Regression/anti_join_3cycle_rich.csv"),
        "regression_replays.sh:112",
    ),
    repo("anti-3", &[AntiJoin, Projection], "A(x0,x1) AND NOT (EXISTS x2. B(x0,x2))", S, T11, "tests/relational_island_claims.rs:198"),
    repo("anti-4", &[AntiJoin, EventuallyFinite], "A(x0,x1) AND NOT (EVENTUALLY [0,3] B(x0,x1))", S, T11, "regression_replays.sh:365"),
    // an unbounded future right operand
    MatrixEntry {
        unbounded_as: Some("auto"),
        ..repo("anti-5", &[AntiJoin, NegUntil], "A(x0,x1) AND NOT ((NOT B(x0,x1)) UNTIL [1,*) A(x0,x1))", S, T11, "tests/neg_until_unbounded_window.rs:74")
    },
    // The plain plan of the runs of record: their anti-join with ONCE may
    // take the asked join by default, which is not measured on them yet.
    MatrixEntry { flag_sets: EAGER, ..nokia("nk-N7", &[AntiJoin, OnceFinite, Projection], NOKIA_N7) },
    MatrixEntry { flag_sets: EAGER, ..nokia("nk-N8", &[AntiJoin, OnceFinite, Projection], NOKIA_N8) },
    repo("union-1", &[Union, OnceFinite], "(ONCE[0,5] A(x0,x1)) OR B(x0,x1)", S, T11, "regression_replays.sh:300"),
    repo("union-2", &[Union, OnceFinite, EventuallyFinite, Join], "B(x0,x1) AND ((ONCE [0,2] A(x0,x1)) OR (EVENTUALLY [1,2] A(x0,x1)))", S, T11, "tp_eq_ts_equivalence_test.rs:254"),
    repo("proj-1", &[Projection, AntiJoin], "EXISTS x0. EXISTS x1. (A(x0,x1) AND NOT B(x0,x1))", S, T11, "tests/relational_island_claims.rs:208"),
    repo("cross-1", &[CrossProduct, EventuallyFinite], "A(x0,x1) AND (EVENTUALLY [0,3] B(x2,x3))", S, T11, "regression_replays.sh:369"),
    repo("cross-2", &[CrossProduct, Projection], "EXISTS x1. EXISTS x3. (A(x0,x1) AND B(x2,x3))", S, T11, "tests/relational_island_claims.rs:232"),
    // LETPAST
    repo("lp-1", &[LetPast, AntiJoinLetPast, OnceFinite, Union], "LETPAST rec(x,y) = (ONCE[1,5] ((rec(x,y) OR A(x,y)) AND (NOT B(x,y)))) IN rec(x,y)", S, LPC, "regression_replays.sh:174"),
    repo("lp-2", &[LetPast, CrossProductLetPast, OnceFinite, Union, Projection], "LETPAST rec(x,y) = (ONCE[1,5] (EXISTS u. (EXISTS v. ((rec(x,y) OR A(x,y)) AND B(u,v))))) IN rec(x,y)", S, LPC, "regression_replays.sh:182"),
    repo("lp-3", &[LetPast, NegSince, Union], "LETPAST rec(x,y) = ((B(x,y)) OR ((NOT A(x,y)) SINCE [1,5] rec(x,y))) IN rec(x,y)", S, LPC, "regression_replays.sh:245"),
    repo(
        "lp-4",
        &[LetPast, Prev, AntiJoinLetPast, Union],
        "LETPAST rec(x,y) = (B(x,y)) OR (LET q(x,y) = ((PREVIOUS [1,5] rec(x,y)) OR (BB(x,y))) IN ((A(x,y)) AND (NOT q(x,y)))) IN rec(x,y)",
        S,
        LPC,
        "regression_replays.sh:280",
    ),
    repo("lp-5", &[LetPast, NegSince, Union], "LETPAST rec(x,y) = ((B(x,y)) OR ((NOT A(x,y)) SINCE [1,*) rec(x,y))) IN rec(x,y)", S, LPC, "regression_replays.sh:253"),
    // merged connectives
    MatrixEntry {
        flag_sets: MERGED,
        ..repo("merged-1", &[MergedConnective], "(ONCE[0,3] A(x0,x1)) AND NOT (ONCE[0,3] B(x1,x0))", S, LogRef::Repo("data/Regression/merged_swap.csv"), "regression_replays.sh:123")
    },
    MatrixEntry {
        flag_sets: MERGED,
        ..repo("merged-2", &[MergedConnective], "(ONCE[0,3] A(x0,x1)) OR (ONCE[0,3] B(x1,x0))", S, LogRef::Repo("data/Regression/merged_swap.csv"), "regression_replays.sh:127")
    },
];

/// The entries that claim one of `operator`, or whose id is in `entries`, in
/// matrix order.
pub fn select(operator: &[Builder], entries: &[&str]) -> Vec<&'static MatrixEntry> {
    MATRIX
        .iter()
        .filter(|e| e.builders.iter().any(|b| operator.contains(b)) || entries.contains(&e.id))
        .collect()
}

pub fn entry(id: &str) -> Option<&'static MatrixEntry> {
    MATRIX.iter().find(|e| e.id == id)
}

impl MatrixEntry {
    /// The agreed inputs outside the repo (formula file, signature, log).
    pub fn external_inputs(&self) -> Vec<InputRef> {
        let formula = match self.formula {
            FormulaSource::File(r) => Some(r),
            FormulaSource::Inline(_) => None,
        };
        formula.into_iter().chain(self.sig.external()).chain(self.log.external()).collect()
    }

    /// The files the entry needs that do not exist.
    pub fn missing_inputs(&self) -> Vec<PathBuf> {
        let formula = match self.formula {
            FormulaSource::File(r) => Some(r.path()),
            FormulaSource::Inline(_) => None,
        };
        formula.into_iter().chain([self.sig.path(), self.log.path()]).filter(|p| !p.is_file()).collect()
    }

    /// The formula text (a file's, trimmed).
    pub fn formula_text(&self) -> Result<String, String> {
        match self.formula {
            FormulaSource::Inline(f) => Ok(f.to_string()),
            FormulaSource::File(r) => std::fs::read_to_string(r.path())
                .map(|t| t.trim().to_string())
                .map_err(|e| format!("cannot read {}: {e}", r.path().display())),
        }
    }

    /// The subject verify runs; `knobs` are the command line's, with the
    /// entry's delay model. `Err` names the missing inputs.
    pub fn subject(&self, knobs: &ScheduleKnobs) -> Result<Subject, Vec<PathBuf>> {
        let missing = self.missing_inputs();
        if !missing.is_empty() {
            return Err(missing);
        }
        let formula = self.formula_text().map_err(|_| vec![PathBuf::from(self.id)])?;
        Ok(Subject {
            id: self.id.to_string(),
            monpoly_formula: formula.clone(),
            formula,
            sig: self.sig.path(),
            source: TraceSource { path: self.log.path(), format: self.format, prefix_lines: self.prefix_lines },
            flag_sets: self.flag_sets.to_vec(),
            unbounded_as: self.unbounded_as.map(str::to_string),
            knobs: ScheduleKnobs { delay: self.delay, ..*knobs },
            oracle: self.oracle,
            tp_base: self.tp_base,
            verimon_log: None,
            origin: self.source.to_string(),
            external: self.external_inputs(),
        }
        .validated())
    }
}

/// The builders a routed evaluation plan uses under `flags`, read off the
/// plan: finite vs unbounded from the interval; `*LetPast` for a node inside
/// a LETPAST definition; a lazy negated SINCE join or an asked ONCE join for
/// a node of the shape `asked_shape` accepts (when the flags keep the asked
/// joins and it is not inside a LETPAST definition); the aggregation over a negated SINCE or
/// UNTIL, for a grouped aggregation directly over one whose C binds A's
/// variables, the term and the group (lazy, without `--tp-eq-ts`, outside
/// LETPAST definitions); a cross product for a join whose operands share no free
/// variable.
pub fn plan_builders(plan: &Expr, flags: &MonitorFlags) -> BTreeSet<Builder> {
    fn walk(e: &Expr, lazy: bool, tp_eq_ts: bool, in_let_past: bool, out: &mut BTreeSet<Builder>) {
        if let Expr::Aggregation(_, _, term, group_by, sub) = e {
            let fused = match sub.as_ref() {
                Expr::NegSince(alpha, beta, _) => Some((NegSinceAgg, alpha, beta)),
                Expr::NegUntil(alpha, beta, _) => Some((NegUntilAgg, alpha, beta)),
                _ => None,
            };
            if let (true, false, false, Some((builder, alpha, beta))) = (lazy, tp_eq_ts, in_let_past, fused) {
                let beta_vars: BTreeSet<String> = variable_ordering(*beta.clone()).into_iter().collect();
                let among = |vars: &[String]| vars.iter().all(|v| beta_vars.contains(v));
                if !group_by.is_empty() && among(&variable_ordering(*alpha.clone())) && among(group_by) && beta_vars.contains(term) {
                    out.insert(builder);
                    for child in [alpha, beta] {
                        walk(child, lazy, tp_eq_ts, in_let_past, out);
                    }
                    return;
                }
            }
        }
        if lazy && !in_let_past {
            if let Some(AskedShape { asker, asked, .. }) = asked_shape(e) {
                let children = match asked {
                    AskedPast::NegSince { alpha, beta, .. } => {
                        out.insert(LazyNegSinceJoin);
                        vec![asker, alpha, beta]
                    }
                    AskedPast::Once { beta, .. } => {
                        out.insert(OnceJoin);
                        vec![asker, beta]
                    }
                };
                for child in children {
                    walk(child, lazy, tp_eq_ts, in_let_past, out);
                }
                return;
            }
        }
        let mut add = |plain: Builder, let_past: Builder| {
            out.insert(if in_let_past { let_past } else { plain });
        };
        match e {
            Expr::Once(_, i) => {
                let b = if i.is_infinite() { OnceInfinite } else { OnceFinite };
                add(b, b)
            }
            Expr::Eventually(_, i) => {
                let b = if i.is_infinite() { EventuallyInfinite } else { EventuallyFinite };
                add(b, b)
            }
            Expr::Since(_, _, i) => {
                let b = if i.is_infinite() { SinceInfinite } else { SinceFinite };
                add(b, b)
            }
            Expr::Until(_, _, i) => {
                let b = if i.is_infinite() { UntilInfinite } else { UntilFinite };
                add(b, b)
            }
            Expr::NegSince(..) => add(NegSince, NegSince),
            Expr::NegUntil(..) => add(NegUntil, NegUntil),
            Expr::OnceAgg(..) => add(OnceAgg, OnceAggLetPast),
            Expr::SinceAgg(..) => add(SinceAgg, SinceAggLetPast),
            Expr::UntilAgg(..) => add(UntilAgg, UntilAgg),
            Expr::EventuallyAgg(..) => add(EventuallyAgg, EventuallyAgg),
            Expr::Aggregation(..) => add(Aggregation, Aggregation),
            Expr::Prev(..) => add(Prev, Prev),
            Expr::Next(..) => add(Next, Next),
            Expr::UnionJoin(..) => add(Union, Union),
            Expr::Antijoin(..) => add(AntiJoin, AntiJoinLetPast),
            Expr::Project(..) => add(Projection, Projection),
            Expr::LetPast(..) => add(LetPast, LetPast),
            Expr::TemporalConnectiveJoin(..) | Expr::TemporalConnectiveUnion(..) | Expr::TemporalConnectiveAntiJoin(..) => {
                add(MergedConnective, MergedConnective)
            }
            Expr::Join(a, b) => {
                let left: BTreeSet<String> = variable_ordering(*a.clone()).into_iter().collect();
                let right: BTreeSet<String> = variable_ordering(*b.clone()).into_iter().collect();
                if left.is_disjoint(&right) {
                    add(CrossProduct, CrossProductLetPast)
                } else {
                    add(Join, Join)
                }
            }
            _ => {}
        }
        match e {
            Expr::LetPast(_, _, alpha, beta) => {
                walk(alpha, lazy, tp_eq_ts, true, out);
                walk(beta, lazy, tp_eq_ts, in_let_past, out);
            }
            _ => {
                for child in e.children() {
                    walk(child, lazy, tp_eq_ts, in_let_past, out);
                }
            }
        }
    }
    let mut out = BTreeSet::new();
    walk(plan, !flags.eager_neg_since, flags.tp_eq_ts, false, &mut out);
    out
}

/// The routed plan the constructor builds for `formula` under `flags`.
pub fn routed_plan(formula: &str, flags: &MonitorFlags, sig: &std::path::Path) -> Expr {
    route_merged(optimize_evaluation_plan(generate_evaluation_plan(&parse_formula(formula))), &flags.options(sig))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::check_monitorable;

    #[test]
    fn ids_are_unique_and_names_round_trip() {
        let mut ids = BTreeSet::new();
        for e in MATRIX {
            assert!(ids.insert(e.id), "duplicate id {}", e.id);
            assert!(!e.builders.is_empty() && !e.flag_sets.is_empty(), "{}", e.id);
        }
        for &b in Builder::ALL {
            assert_eq!(Builder::parse(b.name()), Some(b));
        }
        assert_eq!(Builder::matching("since_*").unwrap(), vec![SinceFinite, SinceInfinite, SinceAgg, SinceAggLetPast]);
        assert_eq!(Builder::matching("all").unwrap().len(), Builder::ALL.len());
        assert!(Builder::matching("sinse").is_err());
        let picked: Vec<&str> = select(&[UntilAgg], &["agg-1"]).iter().map(|e| e.id).collect();
        assert_eq!(picked, vec!["uagg-1", "uagg-2", "agg-1"]);
        // Every builder has an entry, except the reported gaps.
        for &b in Builder::ALL {
            assert_eq!(select(&[b], &[]).is_empty(), GAPS.contains(&b), "{}", b.name());
        }
    }

    /// Set (to anything) on a machine that holds the agreed inputs: an entry
    /// whose inputs are absent then fails the self-test instead of being
    /// skipped.
    const REQUIRE_AGREED_INPUTS: &str = "TIMELYMON_REQUIRE_AGREED_INPUTS";

    fn names(builders: impl IntoIterator<Item = Builder>) -> Vec<&'static str> {
        builders.into_iter().map(Builder::name).collect()
    }

    /// For every entry whose files exist: the formula parses and is
    /// monitorable, the sig and log exist (external formula and signature
    /// files have their recorded digests), and the routed plan of every flag
    /// set uses exactly the declared builders, so `--operator <builder>`
    /// selects every entry whose plan builds it.
    #[test]
    fn every_entry_declares_exactly_its_plan_builders() {
        let mut skipped = Vec::new();
        let mut wrong = Vec::new();
        let mut checked = 0;
        for e in MATRIX {
            let missing = e.missing_inputs();
            if !missing.is_empty() {
                skipped.push(format!("{} ({})", e.id, missing.iter().map(|p| p.display().to_string()).collect::<Vec<_>>().join(", ")));
                continue;
            }
            for r in e.external_inputs() {
                if r.rel.ends_with(".mfotl") || r.rel.ends_with(".sig") {
                    r.check_digest().unwrap_or_else(|err| panic!("{}: {err}", e.id));
                }
            }
            let formula = e.formula_text().unwrap();
            check_monitorable(&parse_formula(&formula)).unwrap_or_else(|err| panic!("{}: not monitorable: {err}", e.id));
            let declared: BTreeSet<Builder> = e.builders.iter().copied().collect();
            assert_eq!(declared.len(), e.builders.len(), "{}: a builder is declared twice", e.id);
            for flags in e.flag_sets {
                let plan = routed_plan(&formula, flags, &e.sig.path());
                let found = plan_builders(&plan, flags);
                if found != declared {
                    wrong.push(format!(
                        "{} ({}) under {}: declared but not in the plan {:?}; in the plan but not declared {:?}; the plan has {:?}\n  plan: {plan:?}",
                        e.id,
                        e.source,
                        flags.label(),
                        names(declared.difference(&found).copied()),
                        names(found.difference(&declared).copied()),
                        names(found.iter().copied()),
                    ));
                }
            }
            checked += 1;
        }
        if !skipped.is_empty() {
            assert!(std::env::var_os(REQUIRE_AGREED_INPUTS).is_none(), "{REQUIRE_AGREED_INPUTS} is set, but inputs are absent: {}", skipped.join("; "));
            eprintln!("verify_matrix: skipped (inputs absent): {}", skipped.join("; "));
        }
        assert!(wrong.is_empty(), "{} entr(ies) whose declared builders differ from their plans:\n{}", wrong.len(), wrong.join("\n"));
        assert_eq!(checked + skipped.len(), MATRIX.len());
        assert!(checked > 0);
    }
}
