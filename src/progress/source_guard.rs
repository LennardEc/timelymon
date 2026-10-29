//! The source's input guard (moved verbatim from `src/bin/main.rs`, plus
//! [`SourceCounters`], the guard's counts as a value).

use std::collections::BTreeMap;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SourceCounters {
    pub ignored_watermarks: usize,
    pub dropped_facts: usize,
    pub malformed_facts: usize,
    pub ts_violations: usize,
    pub tp_ts_mismatches: usize,
    /// Timestamp lines at a time point that was settled already (below the
    /// watermark or claimed by an ELAPSED line): dropped, their timestamp
    /// not given.
    pub late_timestamp_lines: usize,
    /// Time points a WATERMARK, an ELAPSED claim or the end of the input
    /// settled before they had a timestamp. The timestamp contract rules
    /// that out (see [`SourceGuard::settled_without_timestamp`]).
    pub settled_without_timestamp: usize,
}

impl SourceCounters {
    /// The field names, in [`SourceCounters::fields`] order (verify's record
    /// files, TSV columns and JSON keys).
    pub const NAMES: [&'static str; SourceCounters::COUNT] = [
        "ignored_watermarks",
        "dropped_facts",
        "malformed_facts",
        "ts_violations",
        "tp_ts_mismatches",
        "late_timestamp_lines",
        "settled_without_timestamp",
    ];

    /// How many counts there are.
    pub const COUNT: usize = 7;

    /// Nothing was refused, dropped or flagged, a time point settled before
    /// its timestamp included. The source only warns about such a time
    /// point and runs on; verify keeps every schedule in the timestamp
    /// contract, so a run that settles one fails its guard check.
    pub fn is_clean(&self) -> bool {
        *self == SourceCounters::default()
    }

    /// The counts in [`SourceCounters::NAMES`] order.
    pub fn fields(&self) -> [usize; SourceCounters::COUNT] {
        [
            self.ignored_watermarks,
            self.dropped_facts,
            self.malformed_facts,
            self.ts_violations,
            self.tp_ts_mismatches,
            self.late_timestamp_lines,
            self.settled_without_timestamp,
        ]
    }

    pub fn from_fields(f: [usize; SourceCounters::COUNT]) -> SourceCounters {
        let [
            ignored_watermarks,
            dropped_facts,
            malformed_facts,
            ts_violations,
            tp_ts_mismatches,
            late_timestamp_lines,
            settled_without_timestamp,
        ] = f;
        SourceCounters {
            ignored_watermarks,
            dropped_facts,
            malformed_facts,
            ts_violations,
            tp_ts_mismatches,
            late_timestamp_lines,
            settled_without_timestamp,
        }
    }
}

/// Input-side monotonicity guard. A timely capability can neither be
/// downgraded backward nor open a session below its time, so a regressing
/// `>WATERMARK n<` line or a fact at a tp below the last watermark would
/// panic the whole monitor from inside the source loop. The stream contract
/// leaves exactly one lossless-impossible choice: monotonize regressing
/// watermarks and drop late facts, each with a stderr warning.
///
/// It also CHECKS (but does not enforce) timestamp-monotonicity: ts
/// non-decreasing in tp. Unlike a regressing watermark this cannot panic, so
/// the guard warns and counts rather than dropping — dropping or clamping
/// would fabricate a missing or wrong verdict on input the monitor might
/// otherwise handle. The check matters because the expiry-agenda GC lemmas
/// (frozen-window emission-neutrality, `clean_up_ts` safety) assume ts
/// monotone in tp; this converts that silent precondition into a loud signal
/// when a producer violates it. The comparison is out-of-order-aware: a tp
/// is checked against the ts of its nearest committed tp on each side, so a
/// legitimately reordered feed (tp 5 before tp 3, both monotone in the tp/ts
/// relation) is not flagged.
pub struct SourceGuard {
    watermark: usize,
    ignored_watermarks: usize,
    dropped_facts: usize,
    malformed_facts: usize,
    ts_violations: usize,
    /// --tp-eq-ts: facts are checked for ts = tp, and these many were not.
    tp_eq_ts: bool,
    tp_ts_mismatches: usize,
    /// The timestamp lines dropped by the rules that drop facts, counted
    /// apart from the facts: late ones (`dropped_facts`) and, under
    /// --tp-eq-ts, those whose timestamp is not their tp (`tp_ts_mismatches`).
    late_timestamp_lines: usize,
    timestamp_line_mismatches: usize,
    /// The time points settled before they had a timestamp
    /// ([`SourceGuard::settled_without_timestamp`]).
    settled_without_timestamp: usize,
    /// tp -> ts for the still-open region (tp >= watermark). Pruned below the
    /// watermark on advance so the map stays bounded to the live window,
    /// mirroring obs_seq's own GC; the finalized prefix is summarized by a
    /// single `committed_max_ts` lower bound.
    open_ts: BTreeMap<usize, usize>,
    committed_max_ts: Option<usize>,
}

/// The two kinds of input line that name a time point: a fact line, and a
/// timestamp line (`tp=x, ts=y`), which carries no fact. The guard admits and
/// drops both by the same rules; its warnings name the kind, and it counts
/// the dropped timestamp lines apart from the facts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LineKind {
    Fact,
    Timestamp,
}

impl LineKind {
    fn noun(self) -> &'static str {
        match self {
            LineKind::Fact => "fact",
            LineKind::Timestamp => "timestamp line",
        }
    }

    fn plural(self) -> &'static str {
        match self {
            LineKind::Fact => "facts",
            LineKind::Timestamp => "timestamp lines",
        }
    }
}

/// Per-kind cap on individual warnings; violations keep being counted and the
/// end-of-source summary reports totals (a broken producer can emit millions
/// of bad lines — one unbuffered stderr write per line is a DoS on ourselves).
pub const SOURCE_GUARD_WARN_CAP: usize = 20;

impl SourceGuard {
    pub fn new(tp_eq_ts: bool) -> Self {
        SourceGuard {
            watermark: 0,
            ignored_watermarks: 0,
            dropped_facts: 0,
            malformed_facts: 0,
            ts_violations: 0,
            tp_eq_ts,
            tp_ts_mismatches: 0,
            late_timestamp_lines: 0,
            timestamp_line_mismatches: 0,
            settled_without_timestamp: 0,
            open_ts: BTreeMap::new(),
            committed_max_ts: None,
        }
    }

    /// Whether [`SourceGuard::admit_watermark`] would admit `t` (it does not
    /// regress).
    pub fn admits_watermark(&self, t: usize) -> bool {
        t >= self.watermark
    }

    /// Watermark line (already clamped to usize): true = safe to downgrade to.
    pub fn admit_watermark(&mut self, t: usize) -> bool {
        if t < self.watermark {
            self.ignored_watermarks += 1;
            if self.ignored_watermarks <= SOURCE_GUARD_WARN_CAP {
                eprintln!(
                    "warning: regressing watermark {t} (current watermark {}) — ignored",
                    self.watermark
                );
                if self.ignored_watermarks == SOURCE_GUARD_WARN_CAP {
                    eprintln!(
                        "warning: further regressing watermarks will be counted silently"
                    );
                }
            }
            false
        } else {
            self.watermark = t;
            // Finalize every tp now below the watermark: fold its ts into the
            // committed lower bound and drop the per-tp entry, keeping open_ts
            // bounded to the live region.
            while let Some((&tp0, _)) = self.open_ts.iter().next() {
                if tp0 < t {
                    let (_, ts0) = self.open_ts.pop_first().unwrap();
                    self.committed_max_ts =
                        Some(self.committed_max_ts.map_or(ts0, |m| m.max(ts0)));
                } else {
                    break;
                }
            }
            true
        }
    }

    /// Record `tp -> ts` and check ts is monotone in tp against the nearest
    /// committed tp on each side. Idempotent per tp (first-seen wins, matching
    /// the tp_to_ts feed) and a no-op below the watermark. Warns + counts on a
    /// violation but never alters the value fed downstream (see the type doc).
    pub fn check_ts(&mut self, tp: usize, ts: usize) {
        if tp < self.watermark || self.open_ts.contains_key(&tp) {
            return;
        }
        // Largest ts among committed tps with a SMALLER tp (open region plus
        // the finalized-prefix summary), and smallest ts with a LARGER tp.
        let lower = self
            .open_ts
            .range(..tp)
            .next_back()
            .map(|(_, &t)| t)
            .into_iter()
            .chain(self.committed_max_ts)
            .max();
        let upper = self.open_ts.range(tp + 1..).next().map(|(_, &t)| t);

        let below = lower.is_some_and(|lb| ts < lb);
        let above = upper.is_some_and(|ub| ts > ub);
        if below || above {
            self.ts_violations += 1;
            if self.ts_violations <= SOURCE_GUARD_WARN_CAP {
                let mut expected = String::new();
                if let Some(lb) = lower {
                    expected.push_str(&format!(">= {lb}"));
                }
                if let Some(ub) = upper {
                    if !expected.is_empty() {
                        expected.push_str(" and ");
                    }
                    expected.push_str(&format!("<= {ub}"));
                }
                eprintln!(
                    "warning: non-monotone timestamp at tp {tp}: ts {ts} (expected \
                     {expected}) — ts is not monotone in tp; the expiry-agenda GC \
                     preconditions may not hold for this input"
                );
                if self.ts_violations == SOURCE_GUARD_WARN_CAP {
                    eprintln!(
                        "warning: further non-monotone timestamps will be counted silently"
                    );
                }
            }
        }
        self.open_ts.insert(tp, ts);
    }

    /// A fact whose arity/type is incompatible with the signature: warn (capped)
    /// and count. The caller drops it rather than feeding it downstream, so one
    /// malformed record cannot abort the monitor (crash-robustness; mirrors the
    /// late-fact and regressing-watermark handling).
    pub fn warn_malformed(&mut self, reason: &str) {
        self.malformed_facts += 1;
        if self.malformed_facts <= SOURCE_GUARD_WARN_CAP {
            eprintln!("warning: {reason} — dropped");
            if self.malformed_facts == SOURCE_GUARD_WARN_CAP {
                eprintln!("warning: further signature-incompatible records will be counted silently");
            }
        }
    }

    /// The count of the late lines of `kind`: below the watermark or at an
    /// elapsed tp.
    fn late(&mut self, kind: LineKind) -> &mut usize {
        match kind {
            LineKind::Fact => &mut self.dropped_facts,
            LineKind::Timestamp => &mut self.late_timestamp_lines,
        }
    }

    /// A line of `kind` at a tp an elapse already settled (its claim's grace
    /// was too short): late, like one below the watermark, so it is counted
    /// with those. The caller drops it.
    pub fn reject_elapsed(&mut self, kind: LineKind, tp: usize) {
        let late = self.late(kind);
        *late += 1;
        if *late <= SOURCE_GUARD_WARN_CAP {
            eprintln!("warning: {} at already-elapsed tp {tp} — dropped", kind.noun());
            if *late == SOURCE_GUARD_WARN_CAP {
                eprintln!("warning: further late {} will be counted silently", kind.plural());
            }
        }
    }

    /// A line of `kind` at `tp`: true = safe to feed; false = below the
    /// watermark, drop.
    pub fn admit_line(&mut self, kind: LineKind, tp: usize) -> bool {
        if tp < self.watermark {
            let watermark = self.watermark;
            let late = self.late(kind);
            *late += 1;
            if *late <= SOURCE_GUARD_WARN_CAP {
                eprintln!("warning: {} at tp {tp} arrived below watermark {watermark} — dropped", kind.noun());
                if *late == SOURCE_GUARD_WARN_CAP {
                    eprintln!("warning: further late {} will be counted silently", kind.plural());
                }
            }
            false
        } else {
            true
        }
    }

    /// --tp-eq-ts: true = the line of `kind` keeps the promise (its timestamp
    /// is its tp, or it has none). One that breaks it is dropped: its tp would
    /// get the wrong timestamp, so no verdict could be trusted.
    pub fn admit_tp_eq_ts(&mut self, kind: LineKind, tp: usize, ts: Option<usize>) -> bool {
        match ts {
            Some(ts) if self.tp_eq_ts && ts != tp => {
                let mismatches = match kind {
                    LineKind::Fact => &mut self.tp_ts_mismatches,
                    LineKind::Timestamp => &mut self.timestamp_line_mismatches,
                };
                *mismatches += 1;
                if *mismatches <= SOURCE_GUARD_WARN_CAP {
                    eprintln!(
                        "warning: {} at tp {tp} has ts {ts}, but --tp-eq-ts promises ts = tp — dropped",
                        kind.noun()
                    );
                    if *mismatches == SOURCE_GUARD_WARN_CAP {
                        eprintln!("warning: further {} with ts != tp will be counted silently", kind.plural());
                    }
                }
                false
            }
            _ => true,
        }
    }

    /// A WATERMARK, an ELAPSED claim or the end of the input settled `n`
    /// time points that had no timestamp. The timestamp contract rules that
    /// out: every time point of the trace, from 0 on and with or without
    /// facts, gets its timestamp before it is settled. The monitor runs on,
    /// and [`SourceGuard::report`] warns once at the end.
    pub fn settled_without_timestamp(&mut self, n: usize) {
        self.settled_without_timestamp = self.settled_without_timestamp.saturating_add(n);
    }

    /// End-of-source summary; silent when nothing was refused.
    pub fn report(&self) {
        if self.tp_ts_mismatches > 0 {
            eprintln!(
                "source guard: {} fact(s) with ts != tp dropped (--tp-eq-ts)",
                self.tp_ts_mismatches
            );
        }
        if self.ignored_watermarks > 0
            || self.dropped_facts > 0
            || self.malformed_facts > 0
            || self.ts_violations > 0
        {
            eprintln!(
                "source guard: {} regressing watermark(s) ignored, {} late fact(s) dropped, \
                 {} signature-incompatible record(s) dropped, {} non-monotone timestamp(s)",
                self.ignored_watermarks,
                self.dropped_facts,
                self.malformed_facts,
                self.ts_violations
            );
        }
        if self.timestamp_line_mismatches > 0 {
            eprintln!(
                "source guard: {} timestamp line(s) with ts != tp dropped (--tp-eq-ts)",
                self.timestamp_line_mismatches
            );
        }
        if self.late_timestamp_lines > 0 {
            eprintln!("source guard: {} late timestamp line(s) dropped", self.late_timestamp_lines);
        }
        if self.settled_without_timestamp > 0 {
            eprintln!(
                "warning: {} time point(s) settled without a timestamp: the input breaks the timestamp \
                 contract (every time point gets its timestamp before a WATERMARK, an ELAPSED claim or the \
                 end of the input settles it)",
                self.settled_without_timestamp
            );
        }
    }

    /// The counts `report` summarises, as a value (the timestamp lines
    /// dropped under --tp-eq-ts are summarised on stderr only).
    pub fn counters(&self) -> SourceCounters {
        SourceCounters {
            ignored_watermarks: self.ignored_watermarks,
            dropped_facts: self.dropped_facts,
            malformed_facts: self.malformed_facts,
            ts_violations: self.ts_violations,
            tp_ts_mismatches: self.tp_ts_mismatches,
            late_timestamp_lines: self.late_timestamp_lines,
            settled_without_timestamp: self.settled_without_timestamp,
        }
    }
}

#[cfg(test)]
mod source_guard_tests {
    use super::{LineKind, SourceCounters, SourceGuard};

    #[test]
    fn regressing_watermark_is_ignored_and_state_keeps_max() {
        let mut g = SourceGuard::new(false);
        assert!(g.admit_watermark(5));
        assert!(!g.admit_watermark(3), "regression must be refused");
        assert!(g.admit_watermark(5), "equal watermark is a legal no-op downgrade");
        assert!(g.admit_watermark(8));
        assert_eq!(g.ignored_watermarks, 1);
        // the refused 3 must not have lowered the guard
        assert!(!g.admit_line(LineKind::Fact, 7));
    }

    #[test]
    fn facts_below_watermark_drop_at_or_above_pass() {
        let mut g = SourceGuard::new(false);
        assert!(g.admit_line(LineKind::Fact, 0), "no watermark yet: everything passes");
        assert!(g.admit_watermark(4));
        assert!(!g.admit_line(LineKind::Fact, 3), "below the watermark would panic delayed()");
        assert!(g.admit_line(LineKind::Fact, 4), "equal to the watermark is legal");
        assert!(g.admit_line(LineKind::Fact, 9));
        assert_eq!(g.dropped_facts, 1);
    }

    #[test]
    fn facts_at_elapsed_tps_count_as_late_not_malformed() {
        let mut g = SourceGuard::new(false);
        assert!(g.admit_watermark(2));
        assert!(!g.admit_line(LineKind::Fact, 1));
        g.reject_elapsed(LineKind::Fact, 7);
        assert_eq!((g.dropped_facts, g.malformed_facts), (2, 0));
    }

    #[test]
    fn monotone_ts_in_tp_order_is_clean() {
        let mut g = SourceGuard::new(false);
        for (tp, ts) in [(0, 0), (1, 5), (2, 5), (3, 9)] {
            g.check_ts(tp, ts);
        }
        assert_eq!(g.ts_violations, 0);
    }

    #[test]
    fn out_of_order_arrival_of_monotone_relation_is_not_flagged() {
        // The relation (tp -> ts) is monotone; only the ARRIVAL order is
        // shuffled. An OOO-aware check must not flag this.
        let mut g = SourceGuard::new(false);
        for (tp, ts) in [(5, 50), (3, 30), (4, 40), (1, 10), (2, 20)] {
            g.check_ts(tp, ts);
        }
        assert_eq!(g.ts_violations, 0, "reordered feed of a monotone relation");
    }

    #[test]
    fn later_tp_with_earlier_ts_is_flagged() {
        let mut g = SourceGuard::new(false);
        g.check_ts(1, 10);
        g.check_ts(2, 5); // tp 2 > tp 1 but ts 5 < 10: a genuine violation
        assert_eq!(g.ts_violations, 1);
    }

    #[test]
    fn earlier_tp_exceeding_a_later_committed_ts_is_flagged() {
        // tp 4 already committed at ts 40; a late tp 2 must have ts <= 40.
        let mut g = SourceGuard::new(false);
        g.check_ts(4, 40);
        g.check_ts(2, 99); // between nothing-below and tp4=40, 99 > 40
        assert_eq!(g.ts_violations, 1);
    }

    #[test]
    fn check_ts_is_idempotent_per_tp() {
        let mut g = SourceGuard::new(false);
        g.check_ts(2, 20);
        g.check_ts(2, 20); // re-fed (file-mode warm-up + guarded loop)
        g.check_ts(1, 10); // legitimately earlier tp, earlier ts
        assert_eq!(g.ts_violations, 0);
    }

    #[test]
    fn watermark_prunes_open_map_but_keeps_the_lower_bound() {
        let mut g = SourceGuard::new(false);
        g.check_ts(0, 0);
        g.check_ts(1, 10);
        assert!(g.admit_watermark(2)); // finalizes tp 0 and 1
        assert!(g.open_ts.is_empty(), "finalized tps pruned from the open map");
        assert_eq!(g.committed_max_ts, Some(10));
        // a new tp above the watermark must still respect the committed max
        g.check_ts(3, 5); // 5 < committed_max_ts 10: violation
        assert_eq!(g.ts_violations, 1);
        g.check_ts(4, 12); // fine
        assert_eq!(g.ts_violations, 1);
    }

    #[test]
    fn tp_eq_ts_drops_facts_whose_ts_is_not_their_tp() {
        let mut g = SourceGuard::new(true);
        assert!(g.admit_tp_eq_ts(LineKind::Fact, 4, Some(4)));
        assert!(g.admit_tp_eq_ts(LineKind::Fact, 5, None), "without a timestamp: the tp is its timestamp");
        assert!(!g.admit_tp_eq_ts(LineKind::Fact, 6, Some(7)));
        assert_eq!(g.tp_ts_mismatches, 1);
        let mut off = SourceGuard::new(false);
        assert!(off.admit_tp_eq_ts(LineKind::Fact, 6, Some(7)), "without the flag nothing is checked");
        assert_eq!(off.tp_ts_mismatches, 0);
    }

    /// A timestamp line is admitted and dropped by the rules of a fact line,
    /// and counted apart from the facts: the fact counters stay as they are.
    #[test]
    fn timestamp_lines_follow_the_fact_rules_and_are_counted_apart() {
        let mut g = SourceGuard::new(true);
        assert!(g.admit_watermark(4));
        assert!(!g.admit_line(LineKind::Timestamp, 3));
        assert!(g.admit_line(LineKind::Timestamp, 4));
        g.reject_elapsed(LineKind::Timestamp, 6);
        assert!(g.admit_tp_eq_ts(LineKind::Timestamp, 5, Some(5)));
        assert!(!g.admit_tp_eq_ts(LineKind::Timestamp, 5, Some(6)));
        assert_eq!((g.late_timestamp_lines, g.timestamp_line_mismatches), (2, 1));
        let fact_counts = SourceCounters { late_timestamp_lines: 0, ..g.counters() };
        assert!(fact_counts.is_clean(), "{:?}", g.counters());
        assert_eq!(g.counters().late_timestamp_lines, 2);
    }

    #[test]
    fn violations_below_watermark_are_ignored() {
        let mut g = SourceGuard::new(false);
        assert!(g.admit_watermark(5));
        g.check_ts(3, 999); // tp < watermark: admit_line already dropped it
        assert_eq!(g.ts_violations, 0);
        assert!(g.open_ts.is_empty());
    }
}
