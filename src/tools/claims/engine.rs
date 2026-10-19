//! Claim generation: the three grace rules, the watermark rebuild and the
//! built-in violation count.
//!
//! Positions: a claim with `pos = n` belongs after the first n input lines.
//! Before line i the receipt clock has advanced to rx_i, so arrival timers
//! with a deadline below rx_i and publication thresholds below rx_i's second
//! fire there (`pos = i`); after line i the frontier may have moved, so the
//! frontier rule fires there (`pos = i + 1`). A fact received exactly at a
//! deadline is processed before the claim, so a rule with grace g is sound
//! for every fact whose lateness is at most g.

use super::{classify, json_quantiles, json_str, rx_regression, ClaimLine, Line, Rule, Universe};
use std::cmp::Reverse;
use std::collections::{BTreeMap, BinaryHeap};
use std::io;

/// Which rules run and which claim shapes are emitted. Rules are disjunctive:
/// a time point settles as soon as any enabled rule settles it.
#[derive(Clone, Debug, Default)]
pub struct GenConfig {
    pub arrival_grace_ms: Option<u64>,
    pub frontier_grace_s: Option<u64>,
    pub publication_grace_s: Option<u64>,
    /// Settle every remaining claimable time point at the end of the trace.
    pub flush: bool,
    /// Emit `>ELAPSED tp<` per claimed time point.
    pub emit_elapsed: bool,
    /// Emit `>WATERMARK w<` whenever the contiguous settled prefix grows.
    pub emit_watermark: bool,
}

/// One emitted claim line.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Claim {
    /// Number of input lines before the claim.
    pub pos: u64,
    /// The recorded-clock time (ms) at which the rule settled it.
    pub utter_ms: u64,
    pub text: String,
}

/// A fact received at an already-claimed time point.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ViolationRec {
    /// 0-based input line of the fact.
    pub pos: u64,
    pub tp: usize,
    pub ts: usize,
    pub pred: String,
    pub rule: Rule,
    pub rx_ms: u64,
    pub claim_utter_ms: u64,
}

/// Receives the output stream in order: input lines, claims, violations.
pub trait GenSink {
    fn line(&mut self, line: &str) -> io::Result<()>;
    fn claim(&mut self, claim: &Claim) -> io::Result<()>;
    fn violation(&mut self, v: &ViolationRec) -> io::Result<()>;
}

#[derive(Clone, Debug, Default)]
pub struct GenReport {
    pub lines: u64,
    pub data_lines: u64,
    pub claim_lines_in_input: u64,
    pub outside_window: u64,
    pub in_excluded: u64,
    pub universe: u64,
    pub excluded: u64,
    /// Indexed by `Rule::slot`.
    pub claims: [u64; 4],
    /// Claimable (non-excluded) time points left unsettled at the end.
    pub open_at_eof: u64,
    pub watermarks: u64,
    pub last_watermark: Option<usize>,
    /// Indexed by `Rule::slot` of the claim the fact violated.
    pub violations: [u64; 4],
    pub violations_by_pred: BTreeMap<String, u64>,
    pub violation_examples: Vec<ViolationRec>,
    /// rx of the violating fact minus the utter time of the claim, sorted.
    pub violation_lateness_ms: Vec<u64>,
}

impl GenReport {
    pub fn total_claims(&self) -> u64 {
        self.claims.iter().sum()
    }

    pub fn total_violations(&self) -> u64 {
        self.violations.iter().sum()
    }

    pub fn to_json(&self, cfg: &GenConfig, inputs: &[(&str, String)]) -> String {
        let opt = |v: Option<u64>| v.map_or("null".to_string(), |x| x.to_string());
        let per_rule = |a: &[u64; 4]| {
            Rule::ALL
                .iter()
                .map(|r| format!("{}: {}", json_str(r.name()), a[r.slot()]))
                .collect::<Vec<_>>()
                .join(", ")
        };
        let by_pred = self
            .violations_by_pred
            .iter()
            .map(|(k, v)| format!("{}: {}", json_str(k), v))
            .collect::<Vec<_>>()
            .join(", ");
        let examples = self
            .violation_examples
            .iter()
            .map(|v| {
                format!(
                    "{{\"line\": {}, \"tp\": {}, \"ts\": {}, \"pred\": {}, \"rule\": {}, \"rx_ms\": {}, \"claim_utter_ms\": {}}}",
                    v.pos + 1,
                    v.tp,
                    v.ts,
                    json_str(&v.pred),
                    json_str(v.rule.name()),
                    v.rx_ms,
                    v.claim_utter_ms
                )
            })
            .collect::<Vec<_>>()
            .join(",\n      ");
        let inputs = inputs
            .iter()
            .map(|(k, v)| format!("{}: {}", json_str(k), json_str(v)))
            .collect::<Vec<_>>()
            .join(", ");
        format!(
            "{{\n  \"tool\": \"claim_gen generate\",\n  \"inputs\": {{{inputs}}},\n  \
             \"config\": {{\"arrival_grace_ms\": {}, \"frontier_grace_s\": {}, \"publication_grace_s\": {}, \
             \"flush\": {}, \"emit_elapsed\": {}, \"emit_watermark\": {}}},\n  \
             \"lines\": {}, \"data_lines\": {}, \"claim_lines_in_input\": {}, \"outside_window\": {}, \"in_excluded\": {},\n  \
             \"universe\": {}, \"excluded\": {},\n  \
             \"claims\": {{{}, \"total\": {}}},\n  \
             \"open_at_eof\": {},\n  \
             \"watermarks\": {}, \"last_watermark\": {},\n  \
             \"violations\": {{{}, \"total\": {}}},\n  \
             \"violations_by_predicate\": {{{by_pred}}},\n  \
             \"violation_lateness_ms\": {},\n  \
             \"violation_examples\": [\n      {examples}\n  ]\n}}\n",
            opt(cfg.arrival_grace_ms),
            opt(cfg.frontier_grace_s),
            opt(cfg.publication_grace_s),
            cfg.flush,
            cfg.emit_elapsed,
            cfg.emit_watermark,
            self.lines,
            self.data_lines,
            self.claim_lines_in_input,
            self.outside_window,
            self.in_excluded,
            self.universe,
            self.excluded,
            per_rule(&self.claims),
            self.total_claims(),
            self.open_at_eof,
            self.watermarks,
            self.last_watermark.map_or("null".to_string(), |w| w.to_string()),
            per_rule(&self.violations),
            self.total_violations(),
            json_quantiles(&self.violation_lateness_ms),
        )
    }
}

const UNCLAIMED: u8 = 0;

struct Engine {
    u: Universe,
    cfg: GenConfig,
    state: Vec<u8>,
    claim_utter: Vec<u64>,
    first_rx: Vec<u64>,
    timers: BinaryHeap<Reverse<(u64, usize)>>,
    frontier: Option<usize>,
    /// next index for the frontier rule
    fp: usize,
    /// next index for the publication rule
    pp: usize,
    /// first index not yet in the contiguous settled prefix
    wp: usize,
    prev_rx: Option<u64>,
    batch: Vec<(u64, usize, Rule)>,
    out: Vec<Claim>,
    vout: Vec<ViolationRec>,
    report: GenReport,
}

impl Engine {
    fn new(u: Universe, cfg: GenConfig) -> Engine {
        let n = u.len();
        let report = GenReport { universe: n as u64, excluded: u.excluded_count() as u64, ..Default::default() };
        Engine {
            u,
            cfg,
            state: vec![UNCLAIMED; n],
            claim_utter: vec![0; n],
            first_rx: vec![u64::MAX; n],
            timers: BinaryHeap::new(),
            frontier: None,
            fp: 0,
            pp: 0,
            wp: 0,
            prev_rx: None,
            batch: Vec::new(),
            out: Vec::new(),
            vout: Vec::new(),
            report,
        }
    }

    /// The receipt clock has reached `rx`: fire arrival timers and the
    /// publication rule.
    fn before_line(&mut self, pos: u64, rx: u64) {
        let floor = self.prev_rx.unwrap_or(rx);
        if self.cfg.arrival_grace_ms.is_some() {
            while let Some(&Reverse((deadline, idx))) = self.timers.peek() {
                if deadline >= rx {
                    break;
                }
                self.timers.pop();
                self.batch.push((deadline.max(floor), idx, Rule::Arrival));
            }
        }
        if let Some(l) = self.cfg.publication_grace_s {
            let l = l as usize;
            let second = (rx / 1000) as usize;
            while self.pp < self.u.len() && self.u.ts(self.pp) + l < second {
                if !self.u.excluded(self.pp) {
                    let utter = ((self.u.ts(self.pp) + l + 1) as u64) * 1000;
                    self.batch.push((utter.max(floor), self.pp, Rule::Publication));
                }
                self.pp += 1;
            }
        }
        self.commit(pos);
    }

    fn on_data(&mut self, pos: u64, rx: u64, tp: usize, ts: usize, pred: &str) -> Result<(), String> {
        self.report.data_lines += 1;
        let idx = match self.u.locate(tp, ts).map_err(|e| format!("trace line {}: {e}", pos + 1))? {
            Some(i) => i,
            None => {
                self.report.outside_window += 1;
                return Ok(());
            }
        };
        let excluded = self.u.excluded(idx);
        if excluded {
            self.report.in_excluded += 1;
        }
        let st = self.state[idx];
        if st != UNCLAIMED {
            let rule = Rule::from_code(st);
            let utter = self.claim_utter[idx];
            self.report.violations[rule.slot()] += 1;
            *self.report.violations_by_pred.entry(pred.to_string()).or_insert(0) += 1;
            self.report.violation_lateness_ms.push(rx.saturating_sub(utter));
            let v = ViolationRec { pos, tp, ts, pred: pred.to_string(), rule, rx_ms: rx, claim_utter_ms: utter };
            if self.report.violation_examples.len() < 20 {
                self.report.violation_examples.push(v.clone());
            }
            self.vout.push(v);
        }
        if self.first_rx[idx] == u64::MAX {
            self.first_rx[idx] = rx;
            if let Some(y) = self.cfg.arrival_grace_ms {
                if st == UNCLAIMED && !excluded {
                    self.timers.push(Reverse((rx + y, idx)));
                }
            }
        }
        if self.cfg.frontier_grace_s.is_some() {
            self.frontier = Some(self.frontier.map_or(ts, |f| f.max(ts)));
        }
        Ok(())
    }

    /// The fact at line `pos - 1` (received at `rx`) may have moved the frontier.
    fn after_line(&mut self, pos: u64, rx: u64) {
        if let (Some(y), Some(f)) = (self.cfg.frontier_grace_s, self.frontier) {
            let y = y as usize;
            while self.fp < self.u.len() && self.u.ts(self.fp) + y < f {
                if !self.u.excluded(self.fp) {
                    self.batch.push((rx, self.fp, Rule::Frontier));
                }
                self.fp += 1;
            }
        }
        self.commit(pos);
        self.prev_rx = Some(rx);
    }

    fn finish(&mut self, pos: u64) {
        if self.cfg.flush {
            let utter = self.prev_rx.unwrap_or(0);
            for idx in 0..self.u.len() {
                if self.state[idx] == UNCLAIMED && !self.u.excluded(idx) {
                    self.batch.push((utter, idx, Rule::Flush));
                }
            }
        }
        self.commit(pos);
        self.report.open_at_eof =
            (0..self.u.len()).filter(|&i| self.state[i] == UNCLAIMED && !self.u.excluded(i)).count() as u64;
        self.report.violation_lateness_ms.sort_unstable();
    }

    /// Settles the batch in utter order, then grows the watermark prefix.
    fn commit(&mut self, pos: u64) {
        if self.batch.is_empty() {
            return;
        }
        self.batch.sort_unstable();
        let mut last_utter = None;
        for k in 0..self.batch.len() {
            let (utter, idx, rule) = self.batch[k];
            if self.state[idx] != UNCLAIMED {
                continue;
            }
            self.state[idx] = rule as u8;
            self.claim_utter[idx] = utter;
            self.report.claims[rule.slot()] += 1;
            last_utter = Some(utter);
            if self.cfg.emit_elapsed {
                self.out.push(Claim {
                    pos,
                    utter_ms: utter,
                    text: ClaimLine::Elapsed(self.u.tp(idx)).to_string(),
                });
            }
        }
        self.batch.clear();
        if let (true, Some(utter)) = (self.cfg.emit_watermark, last_utter) {
            let before = self.wp;
            while self.wp < self.u.len() && self.state[self.wp] != UNCLAIMED {
                self.wp += 1;
            }
            if self.wp > before {
                // a watermark w settles every tp < w: name the first open one
                let value = if self.wp < self.u.len() {
                    self.u.tp(self.wp)
                } else {
                    self.u.tp(self.u.len() - 1) + 1
                };
                let w = i64::try_from(value).expect("watermark beyond i64");
                let text = ClaimLine::Watermark(w).to_string();
                self.out.push(Claim { pos, utter_ms: utter, text });
                self.report.watermarks += 1;
                self.report.last_watermark = Some(value);
            }
        }
    }

    fn drain_into(&mut self, sink: &mut dyn GenSink) -> Result<(), String> {
        for c in self.out.drain(..) {
            sink.claim(&c).map_err(|e| format!("write error: {e}"))?;
        }
        for v in self.vout.drain(..) {
            sink.violation(&v).map_err(|e| format!("write error: {e}"))?;
        }
        Ok(())
    }
}

/// Runs the enabled rules over `(line, rx_ms)` pairs in ingestion order,
/// passing every input line through to the sink with the claims in place.
pub fn run_generate<I>(input: I, universe: Universe, cfg: &GenConfig, sink: &mut dyn GenSink) -> Result<GenReport, String>
where
    I: Iterator<Item = Result<(String, u64), String>>,
{
    if cfg.arrival_grace_ms.is_none() && cfg.frontier_grace_s.is_none() && cfg.publication_grace_s.is_none() && !cfg.flush {
        return Err("no rule enabled: give an arrival, frontier or publication grace (or --flush)".into());
    }
    if !cfg.emit_elapsed && !cfg.emit_watermark {
        return Err("no claim shape selected: emit elapsed and/or watermark lines".into());
    }
    let mut e = Engine::new(universe, cfg.clone());
    let mut pos: u64 = 0;
    let mut last_rx: Option<u64> = None;
    for item in input {
        let (line, rx) = item?;
        if let Some(prev) = last_rx {
            if rx < prev {
                return Err(rx_regression(pos + 1, rx, prev));
            }
        }
        last_rx = Some(rx);
        e.before_line(pos, rx);
        e.drain_into(sink)?;
        sink.line(&line).map_err(|err| format!("write error: {err}"))?;
        match classify(&line) {
            Line::Data { tp, ts, pred } => e.on_data(pos, rx, tp, ts, pred)?,
            Line::Untimed { tp } => {
                return Err(format!("trace line {} (tp {tp}) has no ts: claims need timestamps", pos + 1))
            }
            Line::Claim(_) => e.report.claim_lines_in_input += 1,
            Line::Refused(why) => return Err(format!("trace line {}: {why}", pos + 1)),
            Line::Other => {}
        }
        e.report.lines += 1;
        pos += 1;
        e.after_line(pos, rx);
        e.drain_into(sink)?;
    }
    e.finish(pos);
    e.drain_into(sink)?;
    Ok(e.report)
}
