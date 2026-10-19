//! Measurement pass: the per-fact quantities that decide each rule's
//! soundness, and the violation count each rule would have per grace.
//!
//! For a fact at time point x received at rx (excluded time points never
//! count, they are never claimed):
//! * spread  = rx - (receipt of x's first fact);   arrival rule violated iff spread > y
//! * depth   = (largest ts received before it) - ts; frontier rule violated iff depth > Y
//! * pub     = floor(rx / 1000) - ts (seconds);     publication rule violated iff pub > L
//! * delay   = rx - 1000 * ts (ms), the ingestion delay, for reporting.
//! The predictions match `run_generate` with that rule alone exactly.

use super::{classify, json_quantiles, json_str, rx_regression, Line, Universe, UniverseMode};
use std::collections::BTreeMap;

/// Graces to predict violation counts for.
#[derive(Clone, Debug)]
pub struct Thresholds {
    pub arrival_ms: Vec<u64>,
    pub frontier_s: Vec<u64>,
    pub publication_s: Vec<u64>,
}

#[derive(Clone, Debug, Default)]
pub struct PredStats {
    pub n: u64,
    pub delay_ms: Vec<u32>,
    pub max_pub_s: u64,
    pub max_depth_s: u64,
    pub max_spread_ms: u64,
}

/// Occupancy of the seconds universe (only meaningful there).
#[derive(Clone, Debug, Default)]
pub struct Occupancy {
    pub populated: u64,
    pub empty: u64,
    pub gaps: u64,
    pub max_gap: u64,
    pub lead: u64,
    pub trail: u64,
}

#[derive(Clone, Debug, Default)]
pub struct MeasureReport {
    pub lines: u64,
    pub data_lines: u64,
    pub claim_lines_in_input: u64,
    pub outside_window: u64,
    pub in_excluded: u64,
    pub negative_delay: u64,
    pub universe: u64,
    pub excluded: u64,
    /// Sorted, over facts at claimable time points.
    pub delay_ms: Vec<u32>,
    pub pub_s: Vec<u32>,
    pub depth_s: Vec<u32>,
    pub spread_ms: Vec<u32>,
    pub per_pred: BTreeMap<String, PredStats>,
    pub occupancy: Option<Occupancy>,
    pub thresholds: Option<Thresholds>,
}

fn count_above(sorted: &[u32], g: u64) -> u64 {
    (sorted.len() - sorted.partition_point(|&v| (v as u64) <= g)) as u64
}

impl MeasureReport {
    pub fn predicted_arrival(&self, grace_ms: u64) -> u64 {
        count_above(&self.spread_ms, grace_ms)
    }
    pub fn predicted_frontier(&self, grace_s: u64) -> u64 {
        count_above(&self.depth_s, grace_s)
    }
    pub fn predicted_publication(&self, grace_s: u64) -> u64 {
        count_above(&self.pub_s, grace_s)
    }
    /// The smallest graces with zero violations on this trace.
    pub fn zero_violation(&self) -> (u64, u64, u64) {
        let max = |v: &Vec<u32>| v.last().map_or(0, |&x| x as u64);
        (max(&self.spread_ms), max(&self.depth_s), max(&self.pub_s))
    }

    pub fn to_json(&self, inputs: &[(&str, String)]) -> String {
        let (za, zf, zp) = self.zero_violation();
        let pred_list = |gs: &[u64], f: &dyn Fn(u64) -> u64| {
            gs.iter().map(|&g| format!("\"{}\": {}", g, f(g))).collect::<Vec<_>>().join(", ")
        };
        let predictions = match &self.thresholds {
            None => String::from("{}"),
            Some(t) => format!(
                "{{\"arrival_ms\": {{{}}}, \"frontier_s\": {{{}}}, \"publication_s\": {{{}}}}}",
                pred_list(&t.arrival_ms, &|g| self.predicted_arrival(g)),
                pred_list(&t.frontier_s, &|g| self.predicted_frontier(g)),
                pred_list(&t.publication_s, &|g| self.predicted_publication(g)),
            ),
        };
        let per_pred = self
            .per_pred
            .iter()
            .map(|(k, s)| {
                format!(
                    "{}: {{\"n\": {}, \"delay_ms\": {}, \"max_pub_s\": {}, \"max_depth_s\": {}, \"max_spread_ms\": {}}}",
                    json_str(k),
                    s.n,
                    json_quantiles(&s.delay_ms),
                    s.max_pub_s,
                    s.max_depth_s,
                    s.max_spread_ms
                )
            })
            .collect::<Vec<_>>()
            .join(",\n    ");
        let occupancy = match &self.occupancy {
            None => String::from("null"),
            Some(o) => format!(
                "{{\"populated_s\": {}, \"empty_s\": {}, \"gaps\": {}, \"max_gap_s\": {}, \"lead_s\": {}, \"trail_s\": {}}}",
                o.populated, o.empty, o.gaps, o.max_gap, o.lead, o.trail
            ),
        };
        let inputs = inputs
            .iter()
            .map(|(k, v)| format!("{}: {}", json_str(k), json_str(v)))
            .collect::<Vec<_>>()
            .join(", ");
        format!(
            "{{\n  \"tool\": \"claim_gen measure\",\n  \"inputs\": {{{inputs}}},\n  \
             \"lines\": {}, \"data_lines\": {}, \"claim_lines_in_input\": {}, \"outside_window\": {}, \
             \"in_excluded\": {}, \"negative_delay\": {},\n  \
             \"universe\": {}, \"excluded\": {},\n  \
             \"ingestion_delay_ms\": {},\n  \
             \"publication_lateness_s\": {},\n  \
             \"reorder_depth_s\": {},\n  \
             \"intra_tp_spread_ms\": {},\n  \
             \"zero_violation_grace\": {{\"arrival_ms\": {za}, \"frontier_s\": {zf}, \"publication_s\": {zp}}},\n  \
             \"predicted_violations\": {predictions},\n  \
             \"occupancy\": {occupancy},\n  \
             \"per_predicate\": {{\n    {per_pred}\n  }}\n}}\n",
            self.lines,
            self.data_lines,
            self.claim_lines_in_input,
            self.outside_window,
            self.in_excluded,
            self.negative_delay,
            self.universe,
            self.excluded,
            json_quantiles(&self.delay_ms),
            json_quantiles(&self.pub_s),
            json_quantiles(&self.depth_s),
            json_quantiles(&self.spread_ms),
        )
    }
}

fn sat_u32(v: u64) -> u32 {
    v.min(u32::MAX as u64) as u32
}

/// One pass over `(line, rx_ms)` pairs in ingestion order.
pub fn run_measure<I>(input: I, universe: Universe, thresholds: Option<Thresholds>) -> Result<MeasureReport, String>
where
    I: Iterator<Item = Result<(String, u64), String>>,
{
    let u = universe;
    let n = u.len();
    let mut r = MeasureReport {
        universe: n as u64,
        excluded: u.excluded_count() as u64,
        thresholds,
        ..Default::default()
    };
    let mut first_rx = vec![u64::MAX; n];
    let mut populated = vec![false; n];
    let mut frontier: Option<usize> = None;
    let mut last_rx: Option<u64> = None;
    for item in input {
        let (line, rx) = item?;
        r.lines += 1;
        if let Some(prev) = last_rx {
            if rx < prev {
                return Err(rx_regression(r.lines, rx, prev));
            }
        }
        last_rx = Some(rx);
        let (tp, ts, pred) = match classify(&line) {
            Line::Data { tp, ts, pred } => (tp, ts, pred),
            Line::Untimed { tp } => {
                return Err(format!("trace line {} (tp {tp}) has no ts: claims need timestamps", r.lines))
            }
            Line::Claim(_) => {
                r.claim_lines_in_input += 1;
                continue;
            }
            Line::Refused(why) => return Err(format!("trace line {}: {why}", r.lines)),
            Line::Other => continue,
        };
        r.data_lines += 1;
        let idx = match u.locate(tp, ts).map_err(|e| format!("trace line {}: {e}", r.lines))? {
            Some(i) => i,
            None => {
                r.outside_window += 1;
                continue;
            }
        };
        let depth = frontier.map_or(0, |f| f.saturating_sub(ts)) as u64;
        frontier = Some(frontier.map_or(ts, |f| f.max(ts)));
        let spread = if first_rx[idx] == u64::MAX {
            first_rx[idx] = rx;
            0
        } else {
            rx - first_rx[idx]
        };
        populated[idx] = true;
        if u.excluded(idx) {
            r.in_excluded += 1;
            continue;
        }
        let delay = rx as i64 - 1000 * ts as i64;
        if delay < 0 {
            r.negative_delay += 1;
        }
        let pub_s = ((rx / 1000) as i64 - ts as i64).max(0) as u64;
        let delay = delay.max(0) as u64;
        r.delay_ms.push(sat_u32(delay));
        r.pub_s.push(sat_u32(pub_s));
        r.depth_s.push(sat_u32(depth));
        r.spread_ms.push(sat_u32(spread));
        let s = r.per_pred.entry(pred.to_string()).or_default();
        s.n += 1;
        s.delay_ms.push(sat_u32(delay));
        s.max_pub_s = s.max_pub_s.max(pub_s);
        s.max_depth_s = s.max_depth_s.max(depth);
        s.max_spread_ms = s.max_spread_ms.max(spread);
    }
    r.delay_ms.sort_unstable();
    r.pub_s.sort_unstable();
    r.depth_s.sort_unstable();
    r.spread_ms.sort_unstable();
    for s in r.per_pred.values_mut() {
        s.delay_ms.sort_unstable();
    }
    if u.mode() == UniverseMode::Seconds {
        let mut o = Occupancy::default();
        let first = populated.iter().position(|&p| p);
        let last = populated.iter().rposition(|&p| p);
        for i in 0..n {
            if populated[i] {
                o.populated += 1;
            } else if !u.excluded(i) {
                o.empty += 1;
            }
        }
        if let (Some(a), Some(b)) = (first, last) {
            o.lead = a as u64;
            o.trail = (n - 1 - b) as u64;
            let mut run = 0u64;
            for p in &populated[a..=b] {
                if *p {
                    if run > 0 {
                        o.gaps += 1;
                        o.max_gap = o.max_gap.max(run);
                    }
                    run = 0;
                } else {
                    run += 1;
                }
            }
        } else {
            o.lead = n as u64;
        }
        r.occupancy = Some(o);
    }
    Ok(r)
}
