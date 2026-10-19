//! Audit of a claimed trace: facts received at a time point that an earlier
//! claim line had already settled. Independent of how the claims were made,
//! so it also checks hand-built slices (suite D's `>WATERMARK n<` lines).

use super::{classify, json_str, ClaimLine, Line};
use std::collections::{BTreeMap, HashSet};

#[derive(Clone, Debug, Default)]
pub struct AuditReport {
    pub lines: u64,
    pub data_lines: u64,
    pub watermarks: u64,
    /// Watermarks lower than an earlier one (a monitor rejects them).
    pub regressing_watermarks: u64,
    pub elapsed: u64,
    pub final_watermark: Option<i64>,
    pub violations_below_watermark: u64,
    pub violations_at_elapsed: u64,
    pub violations_by_pred: BTreeMap<String, u64>,
    /// (1-based line, tp, predicate)
    pub examples: Vec<(u64, usize, String)>,
}

impl AuditReport {
    pub fn total_violations(&self) -> u64 {
        self.violations_below_watermark + self.violations_at_elapsed
    }

    pub fn to_json(&self, inputs: &[(&str, String)]) -> String {
        let by_pred = self
            .violations_by_pred
            .iter()
            .map(|(k, v)| format!("{}: {}", json_str(k), v))
            .collect::<Vec<_>>()
            .join(", ");
        let examples = self
            .examples
            .iter()
            .map(|(l, tp, p)| format!("{{\"line\": {l}, \"tp\": {tp}, \"pred\": {}}}", json_str(p)))
            .collect::<Vec<_>>()
            .join(", ");
        let inputs = inputs
            .iter()
            .map(|(k, v)| format!("{}: {}", json_str(k), json_str(v)))
            .collect::<Vec<_>>()
            .join(", ");
        format!(
            "{{\n  \"tool\": \"claim_gen audit\",\n  \"inputs\": {{{inputs}}},\n  \
             \"lines\": {}, \"data_lines\": {},\n  \
             \"watermarks\": {}, \"regressing_watermarks\": {}, \"final_watermark\": {}, \"elapsed\": {},\n  \
             \"violations\": {{\"below_watermark\": {}, \"at_elapsed\": {}, \"total\": {}}},\n  \
             \"violations_by_predicate\": {{{by_pred}}},\n  \
             \"examples\": [{examples}]\n}}\n",
            self.lines,
            self.data_lines,
            self.watermarks,
            self.regressing_watermarks,
            self.final_watermark.map_or("null".to_string(), |w| w.to_string()),
            self.elapsed,
            self.violations_below_watermark,
            self.violations_at_elapsed,
            self.total_violations(),
        )
    }
}

pub fn run_audit<I>(lines: I) -> Result<AuditReport, String>
where
    I: Iterator<Item = Result<String, String>>,
{
    let mut r = AuditReport::default();
    // every tp below `below` is settled
    let mut below: usize = 0;
    let mut elapsed: HashSet<usize> = HashSet::new();
    for line in lines {
        let line = line?;
        r.lines += 1;
        let (tp, pred) = match classify(&line) {
            Line::Claim(ClaimLine::Watermark(w)) => {
                r.watermarks += 1;
                if r.final_watermark.map_or(false, |f| w < f) {
                    r.regressing_watermarks += 1;
                } else {
                    r.final_watermark = Some(w);
                    below = below.max(w.max(0) as usize);
                }
                continue;
            }
            Line::Claim(ClaimLine::Elapsed(tp)) => {
                r.elapsed += 1;
                elapsed.insert(tp);
                continue;
            }
            Line::Data { tp, pred, .. } => (tp, pred),
            Line::Untimed { tp } => (tp, "?"),
            Line::Refused(why) => return Err(format!("line {}: {why}", r.lines)),
            Line::Other => continue,
        };
        r.data_lines += 1;
        let violated = if tp < below {
            r.violations_below_watermark += 1;
            true
        } else if elapsed.contains(&tp) {
            r.violations_at_elapsed += 1;
            true
        } else {
            false
        };
        if violated {
            *r.violations_by_pred.entry(pred.to_string()).or_insert(0) += 1;
            if r.examples.len() < 20 {
                r.examples.push((r.lines, tp, pred.to_string()));
            }
        }
    }
    Ok(r)
}
