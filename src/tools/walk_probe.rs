//! Walk probes: traces that expose per-timestamp visits of idle keys.
//!
//! `idle` keys each get one fact per `idle_preds` predicate at time point 0,
//! then one hot key gets one fact per `hot_preds` predicate at every time
//! point 0..tps, with timestamp tp * ts_step and a watermark after each time
//! point. An operator that visits every stored key at every timestamp costs
//! O(idle × tps) more than the same run without idle keys; one that visits
//! only keys whose state can change costs a constant more (the idle keys'
//! own start-up).

use std::io::{self, Write};

/// Writes the probe trace in the stdin CSV format (`P, tp=.., ts=.., x0=.., x1=..`
/// facts over two integer attributes, `>WATERMARK n<` lines).
pub fn write_walk_probe(
    out: &mut impl Write,
    idle: usize,
    idle_preds: &[String],
    hot_preds: &[String],
    tps: usize,
    ts_step: usize,
) -> io::Result<()> {
    for tp in 0..tps {
        let ts = tp * ts_step;
        if tp == 0 {
            for k in 0..idle {
                let v = 1000 + k;
                for p in idle_preds {
                    writeln!(out, "{p}, tp={tp}, ts={ts}, x0={v}, x1={v}")?;
                }
            }
        }
        for p in hot_preds {
            writeln!(out, "{p}, tp={tp}, ts={ts}, x0=1, x1=1")?;
        }
        writeln!(out, ">WATERMARK {}<", tp + 1)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn idle_keys_at_zero_then_the_hot_key_with_a_watermark_per_time_point() {
        let mut buf = Vec::new();
        let preds = |ps: &[&str]| ps.iter().map(|p| p.to_string()).collect::<Vec<_>>();
        write_walk_probe(&mut buf, 2, &preds(&["B"]), &preds(&["A", "B"]), 2, 3).unwrap();
        let expected = "\
B, tp=0, ts=0, x0=1000, x1=1000
B, tp=0, ts=0, x0=1001, x1=1001
A, tp=0, ts=0, x0=1, x1=1
B, tp=0, ts=0, x0=1, x1=1
>WATERMARK 1<
A, tp=1, ts=3, x0=1, x1=1
B, tp=1, ts=3, x0=1, x1=1
>WATERMARK 2<
";
        assert_eq!(String::from_utf8(buf).unwrap(), expected);
    }
}
