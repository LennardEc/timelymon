//! Frozen oracle: verify's input preparation as it was at 292eba6d
//! (`src/bin/verify.rs:804-985`, `die` replaced by `panic!`), and the
//! equivalence of the historical cells (`<order>/first/epoch`) with it.

use rand::prelude::SliceRandom;
use rand::rngs::StdRng;
use rand::SeedableRng;
use std::path::PathBuf;

use crate::parser::csv_parser::Segment::Epoch;
use crate::parser::csv_parser::{apply_signature_to_segments, parse_file_to_segments, Segment};
use crate::parser::formula_syntax_tree::Formula;
use crate::parser::signature_parser::PredSig;
use crate::tools::shared_types::InputMode;
use crate::tools::shared_types::InputMode::{Delay, InOrder, OooEpoch, OooTuple, Reverse};

fn interleave_watermarks(events: &mut Vec<Segment>, watermarks: Vec<usize>) {
    if watermarks.is_empty() {
        return;
    }
    let mut indices = Vec::new();
    for wm in watermarks {
        let mut earliest_valid_index = 0usize;
        for (index, seg) in events.iter().enumerate() {
            let segment_tp = if let Segment::Seg(tp, _, _) = seg {
                *tp
            } else {
                panic!("Not a segment");
            };
            if segment_tp <= wm {
                earliest_valid_index = index + 1;
            }
        }
        indices.push((earliest_valid_index, Epoch(wm as i64)));
    }

    let mut off_set = 0usize;
    for (index, watermark) in indices {
        let insert_at = (index + off_set).min(events.len());
        events.insert(insert_at, watermark);
        off_set += 1;
    }
}

fn std_normal(rng: &mut StdRng) -> f64 {
    use rand::RngExt;
    let u1: f64 = rng.random_range(1e-12..1.0f64);
    let u2: f64 = rng.random_range(0.0..1.0f64);
    (-2.0 * u1.ln()).sqrt() * (std::f64::consts::TAU * u2).cos()
}

fn input_preprocessing(
    path_data: &PathBuf,
    mode_name: &str,
    mode: InputMode,
    rng: &mut StdRng,
    replay: Option<&Vec<usize>>,
    delay_params: (f64, f64),
    sig_preds: &[PredSig],
) -> (Vec<Segment>, Option<Vec<usize>>) {
    let mut raw_data = parse_file_to_segments(path_data.clone())
        .unwrap_or_else(|e| panic!("{}: cannot read {e}", path_data.display()));
    apply_signature_to_segments(&mut raw_data, sig_preds);
    let raw_data = raw_data;
    {
        let mut pairs: Vec<(usize, usize)> = raw_data
            .iter()
            .filter_map(|seg| match seg {
                Segment::Seg(tp, Some(ts), _) => Some((*tp, *ts)),
                _ => None,
            })
            .collect();
        pairs.sort_unstable();
        for w in pairs.windows(2) {
            let ((tp_a, ts_a), (tp_b, ts_b)) = (w[0], w[1]);
            if ts_b < ts_a {
                panic!("input log is not timestamp-monotone: tp {tp_a} has ts {ts_a} but tp {tp_b} has ts {ts_b}");
            }
        }
    }
    let synth_delay = mode_name == "delay";
    if InOrder == mode || (Delay == mode && !synth_delay) {
        return (raw_data, None);
    }

    let mut watermarks = vec![];
    let filtered_raw_data = raw_data
        .into_iter()
        .filter_map(|rd| match rd {
            Epoch(epoch) => {
                watermarks.push(epoch as usize);
                None
            }
            other => Some(other),
        })
        .collect::<Vec<_>>();

    if Reverse == mode {
        let mut tmp = filtered_raw_data;
        tmp.reverse();
        return (tmp, None);
    }

    let filtered_raw_data = if OooEpoch == mode {
        filtered_raw_data
    } else {
        let mut flatten = Vec::new();
        for seg in filtered_raw_data {
            if let Segment::Seg(tp, ts, vals) = seg {
                for val in vals {
                    flatten.push(Segment::Seg(tp, ts, vec![val]));
                }
            }
        }
        flatten
    };

    let indices: Vec<usize> = match replay {
        Some(order) => {
            assert_eq!(order.len(), filtered_raw_data.len());
            order.clone()
        }
        None if synth_delay => {
            let (mean, std) = delay_params;
            let mut keyed: Vec<(usize, usize)> = filtered_raw_data
                .iter()
                .enumerate()
                .map(|(i, seg)| {
                    let tp = if let Segment::Seg(tp, _, _) = seg { *tp } else { 0 };
                    let d = (mean + std * std_normal(rng)).round().max(0.0) as usize;
                    (tp + d, i)
                })
                .collect();
            keyed.sort_by_key(|(arrival, _)| *arrival);
            keyed.into_iter().map(|(_, i)| i).collect()
        }
        None => {
            let mut idx: Vec<usize> = (0..filtered_raw_data.len()).collect();
            idx.shuffle(rng);
            idx
        }
    };

    let mut slots: Vec<Option<Segment>> = filtered_raw_data.into_iter().map(Some).collect();
    let mut new_raw_data = Vec::with_capacity(slots.len() + watermarks.len());
    for i in &indices {
        if let Some(seg) = slots[*i].take() {
            new_raw_data.push(seg);
        }
    }

    interleave_watermarks(&mut new_raw_data, watermarks);
    (new_raw_data, Some(indices))
}

/// What a run of the historical harness fed: the pre-fed timestamps (in
/// order), the fact segments (tp, facts) and each watermark with the number of
/// fact segments before it.
#[derive(Debug, PartialEq)]
struct Fed {
    prefeed: Vec<(usize, usize)>,
    facts: Vec<(usize, Vec<Formula>)>,
    epochs: Vec<(usize, i64)>,
}

fn legacy_fed(inputs: Vec<Segment>) -> Fed {
    let mut fed = Fed { prefeed: Vec::new(), facts: Vec::new(), epochs: Vec::new() };
    let mut seen = std::collections::HashSet::new();
    for seg in &inputs {
        if let Segment::Seg(tp, Some(ts), vals) = seg {
            if !vals.is_empty() && seen.insert(*tp) {
                fed.prefeed.push((*tp, *ts));
            }
        }
    }
    for seg in inputs {
        match seg {
            Epoch(w) => fed.epochs.push((fed.facts.len(), w)),
            Segment::Seg(tp, _, vals) => {
                if !vals.is_empty() {
                    fed.facts.push((tp, vals));
                }
            }
            Segment::Timestamp(..) => panic!("the frozen harness predates timestamp lines"),
        }
    }
    fed
}

fn schedule_fed(trace: &super::Trace, s: &super::Schedule) -> Fed {
    use super::Delivery;
    use crate::tools::claims::ClaimLine;
    let mut fed = Fed { prefeed: Vec::new(), facts: Vec::new(), epochs: Vec::new() };
    for d in s.items() {
        match d {
            Delivery::Timestamp { point } => {
                assert!(fed.facts.is_empty() && fed.epochs.is_empty(), "first: timestamps come first");
                let p = trace.point(*point);
                fed.prefeed.push((p.tp, p.ts.unwrap()));
            }
            Delivery::Facts { span, with_ts } => {
                assert!(!with_ts);
                fed.facts.push((trace.point(span.point).tp, trace.facts(span).to_vec()));
            }
            Delivery::Claim(ClaimLine::Watermark(w)) => fed.epochs.push((fed.facts.len(), *w)),
            Delivery::Claim(c) => panic!("unexpected claim {c}"),
        }
    }
    fed
}

/// For every tracked fixture, the orders in-order (against `as-is`), reverse
/// (on fixtures in tp order, where `reverse` = reversed file order),
/// ooo-epoch, ooo-tuple and delay (normal), seeds 0..20, and the cell
/// `<order>/first/epoch` with file ELAPSED claims filtered out: the delivered
/// (tp, facts) sequence, the watermark positions and the pre-feed order equal
/// the historical harness's. A fixture with a timestamp line is left out: the
/// frozen harness predates timestamp lines and cannot read one.
#[test]
fn historical_cells_equal_the_frozen_harness() {
    use super::super::cell::{Cell, ClaimMode, TsPlacement};
    use super::super::trace::{tracked_fixtures, TraceSource};
    use super::{Schedule, ScheduleKnobs, TimestampSource};
    let knobs = ScheduleKnobs::default();
    for path in tracked_fixtures() {
        let segments = parse_file_to_segments(path.clone()).unwrap();
        if segments.iter().any(|s| matches!(s, Segment::Timestamp(..))) {
            continue;
        }
        let trace = super::Trace::read(&TraceSource::new(path.clone()), &[]).unwrap().without_elapsed_claims();
        let tp_sorted = trace
            .units()
            .iter()
            .filter_map(|u| u.span())
            .map(|s| trace.point(s.point).tp)
            .collect::<Vec<_>>()
            .windows(2)
            .all(|w| w[0] <= w[1]);
        for (name, legacy_mode, order) in [
            ("in-order", InOrder, InputMode::AsIs),
            ("reverse", Reverse, InputMode::Reverse),
            ("ooo-epoch", OooEpoch, InputMode::OooEpoch),
            ("ooo-tuple", OooTuple, InputMode::OooTuple),
            ("delay", Delay, InputMode::Delay),
        ] {
            if order == InputMode::Reverse && !tp_sorted {
                continue;
            }
            let cell = Cell { order, placement: TsPlacement::First, claims: ClaimMode::Epoch };
            for seed in 0..20u64 {
                let mut rng = StdRng::seed_from_u64(seed);
                let (inputs, legacy_order) =
                    input_preprocessing(&path, name, legacy_mode, &mut rng, None, (2.0, 5.0), &[]);
                let (s, order_drawn) = Schedule::build(&trace, &cell, &knobs, seed, None, TimestampSource::Deliveries);
                assert_eq!(order_drawn, legacy_order, "{} {name} seed {seed}: drawn order", path.display());
                assert_eq!(
                    schedule_fed(&trace, &s),
                    legacy_fed(inputs),
                    "{} {name} seed {seed}",
                    path.display()
                );
            }
        }
    }
}
