use nom::{IResult, Parser};
use crate::building_blocks::fast_hash::FastMap as HashMap;
use std::io::{BufRead, BufReader};
use std::path::PathBuf;

use crate::parser::formula_syntax_tree::{build_fact_args, Arg, Constant, Formula};
use nom::branch::alt;
use nom::bytes::complete::{tag, tag_no_case, take_until, take_while};
use nom::character::complete::{char, digit0, digit1, multispace0};
use nom::combinator::{eof, opt};
use nom::multi::{many0, separated_list0};
use std::fs::File;

use crate::parser::csv_parser::ParserReturn::Watermark;
use crate::parser::csv_parser::Segment::{Epoch, Seg};
use crate::parser::formula_syntax_tree::Constant::{Flt, Int, Str};
use crate::parser::formula_syntax_tree::{Decimal, DecimalOrInf};
use crate::parser::signature_parser::{PredSig, SigType};

pub enum Segment {
    Epoch(i64),
    Seg(usize, Option<usize>, Vec<Formula>),
}

/// The log file at `path` as segments. A line in a spelling the parser refuses
/// (`>ELAPSED tp @ ts<`) stops the reading: `Err` names the line and why.
pub fn parse_file_to_segments(path: PathBuf) -> Result<Vec<Segment>, String> {
    let mut result: Vec<Segment> = Vec::with_capacity(1000);
    let mut current_is_set = false;
    let mut current_tp = 0;
    let mut current_ts: Option<usize> = None;
    let mut last_is_wm = false;

    if let Ok(f) = File::open(path) {
        let mut current_segment = Vec::with_capacity(1000);
        let mut bad_lines = 0usize;
        for (line_idx, line) in BufReader::new(&f).lines().enumerate() {
            let l = line.unwrap();
            match parser_extended_wrapper(&l) {
                ParserReturn::Data(tp, ts, val) => {
                    if current_is_set {
                        if tp == current_tp {
                            current_segment.push(val)
                        } else {
                            if !current_segment.is_empty() {
                                result.push(Seg(
                                    current_tp,
                                    current_ts,
                                    std::mem::take(&mut current_segment),
                                ));
                            }
                            current_tp = tp;
                            current_ts = ts;
                            current_segment.push(val)
                        }
                    } else {
                        current_tp = tp;
                        current_ts = ts;
                        current_is_set = true;
                        current_segment.push(val)
                    }
                    last_is_wm = false;
                }
                Watermark(wm) => {
                    result.push(Seg(
                        current_tp,
                        current_ts,
                        std::mem::take(&mut current_segment),
                    ));
                    result.push(Epoch(wm));
                    last_is_wm = true;
                }
                ParserReturn::Elapsed(_) => {
                    // Gap-carrying elapses are a STREAMING-protocol form; the
                    // batch reader's Segment vocabulary is prefix-only. Count
                    // and warn rather than misread them as watermarks.
                    bad_lines += 1;
                    if bad_lines <= 20 {
                        eprintln!(
                            "warning: ELAPSED is stream-only; ignored in batch mode (line {})",
                            line_idx + 1
                        );
                    }
                }
                ParserReturn::Refused(why) => {
                    return Err(format!("log line {}: `{l}`: {why}", line_idx + 1));
                }
                ParserReturn::Error(_) => {
                    // P9/P10: do not silently swallow unparseable content.
                    // Kept non-fatal (warning, identical Segment stream)
                    // because bundled logs legitimately contain separator
                    // lines such as `;;` (data/Debug/GDPR/gdpr.csv).
                    if !l.trim().is_empty() {
                        bad_lines += 1;
                        if bad_lines <= 20 {
                            eprintln!(
                                "warning: cannot parse log line {}: `{}`",
                                line_idx + 1,
                                l
                            );
                        }
                    }
                }
            }
        }
        if bad_lines > 20 {
            eprintln!("warning: {} unparseable log line(s) in total", bad_lines);
        }

        if !last_is_wm {
            result.push(Seg(current_tp, current_ts, current_segment));
        }
    }
    Ok(result)
}

/// P8: reconcile the CSV parser's per-record type inference with the declared
/// signature. The value parser infers types per record (digit-only -> Int,
/// otherwise Str); when a signature is loaded the declared column type wins:
/// numeric-looking values in STRING columns become strings again, numeric
/// values in FLOAT columns become floats, and genuinely incompatible values
/// or arities are hard errors instead of silently-empty joins. Predicates
/// absent from the signature are left untouched.
pub fn apply_signature_to_segments(segments: &mut [Segment], sig: &[PredSig]) {
    if sig.is_empty() {
        return;
    }
    // Cap warnings so a broken producer cannot DoS us with stderr writes
    // (mirrors SOURCE_GUARD_WARN_CAP in main.rs); count and summarize the rest.
    const WARN_CAP: usize = 20;
    let mut dropped = 0usize;
    for seg in segments.iter_mut() {
        if let Seg(tp, _, facts) = seg {
            let tp_val = *tp;
            facts.retain_mut(|fact| match apply_signature_to_fact(fact, sig, tp_val) {
                Ok(()) => true,
                Err(reason) => {
                    dropped += 1;
                    if dropped <= WARN_CAP {
                        eprintln!("warning: {reason} — dropped");
                        if dropped == WARN_CAP {
                            eprintln!(
                                "warning: further signature-incompatible records will be counted silently"
                            );
                        }
                    }
                    false
                }
            });
        }
    }
    if dropped > 0 {
        eprintln!("source guard: {dropped} signature-incompatible record(s) dropped");
    }
}

/// Single-fact version of [`apply_signature_to_segments`] for streaming input.
///
/// Returns `Err(reason)` for a record whose arity or a column value is
/// incompatible with the declared signature, instead of panicking. Malformed
/// records are a source-side hazard (a live/adversarial feed can emit them at
/// any time); the caller drops the record with a warning rather than aborting
/// the whole monitor, mirroring the `SourceGuard` warn-and-drop contract.
pub fn apply_signature_to_fact(
    fact: &mut Formula,
    sig: &[PredSig],
    tp: usize,
) -> Result<(), String> {
    let Formula::Fact(name, args) = fact else {
        return Ok(());
    };
    let Some((_, types)) = sig.iter().find(|(n, _)| n.as_str() == name.as_str()) else {
        return Ok(());
    };
    if types.len() != args.len() {
        return Err(format!(
            "log record {} at tp={} has {} argument(s) but the signature declares {}",
            name,
            tp,
            args.len(),
            types.len()
        ));
    }
    for (idx, (arg, typ)) in args.iter_mut().zip(types.iter()).enumerate() {
        let Arg::Cst(cst) = arg else {
            continue;
        };
        let coerced = match (typ, &*cst) {
            (SigType::INT, Int(_)) | (SigType::STRING, Str(_)) | (SigType::FLOAT, Flt(_)) => None,
            (SigType::STRING, Int(i)) => Some(Str(i.to_string())),
            (SigType::FLOAT, Int(i)) => {
                Some(Flt(DecimalOrInf::Decimal(Decimal::new(*i as f64))))
            }
            (SigType::FLOAT, Str(s)) if s.parse::<f64>().is_ok() => Some(Flt(
                DecimalOrInf::Decimal(Decimal::new(s.parse::<f64>().unwrap())),
            )),
            _ => {
                return Err(format!(
                    "log record {} at tp={}: column {} value {:?} is incompatible with signature type {:?}",
                    name, tp, idx, cst, typ
                ))
            }
        };
        if let Some(c) = coerced {
            *cst = c;
        }
    }
    Ok(())
}

/// The `<name>, tp=<n>[, ts=<n>]` prefix of a data line, parsed with exactly
/// the grammar `parse_command_extended` uses for those fields, without building
/// the fact. `None` for watermark and elapse lines, blank lines and anything
/// the full parser would reject at the prefix. Used by claim_gen
/// (`tools::claims`) to read a trace's tp/ts columns, so it must agree with the
/// full parser on the tp and ts of every line the full parser accepts.
pub fn scan_tp_ts(line: &str) -> Option<(usize, Option<usize>)> {
    fn prefix(s: &str) -> IResult<&str, (&str, Option<&str>), nom::error::Error<&str>> {
        let (remaining, _) = multispace0(s)?;
        let (remaining, _) = opt(digit1).parse(remaining)?;
        let (remaining, _) = opt(tag("'")).parse(remaining)?;
        let (remaining, _) = multispace0(remaining)?;
        let (remaining, _) = take_until(",")(remaining)?;
        let (remaining, _) = multispace0(remaining)?;
        let (remaining, _) = char(',')(remaining)?;
        let (remaining, _) = multispace0(remaining)?;
        let (remaining, _) = tag("tp")(remaining)?;
        let (remaining, _) = multispace0(remaining)?;
        let (remaining, _) = char('=')(remaining)?;
        let (remaining, _) = multispace0(remaining)?;
        let (remaining, tp) = digit1(remaining)?;
        let (remaining, _) = multispace0(remaining)?;
        let (remaining, ts) = opt(|s| {
            let (remaining, _) = char(',')(s)?;
            let (remaining, _) = multispace0(remaining)?;
            let (remaining, _) = tag("ts")(remaining)?;
            let (remaining, _) = multispace0(remaining)?;
            let (remaining, _) = char('=')(remaining)?;
            let (remaining, _) = multispace0(remaining)?;
            let (remaining, ts) = digit1(remaining)?;
            Ok((remaining, ts))
        })
        .parse(remaining)?;
        Ok((remaining, (tp, ts)))
    }
    let (_, (tp, ts)) = prefix(line).ok()?;
    let tp = tp.parse::<usize>().ok()?;
    let ts = match ts {
        Some(t) => Some(t.parse::<usize>().ok()?),
        None => None,
    };
    Some((tp, ts))
}

pub fn parser_extended_wrapper(line: &str) -> ParserReturn {
    if let Ok((_, p)) = parser_extended(line) {
        p
    } else {
        ParserReturn::Error("".to_string())
    }
}

pub fn parse_verimon_results(
    path: String,
    (flag, max_ts): (bool, usize),
) -> HashMap<usize, Vec<Vec<Constant>>> {
    let mut result: HashMap<usize, Vec<Vec<Constant>>> = HashMap::default();
    let mut malformed = 0usize;
    if let Ok(f) = File::open(path) {
        for line in BufReader::new(&f).lines() {
            let line = line.unwrap();
            match parse_result_cst(&line) {
                Ok((_, (tp, ts, mut vec))) => {
                    if flag {
                        if ts != max_ts {
                            result.entry(tp.clone()).or_default().append(&mut vec);
                        }
                    } else {
                        result.entry(tp.clone()).or_default().append(&mut vec);
                    }
                }
                // Bug 9: a verdict line ("@...") that does not fully parse is a
                // malformed/truncated ORACLE line; warn instead of silently
                // dropping it, so a degraded oracle cannot mask a real
                // divergence as a false PASS. Non-verdict lines (headers, blanks)
                // legitimately fail to parse and are skipped quietly.
                Err(_) => {
                    if line.trim_start().starts_with('@') {
                        malformed += 1;
                        if malformed <= ORACLE_WARN_CAP {
                            eprintln!("warning: unparseable/truncated oracle verdict line (dropped): {line}");
                        }
                    }
                }
            }
        }
    }
    if malformed > ORACLE_WARN_CAP {
        eprintln!(
            "warning: {} further malformed oracle verdict line(s) suppressed",
            malformed - ORACLE_WARN_CAP
        );
    }

    result
}

/// Per-run cap on malformed-verdict-line warnings from the result readers.
const ORACLE_WARN_CAP: usize = 20;

pub fn parse_timelymon_results(path: String) -> HashMap<usize, Vec<Vec<Constant>>> {
    let mut result: HashMap<usize, Vec<Vec<Constant>>> = HashMap::default();
    let mut malformed = 0usize;
    if let Ok(f) = File::open(path) {
        for line in BufReader::new(&f).lines() {
            let line = line.unwrap();
            match parse_timely_result(&line) {
                Ok((_, (tp, mut vec))) => {
                    result.entry(tp.clone()).or_default().append(&mut vec);
                }
                // Bug 9: same as the oracle reader — a truncated TimelyMon verdict
                // line must be loud, not silently partial.
                Err(_) => {
                    if line.trim_start().starts_with('@') {
                        malformed += 1;
                        if malformed <= ORACLE_WARN_CAP {
                            eprintln!("warning: unparseable/truncated TimelyMon verdict line (dropped): {line}");
                        }
                    }
                }
            }
        }
    }
    if malformed > ORACLE_WARN_CAP {
        eprintln!(
            "warning: {} further malformed TimelyMon verdict line(s) suppressed",
            malformed - ORACLE_WARN_CAP
        );
    }

    result
}

fn parse_result_cst(
    s: &str,
) -> IResult<&str, (usize, usize, Vec<Vec<Constant>>), nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    let (remaining, _) = tag("@")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, ts) = digit1(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, _) = tag("(time point ")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, tp) = digit1(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, _) = tag("): ")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, vecs) = tuples_cst(remaining)?;
    // Bug 9: reject a verdict line with an unparsed tail instead of silently
    // dropping it. `tuples_cst` stops at the first tuple it cannot parse and
    // returns the rest as `remaining`; a non-empty remainder means the line was
    // truncated (a degraded oracle line that could mask a real divergence).
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, _) = eof(remaining)?;
    Ok((
        remaining,
        (
            tp.parse::<usize>().unwrap(),
            ts.parse::<usize>().unwrap(),
            vecs,
        ),
    ))
}

pub fn parse_nested_result(
    s: &str,
) -> IResult<&str, (usize, usize, Vec<Vec<Vec<Arg>>>), nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    let (remaining, _) = tag("@")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, ts) = digit1(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, _) = tag("(time point ")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, tp) = digit1(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, _) = tag("):")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, _) = tag("(")(remaining)?;
    let (remaining, vecs) = separated_list0(tag(","), tuples).parse(remaining)?;
    let (remaining, _) = tag(")")(remaining)?;
    Ok((
        remaining,
        (
            tp.parse::<usize>().unwrap(),
            ts.parse::<usize>().unwrap(),
            vecs,
        ),
    ))
}

fn parse_timely_result(
    s: &str,
) -> IResult<&str, (usize, Vec<Vec<Constant>>), nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    let (remaining, _) = tag("@")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, _) = digit1(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, _) = tag("(time point ")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, tp) = digit1(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, _) = tag("): ")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, vecs) = tuples_cst(remaining)?;
    // Bug 9: reject a truncated verdict line (see parse_result_cst).
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, _) = eof(remaining)?;
    Ok((remaining, (tp.parse::<usize>().unwrap(), vecs)))
}

fn tuples_cst(input: &str) -> IResult<&str, Vec<Vec<Constant>>> {
    let mut res = Vec::with_capacity(2);
    let mut str = input;
    if str == "true" {
        // Propositional satisfaction: consume the token so the caller's
        // full-consumption check (Bug 9) sees an empty remainder.
        res.push(vec![]);
        str = "";
    } else {
        loop {
            if let Ok((st, r)) = ntuple_cst(str) {
                res.push(r);
                str = st;
            } else {
                break;
            }
        }
    }

    return Ok((str, res));
}

fn tuples(input: &str) -> IResult<&str, Vec<Vec<Arg>>> {
    let mut res = Vec::with_capacity(2);
    let mut str = input;
    // repeat calling tuple
    loop {
        if let Ok((st, r)) = ntuple(str) {
            res.push(r);
            str = st;
        } else {
            break;
        }
    }

    return Ok((str, res));
}

pub fn ntuple_cst(s: &str) -> IResult<&str, Vec<Constant>, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    let (remaining, _) = tag("(")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, args) = separated_list0(tag(","), arg_cst).parse(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, _) = tag(")")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    Ok((remaining, args))
}

pub fn ntuple(s: &str) -> IResult<&str, Vec<Arg>, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    let (remaining, _) = tag("(")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, args) = separated_list0(tag(","), arg).parse(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, _) = tag(")")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    Ok((remaining, args))
}

#[derive(PartialEq, Debug)]
pub enum ParserReturn {
    Data(usize, Option<usize>, Formula),
    Watermark(i64),
    /// `>ELAPSED tp<`: time point `tp` is COMPLETE, independent of any
    /// prefix. The gap-carrying counterpart of a watermark: a watermark
    /// settles a prefix, an elapse settles one point. It gives no timestamp:
    /// a time point's timestamp comes only from its fact lines, and a settled
    /// time point may have none.
    Elapsed(usize),
    /// A line in a spelling the parser recognises but no longer accepts, with
    /// the reason: `>ELAPSED tp @ ts<` ([`ELAPSED_WITH_TIMESTAMP`]). A run
    /// stops at the first such line instead of going on without its claim.
    Refused(&'static str),
    Error(String),
}

/// Why `>ELAPSED tp @ ts<` is refused.
pub const ELAPSED_WITH_TIMESTAMP: &str =
    "ELAPSED no longer carries a timestamp; write `>ELAPSED tp<` and give the timestamp on a fact line";

impl ParserReturn {
    pub fn is_data(&self) -> bool {
        if let ParserReturn::Data(_, _, _) = self {
            true
        } else {
            false
        }
    }

    pub fn get_data_formula(&self) -> Formula {
        if let ParserReturn::Data(_, _, f) = self {
            f.clone()
        } else {
            panic!("Function not called on ParserReturn::Data")
        }
    }
}

fn parser_extended(s: &str) -> IResult<&str, ParserReturn, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    alt((
        parse_command_extended,
        parse_watermark_extended,
        parse_elapsed_extended,
        error_extended,
    ))
    .parse(remaining)
}

fn error_extended(input: &str) -> IResult<&str, ParserReturn, nom::error::Error<&str>> {
    Ok((
        "",
        ParserReturn::Error(format!("Unable to parse: {}", input)),
    ))
}

fn parse_watermark_extended(s: &str) -> IResult<&str, ParserReturn, nom::error::Error<&str>> {
    // A watermark line must be exactly a watermark line. The old grammar
    // skipped to the first W/w anywhere in
    // the line, so ANY unparseable line containing "watermark"+digits was
    // treated as a watermark — and watermarks drive capability downgrades
    // and state GC. Accept only the documented shapes: an optional
    // step-counter prefix (`12'`), an optional `>`, the keyword, the number,
    // an optional `<` — and nothing else on the line.
    let (remaining, _) = multispace0(s)?;
    let (remaining, _) = opt(digit1).parse(remaining)?;
    let (remaining, _) = opt(tag("'")).parse(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, _) = opt(tag(">")).parse(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, _) = tag_no_case("watermark")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, sign) = opt(tag("-")).parse(remaining)?;
    let (remaining, watermark) = digit1(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, _) = opt(tag("<")).parse(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, _) = eof(remaining)?;
    Ok((remaining, (Watermark(transform_number(sign, watermark)))))
}

fn parse_elapsed_extended(s: &str) -> IResult<&str, ParserReturn, nom::error::Error<&str>> {
    // Same end-anchored discipline as the watermark parser: optional
    // step-counter prefix, optional `>`, the keyword, `tp`, optional `<`, and
    // nothing else on the line. `tp @ ts` is recognised only to be refused
    // with its reason; a tp beyond usize is no elapse line.
    let (remaining, _) = multispace0(s)?;
    let (remaining, _) = opt(digit1).parse(remaining)?;
    let (remaining, _) = opt(tag("'")).parse(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, _) = opt(tag(">")).parse(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, _) = tag_no_case("elapsed")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, tp) = digit1(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, ts) = opt(|s| {
        let (remaining, _) = tag("@")(s)?;
        let (remaining, _) = multispace0(remaining)?;
        let (remaining, ts) = digit1(remaining)?;
        let (remaining, _) = multispace0(remaining)?;
        Ok((remaining, ts))
    })
    .parse(remaining)?;
    let (remaining, _) = opt(tag("<")).parse(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, _) = eof(remaining)?;
    if ts.is_some() {
        return Ok((remaining, ParserReturn::Refused(ELAPSED_WITH_TIMESTAMP)));
    }
    match tp.parse() {
        Ok(tp) => Ok((remaining, ParserReturn::Elapsed(tp))),
        Err(_) => Err(nom::Err::Error(nom::error::Error::new(s, nom::error::ErrorKind::Digit))),
    }
}

fn parse_command_extended(s: &str) -> IResult<&str, ParserReturn, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    let (remaining, _) = opt(digit1).parse(remaining)?;
    let (remaining, _) = opt(tag("'")).parse(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, command) = take_until(",")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;

    //tp
    let (remaining, _) = char(',')(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, _) = tag("tp")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, _) = char('=')(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, tp) = digit1(remaining)?;
    let (remaining, _) = multispace0(remaining)?;

    //ts (optional)
    let (remaining, ts) = opt(|s| {
        let (remaining, _) = char(',')(s)?;
        let (remaining, _) = multispace0(remaining)?;
        let (remaining, _) = tag("ts")(remaining)?;
        let (remaining, _) = multispace0(remaining)?;
        let (remaining, _) = char('=')(remaining)?;
        let (remaining, _) = multispace0(remaining)?;
        let (remaining, ts) = digit1(remaining)?;
        let (remaining, _) = multispace0(remaining)?;
        Ok((remaining, ts))
    })
    .parse(remaining)?;
    let ts: Option<usize> = ts.map(|s| s.parse::<usize>().unwrap());

    let (remaining, has_args) = opt(char(',')).parse(remaining)?;

    if has_args.is_some() {
        //options
        let (remaining, _) = multispace0(remaining)?;
        let (remaining, args) = many0(arguments).parse(remaining)?;
        let (remaining, _) = multispace0(remaining)?;
        // P9: unconsumed trailing input means part of the record was not
        // understood; reject the record instead of silently truncating it
        // (a truncated record is a wrong-arity fact that never matches).
        if !remaining.is_empty() {
            return Err(nom::Err::Error(nom::error::Error::new(
                remaining,
                nom::error::ErrorKind::Eof,
            )));
        }
        let x = ParserReturn::Data(
            tp.parse::<usize>().unwrap(),
            ts,
            build_fact_args(command, args),
        );
        Ok((remaining, x))
    } else {
        if !remaining.is_empty() {
            return Err(nom::Err::Error(nom::error::Error::new(
                remaining,
                nom::error::ErrorKind::Eof,
            )));
        }
        let x = ParserReturn::Data(
            tp.parse::<usize>().unwrap(),
            ts,
            build_fact_args(command, vec![]),
        );
        Ok((remaining, x))
    }
}
fn transform_number(opt: Option<&str>, num: &str) -> i64 {
    num.parse::<i64>().unwrap() * (if opt.is_some() { -1 } else { 1 })
}

fn arguments(s: &str) -> IResult<&str, Arg, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    let (remaining, _) = opt(char(',')).parse(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    // P9: keys are alphanumeric plus `_` — with `alphanumeric0`, snake_case
    // keys stopped the key scan at `_` and silently truncated the record.
    let (remaining, _) = take_while(|c: char| c.is_alphanumeric() || c == '_')(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, _) = tag("=")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, args) = csv_value(remaining)?;
    Ok((remaining, Arg::Cst(args)))
}

/// P10: value parser for CSV record arguments. Unlike the tuple-value parsers
/// below (which must stop at `)` because they parse `(a,b,c)` result tuples),
/// a CSV value is terminated only by `,` or end of line — `)` is ordinary
/// content. A value that opens with a quote must be a well-formed quoted
/// string: an unterminated quote is a parse error for the whole record
/// instead of a Str value that silently keeps the quote character.
fn csv_value(s: &str) -> IResult<&str, Constant, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    if remaining.starts_with('\'') {
        csv_single_quotes(remaining)
    } else if remaining.starts_with('"') {
        csv_double_quotes(remaining)
    } else {
        alt((constant_number, csv_number, no_quotes)).parse(remaining)
    }
}

fn csv_single_quotes(s: &str) -> IResult<&str, Constant, nom::error::Error<&str>> {
    let (remaining, _) = tag("'")(s)?;
    // the closing quote is a `'` followed (after spaces) by `,` or end of line
    let mut end_idx = None;
    for (i, c) in remaining.char_indices() {
        if c == '\'' {
            let after = remaining[i + 1..].trim_start();
            if after.is_empty() || after.starts_with(',') {
                end_idx = Some(i);
                break;
            }
        }
    }
    let Some(end_idx) = end_idx else {
        return Err(nom::Err::Error(nom::error::Error::new(
            s,
            nom::error::ErrorKind::Tag,
        )));
    };
    let content = &remaining[..end_idx];
    let remaining = &remaining[end_idx + 1..];
    let (remaining, _) = multispace0(remaining)?;
    Ok((remaining, Str(content.to_string())))
}

fn csv_double_quotes(s: &str) -> IResult<&str, Constant, nom::error::Error<&str>> {
    let (remaining, _) = tag("\"")(s)?;
    // content is verbatim: no whitespace stripping inside the quotes
    let (remaining, content) = take_until("\"")(remaining)?;
    let (remaining, _) = tag("\"")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    Ok((remaining, Str(content.to_string())))
}

fn csv_number(s: &str) -> IResult<&str, Constant, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    let (remaining_after, n) = digit1(remaining)?;
    let (remaining_after, _) = multispace0(remaining_after)?;
    // CSV values are terminated by `,` or end of line only (`)` is content)
    if remaining_after.is_empty() || remaining_after.starts_with(',') {
        Ok((remaining_after, Int(n.parse::<i64>().unwrap())))
    } else {
        Err(nom::Err::Error(nom::error::Error::new(
            s,
            nom::error::ErrorKind::Digit,
        )))
    }
}

fn arg_cst(s: &str) -> IResult<&str, Constant, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    let (remaining, cst) = alt((number, string, unknown)).parse(remaining)?;
    Ok((remaining, cst))
}

fn arg(s: &str) -> IResult<&str, Arg, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    let (remaining, cst) = alt((number, string, unknown)).parse(remaining)?;
    Ok((remaining, Arg::Cst(cst)))
}

fn string(s: &str) -> IResult<&str, Constant, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    alt((single_quotes, double_quotes, no_quotes)).parse(remaining)
}

fn single_quotes(s: &str) -> IResult<&str, Constant, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    let (remaining, _) = tag("'")(remaining)?;

    let mut end_idx = 0;
    let mut found = false;
    for (i, c) in remaining.char_indices() {
        if c == '\'' {
            let after_quote = &remaining[i + 1..];
            let after_spaces = after_quote.trim_start();
            if after_spaces.is_empty() || after_spaces.starts_with(',') || after_spaces.starts_with(')') || after_spaces.starts_with('\n') {
                end_idx = i;
                found = true;
                break;
            }
        }
    }

    if !found {
        return Err(nom::Err::Error(nom::error::Error::new(s, nom::error::ErrorKind::Tag)));
    }

    let string_content = &remaining[..end_idx];
    let remaining = &remaining[end_idx..];

    let (remaining, _) = tag("'")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;

    Ok((remaining, Str(string_content.to_string())))
}

fn double_quotes(s: &str) -> IResult<&str, Constant, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    let (remaining, _) = tag("\"")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, s) = take_until("\"")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, _) = tag("\"")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    Ok((remaining, Str(s.to_string())))
}

fn no_quotes(s: &str) -> IResult<&str, Constant, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    let (remaining, s) = take_while(|c| c != ',')(remaining)?;
    let (remaining, _) = alt((tag(","), tag("\n"), tag(""))).parse(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    Ok((remaining, Str(s.to_string())))
}

fn unknown(s: &str) -> IResult<&str, Constant, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    let (remaining, _) = tag("[unknown]")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    Ok((remaining, Str("[unknown]".to_string())))
}

fn number(s: &str) -> IResult<&str, Constant, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    alt((constant_number, pure_float, pure_number)).parse(remaining)
}

/// MonPoly prints a float verdict with a decimal point only when it is not
/// integral ("1.5"); integral floats print bare ("4"), which is unrecoverable
/// here and is handled numerically by verify.rs's comparator instead.
/// Without this branch a float token fell through to `no_quotes`, which ate
/// the separator comma and made `tuples_cst` silently truncate the rest of
/// the line -- a whole-oracle degradation that reported as "spurious".
fn pure_float(s: &str) -> IResult<&str, Constant, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    let (rem, sign) = opt(tag("-")).parse(remaining)?;
    let (rem, int_part) = digit1(rem)?;
    let (rem, _) = tag(".")(rem)?;
    let (rem, frac) = digit0(rem)?;
    let (rem, _) = multispace0(rem)?;
    if !(rem.is_empty() || rem.starts_with(',') || rem.starts_with(')')) {
        return Err(nom::Err::Error(nom::error::Error::new(
            s,
            nom::error::ErrorKind::Digit,
        )));
    }
    let txt = format!(
        "{}{}.{}",
        sign.unwrap_or(""),
        int_part,
        if frac.is_empty() { "0" } else { frac }
    );
    let v: f64 = txt.parse().unwrap();
    Ok((rem, Flt(DecimalOrInf::Decimal(Decimal::new(v)))))
}

fn constant_number(s: &str) -> IResult<&str, Constant, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    let (remaining, _) = tag("Int(")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, n) = digit1(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, _) = tag(")")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    Ok((remaining, Int(n.parse::<i64>().unwrap())))
}

fn pure_number(s: &str) -> IResult<&str, Constant, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    // Negative integers were dropped by the same fall-through-and-truncate
    // cascade as floats: without the sign branch "-3" fell to
    // `no_quotes`, which ate the separator comma.
    let (remaining, sign) = opt(tag("-")).parse(remaining)?;
    let (remaining_after, n) = digit1(remaining)?;
    let (remaining_after, _) = multispace0(remaining_after)?;

    let is_term = remaining_after.is_empty()
        || remaining_after.starts_with(',')
        || remaining_after.starts_with(')');

    if is_term {
        let txt = format!("{}{}", sign.unwrap_or(""), n);
        Ok((remaining_after, Int(txt.parse::<i64>().unwrap())))
    } else {
        Err(nom::Err::Error(nom::error::Error::new(
            s,
            nom::error::ErrorKind::Digit,
        )))
    }
}

#[cfg(test)]
mod tests {
    use crate::parser::csv_parser::ParserReturn::{Data, Watermark};
    use crate::parser::csv_parser::{
        parse_result_cst, parse_watermark_extended, parser_extended, tuples_cst, ParserReturn,
    };
    use crate::parser::formula_syntax_tree::Arg::Cst;
    use crate::parser::formula_syntax_tree::Constant::{Flt, Int, Str};
    use crate::parser::formula_syntax_tree::{Decimal, DecimalOrInf};
    use crate::parser::formula_syntax_tree::Formula::*;

    #[test]
    fn test_parser_ext() {
        let t = parser_extended("A, tp=7, ts=7, x0=111613425, x1=2").unwrap();
        assert_eq!(
            Data(
                7,
                Some(7),
                Fact("A".to_string(), vec![(Cst(Int(111613425))), (Cst(Int(2)))])
            ),
            t.1
        );
        let t1 = parser_extended("11'B, tp=11, ts=11, x0=789708455, x1=1").unwrap();
        assert_eq!(
            Data(
                11,
                Some(11),
                Fact("B".to_string(), vec![(Cst(Int(789708455))), (Cst(Int(1)))])
            ),
            t1.1
        );
        let mut t2 = parser_extended("12'>WATERMARK 6<").unwrap();
        assert_eq!(Watermark(6), t2.1);
        t2 = parser_extended("12'>WATERMARK -6<").unwrap();
        assert_eq!(Watermark(-6), t2.1);
        t2 = parser_extended(">WATERMARK -6<").unwrap();
        assert_eq!(Watermark(-6), t2.1);
        t2 = parser_extended(">WATERMARk -6<").unwrap();
        assert_eq!(Watermark(-6), t2.1);
        let t3 = parser_extended("gsfdg343fsdfsdf").unwrap();
        println!(
            "Remainder: {}      ParserReturn: {}",
            t3.0.len(),
            match t3.1 {
                ParserReturn::Error(e) => {
                    e
                }
                _ => {
                    "".to_string()
                }
            }
        );
    }

    #[test]
    fn test_parser_ext1() {
        let t = parser_extended("A, tp=7, ts=7").unwrap();
        assert_eq!(Data(7, Some(7), Fact("A".to_string(), vec![])), t.1);
    }

    #[test]
    fn test_parser_internal_quotes() {
        let t = parser_extended(r#"A, tp=7, ts=7, x="wicco'o'bot""#).unwrap();
        assert_eq!(
            Data(
                7,
                Some(7),
                Fact("A".to_string(), vec![Cst(Str("wicco'o'bot".to_string()))])
            ),
            t.1
        );

        let t = parser_extended(r#"A, tp=7, ts=7, x="wic'co'o'bo''t""#).unwrap();
        assert_eq!(
            Data(
                7,
                Some(7),
                Fact(
                    "A".to_string(),
                    vec![Cst(Str("wic'co'o'bo''t".to_string()))]
                )
            ),
            t.1
        );
    }

    #[test]
    fn test_parser_internal_quotes1() {
        let t = parser_extended("A, tp=7, ts=7, x=\'wicco'o'bot\'").unwrap();
        assert_eq!(
            Data(
                7,
                Some(7),
                Fact("A".to_string(), vec![Cst(Str("wicco'o'bot".to_string()))])
            ),
            t.1
        );
    }

    #[test]
    fn snake_case_keys() {
        // P9: `_` is a legal key character; these records used to silently
        // collapse into truncated (here zero-argument) facts.
        let t = parser_extended("A, tp=0, ts=0, my_x=1, my_y=two").unwrap();
        assert_eq!(
            Data(
                0,
                Some(0),
                Fact(
                    "A".to_string(),
                    vec![Cst(Int(1)), Cst(Str("two".to_string()))]
                )
            ),
            t.1
        );
    }

    #[test]
    fn trailing_unconsumed_input_is_an_error() {
        // P9: a record with un-parseable leftovers is rejected, not truncated.
        let t = parser_extended("A, tp=0, ts=0 x0=5").unwrap();
        assert!(matches!(t.1, ParserReturn::Error(_)));
        let t = parser_extended("A, tp=0, ts=0, x0='a' junk").unwrap();
        assert!(matches!(t.1, ParserReturn::Error(_)));
    }

    #[test]
    fn unterminated_quote_is_an_error() {
        // P10: an opening quote without a closing quote is an error instead
        // of a Str value that keeps the quote character.
        let t = parser_extended("A, tp=0, ts=0, x0=\"abc").unwrap();
        assert!(matches!(t.1, ParserReturn::Error(_)));
        let t = parser_extended("A, tp=0, ts=0, x0='abc").unwrap();
        assert!(matches!(t.1, ParserReturn::Error(_)));
    }

    #[test]
    fn single_quote_value_with_parenthesis() {
        // P10: `')` inside a single-quoted value is content, not a terminator.
        let t = parser_extended("A, tp=0, ts=0, x0='a') b', x1=2").unwrap();
        assert_eq!(
            Data(
                0,
                Some(0),
                Fact(
                    "A".to_string(),
                    vec![Cst(Str("a') b".to_string())), Cst(Int(2))]
                )
            ),
            t.1
        );
    }

    #[test]
    fn double_quote_value_preserves_leading_whitespace() {
        // P10: the double-quote path used to strip whitespace after the
        // opening quote while the single-quote path preserved it.
        let t = parser_extended("A, tp=0, ts=0, x0=\" a\"").unwrap();
        assert_eq!(
            Data(
                0,
                Some(0),
                Fact("A".to_string(), vec![Cst(Str(" a".to_string()))])
            ),
            t.1
        );
    }

    #[test]
    fn signature_coercion() {
        // P8: a digit-only value in a STRING column is coerced back to Str.
        use crate::parser::csv_parser::apply_signature_to_fact;
        use crate::parser::signature_parser::SigType::STRING;
        let mut f = Fact(
            "A".to_string(),
            vec![Cst(Int(7)), Cst(Str("x".to_string()))],
        );
        apply_signature_to_fact(&mut f, &[("A".to_string(), vec![STRING, STRING])], 0).unwrap();
        assert_eq!(
            Fact(
                "A".to_string(),
                vec![Cst(Str("7".to_string())), Cst(Str("x".to_string()))]
            ),
            f
        );
    }

    #[test]
    fn signature_mismatch_is_rejected_not_panicked() {
        // Crash-robustness: a type-incompatible value returns Err (the caller
        // drops the record + warns) instead of aborting the monitor.
        use crate::parser::csv_parser::apply_signature_to_fact;
        use crate::parser::signature_parser::SigType::INT;
        let mut f = Fact("A".to_string(), vec![Cst(Str("abc".to_string()))]);
        let r = apply_signature_to_fact(&mut f, &[("A".to_string(), vec![INT])], 0);
        assert!(r.is_err(), "expected Err, got {r:?}");
        assert!(r.unwrap_err().contains("incompatible"));
    }

    #[test]
    fn signature_arity_mismatch_is_rejected_not_panicked() {
        use crate::parser::csv_parser::apply_signature_to_fact;
        use crate::parser::signature_parser::SigType::INT;
        let mut f = Fact("A".to_string(), vec![Cst(Int(1))]);
        let r = apply_signature_to_fact(&mut f, &[("A".to_string(), vec![INT, INT])], 0);
        assert!(r.is_err(), "expected Err, got {r:?}");
        assert!(r.unwrap_err().contains("argument"));
    }

    #[test]
    fn tuple_test() {
        let tmp = tuples_cst("(1,2,3)").unwrap().1;
        assert_eq!(vec![Int(1), (Int(2)), (Int(3))], tmp[0]);

        let tmp = tuples_cst("(10,20,30)").unwrap().1;
        assert_eq!(vec![(Int(10)), (Int(20)), (Int(30))], tmp[0]);
    }

    #[test]
    fn tuples_float_and_sign_test() {
        // Regression: floats fell through to `no_quotes`,
        // which ate the separator comma and made tuples_cst silently TRUNCATE
        // the rest of the line -- one float tuple deleted every tuple behind
        // it, degrading the whole oracle while still reporting timepoints.
        let tmp = tuples_cst("(1.5,1) (10,2)").unwrap().1;
        assert_eq!(2, tmp.len());
        assert_eq!(
            vec![Flt(DecimalOrInf::Decimal(Decimal::new(1.5))), Int(1)],
            tmp[0]
        );
        assert_eq!(vec![Int(10), Int(2)], tmp[1]);

        // positional variant: a float in tuple 2 must not delete tuple 1
        let tmp = tuples_cst("(4,2) (4.5,1)").unwrap().1;
        assert_eq!(2, tmp.len());

        // negative integers were dropped by the same cascade
        let tmp = tuples_cst("(-3,1)").unwrap().1;
        assert_eq!(vec![Int(-3), Int(1)], tmp[0]);
    }

    #[test]
    fn tuples_test() {
        let tmp = tuples_cst("(1,2,3) (10,20,30)").unwrap().1;
        assert_eq!(
            vec![
                vec![(Int(1)), (Int(2)), (Int(3))],
                vec![(Int(10)), (Int(20)), (Int(30))]
            ],
            tmp
        );

        let tmp = tuples_cst("(4,626199108,3) (8,177376714,1)").unwrap().1;
        assert_eq!(
            vec![
                vec![(Int(4)), (Int(626199108)), (Int(3))],
                vec![(Int(8)), (Int(177376714)), (Int(1))]
            ],
            tmp
        );
    }

    #[test]
    fn parse_result_test() {
        let tmp = parse_result_cst("@1 (time point 1): (4,626199108,3) (8,177376714,1)")
            .unwrap()
            .1;
        assert_eq!(tmp.0, 1);
        assert_eq!(tmp.1, 1);
        assert_eq!(
            vec![
                vec![(Int(4)), (Int(626199108)), (Int(3))],
                vec![(Int(8)), (Int(177376714)), (Int(1))]
            ],
            tmp.2
        );
    }

    #[test]
    fn parse_result_test1() {
        let tmp = parse_result_cst(
            "@1 (time point 1): (Int(4),Int(626199108),Int(3)) (Int(8),Int(177376714),Int(1))",
        )
        .unwrap()
        .1;
        assert_eq!(tmp.0, 1);
        assert_eq!(tmp.1, 1);
        assert_eq!(
            vec![
                vec![(Int(4)), (Int(626199108)), (Int(3))],
                vec![(Int(8)), (Int(177376714)), (Int(1))]
            ],
            tmp.2
        );
    }

    // Bug 9 (deferred follow-up): tuples_cst stops at the first tuple it cannot
    // parse and returned the rest as an ignored remainder, so a malformed/
    // truncated ORACLE line silently dropped its tail -- a degraded oracle that
    // can mask a real divergence as a false PASS. parse_result_cst now rejects
    // any unparsed tail.
    #[test]
    fn parse_result_cst_rejects_truncated_verdict_line() {
        // trailing garbage after a valid tuple -> whole line fails (was: Ok with
        // the partial [(1,2)] and the tail silently dropped)
        assert!(parse_result_cst("@5 (time point 3): (1,2) garbage").is_err());
        // a malformed second tuple -> also fails
        assert!(parse_result_cst("@5 (time point 3): (1,2) (3,").is_err());
    }

    // End-to-end: the oracle reader must drop a truncated verdict line WHOLE
    // (pre-fix it kept the partial prefix, silently degrading the oracle), while
    // keeping the well-formed lines and quietly skipping non-verdict lines.
    #[test]
    fn parse_verimon_results_drops_truncated_line_whole() {
        use std::io::Write;
        let mut p = std::env::temp_dir();
        p.push(format!("tlm_bug9_{}.txt", std::process::id()));
        {
            let mut f = std::fs::File::create(&p).unwrap();
            writeln!(f, "@0 (time point 0): (1,2) (3,4)").unwrap(); // good: 2 tuples
            writeln!(f, "@2 (time point 1): (5,6) garbage").unwrap(); // truncated -> dropped whole
            writeln!(f, "@4 (time point 2): (7,8)").unwrap(); // good after the bad one
            writeln!(f, "MonPoly header, not a verdict").unwrap(); // non-@ -> skipped quietly
        }
        let res = crate::parser::csv_parser::parse_verimon_results(
            p.to_string_lossy().to_string(),
            (false, 0),
        );
        let _ = std::fs::remove_file(&p);
        assert_eq!(res.get(&0).map(|v| v.len()), Some(2));
        assert_eq!(
            res.get(&1),
            None,
            "truncated line must be dropped whole, not partially kept"
        );
        assert_eq!(res.get(&2).map(|v| v.len()), Some(1));
    }

    #[test]
    fn parse_result_cst_accepts_wellformed_and_true() {
        // well-formed multi-tuple line parses fully, empty remainder
        let (rem, (tp, ts, v)) = parse_result_cst("@4 (time point 2): (1,2) (3,4)").unwrap();
        assert_eq!((tp, ts), (2, 4));
        assert_eq!(v.len(), 2);
        assert!(rem.is_empty(), "remainder must be fully consumed, got {rem:?}");
        // propositional "true" still parses (tuples_cst now consumes the token)
        let (rem, (tp, _, v)) = parse_result_cst("@7 (time point 5): true").unwrap();
        assert_eq!(tp, 5);
        assert_eq!(v, vec![vec![]]);
        assert!(rem.is_empty());
    }

    #[test]
    fn t() {
        let input = "insert, tp = 942110, ts = 1283007599, u = triggers, db = db3, p = [unknown], d = [unknown]";
        let (t, res) = parser_extended(input).unwrap();
        println!("t {:?}\nRes: {:?}", t, res);
    }

    #[test]
    fn water() {
        let mut tmp = parse_watermark_extended("12'>WATERMARK 6<").unwrap();
        assert_eq!(tmp.1, Watermark(6));

        tmp = parse_watermark_extended("12'>WATERMARK -1<").unwrap();
        assert_eq!(tmp.1, Watermark(-1));

        let mut tmp1 = parse_watermark_extended(">WATERMARK 12<").unwrap();
        assert_eq!(tmp1.1, Watermark(12));

        tmp1 = parse_watermark_extended(">WATErMARK 100<").unwrap();
        assert_eq!(tmp1.1, Watermark(100));

        // Originally pinned the loose behavior (arbitrary junk before the
        // keyword parsed as a watermark) — superseded: a
        // watermark line must BE a watermark line, because watermarks drive
        // capability downgrades and state GC. Junk-prefixed and
        // junk-suffixed shapes now fall through to ParserReturn::Error.
        assert!(parse_watermark_extended("dasdfafagfsfdsad>WATErMARK 100<").is_err());
        assert!(parse_watermark_extended(">WATERMARK 100< trailing junk").is_err());
        // Malformed data line mentioning the keyword must NOT become a
        // watermark (pre-fix it silently did, mis-advancing finality).
        let wrapped = crate::parser::csv_parser::parser_extended_wrapper("A tp=1 ts=2 watermark 7");
        assert!(matches!(wrapped, ParserReturn::Error(_)));
    }

    #[test]
    fn correct_quoute_less_string_parsing() {
        //  ==> Data(0, Some(16069), Fact("ds_consent", [Cst(Int(14))]))
        let input = "ds_consent, tp=0, ts=16069, x0=14a-027, x1=APPL";
        let (t, res) = parser_extended(input).unwrap();
        assert_eq!(
            res,
            ParserReturn::Data(
                0,
                Some(16069),
                Fact(
                    "ds_consent".to_string(),
                    vec![
                        Cst(Str("14a-027".to_string())),
                        Cst(Str("APPL".to_string()))
                    ]
                )
            )
        );
        println!("t {:?}\nRes: {:?}", t, res);
    }

    #[test]
    fn misplaced_quotes() {
        let input = "A, tp=0, ts=0, x0=\'x\'";
        let (t, res) = parser_extended(input).unwrap();
        println!("t {:?}\nRes: {:?}", t, res);
        assert_eq!(
            res,
            ParserReturn::Data(
                0,
                Some(0),
                Fact(
                    "A".to_string(),
                    vec![
                        Cst(Str("x".to_string())),
                    ]
                )
            )
        );
    }

    #[test]
    fn misplaced_quotes1() {
        let input = "A, tp=0, ts=0, user=\"Well, Well, Bot!\", bot=True";
        let (t, res) = parser_extended(input).unwrap();
        println!("t {:?}\nRes: {:?}", t, res);
        assert_eq!(
            res,
            ParserReturn::Data(
                0,
                Some(0),
                Fact(
                    "A".to_string(),
                    vec![
                        Cst(Str("Well, Well, Bot!".to_string())),
                        Cst(Str("True".to_string()))
                    ]
                )
            )
        );
    }

    #[test]
    fn misplaced_quotes2() {
        let input = "A, tp=0, ts=0, user=\'Well, Well, Bot!\', bot=True";
        let (t, res) = parser_extended(input).unwrap();
        println!("t {:?}\nRes: {:?}", t, res);
        assert_eq!(
            res,
            ParserReturn::Data(
                0,
                Some(0),
                Fact(
                    "A".to_string(),
                    vec![
                        Cst(Str("Well, Well, Bot!".to_string())),
                        Cst(Str("True".to_string()))
                    ]
                )
            )
        );
    }
}

#[cfg(test)]
mod elapsed_tests {
    use super::{parser_extended_wrapper, ParserReturn, ELAPSED_WITH_TIMESTAMP};

    /// `>ELAPSED tp<` settles one time point and carries nothing else; the
    /// spelling with a timestamp is refused with its reason, and anything
    /// else after the tp is no elapse line.
    #[test]
    fn an_elapse_names_one_time_point_and_no_timestamp() {
        for (line, tp) in [(">ELAPSED 4<", 4), ("elapsed 0", 0), ("12'>Elapsed  7 <", 7), (" >ELAPSED 18446744073709551615<", usize::MAX)] {
            assert_eq!(parser_extended_wrapper(line), ParserReturn::Elapsed(tp), "`{line}`");
        }
        for line in [">ELAPSED 4 @ 9<", "elapsed 4@9", "3'>ELAPSED 0 @ 0<"] {
            assert_eq!(parser_extended_wrapper(line), ParserReturn::Refused(ELAPSED_WITH_TIMESTAMP), "`{line}`");
        }
        for line in [">ELAPSED<", ">ELAPSED 4 @<", ">ELAPSED 4 @ x<", ">ELAPSED 4 5<", ">ELAPSED 18446744073709551616<"] {
            assert!(matches!(parser_extended_wrapper(line), ParserReturn::Error(_)), "`{line}`");
        }
    }

    /// Reading a log file stops at the first refused line and names it; the
    /// same file in the new spelling reads.
    #[test]
    fn a_log_file_stops_at_the_old_spelling() {
        let path = std::env::temp_dir().join(format!("elapsed_old_spelling_{}.csv", std::process::id()));
        std::fs::write(&path, "A, tp=0, ts=0, x0=1\n>ELAPSED 0 @ 0<\nA, tp=1, ts=1, x0=2\n").unwrap();
        let got = super::parse_file_to_segments(path.clone());
        std::fs::write(&path, "A, tp=0, ts=0, x0=1\n>ELAPSED 0<\nA, tp=1, ts=1, x0=2\n").unwrap();
        let new = super::parse_file_to_segments(path.clone());
        std::fs::remove_file(&path).unwrap();
        assert_eq!(got.err(), Some(format!("log line 2: `>ELAPSED 0 @ 0<`: {ELAPSED_WITH_TIMESTAMP}")));
        assert_eq!(new.map(|segments| segments.len()), Ok(2));
    }
}

#[cfg(test)]
mod scan_tp_ts_tests {
    use super::{parser_extended_wrapper, scan_tp_ts, ParserReturn};

    /// The scanner must report exactly the tp/ts the full parser reports for
    /// every line the full parser accepts, and nothing for lines it rejects at
    /// the prefix (watermarks, elapses, blanks, garbage).
    #[test]
    fn scanner_agrees_with_full_parser() {
        let lines = [
            "C, tp=0, ts=0, x0=373321178, x1=1000005",
            "B, tp=12, ts=15, x0=2, x1=559514290",
            "select, tp = 859615, ts = 1282813808, u = user2, db = db3, p = [unknown], d = [unknown]",
            "  A , tp = 7 , ts = 9 , x = 1",
            "12' P, tp=3, ts=4, x0=1",
            "P, tp=5, x0=1",
            ">WATERMARK 4<",
            ">ELAPSED 4<",
            ">ELAPSED 4 @ 9<",
            "",
            "garbage line",
            "tp, tp=8, ts=9, y=2",
        ];
        for line in lines {
            let full = match parser_extended_wrapper(line) {
                ParserReturn::Data(tp, ts, _) => Some((tp, ts)),
                _ => None,
            };
            assert_eq!(scan_tp_ts(line), full, "line `{line}`");
        }
    }
}
