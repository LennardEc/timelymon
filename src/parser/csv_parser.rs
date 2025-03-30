use nom::{IResult};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::{BufRead, BufReader};
use std::path::PathBuf;

use crate::parser::formula_syntax_tree::{Formula, Constant, Arg, build_fact_args};
use std::fs::File;
use nom::branch::alt;
use nom::bytes::complete::{tag, tag_no_case, take_until, take_while};
use nom::character::complete::{alphanumeric0, char, digit1, multispace0};
use nom::combinator::opt;
use nom::multi::{many0, separated_list0};

use crate::parser::csv_parser::ParserReturn::Watermark;
use crate::parser::csv_parser::Segment::{Epoch, Seg};
use crate::parser::formula_syntax_tree::Constant::{Int, Str};

pub enum Segment {
    Epoch(i64),
    Seg(usize, usize, Vec<Formula>)
}

pub fn parse_file_to_strings(path: PathBuf) -> Vec<String> {
    let mut result : Vec<String> = Vec::with_capacity(1000);

    if let Ok(f) = File::open(path.clone()) {
        for line in BufReader::new(&f).lines() {
            let l = line.unwrap().clone();
            match parser_extended_wrapper(l.clone()) {
                ParserReturn::Data(_, _, _) => { result.push(l) }
                _ => {}
            }
        }
    }
    result
}

pub fn parse_file_to_segments(path: PathBuf) -> Vec<Segment> {
    let mut result : Vec<Segment> = Vec::with_capacity(1000);
    let mut current_is_set = false;
    let mut current_tp = 0;
    let mut current_ts = 0;
    let mut last_is_wm = false;

    if let Ok(f) = File::open(path.clone()) {
        let mut current_segment = Vec::with_capacity(1000);
        for line in BufReader::new(&f).lines() {
            let l = line.unwrap().clone();
            match parser_extended_wrapper(l.clone()) {
                ParserReturn::Data(tp, ts, val) => {
                    if current_is_set {
                        if tp == current_tp {
                            current_segment.push(val)
                        } else {
                            if !current_segment.is_empty() {
                                result.push(Seg(current_tp, current_ts, current_segment.clone()));
                                current_segment.clear();
                            }
                            current_tp = tp;
                            current_ts = ts;
                            current_segment.push( val)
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
                    result.push(Seg(current_tp, current_ts, current_segment.clone()));
                    result.push(Epoch(wm));
                    current_segment.clear();
                    last_is_wm = true;
                }
                _ => {}
            }
        }

        if !last_is_wm {
            result.push(Seg(current_tp, current_ts, current_segment));
        }
    }
    result
}

pub fn parse_file_to_line_segments(path: PathBuf) -> Vec<Vec<String>> {
    let mut result : Vec<Vec<String>> = Vec::with_capacity(100);
    let mut current_is_set = false;
    let mut current_tp = 0;
    let mut current_ts = 0;
    let mut last_is_wm = false;

    if let Ok(f) = File::open(path.clone()) {
        let mut current_segment = Vec::with_capacity(100);
        for line in BufReader::new(&f).lines() {
            let l = line.unwrap().clone();
            match parser_extended_wrapper(l.clone()) {
                ParserReturn::Data(tp, ts, _) => {
                    if current_is_set {
                        if tp == current_tp {
                            current_segment.push(l)
                        } else {
                            if !current_segment.is_empty() {
                                result.push(current_segment.clone());
                                current_segment.clear();
                            }
                            current_tp = tp;
                            current_ts = ts;
                            current_segment.push( l)
                        }
                    } else {
                        current_tp = tp;
                        current_ts = ts;
                        current_is_set = true;
                        current_segment.push(l)
                    }
                    last_is_wm = false;
                }
                _ => {}
            }
        }

        if !last_is_wm {
            result.push(current_segment);
        }
    }
    result
}

pub fn parser_extended_wrapper(line: String) -> ParserReturn {
    let mut res = ParserReturn::Error("".to_string());

    match parser_extended(&line) {
        Ok((_, p)) => {res = p}
        _ => {}
    }

    return res;
}

pub fn parse_csv_file_to_btree(path: PathBuf) -> BTreeMap<(usize, usize), Vec<String>> {
    let mut result: BTreeMap<(usize, usize), Vec<String>> = BTreeMap::new();
    match File::open(path.clone()) {
        Ok(f) => {
            let file = BufReader::new(&f);
            for line in file.lines() {
                let l = line.unwrap();
                match parse_command_extended(&l) {
                    Ok((_, res)) => {
                        match res {
                            ParserReturn::Data(tp, ts, f) => {
                                result
                                    .entry((tp.clone(), ts.clone()))
                                    .or_default()
                                    .push(f.to_string());
                            }
                            _ => {}
                        }
                    }
                    Err(_) => {}
                }
            }
        }
        Err(e) => {println!("Error: {}", e)}
    }
    result
}

pub fn parse_delay_csv_file_to_vec(path: String) -> (usize, Vec<(usize, usize, Vec<String>)>) {
    let mut result: Vec<(usize, usize, String)> = Vec::new();
    let mut tps: HashSet<usize> = HashSet::new();
    if let Ok(f) = File::open(path.clone()) {
        let file = BufReader::new(&f);
        for line in file.lines() {
            let l = line.unwrap();
            match parse_command_extended(&l) {
                Ok((_, res)) => {
                    match res {
                        ParserReturn::Data(tp, ts, f) => {
                            result.push((tp.clone(), ts.clone(), f.to_string()));
                            tps.insert(tp);
                        }
                        _ => {}
                    }
                }
                Err(_) => {}
            }
        }
    }

    // group as much as possible to use give iterator
    // aggregate all connected elements
    let mut agg_res: Vec<(usize, usize, Vec<String>)> = Vec::new();
    let mut tmp_res = Vec::new();

    for i in 0..(result.len() - 2) {
        let (tp, ts, res) = result[i].clone();
        let curr = result[i].0;
        let next = result[i + 1].0;

        if curr != next {
            // end of segment
            tmp_res.push(res);
            agg_res.push((tp, ts, tmp_res.clone()));
            tmp_res.clear();
        } else {
            // inside segment
            tmp_res.push(res);
        }
    }

    let ind = result.len() - 1;
    tmp_res.push(result[ind].2.clone());
    agg_res.push((result[ind].0, result[ind].1, tmp_res.clone()));

    (tps.len(), agg_res)
}

pub fn parse_verimon_results(path: String, (flag, max_ts) : (bool, usize)) -> HashMap<usize, Vec<Vec<Constant>>> {
    let mut result: HashMap<usize, Vec<Vec<Constant>>> = HashMap::new();
    if let Ok(f) = File::open(path) {
        let file = BufReader::new(&f);
        for line in file.lines() {
            let l = line.unwrap();
            match parse_result_cst(&l) {
                Ok((_a, (tp, ts, mut vec))) => {
                    //println!("tp {} and ts {} length {}", tp.clone(), ts.clone(), vec.len());

                    if flag {
                        if ts != max_ts {
                            result.entry(tp.clone()).or_default().append(&mut vec);
                        }
                    } else {
                        result.entry(tp.clone()).or_default().append(&mut vec);
                    }
                }
                _ => { }
            }
        }
    }

    result
}

pub fn parse_timelymon_results(path: String) -> HashMap<usize, Vec<Vec<Constant>>> {
    let mut result: HashMap<usize, Vec<Vec<Constant>>> = HashMap::new();
    if let Ok(f) = File::open(path) {
        let file = BufReader::new(&f);
        for line in file.lines() {
            let l = line.unwrap();
            match parse_timely_result(&l) {
                Ok((_a, (tp, mut vec))) => {
                    //println!("tp {} and ts {} length {}", tp.clone(), ts.clone(), vec.len());
                    result
                        .entry(tp.clone())
                        .or_default()
                        .append(&mut vec);
                }
                _ => {
                    //println!("-------------------- error  while parsing timelymon result file ------------------")
                }
            }
        }
    }

    result
}

pub fn parse_gen_fma_wrapper(input: String) -> (String, String) {
    match parse_gen_fma(&input) {
        Ok((_, (sig, mft))) => {
            (sig, mft)
        }
        _ => ("".to_string(), "".to_string())
    }
}

fn parse_gen_fma(s: &str) -> IResult<&str, (String, String), nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    let (remaining, _) = take_until("SIGNATURE:")(remaining)?;
    let (remaining, _) = tag("SIGNATURE:")(remaining)?;
    let (remaining, sig) = take_until("MFOTL FORMULA:")(remaining)?;
    let (remaining, _) = tag("MFOTL FORMULA:")(remaining)?;
    let (remaining, formula) = take_while(|_| true)(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    Ok((remaining, (sig.to_string(), formula.to_string())))
}

fn parse_result_cst(s: &str) -> IResult<&str, (usize, usize, Vec<Vec<Constant>>), nom::error::Error<&str>> {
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
    Ok((remaining, (tp.parse::<usize>().unwrap(), ts.parse::<usize>().unwrap(), vecs)))
}

/*fn parse_result(s: &str) -> IResult<&str, (usize, usize, Vec<Vec<Arg>>), nom::error::Error<&str>> {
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
    let (remaining, vecs) = tuples(remaining)?;
    Ok((remaining, (tp.parse::<usize>().unwrap(), ts.parse::<usize>().unwrap(), vecs)))
}*/

pub fn parse_nested_result(s: &str) -> IResult<&str, (usize, usize, Vec<Vec<Vec<Arg>>>), nom::error::Error<&str>> {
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
    let (remaining, vecs) = separated_list0(tag(","), tuples)(remaining)?;
    let (remaining, _) = tag(")")(remaining)?;
    Ok((remaining, (tp.parse::<usize>().unwrap(), ts.parse::<usize>().unwrap(), vecs)))
}

fn parse_timely_result(s: &str) -> IResult<&str, (usize, Vec<Vec<Constant>>), nom::error::Error<&str>> {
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
    Ok((remaining, (tp.parse::<usize>().unwrap(), vecs)))
}

fn tuples_cst(input: &str) -> IResult<&str, Vec<Vec<Constant>>> {
    let mut res = Vec::with_capacity(2);
    let mut str = input;
    // repeat calling tuple
    loop {
        match ntuple_cst(str) {
            Ok((st, r)) => {
                res.push(r);
                str = st;
            }
            _ => break,
        }
    }

    return Ok((str, res));
}

fn tuples(input: &str) -> IResult<&str, Vec<Vec<Arg>>> {
    let mut res = Vec::with_capacity(2);
    let mut str = input;
    // repeat calling tuple
    loop {
        match ntuple(str) {
            Ok((st, r)) => {
                res.push(r);
                str = st;
            }
            _ => break,
        }
    }

    return Ok((str, res));
}

pub fn ntuple_cst(s: &str) -> IResult<&str, Vec<Constant>, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    let (remaining, _) = tag("(")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, args) = separated_list0(tag(","), arg_cst)(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, _) = tag(")")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    Ok((remaining, args))
}

pub fn ntuple(s: &str) -> IResult<&str, Vec<Arg>, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    let (remaining, _) = tag("(")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, args) = separated_list0(tag(","), arg)(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, _) = tag(")")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    Ok((remaining, args))
}

#[derive(PartialEq, Debug)]
pub enum ParserReturn {
    Data(usize, usize, Formula),
    Watermark(i64),
    Error(String)
}

fn parser_extended(s: &str) -> IResult<&str, ParserReturn, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    alt((parse_command_extended, parse_watermark_extended, error_extended))(remaining)
}


fn error_extended(input: &str) -> IResult<&str, ParserReturn, nom::error::Error<&str>> {
    let err = format!("Unable to parse: {}", input);
    return Ok(("", ParserReturn::Error(err)));
}

fn parse_watermark_extended(s: &str) -> IResult<&str, ParserReturn, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    let (remaining, _) = opt(take_until("W"))(remaining)?;
    let (remaining, _) = opt(take_until("w"))(remaining)?;
    let (remaining, _) = tag_no_case("watermark")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, sign) = opt(tag("-"))(remaining)?;
    let (remaining, watermark) = digit1(remaining)?;
    let (remaining, _) = opt(tag("<"))(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    Ok((remaining, (Watermark(transform_number(sign, watermark)))))
}

fn parse_command_extended(s: &str) -> IResult<&str, ParserReturn, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    let (remaining, _) = opt(digit1)(remaining)?;
    let (remaining, _) = opt(tag("'"))(remaining)?;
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

    //ts
    let (remaining, _) = char(',')(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, _) = tag("ts")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, _) = char('=')(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, ts) = digit1(remaining)?;
    let (remaining, _) = multispace0(remaining)?;

    let (remaining, has_args) = opt(char(','))(remaining)?;

    if has_args.is_some() {
        //options
        let (remaining, _) = multispace0(remaining)?;
        let (remaining, args) = many0(arguments)(remaining)?;
        let (remaining, _) = multispace0(remaining)?;
        let x = ParserReturn::Data(tp.parse::<usize>().unwrap(), ts.parse::<usize>().unwrap(), build_fact_args(command, args));
        Ok((remaining, x))
    } else {
        let x = ParserReturn::Data(tp.parse::<usize>().unwrap(), ts.parse::<usize>().unwrap(), build_fact_args(command, vec![]));
        Ok((remaining, x))
    }
}
fn transform_number(opt: Option<&str>, num: &str) -> i64 {
    let mut n = num.parse::<i64>().unwrap();
    match opt {
        None => {}
        Some(_t) => {n = n * -1}
    }

    return n.clone();
}

fn arguments(s: &str) -> IResult<&str, Arg, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    let (remaining, _) = opt(char(','))(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, _) = alphanumeric0(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, _) = tag("=")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, args) = alt((number, string, unknown))(remaining)?;
    Ok((remaining, Arg::Cst(args)))
}

fn arg_cst(s: &str) -> IResult<&str, Constant, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    let (remaining, cst) = alt((number, string, unknown))(remaining)?;
    Ok((remaining, cst))
}

fn arg(s: &str) -> IResult<&str, Arg, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    let (remaining, cst) = alt((number, string, unknown))(remaining)?;
    Ok((remaining, Arg::Cst(cst)))
}

fn string(s: &str) -> IResult<&str, Constant, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    // todo rework: one parser that parses everyting between "=" until a " or ' or eol, no matter the number of " or ' in between
    alt((single_quotes, double_quotes, no_quotes))(remaining)
}

fn single_quotes(s: &str) -> IResult<&str, Constant, nom::error::Error<&str>> {
    //println!("single qoutes");
    let (remaining, _) = multispace0(s)?;
    let (remaining, _) = tag("'")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, s) = take_until("'")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, _) = tag("'")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    Ok((remaining, Str(s.to_string())))
}

fn double_quotes(s: &str) -> IResult<&str, Constant, nom::error::Error<&str>> {
    //println!("double qoutes");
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
    //println!("no qoutes");
    let (remaining, _) = multispace0(s)?;
    let (remaining, s) = alphanumeric0(remaining)?;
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
    alt((constant_number, pure_number))(remaining)
}

fn constant_number(s: &str) -> IResult<&str, Constant, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    let (remaining, _) = tag("Int(")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, n) = digit1(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, _) = tag(")")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    Ok((remaining, Int(n.parse::<i32>().unwrap())))
}

fn pure_number(s: &str) -> IResult<&str, Constant, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    let (remaining, n) = digit1(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    Ok((remaining, Int(n.parse::< i32> ().unwrap())))
}

#[cfg(test)]
mod tests {
    use crate::parser::csv_parser::{parse_watermark_extended, parser_extended, ParserReturn, tuples_cst, parse_result_cst};
    use crate::parser::csv_parser::ParserReturn::{Data, Watermark};
    use crate::parser::formula_syntax_tree::Arg::Cst;
    use crate::parser::formula_syntax_tree::Constant::{Int, Str};
    use crate::parser::formula_syntax_tree::Formula::*;

    #[test]
    fn test_parser_ext() {
        let t = parser_extended("A, tp=7, ts=7, x0=111613425, x1=2").unwrap();
        assert_eq!(Data(7,7, Fact("A".to_string(), vec![(Cst(Int(111613425))), (Cst(Int(2)))])), t.1);
        let t1 = parser_extended("11'B, tp=11, ts=11, x0=789708455, x1=1").unwrap();
        assert_eq!(Data(11,11, Fact("B".to_string(), vec![(Cst(Int(789708455))), (Cst(Int(1)))])), t1.1);
        let mut t2 = parser_extended("12'>WATERMARK 6<").unwrap();
        assert_eq!(Watermark(6), t2.1);
        t2 = parser_extended("12'>WATERMARK -6<").unwrap();
        assert_eq!(Watermark(-6), t2.1);
        t2 = parser_extended(">WATERMARK -6<").unwrap();
        assert_eq!(Watermark(-6), t2.1);
        t2 = parser_extended(">WATERMARk -6<").unwrap();
        assert_eq!(Watermark(-6), t2.1);
        let t3 = parser_extended("gsfdg343fsdfsdf").unwrap();
        println!("Remainder: {}      ParserReturn: {}", t3.0.len(), match t3.1 {
            ParserReturn::Error(e) => {e},
            _ => {"".to_string()}
        });
    }

    #[test]
    fn test_parser_ext1() {
        let t = parser_extended("A, tp=7, ts=7").unwrap();
        assert_eq!(Data(7, 7, Fact("A".to_string(), vec![])), t.1);
    }

    #[test]
    fn test_parser_internal_quotes() {
        let t = parser_extended("A, tp=7, ts=7, x=\"wicco'o'bot\"").unwrap();
        assert_eq!(Data(7, 7, Fact("A".to_string(), vec![Cst(Str("wicco'o'bot".to_string()))])), t.1);

        let t = parser_extended("A, tp=7, ts=7, x=\"wic'co'o'bo''t\"").unwrap();
        assert_eq!(Data(7, 7, Fact("A".to_string(), vec![Cst(Str("wic'co'o'bo''t".to_string()))])), t.1);

    }

    #[test]
    fn test_parser_internal_quotes1() {
        let t = parser_extended("A, tp=7, ts=7, x=\'wicco'o'bot\'").unwrap();
        assert_eq!(Data(7, 7, Fact("A".to_string(), vec![Cst(Str("wicco'o'bot".to_string()))])), t.1);
    }

    #[test]
    fn tuple_test() {
        let tmp = tuples_cst("(1,2,3)").unwrap().1;
        assert_eq!(vec![Int(1), (Int(2)), (Int(3))], tmp[0]);

        let tmp = tuples_cst("(10,20,30)").unwrap().1;
        assert_eq!(vec![(Int(10)), (Int(20)), (Int(30))], tmp[0]);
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
        let tmp = parse_result_cst("@1 (time point 1): (Int(4),Int(626199108),Int(3)) (Int(8),Int(177376714),Int(1))")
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
    fn t() {
        let input = "insert, tp = 942110, ts = 1283007599, u = triggers, db = db3, p = 9, d = 154107803";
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

        tmp1 = parse_watermark_extended("dasdfafagfsfdsad>WATErMARK 100<").unwrap();
        assert_eq!(tmp1.1, Watermark(100));
    }
}
