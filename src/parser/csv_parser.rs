use nom::{IResult, Parser};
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
    Seg(usize, Option<usize>, Vec<Formula>)
}

pub fn parse_file_to_strings(path: PathBuf) -> Vec<String> {
    if let Ok(f) = File::open(&path) {
        BufReader::new(&f).lines().into_iter()
            .map(|ok_l| ok_l.unwrap())
            .filter(|l| parser_extended_wrapper(l).is_data()).collect()
    } else { vec![] }
}

pub fn parse_file_to_strings_formula(path: PathBuf) -> Vec<(String, Formula)> {
    if let Ok(f) = File::open(&path) {
        BufReader::new(&f).lines().into_iter()
            .map(|line| {
                let l = line.unwrap(); let pr = parser_extended_wrapper(&l);  (l, pr)
            })
            .filter_map(|(line, pr)| {
                if pr.is_data() { Some((line, pr.get_data_formula())) } else { None }
            }).collect()
    } else { vec![] }
}

pub fn parse_file_to_segments(path: PathBuf) -> Vec<Segment> {
    let mut result : Vec<Segment> = Vec::with_capacity(1000);
    let mut current_is_set = false;
    let mut current_tp = 0;
    let mut current_ts: Option<usize> = None;
    let mut last_is_wm = false;

    if let Ok(f) = File::open(path) {
        let mut current_segment = Vec::with_capacity(1000);
        for line in BufReader::new(&f).lines() {
            let l = line.unwrap();
            match parser_extended_wrapper(&l) {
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
    let mut last_is_wm = false;

    if let Ok(f) = File::open(path) {
        let mut current_segment = Vec::with_capacity(100);
        for line in BufReader::new(&f).lines() {
            let l = line.unwrap();
            if let ParserReturn::Data(tp, _, _) = parser_extended_wrapper(&l) {
                if current_is_set {
                    if tp == current_tp {
                        current_segment.push(l)
                    } else {
                        if !current_segment.is_empty() {
                            result.push(current_segment.clone());
                            current_segment.clear();
                        }
                        current_tp = tp;
                        current_segment.push( l)
                    }
                } else {
                    current_tp = tp;
                    current_is_set = true;
                    current_segment.push(l)
                }
                last_is_wm = false;
            }
        }

        if !last_is_wm {
            result.push(current_segment);
        }
    }
    result
}

pub fn parser_extended_wrapper(line: &String) -> ParserReturn {
    if let Ok((_, p)) = parser_extended(line) { p } else { ParserReturn::Error("".to_string()) }
}

pub fn parse_csv_file_to_btree(path: PathBuf) -> BTreeMap<(usize, Option<usize>), Vec<String>> {
    let mut result: BTreeMap<(usize, Option<usize>), Vec<String>> = BTreeMap::new();
    match File::open(path.clone()) {
        Ok(f) => {
            for line in BufReader::new(&f).lines() {
                if let Ok((_, ParserReturn::Data(tp, ts, f))) = parse_command_extended(&line.unwrap()) {
                    result
                        .entry((tp, ts))
                        .or_default()
                        .push(f.to_string());
                }
            }
        }
        Err(e) => {println!("Error: {}", e)}
    }
    result
}

pub fn parse_delay_csv_file_to_vec(path: String) -> (usize, Vec<(usize, Option<usize>, Vec<String>)>) {
    let mut result: Vec<(usize, Option<usize>, String)> = Vec::new();
    let mut tps: HashSet<usize> = HashSet::new();
    if let Ok(f) = File::open(path.clone()) {
        for line in BufReader::new(&f).lines() {
            if let Ok((_, ParserReturn::Data(tp, ts, f))) = parse_command_extended(&line.unwrap()) {
                result.push((tp, ts, f.to_string()));
                tps.insert(tp);
            }
        }
    }

    // group as much as possible to use give iterator
    // aggregate all connected elements
    let mut agg_res: Vec<(usize, Option<usize>, Vec<String>)> = Vec::new();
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
        for line in BufReader::new(&f).lines() {
            if let Ok((_, (tp, ts, mut vec))) = parse_result_cst(&line.unwrap()) {
                if flag {
                    if ts != max_ts { result.entry(tp.clone()).or_default().append(&mut vec); }
                } else {
                    result.entry(tp.clone()).or_default().append(&mut vec);
                }
            }
        }
    }

    result
}

pub fn parse_timelymon_results(path: String) -> HashMap<usize, Vec<Vec<Constant>>> {
    let mut result: HashMap<usize, Vec<Vec<Constant>>> = HashMap::new();
    if let Ok(f) = File::open(path) {
        for line in BufReader::new(&f).lines() {
            if let Ok((_, (tp, mut vec))) = parse_timely_result(&line.unwrap()) {
                    result
                        .entry(tp.clone())
                        .or_default()
                        .append(&mut vec);
            }
        }
    }

    result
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
    let (remaining, vecs) = separated_list0(tag(","), tuples).parse(remaining)?;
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
    if str == "true" { res.push(vec![]); } else {
        loop {
            if let Ok((st, r)) = ntuple_cst(str) {
                res.push(r);
                str = st;
            } else { break }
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
        } else { break }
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
    Error(String)
}

impl ParserReturn {
    pub fn is_data(&self) -> bool {
        if let ParserReturn::Data(_,_,_) = self { true } else { false }
    }

    pub fn get_data_formula(&self) -> Formula {
        if let ParserReturn::Data(_,_,f) = self { f.clone() } else { panic!("Function not called on ParserReturn::Data") }
    }
}

fn parser_extended(s: &str) -> IResult<&str, ParserReturn, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    alt((parse_command_extended, parse_watermark_extended, error_extended)).parse(remaining)
}


fn error_extended(input: &str) -> IResult<&str, ParserReturn, nom::error::Error<&str>> {
    Ok(("", ParserReturn::Error(format!("Unable to parse: {}", input))))
}

fn parse_watermark_extended(s: &str) -> IResult<&str, ParserReturn, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    let (remaining, _) = opt(take_until("W")).parse(remaining)?;
    let (remaining, _) = opt(take_until("w")).parse(remaining)?;
    let (remaining, _) = tag_no_case("watermark")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, sign) = opt(tag("-")).parse(remaining)?;
    let (remaining, watermark) = digit1(remaining)?;
    let (remaining, _) = opt(tag("<")).parse(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    Ok((remaining, (Watermark(transform_number(sign, watermark)))))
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
    }).parse(remaining)?;
    let ts: Option<usize> = ts.map(|s| s.parse::<usize>().unwrap());

    let (remaining, has_args) = opt(char(',')).parse(remaining)?;

    if has_args.is_some() {
        //options
        let (remaining, _) = multispace0(remaining)?;
        let (remaining, args) = many0(arguments).parse(remaining)?;
        let (remaining, _) = multispace0(remaining)?;
        let x = ParserReturn::Data(tp.parse::<usize>().unwrap(), ts, build_fact_args(command, args));
        Ok((remaining, x))
    } else {
        let x = ParserReturn::Data(tp.parse::<usize>().unwrap(), ts, build_fact_args(command, vec![]));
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
    let (remaining, _) = alphanumeric0(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, _) = tag("=")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, args) = alt((number, string, unknown)).parse(remaining)?;
    Ok((remaining, Arg::Cst(args)))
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

/*fn string(s: &str) -> IResult<&str, Constant, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    let (remaining, initial_delimiter) = alt((tag(""), tag("'"), tag(r#"""#)))(remaining)?;
    let (remaining, res) = take_while(|c| c != ',')(remaining)?;
    if res.ends_with(initial_delimiter) {
        let mut s = s.to_string();
        let _ = s.pop();
        Ok((remaining, Str(s)))
    } else {
        Ok((remaining, Str(format!("{}{}", initial_delimiter, s.to_string()))))
    }
}*/

// well formed strings: enclosed by a pair of equal delimiters ("xyz" or "xy"z" or 'xyz' or 'x'yz') vs
// non-well-formed strings, not enclosed by a matching pair of delemiters x"yf or 'x'y, x' etc.

fn single_quotes(s: &str) -> IResult<&str, Constant, nom::error::Error<&str>> {
    //println!("single qoutes");
    // todo take_while => not "," or ""
    let (remaining, _) = multispace0(s)?;
    let (remaining, _) = tag("'")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, s) = take_while(|c| c != ',')(remaining)?;//take_until("'")(remaining)?;
    let (remaining, _) = alt((tag("'"), tag(","), tag("\n"), tag(""))).parse(remaining)?;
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
    alt((constant_number, pure_number)).parse(remaining)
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
    let (remaining, n) = digit1(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    Ok((remaining, Int(n.parse::<i64> ().unwrap())))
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
        assert_eq!(Data(7, Some(7), Fact("A".to_string(), vec![(Cst(Int(111613425))), (Cst(Int(2)))])), t.1);
        let t1 = parser_extended("11'B, tp=11, ts=11, x0=789708455, x1=1").unwrap();
        assert_eq!(Data(11, Some(11), Fact("B".to_string(), vec![(Cst(Int(789708455))), (Cst(Int(1)))])), t1.1);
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
        assert_eq!(Data(7, Some(7), Fact("A".to_string(), vec![])), t.1);
    }

    #[test]
    fn test_parser_internal_quotes() {
        let t = parser_extended(r#"A, tp=7, ts=7, x="wicco'o'bot""#).unwrap();
        assert_eq!(Data(7, Some(7), Fact("A".to_string(), vec![Cst(Str("wicco'o'bot".to_string()))])), t.1);

        let t = parser_extended(r#"A, tp=7, ts=7, x="wic'co'o'bo''t""#).unwrap();
        assert_eq!(Data(7, Some(7), Fact("A".to_string(), vec![Cst(Str("wic'co'o'bo''t".to_string()))])), t.1);

    }

    #[test]
    fn test_parser_internal_quotes1() {
        let t = parser_extended("A, tp=7, ts=7, x=\'wicco'o'bot\'").unwrap();
        assert_eq!(Data(7, Some(7), Fact("A".to_string(), vec![Cst(Str("wicco'o'bot".to_string()))])), t.1);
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

        tmp1 = parse_watermark_extended("dasdfafagfsfdsad>WATErMARK 100<").unwrap();
        assert_eq!(tmp1.1, Watermark(100));
    }
}
