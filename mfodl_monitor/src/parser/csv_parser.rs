use nom::IResult::*;
use nom::{alphanumeric, digit, IResult};
use std::collections::{BTreeMap, HashSet};
use std::io::{BufRead, BufReader};

use parser::formula_syntax_tree::{build_fact_args, Arg, Formula};
use std::fs::File;

pub fn parse_csv_file_to_vec(path: String, _name: String) -> BTreeMap<(usize, usize), Vec<String>> {
    let mut result: BTreeMap<(usize, usize), Vec<String>> = BTreeMap::new();
    if let Ok(f) = File::open(path.clone()) {
        let file = BufReader::new(&f);
        for line in file.lines() {
            let l = line.unwrap();
            match parse_command(&l) {
                Done(_a, (f, tp, ts)) => {
                    result
                        .entry((tp.clone(), ts.clone()))
                        .or_default()
                        .push(f.to_string());
                }
                _ => {}
            }
        }
    }
    /*let string = format!("C:/Users/Admin/CLionProjects/MasterThesisGitLab/mfodl_monitor/data/verimon_data_{}", name.to_string());
    let write_f = File::create(string);
    if let Ok(mut w_f) = write_f {
        result.iter().for_each(|((_tp, ts), tuples)| {
            let new_line = format!("@{}\n", ts.clone());
            if let Ok(_b) = w_f.write(new_line.as_bytes()) {
                for tup in tuples.clone() {
                    let x = format!("{}\n", tup.clone());
                    w_f.write(x.as_bytes()).unwrap();
                }
            } else {
                println!("Could not write line: ");
            }
        });
    }
    */
    result
}

pub fn parse_delay_csv_file_to_vec(path: String) -> (usize, Vec<(usize, Vec<(usize, String)>)>) {
    let mut result: Vec<(usize, usize, String)> = Vec::new();
    let mut tps: HashSet<usize> = HashSet::new();
    if let Ok(f) = File::open(path.clone()) {
        let file = BufReader::new(&f);
        for line in file.lines() {
            let l = line.unwrap();
            match parse_delay_command(&l) {
                Done(_a, (f, tp, ts)) => {
                    result.push((tp.clone(), ts.clone(), f.to_string()));
                    //println!("TP: {}    TS: {}    Pred: {}", tp, ts, f.to_string());
                    tps.insert(tp);
                }
                _ => {
                    //watermarks.push(c);
                }
            }
        }
    }

    // group as much as possible to use give iterator
    // aggregate all connected elements
    let mut agg_res: Vec<(usize, Vec<(usize, String)>)> = Vec::new();
    let mut tmp_res = Vec::new();

    for i in 0..(result.len() - 2) {
        let (tp, ts, res) = result[i].clone();
        let curr = result[i].0;
        let next = result[i + 1].0;

        if curr != next {
            // end of segment
            tmp_res.push((ts, res));
            agg_res.push((tp, tmp_res.clone()));
            tmp_res.clear();
        } else {
            // inside segment
            tmp_res.push((ts, res));
        }
    }

    let ind = result.len() - 1;
    tmp_res.push((result[ind].1, result[ind].2.clone()));
    agg_res.push((result[ind].0, tmp_res.clone()));

    let mut vals = 0;
    for (_, vec) in agg_res.clone() {
        vals += vec.len();
    }

    println!("Number of timepoint: {}", tps.len());
    println!("Agg. results length: {}", agg_res.len());
    println!("Number of elements : {}", vals);

    (tps.len(), agg_res)
}

pub fn parse_verimon_results(path: String) -> BTreeMap<(usize, usize), Vec<Vec<Arg>>> {
    let mut result: BTreeMap<(usize, usize), Vec<Vec<Arg>>> = BTreeMap::new();
    if let Ok(f) = File::open(path) {
        let file = BufReader::new(&f);
        for line in file.lines() {
            let l = line.unwrap();
            match parse_result(&l) {
                Done(_a, (tp, ts, mut vec)) => {
                    //println!("tp {} and ts {} length {}", tp.clone(), ts.clone(), vec.len());
                    result
                        .entry((tp.clone(), ts.clone()))
                        .or_default()
                        .append(&mut vec);
                }
                _ => {
                    println!("-------------------- error  while parsing VeriMon result file ------------------")
                }
            }
        }
    }

    result
}

// todo parse signature
named!(parse_result<&str, (usize, usize, Vec<Vec<Arg>>)>,
    ws!(do_parse!(
        //tag!("@1 (time point 1): ") >>
        tag!("@") >>
        ts: digit >>
        tag!("(time point ") >>
        //tag!(" (time point ") >>
        tp: digit >>
        tag!("): ") >>
        vecs: tuples >>
        (tp.parse::<usize>().unwrap(), ts.parse::<usize>().unwrap(), vecs)
    ))
);

fn tuples(input: &str) -> IResult<&str, Vec<Vec<Arg>>> {
    let mut res = Vec::new();
    let mut str = input;
    // repeat calling tuple
    loop {
        match tuple(str) {
            Done(st, r) => {
                res.push(r);
                str = st;
            }
            _ => break,
        }
    }

    return Done(str, res);
}

/*named!(tuple<&str, Vec<Arg>>,
    ws!(do_parse!(
        tag!("(") >>
        t0: arg >>
        tag!(",") >>
        t1: arg >>
        tag!(")") >>
        (vec![t0, t1])
    ))
);*/

named!(tuple<&str, Vec<Arg>>,
    ws!(do_parse!(
        tag!("(") >>
        t0: arg >>
        tag!(",") >>
        t1: arg >>
        tag!(",") >>
        t2: arg >>
        tag!(")") >>
        (vec![t0, t1, t2])
    ))
);

named!(parse_delay_command<&str, (Formula, usize, usize)>,
    ws!(do_parse!(
        digit >> tag!("'") >>
        command: take_until!(",") >>
        char!(',') >>
        tag!("tp") >>
        char!('=') >>
        tp: digit >>
        char!(',') >>
        tag!("ts") >>
        char!('=') >>
        ts: digit >>
        char!(',') >>
        alphanumeric >>
        char!('=') >>
        args: separated_list_complete!(attr_name, arg) >>
        (build_fact_args(command, args), tp.parse::<usize>().unwrap(), ts.parse::<usize>().unwrap())
    ))
);

named!(parse_command<&str, (Formula, usize, usize)>,
    ws!(do_parse!(
        command: take_until!(",") >>
        char!(',') >>
        tag!("tp") >>
        char!('=') >>
        tp: digit >>
        char!(',') >>
        tag!("ts") >>
        char!('=') >>
        ts: digit >>
        char!(',') >>
        alphanumeric >>
        char!('=') >>
        args: separated_list_complete!(attr_name, arg) >>
        (build_fact_args(command, args), tp.parse::<usize>().unwrap(), ts.parse::<usize>().unwrap())
    ))
);

named!(attr_name<&str, &str>,
    ws!(do_parse!(
        tag!(",") >>
        name: alphanumeric >>
        tag!("=") >>
        (name)
    ))
);

named!(arg<&str, Arg>,
    ws!(alt!(
        number | string | unknown
    ))
);

named!(unknown<&str, Arg>,
    ws!(do_parse!(
        tag!("[unknown]") >>
        (Arg::Str("[unknown]".to_string()))
    ))
);

named!(string<&str, Arg>,
    ws!(do_parse!(
        s: alt_complete!(
            ws!(do_parse!(
                char!('"') >>
                s: take_until!("\"")>>
                (s)
            ))
            | alphanumeric
            ) >>
        (Arg::Str(s.to_string()))
    ))
);

named!(number<&str, Arg>,
    ws!(do_parse!(
        n: digit >>
        (Arg::Int(n.parse::<i32>().unwrap()))
    ))
);

#[cfg(test)]
mod tests {
    use constants::TEST_FACT;
    use parse_formula;
    use parser::csv_parser::{parse_result, tuple, tuples};
    use parser::formula_syntax_tree::Arg::{Int, Str, Var};
    use parser::formula_syntax_tree::Formula::*;
    use parser::formula_syntax_tree::*;
    use timeunits::{TimeInterval, TS};

    #[test]
    fn tuple_test() {
        let tmp = tuple("(1,2,3)").unwrap().1;
        assert_eq!(vec![Arg::Int(1), Arg::Int(2), Arg::Int(3)], tmp);

        let tmp = tuple("(10,20,30)").unwrap().1;
        assert_eq!(vec![Arg::Int(10), Arg::Int(20), Arg::Int(30)], tmp);
    }

    #[test]
    fn tuples_test() {
        let tmp = tuples("(1,2,3) (10,20,30)").unwrap().1;
        assert_eq!(
            vec![
                vec![Arg::Int(1), Arg::Int(2), Arg::Int(3)],
                vec![Arg::Int(10), Arg::Int(20), Arg::Int(30)]
            ],
            tmp
        );

        let tmp = tuples("(4,626199108,3) (8,177376714,1)").unwrap().1;
        assert_eq!(
            vec![
                vec![Arg::Int(4), Arg::Int(626199108), Arg::Int(3)],
                vec![Arg::Int(8), Arg::Int(177376714), Arg::Int(1)]
            ],
            tmp
        );
    }

    #[test]
    fn parse_result_test() {
        let tmp = parse_result("@1 (time point 1): (4,626199108,3) (8,177376714,1)")
            .unwrap()
            .1;
        assert_eq!(tmp.0, 1);
        assert_eq!(tmp.1, 1);
        assert_eq!(
            vec![
                vec![Arg::Int(4), Arg::Int(626199108), Arg::Int(3)],
                vec![Arg::Int(8), Arg::Int(177376714), Arg::Int(1)]
            ],
            tmp.2
        );
    }
}
