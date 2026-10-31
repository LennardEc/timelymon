extern crate itertools;
extern crate nom;

use itertools::Itertools;
use nom::bytes::complete::tag;
use nom::character::complete::digit1;
use nom::multi::many0;
use nom::{IResult, Parser};
use std::collections::HashMap;
use std::fs::File;
use std::io::{BufRead, BufReader};
use std::path::PathBuf;
use std::process::Command;
use timely::dataflow::operators::vec::UnorderedInput;
use timely::dataflow::operators::{Capture, Probe};

use crate::parser::csv_parser::Segment::{Epoch, Seg};
use crate::parser::csv_parser::{
    parse_file_to_segments, parse_nested_result, parser_extended_wrapper, timestamp_given, ParserReturn, Segment,
};
use crate::tools::paths::PATH_TO_VERIMON;
use crate::tools::shared_functions::load_formula;
use crate::types::TDataTime::TimePoint;
use crate::types::{default_options, flatten_transmission_ranges, TDataTime, Valuation};
use crate::Formula;
use crate::{create_dataflow, parse_formula};
use timely::dataflow::operators::capture::Event;

pub fn count_ahead(
    path_to_timely_file: String,
    path_to_monpoly_file: String,
    path_to_signature: String,
    policy_file: String,
    worker: usize,
) -> Option<(usize, usize, f64)> {
    println!("Run Monpoly");
    let monpoly_res = run_monpoly(path_to_signature, policy_file.clone(), path_to_monpoly_file);

    println!("Run Timely");
    let policy = load_formula(policy_file);
    let timely_res = run_and_evaluate_timely(policy, path_to_timely_file, worker);

    if monpoly_res.is_none() {
        println!("Error while running Monpoly");
        return None;
    }

    if timely_res.is_none() {
        println!("Error while running Timely");
        return None;
    }

    let timely_vals = timely_res.unwrap();
    let monpoly_vals = evaluate_monpoly(monpoly_res.unwrap());

    aggregate_statistics(timely_vals, monpoly_vals)
}

fn aggregate_statistics(
    timely_res: Vec<usize>,
    monpoly_res: Vec<usize>,
) -> Option<(usize, usize, f64)> {
    let timely_len = timely_res.len();
    let mut diff: Vec<isize> = Vec::with_capacity(timely_len);

    //let mut timely_out = "{".to_string();
    //let mut monpoly_out = "{".to_string();

    if timely_len == monpoly_res.len() {
        for i in 0..timely_len {
            let t_res = timely_res[i] as isize;
            //timely_out = timely_out.add(&format!(" ({},{}) ", i, t_res));
            let m_res = monpoly_res[i] as isize;
            //monpoly_out = monpoly_out.add(&format!(" ({},{}) ", i, m_res));
            let d = t_res - m_res;
            diff.push(d);
        }
        let average = (diff.iter().sum::<isize>() / diff.len() as isize) as f64;
        let maximum = *diff.iter().max().unwrap();
        diff.pop(); // the last diff is always zero
        let minimum = *diff.iter().min().unwrap();

        /*timely_out = timely_out.add("};");
        monpoly_out = monpoly_out.add("};");
        println!("{:?}", timely_out.clone());
        println!("{:?}", monpoly_out.clone());*/

        Some((minimum as usize, maximum as usize, average))
    } else {
        println!(
            "Incompatible Lengths timely: {:?}  monpoly: {:?}",
            timely_len,
            monpoly_res.len()
        );
        None
    }
}

fn run_and_evaluate_timely(
    policy: String,
    data_file: String,
    workers: usize,
) -> Option<Vec<usize>> {
    let mut watermarks = Vec::new();

    let segments = match parse_file_to_segments(PathBuf::from(data_file.clone())) {
        Ok(segments) => segments,
        Err(e) => {
            eprintln!("error: cannot read {e}");
            return None;
        }
    };
    let last_is_not_wm = match segments.last() {
        Some(seg) => match seg {
            Epoch(_) => false,
            Seg(_, _, _) | Segment::Timestamp(..) => true,
        },
        _ => false,
    };

    // get lines of watermarks
    match File::open(data_file.clone()) {
        Ok(f) => {
            let mut c = 0;
            for (line_count, line) in BufReader::new(&f).lines().enumerate() {
                if let ParserReturn::Watermark(_) = parser_extended_wrapper(&line.unwrap()) {
                    watermarks.push(line_count + 1)
                }
                c += 1;
            }

            if last_is_not_wm {
                watermarks.push(c + 1)
            }
        }
        Err(_) => return None,
    }

    let mut output_results: Vec<usize> = Vec::new();

    for wm in watermarks {
        let pol = policy.clone();
        let relevant_segs = cut_at_line(&segments, wm);

        let (send, recv) = std::sync::mpsc::channel();
        let send = std::sync::Arc::new(std::sync::Mutex::new(send));

        timely::execute(crate::progress::timely_config(workers), move |worker| {
            let mut threshold = 0;
            let send = send.lock().unwrap().clone();
            let (mut input, mut cap, mut time_input, mut time_cap, _probe) = worker
                .dataflow::<TDataTime, _, _>(|scope| {
                    let ((time_input, time_cap), time_stream) =
                        scope.new_unordered_input::<usize>();
                    let ((input, input_cap), stream) = scope.new_unordered_input::<Formula>();

                    let (_attrs, output) = create_dataflow::<TDataTime>(
                        parse_formula(&pol),
                        stream,
                        time_stream,
                        default_options(),
                    );

                    let (probe, output) = output.probe();
                    output.capture_into(send);

                    (input, input_cap, time_input, time_cap, probe)
                });

            // Send data and step the workers
            if worker.index() == 0 {
                for segs in relevant_segs.iter() {
                    match segs {
                        Epoch(wm) => {
                            let t = if *wm < 0 { 0 } else { *wm as usize };
                            time_cap = time_cap.delayed(&TDataTime::open(t));
                            cap = cap.delayed(&TDataTime::open(t));
                        }
                        Seg(tp, ts, val) => {
                            if ts.is_some() {
                                time_input
                                    .activate()
                                    .session(&time_cap.delayed(&TimePoint(*tp)))
                                    .give(ts.unwrap());
                            }
                            threshold = threshold + val.len();
                            input
                                .activate()
                                .session(&cap.delayed(&TimePoint(*tp)))
                                .give_iterator(val.clone().into_iter());
                        }
                        Segment::Timestamp(tp, ts) => {
                            time_input
                                .activate()
                                .session(&time_cap.delayed(&TimePoint(*tp)))
                                .give(*ts);
                        }
                    }
                }

                time_input
                    .activate()
                    .session(&cap.delayed(&TDataTime::Top))
                    .give(0);
                input
                    .activate()
                    .session(&cap.delayed(&TDataTime::Top))
                    .give(Formula::VALUE);
                worker.step();
            }
        })
        .unwrap();

        let mut tmp_res: HashMap<usize, Vec<Valuation>> = HashMap::new();
        for event in recv {
            if let Event::Messages(_time, data) = event {
                for (val, tps) in data {
                    for tp in flatten_transmission_ranges(tps) {
                        tmp_res
                            .entry(tp)
                            .or_insert_with(|| Vec::new())
                            .push(val.clone());
                    }
                }
            }
        }

        let actual_res: Vec<(usize, Vec<Valuation>)> =
            tmp_res.iter().map(|(tp, val)| (*tp, val.clone())).collect();

        let mut c = 0;
        for (_, r) in actual_res.clone() {
            c += r.len();
        }
        output_results.push(c);
    }

    if !output_results.is_empty() && last_is_not_wm {
        output_results.push(*output_results.last().unwrap())
    }

    Some(output_results)
}

/// The segments a run up to line `line` of the file feeds: its fact,
/// WATERMARK and timestamp lines up to that line, each one line. A time
/// point gets the first timestamp its lines give and no other, as from the
/// input feeder ([`timestamp_given`]): a later segment of it comes without
/// its timestamp, and a later timestamp line of it is left out.
fn cut_at_line(segments: &[Segment], line: usize) -> Vec<Segment> {
    let mut timestamps: HashMap<usize, usize> = HashMap::new();
    let mut first = |tp: usize, ts: Option<usize>| {
        let ts = timestamp_given(timestamps.get(&tp).copied(), ts)?;
        timestamps.insert(tp, ts);
        Some(ts)
    };
    let mut counter = 0;
    let mut cut = Vec::new();
    for seg in segments {
        match seg {
            Epoch(w) => {
                cut.push(Epoch(*w));
                counter += 1;
            }
            // The empty segment before a WATERMARK is no line of the file.
            Seg(_, _, v) if v.is_empty() => continue,
            Seg(tp, ts, v) => {
                cut.push(Seg(*tp, first(*tp, *ts), v.clone()));
                counter += v.len();
            }
            Segment::Timestamp(tp, ts) => {
                if let Some(ts) = first(*tp, Some(*ts)) {
                    cut.push(Segment::Timestamp(*tp, ts));
                }
                counter += 1;
            }
        }
        if counter == line {
            break;
        }
    }
    cut
}

fn run_monpoly(signature: String, formula: String, data_file: String) -> Option<String> {
    match Command::new(PATH_TO_VERIMON)
        .arg("-sig")
        .arg(&format!("{signature}"))
        .arg("-formula")
        .arg(&format!("{formula}"))
        .arg("-verbose")
        .arg("-log")
        .arg(&format!("{data_file}"))
        .output()
    {
        Ok(x) => {
            println!("{}", x.status);
            println!("{}", String::from_utf8_lossy(&x.stderr).to_string());
            let res = String::from_utf8_lossy(&x.stdout).to_string();
            Some(res)
        }
        _ => None,
    }
}
fn evaluate_monpoly(output: String) -> Vec<usize> {
    let mut total_counter = 0;
    let mut result_map: HashMap<usize, usize> = HashMap::new();
    for raw_line in output.split("A") {
        match parse_result_line(raw_line) {
            Ok((_, (tp, num))) => {
                total_counter += num;
                if !result_map.contains_key(&tp) {
                    result_map.insert(tp, total_counter);
                } else {
                    if let Some(r) = result_map.remove(&tp) {
                        result_map.insert(tp, r + total_counter);
                    }
                }
            }
            Err(_) => {}
        }
    }

    let mut res = Vec::with_capacity(result_map.len());
    for (_, num) in result_map.iter().sorted() {
        res.push(*num);
    }

    res
}

fn parse_result_line(input: &str) -> IResult<&str, (usize, usize), nom::error::Error<&str>> {
    let mut agg = 0;
    let (remaining, _) = tag("t time point ")(input)?;
    let (remaining, tp) = digit1(remaining)?;
    let (remaining, _) = tag(":")(remaining)?;
    let (remaining, v) = many0(parse_nested_result).parse(remaining)?;
    for (_, _, vc) in v {
        for vcc in vc.clone() {
            if !vcc.is_empty() {
                agg += 1;
            }
        }
    }
    Ok((remaining, (tp.parse::<usize>().unwrap(), agg)))
}

#[cfg(test)]
mod tests {
    use crate::parser::csv_parser::{parse_file_to_segments, Segment};
    use crate::tools::count_ahead::{count_ahead, cut_at_line, evaluate_monpoly, parse_result_line};

    /// The run up to the WATERMARK on line 5 ends at that line, the two
    /// timestamp lines before it counted as lines. Time point 1 gets the
    /// timestamp 1 of the first of them only: its fact line comes without its
    /// own, and the timestamp line after it is left out.
    #[test]
    fn a_cut_counts_timestamp_lines_and_gives_the_first_timestamp_only() {
        let path = std::env::temp_dir().join(format!("count_ahead_cut_{}.csv", std::process::id()));
        std::fs::write(
            &path,
            "A, tp=0, ts=0, x0=1\ntp=1, ts=1\nA, tp=1, ts=5, x0=2\ntp=1, ts=7\n>WATERMARK 2<\nA, tp=2, ts=9, x0=3\nA, tp=2, x0=4\n",
        )
        .unwrap();
        let segments = parse_file_to_segments(path.clone()).unwrap();
        std::fs::remove_file(&path).unwrap();
        let spelled = |line: usize| -> Vec<String> {
            cut_at_line(&segments, line)
                .iter()
                .map(|s| match s {
                    Segment::Seg(tp, ts, facts) => format!("seg {tp} {ts:?} {}", facts.len()),
                    Segment::Timestamp(tp, ts) => format!("ts {tp} {ts}"),
                    Segment::Epoch(w) => format!("wm {w}"),
                })
                .collect()
        };
        let up_to_watermark = ["seg 0 Some(0) 1", "ts 1 1", "seg 1 None 1", "wm 2"];
        assert_eq!(spelled(5), up_to_watermark);
        assert_eq!(spelled(8), [&up_to_watermark[..], &["seg 2 Some(9) 2"]].concat());
    }

    #[test]
    fn t4() {
        let path_to_timely_file =
            "/Users/krq770/CLionProjects/timelymon/mfodl_monitor/data/Linear/250K250TS.csv"
                .to_string();
        let path_to_monpoly_file =
            "/Users/krq770/CLionProjects/timelymon/mfodl_monitor/data/Linear/verimon_250K"
                .to_string();
        let path_to_signature =
            "/Users/krq770/CLionProjects/timelymon/mfodl_monitor/data/Linear/Linear.sig"
                .to_string();
        let policy_file =
            "/Users/krq770/CLionProjects/timelymon/mfodl_monitor/data/Linear/Linear_Formula.txt"
                .to_string();

        count_ahead(
            path_to_timely_file,
            path_to_monpoly_file,
            path_to_signature,
            policy_file,
            6,
        );
    }

    #[test]
    fn t3() {
        let input = "At time point 10:\nAt time point 11:\n@0 (time point 0): ((5943,427917125),(5943,431733222),(5943,800505611),(556594,208713609),(556594,517025485),(556594,688518772),(556594,960763133),(867984,334361633),(867984,406319105),(867984,568184368),(1763596,208156209),(1763596,643101714),(3112968,6430302),(3112968,526820959),(3112968,685909788),(3112968,897962761),(4169698,57653800),(4169698,177186927),(4169698,195915514),(4169698,921382694),(4169698,990081632))\nAt time point 12:\n@0 (time point 100): ((5943,427917125),(5943,431733222))";
        let x = evaluate_monpoly(input.to_string());
        println!("{:?}", x)
    }

    #[test]
    fn t2() {
        let input = "At time point 6:\nAt time point 7:\nAt time point 8:\nAt time point 9:\nAt time point 10:\nAt time point 11:\n@0 (time point 0): ((5943,427917125),(5943,431733222))\n@1 (time point 1): ()\n@2 (time point 2): ((5943,427917125),(5943,431733222),(5943,431733222))";
        let x = input.split("A");
        for c in x {
            if !c.is_empty() {
                println!("{:?}", c);
            }
        }
    }

    #[test]
    fn t1() {
        let input = "t time point 11:\n@0 (time point 0): ((5943,427917125),(5943,431733222))\n@1 (time point 1): ()\n@2 (time point 2): ((5943,427917125),(5943,431733222),(5943,431733222))";
        match parse_result_line(input) {
            Ok((_remaining, tp)) => {
                println!("{:?}", tp)
            }
            Err(_) => {}
        }

        let input = "t time point 12:";
        match parse_result_line(input) {
            Ok((_remaining, tp)) => {
                println!("{:?}", tp)
            }
            Err(_) => {}
        }
    }
}
