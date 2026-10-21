use crate::parser::csv_parser::{
    parse_timelymon_results, parse_verimon_results, parser_extended_wrapper, ParserReturn,
};
use crate::parser::formula_syntax_tree::Constant;
use crate::types::Valuation;
use itertools::Itertools;
use crate::building_blocks::fast_hash::{FastMap as HashMap, FastSet as HashSet};
use std::fs::File;
use std::io::{BufRead, BufReader, BufWriter, Write};
use std::iter::zip;
use std::process::Output;

static MAX_TS: usize = 500;

pub fn verify_results(
    actual: HashMap<usize, Vec<Vec<Constant>>>,
    mut expected: HashMap<usize, Vec<Vec<Constant>>>,
) -> bool {
    if actual.len() != expected.len() {
        println!(
            "Unequal length actual {} != expected {}",
            actual.len(),
            expected.len()
        );
        for act_key in actual.keys().into_iter().sorted() {
            if !expected.contains_key(act_key) {
                println!(" Too much {:?}", act_key);
                println!("  {:?}", actual.get(act_key));
            }
        }

        for act_key in expected.keys().into_iter().sorted() {
            if !actual.contains_key(act_key) {
                println!(" Missing {:?}", act_key);
                //println!("{:?}", expected.clone().get_mut(act_key));
            }
        }
        return false;
    }

    let mut actual_tups = 0;
    for (_, values1) in actual.iter().sorted() {
        actual_tups += values1.len();
    }

    let mut expected_tups = 0;
    for (_, values1) in expected.iter().sorted() {
        expected_tups += values1.len();
    }

    if actual_tups != expected_tups {
        println!(
            "Different number of tuples actual {:?} != expected {:?}",
            actual_tups, expected_tups
        );
        let mut res = Vec::new();
        for ((tp, act), (_, exp)) in zip(actual.iter().sorted(), expected.iter().sorted()) {
            if act.len() != exp.len() {
                res.push((act.clone(), exp.clone()));
                println!("@{tp} -> actual {} != expected {}", act.len(), exp.len());
                let mut actual = HashSet::default();
                for a in act {
                    actual.insert(a.clone());
                }
                let mut expected = HashSet::default();
                for e in exp {
                    expected.insert(e.clone());
                }

                let x = expected.difference(&actual);
                println!("Expected without actual:  {:?}", x);
                /*for y in x {
                    if expected.contains(y) {
                        println!(" {:?} not in", y);
                    }
                }*/

                let x = actual.difference(&expected);
                println!("Actual without expected {:?}", x);
            }
        }

        if res.len() > 0 {
            let (act, exp) = res[0].clone();
            let mut exp_set = HashSet::default();
            for ex in exp {
                exp_set.insert(ex);
            }

            for ac in act {
                if !exp_set.remove(&ac) {
                    println!("duplicate {:?}", ac);
                }
            }

            for act_key in actual.keys().into_iter().sorted() {
                if !expected.contains_key(act_key) {
                    println!(" Too much {:?}", act_key);
                    println!("  {:?}", actual.get(act_key))
                }
            }

            for act_key in expected.keys().into_iter().sorted() {
                if !actual.contains_key(act_key) {
                    println!(" Missing {:?}", act_key);
                    println!("{:?}", expected.clone().get_mut(act_key));
                }
            }
        }

        return false;
    }

    for (key, values1) in actual.iter().sorted() {
        if let Some(exp_values1) = expected.get_mut(&key) {
            let mut values = HashSet::with_capacity_and_hasher(values1.len(), Default::default());
            for v in values1 {
                values.insert(v);
            }
            let mut exp_values = HashSet::with_capacity_and_hasher(exp_values1.len(), Default::default());
            for v in exp_values1 {
                exp_values.insert(v.clone());
            }
            if values.len() != exp_values.len() {
                println!(
                    "Unequal number of records at Keys: ({})   actual {} != expected {}",
                    key,
                    values.len(),
                    exp_values.len()
                );
                let mut hits = 0;
                for v in values.clone() {
                    if exp_values.contains(v) {
                        hits += 1;
                    } else {
                        println!("{:?}", v);
                    }
                }
                println!("{:?}/{:?}", hits, values.len());

                println!("Missing: ");
                for v in exp_values.clone() {
                    if !values.contains(&v) {
                        println!("{:?}", v);
                    }
                }

                return false;
            }

            let x = values.into_iter().all(|x| {
                if exp_values.contains(x) {
                    true
                } else {
                    println!("Tuple {:?} is not in expected results", x);
                    false
                }
            });

            if !x {
                return false;
            }
        } else {
            println!("Miss matching Keys: ({})", key);
            return false;
        }
    }
    println!("Results Verified succesfully");
    true
}

pub fn verify_results_collect(
    actual: HashMap<usize, Vec<Vec<Constant>>>,
    mut expected: HashMap<usize, Vec<Vec<Constant>>>,
) -> (String, bool) {
    if actual.len() != expected.len() {
        let mut res = format!(
            "Unequal length actual {} != expected {}\n",
            actual.len(),
            expected.len()
        );
        for act_key in actual.keys().into_iter().sorted() {
            if !expected.contains_key(act_key) {
                res.push_str(&*format!(
                    " Too much {:?}\n   {:?}\n",
                    act_key,
                    actual.get(act_key)
                ));
            }
        }

        for act_key in expected.keys().into_iter().sorted() {
            if !actual.contains_key(act_key) {
                res.push_str(&*format!(
                    " Missing {:?}\n   {:?}\n",
                    act_key,
                    expected.clone().get_mut(act_key)
                ));
            }
        }
        return (res, false);
    }

    let mut actual_tups = 0;
    for (_, values1) in actual.iter().sorted() {
        actual_tups += values1.len();
    }

    let mut expected_tups = 0;
    for (_, values1) in expected.iter().sorted() {
        expected_tups += values1.len();
    }

    if actual_tups != expected_tups {
        let mut res_str = format!(
            "Different number of tuples actual {:?} != expected {:?}\n",
            actual_tups, expected_tups
        );
        let mut res = Vec::new();
        for ((tp, act), (_, exp)) in zip(actual.iter().sorted(), expected.iter().sorted()) {
            if act.len() != exp.len() {
                res.push((act.clone(), exp.clone()));
                res_str.push_str(&*format!(
                    "@{tp} -> actual {} != expected {}\n",
                    act.len(),
                    exp.len()
                ));
                let mut actual = HashSet::default();
                for a in act {
                    actual.insert(a.clone());
                }
                let mut expected = HashSet::default();
                for e in exp {
                    expected.insert(e.clone());
                }

                let x = expected.difference(&actual);
                res_str.push_str(&*format!("Expected without actual:  {:?}\n", x));
                let x = actual.difference(&expected);
                res_str.push_str(&*format!("Actual without expected {:?}\n", x));
            }
        }

        if res.len() > 0 {
            let (act, exp) = res[0].clone();
            let mut exp_set = HashSet::default();
            for ex in exp {
                exp_set.insert(ex);
            }

            for ac in act {
                if !exp_set.remove(&ac) {
                    res_str.push_str(&*format!("duplicate {:?}\n", ac));
                }
            }

            for act_key in actual.keys().into_iter().sorted() {
                if !expected.contains_key(act_key) {
                    res_str.push_str(&*format!(
                        " Too much {:?}\n  {:?}\n",
                        act_key,
                        actual.get(act_key)
                    ));
                }
            }

            for act_key in expected.keys().into_iter().sorted() {
                if !actual.contains_key(act_key) {
                    res_str.push_str(&*format!(
                        " Missing {:?}\n   {:?}\n",
                        act_key,
                        expected.clone().get_mut(act_key)
                    ));
                }
            }
        }

        return (res_str, false);
    }

    for (key, values1) in actual.iter().sorted() {
        if let Some(exp_values1) = expected.get_mut(&key) {
            let mut values = HashSet::with_capacity_and_hasher(values1.len(), Default::default());
            for v in values1 {
                values.insert(v);
            }
            let mut exp_values = HashSet::with_capacity_and_hasher(exp_values1.len(), Default::default());
            for v in exp_values1 {
                exp_values.insert(v.clone());
            }
            if values.len() != exp_values.len() {
                let mut res = format!(
                    "Unequal number of records at Keys: ({})   actual {} != expected {}\n",
                    key,
                    values.len(),
                    exp_values.len()
                );
                let mut hits = 0;
                for v in values.clone() {
                    if exp_values.contains(v) {
                        hits += 1;
                    } else {
                        res.push_str(&*format!("{:?}\n", v));
                    }
                }
                res.push_str(&*format!("{:?}/{:?}\n", hits, values.len()));

                res.push_str(&*format!("Missing: \n"));
                for v in exp_values.clone() {
                    if !values.contains(&v) {
                        res.push_str(&*format!("{:?}\n", v));
                    }
                }

                return (res, false);
            }

            let mut res = "".to_string();
            let x = values.into_iter().all(|x| {
                if exp_values.contains(x) {
                    true
                } else {
                    res.push_str(&*format!("Tuple {:?} is not in expected results\n", x));
                    false
                }
            });

            if !x {
                return (res, false);
            }
        } else {
            return (format!("Miss matching Keys: ({})", key), false);
        }
    }
    (format!("Results Verified succesfully"), true)
}

pub fn print_operator_result(res: HashMap<usize, Vec<Vec<Constant>>>) {
    res.iter().sorted().for_each(|(time, tuples)| {
        println!("Tp {}: ", time);
        for tuple in tuples {
            print!("    ");
            for v_ in tuple {
                print!(" {}  ", v_)
            }
            println!();
        }
    });
}

pub fn build_btree(actual_res: Vec<(usize, Vec<Valuation>)>) -> HashMap<usize, Vec<Vec<Constant>>> {
    let mut btree_res = HashMap::default();
    actual_res.iter().for_each(|(tp, data)| {
        let mut tmp_vec = Vec::new();
        data.iter().for_each(|rec| tmp_vec.push(rec.clone()));
        btree_res.insert(tp.clone(), tmp_vec);
    });
    btree_res
}

pub fn write_data_file(out: Output, name: String, format: String, add_max_ts: bool) {
    let mut output_str = String::from_utf8_lossy(&out.stdout).to_string();
    if add_max_ts {
        output_str.push_str(&format!("@{MAX_TS};"));
    }
    if let Ok(mut wf) = File::create(format!("{name}{format}")) {
        let _ = wf.write_all(output_str.as_ref());
    }
}

pub fn infuse_watermarks(file_name: String) {
    let file = File::open(file_name.clone());
    let mut res: String = "".to_string();
    if let Ok(wf) = file {
        let mut current_is_set = false;
        let mut current_tp = 0;
        for line in BufReader::new(&wf).lines() {
            let resstr = line.unwrap();
            match parser_extended_wrapper(&resstr) {
                ParserReturn::Data(tp, _, _) | ParserReturn::Timestamp(tp, _) => {
                    if current_is_set {
                        if tp == current_tp {
                            res.push_str(&format!("{}\n", resstr))
                        } else {
                            res.push_str(&format!(">WATERMARK {current_tp}<\n"));
                            current_tp = tp;
                            res.push_str(&format!("{}\n", resstr))
                        }
                    } else {
                        current_tp = tp;
                        current_is_set = true;
                        res.push_str(&format!("{}\n", resstr))
                    }
                }
                _ => {}
            }
        }
    }

    if let Ok(wf) = File::create(format!("{}", file_name)) {
        let _ = BufWriter::new(&wf).write_all(res.as_ref());
    }
}

pub fn verify_timely_result_print(ver_res: String, tim_res: String) -> bool {
    let verimon_results = parse_verimon_results(ver_res, (true, MAX_TS));
    let timelymon_res = parse_timelymon_results(tim_res);
    // we need to include a amx_tp to force verimon and monpoly to evaluate, if it is included then btree is trace length + 1

    if verimon_results.is_empty() && timelymon_res.is_empty() {
        println!("  Both results empty");
        return true;
    }

    return verify_results(timelymon_res, verimon_results);
}

pub fn verify_timely_result_collect(ver_res: String, tim_res: String) -> (String, bool) {
    let verimon_results = parse_verimon_results(ver_res, (true, MAX_TS));
    let timelymon_res = parse_timelymon_results(tim_res);

    if verimon_results.is_empty() && timelymon_res.is_empty() {
        (format!("Both results empty"), true)
    } else {
        verify_results_collect(timelymon_res, verimon_results)
    }
}

pub fn verify_monpoly_result(ver_res: String, mon_res: String) -> bool {
    let verimon_results = parse_verimon_results(ver_res, (true, MAX_TS));
    let monpoly_res = parse_verimon_results(mon_res, (true, MAX_TS));
    // we need to include a amx_tp to force verimon and monpoly to evaluate, if it is included then btree is trace length + 1

    if verimon_results.is_empty() && monpoly_res.is_empty() {
        return true;
    }
    return verify_results(monpoly_res, verimon_results);
}

pub fn load_formula(file_name: String) -> String {
    let mut result = "".to_string();
    match File::open(file_name) {
        Ok(file) => {
            for line in BufReader::new(&file).lines() {
                result = line.unwrap();
            }
        }
        Err(e) => println!("Error {:?}", e),
    }
    result
}
