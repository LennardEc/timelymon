use crate::parser::formula_syntax_tree::Arg;
use crate::types::Intervals;
use crate::types::Intervals::{Interval, Literal};
use crate::types::{TDataTime, Valuation};
use rand::prelude::SliceRandom;

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[allow(unused)]
pub enum StreamData {
    D(usize, Vec<i32>),
    M(usize, bool),
}
#[allow(unused)]
pub const NUM_WORKERS: usize = 2;
#[allow(unused)]
pub const NUMBER_OF_ROUNDS: usize = 100;

#[allow(unused)]
pub fn new_order_reverse(x: Vec<usize>) -> Vec<usize> {
    let mut tmp = x.clone();
    tmp.reverse();
    tmp
}

#[allow(unused)]
pub fn new_order_shuffle(x: Vec<usize>) -> Vec<usize> {
    let mut t = x.clone();
    let mut rng = rand::rng();
    t.shuffle(&mut rng);
    t
}

#[allow(unused)]
pub fn id(x: Vec<usize>) -> Vec<usize> {
    x
}

#[allow(unused)]
pub fn print_output_result(res: Vec<(usize, Vec<Arg>)>) {
    println!("Output: ");
    for (tp, rs) in res.clone() {
        print!("TP: {}  ", tp);
        print_rec(rs.clone());
    }
    println!();
}

#[allow(unused)]
pub fn print_rec(rec: Vec<Arg>) {
    for r in rec.clone() {
        print!("{}  ", r);
    }
    println!()
}

#[allow(unused)]
pub fn record_eq(rec1: Vec<Arg>, rec2: Vec<Arg>) -> bool {
    if rec1.len() != rec2.len() {
        return false;
    }
    for i in 0..rec1.len() {
        if rec1[i] != rec2[i] {
            return false;
        }
    }
    return true;
}

#[allow(unused)]
pub fn ts_vec_eq(
    res: Vec<(usize, usize, Vec<Arg>)>,
    expected: Vec<(usize, usize, Vec<Arg>)>,
) -> bool {
    if res.len() != expected.len() {
        return false;
    }

    for i in 0..res.len() {
        if res[i].0 != res[i].0 {
            return false;
        }
        if res[i].1 != res[i].1 {
            return false;
        }
        if !record_eq(res[i].2.clone(), res[i].2.clone()) {
            return false;
        }
    }
    return true;
}

#[allow(unused)]
pub fn sort_operator_result(res: &mut Vec<(TDataTime, Vec<Valuation>)>) {
    res.sort();
    for (_ts, tuples) in res.iter_mut() {
        tuples.sort();
    }
}

#[allow(unused)]
pub fn print_operator_result(res: &Vec<(usize, Vec<Valuation>)>) {
    res.iter().for_each(|(time, tuples)| {
        println!("Tp {}: ", time.to_string());
        for tuple in tuples {
            tuple.into_iter().for_each(|d| {
                print!(" {}", d.to_string());
            });
            println!();
        }
    });
}

#[allow(unused)]
pub fn print_operator_result_t(res: &Vec<(TDataTime, Vec<Valuation>)>) {
    let mut res = res.clone();
    res.sort();
    res.iter().for_each(|(time, tuples)| {
        println!("Tp {:?}: ", time);
        for tuple in tuples {
            tuple.into_iter().for_each(|d| {
                print!(" {}", d.to_string());
            });
            println!();
        }
    });
}

#[allow(unused)]
pub fn interval_eq(int1: Intervals, int2: Intervals) -> bool {
    let res = match int1 {
        Literal(a) => match int2 {
            Literal(a_) => a == a_,
            Interval(_, _) => false,
        },
        Interval(a, b) => match int2 {
            Literal(_) => false,
            Interval(a_, b_) => a == a_ && b == b_,
        },
    };

    return res;
}

#[allow(unused)]
pub fn interval_vec_eq(vec1: Vec<Intervals>, vec2: Vec<Intervals>) -> bool {
    let l1 = vec1.len();
    let l2 = vec2.len();

    if l1 != l2 {
        return false;
    };

    for i in 0..l1 {
        if !interval_eq(vec1[i].clone(), vec2[i].clone()) {
            return false;
        }
    }

    return true;
}

#[allow(unused)]
pub fn permutations(v: &[usize]) -> Vec<Vec<usize>> {
    if v.len() == 0 {
        vec![]
    } else if v.len() == 1 {
        vec![v.to_vec()]
    } else {
        permutations(&v[1..])
            .iter()
            .map(|p| {
                let mut perms = vec![];
                for i in 0..p.len() + 1 {
                    let mut perm = p.clone();
                    perm.insert(i, v[0]);
                    perms.push(perm);
                }
                perms
            })
            .flatten()
            .collect()
    }
}
