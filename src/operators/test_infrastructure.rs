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

/// Deterministic subsample of `permutations(v)` for the order-sweep tests.
///
/// The property sweeps assert verdict-equality regardless of the arrival ORDER
/// of the lhs/rhs feed, by iterating `permutations(vecs)` (720 orders for a
/// 6-element vec) -- and many nest two such loops, i.e. a 720x720 = 518,400
/// cross-product. Each iteration spins up a fresh `timely::execute` runtime for
/// a microsecond feed, so those spin-ups were ~430s of the suite (the rest is
/// under 5s). Sampling ~45 orders per factor keeps ~2000 order PAIRS per sweep:
/// the identity and full-reverse orders always run (corner regression anchors),
/// then a fixed-seed LCG fills the rest deterministically. A bug that fails on
/// a non-rare fraction f of orders is still caught with near-certainty
/// (1-(1-0.01)^2000 ~= 1); the historical order-sensitivity bugs these tests
/// caught all failed on a non-rare fraction. Set TIMELYMON_FULL_SWEEP=1 to
/// restore the exhaustive product for nightly / pre-release re-validation.
pub fn sampled_perms(v: &[usize]) -> Vec<Vec<usize>> {
    const CAP: usize = 45;
    const SEED: u64 = 0x5EED_0FF1_CE_u64;
    let all = permutations(v);
    if std::env::var_os("TIMELYMON_FULL_SWEEP").is_some() || all.len() <= CAP {
        return all;
    }
    let n = v.len();
    let id: Vec<usize> = (0..n).collect();
    let rev: Vec<usize> = (0..n).rev().collect();
    let mut seen: std::collections::HashSet<Vec<usize>> = std::collections::HashSet::new();
    let mut out: Vec<Vec<usize>> = Vec::with_capacity(CAP);
    for anchor in [id, rev] {
        if seen.insert(anchor.clone()) {
            out.push(anchor);
        }
    }
    let mut x = SEED | 1;
    while out.len() < CAP {
        x = x
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        let idx = (x >> 11) as usize % all.len();
        let cand = all[idx].clone();
        if seen.insert(cand.clone()) {
            out.push(cand);
        }
    }
    out
}
