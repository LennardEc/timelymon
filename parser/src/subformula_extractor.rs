use types::*;
use types::Formula::*;
use types::Regex::*;
use dependency::Dependency;
use std::collections::HashSet;
use std::collections::HashMap;
use std::hash::Hash;
use constants::INFINITY;
use types::calculate_hash;

pub fn build_dependency_graph(f: Formula, h: &mut HashMap<u64, Dependency>) -> u64 { 
//    loop {
    let mut formula_dep = Dependency::new(f.clone(), HashSet::new(), HashSet::new());
            match f.clone() {
                Fact(_, _) => (),
                Not(subf) | Exists(_, subf) => {
                    let mut dependency = build_dependency_graph(*subf, h);
                    let mut dependencies = HashSet::new();
                    dependencies.insert(dependency);
                    formula_dep = Dependency::new(f, dependencies, HashSet::new());
                },
                Conj(lhs, rhs) => {
                    let mut dependency1 = build_dependency_graph(*lhs, h); 
                    let mut dependency2 = build_dependency_graph(*rhs, h); 
                    let mut dependencies = HashSet::new();
                    dependencies.insert(dependency1);
                    dependencies.insert(dependency2);
                    formula_dep = Dependency::new(f, dependencies, HashSet::new());
                },
                Temporal(r, start, end) => {
//                    extract_regex_subformulas(*r, start, end, &mut new_h);
                },
                _ => ()
            }
    let hash = formula_dep.calculate_hash();
    h.insert(formula_dep.calculate_hash(), formula_dep);
    return hash;

//        let difference: HashSet<Formula> = new_h.difference(&h).map(|x| x.clone()).collect();
        
//        if difference.len() == 0 {
//            break;
//        } else {
//            union(h, difference);
//            new_h.clear();
//        }
//    }
}

// /// Extracts all subformulas of the 'r' regex and builds temporal formulas which are then added to the 'h' hash set.
// pub fn extract_regex_subformulas(r: Regex, start: i32, end: i32, h: &mut HashSet<Formula>) {
//     let regex_subs = extract_subregexes(r, h);
// 
//     let mut s = start;
//     let mut e = end;
//     
//     // Create all the interval subformulas of f.
//     for r in regex_subs.clone() {
//         loop {
//             h.insert(build_temporal((r).clone(), s, e));
//             if (s == 0 && (e == 0 || e == INFINITY)) {
//                 break;
//             } else if s > 0  {
//                 s = s - 1;
//             } 
//             
//             if e != INFINITY {
//                 e = e - 1;
//             }
//         }
//     }
// }
// 
// /// Extracts all subregexes of the 'r' regex in a one step delta computation (See the mfodl paper). If there are any subformulas (from the 'eval' regex,
// /// it adds these subformulas to the 'h' hash set. All subregexes are returned in a hash set)
// pub fn extract_subregexes(r: Regex, h_f: &mut HashSet<Formula>) -> HashSet<Regex> {
//     let mut h = HashSet::new();
//     match r.clone() {
//         Stub => {h.insert(build_eval(build_true()));},
//         Eval(f) => {
//             extract_subformulas(*f, h_f);
//         }, 
//         Union(lhs, rhs) => {
//             let mut lhs_subs = extract_subregexes(*lhs, h_f);
//             let rhs_subs = extract_subregexes(*rhs, h_f);
//             union(&mut lhs_subs, rhs_subs);
//             union(&mut h, lhs_subs);
//         },
//         Concat(lhs, rhs) => {
//             let rhs_subs = extract_subregexes(*rhs, h_f);
//             let mut part_1 = rhs_subs.into_iter().map(|x| build_concat(*lhs.clone(), x.clone())).collect();
//             let part_2 = extract_subregexes(*lhs, h_f);
//             union(&mut part_1, part_2);
//             union(&mut h, part_1);
//             
//         },
//         Multi(r) => {
//             let f_subs = extract_subregexes((*r).clone(), h_f);
//             for elem in f_subs {
//                 h.insert(build_concat(build_multi((*r).clone()), elem));
//             }
//         },
//         _ => ()
//     }
//     h
// }

/// Local implementation of the union operator. This is because the built-in union operator seems
/// unnecessarily complicated for our needs and its use makes the code a bit messy with lots of
/// duplication.
fn union<T: Eq + Hash>(lhs: &mut HashSet<T>, rhs: HashSet<T>) {
    for elem in rhs {
        lhs.insert(elem);
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use types::*;
    use types::Formula::*;
    use constants::{INFINITY, DEFAULT_START_TIME};
   
    macro_rules! TEST_FORMULA {
        () => {build_fact_int("x", vec![1, 2, 3])}
    }

//     fn test(f: Formula, expected: HashSet<Formula>) {
//         let mut actual = HashSet::new();
//         extract_subformulas(f, &mut actual);
// 
//         let mut i = 0;
// 
//         println!("\nExpected:");
//         for elem in expected.clone() {
//             println!("  {}. {}", i, elem.to_string());
//             i += 1
//         }
// 
//         i = 0;
//         println!("Actual:");
//         for elem in actual.clone() {
//             println!("  {}. {}", i, elem.to_string());
//             i += 1
//         }
// 
//         let h: HashSet<_> = expected.symmetric_difference(&actual).collect();
//         assert_eq!(h.len(), 0);
//         
//     }
// 
//     #[test]
//     fn fact_basic() {
//         let formula = TEST_FORMULA!();
// 
//         let mut expected_subformulas = HashSet::new();
//         expected_subformulas.insert(formula.clone());
// 
//         test(formula, expected_subformulas);
//     }
// 
//     #[test]
//     fn not_basic() {
//         let formula = build_not(TEST_FORMULA!());
// 
//         let mut expected_subformulas = HashSet::new();
//         expected_subformulas.insert(formula.clone());
//         expected_subformulas.insert(TEST_FORMULA!());
// 
//         test(formula, expected_subformulas);
//     }
// 
//     #[test]
//     fn and_basic() {
//         let formula = build_conj(TEST_FORMULA!(), TEST_FORMULA!());
// 
//         let mut expected_subformulas = HashSet::new();
//         expected_subformulas.insert(formula.clone());
//         expected_subformulas.insert(TEST_FORMULA!());
// 
//         test(formula, expected_subformulas); 
//     }
// 
//     #[test]
//     fn exists_basic() {
//         let formula = build_exists("x", TEST_FORMULA!());
// 
//         let mut expected_subformulas = HashSet::new();
//         expected_subformulas.insert(formula.clone());
//         expected_subformulas.insert(TEST_FORMULA!());
// 
//         test(formula, expected_subformulas);        
//     }
// 
//     #[test]
//     fn temporal_basic() {
//         let formula = build_temporal(build_stub(), DEFAULT_START_TIME, INFINITY);
// 
//         let mut expected_subformulas = HashSet::new();
//         expected_subformulas.insert(formula.clone());
//         expected_subformulas.insert(build_temporal(build_eval(build_true()), DEFAULT_START_TIME, INFINITY));
//         expected_subformulas.insert(build_true());
// 
//         test(formula, expected_subformulas); 
//     }
// 
//     #[test]
//     fn eval_basic() {
//         let formula = build_temporal(build_eval(TEST_FORMULA!()), DEFAULT_START_TIME, INFINITY);
// 
//         let mut expected_subformulas = HashSet::new();
//         expected_subformulas.insert(formula.clone());
//         expected_subformulas.insert(TEST_FORMULA!());
// 
//         test(formula, expected_subformulas); 
//     }
// 
//     #[test]
//     fn union_basic() {
//         let formula = build_temporal(build_union(build_stub(), build_stub()), DEFAULT_START_TIME, INFINITY);
// 
//         let mut expected_subformulas = HashSet::new();
//         expected_subformulas.insert(formula.clone());
//         expected_subformulas.insert(build_temporal(build_eval(build_true()), DEFAULT_START_TIME, INFINITY));
//         expected_subformulas.insert(build_true());
// 
//         test(formula, expected_subformulas); 
//     }
// 
//     #[test]
//     fn concat_basic() {
//         let formula = build_temporal(build_concat(build_stub(), build_stub()), DEFAULT_START_TIME, INFINITY);
// 
//         let mut expected_subformulas = HashSet::new();
//         expected_subformulas.insert(formula.clone());
//         expected_subformulas.insert(build_temporal(build_eval(build_true()), DEFAULT_START_TIME, INFINITY));
//         expected_subformulas.insert(build_temporal(build_concat(build_stub(), build_eval(build_true())), DEFAULT_START_TIME, INFINITY));
//         expected_subformulas.insert(build_true());
//         
//         test(formula, expected_subformulas);
//     }
// 
//     #[test]
//     fn multi_basic() {
//         let formula = build_temporal(build_multi(build_stub()), DEFAULT_START_TIME, INFINITY);
// 
//         let mut expected_subformulas = HashSet::new();
//         expected_subformulas.insert(formula.clone());
//         expected_subformulas.insert(build_temporal(build_concat(build_multi(build_stub()), build_eval(build_true())), DEFAULT_START_TIME, INFINITY));
//         expected_subformulas.insert(build_true());
// 
//         test(formula, expected_subformulas); 
//     }
// 
//     #[test]
//     fn complex() {
//         // c(f) && ~<o(f)?.(@.true?)*|
//         
//         let open = build_fact("open", vec!["file"]);
//         let close = build_fact("close", vec!["file"]);
//         let eval_open = build_eval(open.clone());
//         let eval_open_con_multi_stub = 
//             build_concat(eval_open.clone(), build_multi(build_stub()));
//         let temporal_eval_open_con_multi_stub =
//             build_temporal(eval_open_con_multi_stub, DEFAULT_START_TIME, INFINITY);
// 
//         let formula = 
//             build_conj(
//                 close.clone(), 
//                 build_not(
//                     build_temporal(
//                         build_concat(
//                             eval_open.clone(),
//                             build_multi(
//                                 build_concat(
//                                     build_stub(),
//                                     build_eval(build_true())
//                                 ))), 
//                         DEFAULT_START_TIME, 
//                         INFINITY)));
// 
//         let mut expected_subformulas = HashSet::new();
//         expected_subformulas.insert(formula.clone());
//         expected_subformulas.insert(build_true());
//         expected_subformulas.insert(open);
//         expected_subformulas.insert(close);
//         expected_subformulas.insert(temporal_eval_open_con_multi_stub.clone());
//         expected_subformulas.insert(build_not(temporal_eval_open_con_multi_stub));
//         expected_subformulas.insert(
//             build_temporal(
//                 build_concat(
//                     eval_open, 
//                     build_concat(
//                         build_multi(
//                             build_stub()), 
//                         build_eval(
//                             build_true()))), 
//                 DEFAULT_START_TIME, 
//                 INFINITY));
// 
//         test(formula, expected_subformulas);
//     }
}
