use types::*;
use types::Formula::*;
use types::Regex::*;
use std::collections::HashSet;

use types::calculate_hash;

pub fn extract_subformulas(f: Formula) -> HashSet<Formula> { 
    let mut h = HashSet::new();
    h.insert(f.clone());

    match f.clone() {
        Fact(_, _) => (),
        Not(subf) => {
            h = union_subformulas(*subf, h);
        },
        And(lhs, rhs) => {
            h = union_subformulas(*lhs, h); 
            h = union_subformulas(*rhs, h);
        },
        Exists(var, subf) => {
            h = union_subformulas(*subf, h);
        }
        Temporal(subf, start, end) => {
            let regex_subs = delta_subregexes(*subf);
            println!("{:?}", regex_subs);
            for elem in regex_subs {
                h.insert(build_temporal(start, end, elem));
            };
        },
        _ => {}
    }

    h
}

fn delta_subregexes(r: Regex) -> HashSet<Regex> {
    let mut h = HashSet::new();
    match r.clone() {
        Stub => {h.insert(build_eval(build_true()));},
        Eval(_) => (), // TODO: implement subformulas inside temporal operators
        Union(lhs, rhs) => {
            let lhs_subs = delta_subregexes(*lhs);
            let rhs_subs = delta_subregexes(*rhs);
            let tmp = union_regex(lhs_subs, rhs_subs);
            h = union_regex(tmp, h);
        },
        Concat(lhs, rhs) => {
            let rhs_subs = delta_subregexes(*rhs);
            let part_1 = rhs_subs.into_iter().map(|x| build_concat(*lhs.clone(), x.clone())).collect();
            let part_2 = delta_subregexes(*lhs);
            let tmp = union_regex(part_1, part_2);
            h = union_regex(tmp, h);
            
        },
        Multi(r) => {
            let f_subs = delta_subregexes((*r).clone());
            for elem in f_subs {
                h.insert(build_concat(build_multi((*r).clone()), elem));
            }
        },
        _ => ()
    }
    h
}

fn union_subformulas(subf: Formula, h: HashSet<Formula>) -> HashSet<Formula> {
    let subformulas = extract_subformulas(subf);
    union_formula(subformulas, h)
}

fn union_regex(lhs: HashSet<Regex>, rhs: HashSet<Regex>) -> HashSet<Regex> {
    lhs.union(&rhs).map(|x| x.clone()).collect()
}

fn union_formula(lhs: HashSet<Formula>, rhs: HashSet<Formula>) -> HashSet<Formula> {
    lhs.union(&rhs).map(|x| x.clone()).collect()
}

#[cfg(test)]
mod tests {
    use types::*;
    use types::Formula::*;
    use std::collections::HashSet;
    use subformula_extractor::extract_subformulas;
   
    macro_rules! TEST_FORMULA {
        () => {build_fact_int("x", vec![1, 2, 3])}
    }

    #[test]
    fn fact_basic() {
        let formula = TEST_FORMULA!();

        let expected_subformulas = &mut HashSet::new();
        expected_subformulas.insert(formula.clone());

        let actual_subformulas = extract_subformulas(formula);

        println!("Expected: {:?}", expected_subformulas);
        println!("Actual:   {:?}", actual_subformulas);
        let h: HashSet<_> = expected_subformulas.symmetric_difference(&actual_subformulas).collect();
        assert_eq!(h.len(), 0);
    }

    #[test]
    fn not_basic() {
        let formula = build_not(TEST_FORMULA!());

        let expected_subformulas = &mut HashSet::new();
        expected_subformulas.insert(formula.clone());
        expected_subformulas.insert(TEST_FORMULA!());

        let mut actual_subformulas = extract_subformulas(formula);

        println!("Expected: {:?}", expected_subformulas);
        println!("Actual:   {:?}", actual_subformulas);
        let h: HashSet<_> = expected_subformulas.symmetric_difference(&actual_subformulas).collect();
        assert_eq!(h.len(), 0);
    }

    #[test]
    fn and_basic() {
        let formula = build_and(TEST_FORMULA!(), TEST_FORMULA!());

        let expected_subformulas = &mut HashSet::new();
        expected_subformulas.insert(formula.clone());
        expected_subformulas.insert(TEST_FORMULA!());

        let mut actual_subformulas = extract_subformulas(formula);

        println!("Expected: {:?}", expected_subformulas);
        println!("Actual:   {:?}", actual_subformulas);
        let h: HashSet<_> = expected_subformulas.symmetric_difference(&actual_subformulas).collect();
        assert_eq!(h.len(), 0);
    }

    #[test]
    fn exists_basic() {
        let formula = build_exists("x", TEST_FORMULA!());

        let expected_subformulas = &mut HashSet::new();
        expected_subformulas.insert(formula.clone());
        expected_subformulas.insert(TEST_FORMULA!());

        let mut actual_subformulas = extract_subformulas(formula);

        println!("Expected: {:?}", expected_subformulas);
        println!("Actual:   {:?}", actual_subformulas);
        let h: HashSet<_> = expected_subformulas.symmetric_difference(&actual_subformulas).collect();
        assert_eq!(h.len(), 0);
    }

    #[test]
    fn temporal_basic() {
        let (start, end) = (0, 1);
        let formula = build_temporal(start, end, build_stub());

        let expected_subformulas = &mut HashSet::new();
        expected_subformulas.insert(formula.clone());
        expected_subformulas.insert(build_temporal(start, end, build_eval(build_true())));


        let mut actual_subformulas = extract_subformulas(formula);

        println!("Expected: {:?}", expected_subformulas);
        println!("Actual:   {:?}", actual_subformulas);
        let h: HashSet<_> = expected_subformulas.symmetric_difference(&actual_subformulas).collect();
        assert_eq!(h.len(), 0);
    }

    #[test]
    fn union_basic() {
        let (start, end) = (0, 1);
        let formula = build_temporal(start, end, build_union(build_stub(), build_stub()));

        let expected_subformulas = &mut HashSet::new();
        expected_subformulas.insert(formula.clone());
        expected_subformulas.insert(build_temporal(start, end, build_eval(build_true())));

        let mut actual_subformulas = extract_subformulas(formula);

        println!("Expected: {:?}", expected_subformulas);
        println!("Actual:   {:?}", actual_subformulas);

        let h: HashSet<_> = expected_subformulas.symmetric_difference(&actual_subformulas).collect();
        assert_eq!(h.len(), 0);
    }

    #[test]
    fn concat_basic() {
        let (start, end) = (0, 1);
        let formula = build_temporal(start, end, build_concat(build_stub(), build_stub()));

        let mut expected_subformulas = HashSet::new();
        expected_subformulas.insert(formula.clone());
        expected_subformulas.insert(build_temporal(start, end, build_eval(build_true())));
        expected_subformulas.insert(build_temporal(start, end, build_concat(build_stub(), build_eval(build_true()))));
        
        let mut actual_subformulas = extract_subformulas(formula);

        println!("Expected: {:?}", expected_subformulas);
        println!("Actual:   {:?}", actual_subformulas);

        let h: HashSet<_> = expected_subformulas.symmetric_difference(&actual_subformulas).collect();
        assert_eq!(h.len(), 0);
    }

    #[test]
    fn multi_basic() {
        let (start, end) = (0, 1);
        let formula = build_temporal(start, end, build_multi(build_stub()));

        let mut expected_subformulas = HashSet::new();
        expected_subformulas.insert(formula.clone());
        expected_subformulas.insert(build_temporal(start, end, build_concat(build_multi(build_stub()), build_eval(build_true()))));

        let mut actual_subformulas = extract_subformulas(formula);

        println!("Expected: {:?}", expected_subformulas);
        println!("Actual:   {:?}", actual_subformulas);

        let h: HashSet<_> = expected_subformulas.symmetric_difference(&actual_subformulas).collect();
        assert_eq!(h.len(), 0);
    }
}
