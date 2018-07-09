use types::*;
use types::Formula::*;
use types::Regex::*;
use dependency::Dependency;
use dependency_graph::DependencyGraph;
use std::collections::HashSet;
use std::hash::Hash;
use types::calculate_hash;
use timeunit::*;

pub fn build_dependency_graph(f: &Formula) -> DependencyGraph {
    let mut graph = DependencyGraph::new();
    populate_dependency_graph(f.clone(), &mut graph);

    graph
}

fn populate_dependency_graph(f: Formula, graph: &mut DependencyGraph) -> u64 { 
    let mut formula_dep = Dependency::new_no_dependants(f.clone(), HashSet::new(), HashSet::new());
    
    match f.clone() {
        Fact(_, _) => (),
        Not(subf) | Exists(_, subf) => {
            let mut dependency = populate_dependency_graph(*subf, graph);
            let mut dependencies = HashSet::new();
            dependencies.insert(dependency);
            formula_dep = Dependency::new_no_dependants(f, dependencies, HashSet::new());
        },
        Conj(lhs, rhs) => {
            let mut dependency1 = populate_dependency_graph(*lhs, graph); 
            let mut dependency2 = populate_dependency_graph(*rhs, graph); 
            let mut dependencies = HashSet::new();
            dependencies.insert(dependency1);
            dependencies.insert(dependency2);
            formula_dep = Dependency::new_no_dependants(f, dependencies, HashSet::new());
        },
        Temporal(_, _) => {
            formula_dep = build_temporal_dependency_graph(f, graph);
        },
        _ => ()
    }
    
    graph.insert(formula_dep.clone());
    formula_dep.calculate_hash()
}

/// Creates a temporal dependency. Takes a Temporal formula and calculates all its subformulas and
/// dependencies, putting all subformulas in the 'h' hash map.
/// The final dependency is not added in the hash map
pub fn build_temporal_dependency_graph(f: Formula, graph: &mut DependencyGraph) -> Dependency {
    // Add the formula entry as early as possible to avoid circular dependencies computation
    let mut new_dep = Dependency::new_empty(f.clone());
    graph.insert(new_dep.clone());

    match f.clone() {
        Temporal(r, interval) => {
            let (sub_formula_deps, sub_regex_deps) = delta(&*r);

            let previous = sub_regex_deps.into_iter()
                .flat_map(|subr| create_sliding_window_formulas(&subr, interval))
                .map(|subf| {
                        // Check for circular dependency
                        let f_hash = calculate_hash(&subf);
                        if graph.contains(&f_hash) {
                            return f_hash;    
                        } 

                        let dep = build_temporal_dependency_graph(subf, graph);
                        graph.insert(dep.clone());

                        calculate_hash(&dep)
                }).collect();

            let current = sub_formula_deps.into_iter()
                .map(|f| populate_dependency_graph(f, graph))
                .collect();

            new_dep = Dependency::new_no_dependants(build_temporal(*r, interval.start, interval.end), current, previous);
        },
    _ => ()
    }

    graph.update_dependency(new_dep.clone());
    new_dep
}

/// Calculates the delta function from the mfodl paper
pub fn delta(r: &Regex) -> (HashSet<Formula>, HashSet<Regex>) {
    let mut sub_regexes = HashSet::new();
    let mut sub_formulas = HashSet::new();

    match r.clone() {
        Stub => {
            let dep_regex = build_eval(build_true());
            sub_regexes.insert(dep_regex);
        },
        Eval(f) => {
            sub_formulas.insert(*f);
        }, 
        Union(lhs, rhs) => {
            let (mut lhs_subfs, mut lhs_subrs) = delta(&*lhs);
            let (rhs_subfs, rhs_subrs) = delta(&*rhs);
            union(&mut lhs_subfs, rhs_subfs);
            union(&mut lhs_subrs, rhs_subrs);
            union(&mut sub_regexes, lhs_subrs);
            union(&mut sub_formulas, lhs_subfs);
        },
       Concat(lhs, rhs) => {
           let (rhs_subfs, rhs_subrs) = delta(&*rhs);
           let mut part_1 = rhs_subrs.into_iter().map(|x| build_concat(*lhs.clone(), x)).collect();
           let (lhs_subfs, lhs_subrs) = delta(&*lhs);

           union(&mut part_1, lhs_subrs);
           union(&mut sub_regexes, part_1);
           union(&mut sub_formulas, rhs_subfs);
           union(&mut sub_formulas, lhs_subfs);
       },
       Multi(r) => {
           let (subfs, subrs) = delta(&*r);
           union(&mut sub_formulas, subfs);
           sub_regexes = subrs.into_iter()
               .map(|subr| build_concat(build_multi((*r).clone()), subr))
               .collect();
       },
       _ => ()
    }

    (sub_formulas, sub_regexes)
}

/// Creates temporal formulas with the 'r' regex and interval emulating a sliding window. The
/// starting interval is [start, end] and consequently it decreases in the following manner:
///   for i <= (if end = TS::infinity() then start else end)
///       if (i < start) then start - i else 0, end - i]
/// Precondition:  start < end
fn create_sliding_window_formulas(r: &Regex, interval: TimeInterval) -> Vec<Formula> {
    let mut h = vec![];
    let mut s = interval.start;
    let mut e = interval.end;

    // Create all the interval subformulas of r
    loop {
        let subf = build_temporal((r).clone(), s, e);

        h.push(subf);
   
        if s == TS::new(0) && (e == TS::new(0) || e == TS::infinity()) {
            break;
        } else {
            s -= 1;
            e -= 1;
        }
    }

    h
}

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
    use super::*;
    use std::collections::HashSet;
    use types::*;
    use types::Formula::*;
    use constants;
    use timeunit::*;
   
    macro_rules! TEST_FORMULA {
        () => {build_fact_int("x", vec![1, 2, 3])};
        (x => $e:expr) => {build_fact_int("x", vec![$e])}
    }

    fn test(f: Formula, expected: HashSet<Formula>) {
        let graph = build_dependency_graph(&f);

        let actual = graph.issue_subformulas_set();

        println!("Testing formula: {}\n", f.to_string());

        println!("\nExpected:");
        expected.clone().iter()
            .enumerate()
            .for_each(|(i, elem)| println!("  {}. {}", i, elem.to_string()));
        
        println!("Actual:");
        actual.clone().iter()
            .enumerate()
            .for_each(|(i, elem)| println!("  {}. {}", i, elem.to_string()));

        let h: HashSet<_> = expected.symmetric_difference(&actual).collect();
        assert_eq!(h.len(), 0);
        
    }

    fn test_dependency(f: Formula, expected: Dependency) {
        let graph = build_dependency_graph(&f);
        let actual = graph.peek(calculate_hash(&f)).unwrap_or_else(|| Dependency::error(""));

        assert_eq!(expected, actual);
    }

    #[test]
    fn fact_basic() {
        let formula = TEST_FORMULA!();

        let mut expected = HashSet::new();
        expected.insert(formula.clone());

        test(formula, expected);
    }

    #[test]
    fn not_basic() {
        let formula = build_not(TEST_FORMULA!());

        let mut expected = HashSet::new();
        expected.insert(formula.clone());
        expected.insert(TEST_FORMULA!());

        test(formula, expected);
    }

    #[test]
    fn and_basic() {
        let formula = build_conj(TEST_FORMULA!(), TEST_FORMULA!());

        let mut expected = HashSet::new();
        expected.insert(formula.clone());
        expected.insert(TEST_FORMULA!());

        test(formula, expected); 
    }

    #[test]
    fn exists_basic() {
        let formula = build_exists("x", TEST_FORMULA!());

        let mut expected = HashSet::new();
        expected.insert(formula.clone());
        expected.insert(TEST_FORMULA!());

        test(formula, expected);        
    }

    #[test]
    fn temporal_basic() {
        let formula = build_temporal(build_stub(), DEFAULT_START_TIME!(), TS::infinity());

        let mut expected = HashSet::new();
        expected.insert(formula.clone());
        expected.insert(build_temporal(build_eval(build_true()), DEFAULT_START_TIME!(), TS::infinity()));
        expected.insert(build_true());

        test(formula, expected); 
    }

    #[test]
    fn eval_basic() {
        let formula = build_temporal(build_eval(TEST_FORMULA!()), DEFAULT_START_TIME!(), TS::infinity());

        let mut expected = HashSet::new();
        expected.insert(formula.clone());
        expected.insert(TEST_FORMULA!());

        test(formula, expected); 
    }

    #[test]
    fn union_basic() {
        let formula = build_temporal(build_union(build_stub(), build_stub()), DEFAULT_START_TIME!(), TS::infinity());

        let mut expected = HashSet::new();
        expected.insert(formula.clone());
        expected.insert(build_true());

        test(formula, expected); 
    }

    #[test]
    fn concat_basic() {
        let formula = build_temporal(build_concat(build_stub(), build_stub()), DEFAULT_START_TIME!(), TS::infinity());

        let mut expected = HashSet::new();
        expected.insert(formula.clone());
        expected.insert(build_temporal(build_eval(build_true()), DEFAULT_START_TIME!(), TS::infinity()));
        expected.insert(build_temporal(build_concat(build_stub(), build_eval(build_true())), DEFAULT_START_TIME!(), TS::infinity()));
        
        test(formula, expected);
    }

    #[test]
    fn multi_basic() {
        let formula = build_temporal(build_multi(build_stub()), DEFAULT_START_TIME!(), TS::infinity());

        let mut expected = HashSet::new();
        expected.insert(formula.clone());
        expected.insert(build_temporal(build_concat(build_multi(build_stub()), build_eval(build_true())), DEFAULT_START_TIME!(), TS::infinity()));

        test(formula, expected); 
    }

    #[test]
    fn complex() {
        // c(f) && ~<o(f)?.(@.true?)*|
        
        let open = build_fact("open", vec!["file"]);
        let close = build_fact("close", vec!["file"]);
        let eval_open = build_eval(open.clone());
        let eval_open_con_multi_stub = 
            build_concat(eval_open.clone(), build_multi(build_stub()));
        let temporal_eval_open_con_multi_stub =
            build_temporal(eval_open_con_multi_stub, DEFAULT_START_TIME!(), TS::infinity());

        let formula = 
            build_conj(
                close.clone(), 
                build_not(
                    build_temporal(
                        build_concat(
                            eval_open.clone(),
                            build_multi(
                                build_concat(
                                    build_stub(),
                                    build_eval(build_true())
                                ))), 
                        DEFAULT_START_TIME!(), 
                        TS::infinity())));

        let mut expected = HashSet::new();
        expected.insert(formula.clone());
        expected.insert(open);
        expected.insert(close);
        expected.insert(temporal_eval_open_con_multi_stub.clone());
        expected.insert(build_not(temporal_eval_open_con_multi_stub));
        expected.insert(
            build_temporal(
                build_concat(
                    eval_open, 
                    build_concat(
                        build_multi(
                            build_stub()), 
                        build_eval(
                            build_true()))), 
                DEFAULT_START_TIME!(), 
                TS::infinity()));

        test(formula, expected);
    }

    #[test]
    fn stub_interval() {
        let f = build_temporal(build_stub(), TS::new(0), TS::new(2));
        
        let mut expected = HashSet::new();
        expected.insert(f.clone());
        expected.insert(build_true());

        test(f, expected);
    }

    #[test]
    fn eval_interval() {
        let f = build_temporal(build_eval(TEST_FORMULA!()), TS::new(0), TS::new(2));
        
        let mut expected = HashSet::new();
        expected.insert(f.clone());
        expected.insert(TEST_FORMULA!());
        
        test(f, expected);
    }

    #[test]
    fn eval_complex_interval() {
        let f = build_temporal(build_eval(build_conj(TEST_FORMULA!(), build_not(TEST_FORMULA!()))), TS::new(0), TS::new(2));
        
        let mut expected = HashSet::new();
        expected.insert(f.clone());
        expected.insert(build_conj(TEST_FORMULA!(), build_not(TEST_FORMULA!())));
        expected.insert(build_not(TEST_FORMULA!()));
        expected.insert(TEST_FORMULA!());
        
        test(f, expected);
    
    }

    #[test]
    fn concat_interval() {
        let f = build_temporal(build_concat(build_stub(), build_stub()), TS::new(0), TS::new(2));
        
        let mut expected = HashSet::new();
        expected.insert(f.clone());
        expected.insert(build_temporal(build_stub(), TS::new(0), TS::new(2)));
        expected.insert(build_temporal(build_stub(), TS::new(0), TS::new(1)));
        expected.insert(build_temporal(build_stub(), TS::new(0), TS::new(0)));
        expected.insert(build_true());
        
        test(f, expected);
    }


    #[test]
    fn union_interval() {
        let f = build_temporal(build_union(build_eval(TEST_FORMULA!()), build_concat(build_stub(), build_stub())), TS::new(0), TS::new(2));

        let mut expected = HashSet::new();
        expected.insert(f.clone());
        expected.insert(build_temporal(build_stub(), TS::new(0), TS::new(2)));
        expected.insert(build_temporal(build_stub(), TS::new(0), TS::new(1)));
        expected.insert(build_temporal(build_stub(), TS::new(0), TS::new(0)));
        expected.insert(build_true());
        expected.insert(TEST_FORMULA!());

        test(f, expected);
    }

    #[test]
    fn union_complex_interval() {
        let f = build_temporal(build_union(build_concat(build_eval(TEST_FORMULA!()), build_stub()), build_concat(build_stub(), build_stub())), TS::new(0), TS::new(2));

        let mut expected = HashSet::new();
        expected.insert(f.clone());
        expected.insert(build_temporal(build_stub(), TS::new(0), TS::new(2)));
        expected.insert(build_temporal(build_stub(), TS::new(0), TS::new(1)));
        expected.insert(build_temporal(build_stub(), TS::new(0), TS::new(0)));
        expected.insert(build_true());
        expected.insert(TEST_FORMULA!());
        expected.insert(build_temporal(build_eval(TEST_FORMULA!()), TS::new(0), TS::new(2)));
        expected.insert(build_temporal(build_eval(TEST_FORMULA!()), TS::new(0), TS::new(1)));
        expected.insert(build_temporal(build_eval(TEST_FORMULA!()), TS::new(0), TS::new(0)));

        test(f, expected);
    }

    #[test]
    fn multi_basic_interval() {
        let f = build_temporal(build_multi(build_stub()), TS::new(0), TS::new(2));

        let mut expected = HashSet::new();
        expected.insert(f.clone());
        expected.insert(build_temporal(build_concat(build_multi(build_stub()), build_eval(build_true())), TS::new(0), TS::new(2)));
        expected.insert(build_temporal(build_concat(build_multi(build_stub()), build_eval(build_true())), TS::new(0), TS::new(1)));
        expected.insert(build_temporal(build_concat(build_multi(build_stub()), build_eval(build_true())), TS::new(0), TS::new(0)));

        test(f, expected);
    }

    #[test]
    fn fact_dependencies() {
        let f = TEST_FORMULA!();
        let expected = Dependency::new_empty(f.clone());

        test_dependency(f, expected);
    }

    #[test]
    fn conj_dependencies() {
        let subf = TEST_FORMULA!(x => 4);
        let f = build_conj(TEST_FORMULA!(), subf.clone());
        
        let mut current = HashSet::new();
        current.insert(calculate_hash(&TEST_FORMULA!()));
        current.insert(calculate_hash(&subf));

        let expected = Dependency::new_no_dependants(f.clone(), current, HashSet::new());
        
        test_dependency(f, expected);
    }
    
    #[test]
    fn not_dependencies() {
        let f = build_not(TEST_FORMULA!());
        
        let mut current = HashSet::new();
        current.insert(calculate_hash(&TEST_FORMULA!()));

        let expected = Dependency::new_no_dependants(f.clone(), current, HashSet::new());
        
        test_dependency(f, expected);
    }
    
    #[test]
    fn exists_dependencies() {
        let f = build_exists("x", TEST_FORMULA!());
        
        let mut current = HashSet::new();
        current.insert(calculate_hash(&TEST_FORMULA!()));

        let expected = Dependency::new_no_dependants(f.clone(), current, HashSet::new());
        
        test_dependency(f, expected);
    }
    
    #[test]
    fn stub_dependencies() {
        let f = build_temporal(build_stub(), DEFAULT_START_TIME!(), DEFAULT_END_TIME!());
        
        let mut previous = HashSet::new();
        previous.insert(calculate_hash(&build_true()));

        let expected = Dependency::new_no_dependants(f.clone(), HashSet::new(), previous);
        
        test_dependency(f, expected);
    }
    
    #[test]
    fn eval_dependencies() {
        let f = build_temporal(build_eval(TEST_FORMULA!()), DEFAULT_START_TIME!(), TS::infinity());
        
        let mut current = HashSet::new();
        current.insert(calculate_hash(&TEST_FORMULA!()));

        let expected = Dependency::new_no_dependants(f.clone(), current, HashSet::new());
        
        test_dependency(f, expected);
    }
    
    #[test]
    fn concat_dependencies() {
        let f = build_temporal(build_concat(build_stub(), build_stub()), DEFAULT_START_TIME!(), TS::infinity());
        
        let mut previous = HashSet::new();
        previous.insert(calculate_hash(&build_temporal(build_stub() , DEFAULT_START_TIME!(), TS::infinity())));
        previous.insert(calculate_hash(&build_true()));

        let expected = Dependency::new_no_dependants(f.clone(), HashSet::new(), previous);
        
        test_dependency(f, expected);
    }
    
    #[test]
    fn concat_eval_stub_dependencies() {
        let f = build_temporal(build_concat(build_eval(TEST_FORMULA!()), build_stub()), DEFAULT_START_TIME!(), TS::infinity());
        
        let mut current = HashSet::new();
        current.insert(calculate_hash(&TEST_FORMULA!()));

        let mut previous = HashSet::new();
        previous.insert(calculate_hash(&build_temporal(build_eval(TEST_FORMULA!()) , DEFAULT_START_TIME!(), TS::infinity())));

        let expected = Dependency::new_no_dependants(f.clone(), current, previous);
        
        test_dependency(f, expected);
    }
    
    #[test]
    fn union_dependencies() {
        let lhs = TEST_FORMULA!(x => 4);
        let rhs = TEST_FORMULA!(x => 5);
        let lhs_regex = build_eval(lhs.clone());
        let rhs_regex = build_eval(rhs.clone());

        let f = build_temporal(build_union(lhs_regex, rhs_regex), DEFAULT_START_TIME!(), TS::infinity());
        
        let mut current = HashSet::new();
        current.insert(calculate_hash(&lhs));
        current.insert(calculate_hash(&rhs));


        let expected = Dependency::new_no_dependants(f.clone(), current, HashSet::new());
        
        test_dependency(f, expected);
    }

    #[test]
    fn multi_stub_dependencies() {
        let f = build_temporal(build_multi(build_stub()), DEFAULT_START_TIME!(), TS::infinity());

        let mut previous = HashSet::new();
        previous.insert(calculate_hash(&f.clone()));
        
        let expected = Dependency::new_no_dependants(f.clone(), HashSet::new(), previous);

        test_dependency(f, expected);
    }

    #[test]
    fn multi_eval_dependencies() {
        let subf = TEST_FORMULA!(x => 4);
        let f = build_temporal(build_multi(build_eval(subf.clone())), DEFAULT_START_TIME!(), TS::infinity());

        let mut current = HashSet::new();
        current.insert(calculate_hash(&subf.clone()));
        
        let expected = Dependency::new_no_dependants(f.clone(), current, HashSet::new());

        test_dependency(f, expected);
    }

    #[test]
    fn fact_dependants() {
        let f = TEST_FORMULA!(x => 4);

        let f_parent = build_conj(f.clone(), TEST_FORMULA!());

        let mut expected_dependants = HashSet::new();
        expected_dependants.insert(calculate_hash(&f_parent));

        let expected = Dependency::new(f.clone(), HashSet::new(), HashSet::new(), expected_dependants, HashSet::new());
        
        let graph = build_dependency_graph(&f_parent);

        let actual = graph.peek(calculate_hash(&f)).unwrap_or_else(|| Dependency::error(""));
        
        assert_eq!(expected, actual);
    }

}
