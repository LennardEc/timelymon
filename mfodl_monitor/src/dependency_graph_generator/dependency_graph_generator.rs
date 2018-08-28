use std::hash::Hash;
use std::collections::HashSet;

use timeunits::*;
use parser::formula_syntax_tree::*;
use parser::formula_syntax_tree::Formula::*;
use parser::formula_syntax_tree::Regex::*;

use dependency_graph_generator::dependency_graph::DependencyGraph;

pub fn build_dependency_graph(f: &Formula) -> DependencyGraph {
    let mut graph = DependencyGraph::new(f.clone());
    populate_dependency_graph(f, &mut graph);

    graph
}

fn populate_dependency_graph(f: &Formula, graph: &mut DependencyGraph) {
    let mut subformulas = vec![];

    match f.clone() {
        Exists(_, subf) => {
            populate_dependency_graph(&*subf, graph);
            subformulas = vec![*subf];
        },
        Conj(lhs, rhs) => {
            populate_dependency_graph(&*lhs, graph);
            subformulas.push(*lhs);
            match *rhs {
                Equals(_, _) | NotEquals(_, _ ) => (),
                _ => {
                    populate_dependency_graph(&*rhs, graph);
                    subformulas.push(*rhs);
                }
            }
        },
        AntiConj(lhs, rhs) => {
            populate_dependency_graph(&*lhs, graph);
            populate_dependency_graph(&*rhs, graph);
            subformulas = vec![*lhs, *rhs];
        },
        Temporal(_, _) => {
            build_temporal_dependency_graph(f, graph);
            return;
        },
        Not(_) | FormulaError(_) => {
            // We do not want to put any dependencies for these operators.
            return;
        },
        _ => ()
    }

    graph.insert(f.clone(), subformulas);
}

/// Creates a temporal dependency. Takes a Temporal formula and populates the
/// dependency graph with all its subformulas.
fn build_temporal_dependency_graph(f: &Formula, graph: &mut DependencyGraph) {
    // Add the formula entry as early as possible to avoid circular
    // dependencies computation.
    graph.insert(f.clone(), vec![]);
    let mut subformulas = vec![];

    match f.clone() {
        Temporal(r, interval) => {
            let (sub_formula_deps, sub_regex_deps) = delta(&*r);

            sub_regex_deps.into_iter()
                .flat_map(|subr| create_sliding_window_formulas(&subr, interval))
                .for_each(|subf| {
                        // Even if there is a circular dependency, we want to
                        // insert subf in the subformulas set, because f might
                        // depend on subf in the previous timepoint.
                        subformulas.push(subf.clone());

                        // Check for circular dependency
                        if graph.contains(&subf) {
                            return;
                        }

                        build_temporal_dependency_graph(&subf, graph);
                });

            sub_formula_deps.into_iter().for_each(|subf| {
                populate_dependency_graph(&subf, graph);
                subformulas.push(subf);
            });
        },
        _ => ()
    }

    graph.update(&f, subformulas);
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
           let mut part_1 = rhs_subrs.into_iter()
               .map(|x| build_concat(*lhs.clone(), x))
               .collect();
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
       _ => {
           panic!("Unrecognised regex when calculating delta function in the
                  subformula extractor: {}", r.to_string());
       }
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
    use constants::get_diff;
    use std::string::ToString;

    fn test(f: Formula, expected: Vec<Formula>) {
        let graph = build_dependency_graph(&f);

        let actual = graph.get_all_subformulas();

        print_test_results(&f, &expected, &actual);

        assert_eq!(get_diff(expected, actual), 0);
    }

    fn test_dependency(f: Formula, expected: Vec<Formula>) {
        let graph = build_dependency_graph(&f);
        let actual = graph.get_formula_dependencies(&f);

        print_test_results(&f, &expected, &actual);

        assert_eq!(get_diff(expected, actual), 0);
    }

    fn print_test_results<F: ToString>(f: &F, expected: &Vec<F>, actual: &Vec<F>) {
        println!("Testing formula: {}\n", f.to_string());

        println!("Expected:");
        expected.clone().iter()
            .enumerate()
            .for_each(|(i, elem)| println!("  {}. {}", i, elem.to_string()));

        println!("Actual:");
        actual.clone().iter()
            .enumerate()
            .for_each(|(i, elem)| println!("  {}. {}", i, elem.to_string()));
    }

    #[test]
    fn fact_basic() {
        let formula = TEST_FORMULA!();

        let mut expected = vec![formula.clone()];

        test(formula, expected);
    }

    #[test]
    fn and_basic() {
        let lhs = TEST_FORMULA!(x => 1);
        let rhs = TEST_FORMULA!(x => 2);
        let formula = build_conj(lhs.clone(), rhs.clone());

        let mut expected = vec![rhs, lhs, formula.clone()];

        test(formula, expected);
    }

    #[test]
    fn exists_basic() {
        let formula = build_exists("x", TEST_FORMULA!());

        let mut expected = vec![formula.clone(), TEST_FORMULA!()];

        test(formula, expected);
    }

    #[test]
    fn temporal_basic() {
        let formula = build_temporal(build_stub(), DEFAULT_START_TIME!(), TS::infinity());

        let mut expected = vec![formula.clone(), build_true()];

        test(formula, expected);
    }

    #[test]
    fn eval_basic() {
        let formula = build_temporal(build_eval(TEST_FORMULA!()),
                                     DEFAULT_START_TIME!(),
                                     TS::infinity());

        let mut expected = vec![formula.clone(), TEST_FORMULA!()];

        test(formula, expected);
    }

    #[test]
    fn union_basic() {
        let formula = build_temporal(build_union(build_stub(), build_stub()),
                                     DEFAULT_START_TIME!(),
                                     TS::infinity());

        let mut expected = vec![formula.clone(), build_true()];

        test(formula, expected);
    }

    #[test]
    fn concat_basic() {
        let formula = build_temporal(build_concat(build_stub(), build_stub()),
                                     DEFAULT_START_TIME!(),
                                     TS::infinity());

        let mut expected = vec![formula.clone(),
                                build_temporal(build_eval(build_true()),
                                               DEFAULT_START_TIME!(),
                                               TS::infinity()),
                                build_temporal(build_concat(build_stub(),
                                                            build_eval(build_true())),
                                               DEFAULT_START_TIME!(),
                                               TS::infinity())];

        test(formula, expected);
    }

    #[test]
    fn multi_basic() {
        let formula = build_temporal(build_multi(build_stub()),
                                                 DEFAULT_START_TIME!(),
                                                 TS::infinity());

        let mut expected = vec![formula.clone(),
                                build_temporal(build_concat(build_multi(build_stub()),
                                                            build_eval(build_true())),
                                               DEFAULT_START_TIME!(),
                                               TS::infinity())];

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

        let formula = build_conj(close.clone(),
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

        let mut expected = vec![formula.clone(), open, close,
            temporal_eval_open_con_multi_stub,
            build_temporal(build_concat(eval_open,
                                        build_concat(build_multi(build_stub()),
                                                     build_eval(build_true()))),
                           DEFAULT_START_TIME!(),
                           TS::infinity())];

        test(formula, expected);
    }

    #[test]
    fn stub_interval() {
        let f = build_temporal(build_stub(), TS::new(0), TS::new(2));

        let mut expected = vec![f.clone(), build_true()];

        test(f, expected);
    }

    #[test]
    fn eval_interval() {
        let f = build_temporal(build_eval(TEST_FORMULA!()), TS::new(0), TS::new(2));

        let mut expected = vec![f.clone(), TEST_FORMULA!()];

        test(f, expected);
    }

    #[test]
    fn eval_complex_interval() {
        let f = build_temporal(build_eval(build_anticonj(TEST_FORMULA!(),
                                                         TEST_FORMULA!())),
                               TS::new(0), TS::new(2));

        let mut expected = vec![f.clone(), TEST_FORMULA!(),
                    build_conj(TEST_FORMULA!(), build_not(TEST_FORMULA!()))];

        test(f, expected);

    }

    #[test]
    fn concat_interval() {
        let f = build_temporal(build_concat(build_stub(), build_stub()),
                               TS::new(0), TS::new(2));

        let mut expected = vec![f.clone(), build_true(),
            build_temporal(build_stub(), TS::new(0), TS::new(2)),
            build_temporal(build_stub(), TS::new(0), TS::new(1)),
            build_temporal(build_stub(), TS::new(0), TS::new(0))];

        test(f, expected);
    }


    #[test]
    fn union_interval() {
        let f = build_temporal(build_union(build_eval(TEST_FORMULA!()),
                                           build_concat(build_stub(), build_stub())),
                               TS::new(0), TS::new(2));

        let mut expected = vec![f.clone(), TEST_FORMULA!(), build_true(),
            build_temporal(build_stub(), TS::new(0), TS::new(2)),
            build_temporal(build_stub(), TS::new(0), TS::new(1)),
            build_temporal(build_stub(), TS::new(0), TS::new(0))];

        test(f, expected);
    }

    #[test]
    fn union_complex_interval() {
        let f = build_temporal(build_union(build_concat(build_eval(TEST_FORMULA!()), build_stub()), build_concat(build_stub(), build_stub())), TS::new(0), TS::new(2));

        let mut expected = vec![f.clone(), build_true(), TEST_FORMULA!(),
            build_temporal(build_stub(), TS::new(0), TS::new(2)),
            build_temporal(build_stub(), TS::new(0), TS::new(1)),
            build_temporal(build_stub(), TS::new(0), TS::new(0)),
            build_temporal(build_eval(TEST_FORMULA!()), TS::new(0), TS::new(2)),
            build_temporal(build_eval(TEST_FORMULA!()), TS::new(0), TS::new(1)),
            build_temporal(build_eval(TEST_FORMULA!()), TS::new(0), TS::new(0))];

        test(f, expected);
    }

    #[test]
    fn multi_basic_interval() {
        let f = build_temporal(build_multi(build_stub()), TS::new(0), TS::new(2));

        let mut expected = vec![f.clone(),
            build_temporal(build_concat(build_multi(build_stub()),
                                        build_eval(build_true())),
                           TS::new(0), TS::new(2)),
            build_temporal(build_concat(build_multi(build_stub()),
                                        build_eval(build_true())),
                           TS::new(0), TS::new(1)),
            build_temporal(build_concat(build_multi(build_stub()),
                                        build_eval(build_true())),
                           TS::new(0), TS::new(0))];

        test(f, expected);
    }

    #[test]
    fn fact_dependencies() {
        let f = TEST_FORMULA!();

        let expected = vec![];

        test_dependency(f, expected);
    }

    #[test]
    fn conj_dependencies() {
        let lhs = TEST_FORMULA!(x => 1);
        let rhs = TEST_FORMULA!(x => 2);
        let f = build_conj(lhs.clone(), rhs.clone());

        let expected = vec![lhs, rhs];

        test_dependency(f, expected);
    }

    #[test]
    fn not_dependencies() {
        let f = build_not(TEST_FORMULA!());

        let expected = vec![];

        test_dependency(f, expected);
    }

    #[test]
    fn exists_dependencies() {
        let f = build_exists("x", TEST_FORMULA!());

        let expected = vec![TEST_FORMULA!()];

        test_dependency(f, expected);
    }

    #[test]
    fn stub_dependencies() {
        let f = build_temporal(build_stub(),
                               DEFAULT_START_TIME!(),
                               DEFAULT_END_TIME!());

        let expected = vec![build_true()];

        test_dependency(f, expected);
    }

    #[test]
    fn eval_dependencies() {
        let f = build_temporal(build_eval(TEST_FORMULA!()),
                               DEFAULT_START_TIME!(),
                               TS::infinity());

        let expected = vec![];

        test_dependency(f, expected);
    }

    #[test]
    fn concat_dependencies() {
        let f = build_temporal(build_concat(build_stub(), build_stub()),
                               DEFAULT_START_TIME!(),
                               TS::infinity());

        let expected = vec![build_true(),
                            build_temporal(build_stub(),
                                           DEFAULT_START_TIME!(),
                                           TS::infinity())];

        test_dependency(f, expected);
    }

    #[test]
    fn concat_eval_stub_dependencies() {
        let f = build_temporal(build_concat(build_eval(TEST_FORMULA!()),
                                            build_stub()),
                               DEFAULT_START_TIME!(),
                               TS::infinity());

        let expected = vec![TEST_FORMULA!(),
                                    build_temporal(build_eval(TEST_FORMULA!()),
                                                   DEFAULT_START_TIME!(),
                                                   TS::infinity())];

        test_dependency(f, expected);
    }

    #[test]
    fn union_dependencies() {
        let lhs = TEST_FORMULA!(x => 1);
        let rhs = TEST_FORMULA!(x => 2);
        let lhs_regex = build_eval(lhs.clone());
        let rhs_regex = build_eval(rhs.clone());

        let f = build_temporal(build_union(lhs_regex, rhs_regex),
                               DEFAULT_START_TIME!(),
                               TS::infinity());

        let expected = vec![lhs, rhs];

        test_dependency(f, expected);
    }

    #[test]
    fn multi_stub_dependencies() {
        let f = build_temporal(build_multi(build_stub()),
                               DEFAULT_START_TIME!(),
                               TS::infinity());

        let expected = vec![f.clone()];

        test_dependency(f, expected);
    }

    #[test]
    fn multi_eval_dependencies() {
        let subf = TEST_FORMULA!(x => 1);
        let f = build_temporal(build_multi(build_eval(subf.clone())),
                               DEFAULT_START_TIME!(),
                               TS::infinity());

        let expected = vec![subf];

        test_dependency(f, expected);
    }
}
