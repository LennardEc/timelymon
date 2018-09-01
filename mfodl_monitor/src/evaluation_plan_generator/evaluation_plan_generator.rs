use std::fmt;
use std::collections::HashMap;

use timeunits::*;
use timeunits::TP::*;
use parser::formula_syntax_tree::*;
use parser::formula_syntax_tree::Formula::*;
use parser::formula_syntax_tree::Regex::*;

use evaluation_plan_generator::evaluation_plan_generator::Expr::*;

#[derive(Debug, PartialEq, Eq, Clone, Ord, PartialOrd, Hash)]
pub enum Expr {
    FULL,
    EMPTY,
    // This is a table in the monitor corresponding to a single subformula
    Assign(TP, Box<Formula>),
    Join(Box<Expr>, Box<Expr>),
    UnionJoin(Box<Expr>, Box<Expr>),
    // This is a table with all columns from the subexpression, but the column
    // specified by the string is omitted.
    Project(String, Box<Expr>),
    Filter(String, Arg, Box<Expr>),
    NegFilter(String, Arg, Box<Expr>),
    Antijoin(Box<Expr>, Box<Expr>),
    Temporal(Box<Vec<(TS, Expr)>>),
    Error(String)
}

impl fmt::Display for Expr {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let mut s = String::new();

        match self.clone() {
            FULL => s.push_str(&"FULL"),
            EMPTY => s.push_str(&"EMPTY"),
            Assign(timepoint, formula) => {
                s.push_str(&format!("A({}, {})",
                                    timepoint.to_string(),
                                    formula.to_string()));
            },
            UnionJoin(lhs, rhs) => {
                s.push_str(&format!("UnionJoin({}, {})",
                                    lhs.to_string(),
                                    rhs.to_string()));
            },
            Join(lhs, rhs) => {
                s.push_str(&format!("Join({}, {})",
                                    lhs.to_string(),
                                    rhs.to_string()));
            },
            Project(var, expr) => {
                s.push_str(&format!("Cut column {} from {}", var, expr.to_string()));
            },
            Antijoin(lhs, rhs) => {
                s.push_str(&format!("Antijoin({}, {})",
                                    lhs.to_string(),
                                    rhs.to_string()));
            },
            Filter(var, val, expr) => {
                s.push_str(&format!("Filter all {} != {} from {}", var, val,
                                    expr.to_string()));
            },
            NegFilter(var, val, expr) => {
                s.push_str(&format!("Filter all {} == {} from {}", var, val,
                                    expr.to_string()));
            },
            Expr::Temporal(plans) => {
                plans.clone().into_iter().for_each(|(ts, expr)| {
                    s.push_str(&format!("{:?}: {:?}\n", ts.to_string(), expr.to_string()));
                })
            },
            Error(message) => s.push_str(&message)
        }
        write!(f, "{}", s)
    }
}

pub fn generate_evaluation_plan(f: &Formula) -> Expr {
    match f.clone() {
        Formula::Temporal(_, _) => {
            generate_temporal_evaluation_plan(f.clone())
        },
        _ => {
            generate_boolean_evaluation_plan(f.clone())
        }
    
    }
}


fn generate_boolean_evaluation_plan(f: Formula) -> Expr {
    match f.clone() {
        True => FULL,
        False => EMPTY,
        Fact(_, _) => build_assignment(CURR, f),
        Not(_subf) => Error(format!("Error while generating an evaluation plan
                                    for {}. It is not allowed to have a negation
                                    formula which is not in the form of A&&~B.",
                                    f.to_string())),
        Conj(lhs, rhs) => {
            let lhs_expr = build_assignment(CURR, *lhs);
            match *rhs.clone() {
                Equals(var, val) => {
                    build_filter(var, *val, lhs_expr)
                },
                NotEquals(var, val) => {
                    build_neg_filter(var, *val, lhs_expr)
                },
                _ => {
                    let rhs_expr = build_assignment(CURR, *rhs);
                    build_join(lhs_expr, rhs_expr)
                }
            }
        },
        AntiConj(lhs, rhs) => {
            let lhs_expr = build_assignment(CURR, *lhs);
            let rhs_expr = build_assignment(CURR, *rhs);

            build_antijoin(lhs_expr, rhs_expr)
        },
        Exists(var, subf) => {
            let subf_expr = build_assignment(CURR, *subf);
            build_neg_projection(var, subf_expr)
        },
        Formula::Temporal(_r, _interval) => {
            Error(format!("Expected boolean formula for evaluation plan
                          generation, but got: {}", f.to_string()))
        },
        _ => Error(format!("Unrecognised formula for boolean evaluation plan
                            generation: {:?}", f))
    }
}

fn generate_temporal_evaluation_plan(f: Formula) -> Expr {
    let mut plans = Vec::new();
    match f.clone() {
        Formula::Temporal(r, interval) => {
            let lhs = if interval.start == TS::new(0) {
                e((*r).clone())
            } else {
                EMPTY
            };

            let mut int = interval.clone();
            let mut diff = TS::new(0);

            plans.push((TS::flag(1), lhs.clone()));
            loop {
                let rhs = d(*r.clone(), &|t| {
                        build_assignment(TP::PREV,
                                         build_temporal(t, 
                                                        interval.start - diff,
                                                        interval.end - diff))
                    });
               
                let expr = build_union(lhs.clone(), rhs.clone());
                
                // We want to end the cycle for end == infinity earlier to avoid
                // a small duplication where the evaluation plan when diff is
                // highest is the same as when we put it in with infinity()
                if int.start == TS::new(0) && int.end == TS::infinity() {
                    // We want to put this in to cover the case where the
                    // time difference is bigger than any of the registered
                    // diffs, but there are still events in the past in the
                    // infinity that would match.
                    plans.push((TS::infinity(), expr));
                    break;
                }
                
                plans.push((diff, expr.clone()));
 
                // Break the loop when we have reached the bottom of the
                // iteration, which is when the time interval is [0, 0]
                if int.start == TS::new(0) && int.end == TS::new(0) {
                    break;
                }
                
                int -= 1;
                diff += 1;
            }
        },
        _ => {
            plans.push((TS::infinity(), generate_boolean_evaluation_plan(f)));
        }
    }

    build_temporal_plan(plans)
}

fn e(r: Regex) -> Expr {
    match r.clone() {
        Stub => EMPTY,
        Eval(f) => Assign(TP::CURR, f),
        Union(lhs, rhs) => {
            let lhs_expr = e(*lhs);
            let rhs_expr = e(*rhs);

            build_union(lhs_expr, rhs_expr)
        },
        Concat(lhs, rhs) => {
            let lhs_expr = e(*lhs);
            let rhs_expr = e(*rhs);

            build_join(lhs_expr, rhs_expr)
        },
        Multi(_r) => FULL,
        _ => Error(format!("Unrecognised regex: {:?}", r.to_string()))
    }
}

fn d(r: Regex, kappa: &Fn(Regex) -> Expr) -> Expr {

    match r.clone() {
        Stub => kappa(build_eval(build_true())),
        Eval(_f) => EMPTY,
        Union(lhs, rhs) => {
            let lhs_expr = d(*lhs, kappa.clone());
            let rhs_expr = d(*rhs, kappa);
            build_union(lhs_expr, rhs_expr)
        },
        Concat(lhs, rhs) => {
            let fst_expr = d(*rhs.clone(), &|t| kappa(build_concat((*lhs).clone(), t)));
            let snd_expr = e(*rhs);
            let trd_expr = d(*lhs, kappa);

            build_union(fst_expr, build_join(snd_expr, trd_expr))
        },
        Multi(reg) => {
            d((*reg).clone(), &|t| kappa(build_concat(build_multi((*reg).clone()), t)))
        },
        _ => Error(format!("Unrecognised regex: {:?}", r.to_string()))
    }
}

fn build_union(lhs: Expr, rhs: Expr) -> Expr {
    if !cfg!(feature = "optimise_evaluation") {
        match (lhs, rhs) {
            (FULL, _) | (_, FULL) => FULL,
            (expr, EMPTY) | (EMPTY, expr) => expr,
            (lhs, rhs)  => {
                if lhs == rhs {
                    lhs
                } else {
                    UnionJoin(Box::new(lhs), Box::new(rhs))
                }
            }
        }
    } else {
        UnionJoin(Box::new(lhs), Box::new(rhs))
    }
}

fn build_join(lhs: Expr, rhs: Expr) -> Expr {
    if !cfg!(feature = "optimise_evaluation") {
        match (lhs, rhs) {
            (EMPTY, _) | (_, EMPTY) => EMPTY,
            (FULL, expr) | (expr, FULL) => expr,
            (lhs, rhs)  => {
                if lhs == rhs {
                    return lhs;
                }

                Join(Box::new(lhs), Box::new(rhs))
            }
        }
    } else {
        Join(Box::new(lhs), Box::new(rhs))
    }
}

fn build_neg_projection(var: String, expr: Expr) -> Expr {
    Project(var, Box::new(expr))
}

fn build_antijoin(lhs: Expr, rhs:Expr) -> Expr {
    Antijoin(Box::new(lhs), Box::new(rhs))
}

fn build_assignment(i: TP, f: Formula) -> Expr {
    if !cfg!(feature = "optimise_evaluation") {
        match f.clone() {
            True => FULL,
            False => EMPTY,
            _ => Assign(i, Box::new(f))
        }
    } else {
        Assign(i, Box::new(f))
    }
}

fn build_filter(var: String, val: Arg, expr: Expr) -> Expr {
    Filter(var, val, Box::new(expr))
}

fn build_neg_filter(var: String, val: Arg, expr: Expr) -> Expr {
    NegFilter(var, val, Box::new(expr))
}

fn build_temporal_plan(plans: Vec<(TS, Expr)>) -> Expr {
    Expr::Temporal(Box::new(plans))
}

#[cfg(test)]
mod tests {
    use super::*;
    use timeunits::TS;

    fn test_bool_formula(f: Formula, expected: Expr) {
        let actual = generate_evaluation_plan(&f);

        assert_eq!(expected, actual);
    }

    fn test_temporal(f: Formula, expected: HashMap<TS, Expr>) {
    
        let mut expected_vec = Vec::new();

        expected.clone().into_iter().for_each(|pair| {
            expected_vec.push(pair);
        });

        expected_vec.sort();

        let actual_plan = generate_evaluation_plan(&f);
        if let Expr::Temporal(mut actual) = actual_plan {
            actual.sort();
            assert_eq!(expected_vec, *actual);
        } else {
            for (ts, plan) in expected {
                test_bool_formula(f.clone(), plan)
            }
        }
    }

    #[test]
    fn fact_plan() {
        let f = TEST_FORMULA!();

        let expected = build_assignment(TP::CURR, f.clone());

        test_bool_formula(f, expected);
    }

    #[test]
    fn conj_plan() {
        let lhs = TEST_FORMULA!(x => 1);
        let rhs = TEST_FORMULA!(x => 2);

        let f = build_conj(lhs.clone(), rhs.clone()); 

        let expected = build_join(build_assignment(TP::CURR, lhs),
                                  build_assignment(TP::CURR, rhs));

        test_bool_formula(f, expected)
    }

    #[test]
    fn exists_plan() {
        let subf = TEST_FORMULA!();
        let f = build_exists("x".into(), subf.clone());

        let expected = build_neg_projection("x".into(), 
                                build_assignment(TP::CURR, subf));

        test_bool_formula(f, expected)
    }

    #[test]
    fn conj_neg_plan() {
        let lhs = TEST_FORMULA!(x => 1);
        let rhs = TEST_FORMULA!(x => 2);

        let f = build_conj(lhs.clone(), build_not(rhs.clone()));

        let expected = build_antijoin(build_assignment(TP::CURR, lhs), 
                                      build_assignment(TP::CURR, rhs));

        test_bool_formula(f, expected);
    }

    #[test]
    fn conj_temporal_plan() {
        let lhs = TEST_FORMULA!();
        let rhs = build_temporal(build_stub(), START_TIME!(), END_TIME!());

        let f = build_conj(lhs.clone(), rhs.clone());

        let expected = build_join(build_assignment(TP::CURR, lhs),
                                  build_assignment(TP::CURR, rhs));

        test_bool_formula(f, expected);
    }

    #[test]
    fn temporal_stub_prev() {
        let f = build_temporal(build_stub(), TS::new(2), TS::new(3));

        let mut expected = HashMap::new();
        expected.insert(TS::flag(1), EMPTY);
        expected.insert(TS::new(0), build_assignment(PREV, build_true()));
        expected.insert(TS::new(1), build_assignment(PREV, build_true()));
        expected.insert(TS::new(2), build_assignment(PREV, build_true()));
        expected.insert(TS::new(3), build_assignment(PREV, build_true()));

        test_temporal(f, expected)
    }


    #[test]
    fn temporal_eval_plan_starting_at_zero() {
        let f = build_temporal(build_eval(TEST_FORMULA!()), TS::new(0), TS::new(2));
        let mut expected = HashMap::new();
        expected.insert(TS::infinity(), build_assignment(TP::CURR,
                                                         TEST_FORMULA!()));

        test_temporal(f, expected)
    }
 
    #[test]
    fn temporal_eval_plan_starting_at_one() {
        let f = build_temporal(build_eval(TEST_FORMULA!()), TS::new(1), TS::new(2));
        let mut expected = HashMap::new();
        expected.insert(TS::new(0), EMPTY);
        expected.insert(TS::new(1), EMPTY);
        expected.insert(TS::new(2), EMPTY);
        expected.insert(TS::flag(1), EMPTY);

        test_temporal(f, expected)
    }
    
    #[test]
    fn complex() {
    // This is the example from the mfodl paper:
        //   <open('file')?.(@.true?)*|
        let fact = build_fact("open".into(), vec!["file".into()]);
        let f = build_temporal(
            build_concat(build_eval(fact.clone()),
                         build_multi(build_concat(build_stub(),
                                                  build_eval(build_true())))),
            TS::new(0),
            TS::infinity());

        let tmp = build_temporal(build_concat(build_eval(fact.clone()),
                                              build_multi(build_stub())), 
                                 TS::new(0), 
                                 TS::infinity());
        let expected_expr = 
            super::build_union(
                        build_assignment(CURR, fact.clone()), 
                        build_assignment(PREV, tmp));

        let mut expected = HashMap::new();
        expected.insert(TS::flag(1), build_assignment(CURR, fact));
        expected.insert(TS::infinity(), expected_expr.clone());

        test_temporal(f, expected)
    }

    #[test]
    fn sliding_window_temporal_plan() {
        let f = build_temporal(build_concat(build_eval(TEST_FORMULA!()),
                                            build_stub()),
                               TS::new(1),
                               TS::new(2));

        let mut expected = HashMap::new();
        expected.insert(TS::new(0),
                        build_assignment(PREV,build_temporal(
                                                    build_eval(TEST_FORMULA!()),
                                                    TS::new(1),
                                                    TS::new(2))));
        expected.insert(TS::new(1), build_assignment(PREV, TEST_FORMULA!()));
        expected.insert(TS::new(2), build_assignment(PREV, TEST_FORMULA!()));
        expected.insert(TS::flag(1), EMPTY);

        test_temporal(f, expected)
    }

    #[test]
    fn zero_to_infinity_temporal_past() {
        let f = build_temporal(build_concat(build_eval(TEST_FORMULA!()),
                                            build_stub()),
                               TS::new(0),
                               TS::infinity());

        let mut expected = HashMap::new();
        expected.insert(TS::flag(1), EMPTY);
        expected.insert(TS::infinity(), build_assignment(PREV, TEST_FORMULA!()));

        test_temporal(f, expected)
    }

    #[test]
    fn two_to_infinity() {
        let f = build_temporal(build_concat(build_eval(TEST_FORMULA!()),
                                            build_stub()),
                               TS::new(2),
                               TS::infinity());

        let mut expected = HashMap::new();
        expected.insert(TS::flag(1), EMPTY);
        expected.insert(TS::new(0), build_assignment(PREV,
                       build_temporal(build_eval(TEST_FORMULA!()),
                                      TS::new(2),
                                      TS::infinity())));
        expected.insert(TS::new(1), build_assignment(PREV,
                       build_temporal(build_eval(TEST_FORMULA!()),
                                      TS::new(1),
                                      TS::infinity())));
        expected.insert(TS::infinity(), build_assignment(PREV,
                       build_temporal(build_eval(TEST_FORMULA!()),
                                      TS::new(0),
                                      TS::infinity())));

        test_temporal(f, expected)
    }
}
