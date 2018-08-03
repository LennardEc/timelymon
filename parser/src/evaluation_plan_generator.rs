use types::*;
use types::Formula::*;
use types::Regex::*;
use std::clone::Clone;
use timeunit::*;
use timeunit::TP::*;
use evaluation_plan_generator::Expr::*;
use std::fmt;
use std::collections::HashMap;

#[derive(Debug, PartialEq, Eq, Clone, Ord, PartialOrd)]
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
    Error(String)
}

pub struct EvaluationPlanHolder {
    boolean_eval_plans: HashMap<Formula, Expr>,
    temporal_eval_plans: HashMap<Formula, HashMap<TS, Expr>>
}

impl EvaluationPlanHolder {
    pub fn init(formulas: Vec<Formula>) -> EvaluationPlanHolder {
        let mut boolean_eval_plans = HashMap::new();
        let mut temporal_eval_plans = HashMap::new();

        for f in formulas {
            match f.clone() {
                Temporal(_, _) => 
                    calc_temporal_plans(f, &mut temporal_eval_plans),
                FormulaError(_message) => (),
                _ => {
                    boolean_eval_plans.insert(f.clone(), calc_boolean_plan(f));
                }
            }
        }

        EvaluationPlanHolder {boolean_eval_plans, temporal_eval_plans}
    }

    pub fn get_boolean_eval_plan(&self, f: &Formula) -> Expr {
        match f.clone() {
            Temporal(_, _) => Error(format!(
            "Passed temporal expression where boolean was expected: {:?}", f)),
            FormulaError(message) => Error(format!(
                "Error when getting boolean evaluation plan: {:?}", message)),
            _ => self.boolean_eval_plans.get(&f).unwrap().clone()
        }
    }
    
    pub fn get_plans_for_temporal_formula(&self, f: &Formula)
        -> HashMap<TS, Expr> {
        
        self.temporal_eval_plans.get(f).unwrap_or(&HashMap::new()).clone()
    }

    pub fn get_all_plans_for_formula(&self, f: &Formula) -> Vec<(TS, Expr)> {
        let mut res = vec![];
        match f.clone() {
            Temporal(_, _) => {
                self.temporal_eval_plans.get(f).unwrap_or(&HashMap::new())
                    .iter().for_each(|(ts, expr)| { 
                        res.push((ts.clone(), expr.clone()))
                    });
            },
            _ => res.push((TS::infinity(), self.boolean_eval_plans.get(&f).unwrap().clone()))
        };

        res
    }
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
            Error(message) => s.push_str(&message)
        }
        write!(f, "{}", s)
    }
}

pub fn calc_boolean_plan(f: Formula) -> Expr {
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
                Not(subf) => {
                    let rhs_expr = build_assignment(CURR, *subf);
                    build_antijoin(lhs_expr, rhs_expr)
                },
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
        Temporal(_r, _interval) => {
            build_assignment(TP::CURR, f)
        },
        _ => Error(format!("Unrecognised formula for boolean evaluation plan
                            generation: {:?}", f))
    }
}

pub fn calc_temporal_plans(f: Formula, 
                           h: &mut HashMap<Formula, HashMap<TS, Expr>>) {
    match f.clone() {
        Temporal(r, interval) => {
            let lhs = if interval.start == TS::new(0) {
                e((*r).clone())
            } else {
                EMPTY
            };

            let mut int = interval.clone();
            let mut diff = TS::new(0);

            let entry = h.entry(f.clone()).or_insert_with(HashMap::new);

            entry.insert(TS::flag(1), lhs.clone());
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
                    entry.insert(TS::infinity(), expr);
                    break;
                }
                
                entry.insert(diff, expr.clone());
 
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
            println!("Expected a temporal formula but got: {:?}", f);
        }
    }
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
    if cfg!(feature = "optimise_evaluation") {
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
    if cfg!(feature = "optimise_evaluation") {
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
    if cfg!(feature = "optimise_evaluation") {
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

#[cfg(test)]
mod tests {
    use super::*;
    use timeunit::TS;

    fn init_test(f: Formula) -> EvaluationPlanHolder {
        let mut formulas = vec![f];

        EvaluationPlanHolder::init(formulas)
    }

    fn test_bool_formula(f: Formula, expected: Expr, plan_holder: EvaluationPlanHolder) {
        let actual = plan_holder.get_boolean_eval_plan(&f);

        assert_eq!(expected, actual);
    }

    #[test]
    fn fact_plan() {
        let f = TEST_FORMULA!();
        let plan_holder = init_test(f.clone());

        let expected = build_assignment(TP::CURR, f.clone());

        test_bool_formula(f, expected, plan_holder);
    }

    #[test]
    fn conj_plan() {
        let lhs = TEST_FORMULA!(x => 1);
        let rhs = TEST_FORMULA!(x => 2);

        let f = build_conj(lhs.clone(), rhs.clone()); 
        let plan_holder = init_test(f.clone());

        let expected = build_join(build_assignment(TP::CURR, lhs),
                                  build_assignment(TP::CURR, rhs));

        test_bool_formula(f, expected, plan_holder)
    }

    #[test]
    fn exists_plan() {
        let subf = TEST_FORMULA!();
        let f = build_exists("x".into(), subf.clone());
        let plan_holder = init_test(f.clone());

        let expected = build_neg_projection("x".into(), 
                                build_assignment(TP::CURR, subf));

        test_bool_formula(f, expected, plan_holder)
    }

    #[test]
    fn conj_neg_plan() {
        let lhs = TEST_FORMULA!(x => 1);
        let rhs = TEST_FORMULA!(x => 2);

        let f = build_conj(lhs.clone(), build_not(rhs.clone()));
        let plan_holder = init_test(f.clone());

        let expected = build_antijoin(build_assignment(TP::CURR, lhs), 
                                      build_assignment(TP::CURR, rhs));

        test_bool_formula(f, expected, plan_holder);
    }

    #[test]
    fn conj_temporal_plan() {
        let lhs = TEST_FORMULA!();
        let rhs = build_temporal(build_stub(), START_TIME!(), END_TIME!());

        let f = build_conj(lhs.clone(), rhs.clone());
        let plan_holder = init_test(f.clone());

        let expected = build_join(build_assignment(TP::CURR, lhs),
                                  build_assignment(TP::CURR, rhs));

        test_bool_formula(f, expected, plan_holder);
    }

    #[test]
    fn temporal_stub_prev() {
        let f = build_temporal(build_stub(), TS::new(2), TS::new(3));
        let plan_holder = init_test(f.clone());

        let mut expected = HashMap::new();
        expected.insert(TS::flag(1), EMPTY);
        expected.insert(TS::new(0), build_assignment(PREV, build_true()));
        expected.insert(TS::new(1), build_assignment(PREV, build_true()));
        expected.insert(TS::new(2), build_assignment(PREV, build_true()));
        expected.insert(TS::new(3), build_assignment(PREV, build_true()));

        let actual = plan_holder.get_plans_for_temporal_formula(&f);

        assert_eq!(expected, actual);
    }


    #[test]
    fn temporal_eval_plan_starting_at_zero() {
        let f = build_temporal(build_eval(TEST_FORMULA!()), TS::new(0), TS::new(2));
        let plan_holder = init_test(f.clone());

        let mut expected = vec![(TS::infinity(), build_assignment(TP::CURR, TEST_FORMULA!()))];

        let actual = plan_holder.get_all_plans_for_formula(&f); 

        assert_eq!(expected, actual);
    }
 
    #[test]
    fn temporal_eval_plan_starting_at_one() {
        let f = build_temporal(build_eval(TEST_FORMULA!()), TS::new(1), TS::new(2));
        let plan_holder = init_test(f.clone());

        let mut expected = HashMap::new();
        expected.insert(TS::new(0), EMPTY);
        expected.insert(TS::new(1), EMPTY);
        expected.insert(TS::new(2), EMPTY);
        expected.insert(TS::flag(1), EMPTY);

        let actual = plan_holder.get_plans_for_temporal_formula(&f);

        assert_eq!(expected, actual);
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
        let plan_holder = init_test(f.clone());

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

        let actual = plan_holder.get_plans_for_temporal_formula(&f);

        println!("Expected: {:?}", expected);
        println!("Actual:   {:?}", actual);
        assert_eq!(expected, actual);
    }

    #[test]
    fn sliding_window_temporal_plan() {
        let f = build_temporal(build_concat(build_eval(TEST_FORMULA!()),
                                            build_stub()),
                               TS::new(1),
                               TS::new(2));
        let plan_holder = init_test(f.clone());

        let mut expected = HashMap::new();
        expected.insert(TS::new(0),
                        build_assignment(PREV,build_temporal(
                                                    build_eval(TEST_FORMULA!()),
                                                    TS::new(1),
                                                    TS::new(2))));
        expected.insert(TS::new(1), build_assignment(PREV, TEST_FORMULA!()));
        expected.insert(TS::new(2), build_assignment(PREV, TEST_FORMULA!()));
        expected.insert(TS::flag(1), EMPTY);

        let actual = plan_holder.get_plans_for_temporal_formula(&f);

        assert_eq!(expected, actual);
    }

    #[test]
    fn zero_to_infinity_temporal_past() {
        let f = build_temporal(build_concat(build_eval(TEST_FORMULA!()),
                                            build_stub()),
                               TS::new(0),
                               TS::infinity());
        let plan_holder = init_test(f.clone());

        let mut expected = HashMap::new();
        expected.insert(TS::flag(1), EMPTY);
        expected.insert(TS::infinity(), build_assignment(PREV, TEST_FORMULA!()));

        let actual = plan_holder.get_plans_for_temporal_formula(&f);

        assert_eq!(expected, actual);
    }

    #[test]
    fn two_to_infinity() {
        let f = build_temporal(build_concat(build_eval(TEST_FORMULA!()),
                                            build_stub()),
                               TS::new(2),
                               TS::infinity());
        let plan_holder = init_test(f.clone());

        let mut expected = Vec::new();
        expected.push((TS::flag(1), EMPTY));
        expected.push((TS::new(0), build_assignment(PREV,
                       build_temporal(build_eval(TEST_FORMULA!()),
                                      TS::new(2),
                                      TS::infinity()))));
        expected.push((TS::new(1), build_assignment(PREV,
                       build_temporal(build_eval(TEST_FORMULA!()),
                                      TS::new(1),
                                      TS::infinity()))));
        expected.push((TS::infinity(), build_assignment(PREV,
                       build_temporal(build_eval(TEST_FORMULA!()),
                                      TS::new(0),
                                      TS::infinity()))));

        let mut actual = plan_holder.get_all_plans_for_formula(&f);

        expected.sort();
        actual.sort();
        assert_eq!(expected, actual);
    }
}
