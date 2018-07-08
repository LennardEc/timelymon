use types::*;
use types::Formula::*;
use types::Regex::*;
use std::clone::Clone;
use timeunit::*;
use evaluation_plan_generator::Expr::*;
use std::fmt;

#[derive(Debug, PartialEq, Eq, Clone)]
pub enum Expr {
    FULL,
    EMPTY,
    // This is a table in the monitor corresponding to a single subformula
    Assignment(TimeUnit, Box<Formula>),
    AND(Box<Expr>, Box<Expr>),
    OR(Box<Expr>, Box<Expr>),
    // This is a table with all columns from the subexpression, but the column
    // specified by the string is omitted.
    NEG_PROJ(String, Box<Expr>),
    ANTIJOIN(Box<Expr>, Box<Expr>),
    Error(String)
}

impl fmt::Display for Expr {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let mut s = String::new();

        match self.clone() {
            FULL => s.push_str(&"FULL"),
            EMPTY => s.push_str(&"EMPTY"),
            Assignment(time_unit, formula) => {
                s.push_str(&"A(");
                s.push_str(&time_unit.to_string());
                s.push_str(&", ");
                s.push_str(&formula.to_string());
                s.push(')');
            },
            OR(lhs, rhs) => {
                s.push_str(&"Union(");
                s.push_str(&lhs.to_string());
                s.push_str(&", ");
                s.push_str(&rhs.to_string());
                s.push(')');
            },
            AND(lhs, rhs) => {
                s.push_str(&"Inner Join(");
                s.push_str(&lhs.to_string());
                s.push_str(&", ");
                s.push_str(&rhs.to_string());
                s.push(')');
            },
            NEG_PROJ(var, expr) => {
                s.push_str(&format!("Cut column {} from {}", var, expr.to_string()));
            },
            ANTIJOIN(lhs, rhs) => {
                s.push_str(&format!("Antijoin({}, {})",
                                    lhs.to_string(),
                                    rhs.to_string()));
            },
            Error(message) => s.push_str(&message)
        }
        write!(f, "{}", s)
    }
}

pub fn calculate_evaluation_plan(f: Formula,
                                 time: TimeUnit,
                                 prev_time: TimeUnit) -> Expr {
    match f.clone() {
        Fact(_, _) => build_assignment(time, f),
        Not(subf) => Error(format!("Error while generating an evaluation plan for {}. It is not allowed to have a negation formula which is not in the form of A&&~B.", f.to_string())),
        Conj(lhs, rhs) => {
            let lhs_expr = calculate_evaluation_plan(*lhs, time, prev_time);
            match *rhs {
                Not(subf) => {
                    let rhs_expr = calculate_evaluation_plan(*subf, time, prev_time);
                    build_antijoin(lhs_expr, rhs_expr)

                },
                _ => {
                    let rhs_expr = calculate_evaluation_plan(*rhs, time, prev_time);
                    build_and_expression(lhs_expr, rhs_expr)
                }
            }
        },
        Exists(var, subf) => {
            let subf_expr = calculate_evaluation_plan(*subf, time, prev_time);
            build_neg_projection(var, subf_expr)
        },
        Temporal(r, interval) => {
            let lhs = if interval.start == TS::new(0) {
                e((*r).clone(), time)
            } else {
                EMPTY
            };

            let ts_difference = time.ts - prev_time.ts;
            let rhs = if time.tp > 0 && TS::new(ts_difference) <= interval.end {
                let assign_time = TimeUnit::new(time.tp - 1, time.ts);
                d(*r, time, &|t| {
                    build_assignment(assign_time,
                                     build_temporal(t,
                                                    interval.start - ts_difference,
                                                    interval.end - ts_difference))
                })
            } else {
                EMPTY
            };

            build_or_expression(lhs, rhs)
        },

        _ => Error(format!("The formula passed for evaluation plan calculation should be a temporal operator, but was: {:?}", f))
    }
}

fn e(r: Regex, time: TimeUnit) -> Expr {
    match r {
        Stub => EMPTY,
        Eval(f) => Assignment(time, f),
        Union(lhs, rhs) => {
            let lhs_expr = e(*lhs, time);
            let rhs_expr = e(*rhs, time);

            build_or_expression(lhs_expr, rhs_expr)
        },
        Concat(lhs, rhs) => {
            let lhs_expr = e(*lhs, time);
            let rhs_expr = e(*rhs, time);

            build_and_expression(lhs_expr, rhs_expr)
        },
        Multi(_r) => FULL
    }
}

fn d(r: Regex, time: TimeUnit, kappa: &Fn(Regex) -> Expr) -> Expr {

    match r {
        Stub => kappa(r),
        Eval(_f) => EMPTY,
        Union(lhs, rhs) => {
            let lhs_expr = d(*lhs, time, kappa.clone());
            let rhs_expr = d(*rhs, time, kappa);
            build_or_expression(lhs_expr, rhs_expr)
        },
        Concat(lhs, rhs) => {
            let fst_expr = d(*rhs.clone(), time, &|t| kappa(build_concat((*lhs).clone(), t)));
            let snd_expr = e(*rhs, time);
            let trd_expr = d(*lhs, time, kappa);

            build_or_expression(fst_expr, build_and_expression(snd_expr, trd_expr))
        },
        Multi(reg) => {
            d((*reg).clone(), time, &|t| kappa(build_concat(build_multi((*reg).clone()), t)))
        }
    }
}

fn build_or_expression(lhs: Expr, rhs: Expr) -> Expr {
    if cfg!(feature = "optimise_evaluation") {
        match (lhs, rhs) {
            (FULL, expr) | (expr, FULL)=> expr,
            (expr, EMPTY) | (EMPTY, expr) => expr,
            (lhs, rhs)  => OR(Box::new(lhs), Box::new(rhs))
        }
    } else {
        OR(Box::new(lhs), Box::new(rhs))
    }
}

fn build_and_expression(lhs: Expr, rhs: Expr) -> Expr {
    if cfg!(feature = "optimise_evaluation") {
        match (lhs, rhs) {
            (EMPTY, _) | (_, EMPTY)=> EMPTY,
            (FULL, expr) | (expr, FULL) => expr,
            (lhs, rhs)  => AND(Box::new(lhs), Box::new(rhs))
        }
    } else {
        AND(Box::new(lhs), Box::new(rhs))
    }
}

fn build_neg_projection(var: String, expr: Expr) -> Expr {
    NEG_PROJ(var, Box::new(expr))
}

fn build_antijoin(lhs: Expr, rhs:Expr) -> Expr {
    ANTIJOIN(Box::new(lhs), Box::new(rhs))
}

fn build_assignment(i: TimeUnit, f: Formula) -> Expr {
    Assignment(i, Box::new(f))
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::Expr::*;
    use types::*;
    use timeunit::TimeUnit;

    macro_rules! CURR_TIME {
        () => {TimeUnit::new(1, 2)}
    }
    macro_rules! TEST_KAPPA {
        () => {&move |r| Assignment(CURR_TIME!(), Box::new(build_temporal(r, START_TIME!(), END_TIME!())))}
    }
    macro_rules! TEST_FORMULA {
        () => {Fact("p".into(), vec!["foo".into()])}
    }

    #[test]
    fn epsilon_stub() {
        let regex = build_stub();

        let expected = EMPTY;
        let actual = e(regex, CURR_TIME!());

        assert_eq!(expected, actual);
    }

    #[test]
    fn epsilon_eval() {
        let regex = build_eval(TEST_FORMULA!());

        let expected = build_assignment(CURR_TIME!(), TEST_FORMULA!());
        let actual = e(regex, CURR_TIME!());

        assert_eq!(expected, actual);
    }

    #[test]
    fn epsilon_union() {
        let regex = build_union(build_stub(), build_stub());

        let expected = build_or_expression(EMPTY, EMPTY);
        let actual = e(regex, CURR_TIME!());

        assert_eq!(expected, actual);
    }

    #[test]
    fn epsilon_concat() {
        let regex = build_concat(build_stub(), build_stub());

        let expected = build_and_expression(EMPTY, EMPTY);
        let actual = e(regex, CURR_TIME!());

        assert_eq!(expected, actual);
    }

    #[test]
    fn epsilon_multi() {
        let regex = build_multi(build_stub());

        let expected = FULL;
        let actual = e(regex, CURR_TIME!());

        assert_eq!(expected, actual);
    }

    #[test]
    fn delta_stub() {
        let regex = build_stub();

        let expected = build_assignment(CURR_TIME!(),
                   build_temporal(regex.clone(), START_TIME!(), END_TIME!()));
        let actual = d(regex, CURR_TIME!(), TEST_KAPPA!());

        assert_eq!(expected, actual);
    }

    #[test]
    fn delta_eval() {
        let regex = build_eval(build_true());

        let expected = EMPTY;
        let actual = d(regex, CURR_TIME!(), TEST_KAPPA!());

        assert_eq!(expected, actual);
    }

    #[test]
    fn delta_union() {
        let regex = build_union(build_stub(), build_stub());

        let expected =
            build_or_expression(
                build_assignment(CURR_TIME!(), build_temporal(build_stub(),
                                                              START_TIME!(),
                                                              END_TIME!())),
                build_assignment(CURR_TIME!(), build_temporal(build_stub(),
                                                              START_TIME!(),
                                                              END_TIME!())));
        let actual = d(regex, CURR_TIME!(), TEST_KAPPA!());

        assert_eq!(expected, actual);
    }

    #[test]
    fn delta_union_fact() {
        let regex = build_union(build_eval(TEST_FORMULA!()), build_eval(TEST_FORMULA!()));

        let expected = build_or_expression(EMPTY, EMPTY);
        let actual = d(regex, CURR_TIME!(), TEST_KAPPA!());

        assert_eq!(expected, actual);
    }

    #[test]
    fn delta_concat() {
        let regex = build_concat(build_stub(), build_eval(TEST_FORMULA!()));

        let expected =
            build_or_expression(EMPTY, build_and_expression(
                    build_assignment(CURR_TIME!(),
                                     TEST_FORMULA!()),
                    build_assignment(CURR_TIME!(),
                                     build_temporal(build_stub(),
                                                    START_TIME!(),
                                                    END_TIME!()))));
        let actual = d(regex, CURR_TIME!(), TEST_KAPPA!());

        assert_eq!(expected, actual);
    }

    #[test]
    fn delta_multi() {
        let regex = build_multi(build_stub());

        let expected = build_assignment(CURR_TIME!(),
                build_temporal(build_concat(build_multi(build_stub()),
                                            build_eval(build_true())),
                               START_TIME!(),
                               END_TIME!()));
        let actual = d(regex, CURR_TIME!(), TEST_KAPPA!());

        assert_eq!(expected, actual);
    }

    #[test]
    #[cfg_attr(test, feature = "optimise_evaluation")]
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
        let expected =
            build_or_expression(
                        build_assignment(CURR_TIME!(), fact),
                        build_assignment(TimeUnit::new(0, 2), tmp));

        let actual = calculate_evaluation_plan(f, CURR_TIME!(), TimeUnit::new(0, 2));

        assert_eq!(expected, actual);
    }

    #[test]
    fn conj_plan() {
        let f = build_conj(TEST_FORMULA!(), TEST_FORMULA!());

        let expected =
            build_and_expression(
                        build_assignment(CURR_TIME!(), TEST_FORMULA!()),
                        build_assignment(CURR_TIME!(), TEST_FORMULA!()));

        let actual = calculate_evaluation_plan(f, CURR_TIME!(), TimeUnit::new(0, 2));

        assert_eq!(expected, actual);
    }

    #[test]
    fn antijoin_plan() {
        let f = build_conj(TEST_FORMULA!(), build_not(TEST_FORMULA!()));

        let expected =
            build_antijoin(build_assignment(CURR_TIME!(), TEST_FORMULA!()),
                           build_assignment(CURR_TIME!(), TEST_FORMULA!()));

        let actual = calculate_evaluation_plan(f, CURR_TIME!(), TimeUnit::new(0, 2));

        assert_eq!(expected, actual);
    }

    #[test]
    fn build_neg_proj_plan() {
        let f = build_exists("x".into(), TEST_FORMULA!());

        let expected =
            build_neg_projection("x".into(),
                           build_assignment(CURR_TIME!(), TEST_FORMULA!()));

        let actual = calculate_evaluation_plan(f, CURR_TIME!(), TimeUnit::new(0, 2));

        assert_eq!(expected, actual);
    }
}
