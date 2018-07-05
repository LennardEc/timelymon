use types::*;
use types::Formula::*;
use types::Regex::*;
use std::clone::Clone;
use timeunit::*;

#[derive(Debug, PartialEq, Eq, Clone)]
pub enum Expr {
    FULL,
    EMPTY,
    // This is a table in the monitor corresponding to a single subformula
    Assignment(TimeUnit, Box<Formula>),
    AND(Box<Expr>, Box<Expr>),
    OR(Box<Expr>, Box<Expr>),
    Error(String)
}

pub fn calculate_evaluation_plan(f: Formula, 
                                 time: TimeUnit, 
                                 prev_time: TimeUnit) -> Expr {
    match f {
        Temporal(r, interval) => {
            let lhs = if interval.start == TS::new(0) {
                e((*r).clone(), time)
            } else {
                Expr::EMPTY
            };

            let ts_difference = time.ts - prev_time.ts;
            let rhs = if time.tp > 0 && TS::new(ts_difference) <= interval.end {
                let assign_time = TimeUnit::new(time.tp - 1, time.ts);
                d(*r, &|t| Expr::Assignment(assign_time, Box::new(build_temporal(t, TS::new(0), TS::new(1)))), time)
            } else {
                Expr::EMPTY
            };
            Expr::OR(Box::new(lhs), Box::new(rhs))
        },
        _ => Expr::Error(format!("The formula passed for evaluation plan calculation should be a temporal operator, but was: {:?}", f))
    }
} 

fn e(r: Regex, time: TimeUnit) -> Expr {
    match r {
        Stub => Expr::EMPTY,
        Eval(f) => Expr::Assignment(time, f),
        Union(lhs, rhs) => {
            let lhs_expr = e(*lhs, time);
            let rhs_expr = e(*rhs, time);

            Expr::OR(Box::new(lhs_expr), Box::new(rhs_expr))
        },
        Concat(lhs, rhs) => {
            let lhs_expr = e(*lhs, time);
            let rhs_expr = e(*rhs, time);

            Expr::AND(Box::new(lhs_expr), Box::new(rhs_expr))
        },
        Multi(_r) => Expr::FULL
    }
}

fn d(r: Regex, kappa: &Fn(Regex) -> Expr, time: TimeUnit) -> Expr {

    match r {
        Stub => kappa(r),
        Eval(_f) => Expr::EMPTY,
        Union(lhs, rhs) => {
            let lhs_expr = d(*lhs, kappa.clone(), time);
            let rhs_expr = d(*rhs, kappa, time);
            Expr::OR(Box::new(lhs_expr), Box::new(rhs_expr))
        },
        Concat(lhs, rhs) => {
            let fst_expr = d(*rhs.clone(), &|t| kappa(build_concat((*lhs).clone(), t)), time);
            let snd_expr = e(*rhs, time);
            let trd_expr = d(*lhs, kappa, time);

            Expr::OR(Box::new(fst_expr),
                     Box::new(Expr::AND(Box::new(snd_expr),
                                        Box::new(trd_expr))))
        },
        Multi(reg) => {
            d((*reg).clone(), &|t| kappa(build_concat(build_multi((*reg).clone()), t)), time)
        }
    }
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

        let expected = Assignment(CURR_TIME!(), Box::new(TEST_FORMULA!()));
        let actual = e(regex, CURR_TIME!());

        assert_eq!(expected, actual);
    }

    #[test]
    fn epsilon_union() {
        let regex = build_union(build_stub(), build_stub());

        let expected = OR(Box::new(EMPTY), Box::new(EMPTY));
        let actual = e(regex, CURR_TIME!());

        assert_eq!(expected, actual);
    }

    #[test]
    fn epsilon_concat() {
        let regex = build_concat(build_stub(), build_stub());

        let expected = AND(Box::new(EMPTY), Box::new(EMPTY));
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

        let expected = Assignment(CURR_TIME!(),
                Box::new(build_temporal(regex.clone(), START_TIME!(), END_TIME!())));
        let actual = d(regex, TEST_KAPPA!(), CURR_TIME!());

        assert_eq!(expected, actual);
    }

    #[test]
    fn delta_eval() {
        let regex = build_eval(build_true());

        let expected = EMPTY;
        let actual = d(regex, TEST_KAPPA!(), CURR_TIME!());

        assert_eq!(expected, actual);
    }

    #[test]
    fn delta_union() {
        let regex = build_union(build_stub(), build_stub());

        let expected = OR(Box::new(Assignment(CURR_TIME!(),
            Box::new(build_temporal(build_stub(), START_TIME!(), END_TIME!())))),
                                Box::new(Assignment(CURR_TIME!(),
            Box::new(build_temporal(build_stub(), START_TIME!(), END_TIME!())))));
        let actual = d(regex, TEST_KAPPA!(), CURR_TIME!());

        assert_eq!(expected, actual);
    }

    #[test]
    fn delta_union_fact() {
        let regex = build_union(build_eval(TEST_FORMULA!()), build_eval(TEST_FORMULA!()));

        let expected = OR(Box::new(EMPTY), Box::new(EMPTY));
        let actual = d(regex, TEST_KAPPA!(), CURR_TIME!());

        assert_eq!(expected, actual);
    }

    #[test]
    fn delta_concat() {
        let regex = build_concat(build_stub(), build_eval(TEST_FORMULA!()));

        let expected =
            OR(Box::new(EMPTY),
               Box::new(AND(
                    Box::new(Assignment(CURR_TIME!(),
                                        Box::new(TEST_FORMULA!()))),
                    Box::new(Assignment(CURR_TIME!(),
                                        Box::new(build_temporal(build_stub(),
                                                                START_TIME!(),
                                                                END_TIME!())))))));
        let actual = d(regex, TEST_KAPPA!(), CURR_TIME!());

        assert_eq!(expected, actual);
    }

    #[test]
    fn delta_multi() {
        let regex = build_multi(build_stub());

        let expected = Assignment(CURR_TIME!(),
                Box::new(build_temporal(build_concat(build_multi(build_stub()),
                                                     build_eval(build_true())),
                                        START_TIME!(),
                                        END_TIME!())));
        let actual = d(regex, TEST_KAPPA!(), CURR_TIME!());

        assert_eq!(expected, actual);
    }
}
