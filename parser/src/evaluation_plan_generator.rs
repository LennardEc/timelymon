use types::*;
use types::Formula::*;
use types::Regex::*;
use std::clone::Clone;

#[derive(Debug, PartialEq, Eq, Clone)]
pub enum Expr {
    FULL,
    EMPTY,
    // This is a table in the monitor corresponding to a single subformula
    Assignment(i32, Box<Formula>),
    AND(Box<Expr>, Box<Expr>),
    OR(Box<Expr>, Box<Expr>)
}

fn e(r: Regex, tp: i32) -> Expr {
    match r {
        Stub => Expr::EMPTY,
        Eval(f) => Expr::Assignment(tp, f),
        Union(lhs, rhs) => {
            let lhs_expr = e(*lhs, tp);
            let rhs_expr = e(*rhs, tp);

            Expr::OR(Box::new(lhs_expr), Box::new(rhs_expr))
        },
        Concat(lhs, rhs) => {
            let lhs_expr = e(*lhs, tp);
            let rhs_expr = e(*rhs, tp);

            Expr::AND(Box::new(lhs_expr), Box::new(rhs_expr))
        },
        Multi(_r) => Expr::FULL
    }
}

fn d(r: Regex, kappa: &Fn(Regex) -> Expr, tp: i32) -> Expr {

    match r {
        Stub => kappa(r),
        Eval(_f) => Expr::EMPTY,
        Union(lhs, rhs) => {
            let lhs_expr = d(*lhs, kappa.clone(), tp);
            let rhs_expr = d(*rhs, kappa, tp);
            Expr::OR(Box::new(lhs_expr), Box::new(rhs_expr))
        },
        Concat(lhs, rhs) => {
            let fst_expr = d(*rhs.clone(), &|t| kappa(build_concat((*lhs).clone(), t)), tp);
            let snd_expr = e(*rhs, tp);
            let trd_expr = d(*lhs, kappa, tp);

            Expr::OR(Box::new(fst_expr),
                     Box::new(Expr::AND(Box::new(snd_expr),
                                        Box::new(trd_expr))))
        },
        Multi(reg) => {
            d((*reg).clone(), &|t| kappa(build_concat(build_multi((*reg).clone()), t)), tp)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::Expr::*;
    use types::*;

    static CURR_TIMEPOINT: i32 = 5;
    static START_TIME: i32 = 0;
    static END_TIME: i32   = 1;
    macro_rules! TEST_KAPPA {
        () => {&move |r| Assignment(CURR_TIMEPOINT, Box::new(build_temporal(r, START_TIME, END_TIME)))}
    }
    macro_rules! TEST_FORMULA {
        () => {Fact("p".into(), vec!["foo".into()])}
    }
   
    #[test]
    fn epsilon_stub() {
        let regex = build_stub();

        let expected = EMPTY;
        let actual = e(regex, CURR_TIMEPOINT);

        assert_eq!(expected, actual);
    }
   
    #[test]
    fn epsilon_eval() {
        let regex = build_eval(TEST_FORMULA!());

        let expected = Assignment(CURR_TIMEPOINT, Box::new(TEST_FORMULA!()));
        let actual = e(regex, CURR_TIMEPOINT);

        assert_eq!(expected, actual);
    }

    #[test]
    fn epsilon_union() {
        let regex = build_union(build_stub(), build_stub());

        let expected = OR(Box::new(EMPTY), Box::new(EMPTY));
        let actual = e(regex, CURR_TIMEPOINT);

        assert_eq!(expected, actual);
    }

    #[test]
    fn epsilon_concat() {
        let regex = build_concat(build_stub(), build_stub());

        let expected = AND(Box::new(EMPTY), Box::new(EMPTY));
        let actual = e(regex, CURR_TIMEPOINT);

        assert_eq!(expected, actual);
    }

    #[test]
    fn epsilon_multi() {
        let regex = build_multi(build_stub());

        let expected = FULL;
        let actual = e(regex, CURR_TIMEPOINT);

        assert_eq!(expected, actual);
    }

    #[test]
    fn delta_stub() {
        let regex = build_stub();

        let expected = Assignment(CURR_TIMEPOINT,
                Box::new(build_temporal(regex.clone(), START_TIME, END_TIME)));
        let actual = d(regex, TEST_KAPPA!(), CURR_TIMEPOINT);

        assert_eq!(expected, actual);
    }

    #[test]
    fn delta_eval() {
        let regex = build_eval(build_true());

        let expected = EMPTY;
        let actual = d(regex, TEST_KAPPA!(), CURR_TIMEPOINT);

        assert_eq!(expected, actual);
    }

    #[test]
    fn delta_union() {
        let regex = build_union(build_stub(), build_stub());

        let expected = OR(Box::new(Assignment(CURR_TIMEPOINT,
            Box::new(build_temporal(build_stub(), START_TIME, END_TIME)))),
                                Box::new(Assignment(CURR_TIMEPOINT,
            Box::new(build_temporal(build_stub(), START_TIME, END_TIME)))));
        let actual = d(regex, TEST_KAPPA!(), CURR_TIMEPOINT);

        assert_eq!(expected, actual);
    }

    #[test]
    fn delta_union_fact() {
        let regex = build_union(build_eval(TEST_FORMULA!()), build_eval(TEST_FORMULA!()));

        let expected = OR(Box::new(EMPTY), Box::new(EMPTY));
        let actual = d(regex, TEST_KAPPA!(), CURR_TIMEPOINT);

        assert_eq!(expected, actual);
    }

    #[test]
    fn delta_concat() {
        let regex = build_concat(build_stub(), build_eval(TEST_FORMULA!()));

        let expected =
            OR(Box::new(EMPTY),
               Box::new(AND(
                    Box::new(Assignment(CURR_TIMEPOINT,
                                        Box::new(TEST_FORMULA!()))),
                    Box::new(Assignment(CURR_TIMEPOINT,
                                        Box::new(build_temporal(build_stub(),
                                                                START_TIME,
                                                                END_TIME)))))));
        let actual = d(regex, TEST_KAPPA!(), CURR_TIMEPOINT);

        assert_eq!(expected, actual);
    }

    #[test]
    fn delta_multi() {
        let regex = build_multi(build_stub());

        let expected = Assignment(CURR_TIMEPOINT,
                Box::new(build_temporal(build_concat(build_multi(build_stub()),
                                                     build_eval(build_true())),
                                        START_TIME,
                                        END_TIME)));
        let actual = d(regex, TEST_KAPPA!(), CURR_TIMEPOINT);

        assert_eq!(expected, actual);
    }
}
