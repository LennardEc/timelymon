use types::*;
use types::Formula::*;
use types::Regex::*;

#[derive(Debug, PartialEq, Eq)]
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

#[cfg(test)]
mod tests {
    use super::*;
    use types::*;

    static CURR_TIMEPOINT: i32 = 5;
    macro_rules! TEST_FORMULA { 
        () => {Fact("p".into(), vec!["foo".into()])}
    }
    
    #[test]
    fn epsilon_stub() {
        let regex = build_stub();

        let expected = Expr::EMPTY;
        let actual = e(regex, CURR_TIMEPOINT);

        assert_eq!(expected, actual);
    }
    
    #[test]
    fn epsilon_eval() {
        let regex = build_eval(TEST_FORMULA!());

        let expected = Expr::Assignment(CURR_TIMEPOINT, Box::new(TEST_FORMULA!()));
        let actual = e(regex, CURR_TIMEPOINT);

        assert_eq!(expected, actual);
    }
    
    #[test]
    fn epsilon_union() {
        let regex = build_union(build_stub(), build_stub());

        let expected = Expr::OR(Box::new(Expr::EMPTY), Box::new(Expr::EMPTY));
        let actual = e(regex, CURR_TIMEPOINT);

        assert_eq!(expected, actual);
    }

    #[test]
    fn epsilon_concat() {
        let regex = build_concat(build_stub(), build_stub());

        let expected = Expr::AND(Box::new(Expr::EMPTY), Box::new(Expr::EMPTY));
        let actual = e(regex, CURR_TIMEPOINT);

        assert_eq!(expected, actual);
    }

    #[test]
    fn epsilon_multi() {
        let regex = build_multi(build_stub());

        let expected = Expr::FULL;
        let actual = e(regex, CURR_TIMEPOINT);

        assert_eq!(expected, actual);
    }
}
