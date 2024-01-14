#![allow(dead_code)]
#![allow(unused_doc_comments)]
use nom::IResult::Done;

use nom::{alpha, alphanumeric, digit, IResult};
use Formula::FormulaError;

use parser::formula_syntax_tree::*;
use timeunits::*;
use parser::formula_parser::Constant::{Str, Int};

/// formula       --> iff
/// iff           --> implication '<->' implication
/// implication   --> conj {'->' conj}
/// conj          --> disj {'&&' conj}
/// disj          --> temp_or_since {'||' disj}
/// temp_or_since --> temp_or_until {'<S>' temp_or_until}
/// temp_or_until --> formula_l1 {'<U>' formula_l1}
/// formula_l1    --> '~' formula_l1  |
///                   formula_l2
/// formula_l2    --> once            |
///                   always          |
///                   historically    |
///                   prev            |
///                   next            |
///                   '(' formula ')' |
///                   'E' var '.' formula_l1 |
///                   'A' var '.' formula_l1 |
///                   p(arg+) | p() | eos

// This is the public method to parse a formula.
pub fn parse_formula(s: &str) -> Formula {
    match formula(s) {
        Done(_i, o) => o,
        IResult::Error(x) => {println!("Parser Error: {:?}", x); FormulaError("Error".to_string())}
        IResult::Incomplete(c) => {println!("Incomplete: {:?}", c); FormulaError("Incomplete".to_string())}
    }
}

named!(formula<&str, Formula>,
    ws!(do_parse!(
        f: iff >>
        (f)
    ))
);

// iff = implication {'<->' implication}
named!(iff<&str, Formula>,
    ws!(do_parse!(
        lhs: implication >>
        rhs: opt!(complete!(ws!(do_parse!(
            tag!("EQUIV") >>
            f: implication >>
            (f)
        )))) >>
        (
            match rhs {
                Some(f) => build_iff(lhs, f),
                None    => lhs
            }
        )
    ))
);

// implication = conj {'->' conj}
named!(implication<&str, Formula>,
    ws!(do_parse!(
        lhs: conj >>
        rhs: opt!(complete!(ws!(do_parse!(
            tag!("IMPLIES") >>
            f: conj >>
            (f)
        )))) >>
        (
            match rhs {
                Some(f) => build_implication(lhs, f),
                None    => lhs
            }
        )
    ))
);

// conj = disj {'&&' conj}
named!(conj<&str, Formula>,
    ws!(do_parse!(
        lhs: disj >>
        rhs: opt!(complete!(ws!(do_parse!(
                 tag!("AND") >>
                 e: alt!(conj) >>
                 (e)
            )))) >>
        (
            match rhs {
                Some(v) => build_conj(lhs, v),
                None    => lhs
            }
        )
    ))
);

// disj = possibly {'||' disj}
named!(disj<&str, Formula>,
    ws!(do_parse!(
        lhs: temp_or_since >>
        rhs: opt!(complete!(ws!(do_parse!(
                 tag!("OR") >>
                 e: disj >>
                 (e)
            )))) >>
        (
            match rhs {
                Some(v) => build_disj(lhs, v),
                None    => lhs
            }
        )
    ))
);

named!(temp_or_since<&str, Formula>,
    ws!(do_parse!(
        lhs: temp_or_until >>
        rhs: opt!(complete!(ws!(do_parse!(
                 tag!("SINCE") >>
                 time_frame: interval >>
                 e: temp_or_until >>
                 ((e, time_frame))
            )))) >>
        (match lhs {
            Formula::Not(_) => {
                match rhs {
                    Some((v, interval)) => build_neg_since(lhs, v, interval),
                    None => lhs
                }
            }
            _ => {
                match rhs {
                    Some((v, interval)) => build_since(lhs, v, interval),
                    None => lhs
                }
            }
        })
    ))
);

// temp_or_until = formula_l1 {'<U>' formula_l1}
named!(temp_or_until<&str, Formula>,
    ws!(do_parse!(
        lhs: formula_l1 >>
        rhs: opt!(complete!(ws!(do_parse!(
                 tag!("UNTIL") >>
                 time_frame: interval >>
                 e: formula_l1 >>
                 ((e, time_frame))
            )))) >>
        (
            match rhs {
                Some((v, interval)) => build_until(lhs, v, interval),
                None    => lhs
            }
        )
    ))
);

// until = formula_l1 {'<U>' formula_l1}
named!(equals<&str, Formula>,
    ws!(do_parse!(
        var: variable >>
        tag!("=") >>
        val: ws!(alt_complete!(
                string | number | variable
            )) >>
        ({
            match var {
                Arg::Var(v) => build_equals(&v, val),
                _ => panic!("Parser error. Lhs of equals should be a variable name.")
            }
        })
    ))
);

// formula_l1 = not | formula_l2
named!(formula_l1<&str, Formula>,
    ws!(alt_complete!(
        not | formula_l2
    ))
);

// formula_l2 = temporal | once | historically | always | prev | bracketted_formula |
//              exists | forall | fact
named!(formula_l2<&str, Formula>,
    ws!(alt_complete!(
        true_f | false_f | once | eventually | bracketted_formula | prev | next | forall | exists | fact | empty_fact | eos | equals | always | historically
    ))
);

/*fn formula_l2(input: &str) -> IResult<&str, Formula> {
    println!("input {:?}", input);
    formula_l2_2(input)
}*/

named!(prev<&str, Formula>,
    ws!(do_parse!(
        tag!("PREVIOUS") >>
        time_frame: interval >>
        f: formula_l2 >>
        (build_prev(f, time_frame))
    ))
);

named!(next<&str, Formula>,
    ws!(do_parse!(
        tag!("NEXT") >>
        time_frame: interval >>
        f: formula_l2 >>
        (build_next(f, time_frame))
    ))
);


named!(always<&str, Formula>,
    ws!(do_parse!(
        tag!("ALWAYS") >>
        time_frame: interval >>
        rhs: formula_l1 >>
        (build_always(rhs, time_frame))
        )
    )
);

named!(historically<&str, Formula>,
    ws!(do_parse!(
        tag!("PAST_ALWAYS") >>
        time_frame: interval >>
        rhs: formula_l1 >>
        (build_historically(rhs, time_frame))
        )
    )
);

named!(once<&str, Formula>,
    ws!(do_parse!(
        tag!("ONCE") >>
        time_frame: interval >>
        rhs: formula_l2 >>
        (build_once(rhs, time_frame))
        )
    )
);

named!(eventually<&str, Formula>,
    ws!(do_parse!(
        tag!("EVENTUALLY") >>
        time_frame: interval >>
        rhs: formula_l2 >>
            (build_eventually(rhs, time_frame))
        )
    )
);

// Parses a FACT of the form:
//   fact_name(arg+)
named!(fact<&str, Formula>,
    ws!(do_parse!(
        name: take_while!(|c| {
            let forbidden_fact_name_chars = ['(', ')', '<', '|', '[', ']', '@','.', '+', '?', '='];
            !forbidden_fact_name_chars.contains(&c)
        }) >>
        args: delimited!(
            char!('('),
            separated_list_complete!(char!(','), arg),
             char!(')')
        ) >>
        (build_fact_args(name, args))
    ))
);

// Parses a FACT of the form:
//   fact_name(arg+)
named!(empty_fact<&str, Formula>,
    ws!(do_parse!(
        name: take_while!(|c| {
            let forbidden_fact_name_chars = ['(', ')', '<', '|', '[', ']', '@','.', '+', '?', '='];
            !forbidden_fact_name_chars.contains(&c)
        }) >> args: tag!("()") >>
        (build_fact_args(name, vec![]))
    ))
);

named!(eos<&str, Formula>,
    ws!(do_parse!(
        tag!("<eos>") >>
        (build_eos())
    ))
);

named!(true_f<&str, Formula>,
    ws!(do_parse!(
        tag!("TRUE") >>
        (build_true())
    ))
);

named!(false_f<&str, Formula>,
    ws!(do_parse!(
        tag!("FALSE") >>
        (build_false())
    ))
);

/// Parses a NOT formula of the form:
///   ~ formula_l1
/// It parses a formula_l1, because of the precedence. The AND operator
/// has higher precedence and hence:
///   ~p && q = ((~p) && q)
named!(not<&str, Formula>,
    ws!(do_parse!(
        tag!("NOT") >>
        f: formula_l1 >>
        (build_not(f))
    ))
);

/// Parses a THERE EXISTS formula of the form:
///   'E' var '.' formula_l1
/// It parses a formula_l1, because it has lower precedence than the AND operator.
/// Hence:
///   Ex.p(4) && p(6) = (Ex.p(4)) && p(6)
///   Ex.~p(4) = Ex.(~p(4))
named!(exists<&str, Formula>,
    ws!(do_parse!(
        tag!("EXISTS") >>
        vars: separated_list_complete!(char!(','), alphanumeric) >>
        tag!(".") >>
        t: formula_l1 >>
        (build_exists(vars, t))
    ))
);

/// Parses a FOR ALL formula of the form:
///   'A' var '.' formula_l1
/// It parses a formula_l1, because it has lower precedence than the AND operator.
///   Ax.p(4) && p(6) = (Ax.p(4)) && p(6)
///   Ax.~p(4) = Ax.(~p(4))
named!(forall<&str, Formula>,
    ws!(do_parse!(
        tag!("FORALL") >>
        vars: separated_list_complete!(char!(','), alphanumeric) >>
        //var: alpha >>
        tag!(".") >>
        f: formula_l1 >>
        (build_forall(vars, f))
    ))
);

/// Bracketed formulas take precedence over all other operators.
named!(bracketted_formula<&str, Formula>,
    ws!(delimited!(
        tag!("("),
        formula,
        tag!(")")
    ))
);

/// Arguments to facts can be of the forms:
///  - digit, e.g. 5
///  - strings, e.g. 'hey'
///  - varibales, e.g. x
named!(arg<&str, Arg>,
    ws!(alt_complete!(
            string | number | variable
    ))
);

/// String argumenrs are of the form:
///   - 'hey'
named!(string<&str, Arg>,
    ws!(do_parse!(
        tag!("'") >>
        s: take_until_and_consume!("'")>>
        (Arg::Cst(Str(s.to_string())))
    ))
);

/// Numeric arguments are of the form:
///  - 5
named!(number<&str, Arg>,
    ws!(do_parse!(
        n: digit >>
        (Arg::Cst(Int(n.parse::<i32>().unwrap())))
    ))
);

/// Variable arguments are of the form:
///   - x
named!(variable<&str, Arg>,
    ws!(do_parse!(
        var: alphanumeric >>
        (Arg::Var(var.to_string()))
    ))
);

named!(interval<&str, TimeInterval>,
     ws!(alt_complete!(
            inf_interval | fin_interval
    ))
);


named!(fin_interval<&str, TimeInterval>,
    ws!(do_parse!(
       open_paran: take!(1) >>
       start: digit >>
       tag!(",") >>
       end: digit >>
       closing_paran: take!(1) >>
       (if open_paran == "[" && closing_paran == "]" {
           TimeInterval::new(TS::new(start.parse::<usize>().unwrap()), TS::new(end.parse::<usize>().unwrap()))
       } else if open_paran == "(" && closing_paran == ")" {
            TimeInterval::new(TS::new(start.parse::<usize>().unwrap()+1), TS::new(end.parse::<usize>().unwrap()-1))
       } else if open_paran == "[" && closing_paran == ")" {
            TimeInterval::new(TS::new(start.parse::<usize>().unwrap()), TS::new(end.parse::<usize>().unwrap()-1))
       } else { //if open_paran == "(" && closing_paran == "]" {
            TimeInterval::new(TS::new(start.parse::<usize>().unwrap()+1), TS::new(end.parse::<usize>().unwrap()))
       })
    ))
);

named!(inf_interval<&str, TimeInterval>,
    ws!(do_parse!(
       open_paran: take!(1) >>
       start: digit >>
       tag!(",*)") >>
       (if open_paran == "[" {
           TimeInterval::new(TS::new(start.parse::<usize>().unwrap()), TS::INFINITY)
        } else {
            TimeInterval::new(TS::new(start.parse::<usize>().unwrap()+1), TS::INFINITY)
        })
    ))
);

#[cfg(test)]
mod tests {
    use std::fmt::format;
    use constants::{default_start_time, TEST_FACT, test_formula};
    use parse_formula;
    use parser::formula_syntax_tree::Arg::{Cst, Var};
    
    use parser::formula_syntax_tree::*;
    use parser::formula_syntax_tree::Constant::{Int, Str};
    use parser::formula_parser::{fin_interval, inf_interval, interval};

    use timeunits::{TimeInterval, TS};

    #[test]
    fn inf_interval_test() {
        let x = "[0,*)";
        let (_, output) = inf_interval(x).unwrap();
        println!("[{},{}]", output.start, output.get_raw_end());

        let x1 = "[1000,*)";
        let (_, output) = inf_interval(x1).unwrap();
        println!("[{},{}]", output.start, output.get_raw_end());
    }

    #[test]
    fn fin_interval_test() {
        let x = "[0,1]";
        let (_, output) = fin_interval(x).unwrap();
        println!("[{},{}]", output.start, output.end);

        let x1 = "[1000,2000]";
        let (_, output) = fin_interval(x1).unwrap();
        println!("[{},{}]", output.start, output.end);
    }

    #[test]
    fn interval_test() {
        let x = "[0,*)";
        let (_, output) = interval(x).unwrap();
        println!("[{},{}]", output.start, output.is_infinite());

        let x1 = "[1000,2000]";
        let (_, output) = interval(x1).unwrap();
        println!("[{},{}]", output.start, output.end);

        let x1 = "(1000,2000)";
        let (_, output) = interval(x1).unwrap();
        println!("[{},{}]", output.start, output.end);

        let x1 = "[1000,2000)";
        let (_, output) = interval(x1).unwrap();
        println!("[{},{}]", output.start, output.end);

        let x1 = "(1000,2000]";
        let (_, output) = interval(x1).unwrap();
        println!("[{},{}]", output.start, output.end);
    }

    #[test]
    fn implication_basic() {
        let input = &format!("{s} IMPLIES {s}", s = TEST_FACT);
        let not_input = &format!("{s}", s = TEST_FACT);
        let output = parse_formula(input);
        let not_output = parse_formula(not_input);
        let expected_output = build_implication(test_formula(None), test_formula(None));
        assert_eq!(expected_output, output);
        assert_ne!(expected_output, not_output)
    }

    #[test]
    fn iff_basic() {
        let input = &format!("{s} EQUIV {s}", s = TEST_FACT);
        let output = parse_formula(input);
        let expected_output = build_iff(test_formula(None), test_formula(None));
        assert_eq!(expected_output, output);
    }

    #[test]
    fn fact_basic() {
        let output = parse_formula("p(5)");
        let expected_output = build_fact_int("p", vec![5]);
        assert_eq!(expected_output, output);
    }

    #[test]
    fn since_basic() {
        let input = &format!("{s} SINCE [0,*){s}", s = TEST_FACT);
        let output = parse_formula(input);
        let expected_output = build_since(
            test_formula(None),
            test_formula(None),
            TimeInterval::new(default_start_time(), TS::infinity()),
        );
        assert_eq!(expected_output, output);
    }

    #[test]
    fn neg_since_basic() {
        let input = &format!("(NOT {s}) SINCE [0,*){s}", s = TEST_FACT);
        let output = parse_formula(input);
        let expected_output = build_neg_since(
            build_not(test_formula(None)),
            test_formula(None),
            TimeInterval::new(default_start_time(), TS::infinity()),
        );
        assert_eq!(expected_output, output);
    }

    #[test]
    fn until_basic() {
        let input = &format!("({s} AND {s}) UNTIL [0,*){s}", s = TEST_FACT);
        let output = parse_formula(input);
        let expected_output = build_until(
            build_conj(test_formula(None), test_formula(None)),
            test_formula(None),
            TimeInterval::new(default_start_time(), TS::infinity()),
        );
        print!("{}\n", output);
        print!("{}", expected_output);
        assert_eq!(expected_output, output);
    }

    #[test]
    fn once_basic() {
        let input = &format!("ONCE [0,1] {s}", s = TEST_FACT);
        let output = parse_formula(input);
        let expected_output =
            build_once(test_formula(None), TimeInterval::new(TS::new(0), TS::new(1)));
        assert_eq!(expected_output, output);
    }

    #[test]
    fn variable_patterns() {
        let input = &format!("(ONCE [0,1] A(x,y) AND B(y,z)) AND NOT EVENTUALLY [0,1] C(z,x)");
        let output = parse_formula(input);
        let expected_output =
        build_anticonj(
            build_conj(
                build_once(build_fact("A", vec!["x", "y"]), TimeInterval::new(TS::new(0), TS::new(1))),
                build_fact("B", vec!["y", "z"])
            ),
            build_eventually(build_fact("C", vec!["z", "x"]), TimeInterval::new(TS::new(0), TS::new(1)))
        );
        assert_eq!(expected_output, output);
    }

    #[test]
    fn next() {
        let input = &format!("NEXT [0,1] {s}", s = TEST_FACT);
        let output = parse_formula(input);
        let expected_output =
            build_next(test_formula(None), TimeInterval::new(TS::new(0), TS::new(1)));
        assert_eq!(expected_output, output);
    }

    #[test]
    fn prev() {
        let input = &format!("PREVIOUS [0,1] {s}", s = TEST_FACT);
        let output = parse_formula(input);
        let expected_output =
            build_prev(test_formula(None), TimeInterval::new(TS::new(0), TS::new(1)));
        assert_eq!(expected_output, output);
    }

    #[test]
    fn eventually_basic() {
        let input = &format!("EVENTUALLY [0,1] {s}", s = TEST_FACT);
        let output = parse_formula(input);
        let expected_output =
            build_eventually(test_formula(None), TimeInterval::new(TS::new(0), TS::new(1)));
        assert_eq!(expected_output, output);
    }

    #[test]
    fn historically_basic() {
        let input = &format!("PAST_ALWAYS [0,1] {s}", s = TEST_FACT);
        let output = parse_formula(input);
        //let expected_output = build_historically( TEST_FORMULA!(), TimeInterval::new(TS::new(0), TS::new(1)));
        let expected_output = build_not(build_once(
            build_not(test_formula(None)),
            TimeInterval::new(TS::new(0), TS::new(1)),
        ));
        assert_eq!(expected_output, output);
    }

    #[test]
    fn always_basic() {
        let input = &format!("ALWAYS [0,1] {s}", s = TEST_FACT);
        let output = parse_formula(input);
        //let expected_output = build_historically( TEST_FORMULA!(), TimeInterval::new(TS::new(0), TS::new(1)));
        let expected_output = build_not(build_eventually(
            build_not(test_formula(None)),
            TimeInterval::new(TS::new(0), TS::new(1)),
        ));
        assert_eq!(expected_output, output);

        let input = &format!("ALWAYS [0,1) {s}", s = TEST_FACT);
        let output = parse_formula(input);
        //let expected_output = build_historically( TEST_FORMULA!(), TimeInterval::new(TS::new(0), TS::new(1)));
        let expected_output = build_not(build_eventually(
            build_not(test_formula(None)),
            TimeInterval::new(TS::new(0), TS::new(0)),
        ));
        assert_eq!(expected_output, output);
    }

    #[test]
    fn arg_string() {
        let output = parse_formula("p('foo')");
        let expected = build_fact("p", vec!["'foo'"]);

        assert_eq!(expected, output);
    }

    #[test]
    fn fact_multiple_arguments_integers() {
        let output = parse_formula("p(4, 3, 2, 1)");
        let expected_output = build_fact_int("p", vec![4, 3, 2, 1]);
        assert_eq!(expected_output, output);
    }

    #[test]
    fn fact_basic_string() {
        let output = parse_formula(TEST_FACT);
        let expected_output = test_formula(None);
        assert_eq!(expected_output, output);
    }

    #[test]
    fn fact_multiple_arguments_strings() {
        let output = parse_formula("p('foo', 'bar')");
        let expected_output = build_fact("p", vec!["'foo'", "'bar'"]);
        assert_eq!(expected_output, output);
    }

    #[test]
    fn fact_multiple_arguments_mixed_strings_and_integers() {
        let output = parse_formula("p('foo', 1, 'bar', 'foobar', 2, x)");
        let expected_output = build_fact_args(
            "p",
            vec![
                Cst(Str("foo".into())),
                Cst(Int(1)),
                Cst(Str("bar".into())),
                Cst(Str("foobar".into())),
                Cst(Int(2)),
                Var("x".into()),
            ],
        );

        assert_eq!(expected_output, output);
    }

    #[test]
    fn and_basic() {
        let output = parse_formula(&format!("{s} AND {s}", s = TEST_FACT));
        let expected_output = build_conj(test_formula(None), test_formula(None));
        assert_eq!(expected_output, output);
    }

    #[test]
    fn and_multiple() {
        let input = &format!("{s} AND {s} AND {s}", s = TEST_FACT);
        let output = parse_formula(input);
        let expected_output = build_conj(
            test_formula(None),
            build_conj(test_formula(None), test_formula(None)),
        );

        assert_eq!(expected_output, output);
    }

    #[test]
    fn disjunction_simple() {
        let input = &format!("{s} OR {s}", s = TEST_FACT);
        let output = parse_formula(input);
        let expected_output = build_disj(test_formula(None), test_formula(None));

        assert_eq!(expected_output, output);
    }

    #[test]
    fn disjunction_and_precedence() {
        let input = &format!("{s} OR {s} AND {s} OR {s}", s = TEST_FACT);
        let output = parse_formula(input);
        let expected_output = build_conj(
            build_disj(test_formula(None), test_formula(None)),
            build_disj(test_formula(None), test_formula(None)),
        );

        assert_eq!(expected_output, output);
    }

    #[test]
    fn disjunction_exists() {
        let input = &format!("EXISTSx.{s} OR {s}", s = TEST_FACT);
        let output = parse_formula(input);
        let expected_output = build_disj(build_exists(vec!["x"], test_formula(None)), test_formula(None));

        assert_eq!(expected_output, output);
    }

    #[test]
    fn not_basic() {
        let input = &format!("NOT {}", TEST_FACT);

        let output = parse_formula(input);
        let expected_output = build_not(test_formula(None));
        assert_eq!(expected_output, output);
    }

    #[test]
    fn not_double() {
        let input = &format!("NOT NOT {}", TEST_FACT);

        let output = parse_formula(input);
        let expected_output = build_not(build_not(test_formula(None)));

        assert_eq!(expected_output, output);
    }

    #[test]
    fn not_and_combination_left() {
        let input = &format!("NOT {s} AND {s}", s = TEST_FACT);

        let output = parse_formula(input);
        let expected_output = build_conj(build_not(test_formula(None)), test_formula(None));

        assert_eq!(expected_output, output);
    }

    #[test]
    fn not_and_combination_right() {
        let input = &format!("{s} AND NOT {s}", s = TEST_FACT);

        let output = parse_formula(input);
        let expected_output = build_conj(test_formula(None), build_not(test_formula(None)));
        assert_eq!(expected_output, output);
    }

    #[test]
    fn not_and_combination_left_right() {
        let input = &format!("NOT {s} AND NOT {s}", s = TEST_FACT);

        let output = parse_formula(input);
        let expected_output = build_conj(build_not(test_formula(None)), build_not(test_formula(None)));

        assert_eq!(expected_output, output);
    }

    #[test]
    fn not_and_multiple_combination_left_right() {
        let input = &format!("NOT {s} AND {s} AND NOT {s}", s = TEST_FACT);

        let output = parse_formula(input);
        let expected_output = build_conj(
            build_not(test_formula(None)),
            build_conj(test_formula(None), build_not(test_formula(None))),
        );
        assert_eq!(expected_output, output);
    }

    #[test]
    fn exists_basic() {
        let input = &format!("EXISTSx.{}", TEST_FACT);

        let output = parse_formula(input);
        let expected_output = build_exists(vec!["x"], test_formula(None));

        assert_eq!(expected_output, output);
    }

    #[test]
    fn exists_not_basic() {
        let input = &format!("EXISTSx.(NOT {})", TEST_FACT);

        let output = parse_formula(input);
        let expected_output = build_exists(vec!["x"], build_not(test_formula(None)));

        assert_eq!(expected_output, output);
    }

    #[test]
    fn exists_and_basic() {
        let input = &format!("EXISTSx.{s} AND {s}", s = TEST_FACT);

        let output = parse_formula(input);
        let expected_output = build_conj(build_exists(vec!["x"], test_formula(None)), test_formula(None));
        assert_eq!(expected_output, output);
    }

    #[test]
    fn exists_nested_and() {
        let input = &format!("EXISTSx.({s} AND {s})", s = TEST_FACT);

        let output = parse_formula(input);
        let expected_output = build_exists(vec!["x"], build_conj(test_formula(None), test_formula(None)));
        assert_eq!(expected_output, output);
    }

    #[test]
    fn exists_and_not() {
        let input = &format!("EXISTSx . NOT {s} AND NOT {s})", s = TEST_FACT);

        let output = parse_formula(input);
        let expected_output = build_conj(
            build_exists(vec!["x"], build_not(test_formula(None))),
            build_not(test_formula(None)),
        );
        assert_eq!(expected_output, output);
    }

    #[test]
    fn and_exists_not() {
        let input = &format!("{s} AND EXISTS x.{s}", s = TEST_FACT);

        let output = parse_formula(input);
        let expected_output = build_conj(test_formula(None), build_exists(vec!["x"], test_formula(None)));
        assert_eq!(expected_output, output);
    }

    #[test]
    fn and_not_exists() {
        let input = &format!("{s} AND NOT EXISTS x.{s}", s = TEST_FACT);

        let output = parse_formula(input);
        let expected_output = build_conj(
            test_formula(None),
            build_not(build_exists(vec!["x"], test_formula(None))),
        );

        assert_eq!(expected_output, output);
    }

    #[test]
    fn forall_basic() {
        let input = &format!("FORALLx.{}", TEST_FACT);

        let output = parse_formula(input);
        let expected_output = build_forall(vec!["x"], test_formula(None));

        assert_eq!(expected_output, output);
    }

    #[test]
    fn brackets_test() {
        let input = &format!("NOT ({s} AND {s}) AND EXISTSx.({s} AND NOT {s} AND EXISTSy.{s})", s = TEST_FACT);

        let output = parse_formula(input);
        let expected_output = build_conj(
            build_not(build_conj(test_formula(None), test_formula(None))),
            build_exists(
                vec!["x"],
                build_conj(
                    test_formula(None),
                    build_conj(
                        build_not(test_formula(None)),
                        build_exists(vec!["y"], test_formula(None)),
                    ),
                ),
            ),
        );

        assert_eq!(expected_output, output);
    }

    #[test]
    fn equals() {
        let variable = "x";
        let input = &format!("p({v}) AND {v}=5", v = variable);

        let expected = build_conj(
            build_fact("p", vec![variable.clone()]),
            build_equals(variable, Cst(Int(5))),
        );
        let actual = parse_formula(input);
        assert_eq!(expected, actual);
    }

    #[test]
    fn equals_var_var() {
        let variable1 = "x";
        let variable2 = "y";
        let input = &format!("p({v},{w}) AND {v}={w}", v = variable1, w = variable2);

        let expected = build_conj(
            build_fact("p", vec![variable1.clone(), variable2.clone()]),
            build_equals(variable1, Var(variable2.to_string())),
        );
        let actual = parse_formula(input);
        assert_eq!(expected, actual);
    }

    #[test]
    fn not_equals_var_var() {
        let variable1 = "x";
        let variable2 = "y";
        let input = &format!("p({v},{w}) AND NOT {v}={w}", v = variable1, w = variable2);

        let expected = build_conj(
            build_fact("p", vec![variable1.clone(), variable2.clone()]),
            build_not_equals(variable1, Var(variable2.to_string())),
        );
        let actual = parse_formula(input);
        assert_eq!(expected, actual);
    }

    #[test]
    fn prev_inf() {
        let variable1 = "x";
        let input = &format!("PREVIOUS [0,*) p({variable1})");

        let expected = build_prev(
            build_fact("p", vec![variable1.clone()]),
            TimeInterval::new(TS::FINITE(0), TS::INFINITY)
        );
        let actual = parse_formula(input);
        assert_eq!(expected, actual);
    }

    #[test]
    fn equals_conj() {
        let variable = "x";
        let input = &format!("p({v}) AND {v} = 5", v = variable);

        let expected = build_conj(
            build_fact("p", vec![variable]),
            build_equals(variable, Cst(Int(5))),
        );
        let actual = parse_formula(input);
        assert_eq!(expected, actual);
    }

    #[test]
    fn test_filter() {
        let x1 = "x1";
        let x2 = "x2";
        let input = &format!("(P({}) AND P({})) AND {}={}", x1, x2, x1, x2);

        let expected = build_conj(
            build_conj(
                build_fact("P", vec![x1]),
                build_fact("P", vec![x2])
        ),
            build_equals(x1, Var(x2.to_string())),
        );
        let actual = parse_formula(input);
        assert_eq!(expected, actual);
    }

    #[test]
    fn empty_fact() {
        let input = &format!("p()");

        let expected = build_fact("p", vec![]);
        let actual = parse_formula(input);
        assert_eq!(expected, actual);
    }

    #[test]
    fn eos() {
        let input = &format!("<eos>");

        let expected = build_eos();
        let actual = parse_formula(input);
        assert_eq!(expected, actual);
    }

    #[test]
    fn randy1() {
        let input = &format!("(ONCE(0,177) ((NOT (ONCE[0,312] (P0() AND P1()))) SINCE[0,301) P2(x2,x1)))");

        let expected = build_once(
                build_neg_since(
                    build_not(build_once(
                        build_conj(
                            build_fact("P0", vec![]),
                            build_fact("P1", vec![])),
                        TimeInterval::new(TS::new(0), TS::new(312)))),
                    build_fact("P2", vec!["x2", "x1"]),
                    TimeInterval::new(TS::new(0), TS::new(300))
                ), TimeInterval::new(TS::new(1), TS::new(176))
        );
        let actual = parse_formula(input);
        assert_eq!(expected, actual);
    }

    #[test]
    fn rand_4() {
        for f in vec![
            &format!("(ONCE(0,177) ((NOT (ONCE[0,312] (P0() AND P1()))) SINCE[0,301) P2(x2,x1)))"),
            &format!("((P0(x2,x3) AND (x3 = 21)) SINCE(0,211) (P1(x3) SINCE(0,*) (P2(x1,x3,x2) SINCE[0,*) P3(x3,x1,x2,x4))))"),
            &format!("((P0(x6,x3,x1) SINCE(0,381] P1(x3,x1,x5,x6,x2,x4)) OR (((7 = 35) AND P2(x5,x3)) AND P1(x4,x1,x5,x6,x3,x2)))"),
            &format!("(((NOT (ONCE(0,*) (ONCE(0,*) P0(x8,x4,x5,x6)))) UNTIL(0,279) P1(x4,x7,x6,x3,x2,x8,x5,x1)) AND (x2 = 40))"),
            &format!("((P0(x6,x10,x7,x4,x3,x2) AND P1(x8,x2,x6,x1,x3,x5,x9,x10,x4,x7)) AND (NOT ((P2(x5,x2,x10) AND (NOT P3(x2,x10,x5))) AND (NOT P4(x5,x10)))))")
        ] {
            let actual = parse_formula(f);
            println!("{}", actual);
        }
    }

    #[test]
    fn rand_10() {
        for f in vec![
            &format!("((((27 = 36) AND (x1 = 16)) AND (NEXT(0,26) ((NOT P0()) SINCE(0,*) ((NOT (5 = 42)) SINCE(0,446] P1())))) AND ((NOT ((NOT P2()) SINCE(0,385) ((38 = 30) AND (NOT P2())))) SINCE(0,*) (EVENTUALLY[0,344) P3(x2,x1))))"),
            &format!("(ONCE[0,*) (NEXT[0,78] ((ONCE[0,*) ((((NOT (29 = 29)) SINCE[0,*) (22 = 37)) SINCE(0,33) P0(x3)) AND P1(x3))) SINCE(0,*) (EVENTUALLY(0,288) ((NOT (PREVIOUS(0,*) P2(x3,x1,x4,x2))) UNTIL(0,139) P2(x1,x2,x3,x4))))))"),
            &format!("((NEXT[0,211] ((NOT P0(x5,x1)) SINCE(0,399] ((NOT (PREVIOUS(0,266) ((NOT (x2 = 19)) SINCE(0,295) P1(x5,x2)))) SINCE(0,*) P2(x3,x1,x6,x5,x4,x2)))) AND (EVENTUALLY[0,65] (NEXT[0,275] (NEXT[0,46) ((NOT P3()) SINCE[0,*) P4(x2,x5,x4))))))"),

            &format!("(((NOT (P0() SINCE[0,*) P1(x3,x2,x7,x6))) UNTIL(0,84] (EVENTUALLY[0,305) (P2(x1,x6,x5,x8,x7,x4,x3) SINCE(0,*) (P3(x1,x3,x8,x7,x6,x4,x2,x5) AND (x8 = 40))))) AND (NOT (((EXISTS y1. P1(x4,y1,x7,x2)) AND (NEXT(0,363] P1(x5,x2,x4,x7))) AND P4(x4,x3,x7))))"),
            &format!("(EVENTUALLY(0,25] ((P0(x10,x3,x6,x4) AND (P1(x6,x3,x10) AND P2())) SINCE(0,*) (ONCE(0,*) ((ONCE(0,*) (EVENTUALLY[0,103) (NEXT(0,140) P3(x3,x5,x9,x6,x1)))) AND (EXISTS y1. P4(x7,x8,y1,x2,x4,x10,x9,x6,x5))))))"),
            //&format!("EXISTS y1. P4(x7,x8,y1,x2,x4,x10,x9,x6,x5))))))")
        ] {
            let actual = parse_formula(f);
            println!("{}", actual);
        }
    }

    #[test]
    fn rand_20() {
        for f in vec![
            &format!("(((ONCE(0,*) ((PREVIOUS(0,*) (ONCE[0,*) P0())) UNTIL[0,63) P1(x1,x2))) AND (x2 = 22)) AND (ONCE(0,*) (ONCE[0,*) (((ONCE[0,*) (ONCE[0,*) (EXISTS y1. (P2(y1,x2) AND (NOT (EVENTUALLY(0,213) P3(y1))))))) AND ((ONCE[0,346) ((NOT (NEXT[0,274] (P4() SINCE(0,334] (5 = 4)))) SINCE[0,459] P5(x2))) AND (x2 = 8))) AND (x2 = 18)))))"),
            &format!("(EVENTUALLY[0,343) (ONCE[0,240) (ONCE[0,255] ((NOT (EXISTS y1. (EVENTUALLY[0,372) P0(x3,y1,x4,x1)))) SINCE[0,*) (((ONCE(0,*) (((((NOT P1()) UNTIL(0,153) (42 = 31)) SINCE(0,*) P2(x2,x1)) AND (NOT P3(x2,x1))) AND (NOT (x1 = 7)))) AND (NOT P4(x1,x2))) AND ((NOT (x3 = 14)) SINCE[0,*) (((NOT (((P4(x1,x4) AND (NOT P2(x1,x4))) AND P5(x4,x3,x1)) AND (NOT (P5(x4,x1,x3) AND (NOT P5(x3,x1,x4)))))) SINCE(0,194) P6(x3,x4,x2,x1)) OR P0(x1,x4,x2,x3))))))))"),
            &format!("(((EVENTUALLY(0,339) P0(x1,x2,x6,x3)) OR ((P1(x2,x1,x3) UNTIL[0,7] (P2(x1,x6,x2,x3) AND (NOT P2(x2,x1,x6,x3)))) AND (NOT (x1 = 35)))) UNTIL(0,214] (EXISTS y1. (((((P3(y1,x3) AND P3(y1,x3)) AND P4(y1,x3)) AND (NOT (EVENTUALLY(0,446] (P4(y1,x3) AND P5(y1))))) SINCE[0,*) ((NOT (EXISTS y2. (ONCE(0,142) (P6(y1,x4,y2,x2) AND (NOT P2(y2,x2,x4,y1)))))) SINCE[0,195] P0(x4,x2,x3,y1))) SINCE(0,*) (P7(x4,x5,y1,x2,x1,x6,x3) AND (NOT ((NOT P8(x6,y1,x5,x2,x3,x1)) SINCE(0,*) P7(y1,x3,x4,x6,x5,x2,x1)))))))"),
            &format!("((PREVIOUS(0,354) (P0(x5,x7,x1,x2) AND ((EXISTS y1. (P1(x3,y1,x7,x4,x5,x8) OR P1(x8,x7,x5,y1,x3,x4))) SINCE(0,*) P2(x7,x4,x3,x5,x6,x8,x1)))) AND (NOT (((ONCE(0,*) (NEXT(0,150] (ONCE[0,*) (EVENTUALLY(0,237) ((P3(x7) AND ((NOT (20 = 40)) UNTIL[0,375] P4())) AND (x7 = 0)))))) AND (P3(x7) AND (EVENTUALLY[0,149) (P4() SINCE[0,*) P5(x7))))) SINCE[0,*) ((NOT (P6(x4,x6) OR P7(x6,x4))) SINCE(0,*) P8(x4,x6,x7,x5)))))"),
            &format!("((NOT ((P0(x10,x4,x8) OR P1(x10,x8,x4)) OR (ONCE(0,*) (P2(x8,x10,x4) AND (NOT (P3(x10,x4) AND P3(x10,x8))))))) SINCE[0,*) ((ONCE(0,*) (EXISTS y1. (ONCE[0,*) (EVENTUALLY(0,10) ((ONCE[0,*) P4(x4,x3,y1,x2,x8)) AND (NOT (ONCE[0,*) ((P4(y1,x3,x4,x8,x2) AND (x3 = 37)) AND (NOT (NEXT[0,358) (EVENTUALLY(0,27) (P5(y1) AND P5(y1))))))))))))) SINCE[0,*) (P6(x8,x3,x2,x1,x5,x6,x9,x7,x10,x4) AND P6(x5,x7,x2,x3,x9,x8,x6,x1,x4,x10))))"),
        ] {
            let actual = parse_formula(f);
            println!("{}", actual);
        }
    }

    #[test]
    fn nokia() {
        let input = "((ONCE [0,108000] EXISTSu.EXISTSv.insert(u,\'db2\',v,data))) OR EVENTUALLY[0,108000] (EXISTSu.EXISTSv.insert(u,\'db2\',v,data))".to_string();
        let lhs = "ONCE [0,108000] (EXISTSu.EXISTSv.insert(u,\'db2\',v,data))".to_string();
        let rhs = "EVENTUALLY[0,108000] (EXISTSu.EXISTSv.insert(u,\'db2\',v,data))".to_string();

        let lhs_expected = build_once(build_exists(vec!["u"], build_exists(vec!["v"], build_fact("insert", vec!["u", "'db2'", "v", "data"]))), TimeInterval::new(TS::new(0), TS::new(108000)));
        let rhs_expected = build_eventually(build_exists(vec!["u"], build_exists(vec!["v"], build_fact("insert", vec!["u", "'db2'", "v", "data"]))), TimeInterval::new(TS::new(0), TS::new(108000)));

        let lhs_actual = parse_formula(&lhs);
        assert_eq!(lhs_actual, lhs_expected);

        let rhs_actual = parse_formula(&rhs);
        assert_eq!(rhs_actual, rhs_expected);

        let formula_expected = build_disj(lhs_expected, rhs_expected);
        let formula_actual = parse_formula(&input);
        assert_eq!(formula_expected, formula_actual);
    }
}
