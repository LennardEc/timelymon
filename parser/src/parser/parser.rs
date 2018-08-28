use nom::{digit, alpha, alphanumeric};
use nom::IResult::Done;

use parser::formula_syntax_tree::*;
use timeunits::*;

/// The parser has two main components - formulas and regular expressions.
/// These are mutually recursive through the TEMPORAL formula and the EVAL
/// regular expression.
/// This parser uses a non-left recursive descent approach, which means 
/// that all binary operators are right associative.
///
/// The grammar that the parser uses is as follows:
///
/// formula     --> iff
/// iff         --> implication '<->' implication
/// implication --> conj {'->' conj}
/// conj        --> disj {'&&' conj}
/// disj        --> possibly {'||' disj}
/// possibly    --> necessarily {<?> regex}
/// necessarily --> since {<?> regex}
/// since       --> trigger {'<S>' trigger}
/// trigger     --> formula_l1 {'<T>' formula_l1}
/// formula_l1  --> '~' formula_l1         |
///                 formula_l2 
/// formula_l2  --> temporal        | 
///                 once            | 
///                 always          |
///                 prev            | 
///                 '(' formula ')' | 
///                 'E' var '.' formula_l1 | 
///                 'A' var '.' formula_l1 | 
///                 p(arg+)
/// prev        --> '<prev> formula_l2'
/// once        --> '<1> formula_l2'
/// always      --> '<8> formula_l2'
/// temporal    --> '<' regex '|[' start_time ',' end_time ']'
///
/// regex    --> regex_l1 {'+' regex}
/// regex_l1 --> regex_l2 {'.' regex_l1}
/// regex_l2 --> regex_l3 '*' | regex_l3
/// regex_l3 --> eval | '(' regex ')' | '@' | formula
/// eval     --> formula '?'

/// This is the public method to parse a formula.
pub fn parse_formula(s: &str) -> Formula {
    let res = formula(s);
    match res {
        Done(_i, o) => {
            eprintln!("Recognised formula: {}...", o.to_string());
            o
        },
        _ => Formula::FormulaError(String::from(format!("Unable to parse formula: {}", s)))
    }
}

named!(formula<&str, Formula>,
    ws!(do_parse!(
        f: iff >>
        (f)
    ))
);

/// iff = implication {'<->' implication}
named!(iff<&str, Formula>,
    ws!(do_parse!(
        lhs: implication >>
        rhs: opt!(complete!(ws!(do_parse!(
            tag!("<->") >>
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

/// implication = conj {'->' conj}
named!(implication<&str, Formula>,
    ws!(do_parse!(
        lhs: conj >>
        rhs: opt!(complete!(ws!(do_parse!(
            tag!("->") >>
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

/// conj = disj {'&&' conj}
named!(conj<&str, Formula>,
    ws!(do_parse!(
        lhs: disj >>
        rhs: opt!(complete!(ws!(do_parse!(
                 tag!("&&") >>
                 e: conj >>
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

/// disj = possibly {'||' disj}
named!(disj<&str, Formula>,
    ws!(do_parse!(
        lhs: possibly >>
        rhs: opt!(complete!(ws!(do_parse!(
                 tag!("||") >>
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

/// possibly = necessarily {<?> regex}
named!(possibly<&str, Formula>,
    ws!(do_parse!(
        lhs: necessarily >>
        rhs: opt!(complete!(ws!(do_parse!(
            tag!("<?>") >>
            time_frame: interval >>
            r: regex >>
            ((r, time_frame))
        )))) >>
        (
            match rhs {
                Some((r, Some((start, end)))) => build_possibly(lhs, r, TS::new(start), TS::new(end)),
                Some((r, None)) => build_possibly(lhs, r, DEFAULT_START_TIME!(), TS::infinity()),
                None    => lhs
            }
        )
    ))       
);

/// necessarily = since {<!> regex}
named!(necessarily<&str, Formula>,
    ws!(do_parse!(
        lhs: since >>
        rhs: opt!(complete!(ws!(do_parse!(
            tag!("<!>") >>
            time_frame: interval >>
            r: regex >>
            ((r, time_frame))
        )))) >>
        (
            match rhs {
                Some((r, Some((start, end)))) => build_necessarily(lhs, r, TS::new(start), TS::new(end)),
                Some((r, None)) => build_necessarily(lhs, r, DEFAULT_START_TIME!(), TS::infinity()),
                None    => lhs
            }
        )
    ))
);

/// since = trigger {'<S>' trigger}
named!(since<&str, Formula>,
    ws!(do_parse!(
        lhs: trigger >>
        rhs: opt!(complete!(ws!(do_parse!(
                 tag!("<S>") >>
                 time_frame: interval >>
                 e: trigger >>
                 ((e, time_frame))
            )))) >>
        (
            match rhs {
                Some((v, Some((start, end)))) => build_since(lhs, v, TS::new(start), TS::new(end)), 
                Some((v, None)) => build_since(lhs, v, DEFAULT_START_TIME!(), TS::infinity()), 
                None    => lhs
            }
        )
    ))
);

/// trigger = formula_l1 {'<T>' formula_l1}
named!(trigger<&str, Formula>,
    ws!(do_parse!(
        lhs: formula_l1 >>
        rhs: opt!(complete!(ws!(do_parse!(
                 tag!("<T>") >>
                 time_frame: interval >>
                 e: formula_l1 >>
                 ((e, time_frame))
            )))) >>
        (
            match rhs {
                Some((v, Some((start, end)))) => build_trigger(lhs, v, TS::new(start), TS::new(end)), 
                Some((v, None)) => build_trigger(lhs, v, DEFAULT_START_TIME!(), TS::infinity()), 
                None    => lhs
            }
        )
    ))
);

named!(equals<&str, Formula>,
    ws!(do_parse!(
        var: variable >>
        tag!("==") >>
        val: ws!(alt_complete!(
                string | number
            )) >>
        ({
            match var {
                Arg::Var(v) => build_equals(&v, val),
                _ => panic!("Parser error. Lhs of equals should be a variable
                             name.")
            }
        })
    ))       
);

named!(not_equals<&str, Formula>,
    ws!(do_parse!(
        var: variable >>
        tag!("!=") >>
        val: ws!(alt_complete!(
                string | number
            )) >>
        ({
            match var {
                Arg::Var(v) => build_not_equals(&v, val),
                _ => panic!("Parser error. Lhs of not_equals should be a variable
                             name.")
            }
        })
    ))       
);

/// formula_l1 = not | formula_l2
named!(formula_l1<&str, Formula>,
    ws!(alt_complete!(
        not | formula_l2
    ))
);

/// formula_l2 = temporal | once | always | prev | bracketted_formula |
///              exists | forall | fact
named!(formula_l2<&str, Formula>,
    ws!(alt_complete!(
        true_f | false_f | temporal | once | always | prev | bracketted_formula | exists | forall | fact | equals | not_equals
    ))   
);

/// Parses a FACT of the form:
///   fact_name(arg+)
named!(fact<&str, Formula>,
    ws!(do_parse!(
        name: take_while!(|c| {
            let forbidden_fact_name_chars = ['(', ')', '<', '|', '[', ']', '@',
                                             '.', '+', '?', '='];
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

named!(true_f<&str, Formula>,
    ws!(do_parse!(
        tag!("true") >>
        (build_true())
    ))    
);

named!(false_f<&str, Formula>,
    ws!(do_parse!(
        tag!("false") >>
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
        tag!("~") >>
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
        tag!("E") >>
        var: alpha >>
        tag!(".") >>
        t: formula_l1 >>
        (build_exists(var, t)) 
    ))       
);

/// Parses a FOR ALL formula of the form:
///   'A' var '.' formula_l1
/// It parses a formula_l1, because it has lower precedence than the AND operator.
///   Ax.p(4) && p(6) = (Ax.p(4)) && p(6)
///   Ax.~p(4) = Ax.(~p(4))
named!(forall<&str, Formula>,
    ws!(do_parse!(
        tag!("A") >>
        var: alpha >>
        tag!(".") >>
        f: formula_l1 >>
        (build_forall(var, f)) 
    ))       
);

/// Parses a TEMPORAL formula of the form:
///   < regex |[start_time, end_time]
named!(temporal<&str, Formula>,
    ws!(do_parse!(
        tag!("<") >>
        r: regex >>
        tag!("|") >>
        time_frame: interval >>
        (
            match time_frame {
                Some((start, end)) => {
                    build_temporal(r, TS::new(start), TS::new(end))
                },
                None => {
                    build_temporal(r, DEFAULT_START_TIME!(), TS::infinity())
                }
            }
        )
    ))       
);

/// Parses a ONCE formula of the form:
///   <1> formula_l2
named!(once<&str, Formula>,
    ws!(do_parse!(
        tag!("<1>") >>
        time_frame: interval >>
        f: formula_l2 >>
        (
            match time_frame {
                Some((start, end)) => build_once(f, TS::new(start), TS::new(end)),
                None => build_once(f, DEFAULT_START_TIME!(), TS::infinity())
            }
        )
    ))
);

/// Parses an ALWAYS formula of the form:
///   <8> formula_l2
named!(always<&str, Formula>,
    ws!(do_parse!(
        tag!("<8>") >>
        time_frame: interval >>
        f: formula_l2 >>
        (
            match time_frame {
                Some((start, end)) => build_always(f, TS::new(start), TS::new(end)),
                None => build_always(f, DEFAULT_START_TIME!(), TS::infinity())
            }
        )
    ))
);

/// Parses a PREV formula of the form:
///   <prev> formula_l2
named!(prev<&str, Formula>,
    ws!(do_parse!(
        tag!("<prev>") >>
        time_frame: interval >>
        f: formula_l2 >>
        (
            match time_frame {
                Some((start, end)) => build_prev(f, TS::new(start), TS::new(end)),
                None => build_prev(f, DEFAULT_START_TIME!(), TS::infinity())
            }
        )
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
        (Arg::Str(s.to_string()))
    ))
);

/// Numeric arguments are of the form:
///  - 5
named!(number<&str, Arg>,
    ws!(do_parse!(
        n: digit >>
        (Arg::Int(n.parse::<i32>().unwrap()))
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

/// Parses a time interval of the form
///   [start, end]
/// This time interval is used for temporal expressions like possibly, always,
/// necessarily, once, trigger, etc
named!(interval<&str, Option<(usize, usize)>>, 
    opt!(complete!(ws!(do_parse!(
       tag!("[") >>
       start: digit >>
       tag!(",") >>
       end: digit >>
       tag!("]") >> 
       ({(start.parse::<usize>().unwrap(), end.parse::<usize>().unwrap())})
    ))))
);

/// ============ REGEX PARSERS ============
/// Regular expressions can only occur inside a TEMPORAL formula.

/// This is the top-most regular expression function. It parses a UNION
/// regular expression:
///   regex = regex_l1 {'+' regex}
/// The {'+' regex} part is optional, which allows the parsing to be
/// propagated to the next parser. This makes the UNION operator
/// right-associative.
named!(regex<&str, Regex>,
    ws!(do_parse!(
        lhs: regex_l1 >>
        rhs: opt!(complete!(ws!(do_parse!(
                tag!("+") >>
                r: regex >>
                (r)
            )))) >>
        (
            match rhs {
                Some(v) => build_union(lhs, v), 
                None    => lhs
            }
        )
    ))
);

/// Parses a concatenation regular expression of the form:
///   regex_l1 = regex_l2 {'.' regex_l1}
/// The {'.' regex_l1} is optional, same as with the UNION operator.
named!(regex_l1<&str, Regex>,
    ws!(do_parse!(
        lhs: regex_l2 >>
        rhs: opt!(complete!(ws!(do_parse!(
                tag!(".") >>
                r: regex_l1 >>
                (r)
            )))) >>
        (
            match rhs {
                Some(v) => build_concat(lhs, v), 
                None    => lhs
            }
        )
    ))
);

/// regex_l2 = multi | regex_l3
named!(regex_l2<&str, Regex>,
    ws!(alt_complete!(
        multi | regex_l3
    ))
);

/// Parses a Kleene star expression of the form:
///   regex_l3 '*'
/// It parses a regex_l3, because of the precedence. I.e:
///   r + r* = (r + (r*))
///   r.r* = (r.(r*))
named!(multi<&str, Regex>,
    ws!(do_parse!(
        r: regex_l3 >>
        tag!("*") >>
        (build_multi(r))
    ))       
);

/// regex_l3 = bracketted_regex | eval | stub | formula_shortcut
named!(regex_l3<&str, Regex>,
    ws!(alt_complete!(
        bracketted_regex | eval | stub | formula_shortcut
    ))
);

/// Stubs are used as placeholders in regular expressions.
/// They are expressed by '@'.
named!(stub<&str, Regex>,
    ws!(do_parse!(
        tag!("@") >>
        (build_stub())
    ))
);

/// Parses a formula evaluation regular expression of the form:
///   formula ?
named!(eval<&str, Regex>,
    ws!(do_parse!(
        f: formula >>
        tag!("?") >>
        (build_eval(f))
    ))       
);

/// Parses a bracketed regular expression. Brackets take precedence over
/// all operators.
named!(bracketted_regex<&str, Regex>,
    ws!(delimited!(       
        tag!("("),
        regex,
        tag!(")")
    ))       
);

/// This is a convenience feature where a formula in a regex position is
/// automatically converted to a regex.
named!(formula_shortcut<&str, Regex>,
    ws!(do_parse!(
        f: formula >>
        (build_regex_shortcut(f))
    ))
);

#[cfg(test)]
mod tests {
    use parse_formula;
    use super::timeunits::TS;
    use super::constants::TEST_FACT;
    use formula_syntax_tree::*;
    use formula_syntax_tree::Formula::*;
    use formula_syntax_tree::Arg::{Int, Var, Str};
    
    #[test]
    fn implication_basic() {
        let input =  &format!("{s}->{s}", s = TEST_FACT);
        let output = parse_formula(input);
        let expected_output = build_implication(TEST_FORMULA!(), TEST_FORMULA!()); 
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn iff_basic() {
        let input =  &format!("{s}<->{s}", s = TEST_FACT);
        let output = parse_formula(input);
        let expected_output = build_iff(TEST_FORMULA!(), TEST_FORMULA!()); 
        assert_eq!(expected_output, output);
    }

    #[test]
    fn fact_basic() {
        let output =  parse_formula("p(5)");
        let expected_output = build_fact_int("p", vec![5]); 
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn since_basic() {
        let input =  &format!("{s}<S>{s}", s = TEST_FACT);
        let output = parse_formula(input);
        let expected_output = build_since(TEST_FORMULA!(), TEST_FORMULA!(), DEFAULT_START_TIME!(), TS::infinity()); 
        assert_eq!(expected_output, output);
    }

    #[test]
    fn trigger_basic() {
        let input =  &format!("{s}<T>{s}", s = TEST_FACT);
        let output = parse_formula(input);
        let expected_output = build_trigger(TEST_FORMULA!(), TEST_FORMULA!(), DEFAULT_START_TIME!(), TS::infinity()); 
        assert_eq!(expected_output, output);
    }

    #[test]
    fn once_basic() {
        let input =  &format!("<1>{s}", s = TEST_FACT);
        let output = parse_formula(input);
        let expected_output = build_once(TEST_FORMULA!(), DEFAULT_START_TIME!(), TS::infinity()); 
        assert_eq!(expected_output, output);
    }

    #[test]
    fn always_basic() {
        let input =  &format!("<8>{s}", s = TEST_FACT);
        let output = parse_formula(input);
        let expected_output = build_always(TEST_FORMULA!(), DEFAULT_START_TIME!(), TS::infinity()); 
        assert_eq!(expected_output, output);
    }

    #[test]
    fn prev_basic() {
        let input =  &format!("<prev> {s}", s = TEST_FACT);
        let output = parse_formula(input);
        let expected_output = build_prev(TEST_FORMULA!(), DEFAULT_START_TIME!(), TS::infinity()); 
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn formula_shortcut_basic() {
        let input =  &format!("<{s}|[{st}, {e}]", s = TEST_FACT, st = START_TIME!(), e = END_TIME!());
        let output = parse_formula(input);
        let expected_output = build_temporal(build_regex_shortcut(TEST_FORMULA!()), START_TIME!(), END_TIME!());
        assert_eq!(expected_output, output);
    }

    #[test]
    fn possibly_basic() {
        let input =  &format!("{s}<?>@", s = TEST_FACT);
        let output = parse_formula(input);
        let expected_output = build_possibly(TEST_FORMULA!(), build_stub(), DEFAULT_START_TIME!(), TS::infinity()); 
        assert_eq!(expected_output, output);
    }

    #[test]
    fn necesarily_basic() {
        let input =  &format!("{s}<!>@", s = TEST_FACT);
        let output = parse_formula(input);
        let expected_output = build_necessarily(TEST_FORMULA!(), build_stub(), DEFAULT_START_TIME!(), TS::infinity());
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
        let output =  parse_formula("p(4, 3, 2, 1)");
        let expected_output = build_fact_int("p", vec![4, 3, 2, 1]);
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn fact_basic_string() {
        let output = parse_formula(TEST_FACT);
        let expected_output = TEST_FORMULA!();
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn fact_multiple_arguments_strings() {
        let output = parse_formula("p('foo', 'bar')");
        let expected_output = build_fact("p", vec!["'foo'","'bar'"]);
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn fact_multiple_arguments_mixed_strings_and_integers() {
        let output = parse_formula("p('foo', 1, 'bar', 'foobar', 2, x)");
        let expected_output = build_fact_args("p", vec![Str("foo".into()), Int(1), Str("bar".into()), Str("foobar".into()), Int(2), Var("x".into())]);
        
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn and_basic() {
        let output = parse_formula(&format!("{s}&&{s}", s = TEST_FACT));
        let expected_output = build_conj(TEST_FORMULA!(), TEST_FORMULA!()); 
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn and_multiple() {
        let input = &format!("{s}&&{s}&&{s}", s = TEST_FACT);
        let output = parse_formula(input);
        let expected_output = build_conj(TEST_FORMULA!(), build_conj(TEST_FORMULA!(), TEST_FORMULA!())); 
    
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn disjunction_simple() {
        let input = &format!("{s}||{s}", s = TEST_FACT);
        let output = parse_formula(input);
        let expected_output = build_disj(TEST_FORMULA!(), TEST_FORMULA!()); 
    
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn disjunction_and_precedence() {
        let input = &format!("{s}||{s}&&{s}||{s}", s = TEST_FACT);
        let output = parse_formula(input);
        let expected_output = build_conj(build_disj(TEST_FORMULA!(), TEST_FORMULA!()), build_disj(TEST_FORMULA!(), TEST_FORMULA!())); 
    
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn disjunction_exists() {
        let input = &format!("Ex.{s}||{s}", s = TEST_FACT);
        let output = parse_formula(input);
        let expected_output = build_disj(build_exists("x", TEST_FORMULA!()), TEST_FORMULA!()); 
    
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn not_basic() {
        let input = &format!("~{}", TEST_FACT);
        
        let output = parse_formula(input);
        let expected_output = build_not(TEST_FORMULA!());    
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn not_double() {
        let input = &format!("~~{}", TEST_FACT);
        
        let output = parse_formula(input);
        let expected_output = build_not(build_not(TEST_FORMULA!()));
        
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn not_and_combination_left() {
        let input = &format!("~{s} && {s}", s = TEST_FACT);
    
        let output = parse_formula(input);
        let expected_output = build_conj(build_not(TEST_FORMULA!()), TEST_FORMULA!());
    
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn not_and_combination_right() {
        let input = &format!("{s} && ~{s}", s = TEST_FACT);
    
        let output = parse_formula(input);
        let expected_output = build_conj(TEST_FORMULA!(), build_not(TEST_FORMULA!()));
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn not_and_combination_left_right() {
        let input = &format!("~{s} && ~{s}", s = TEST_FACT);
    
        let output = parse_formula(input);
        let expected_output = build_conj(build_not(TEST_FORMULA!()), build_not(TEST_FORMULA!()));
    
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn not_and_multiple_combination_left_right() {
        let input = &format!("~{s} && {s} && ~{s}", s = TEST_FACT);
    
        let output = parse_formula(input);
        let expected_output = build_conj(build_not(TEST_FORMULA!()), build_conj(TEST_FORMULA!(), build_not(TEST_FORMULA!())));
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn exists_basic() {
        let input = &format!("Ex.{}", s = TEST_FACT);
    
        let output = parse_formula(input);
        let expected_output = build_exists("x", TEST_FORMULA!());
    
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn exists_not_basic() {
        let input = &format!("Ex.~{}", s = TEST_FACT);
    
        let output = parse_formula(input);
        let expected_output = build_exists("x", build_not(TEST_FORMULA!()));
    
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn exists_and_basic() {
        let input = &format!("Ex.{s}&&{s}", s = TEST_FACT);
    
        let output =  parse_formula(input);
        let expected_output = build_conj(build_exists("x", TEST_FORMULA!()), TEST_FORMULA!());
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn exists_nested_and() {
        let input = &format!("Ex.({s}&&{s})", s = TEST_FACT);
    
        let output = parse_formula(input);
        let expected_output = build_exists("x", build_conj(TEST_FORMULA!(), TEST_FORMULA!()));
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn exists_and_not() {
        let input = &format!("Ex.~{s}&&~{s})", s = TEST_FACT);
    
        let output = parse_formula(input);
        let expected_output = build_conj(build_exists("x", build_not(TEST_FORMULA!())), build_not(TEST_FORMULA!()));
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn and_exists_not() {
        let input = &format!("{s}&&Ex.{s}", s = TEST_FACT);
    
        let output = parse_formula(input);
        let expected_output = build_conj(TEST_FORMULA!(), build_exists("x", TEST_FORMULA!()));
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn and_not_exists() {
        let input = &format!("{s}&&~Ex.{s}", s = TEST_FACT);
    
        let output = parse_formula(input);
        let expected_output = build_conj(TEST_FORMULA!(), build_not(build_exists("x", TEST_FORMULA!())));
    
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn forall_basic() {
        let input = &format!("Ax.{}", s = TEST_FACT);
    
        let output = parse_formula(input);
        let expected_output = build_forall("x", TEST_FORMULA!());
    
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn brackets_test() {
        let input = &format!("~({s}&&{s})&&Ex.({s}&&~{s}&&Ey.{s})", s = TEST_FACT);
    
        let output = parse_formula(input);
        let expected_output = build_conj(build_not(build_conj(TEST_FORMULA!(), TEST_FORMULA!())), build_exists("x", build_conj(TEST_FORMULA!(), build_conj(build_not(TEST_FORMULA!()), build_exists("y", TEST_FORMULA!())))));
    
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn temporal_build_stub() {
        let input = &format!("<@|[{st}, {e}]", st = START_TIME!(), e = END_TIME!());
    
        let output = parse_formula(input);
        let expected_output = build_temporal(build_stub(), START_TIME!(), END_TIME!());
    
        assert_eq!(expected_output, output);
    }

    #[test]
    fn temporal_no_time_frame() {
        let input = &format!("<@|");

        let output = parse_formula(input);
        let expected_output = build_temporal(build_stub(), DEFAULT_START_TIME!(), TS::infinity());

        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn stub_and() {
        let input = &format!("{s} && <@|[{st}, {e}]", s = TEST_FACT, st = START_TIME!(), e = END_TIME!());
    
        let output = parse_formula(input);
        let expected_output = build_conj(TEST_FORMULA!(),build_temporal(build_stub(), START_TIME!(), END_TIME!()));
    
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn eval_f_test() {
        let input = &format!("<{s}?|[{st}, {e}]", s = TEST_FACT, st = START_TIME!(), e = END_TIME!());
    
        let output = parse_formula(input);
        let expected_output = build_temporal(build_eval(TEST_FORMULA!()), START_TIME!(), END_TIME!());
    
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn eval_f_and() {
        let input = &format!("<{s}&&{s}?|[{st}, {e}]", s = TEST_FACT, st = START_TIME!(), e = END_TIME!());
    
        let output = parse_formula(input);
        let expected_output = build_temporal(build_eval(build_conj(TEST_FORMULA!(), TEST_FORMULA!())), START_TIME!(), END_TIME!());
    
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn multi_basic() {
        let output = parse_formula(&format!("<@*|[{st},{e}]", st = START_TIME!(), e = END_TIME!()));
    
        let expected_output = build_temporal(build_multi(build_stub()), START_TIME!(), END_TIME!());
    
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn multi_eval_basic() {
        let input = &format!("<{s}?*|[{st},{e}]", s = TEST_FACT, st = START_TIME!(), e = END_TIME!());
        let output = parse_formula(input);
    
        let expected_output = build_temporal(build_multi(build_eval(TEST_FORMULA!())), START_TIME!(), END_TIME!());
    
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn multi_eval_and() {
        let input = &format!("<{s}&&{s}?*|[{st},{e}]", s = TEST_FACT, st = START_TIME!(), e = END_TIME!());
        let output = parse_formula(input);
    
        let expected_output = build_temporal(build_multi(build_eval(build_conj(TEST_FORMULA!(),TEST_FORMULA!()))), START_TIME!(), END_TIME!());
    
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn multi_eval_not() {
        let input = &format!("<~{s}?*|[{st},{e}]", s = TEST_FACT, st = START_TIME!(), e = END_TIME!());
        let output = parse_formula(input);
    
        let expected_output = build_temporal(build_multi(build_eval(build_not(TEST_FORMULA!()))), START_TIME!(), END_TIME!());
    
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn multi_eval_exists() {
        let input = &format!("<Ex.{s}?*|[{st},{e}]", s = TEST_FACT, st = START_TIME!(), e = END_TIME!());
        let output = parse_formula(input);
    
        let expected_output = build_temporal(build_multi(build_eval(build_exists("x", TEST_FORMULA!()))), START_TIME!(), END_TIME!());
    
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn multi_eval_exists_and() {
        let input = &format!("<Ex.{s}&&{s}?*|[{st},{e}]", s = TEST_FACT, st = START_TIME!(), e = END_TIME!());
        let output = parse_formula(input);
    
        let expected_output = build_temporal(build_multi(build_eval(build_conj(build_exists("x", TEST_FORMULA!()),TEST_FORMULA!()))), START_TIME!(), END_TIME!());
    
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn union_basic() {
        let input = &format!("<@+@|[{st},{e}]", st = START_TIME!(), e = END_TIME!());
        let output = parse_formula(input);
    
        let expected_output = build_temporal(build_union(build_stub(), build_stub()), START_TIME!(), END_TIME!());
    
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn union_eval_basic() {
        let input = &format!("<{s}?+{s}?|[{st},{e}]", s = TEST_FACT, st = START_TIME!(), e = END_TIME!());
        let output = parse_formula(input);
    
        let expected_output = build_temporal(build_union(build_eval(TEST_FORMULA!()), build_eval(TEST_FORMULA!())), START_TIME!(), END_TIME!());
    
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn union_eval_multi() {
        let input = &format!("<{s}?*+{s}?*|[{st},{e}]", s = TEST_FACT, st = START_TIME!(), e = END_TIME!());
        let output = parse_formula(input);
    
        let expected_output = build_temporal(build_union(build_multi(build_eval(TEST_FORMULA!())), build_multi(build_eval(TEST_FORMULA!()))), START_TIME!(), END_TIME!());
    
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn union_eval_double() {
        let input = &format!("<{s}?+{s}?+{s}?|[{st},{e}]", s = TEST_FACT, st = START_TIME!(), e = END_TIME!());
        let output = parse_formula(input);
    
        let expected_output = build_temporal(build_union(build_eval(TEST_FORMULA!()), build_union(build_eval(TEST_FORMULA!()), build_eval(TEST_FORMULA!()))), START_TIME!(), END_TIME!());
    
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn bracket_dominance_basic() {
        let input = &format!("<(@+@)+@|[{st},{e}]", st = START_TIME!(), e = END_TIME!());
        let output = parse_formula(input);
    
        let expected_output = build_temporal(build_union(build_union(build_stub(), build_stub()), build_stub()), START_TIME!(), END_TIME!());
    
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn bracket_dominance_multi() {
        let input = &format!("<(@+@)*|[{st},{e}]", st = START_TIME!(), e = END_TIME!());
        let output = parse_formula(input);
    
        let expected_output = build_temporal(build_multi(build_union(build_stub(), build_stub())), START_TIME!(), END_TIME!());
    
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn bracket_dominance_complex() {
        let input = &format!("<((@+@)*+({s}?*)*)+{s}?|[{st},{e}]", s = TEST_FACT, st = START_TIME!(), e = END_TIME!());
        let output = parse_formula(input);
    
        let expected_output = build_temporal(build_union(build_union(build_multi(build_union(build_stub(),build_stub())),build_multi(build_multi(build_eval(TEST_FORMULA!())))),build_eval(TEST_FORMULA!())), START_TIME!(), END_TIME!()); 
    
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn nested_build_temporal() {
        let input = &format!("<<{s}?|[1, 1]?|[{st},{e}]", s = TEST_FACT, st = START_TIME!(), e = END_TIME!());
        let output = parse_formula(input);
    
        let expected_output = build_temporal(build_eval(build_temporal(build_eval(TEST_FORMULA!()), TS::new(1), TS::new(1))), START_TIME!(), END_TIME!()); 
    
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn concat_basic() {
        let input = &format!("<@.@|[{st}, {e}]", st = START_TIME!(), e = END_TIME!());
        let output = parse_formula(input);
    
        let expected_output = build_temporal(build_concat(build_stub(), build_stub()), START_TIME!(), END_TIME!()); 
    
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn concat_basic_multi() {
        let input = &format!("<@*.@*|[{st}, {e}]", st = START_TIME!(), e = END_TIME!());
        let output = parse_formula(input);
    
        let expected_output = build_temporal(build_concat(build_multi(build_stub()), build_multi(build_stub())), START_TIME!(), END_TIME!()); 
    
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn concat_eval_basic() {
        let input = &format!("<{s}?.{s}?|[{st}, {e}]", s = TEST_FACT, st = START_TIME!(), e = END_TIME!());
        let output = parse_formula(input);
    
        let expected_output = build_temporal(build_concat(build_eval(TEST_FORMULA!()), build_eval(TEST_FORMULA!())), START_TIME!(), END_TIME!()); 
    
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn concat_eval_multi() {
        let input = &format!("<{s}?*.{s}?*|[{st}, {e}]", s = TEST_FACT, st = START_TIME!(), e = END_TIME!());
        let output = parse_formula(input);
    
        let expected_output = build_temporal(build_concat(build_multi(build_eval(TEST_FORMULA!())), build_multi(build_eval(TEST_FORMULA!()))), START_TIME!(), END_TIME!()); 
    
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn concat_union_basic() {
        let input = &format!("<@.@ + @|[{st}, {e}]", st = START_TIME!(), e = END_TIME!());
        let output = parse_formula(input);
    
        let expected_output = build_temporal(build_union(build_concat(build_stub(), build_stub()), build_stub()), START_TIME!(), END_TIME!()); 
    
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn concat_union_basic_bracket_dominance() {
        let input = &format!("<@.(@ + @)|[{st}, {e}]", st = START_TIME!(), e = END_TIME!());
        let output = parse_formula(input);
    
        let expected_output = build_temporal(build_concat(build_stub(), build_union(build_stub(), build_stub())), START_TIME!(), END_TIME!()); 
    
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn concat_union_basic_multi_bracket_dominance() {
        let input = &format!("<@.(@ + @)*|[{st}, {e}]", st = START_TIME!(), e = END_TIME!());
        let output = parse_formula(input);
    
        let expected_output = build_temporal(build_concat(build_stub(), build_multi(build_union(build_stub(), build_stub()))), START_TIME!(), END_TIME!()); 
    
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn concat_union_basic_eval_multi_bracket_dominance() {
        let input = &format!("<{s}?.({s}? + {s}?)*|[{st}, {e}]", s = TEST_FACT, st = START_TIME!(), e = END_TIME!());
        let output = parse_formula(input);
    
        let expected_output = build_temporal(build_concat(build_eval(TEST_FORMULA!()), build_multi(build_union(build_eval(TEST_FORMULA!()), build_eval(TEST_FORMULA!())))), START_TIME!(), END_TIME!()); 
    
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn concat_double() {
        let input = &format!("<@.@.@|[{st}, {e}]", st = START_TIME!(), e = END_TIME!());
        let output = parse_formula(input);
    
        let expected_output = build_temporal(build_concat(build_stub(), build_concat(build_stub(), build_stub())), START_TIME!(), END_TIME!()); 
    
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn necessarily_time_frame() {
        let input = &format!("{s} <!>[{st}, {e}] @", s = TEST_FACT, st = START_TIME!(), e = END_TIME!());
        let output = parse_formula(input);
    
        let expected_output = build_necessarily(TEST_FORMULA!(), build_stub(), START_TIME!(), END_TIME!());
    
        assert_eq!(expected_output, output);
    }

    #[test]
    fn possibly_time_frame() {
        let input =  &format!("{s}<?>[{st}, {e}]@", s = TEST_FACT, st = START_TIME!(), e = END_TIME!());
        let output = parse_formula(input);
        let expected_output = build_possibly(TEST_FORMULA!(), build_stub(), START_TIME!(), END_TIME!()); 
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn since_time_frame() {
        let input =  &format!("{s}<S>[{st}, {e}]{s}", s = TEST_FACT, st = START_TIME!(), e = END_TIME!());
        let output = parse_formula(input);
        let expected_output = build_since(TEST_FORMULA!(), TEST_FORMULA!(), START_TIME!(), END_TIME!()); 
        assert_eq!(expected_output, output);
    }

    #[test]
    fn trigger_time_frame() {
        let input =  &format!("{s}<T>[{st}, {e}]{s}", s = TEST_FACT, st = START_TIME!(), e = END_TIME!());
        let output = parse_formula(input);
        let expected_output = build_trigger(TEST_FORMULA!(), TEST_FORMULA!(), START_TIME!(), END_TIME!()); 
        assert_eq!(expected_output, output);
    }

    #[test]
    fn once_time_frame() {
        let input =  &format!("<1>[{st}, {e}]{s}", s = TEST_FACT, st = START_TIME!(), e = END_TIME!());
        let output = parse_formula(input);
        let expected_output = build_once(TEST_FORMULA!(), START_TIME!(), END_TIME!()); 
        assert_eq!(expected_output, output);
    }

    #[test]
    fn always_time_frame() {
        let input =  &format!("<8>[{st}, {e}] {s}", s = TEST_FACT, st = START_TIME!(), e = END_TIME!());
        let output = parse_formula(input);
        let expected_output = build_always(TEST_FORMULA!(), START_TIME!(), END_TIME!()); 
        assert_eq!(expected_output, output);
    }

    #[test]
    fn prev_time_frame() {
        let input =  &format!("<prev>[{st}, {e}] {s}", s = TEST_FACT, st = START_TIME!(), e = END_TIME!());
        let output = parse_formula(input);
        let expected_output = build_prev(TEST_FORMULA!(), START_TIME!(), END_TIME!()); 
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn once_exists() {
        let input =  &format!("<1>[{st}, {e}]Ex.{s}", s = TEST_FACT,
                                                      st = START_TIME!(),
                                                      e = END_TIME!());
        let output = parse_formula(input);
        let expected_output = build_once(build_exists("x".into(), TEST_FORMULA!()),
                                         START_TIME!(), END_TIME!()); 
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn equals() {
        let variable = "x";
        let input =  &format!("{v}==5", v = variable);
        
        let expected = build_equals(variable, Arg::Int(5));
        let actual = parse_formula(input);
        assert_eq!(expected, actual);
    }
    
    #[test]
    fn equals_conj() {
        let variable = "x";
        let input =  &format!("p({v}) && {v} == 5", v = variable);
        
        let expected = build_conj(build_fact("p", vec![variable]),
                                  build_equals(variable, Arg::Int(5)));
        let actual = parse_formula(input);
        assert_eq!(expected, actual);
    }
    
}
