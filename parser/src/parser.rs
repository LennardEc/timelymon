use nom::{digit, alpha, alphanumeric};
use types::*;
use constants::INFINITY;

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
/// formula_l1  --> '~' formula_l1 |'E' var '.' formula_l2 | formula_l2 
/// formula_l2  --> temporal | p(arg+) | '(' formula ')' | prev | once | always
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
named!(pub formula<&str, Formula>,
    ws!(do_parse!(
        f: iff >>
        (f)
    ))
);

/// iff = implication {'<->' implication}
named!(iff<&str, Formula>,
    ws!(do_parse!(
        lhs: implication >>
        rhs: opt!(complete!(do_parse!(
            tag!("<->") >>
            f: implication >>
            (f)
        ))) >>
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
        rhs: opt!(complete!(do_parse!(
            tag!("->") >>
            f: conj >>
            (f)
        ))) >>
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
        rhs: opt!(complete!(do_parse!(
                 tag!("&&") >>
                 e: conj >>
                 (e)
            ))) >>
        (
            match rhs {
                Some(v) => build_and(lhs, v), 
                None    => lhs
            }
        )
    ))
);

/// disj = since {'||' disj}
named!(disj<&str, Formula>,
    ws!(do_parse!(
        lhs: possibly >>
        rhs: opt!(complete!(do_parse!(
                 tag!("||") >>
                 e: disj >>
                 (e)
            ))) >>
        (
            match rhs {
                Some(v) => build_or(lhs, v), 
                None    => lhs
            }
        )
    ))
);

/// possibly = necessarily {<?> regex}
named!(possibly<&str, Formula>,
    ws!(do_parse!(
        lhs: necessarily >>
        rhs: opt!(complete!(do_parse!(
            tag!("<?>") >>
            r: regex >>
            (r)
        ))) >>
        (
            match rhs {
                Some(r) => build_possibly(lhs, r),
                None    => lhs
            }
        )
    ))       
);

/// necessarily = since {<!> regex}
named!(necessarily<&str, Formula>,
    ws!(do_parse!(
        lhs: since >>
        rhs: opt!(complete!(do_parse!(
            tag!("<!>") >>
            r: regex >>
            (r)
        ))) >>
        (
            match rhs {
                Some(r) => build_necessarily(lhs, r),
                None    => lhs
            }
        )
    ))
);

/// since = trigger {'<S>' trigger}
named!(since<&str, Formula>,
    ws!(do_parse!(
        lhs: trigger >>
        rhs: opt!(complete!(do_parse!(
                 tag!("<S>") >>
                 e: trigger >>
                 (e)
            ))) >>
        (
            match rhs {
                Some(v) => build_since(lhs, v), 
                None    => lhs
            }
        )
    ))
);

/// trigger = formula_l1 {'<T>' formula_l1}
named!(trigger<&str, Formula>,
    ws!(do_parse!(
        lhs: formula_l1 >>
        rhs: opt!(complete!(do_parse!(
                 tag!("<T>") >>
                 e: formula_l1 >>
                 (e)
            ))) >>
        (
            match rhs {
                Some(v) => build_trigger(lhs, v), 
                None    => lhs
            }
        )
    ))
);

/// formula_l1 = not | exists | formula_l2
named!(formula_l1<&str, Formula>,
    ws!(alt!(
        not | exists | formula_l2
    ))
);

/// formula_l2 = temporal | fact | once | always | prev | bracketted_formula 
named!(formula_l2<&str, Formula>,
    ws!(alt!(
        temporal | fact | once | always | prev | bracketted_formula
    ))   
);

/// Parses a FACT of the form:
///   fact_name(arg+)
named!(fact<&str, Formula>,
    ws!(do_parse!(
        name: alpha >>
        args: delimited!(
            char!('('),
            separated_list!(char!(','), arg),
             char!(')')
        ) >> 
        (build_fact(name, args))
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

/// Parses a TEMPORAL formula of the form:
///   < regex |[start_time, end_time]
named!(temporal<&str, Formula>,
    ws!(do_parse!(
        tag!("<") >>
        r: regex >>
        tag!("|") >>
        time_frame: opt!(complete!(ws!(do_parse!(
            tag!("[") >>
            start: digit >>
            tag!(",") >>
            end: digit >>
            tag!("]") >> 
            (start, end)
        )))) >>
        (
            match time_frame {
                Some((start, end)) => {
                    build_temporal(start.parse::<i32>().unwrap(),
                            end.parse::<i32>().unwrap(),
                            r)
                },
                None => {
                    build_temporal(INFINITY, INFINITY, r)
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
        f: formula_l2 >>
        (build_once(f))
    ))
);

/// Parses an ALWAYS formula of the form:
///   <8> formula_l2
named!(always<&str, Formula>,
    ws!(do_parse!(
        tag!("<8>") >>
        f: formula_l2 >>
        (build_always(f))
    ))
);

/// Parses a PREV formula of the form:
///   <prev> formula_l2
named!(prev<&str, Formula>,
    ws!(do_parse!(
        tag!("<prev>") >>
        f: formula_l2 >>
        (build_prev(f))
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
named!(arg<&str, &str>,
    ws!(do_parse!(
        argument: alt!(
            delimited!(
                opt!(tag_s!("'")),
                alphanumeric,
                opt!(tag_s!(("'"))
            )) |
            alphanumeric) >>
        (argument)
    ))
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
        rhs: opt!(complete!(do_parse!(
                tag!("+") >>
                r: regex >>
                (r)
            ))) >>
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
        rhs: opt!(complete!(do_parse!(
                tag!(".") >>
                r: regex_l1 >>
                (r)
            ))) >>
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
    ws!(alt!(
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
        tag!("(regex)") >>
        f: formula >>
        (build_regex_shortcut(f))
    ))
);

