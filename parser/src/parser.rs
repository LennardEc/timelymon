use nom::{digit, alpha, alphanumeric};
use types::*;

// ============= FORMULA PARSERS ==============

/// This is the entry method to parse a formula.
/// It recognises binary operators as they have stronger precedence
/// than other operators.
named!(pub formula<&str, Formula>,
    ws!(do_parse!(
        lhs: term >>
        rhs: opt!(complete!(do_parse!(
                tag!("&&") >>
                e: formula >>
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

/// Term here is meant to be any formula that is not a binary
/// operator. These include:
///  - fact
///  - "(" formula ")"
///  - exists
///  - not
///  - temporal
named!(term<&str, Formula>,
    ws!(alt_complete!(
        fact | 
        delimited!(
            tag!("("),
            formula,
            tag!(")")
        ) |
        exists |
        not |
        temporal
    ))
);

/// Arguments to predicates can be of the forms:
///  - digit, e.g. 5
///  - strings, e.g. 'hey'
///  - varibales, e.g. x
named!(arg<&str, &str>,
    do_parse!(
        a: alt!(
            delimited!(
                opt!(tag_s!("'")),
                alphanumeric,
                opt!(tag_s!(("'"))
            )) |
            digit |
            alphanumeric) >>
        (a)
    )
);

/// Predicates are of the form:
///   predicate_name(arg+)
/// Returns a Formula::Fact.
named!(fact<&str, Formula>,
       do_parse!(
            name: alpha >>
            args: ws!(delimited!(
                char!('('),
                separated_list!(char!(','), arg),
                char!(')')
            )) >> 
            (build_fact(name, args))
        )
    
);

/// Parses a NOT formula of the form:
///   ~ predicate
/// Returns a Formula::Not.
named!(not<&str, Formula>,
    do_parse!(
        tag_s!("~") >>
        f: term >>
        (build_not(f))
    )
);

/// Parses a THERE EXISTS formula of the form:
///   Ex.predicate
/// Returns a Formula::Exists.
named!(exists<&str, Formula>,
    ws!(do_parse!(
        tag_s!("E") >>
        var: alpha >>
        tag_s!(".") >>
        t: term >>
        (build_exists(var, t))
    ))
);

/// Parses a TEMPORAL formula of the form:
///   < regex |[start_time, end_time]
/// Returns a Formula::Temporal.
named!(temporal<&str, Formula>,
    ws!(do_parse!(
        tag_s!("<") >>
        r: regex >>
        tag_s!("|") >>
        tag_s!("[") >>
        start: digit >>
        tag_s!(",") >>
        end: digit >>
        tag_s!("]")>>
        (build_temporal(start.parse::<i32>().unwrap(),
                        end.parse::<i32>().unwrap(), 
                        r))
    ))   
);

/// ============ REGEX PARSERS ============
/// 
/// Regular expressions can only occur inside a temporal formula.


/// Top-most macro to recognise regexes. It first searches for
/// the UNION binary operator, because it has the strongest
/// precedence. 
/// We need the separation between regex and regex_term, because
/// otherwise the '+' runs into a stack overflow. This is the
/// reason why all binary operators in the mfodl parser are
/// right associative.
named!(pub regex<&str, Regex>,
    ws!(do_parse!(
        lhs: regex_term >>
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

named!(regex_term<&str, Regex>,
    ws!(alt!(
        concat |
        multi |
        delimited!(
            tag!("("),
            regex,
            tag!(")")
        ) |
        eval |
        stub
    ))       
);

/// Stubs are used as placeholders in regular expressions.
/// They are expressed by '@'.
/// Returns a Regex::Stub.
named!(stub<&str, Regex>,
    do_parse!(
        tag!("@") >>
        (build_stub())
    )
);

/// Parses a formula evaluation regular expression of the form:
///   formula?
/// Returns a Regex::Eval.
named!(eval<&str, Regex>,
    ws!(do_parse!(
        f: formula >>
        tag!("?") >>
        (build_eval(f))
    ))       
);

/// Parses a concatenation regular expression of the form:
///   regex.regex
/// Returns a Regex::Concat.
named!(concat<&str, Regex>,
    ws!(do_parse!(
        lhs: alt!(
            multi |
            delimited!(
                tag!("("),
                regex,
                tag!(")")
            ) |
            eval |
            stub
            ) >>
        rhs: opt!(complete!(do_parse!(
                tag!(".") >>
                r: regex_term >>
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

/// Parses a Kleene star of the form:
///   regex*
/// Returns a Regex::Multi.
named!(multi<&str, Regex>,
    ws!(
        do_parse!(
            t: alt!(
                delimited!(
                    tag!("("),
                    regex,
                    tag!(")")
                ) |
                eval |
                stub
            ) >>       
            tag!("*") >>
            (build_multi(t))
        )
    )
);
