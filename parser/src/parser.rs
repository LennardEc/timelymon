use nom::{digit, alpha, alphanumeric};
use types::*;
use types::Regex;

// ============== FORMULA PARSERS ==============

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
                Some(v) => and(lhs, v), 
                None    => lhs
            }
        )
    ))
);

/// Arguments to predicates can be of the forms:
///  - digit, e.g. 5
///  - strings, e.g. 'hey'
///  - bounded varibales, e.g. x
named!(arg<&str, String>,
    do_parse!(
        a: alt!(
            delimited!(
                opt!(tag_s!("'")),
                alphanumeric,
                opt!(tag_s!(("'"))
            )) |
            digit |
            alphanumeric) >>
        (a.into())
    )
);

/// Predicates are of the form:
///   predicate_name(arg+)
/// Returns a Predicate struct.
named!(fact<&str, Formula>,
       do_parse!(
            name: alpha >>
            args: ws!(delimited!(
                char!('('),
                separated_list!(char!(','), arg),
                char!(')')
            )) >> 
            (Formula::Fact(name.into(), args))
        )
    
);

/// Parses a NOT formula of the form:
///   ~ predicate
/// Returns a NotFormula struct.
named!(not<&str, Formula>,
    do_parse!(
        tag_s!("~") >>
        f: term >>
        (Formula::Not(Box::new(f)))
    )
);

/// Parses a THERE EXISTS formula of the form:
///   Ex.predicate
/// Returns a ExistsFormula struct.
named!(exists<&str, Formula>,
    ws!(do_parse!(
        tag_s!("E") >>
        var: alpha >>
        tag_s!(".") >>
        t: term >>
        (Formula::Exists(var.into(), Box::new(t)))
    ))
);

/// Parses a TEMPORAL formula of the form:
/// < regex |[start_time, end_time]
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
        (Formula::Temporal(Box::new(r), 
                           start.parse::<i32>().unwrap(),
                           end.parse::<i32>().unwrap() )))
    )   
);

// ============ REGEX PARSERS ============

named!(pub regex<&str, Regex>,
    alt_complete!(stub | unary_operator)       
);

named!(stub<&str, Regex>,
    do_parse!(
        tag_s!("@") >>
        (Regex::Stub)
    )
);

named!(unary_operator<&str, Regex>,
    ws!(alt_complete!(
            do_parse!(
                f: formula >>
                tag!("?") >>
                (eval_f(f))
            ) |
            do_parse!(
                r: regex >>
                tag!("*") >>
                (multi(r)))    
    ))       
);

//named!(union<&str, Regex>,
//    ws!(do_parse!(
//      lhs: take_until_and_consume_s!("+") >>
//      rhs: regex >>
//      (Regex::Union(Box::new(regex(lhs).unwrap().1), Box::new(rhs)))
//    ))
//);
//
//named!(concat<&str, Regex>,
//    ws!(do_parse!(
//      lhs: take_until_and_consume_s!(".") >>
//      rhs: regex >>
//      (Regex::Concat(Box::new(regex(lhs).unwrap().1), Box::new(rhs)))
//    ))       
//);
//
//named!(kleene_star<&str, Regex>,
//    ws!(do_parse!(
//        r: take_until_and_consume_s!("*") >>
//        (Regex::KleeneStar(Box::new(regex(r).unwrap().1)))
//    ))
//);
