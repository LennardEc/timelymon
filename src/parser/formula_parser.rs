#![allow(dead_code)]
#![allow(unused_doc_comments)]

use nom::branch::alt;
use nom::IResult;
use nom::bytes::complete::{tag, tag_no_case, take, take_until, take_while};
use nom::character::complete::{alpha1, alphanumeric1, digit1, multispace0};
use nom::combinator::{opt, peek};

use nom::multi::{separated_list0, separated_list1};
use nom::sequence::delimited;
use crate::Formula::{VALUE};

use crate::parser::formula_syntax_tree::*;
use crate::parser::formula_parser::Constant::{Str, Int};
use crate::timeunits::TimeInterval;
use crate::TS;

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

pub fn parse_formula(s: &str) -> Formula {
    //println!("{s}");
    match formula(s) {
        Ok((_, res)) => res,
        Err(err) => {println!("Parser error: {:?}", err.to_string()); panic!()},
    }
}

fn formula(s: &str) -> IResult<&str, Formula, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    alt((iff, bracketted_formula))(remaining)
}

// iff = implication {'<->' implication}
fn iff(s: &str) -> IResult<&str, Formula, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    let (remaining, lhs) = implication(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, rhs) = opt(or_iff)(remaining)?;
    let (remaining, _) = multispace0(remaining)?;

    let x = match rhs {
        Some(f) => build_iff(lhs, f),
        None    => lhs
    };

    Ok((remaining, x))
}

fn or_iff(s: &str) -> IResult<&str, Formula, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    let (remaining, _) = tag("EQUIV")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, lhs) = implication(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    Ok((remaining, lhs))
}

// implication = conj {'->' conj}
fn implication(s: &str) -> IResult<&str, Formula, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    let (remaining, lhs) = conj(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, rhs) = opt(or_implication)(remaining)?;
    let (remaining, _) = multispace0(remaining)?;

    let x = match rhs {
        Some(f) => build_implication(lhs, f),
        None => lhs
    };

    Ok((remaining, x))
}

fn or_implication(s: &str) -> IResult<&str, Formula, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    let (remaining, _) = tag("IMPLIES")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, lhs) = conj(remaining)?;
    let (remaining, _) = multispace0(remaining)?;

    Ok((remaining, lhs))
}

// conj = disj {'&&' conj}
fn conj(s: &str) -> IResult<&str, Formula, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    let (remaining, lhs) = disj(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, rhs) = opt(or_conj)(remaining)?;
    let (remaining, _) = multispace0(remaining)?;

    let x = match rhs {
        Some(v) => build_conj(lhs, v),
        None => lhs
    };

    Ok((remaining, x))
}

fn or_conj(s: &str) -> IResult<&str, Formula, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    let (remaining, _) = tag("AND")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, lhs) = conj(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    Ok((remaining, lhs))
}

// disj = possibly {'||' disj}
fn disj(s: &str) -> IResult<&str, Formula, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    let (remaining, lhs) = temp_or_since(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, rhs) = opt(or_disj)(remaining)?;
    let (remaining, _) = multispace0(remaining)?;

    let x = match rhs {
        Some(v) => build_disj(lhs, v),
        None => lhs
    };

    Ok((remaining, x))
}

fn or_disj(s: &str) -> IResult<&str, Formula, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    let (remaining, _) = tag("OR")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, lhs) = disj(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    Ok((remaining, lhs))
}

fn temp_or_since(s: &str) -> IResult<&str, Formula, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    let (remaining, lhs) = temp_or_until(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, rhs) = opt(or_since)(remaining)?;
    let (remaining, _) = multispace0(remaining)?;

    let x = match lhs.clone() {
        Formula::Not(x) => {
            match rhs {
                Some((v, interval)) => build_neg_since(*x, v, interval),
                None => lhs
            }
        }
        _ => {
            match rhs {
                Some((v, interval)) => build_since(lhs, v, interval),
                None => lhs
            }
        }
    };

    Ok((remaining, x))
}

fn or_since(s: &str) -> IResult<&str, (Formula, TimeInterval), nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    let (remaining, _) = tag("SINCE")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, time_frame) = interval(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, e) = temp_or_until(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    Ok((remaining, (e, time_frame)))
}

// temp_or_until = formula_l1 {'<U>' formula_l1}
fn temp_or_until(s: &str) -> IResult<&str, Formula, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    let (remaining, lhs) = formula_l1(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, rhs) = opt(or_until)(remaining)?;
    let (remaining, _) = multispace0(remaining)?;

    let x = match lhs.clone() {
        Formula::Not(x) => {
            match rhs {
                Some((v, interval)) => build_neg_until(*x, v, interval),
                None => lhs
            }
        }
        _ => {
            match rhs {
                Some((v, interval)) => build_until(lhs, v, interval),
                None => lhs
            }
        }
    };

    Ok((remaining, x))
}

fn or_until(s: &str) -> IResult<&str, (Formula, TimeInterval), nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    let (remaining, _) = tag("UNTIL")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, time_frame) = interval(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, e) = formula_l1(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    Ok((remaining, (e, time_frame)))
}

// formula_l1 = not | formula_l2
fn formula_l1(s: &str) -> IResult<&str, Formula, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    alt((not, formula_l2))(remaining)
}

// formula_l2 = temporal | once | historically | always | prev | bracketted_formula |
//              exists | forall | fact
fn formula_l2(s: &str) -> IResult<&str, Formula, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    alt((true_f, false_f, base_value, once,
            eventually, bracketted_formula, prev, next, forall, exists, let_past, let_simple,
            empty_fact, fact, eos, equals, always, historically, aggregation))(remaining)
}

fn aggregation(s: &str) -> IResult<&str, Formula, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    let (remaining, result_var) = alphanumeric1(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, _) = tag("<-")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, agg_f) = alt((tag_no_case("sum"), tag_no_case("avg"), tag_no_case("cnt"), tag_no_case("max"), tag_no_case("min"), tag_no_case("med")))(remaining)?;
    let agg_f = match agg_f.to_lowercase().as_str() {
        "sum" => AggFunc::Sum,
        "avg" => AggFunc::Avg,
        "cnt" => AggFunc::Cnt,
        "max" => AggFunc::Max,
        "min" => AggFunc::Min,
        "med" => AggFunc::Med,
        _ => panic!("If this occurs there was a typo"),
    };
    let (remaining, _) = multispace0(remaining)?;
    // Will fail if the first letter is a digit
    peek(alpha1)(remaining)?;
    let (remaining, term_var) = alphanumeric1(remaining)?;

    let (remaining, group_clause) = opt(tag(";"))(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, group_by) = match group_clause {
        // Is it correct that grouping variable can start with a digit?
        Some(_) => separated_list0(tag(","), alphanumeric1)(remaining)?,
        None => (remaining, vec![]),
    };

    let (remaining, f) = formula(remaining)?;

    let agg = build_agg(result_var, agg_f, term_var, group_by, f);

    Ok((remaining, agg))
}


fn let_simple(s: &str) -> IResult<&str, Formula, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    let (remaining, _) = tag("LET")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, name) = take_while(|c| { let forbidden_fact_name_chars = ['(', ')', '<', '|', '[', ']', '@','.', '+', '?', '=']; !forbidden_fact_name_chars.contains(&c) })(remaining)?;
    let (remaining, args) = alt((empty_args, delimited(tag("("), separated_list1(tag(","), arg), tag(")"))))(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, _) = tag("=")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, alpha) = formula(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, _) = tag("IN")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, beta) = formula(remaining)?;
    Ok((remaining, build_let_simple(name, args, alpha, beta)))
}

fn let_past(s: &str) -> IResult<&str, Formula, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    let (remaining, _) = tag("LETPAST")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, name) = take_while(|c| { let forbidden_fact_name_chars = ['(', ')', '<', '|', '[', ']', '@','.', '+', '?', '=']; !forbidden_fact_name_chars.contains(&c) })(remaining)?;
    let (remaining, args) = alt((empty_args, delimited(tag("("), separated_list1(tag(","), arg), tag(")"))))(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, _) = tag("=")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, alpha) = formula(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, _) = tag("IN")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, beta) = formula(remaining)?;
    Ok((remaining, build_let_past(name, args, alpha, beta)))
}

fn equals(s: &str) -> IResult<&str, Formula, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    let (remaining, lhs_val) = alt((string, number, variable))(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, bin_op) = alt((tag("="), tag("<="), tag(">="), tag("<"), tag(">")))(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, rhs_val) = alt((string, number, variable))(remaining)?;
    let (remaining, _) = multispace0(remaining)?;

    let lhs_val_is_data = match lhs_val { Arg::Cst(_) => true, Arg::Var(_) => false };
    let rhs_val_is_data = match rhs_val { Arg::Cst(_) => true, Arg::Var(_) => false };

    let x = match (lhs_val_is_data, rhs_val_is_data) {
        (false, true) => {
            let v = if let Arg::Var(v) = lhs_val { v } else { unreachable!() };
            build_equals(&v, rhs_val, bin_op)
        }
        (true, false) => {
            let v = if let Arg::Var(v) = rhs_val { v } else { unreachable!() };
            build_equals(&v, lhs_val, bin_op)
        }
        (true, true) => {
            // data to data can be resolved to true and false directly
            match lhs_val {
                Arg::Cst(lhs_x) => {
                    match rhs_val {
                        Arg::Cst(rhs_x) => {
                            match lhs_x {
                                Int(x) => {
                                    if let Int(y) = rhs_x {
                                        match bin_op {
                                            "=" => if x == y { build_true() } else { build_false() },
                                            "<" => if x < y { build_true() } else { build_false() },
                                            ">" => if x > y { build_true() } else { build_false() },
                                            "<=" => if x <= y { build_true() } else { build_false() },
                                            ">=" => if x >= y { build_true() } else { build_false() },
                                            _ => unreachable!()
                                        }
                                    } else { unreachable!() }
                                }
                                Str(x) => {
                                    if let Str(y) = rhs_x {
                                        match bin_op {
                                            "=" => if x == y { build_true() } else { build_false() },
                                            "<" => if x < y { build_true() } else { build_false() },
                                            ">" => if x > y { build_true() } else { build_false() },
                                            "<=" => if x <= y { build_true() } else { build_false() },
                                            ">=" => if x >= y { build_true() } else { build_false() },
                                            _ => unreachable!()
                                        }
                                    } else { unreachable!() }
                                }
                            }
                        }
                        _ => { unreachable!() }
                    }
                }
                _ => { unreachable!() }
            }
        }
        (false, false) => {
            if let Arg::Var(lhs_v) = lhs_val {
                if let Arg::Var(_) = rhs_val.clone() {
                    build_equals(&lhs_v, rhs_val, bin_op)
                } else { unreachable!() }
            } else { unreachable!() }
        }
    };

    Ok((remaining, x))
}

fn prev(s: &str) -> IResult<&str, Formula, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    let (remaining, _) = tag("PREVIOUS")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, time_frame) = interval(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, rhs) = formula_l2(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    Ok((remaining, build_prev(rhs, time_frame)))
}

fn next(s: &str) -> IResult<&str, Formula, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    let (remaining, _) = tag("NEXT")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, time_frame) = interval(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, rhs) = formula_l2(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    Ok((remaining, build_next(rhs, time_frame)))
}

fn always(s: &str) -> IResult<&str, Formula, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    let (remaining, _) = tag("ALWAYS")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, time_frame) = interval(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, rhs) = formula_l2(remaining)?;
    let (remaining, _) = multispace0(remaining)?;

    Ok((remaining, build_always(rhs, time_frame)))
}

fn historically(s: &str) -> IResult<&str, Formula, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    let (remaining, _) = alt((tag("PAST_ALWAYS"), tag("HISTORICALLY")))(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, time_frame) = interval(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, rhs) = formula_l2(remaining)?;
    let (remaining, _) = multispace0(remaining)?;

    Ok((remaining, build_historically(rhs, time_frame)))
}

fn once(s: &str) -> IResult<&str, Formula, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    let (remaining, _) = tag("ONCE")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, time_frame) = interval(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, rhs) = formula_l2(remaining)?;
    let (remaining, _) = multispace0(remaining)?;

    Ok((remaining, build_once(rhs, time_frame)))
}

fn eventually(s: &str) -> IResult<&str, Formula, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    let (remaining, _) = tag("EVENTUALLY")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, time_frame) = interval(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, rhs) = formula_l2(remaining)?;
    let (remaining, _) = multispace0(remaining)?;

    Ok((remaining, build_eventually(rhs, time_frame)))
}

pub fn parse_formula_fact(s: &str) -> Formula {
    match fact_entry(s) {
        Ok((_, res)) => {res}
        _ => {VALUE}
    }
}

fn fact_entry(s: &str) -> IResult<&str, Formula, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    alt((fact, empty_fact))(remaining)
}

// Parses a FACT of the form:
//   fact_name(arg+)
fn fact(s: &str) -> IResult<&str, Formula, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    let (remaining, name) = take_while(|c| { let forbidden_fact_name_chars = ['(', ')', '<', '|', '[', ']', '@','.', '+', '?', '=']; !forbidden_fact_name_chars.contains(&c) })(remaining)?;
    let (remaining, args) = delimited(tag("("), separated_list1(tag(","), arg), tag(")"))(remaining)?;

    Ok((remaining, build_fact_args(name, args)))
}

// Parses a FACT of the form:
//   fact_name(arg+)
fn empty_fact(input: &str) -> IResult<&str, Formula, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(input)?;
    let (remaining, name) = take_while(|c| { let forbidden_fact_name_chars = ['(', ')', '<', '|', '[', ']', '@','.', '+', '?', '=']; !forbidden_fact_name_chars.contains(&c) })(remaining)?;
    let (remaining, _) = tag("()")(remaining)?;

    Ok((remaining, build_fact_args(name, vec![])))
}

fn empty_args(input: &str) -> IResult<&str, Vec<Arg>, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(input)?;
    let (remaining, _) = tag("()")(remaining)?;
    Ok((remaining, vec![]))
}

fn eos(input: &str) -> IResult<&str, Formula, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(input)?;
    let (remaining, _) = tag("<eos>")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;

    Ok((remaining, build_eos()))
}

fn true_f(s: &str) -> IResult<&str, Formula, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    let (remaining, _) = tag("TRUE")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;

    Ok((remaining, build_true()))
}

fn base_value(input: &str) -> IResult<&str, Formula, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(input)?;
    let (remaining, _) = tag("VALUE")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;

    Ok((remaining, build_value()))
}

fn false_f(input: &str) -> IResult<&str, Formula, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(input)?;
    let (remaining, _) = tag("FALSE")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;

    Ok((remaining, build_false()))
}


/// Parses a NOT formula of the form:
///   ~ formula_l1
/// It parses a formula_l1, because of the precedence. The AND operator
/// has higher precedence and hence:
///   ~p && q = ((~p) && q)
fn not(s: &str) -> IResult<&str, Formula, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    let (remaining, _) = tag("NOT")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, f) = formula_l1(remaining)?;
    let (remaining, _) = multispace0(remaining)?;

    Ok((remaining, build_not(f)))
}

/// Parses a THERE EXISTS formula of the form:
///   'E' var '.' formula_l1
/// It parses a formula_l1, because it has lower precedence than the AND operator.
/// Hence:
///   Ex.p(4) && p(6) = (Ex.p(4)) && p(6)
///   Ex.~p(4) = Ex.(~p(4))
fn exists(s: &str) -> IResult<&str, Formula, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    let (remaining, _) = tag("EXISTS")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, vars) = separated_list0(tag(","), alphanumeric1)(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, _) = tag(".")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, f) = formula_l1(remaining)?;
    let (remaining, _) = multispace0(remaining)?;

    Ok((remaining, build_exists(vars, f)))
}

/// Parses a FOR ALL formula of the form:
///   'A' var '.' formula_l1
/// It parses a formula_l1, because it has lower precedence than the AND operator.
///   Ax.p(4) && p(6) = (Ax.p(4)) && p(6)
///   Ax.~p(4) = Ax.(~p(4))
fn forall(s: &str) -> IResult<&str, Formula, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    let (remaining, _) = tag("FORALL")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, vars) = separated_list0(tag(","), alphanumeric1)(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, _) = tag(".")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, f) = formula_l1(remaining)?;
    let (remaining, _) = multispace0(remaining)?;

    Ok((remaining, build_forall(vars, f)))
}

/// Bracketed formulas take precedence over all other operators.
fn bracketted_formula(s: &str) -> IResult<&str, Formula, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    let (remaining, res) = delimited(tag("("), formula, tag(")"))(remaining)?;
    let (remaining, _) = multispace0(remaining)?;

    Ok((remaining, res))
}

/// Arguments to facts can be of the forms:
///  - digit, e.g. 5
///  - strings, e.g. 'hey'
///  - varibales, e.g. x
fn arg(input: &str) -> IResult<&str, Arg, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(input)?;
    let (remaining, res) = alt((string, number, variable))(remaining)?;
    let (remaining, _) = multispace0(remaining)?;

    Ok((remaining, res))
}

/// String arguments are of the form:
///   - 'hey'
fn string(input: &str) -> IResult<&str, Arg, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(input)?;
    let (remaining, _) = tag("'")(remaining)?;
    let (remaining, s) = take_until("'")(remaining)?;
    let (remaining, _) = tag("'")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    /*let (remaining, _) = multispace0(input)?;
    let part = alt((
        is_not("'\""), // Anything except ' or "
        map(tag("'"), |s: &str| s), // Single '
        map(tag("\""), |s: &str| s), // Single "
    ));

    // Combine parts into a single parsed result
    let parser = many0(part);

    let x = map(parser, |parts| parts.concat())(remaining);
    match x {

    }*/
    Ok((remaining, Arg::Cst(Str(s.to_string()))))
}

/// Numeric arguments are of the form:
///  - 5
fn number(s: &str) -> IResult<&str, Arg, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    let (remaining, n) = digit1(remaining)?;
    let (remaining, _) = multispace0(remaining)?;

    Ok((remaining, Arg::Cst(Int(n.parse::<i32>().unwrap()))))
}

/// Variable arguments are of the form:
///   - x
fn variable(s: &str) -> IResult<&str, Arg, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    let (remaining, var) = alphanumeric1(remaining)?;
    let (remaining, _) = multispace0(remaining)?;

    Ok((remaining, Arg::Var(var.to_string())))
}

fn interval(s: &str) -> IResult<&str, TimeInterval, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    alt((inf_interval, fin_interval))(remaining)
}

fn fin_interval(s: &str) -> IResult<&str, TimeInterval, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    let (remaining, open_paran) = take(1usize)(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, start) = digit1(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, _) = tag(",")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, end) = digit1(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, closing_paran) = take(1usize)(remaining)?;
    let (remaining, _) = multispace0(remaining)?;

    let x = if open_paran == "[" && closing_paran == "]" {
        TimeInterval::new(TS::new(start.parse::<usize>().unwrap()), TS::new(end.parse::<usize>().unwrap()))
    } else if open_paran == "(" && closing_paran == ")" {
        TimeInterval::new(TS::new(start.parse::<usize>().unwrap()+1), TS::new(end.parse::<usize>().unwrap()-1))
    } else if open_paran == "[" && closing_paran == ")" {
        TimeInterval::new(TS::new(start.parse::<usize>().unwrap()), TS::new(end.parse::<usize>().unwrap()-1))
    } else { //if open_paran == "(" && closing_paran == "]" {
        TimeInterval::new(TS::new(start.parse::<usize>().unwrap()+1), TS::new(end.parse::<usize>().unwrap()))
    };

    Ok((remaining, x))
}

fn inf_interval(s: &str) -> IResult<&str, TimeInterval, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    let (remaining, open_paran) = take(1usize)(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, start) = digit1(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, _) = tag(",")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, _) = tag("*)")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;

    let x = if open_paran == "[" {
        TimeInterval::new(TS::new(start.parse::<usize>().unwrap()), TS::INFINITY)
    } else {
        TimeInterval::new(TS::new(start.parse::<usize>().unwrap()+1), TS::INFINITY)
    };

    Ok((remaining, x))
}

#[cfg(test)]
mod tests {
    use crate::constants::{default_start_time, TEST_FACT, test_formula};
    use crate::parse_formula;
    use crate::parser::formula_syntax_tree::Arg::{Cst, Var};
    
    use crate::parser::formula_syntax_tree::*;
    use crate::parser::formula_syntax_tree::Constant::{Int, Str};
    use crate::parser::formula_parser::{fin_interval, inf_interval, interval, string};

    use crate::timeunits::{TimeInterval, TS};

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
            test_formula(None),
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
            build_fact("p", vec![variable]),
            build_equals(variable, Cst(Int(5)), "="),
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
            build_fact("p", vec![variable1, variable2]),
            build_equals(variable1, Var(variable2.to_string()), "="),
        );
        let actual = parse_formula(input);
        assert_eq!(expected, actual);
    }

    #[test]
    fn prev_inf() {
        let variable1 = "x";
        let input = &format!("PREVIOUS [0,*) p({variable1})");

        let expected = build_prev(
            build_fact("p", vec![variable1]),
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
            build_equals(variable, Cst(Int(5)), "="),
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
            build_equals(x1, Var(x2.to_string()), "="),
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
                    build_once(
                        build_conj(
                            build_fact("P0", vec![]),
                            build_fact("P1", vec![])),
                        TimeInterval::new(TS::new(0), TS::new(312))),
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
    fn rand_30() {
        for f in vec![
            &format!("(NEXT[0,433) ((EVENTUALLY[0,66] (NEXT[0,417] (EVENTUALLY(0,47) ((EVENTUALLY[0,256) (P0() AND ((EVENTUALLY[0,403] P0()) AND (NOT ((NOT (20 = 10)) UNTIL(0,286) (19 = 25)))))) SINCE[0,*) ((NOT ((NOT ((NOT (P0() SINCE(0,*) (20 = 6))) UNTIL[0,255) P1())) UNTIL[0,36] (29 = 31))) SINCE[0,*) (((NEXT(0,148] (P2(x2,x1) OR ((NOT P3(x1,x2)) UNTIL[0,387] P4(x2,x1)))) OR P5(x2,x1)) OR ((EVENTUALLY[0,46) (ONCE[0,*) (PREVIOUS(0,192] P3(x2,x1)))) AND (NEXT[0,263] (ONCE(0,*) (PREVIOUS[0,475) (P2(x1,x2) OR (NEXT[0,466] P5(x1,x2))))))))))))) AND ((8 = 18) AND P4(x2,x1))))"),
            &format!("((NOT (NEXT(0,434] (((NOT (42 = 23)) UNTIL[0,312] (ONCE(0,*) (ONCE[0,*) (EVENTUALLY[0,23) ((NOT (ONCE(0,*) ((EXISTS y1. (((NOT ((EVENTUALLY[0,25) P0(y1)) AND P1(y1))) SINCE(0,*) P0(y1)) AND ((NOT P2(y1)) UNTIL[0,178) (y1 = 6)))) AND ((21 = 3) SINCE[0,*) (PREVIOUS[0,*) ((PREVIOUS(0,40) P3()) AND (NOT (15 = 30)))))))) SINCE[0,408] ((EVENTUALLY(0,478] P4()) AND (P3() AND (NOT (15 = 32))))))))) AND (ONCE[0,133] (ONCE[0,425] (NEXT(0,73] P4())))))) SINCE[0,94] (NEXT[0,292) (P5(x1,x3,x4,x2) OR (P6(x4,x3,x1) SINCE[0,*) (P7(x1,x3) SINCE[0,*) P8(x4,x3,x1,x2))))))"),
            &format!("((EVENTUALLY[0,192] ((EVENTUALLY(0,469] (((NEXT[0,164) ((x1 = 23) AND (PREVIOUS(0,*) ((EVENTUALLY(0,497] (x2 = 39)) OR (x2 = 18))))) UNTIL(0,430) P0(x6,x2,x1,x4)) OR ((ONCE[0,*) (P1(x4,x2,x6,x1) AND (NOT ((NOT (x1 = 7)) UNTIL(0,295] P2(x1,x6))))) AND (NOT ((((NEXT[0,298] P3()) AND (ONCE(0,*) ((17 = 13) UNTIL[0,469] ((P4(x4) UNTIL[0,221] (x4 = 21)) AND (x4 = 29))))) AND (x4 = 7)) AND (x4 = 11)))))) AND (ONCE(0,*) (((x1 = 25) AND (NOT P3())) AND P5(x1,x6))))) AND ((P2(x6,x5) AND (EXISTS y1. P6(x1,x2,y1,x3,x4))) AND (NOT (EXISTS y1. P7(x2,y1,x1,x4,x3)))))"),
            &format!("(EXISTS y1. (((ONCE[0,*) (ONCE[0,*) (((ONCE(0,47) P0(x8,x2,y1)) UNTIL[0,398] (ONCE[0,*) (ONCE[0,*) ((PREVIOUS[0,281] ((NOT P1(x1,y1,x2)) UNTIL[0,4] ((P1(x2,y1,x1) AND (NOT P1(x1,y1,x2))) AND P2(x2,x1,x8,y1)))) AND ((EVENTUALLY(0,255) (P3(y1,x1) AND P4(x1,y1))) SINCE[0,*) (NEXT[0,280] ((ONCE(0,*) (P5(y1,x8) AND (y1 = 1))) UNTIL[0,353) (NEXT(0,361) P6(y1,x8,x2,x1))))))))) AND ((NOT P6(x1,y1,x5,x2)) UNTIL[0,167] ((ONCE[0,325) P7(x4,x2,x1,x5,y1)) AND (NOT P7(x5,x1,y1,x4,x2))))))) AND (NOT (P1(x1,x5,y1) AND (NOT (P8(y1,x5,x1) SINCE[0,377] ((NOT P0(y1,x1,x5)) UNTIL(0,413] P8(x1,y1,x5))))))) SINCE(0,*) (ONCE(0,375] P9(y1,x3,x5,x7,x6,x2,x4,x8,x1))))"),
            &format!("((NOT (EVENTUALLY[0,400) ((P0(x6) AND (PREVIOUS[0,360) (((NOT P1(x7,x6,x9)) UNTIL(0,164] (PREVIOUS[0,294] ((P2(x7,x9) SINCE[0,*) P3(x9,x8,x6,x7)) SINCE[0,*) ((NOT P1(x6,x4,x3)) SINCE(0,369) P4(x6,x9,x8,x3,x7,x4))))) OR ((ONCE(0,396) (P4(x4,x9,x6,x3,x8,x7) AND (ONCE(0,*) P4(x8,x7,x9,x6,x3,x4)))) OR ((EVENTUALLY(0,405] (P5(x7,x9,x3) AND (NOT ((NOT P6(x7,x3)) SINCE(0,197) P1(x7,x9,x3))))) SINCE(0,*) (NEXT[0,330] (ONCE[0,*) ((NOT ((NOT (1 = 30)) UNTIL[0,53) P7(x4,x6,x7))) SINCE(0,*) P4(x8,x3,x7,x4,x6,x9))))))))) AND ((P2(x2,x5) UNTIL(0,322) P8(x8,x5,x10,x6,x2)) SINCE[0,*) (ONCE[0,*) P9(x3,x8,x10,x5,x2,x6)))))) UNTIL[0,73) (P10(x5,x2,x10,x4,x6,x3,x9,x8) UNTIL[0,209) ((P11(x4,x6,x1,x9,x3,x10,x8,x7,x2,x5) AND (NOT (ONCE(0,68] P12(x9)))) AND (x3 = 0))))"),
        ] {
            let actual = parse_formula(f);
            println!("{}", actual);
        }
    }

    #[test]
    fn rand_40() {
        for f in vec![
            &format!("(PREVIOUS[0,*) (ONCE[0,64] ((NOT (((ONCE(0,*) (((NOT (19 = 19)) SINCE[0,*) (EVENTUALLY[0,178] ((P0() AND (NOT P1())) AND ((ONCE[0,*) (4 = 23)) SINCE[0,303) P2())))) UNTIL(0,140) (NEXT(0,304) (PREVIOUS[0,24] P1())))) AND (NOT (((NOT (EVENTUALLY(0,267] P0())) SINCE(0,*) ((34 = 33) UNTIL[0,375) (EVENTUALLY[0,383) (ONCE(0,*) P0())))) AND (NOT ((3 = 18) SINCE(0,*) (EXISTS y1. (P3(y1) SINCE[0,*) P4(y1)))))))) SINCE[0,*) (ONCE[0,*) (((NOT P3(x1)) SINCE[0,*) P5(x1)) AND (NOT (x1 = 24)))))) SINCE(0,*) (NEXT[0,184] ((EVENTUALLY[0,322] ((EVENTUALLY[0,282) (EXISTS y1. P6(x1,x2,y1))) AND P5(x1))) OR ((NOT ((NOT ((NOT P0()) SINCE(0,69) P2())) UNTIL(0,470) (ONCE[0,11] (EVENTUALLY(0,128] (26 = 41))))) UNTIL(0,60] (P7(x2,x1) AND (NOT ((x2 = 6) SINCE(0,*) (x2 = 24))))))))))"),
            &format!("((EXISTS y1. ((NOT P0(x2,y1)) UNTIL[0,430] (((NOT (P0(x1,y1) SINCE[0,*) P1(x1,y1,x3))) SINCE(0,231) P2(x3,x4,x1,y1,x2)) AND (NOT P2(x3,y1,x1,x2,x4))))) OR ((P3(x1,x3,x2,x4) AND (NEXT[0,156) (EVENTUALLY(0,347) (ONCE(0,*) ((ONCE[0,244) (EVENTUALLY(0,451) (ONCE(0,247] P4(x4,x3)))) SINCE(0,*) (((NOT P4(x4,x3)) UNTIL(0,215] (P3(x4,x2,x1,x3) AND (P1(x2,x1,x4) AND (P4(x3,x4) SINCE[0,*) P5(x4,x3,x1))))) AND (x4 = 39))))))) OR ((NOT (ONCE(0,*) (EVENTUALLY(0,189) (EVENTUALLY[0,488] ((NOT ((x1 = 30) AND ((P6() AND P7(x2)) OR ((EXISTS y1. (EVENTUALLY(0,72] (P7(y1) AND (y1 = 10)))) UNTIL[0,63) (EVENTUALLY[0,388) (x2 = 4)))))) UNTIL(0,98] ((x4 = 24) SINCE(0,*) P8(x2,x1,x4))))))) SINCE[0,*) ((P0(x3,x1) OR (P9(x1) AND P4(x3,x1))) SINCE(0,*) (ONCE[0,*) ((P9(x2) AND (x2 = 1)) SINCE[0,*) P3(x3,x4,x2,x1)))))))"),
            &format!("((((NOT (15 = 25)) UNTIL(0,444] P0(x3,x2,x6,x1)) SINCE[0,*) ((P0(x5,x4,x3,x1) SINCE(0,*) (EXISTS y1. P1(x4,x6,x1,y1,x3,x5,x2))) AND (NOT P2(x3,x4,x2,x6,x5,x1)))) OR (((NOT ((((P3(x4,x5,x6,x2) AND (P4(x2,x5) AND (P5(x5) SINCE[0,*) (x5 = 34)))) AND ((P3(x2,x4,x6,x5) AND P6(x4,x6)) OR (P6(x5,x4) SINCE(0,145) P0(x2,x5,x4,x6)))) AND (x4 = 12)) AND (x4 = 13))) SINCE[0,*) (ONCE[0,218) P7(x1,x4,x3,x5,x2,x6))) OR ((((NOT ((NOT P8(x6)) SINCE[0,*) P5(x6))) SINCE(0,249) P9(x4,x6,x2)) AND (ONCE(0,*) (P10(x6,x2,x1) SINCE(0,*) (ONCE(0,*) (EXISTS y1. (ONCE[0,*) ((P11(x4,x6,x2,x3,y1,x1) AND P12(y1,x3,x1)) AND (NOT ((P6(y1,x3) AND P13(x3,y1)) SINCE[0,*) ((EVENTUALLY[0,289] (P14(y1) SINCE(0,*) (ONCE[0,*) P4(x3,y1)))) AND (x3 = 13))))))))))) UNTIL(0,276) (EXISTS y1. (((NOT (P10(x6,x4,y1) SINCE[0,*) P9(x6,y1,x4))) UNTIL(0,190) (ONCE[0,*) P15(x4,y1,x3,x5,x6))) SINCE[0,*) P1(x5,x1,x6,y1,x2,x3,x4))))))"),
            &format!("(EXISTS y1. ((P0(y1,x4,x8,x1,x2,x5,x7,x6,x3) AND (((P1(y1,x5,x4,x2) AND P2(x4,x5,x2,y1)) AND (x2 = 22)) AND (NOT (NEXT(0,156] ((y1 = 14) SINCE[0,106) ((NOT ((ONCE(0,*) (P3(x5,y1,x2) AND (NOT P4(y1)))) AND (NOT (PREVIOUS(0,237) (EXISTS y2. P5(y2,x5,y1,x2)))))) SINCE(0,*) (ONCE(0,288] (P6(y1,x2) SINCE[0,*) ((NOT (((y1 = 29) AND (P4(y1) SINCE(0,*) (y1 = 34))) UNTIL[0,232] P6(y1,x5))) UNTIL(0,473) ((NOT P7(x4,y1)) SINCE[0,*) (P5(y1,x4,x5,x2) AND (NOT P2(x4,x2,y1,x5))))))))))))) AND (NEXT(0,38) ((P8(y1,x8,x1,x5,x3) SINCE[0,*) P9(x2,x6,x1,y1,x3,x7,x5,x4,x8)) AND (NOT (ONCE(0,*) ((((NOT (((P3(x1,x5,y1) OR (ONCE[0,*) ((NOT P10(y1)) UNTIL(0,442] P3(x5,y1,x1)))) OR (EVENTUALLY(0,331] ((ONCE(0,227] ((NOT P11(y1)) UNTIL[0,494) (y1 = 15))) SINCE[0,*) P12(y1,x5,x1)))) AND (NOT ((y1 = 27) SINCE(0,*) P4(y1))))) SINCE[0,*) P2(y1,x1,x5,x7)) AND (x7 = 2)) AND (EVENTUALLY(0,423) P8(y1,x7,x1,x8,x5)))))))))"),
            &format!("(ONCE(0,488] ((ONCE(0,*) ((NOT (EXISTS y1. (EXISTS y2. ((NOT P0(y2,y1)) SINCE(0,61] P1(y1,x7,y2))))) SINCE[0,489) (NEXT(0,360] ((((x7 = 40) AND (P0(x7,x1) AND (EXISTS y1. (P1(y1,x1,x7) AND P1(x1,x7,y1))))) AND (NOT ((NOT ((((NOT (P2() AND (NOT (ONCE(0,361] P3())))) UNTIL(0,433] (PREVIOUS[0,*) P3())) SINCE(0,*) (EVENTUALLY(0,429] (x1 = 38))) AND (x1 = 42))) UNTIL(0,65] (x1 = 16)))) AND (x1 = 7))))) SINCE(0,*) (EVENTUALLY[0,459] ((PREVIOUS(0,*) (ONCE[0,*) ((NOT P1(x2,x6,x5)) UNTIL(0,214] ((EVENTUALLY[0,418) ((P4(x4,x7,x9,x3,x10,x2) AND P5(x9,x5,x6,x8,x1,x3,x10,x7,x4)) AND (EVENTUALLY[0,424] P6(x3,x10,x2,x1,x6,x5,x9,x8,x4,x7)))) OR ((NOT P7(x2,x5,x8,x7,x1,x9)) SINCE[0,*) P6(x3,x7,x9,x8,x4,x5,x10,x6,x1,x2)))))) AND (NOT (((x8 = 10) AND (NEXT[0,423] ((NOT (P8(x8) OR P9(x8))) SINCE[0,*) (EVENTUALLY[0,333] P4(x9,x3,x6,x10,x8,x5))))) UNTIL[0,396) (ONCE[0,*) P10(x1,x10,x2,x3,x8,x6,x4,x5,x9,x7))))))))"),
        ] {
            let actual = parse_formula(f);
            println!("{}", actual);
        }
    }

    #[test]
    fn rand_50() {
        for f in vec![
            &format!("((NEXT[0,7] ((NOT ((NOT (((EVENTUALLY(0,4) (16 = 24)) OR (30 = 1)) AND (NOT (NEXT[0,4] (((EXISTS y1. (y1 = 8)) AND P0()) AND (NOT (EVENTUALLY[0,6) (7 = 34)))))))) UNTIL(0,4) (((ONCE(0,1] (23 = 10)) SINCE(0,*) P0()) SINCE(0,*) P0()))) UNTIL(0,3) ((ONCE(0,*) (((NOT P1(x1,x2)) UNTIL(0,4] (EVENTUALLY[0,8) (EXISTS y1. (EVENTUALLY[0,1) (NEXT(0,7) ((y1 = 21) SINCE[0,*) (ONCE(0,*) P2(x2,x1,y1)))))))) AND (NOT (EXISTS y1. ((NOT P3(x2,y1)) SINCE[0,*) P3(x2,y1)))))) AND ((EVENTUALLY(0,9) (EVENTUALLY[0,5) ((25 = 41) AND (((NOT (EVENTUALLY[0,0] (5 = 36))) UNTIL[0,5) (6 = 7)) UNTIL[0,2) (1 = 5))))) SINCE[0,*) (((NOT (35 = 19)) SINCE[0,*) (13 = 32)) AND (8 = 41)))))) AND (((NOT ((P0() AND (NOT ((NOT P0()) SINCE[0,*) (7 = 38)))) AND (NOT (NEXT[0,4) (41 = 17))))) SINCE[0,*) (P4(x1) AND (NOT (PREVIOUS(0,*) (x1 = 24))))) AND ((P1(x2,x1) OR P5(x1,x2)) OR (ONCE(0,*) (EVENTUALLY[0,0] (ONCE(0,*) (P5(x1,x2) AND (x2 = 4))))))))"),
            &format!("((NEXT[0,9] ((EXISTS y1. ((EVENTUALLY(0,3) ((NOT P0(y1)) SINCE(0,*) ((NOT (((EVENTUALLY[0,4] P1(y1)) AND (y1 = 6)) AND (NOT P1(y1)))) SINCE[0,*) ((NOT (y1 = 0)) UNTIL[0,7] (ONCE(0,2] P1(y1)))))) AND (EXISTS y2. ((NOT P2(y1,y2)) UNTIL(0,9] P3(y2,y1))))) AND ((EVENTUALLY[0,5] ((P4() OR P5()) AND (EVENTUALLY[0,0] (EXISTS y1. (PREVIOUS[0,*) ((NOT ((NOT P6(y1)) SINCE(0,*) (y1 = 37))) UNTIL[0,8] (y1 = 11))))))) SINCE(0,*) (EVENTUALLY[0,1] (ONCE(0,6) (EVENTUALLY(0,7) ((NOT (((30 = 14) AND (ONCE(0,*) (39 = 28))) SINCE[0,*) (((EVENTUALLY[0,0] (29 = 9)) AND P5()) AND (18 = 27)))) SINCE[0,*) ((PREVIOUS[0,*) (6 = 24)) UNTIL(0,3] (1 = 39))))))))) AND (((NOT ((P3(x1,x3) OR ((NOT P7(x1,x3)) SINCE(0,*) P3(x1,x3))) AND ((x3 = 11) AND (NOT P1(x3))))) UNTIL(0,6) ((P0(x1) SINCE(0,*) P7(x3,x1)) AND (NOT P3(x3,x1)))) AND ((EVENTUALLY(0,9) P7(x3,x1)) AND ((P5() AND P5()) AND ((NOT (PREVIOUS(0,*) P2(x2,x1))) SINCE(0,*) P8(x2,x4,x1))))))"),
            &format!("(((NOT (P0(x4,x6) AND P1())) SINCE(0,*) (NEXT(0,9] (((P2(x4,x2,x1,x3,x5,x6) OR ((EVENTUALLY(0,6) P3(x1,x6,x5,x3)) SINCE(0,*) P4(x6,x3,x2,x1,x5,x4))) AND (NOT (EXISTS y1. P5(x5,x4,x1,x3,x6,y1,x2)))) AND (EVENTUALLY(0,1] (EVENTUALLY(0,9) ((((P6(x1,x6) OR P6(x1,x6)) UNTIL[0,1) (ONCE(0,*) (P7(x6,x4,x3,x1) AND (NOT P7(x6,x1,x4,x3))))) AND (NOT ((EVENTUALLY(0,5] ((P8(x4) AND P8(x4)) SINCE[0,*) (EXISTS y1. (((NOT (y1 = 9)) SINCE[0,*) (P9(y1) SINCE[0,0] P0(y1,x3))) SINCE[0,*) ((((NOT P10(y1,x4,x3)) SINCE[0,*) P10(x3,x4,y1)) AND P10(x4,x3,y1)) AND (x3 = 22)))))) OR (((P1() SINCE(0,*) ((13 = 21) AND (NOT (40 = 40)))) AND P11()) SINCE(0,*) P6(x4,x3))))) AND (((P4(x5,x2,x4,x3,x1,x6) AND P4(x2,x6,x1,x3,x5,x4)) AND (NOT P7(x3,x5,x2,x4))) OR P12(x4,x3,x5,x1,x6,x2)))))))) AND ((((NOT P0(x2,x1)) SINCE(0,*) P4(x2,x4,x1,x5,x6,x3)) AND (x6 = 27)) OR ((NOT (NEXT[0,0] (NEXT[0,7] (NEXT[0,5] ((P13(x6) SINCE[0,*) P6(x6,x1)) SINCE(0,*) (((NOT P10(x1,x4,x2)) UNTIL(0,9] P3(x4,x2,x6,x1)) AND (((42 = 28) SINCE(0,10) P13(x2)) SINCE(0,*) P14(x6,x4,x2)))))))) UNTIL(0,2] ((NOT P15(x6,x1)) UNTIL(0,1] P4(x2,x6,x3,x4,x5,x1)))))"),
            &format!("(ONCE(0,*) ((P0(x3,x7,x6,x4) AND P1(x4,x3,x7,x6)) AND (ONCE(0,3) (EVENTUALLY(0,9) (((PREVIOUS(0,*) ((NEXT[0,0] (((NOT (((30 = 11) AND (NOT P2())) UNTIL(0,3] P2())) SINCE[0,*) (ONCE(0,*) (((NOT (x5 = 32)) UNTIL(0,1] P3(x5)) SINCE(0,*) P4(x5)))) AND ((NOT (P3(x8) AND P2())) UNTIL(0,1] (ONCE[0,*) ((NEXT(0,2) P5(x3,x8)) OR (P6(x3,x8) AND (NOT P5(x8,x3)))))))) AND (NOT (PREVIOUS[0,1] (ONCE(0,*) (P4(x5) AND (((NOT (37 = 17)) SINCE(0,*) (0 = 2)) AND (EVENTUALLY(0,4] (x5 = 3))))))))) UNTIL(0,8) (EVENTUALLY[0,3) ((P7() AND P8(x3,x8,x5)) SINCE[0,*) ((NOT ((NOT (x8 = 25)) UNTIL[0,9) (EVENTUALLY[0,9) P9(x8,x1)))) SINCE[0,*) P10(x1,x3,x2,x8,x5))))) AND ((NEXT[0,1] ((((NOT ((30 = 9) UNTIL(0,2) P11())) SINCE[0,*) (P7() AND (33 = 35))) UNTIL[0,2] P12(x5,x2,x3)) AND (NEXT[0,10] P3(x5)))) AND (NOT (ONCE[0,10] (((ONCE[0,*) (NEXT[0,9) P13(x2,x5,x3))) AND ((P14(x3,x2,x5) AND P15(x5,x3,x2)) OR P13(x3,x2,x5))) AND P16(x5,x2,x3))))))))))"),
            &format!("((((NOT P0(x5,x6,x7,x1,x10,x2,x4)) SINCE[0,*) P1(x6,x5,x10,x2,x1,x8,x7,x4)) SINCE[0,10) (EXISTS y1. (((P2(x7,x1,x9,y1,x5) AND (NOT ((P3(y1) SINCE[0,*) (P2(x1,x7,x9,x5,y1) AND (NOT (EXISTS y2. P4(x9,y2,x5,y1,x1,x7))))) AND (x7 = 14)))) AND ((NOT ((NOT ((NOT P5(x9,y1)) UNTIL[0,2] (P6(x3,y1) AND P5(y1,x9)))) UNTIL(0,7) (P2(x2,x9,x3,x6,y1) AND (NOT P6(x2,y1))))) UNTIL[0,5] P7(x10,x8,x6,y1,x1,x9,x3,x4,x5,x7,x2))) AND (ONCE[0,*) ((ONCE[0,*) (EXISTS y2. (EVENTUALLY[0,3] (((NOT (ONCE[0,7] (ONCE(0,*) (ONCE(0,*) P8(x3,y2,y1))))) SINCE(0,*) (((NOT P9(y2,y1)) UNTIL[0,5) (P5(y2,y1) AND P9(y2,y1))) SINCE(0,*) P10(x3,y2,x5,y1))) SINCE(0,*) (ONCE[0,4] (ONCE[0,*) (ONCE[0,*) (P11(y1,x6,x1,x5,x4,x3,x9,y2) AND (NOT ((NOT P12(x6,y2,x1,y1,x3,x4)) SINCE(0,*) (P8(x3,y1,y2) SINCE[0,9] (PREVIOUS(0,*) P13(x6,x1,y2,y1,x4,x3))))))))))))) AND P0(x6,x3,x9,y1,x1,x5,x4)))))) AND (ONCE[0,5) (EVENTUALLY(0,7) (EVENTUALLY[0,0] (((ONCE(0,*) (P8(x7,x8,x3) SINCE(0,*) (P14(x8,x3,x9,x7) AND (NOT ((NOT (NEXT[0,6] (P15(x7) AND (x7 = 17)))) UNTIL(0,4) P6(x8,x7)))))) SINCE(0,*) ((NOT (EXISTS y1. P16(x1,x7,x8,x2,x9,x6,y1))) SINCE[0,2) (P17(x9,x1,x6,x8,x10) AND P16(x5,x3,x2,x6,x4,x8,x7)))) AND P18(x8,x5,x3,x6,x10,x1,x4,x7,x2,x9))))))"),
        ] {
            let actual = parse_formula(f);
            println!("{}", actual);
        }
    }

    #[test]
    fn f() {
        let x = &format!("((P0(x2) UNTIL(0,22) P1(x1,x2)) AND (NOT (EXISTS y1. ((NOT (y1 = 28)) SINCE[0,*) P1(x2,y1)))))");
        let actual = parse_formula(x);
        println!("{:?}", actual);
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

    #[test]
    fn nokia1() {
        let input = "EXISTS x1. EXISTS db1. select(x1, db1, y1, data) AND (ONCE [0,*) EXISTS x2. EXISTS db2. insert(x2, db2, y2, data))".to_string();
        let lhs_actual = parse_formula(&input);
        println!("{:?}", lhs_actual)
    }

    #[test]
    fn let_simple_no_args() {
        let output: Formula = parse_formula("LET p() = EVENTUALLY[0,5] q(x) IN p(x) AND f(y)");
        let alpha = test_formula(None);
        let beta = test_formula(None);
        let name: &str = "p";
        let args = vec![];
        let expected_output = build_let_simple(name, args, alpha, beta);
        println!("expected output: {:?}", expected_output);
        println!("output: {:?}", output);
        // assert_eq!(expected_output, output);
    }

    #[test]
    fn let_simple_args() {
        let output: Formula = parse_formula("LET A(c,f) = Q(x) IN A(x)");
        let alpha = test_formula(None);
        let beta = test_formula(None);
        let name: &str = "p";
        let args = vec![Var("x".to_string())];
        let expected_output = build_let_simple(name, args, alpha, beta);
        println!("expected output: {:?}", expected_output);
        println!("output: {:?}", output);
    }

    #[test]
    fn sum_aggregation() {
        let v1: &str = "z";
        let g1: &str = "x";
        let g2: &str = "y";

        let output: Formula = parse_formula("z <- Sum x; x,y A(x,y)");


        let f1 = build_fact("A", vec![g1, g2]);

        let expected_output: Formula = build_agg(v1, AggFunc::Sum, g1, vec![g1, g2], f1);

        println!("sum_agg_test_output: {:?}", output);
        println!("expected output: {:?}", expected_output);
        assert_eq!(expected_output, output);
    }

    #[test]
    fn aggregation_more_group_bys() {
        let v1: &str = "z";
        let g1: &str = "x";
        let g2: &str = "y";

        let output: Formula = parse_formula("z <- Avg x; x,y A(x,y)");

        let f1 = build_fact("A", vec![g1, g2]);

        let expected_output: Formula = build_agg(v1, AggFunc::Avg, g1, vec![g1, g2], f1);

        println!("sum_agg_test_output: {:?}", output);
        println!("expected output: {:?}", expected_output);
        assert_eq!(expected_output, output);
    }

    #[test]
    fn aggregation_one_group_by() {
        let v1: &str = "z";
        let g1: &str = "x";
        let g2: &str = "y";

        let output: Formula = parse_formula("z <- Sum x; y A(x,y)");


        let f1 = build_fact("A", vec![g1, g2]);

        let expected_output: Formula = build_agg(v1, AggFunc::Sum, g1, vec![g2], f1);

        println!("sum_agg_test_output: {:?}", output);
        println!("expected output: {:?}", expected_output);
        assert_eq!(expected_output, output);
    }

    #[test]
    fn aggregation_no_group_by() {
        let v1: &str = "z";
        let g1: &str = "x";
        let g2: &str = "y";

        let output: Formula = parse_formula("z <- Avg x A(x,y)");

        let f1 = build_fact("A", vec![g1, g2]);

        let expected_output: Formula = build_agg(v1, AggFunc::Avg, g1, vec![], f1);

        println!("sum_agg_test_output: {:?}", output);
        println!("expected output: {:?}", expected_output);
        assert_eq!(expected_output, output);
    }


    #[test]
    fn find_parser_error() {
        /*parse_formula("(ONCE[5,14] ((EXISTS y1. (LET P24(z1,z2) = (P19(z2,z1)) IN (P24(y1,x2)) AND (38 = y1)))) AND (x2 <= 100))");
        parse_formula("P7() UNTIL[4,9] P27(x2,x1,x2) UNTIL[5,24] P42(x1,x2,x1,x2,x2)");
        parse_formula("P17() UNTIL[1,16] (P49(x1,x2,x2)) UNTIL[0,3] ((P32(x1,x2,x3,x4,x5)))");
        parse_formula("P7() UNTIL[4,9] (P27(x2,x1,x2)) UNTIL[5,24] (P42(x1,x2,x1,x2,x2) AND (P36(x2,x2,x1)) AND (x1 < x2))");*/

        //parse_formula("(P6() SINCE[5,27] (P9() SINCE[5,12] B(x1,x2,x1)))");
        parse_formula("(EVENTUALLY[5,14] (LET P0(z1,z2,z3,z4,z5) = ((EXISTS y1. (P7(z1,y1,z2,z4,z3) AND (z5 = 14)))) IN (EVENTUALLY[0,14] (P0(x2,x1,x2,x1,x2)))))");

        //parse_formula("(P6() SINCE[5,27] (P9()) SINCE[5,12] (EVENTUALLY[3,14] (LET P29(z1,z2,z3) = (P37(z1,z2,z3,z2,z3)) IN (P29(x1,x2,x1)))))");

        //(P33(x1,x3,x1,x3,x3) SINCE[2,*) (P41(x1,x3,x1,x3,x3)) UNTIL[0,22] (PREVIOUS[5,35] (P42(x3,x1))) SINCE[3,*) ((EXISTS y1. (P34(y1))) SINCE[2,*) (P23(x4,x3) AND (P19(x3,x1,x2,x4)))) AND (x2 <= x3))"
        //(EVENTUALLY[4,20] (ONCE[1,12] (P16() UNTIL[2,19] (P41()) UNTIL[0,15] (P16() UNTIL[2,24] (P16())) SINCE[3,25] (PREVIOUS[1,11] (P28() AND (NOT (P20()))) SINCE[4,*) (P16() AND (NOT (P41())))))))
        //(P14(x1,x1,x1,x1,x1) AND (P15(x1)) SINCE[4,*) (ONCE[2,16] ((EXISTS y1. (P44(y1,x1))))) UNTIL[5,24] (PREVIOUS[2,*) (P20() UNTIL[1,5] (P9(x1)) UNTIL[1,25] (P35(x1,x1,x1) SINCE[3,*) (P12(x1))))) AND (x1 = 42))
        //(NEXT[3,23] (LET P26(z1) = (((EXISTS y1. (P26(y1) UNTIL[2,28] (P9(y1,z1)) AND (z1 = y1))) OR (NEXT[0,20] (EVENTUALLY[3,8] (EVENTUALLY[4,9] (PREVIOUS[1,*) (P0(z1,z1))))))))\\nIN (P46(x2,x2,x2) AND (P20()) SINCE[3,10] (P9(x2,x2) AND (78 = x2)) SINCE[2,*) (EVENTUALLY[3,14] (ONCE[5,*) (LET P26(z2) = (P33(z2))\\nIN (P26(x2))))))))

        //parse_formula("(NEXT[0,30] (LET P23(z1,z2,z3) = (P39(z3,z2,z1,z3)) IN (P23(x1,x2,x4)) AND (0 = x2)) AND (EVENTUALLY[5,8] (PREVIOUS[4,*) (P10() AND (P2(x1,x4,x2,x1))))) AND (23 = x1) AND (x1 < x4) SINCE[4,20] (P12(x2,x1,x4,x1,x4) AND (P19(x1,x2,x4,x2)) SINCE[2,*) (P2(x1,x2,x4,x1) AND (NOT (P35(x2)))) SINCE[0,22] (NEXT[3,10] (ONCE[4,*) (ONCE[3,*) (P23(x4,x1,x2))))) AND (x2 < x4)))");

        /* lhs_expr LetSimple("P6", [Var("z1")], Join(Fact("P42", [Var("z1"), Var("z1"), Var("z1"), Var("z1"), Var("z1")]), Until(Equals("45", Var("z1"), "="), Eventually(Fact("P27", [Var("z1"), Var("z1"), Var("z1"), Var("z1")]), TimeInterval { start: FINITE(5), end: FINITE(27) }), TimeInterval { start: FINITE(1), end: FINITE(16) })), Join(LetSimple("P6", [Var("z2")], Antijoin(Fact("P14", [Var("z2"), Var("z2"), Var("z2"), Var("z2"), Var("z2")]), Fact("P31", [Var("z2"), Var("z2"), Var("z2"), Var("z2"), Var("z2")])), Next(Fact("P6", [Var("x3")]), TimeInterval { start: FINITE(1), end: FINITE(15) })), UnionJoin(Equals("x3", Cst(Int(33)), "<="), Next(UnionJoin(Next(LetSimple("P30", [Var("z3"), Var("z4")], Fact("P25", [Var("z3"), Var("z4")]), Fact("P30", [Var("x3"), Var("x3")])), TimeInterval { start: FINITE(1), end: FINITE(17) }), Join(Fact("P26", [Var("x3"), Var("x3"), Var("x3"), Var("x3")]), NegUntil(Fact("P6", [Var("x3")]), Next(Fact("P27", [Var("x3"), Var("x3"), Var("x3"), Var("x3")]), TimeInterval { start: FINITE(2), end: FINITE(21) }), TimeInterval { start: FINITE(1), end: FINITE(2) }))), TimeInterval { start: FINITE(4), end: FINITE(13) }))))
thread 'main' panicked at src/dataflow_constructor/evaluation_plan_generator.rs:275:33:
 EQUALS at RHS of conj is neither filter nor extend*/
    }
}
