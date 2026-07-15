#![allow(dead_code)]
#![allow(unused_doc_comments)]

use nom::branch::alt;
use nom::bytes::complete::{tag, tag_no_case, take, take_until, take_while};
use nom::character::complete::{alpha1, alphanumeric1, char, digit1, multispace0};
use nom::combinator::{opt, peek};
use nom::{IResult, Parser};

use crate::Formula::VALUE;
use nom::multi::{separated_list0, separated_list1};
use nom::sequence::delimited;

use crate::parser::formula_parser::Constant::{Int, Str};
use crate::parser::formula_syntax_tree::*;
use crate::timeunits::TimeInterval;
use crate::TS;

/// Precedence, tightest to loosest: NOT / temporal-unary, then AND, then OR,
/// then IMPLIES, then EQUIV, then SINCE/UNTIL (loosest). Binary operators are
/// right-associative. This matches MonPoly/MFOTL convention (verified against a
/// VeriMon differential oracle).
///
/// formula       --> since_until
/// since_until   --> iff {('SINCE'|'UNTIL') interval since_until}
/// iff           --> implication {'EQUIV' iff}
/// implication   --> disjunction {'IMPLIES' implication}
/// disjunction   --> conjunction {'OR' disjunction}
/// conjunction   --> formula_l1 {'AND' conjunction}
/// formula_l1    --> 'NOT' formula_l1  |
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
    match formula(s) {
        Ok((remaining, res)) => {
            // Enforce end-of-input. Any leftover non-whitespace means the string
            // is NOT a well-formed formula; silently dropping it (the previous
            // behaviour) would monitor a DIFFERENT formula than the user wrote,
            // e.g. an unbalanced ')' truncating the policy tail.
            let rest = remaining.trim_start();
            if rest.is_empty() {
                res
            } else {
                // SEAM: syntactic error surfacing lives here in the parser crate,
                // so no edit to main.rs is required. The monitorability agent owns
                // the separate SEMANTIC rejection path (unmonitorable formulas) in
                // main.rs; this hook only rejects SYNTACTIC malformedness.
                eprintln!(
                    "error: parse error: unexpected trailing input at {:?}",
                    &rest[..rest.len().min(60)]
                );
                std::process::exit(1);
            }
        }
        Err(err) => {
            eprintln!("error: parse error: {:?}", err);
            std::process::exit(1);
        }
    }
}

fn formula(s: &str) -> IResult<&str, Formula, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    alt((since_until, bracketted_formula)).parse(remaining)
}

// since_until = iff {('SINCE'|'UNTIL') interval since_until}
// SINCE and UNTIL share one precedence level (the loosest binary operators,
// matching MonPoly/MFOTL), are right-associative, and may be freely mixed.
fn since_until(s: &str) -> IResult<&str, Formula, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    let (remaining, lhs) = iff(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, rhs) = opt(or_temporal).parse(remaining)?;
    let (remaining, _) = multispace0(remaining)?;

    let x = match rhs {
        Some(("SINCE", v, interval)) => match lhs.clone() {
            Formula::Not(inner) => build_neg_since(*inner, v, interval),
            _ => build_since(lhs, v, interval),
        },
        Some((_, v, interval)) => match lhs.clone() {
            Formula::Not(inner) => build_neg_until(*inner, v, interval),
            _ => build_until(lhs, v, interval),
        },
        None => lhs,
    };

    Ok((remaining, x))
}

fn or_temporal(s: &str) -> IResult<&str, (&str, Formula, TimeInterval), nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    let (remaining, op) = alt((tag("SINCE"), tag("UNTIL"))).parse(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, time_frame) = interval(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, e) = since_until(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    Ok((remaining, (op, e, time_frame)))
}

// iff = implication {'EQUIV' iff}   (right-associative)
fn iff(s: &str) -> IResult<&str, Formula, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    let (remaining, lhs) = implication(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, rhs) = opt(or_iff).parse(remaining)?;
    let (remaining, _) = multispace0(remaining)?;

    let x = match rhs {
        Some(f) => build_iff(lhs, f),
        None => lhs,
    };

    Ok((remaining, x))
}

fn or_iff(s: &str) -> IResult<&str, Formula, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    let (remaining, _) = tag("EQUIV")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, rhs) = iff(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    Ok((remaining, rhs))
}

// implication = disjunction {'IMPLIES' implication}   (right-associative)
fn implication(s: &str) -> IResult<&str, Formula, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    let (remaining, lhs) = disjunction(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, rhs) = opt(or_implication).parse(remaining)?;
    let (remaining, _) = multispace0(remaining)?;

    let x = match rhs {
        Some(f) => build_implication(lhs, f),
        None => lhs,
    };

    Ok((remaining, x))
}

fn or_implication(s: &str) -> IResult<&str, Formula, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    let (remaining, _) = tag("IMPLIES")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, rhs) = implication(remaining)?;
    let (remaining, _) = multispace0(remaining)?;

    Ok((remaining, rhs))
}

// disjunction = conjunction {'OR' disjunction}   (OR binds looser than AND; right-associative)
fn disjunction(s: &str) -> IResult<&str, Formula, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    let (remaining, lhs) = conjunction(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, rhs) = opt(or_disj).parse(remaining)?;
    let (remaining, _) = multispace0(remaining)?;

    let x = match rhs {
        Some(v) => build_disj(lhs, v),
        None => lhs,
    };

    Ok((remaining, x))
}

fn or_disj(s: &str) -> IResult<&str, Formula, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    let (remaining, _) = tag("OR")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, rhs) = disjunction(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    Ok((remaining, rhs))
}

// conjunction = formula_l1 {'AND' conjunction}   (AND binds tighter than OR; right-associative)
fn conjunction(s: &str) -> IResult<&str, Formula, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    let (remaining, lhs) = formula_l1(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, rhs) = opt(or_conj).parse(remaining)?;
    let (remaining, _) = multispace0(remaining)?;

    let x = match rhs {
        Some(v) => build_conj(lhs, v),
        None => lhs,
    };

    Ok((remaining, x))
}

fn or_conj(s: &str) -> IResult<&str, Formula, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    let (remaining, _) = tag("AND")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, rhs) = conjunction(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    Ok((remaining, rhs))
}

// formula_l1 = not | formula_l2
fn formula_l1(s: &str) -> IResult<&str, Formula, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    alt((not, formula_l2)).parse(remaining)
}

// formula_l2 = temporal | once | historically | always | prev | bracketted_formula |
//              exists | forall | fact
fn formula_l2(s: &str) -> IResult<&str, Formula, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    alt((
        true_f,
        false_f,
        base_value,
        once,
        eventually,
        bracketted_formula,
        prev,
        next,
        forall,
        exists,
        let_past,
        let_simple,
        empty_fact,
        fact,
        equals,
        always,
        historically,
        aggregation,
    ))
    .parse(remaining)
}

fn aggregation(s: &str) -> IResult<&str, Formula, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    let (remaining, result_var) = alphanumeric1(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, _) = tag("<-")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, agg_f) = alt((
        tag_no_case("sum"),
        tag_no_case("avg"),
        tag_no_case("cnt"),
        tag_no_case("max"),
        tag_no_case("min"),
        tag_no_case("med"),
    ))
    .parse(remaining)?;
    let agg_f = match agg_f.to_lowercase().as_str() {
        "sum" => AggFunc::Sum,
        "avg" => AggFunc::Avg,
        "cnt" => AggFunc::Cnt,
        "max" => AggFunc::Max,
        "min" => AggFunc::Min,
        "med" => AggFunc::Med,
        _ => panic!("Incorrect aggregation function select from [sum, avg, cnt, max, min, med]"),
    };
    let (remaining, _) = multispace0(remaining)?;
    // Will fail if the first letter is a digit
    peek(alpha1).parse(remaining)?;
    let (remaining, term_var) = alphanumeric1(remaining)?;

    let (remaining, group_clause) = opt(tag(";")).parse(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, group_by) = match group_clause {
        // Is it correct that grouping variable can start with a digit?
        Some(_) => separated_list0(delimited(multispace0, tag(","), multispace0), alphanumeric1)
            .parse(remaining)?,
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
    let (remaining, name) = take_while(|c| {
        let forbidden_fact_name_chars = ['(', ')', '<', '|', '[', ']', '@', '.', '+', '?', '='];
        !forbidden_fact_name_chars.contains(&c)
    })(remaining)?;
    let (remaining, args) = alt((
        empty_args,
        delimited(tag("("), separated_list1(tag(","), arg), tag(")")),
    ))
    .parse(remaining)?;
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
    let (remaining, name) = take_while(|c| {
        let forbidden_fact_name_chars = ['(', ')', '<', '|', '[', ']', '@', '.', '+', '?', '='];
        !forbidden_fact_name_chars.contains(&c)
    })(remaining)?;
    let (remaining, args) = alt((
        empty_args,
        delimited(tag("("), separated_list1(tag(","), arg), tag(")")),
    ))
    .parse(remaining)?;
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
    let (remaining, lhs_val) = alt((string, number, variable)).parse(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, bin_op) =
        alt((tag("="), tag("<="), tag(">="), tag("<"), tag(">"))).parse(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, rhs_val) = alt((string, number, variable)).parse(remaining)?;
    let (remaining, _) = multispace0(remaining)?;

    let lhs_val_is_data = match lhs_val {
        Arg::Cst(_) => true,
        Arg::Var(_) => false,
    };
    let rhs_val_is_data = match rhs_val {
        Arg::Cst(_) => true,
        Arg::Var(_) => false,
    };

    let x = match (lhs_val_is_data, rhs_val_is_data) {
        (false, true) => {
            let v = if let Arg::Var(v) = lhs_val {
                v
            } else {
                unreachable!()
            };
            build_equals(&v, rhs_val, bin_op)
        }
        (true, false) => {
            let v = if let Arg::Var(v) = rhs_val {
                v
            } else {
                unreachable!()
            };
            let mirrored_op = match bin_op {
                "<" => ">", "<=" => ">=", ">" => "<", ">=" => "<=", op => op,
            };
            build_equals(&v, lhs_val, mirrored_op)
        }
        (true, true) => {
            // data to data can be resolved to true and false directly
            match lhs_val {
                Arg::Cst(lhs_x) => match rhs_val {
                    Arg::Cst(rhs_x) => match lhs_x {
                        Int(x) => {
                            if let Int(y) = rhs_x {
                                match bin_op {
                                    "=" => {
                                        if x == y {
                                            build_true()
                                        } else {
                                            build_false()
                                        }
                                    }
                                    "<" => {
                                        if x < y {
                                            build_true()
                                        } else {
                                            build_false()
                                        }
                                    }
                                    ">" => {
                                        if x > y {
                                            build_true()
                                        } else {
                                            build_false()
                                        }
                                    }
                                    "<=" => {
                                        if x <= y {
                                            build_true()
                                        } else {
                                            build_false()
                                        }
                                    }
                                    ">=" => {
                                        if x >= y {
                                            build_true()
                                        } else {
                                            build_false()
                                        }
                                    }
                                    _ => unreachable!(),
                                }
                            } else {
                                unreachable!()
                            }
                        }
                        Str(x) => {
                            if let Str(y) = rhs_x {
                                match bin_op {
                                    "=" => {
                                        if x == y {
                                            build_true()
                                        } else {
                                            build_false()
                                        }
                                    }
                                    "<" => {
                                        if x < y {
                                            build_true()
                                        } else {
                                            build_false()
                                        }
                                    }
                                    ">" => {
                                        if x > y {
                                            build_true()
                                        } else {
                                            build_false()
                                        }
                                    }
                                    "<=" => {
                                        if x <= y {
                                            build_true()
                                        } else {
                                            build_false()
                                        }
                                    }
                                    ">=" => {
                                        if x >= y {
                                            build_true()
                                        } else {
                                            build_false()
                                        }
                                    }
                                    _ => unreachable!(),
                                }
                            } else {
                                unreachable!()
                            }
                        }
                        Constant::Flt(DecimalOrInf::Decimal(x_)) => {
                            if let Constant::Flt(DecimalOrInf::Decimal(y_)) = rhs_x {
                                let x = x_.to_number();
                                let y = y_.to_number();
                                match bin_op {
                                    "=" => {
                                        if x == y {
                                            build_true()
                                        } else {
                                            build_false()
                                        }
                                    }
                                    "<" => {
                                        if x < y {
                                            build_true()
                                        } else {
                                            build_false()
                                        }
                                    }
                                    ">" => {
                                        if x > y {
                                            build_true()
                                        } else {
                                            build_false()
                                        }
                                    }
                                    "<=" => {
                                        if x <= y {
                                            build_true()
                                        } else {
                                            build_false()
                                        }
                                    }
                                    ">=" => {
                                        if x >= y {
                                            build_true()
                                        } else {
                                            build_false()
                                        }
                                    }
                                    _ => unreachable!(),
                                }
                            } else {
                                unreachable!()
                            }
                        }
                        _ => {
                            unreachable!()
                        }
                    },
                    _ => {
                        unreachable!()
                    }
                },
                _ => {
                    unreachable!()
                }
            }
        }
        (false, false) => {
            if let Arg::Var(lhs_v) = lhs_val {
                if let Arg::Var(_) = rhs_val.clone() {
                    build_equals(&lhs_v, rhs_val, bin_op)
                } else {
                    unreachable!()
                }
            } else {
                unreachable!()
            }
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
    let (remaining, _) = alt((tag("PAST_ALWAYS"), tag("HISTORICALLY"))).parse(remaining)?;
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
        Ok((_, res)) => res,
        _ => VALUE,
    }
}

fn fact_entry(s: &str) -> IResult<&str, Formula, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    alt((fact, empty_fact)).parse(remaining)
}

// Parses a FACT of the form:
//   fact_name(arg+)
fn fact(s: &str) -> IResult<&str, Formula, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    let (remaining, name) = take_while(|c| {
        let forbidden_fact_name_chars = ['(', ')', '<', '|', '[', ']', '@', '.', '+', '?', '='];
        !forbidden_fact_name_chars.contains(&c)
    })(remaining)?;
    let (remaining, args) =
        delimited(tag("("), separated_list1(tag(","), arg), tag(")")).parse(remaining)?;

    Ok((remaining, build_fact_args(name, args)))
}

// Parses a FACT of the form:
//   fact_name(arg+)
fn empty_fact(input: &str) -> IResult<&str, Formula, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(input)?;
    let (remaining, name) = take_while(|c| {
        let forbidden_fact_name_chars = ['(', ')', '<', '|', '[', ']', '@', '.', '+', '?', '='];
        !forbidden_fact_name_chars.contains(&c)
    })(remaining)?;
    let (remaining, _) = tag("()")(remaining)?;

    Ok((remaining, build_fact_args(name, vec![])))
}

fn empty_args(input: &str) -> IResult<&str, Vec<Arg>, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(input)?;
    let (remaining, _) = tag("()")(remaining)?;
    Ok((remaining, vec![]))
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
    let (remaining, vars) =
        separated_list0(delimited(multispace0, tag(","), multispace0), alphanumeric1)
            .parse(remaining)?;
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
    let (remaining, vars) = separated_list0(tag(","), alphanumeric1).parse(remaining)?;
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
    let (remaining, res) = delimited(tag("("), formula, tag(")")).parse(remaining)?;
    let (remaining, _) = multispace0(remaining)?;

    Ok((remaining, res))
}

/// Arguments to facts can be of the forms:
///  - digit, e.g. 5
///  - strings, e.g. 'hey'
///  - varibales, e.g. x
fn arg(input: &str) -> IResult<&str, Arg, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(input)?;
    let (remaining, res) = alt((string, number, variable)).parse(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    Ok((remaining, res))
}

/// String arguments are of the form:
///   - 'hey' or "hey"
fn string(input: &str) -> IResult<&str, Arg, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(input)?;
    alt((single_quote_string, double_quote_string)).parse(remaining)
}

fn single_quote_string(input: &str) -> IResult<&str, Arg, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(input)?;
    let (remaining, _) = tag("'")(remaining)?;
    let (remaining, s) = take_until("'")(remaining)?;
    let (remaining, _) = tag("'")(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    Ok((remaining, Arg::Cst(Str(s.to_string()))))
}

fn double_quote_string(input: &str) -> IResult<&str, Arg, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(input)?;
    let (remaining, _) = char('"')(remaining)?;
    let (remaining, s) = take_until("\"")(remaining)?;
    let (remaining, _) = char('"')(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    Ok((remaining, Arg::Cst(Str(s.to_string()))))
}

/// Numeric arguments are of the form:
///  - 5
fn number(s: &str) -> IResult<&str, Arg, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    let (remaining, n) = digit1(remaining)?;
    let (remaining, _) = multispace0(remaining)?;

    Ok((remaining, Arg::Cst(Int(n.parse::<i64>().unwrap()))))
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
    match alt((inf_interval, fin_interval)).parse(remaining) {
        Ok((rem, iv)) => Ok((rem, iv)),
        // A `Failure` is an *unrecoverable* malformed interval (bad brackets or an
        // empty/negative range): it must propagate as a hard error, not be swallowed
        // by the default below. A recoverable `Error` just means no interval token is
        // present (the interval is optional here) - fall back to the unbounded default.
        Err(nom::Err::Failure(e)) => Err(nom::Err::Failure(e)),
        Err(_) => Ok((remaining, TimeInterval::new(0, TS::INFINITY))),
    }
}

/// Builds an `nom::Err::Failure` (unrecoverable) for a malformed interval so that
/// `interval` reports it rather than silently defaulting to `[0,*)`.
fn interval_failure(input: &str) -> nom::Err<nom::error::Error<&str>> {
    nom::Err::Failure(nom::error::Error::new(input, nom::error::ErrorKind::Verify))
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

    // `take(1)` accepts ANY character for the brackets, so validate them
    // explicitly: reject e.g. `{0,5|`, which previously fell through the final
    // `else` and was silently read as `(0,5]`.
    let open_ok = open_paran == "[" || open_paran == "(";
    let close_ok = closing_paran == "]" || closing_paran == ")";
    if !open_ok || !close_ok {
        return Err(interval_failure(s));
    }

    // `digit1` only guarantees ASCII digits; `parse` can still fail on overflow.
    let start_val: usize = match start.parse::<usize>() {
        Ok(v) => v,
        Err(_) => return Err(interval_failure(s)),
    };
    let end_val: usize = match end.parse::<usize>() {
        Ok(v) => v,
        Err(_) => return Err(interval_failure(s)),
    };

    // Half-open/open bounds adjust the effective endpoints. Compute them without
    // unsigned underflow: `[a,0)` and `(a,0)` are empty, not `usize::MAX` windows.
    let eff_start = if open_paran == "(" { start_val + 1 } else { start_val };
    let eff_end = if closing_paran == ")" {
        if end_val == 0 {
            return Err(interval_failure(s)); // e.g. [a,0) is empty
        }
        end_val - 1
    } else {
        end_val
    };

    // Reject empty / negative intervals up front (e.g. (5,5), [3,2], (0,1)).
    // TimeInterval::new would otherwise panic on eff_end < eff_start.
    if eff_end < eff_start {
        return Err(interval_failure(s));
    }

    let x = TimeInterval::new(eff_start, TS::new(eff_end));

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

    // Validate the opening bracket (`take(1)` accepts anything); reject `{0,*)`.
    let start_val: usize = match start.parse::<usize>() {
        Ok(v) => v,
        Err(_) => return Err(interval_failure(s)),
    };
    let x = if open_paran == "[" {
        TimeInterval::new(start_val, TS::INFINITY)
    } else if open_paran == "(" {
        TimeInterval::new(start_val + 1, TS::INFINITY)
    } else {
        return Err(interval_failure(s));
    };

    Ok((remaining, x))
}

#[cfg(test)]
mod tests {
    use crate::constants::{default_start_time, test_formula, TEST_FACT};
    use crate::parse_formula;
    use crate::parser::formula_syntax_tree::Arg::{Cst, Var};

    use crate::parser::formula_parser::{fin_interval, inf_interval, interval};
    use crate::parser::formula_syntax_tree::Constant::{Int, Str};
    use crate::parser::formula_syntax_tree::*;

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
        let expected_output = build_once(test_formula(None), TimeInterval::new(0, TS::new(1)));
        assert_eq!(expected_output, output);
    }

    #[test]
    fn variable_patterns() {
        let input = &format!("(ONCE [0,1] A(x,y) AND B(y,z)) AND NOT EVENTUALLY [0,1] C(z,x)");
        let output = parse_formula(input);
        let expected_output = build_anticonj(
            build_conj(
                build_once(
                    build_fact("A", vec!["x", "y"]),
                    TimeInterval::new(0, TS::new(1)),
                ),
                build_fact("B", vec!["y", "z"]),
            ),
            build_eventually(
                build_fact("C", vec!["z", "x"]),
                TimeInterval::new(0, TS::new(1)),
            ),
        );
        assert_eq!(expected_output, output);
    }

    #[test]
    fn next() {
        let input = &format!("NEXT [0,1] {s}", s = TEST_FACT);
        let output = parse_formula(input);
        let expected_output = build_next(test_formula(None), TimeInterval::new(0, TS::new(1)));
        assert_eq!(expected_output, output);
    }

    #[test]
    fn prev() {
        let input = &format!("PREVIOUS [0,1] {s}", s = TEST_FACT);
        let output = parse_formula(input);
        let expected_output = build_prev(test_formula(None), TimeInterval::new(0, TS::new(1)));
        assert_eq!(expected_output, output);
    }

    #[test]
    fn eventually_basic() {
        let input = &format!("EVENTUALLY [0,1] {s}", s = TEST_FACT);
        let output = parse_formula(input);
        let expected_output =
            build_eventually(test_formula(None), TimeInterval::new(0, TS::new(1)));
        assert_eq!(expected_output, output);
    }

    #[test]
    fn historically_basic() {
        let input = &format!("PAST_ALWAYS [0,1] {s}", s = TEST_FACT);
        let output = parse_formula(input);
        //let expected_output = build_historically( TEST_FORMULA!(), TimeInterval::new(0, TS::new(1)));
        let expected_output = build_not(build_once(
            build_not(test_formula(None)),
            TimeInterval::new(0, TS::new(1)),
        ));
        assert_eq!(expected_output, output);
    }

    #[test]
    fn always_basic() {
        let input = &format!("ALWAYS [0,1] {s}", s = TEST_FACT);
        let output = parse_formula(input);
        //let expected_output = build_historically( TEST_FORMULA!(), TimeInterval::new(0, TS::new(1)));
        let expected_output = build_not(build_eventually(
            build_not(test_formula(None)),
            TimeInterval::new(0, TS::new(1)),
        ));
        assert_eq!(expected_output, output);

        let input = &format!("ALWAYS [0,1) {s}", s = TEST_FACT);
        let output = parse_formula(input);
        //let expected_output = build_historically( TEST_FORMULA!(), TimeInterval::new(0, TS::new(1)));
        let expected_output = build_not(build_eventually(
            build_not(test_formula(None)),
            TimeInterval::new(0, TS::new(0)),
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
        // AND binds TIGHTER than OR (MonPoly/MFOTL convention, confirmed against
        // a VeriMon differential: `P OR Q AND R` == `P OR (Q AND R)`). The old
        // expectation `(a OR b) AND (c OR d)` encoded the reversed precedence and
        // silently misparsed ported policies. `a OR b AND c OR d` now parses as
        // `a OR (b AND c) OR d` with right-associative OR.
        let input = &format!("{s} OR {s} AND {s} OR {s}", s = TEST_FACT);
        let output = parse_formula(input);
        let expected_output = build_disj(
            test_formula(None),
            build_disj(
                build_conj(test_formula(None), test_formula(None)),
                test_formula(None),
            ),
        );

        assert_eq!(expected_output, output);
    }

    #[test]
    fn disjunction_exists() {
        let input = &format!("EXISTSx.{s} OR {s}", s = TEST_FACT);
        let output = parse_formula(input);
        let expected_output = build_disj(
            build_exists(vec!["x"], test_formula(None)),
            test_formula(None),
        );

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
        let expected_output =
            build_conj(build_not(test_formula(None)), build_not(test_formula(None)));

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
        let expected_output = build_conj(
            build_exists(vec!["x"], test_formula(None)),
            test_formula(None),
        );
        assert_eq!(expected_output, output);
    }

    #[test]
    fn exists_nested_and() {
        let input = &format!("EXISTSx.({s} AND {s})", s = TEST_FACT);

        let output = parse_formula(input);
        let expected_output = build_exists(
            vec!["x"],
            build_conj(test_formula(None), test_formula(None)),
        );
        assert_eq!(expected_output, output);
    }

    #[test]
    fn exists_and_not() {
        // NB: input had a stray trailing ')' that the parser used to silently
        // drop. End-of-input is now enforced, so the malformed tail is removed;
        // the expected AST is unchanged (the AND binds outside the quantifier
        // because `exists` parses only a formula_l1 body).
        let input = &format!("EXISTSx . NOT {s} AND NOT {s}", s = TEST_FACT);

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
        let expected_output = build_conj(
            test_formula(None),
            build_exists(vec!["x"], test_formula(None)),
        );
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
        let input = &format!(
            "NOT ({s} AND {s}) AND EXISTSx.({s} AND NOT {s} AND EXISTSy.{s})",
            s = TEST_FACT
        );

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
            TimeInterval::new(0, TS::INFINITY),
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
            build_conj(build_fact("P", vec![x1]), build_fact("P", vec![x2])),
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
    fn randy1() {
        let input =
            &format!("(ONCE(0,177) ((NOT (ONCE[0,312] (P0() AND P1()))) SINCE[0,301) P2(x2,x1)))");

        let expected = build_once(
            build_neg_since(
                build_once(
                    build_conj(build_fact("P0", vec![]), build_fact("P1", vec![])),
                    TimeInterval::new(0, TS::new(312)),
                ),
                build_fact("P2", vec!["x2", "x1"]),
                TimeInterval::new(0, TS::new(300)),
            ),
            TimeInterval::new(1, TS::new(176)),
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
            &format!("(((ONCE(0,177) ((NOT (ONCE[0,312] (P0() AND P1()))) SINCE[0,301) P2(x2,x1))) AND (x2 = 22)) AND (ONCE(0,*) (ONCE[0,*) (((ONCE[0,*) (ONCE[0,*) (EXISTS y1. (P2(y1,x2) AND (NOT (EVENTUALLY(0,213) P3(y1))))))) AND ((ONCE[0,346) ((NOT (NEXT[0,274] (P4() SINCE(0,334] (5 = 4)))) SINCE[0,459] P5(x2))) AND (x2 = 8))) AND (x2 = 18)))))"),
            &format!("(EVENTUALLY[0,343) (ONCE[0,240) (ONCE[0,255] ((NOT (EXISTS y1. (EVENTUALLY[0,372) P0(x3,y1,x4,x1)))) SINCE[0,*) (((ONCE(0,*) (((((NOT P1()) UNTIL(0,153) (42 = 31)) SINCE(0,*) P2(x2,x1)) AND (NOT P3(x2,x1))) AND (NOT (x1 = 7)))) AND (NOT P4(x1,x2))) AND ((NOT (x3 = 14)) SINCE[0,*) (((NOT (((P4(x1,x4) AND (NOT P2(x1,x4))) AND P5(x4,x3,x1)) AND (NOT (P5(x4,x1,x3) AND (NOT P5(x3,x1,x4)))))) SINCE(0,194) P6(x3,x4,x2,x1)) OR P0(x1,x4,x2,x3))))))))"),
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
    fn rand_40() {
        for f in vec![
            &format!("(PREVIOUS[0,*) (ONCE[0,64] ((NOT (((ONCE(0,*) (((NOT (19 = 19)) SINCE[0,*) (EVENTUALLY[0,178] ((P0() AND (NOT P1())) AND ((ONCE[0,*) (4 = 23)) SINCE[0,303) P2())))) UNTIL(0,140) (NEXT(0,304) (PREVIOUS[0,24] P1())))) AND (NOT (((NOT (EVENTUALLY(0,267] P0())) SINCE(0,*) ((34 = 33) UNTIL[0,375) (EVENTUALLY[0,383) (ONCE(0,*) P0())))) AND (NOT ((3 = 18) SINCE(0,*) (EXISTS y1. (P3(y1) SINCE[0,*) P4(y1)))))))) SINCE[0,*) (ONCE[0,*) (((NOT P3(x1)) SINCE[0,*) P5(x1)) AND (NOT (x1 = 24)))))) SINCE(0,*) (NEXT[0,184] ((EVENTUALLY[0,322] ((EVENTUALLY[0,282) (EXISTS y1. P6(x1,x2,y1))) AND P5(x1))) OR ((NOT ((NOT ((NOT P0()) SINCE(0,69) P2())) UNTIL(0,470) (ONCE[0,11] (EVENTUALLY(0,128] (26 = 41))))) UNTIL(0,60] (P7(x2,x1) AND (NOT ((x2 = 6) SINCE(0,*) (x2 = 24))))))))))"),
            &format!("((EXISTS y1. ((NOT P0(x2,y1)) UNTIL[0,430] (((NOT (P0(x1,y1) SINCE[0,*) P1(x1,y1,x3))) SINCE(0,231) P2(x3,x4,x1,y1,x2)) AND (NOT P2(x3,y1,x1,x2,x4))))) OR ((P3(x1,x3,x2,x4) AND (NEXT[0,156) (EVENTUALLY(0,347) (ONCE(0,*) ((ONCE[0,244) (EVENTUALLY(0,451) (ONCE(0,247] P4(x4,x3)))) SINCE(0,*) (((NOT P4(x4,x3)) UNTIL(0,215] (P3(x4,x2,x1,x3) AND (P1(x2,x1,x4) AND (P4(x3,x4) SINCE[0,*) P5(x4,x3,x1))))) AND (x4 = 39))))))) OR ((NOT (ONCE(0,*) (EVENTUALLY(0,189) (EVENTUALLY[0,488] ((NOT ((x1 = 30) AND ((P6() AND P7(x2)) OR ((EXISTS y1. (EVENTUALLY(0,72] (P7(y1) AND (y1 = 10)))) UNTIL[0,63) (EVENTUALLY[0,388) (x2 = 4)))))) UNTIL(0,98] ((x4 = 24) SINCE(0,*) P8(x2,x1,x4))))))) SINCE[0,*) ((P0(x3,x1) OR (P9(x1) AND P4(x3,x1))) SINCE(0,*) (ONCE[0,*) ((P9(x2) AND (x2 = 1)) SINCE[0,*) P3(x3,x4,x2,x1)))))))"),
            &format!("((((NOT (15 = 25)) UNTIL(0,444] P0(x3,x2,x6,x1)) SINCE[0,*) ((P0(x5,x4,x3,x1) SINCE(0,*) (EXISTS y1. P1(x4,x6,x1,y1,x3,x5,x2))) AND (NOT P2(x3,x4,x2,x6,x5,x1)))) OR (((NOT ((((P3(x4,x5,x6,x2) AND (P4(x2,x5) AND (P5(x5) SINCE[0,*) (x5 = 34)))) AND ((P3(x2,x4,x6,x5) AND P6(x4,x6)) OR (P6(x5,x4) SINCE(0,145) P0(x2,x5,x4,x6)))) AND (x4 = 12)) AND (x4 = 13))) SINCE[0,*) (ONCE[0,218) P7(x1,x4,x3,x5,x2,x6))) OR ((((NOT ((NOT P8(x6)) SINCE[0,*) P5(x6))) SINCE(0,249) P9(x4,x6,x2)) AND (ONCE(0,*) (P10(x6,x2,x1) SINCE(0,*) (ONCE(0,*) (EXISTS y1. (ONCE[0,*) ((P11(x4,x6,x2,x3,y1,x1) AND P12(y1,x3,x1)) AND (NOT ((P6(y1,x3) AND P13(x3,y1)) SINCE[0,*) ((EVENTUALLY[0,289] (P14(y1) SINCE(0,*) (ONCE[0,*) P4(x3,y1)))) AND (x3 = 13))))))))))) UNTIL(0,276) (EXISTS y1. (((NOT (P10(x6,x4,y1) SINCE[0,*) P9(x6,y1,x4))) UNTIL(0,190) (ONCE[0,*) P15(x4,y1,x3,x5,x6))) SINCE[0,*) P1(x5,x1,x6,y1,x2,x3,x4))))))"),
            &format!("(EXISTS y1. ((P0(y1,x4,x8,x1,x2,x5,x7,x6,x3) AND (((P1(y1,x5,x4,x2) AND P2(x4,x5,x2,y1)) AND (x2 = 22)) AND (NOT (NEXT(0,156] ((y1 = 14) SINCE[0,106) ((NOT ((ONCE(0,*) (P3(x5,y1,x2) AND (NOT P4(y1)))) AND (NOT (PREVIOUS(0,237) (EXISTS y2. P5(y2,x5,y1,x2)))))) SINCE(0,*) (ONCE(0,288] (P6(y1,x2) SINCE[0,*) ((NOT (((y1 = 29) AND (P4(y1) SINCE(0,*) (y1 = 34))) UNTIL[0,232] P6(y1,x5))) UNTIL(0,473) ((NOT P7(x4,y1)) SINCE[0,*) (P5(y1,x4,x5,x2) AND (NOT P2(x4,x2,y1,x5))))))))))))) AND (NEXT(0,38) ((P8(y1,x8,x1,x5,x3) SINCE[0,*) P9(x2,x6,x1,y1,x3,x7,x5,x4,x8)) AND (NOT (ONCE(0,*) ((((NOT (((P3(x1,x5,y1) OR (ONCE[0,*) ((NOT P10(y1)) UNTIL(0,442] P3(x5,y1,x1)))) OR (EVENTUALLY(0,331] ((ONCE(0,227] ((NOT P11(y1)) UNTIL[0,494) (y1 = 15))) SINCE[0,*) P12(y1,x5,x1)))) AND (NOT ((y1 = 27) SINCE(0,*) P4(y1))))) SINCE[0,*) P2(y1,x1,x5,x7)) AND (x7 = 2)) AND (EVENTUALLY(0,423) P8(y1,x7,x1,x8,x5)))))))))"),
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

        let lhs_expected = build_once(
            build_exists(
                vec!["u"],
                build_exists(
                    vec!["v"],
                    build_fact("insert", vec!["u", "'db2'", "v", "data"]),
                ),
            ),
            TimeInterval::new(0, TS::new(108000)),
        );
        let rhs_expected = build_eventually(
            build_exists(
                vec!["u"],
                build_exists(
                    vec!["v"],
                    build_fact("insert", vec!["u", "'db2'", "v", "data"]),
                ),
            ),
            TimeInterval::new(0, TS::new(108000)),
        );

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
        //let s = "(delete(x,\"db3\",y,data) AND (NOT data = \"[unknown]\")) AND (NOT ONCE[0,60) EXISTS u,v. delete(u,\"db2\",v,data))";
        let s = r#"delete(x,"db3",y,data)"#;
        let x = parse_formula(s);
        println!("{x}");
    }

    #[test]
    fn debug() {
        let s = "NEXT (inform(dsid))";
        let x = parse_formula(s);
        println!("{x}");
    }
}
