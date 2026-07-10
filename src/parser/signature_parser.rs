use crate::parser::signature_parser::SigType::{FLOAT, INT, STRING};
use nom::branch::alt;
use nom::bytes::complete::{tag, take_until, take_while};
use nom::character::complete::multispace0;
use nom::combinator::opt;
use nom::{IResult, Parser};
use std::fs;
use crate::parser::formula_syntax_tree::Constant;

#[derive(Debug, PartialEq, Eq, Clone, Hash)]
pub enum SigType {
    INT,
    STRING,
    FLOAT,
}
pub type PredSig = (String, Vec<SigType>);

pub fn parse_signature(path: String) -> Option<Vec<PredSig>> {
    if let Ok(raw_str) = fs::read_to_string(&path) {
        Some(parse(&*raw_str))
    } else {
        None
    }
}

pub fn constant_to_sig_type(cst: Constant) -> SigType {
    match cst {
        Constant::Int(_) => INT,
        Constant::Str(_) => STRING,
        Constant::Flt(_) => FLOAT
    }
}

fn parse(s: &str) -> Vec<PredSig> {
    split_preds(s)
        .into_iter()
        .map(|x| pred_sig(x))
        .filter(|x| x.is_ok())
        .map(|x| x.unwrap().1)
        .collect()
}

fn split_preds(s: &str) -> Vec<&str> {
    s.split(")").filter(|x| !x.is_empty()).collect()
}

fn pred_sig(s: &str) -> IResult<&str, PredSig, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    let (remaining, name) = take_while(|c| {
        let forbidden_fact_name_chars = ['(', ')', '<', '|', '[', ']', '@', '.', '+', '?', '='];
        !forbidden_fact_name_chars.contains(&c)
    })(remaining)?;
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, _) = opt(tag("(")).parse(remaining)?;

    let args = remaining
        .split(",")
        .filter(|x| !x.is_empty())
        .map(|raw_type| {
            let (remaining, _) = multispace0(raw_type)?;
            fv_type(remaining)
        })
        .filter(|f| f.is_ok())
        .map(|f| f.unwrap().1)
        .collect::<Vec<SigType>>();
    Ok((remaining, (name.to_string(), args)))
}

fn fv_type(s: &str) -> IResult<&str, SigType, nom::error::Error<&str>> {
    let (remaining, _) = multispace0(s)?;
    let remaining = if remaining.contains(":") {
        let (remaining, _) = take_until(":")(remaining)?;
        let (remaining, _) = tag(":")(remaining)?;
        remaining
    } else {
        remaining
    };
    let (remaining, typ) = alt((tag("int"), tag("string"), tag("float"))).parse(remaining)?;
    let sig_type = match typ {
        "int" => INT,
        "string" => STRING,
        _ => FLOAT,
    };
    Ok((remaining, sig_type))
}
