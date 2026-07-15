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
    // P12: a malformed predicate is a hard error — silently dropping it made
    // every event for that predicate silently never match.
    split_preds(s)
        .into_iter()
        .map(|x| match pred_sig(x) {
            Ok((_, sig)) => sig,
            Err(_) => panic!("cannot parse signature predicate: `{}`", x.trim()),
        })
        .collect()
}

fn split_preds(s: &str) -> Vec<&str> {
    s.split(")").filter(|x| !x.trim().is_empty()).collect()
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
        .filter(|x| !x.trim().is_empty())
        .map(|raw_type| match fv_type(raw_type) {
            // P12: a bad argument type is a hard error — filtering it out
            // silently shrank the predicate's arity.
            Ok((_, typ)) => typ,
            Err(_) => panic!(
                "cannot parse argument type `{}` in signature predicate `{}(...`",
                raw_type.trim(),
                name
            ),
        })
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
    let (remaining, _) = multispace0(remaining)?;
    let (remaining, typ) = alt((tag("int"), tag("string"), tag("float"))).parse(remaining)?;
    // P12: the type must match the whole token — `integer`, `int8`, … used
    // to be accepted by prefix.
    let (remaining, _) = multispace0(remaining)?;
    if !remaining.is_empty() {
        return Err(nom::Err::Error(nom::error::Error::new(
            remaining,
            nom::error::ErrorKind::Eof,
        )));
    }
    let sig_type = match typ {
        "int" => INT,
        "string" => STRING,
        _ => FLOAT,
    };
    Ok((remaining, sig_type))
}

#[cfg(test)]
mod tests {
    use super::parse;
    use super::SigType::{INT, STRING};

    #[test]
    fn parses_bundled_signature_shapes() {
        assert_eq!(
            parse("A(int,int)\nB(int, int)\n"),
            vec![
                ("A".to_string(), vec![INT, INT]),
                ("B".to_string(), vec![INT, INT])
            ]
        );
        assert_eq!(
            parse("script_svn(file:string, rev1:int)\ntick()\n"),
            vec![
                ("script_svn".to_string(), vec![STRING, INT]),
                ("tick".to_string(), vec![])
            ]
        );
    }

    #[test]
    #[should_panic(expected = "argument type")]
    fn unknown_type_panics() {
        parse("A(strng, int)");
    }

    #[test]
    #[should_panic(expected = "argument type")]
    fn prefix_type_panics() {
        // `integer` used to be accepted because `int` matched by prefix.
        parse("A(integer)");
    }
}
