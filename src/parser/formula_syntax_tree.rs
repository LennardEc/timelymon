use std::cmp::Ordering;
use std::cmp::Ordering::{Equal, Greater, Less};
use std::{fmt, ops};

use crate::constants::CONJ_NEG_ERROR;
use crate::parser::formula_syntax_tree::Constant::{Flt, Int, Str};
use crate::parser::formula_syntax_tree::Formula::*;
use crate::Expr;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, HashSet};

use crate::timeunits::*;

#[derive(Hash, Eq, Clone, Debug, PartialEq, Ord, PartialOrd, Serialize, Deserialize)]
pub enum Formula {
    True,
    False,
    VALUE,

    CstFact(String, Vec<Constant>),
    Fact(String, Vec<Arg>),
    Not(Box<Formula>),
    Equals(String, Box<Arg>, String),

    Conj(Box<Formula>, Box<Formula>),
    Disj(Box<Formula>, Box<Formula>),
    AntiConj(Box<Formula>, Box<Formula>),
    Exists(Vec<String>, Box<Formula>),

    Since(Box<Formula>, Box<Formula>, TimeInterval),
    Until(Box<Formula>, Box<Formula>, TimeInterval),
    NegSince(Box<Formula>, Box<Formula>, TimeInterval),
    NegUntil(Box<Formula>, Box<Formula>, TimeInterval),
    Once(Box<Formula>, TimeInterval),
    Eventually(Box<Formula>, TimeInterval),

    Next(Box<Formula>, TimeInterval),
    Prev(Box<Formula>, TimeInterval),

    LetSimple(String, Vec<Arg>, Box<Formula>, Box<Formula>),
    LetPast(String, Vec<Arg>, Box<Formula>, Box<Formula>),

    Aggregation(String, AggFunc, String, Vec<String>, Box<Formula>),

    FormulaError(String),
}

impl Formula {
    pub fn is_fact(&self) -> bool {
        if let Fact(_, _) = self {
            true
        } else {
            false
        }
    }

    pub fn unpack_fact(&self) -> (String, Vec<Arg>) {
        if let Fact(a, b) = self {
            (a.clone(), b.clone())
        } else {
            panic!("Function not called on a Formula::Fact")
        }
    }
}

#[derive(Hash, Eq, Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum Constant {
    Int(i64),
    Str(String),
    Flt(DecimalOrInf),
}

impl PartialOrd for Constant {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        match self {
            Int(x) => {
                if let Int(y) = other {
                    Some(if x < y {
                        Less
                    } else if x == y {
                        Equal
                    } else {
                        Greater
                    })
                } else {
                    None
                }
            }
            Str(x) => {
                if let Str(y) = other {
                    Some(if x < y {
                        Less
                    } else if x == y {
                        Equal
                    } else {
                        Greater
                    })
                } else {
                    None
                }
            }
            Flt(dec) => match dec {
                DecimalOrInf::Decimal(x) => {
                    if let Flt(dec_y) = other {
                        match dec_y {
                            DecimalOrInf::Decimal(y) => {
                                let x_f = x.clone().to_number();
                                let y_f = y.clone().to_number();
                                Some(if x_f < y_f {
                                    Less
                                } else if x_f == y_f {
                                    Equal
                                } else {
                                    Greater
                                })
                            }
                            DecimalOrInf::MinusInf => Some(Greater),
                            DecimalOrInf::PlusInf => Some(Less),
                        }
                    } else {
                        None
                    }
                }
                DecimalOrInf::MinusInf => {
                    if let Flt(DecimalOrInf::MinusInf) = other {
                        Some(Equal)
                    } else {
                        Some(Greater)
                    }
                }
                DecimalOrInf::PlusInf => {
                    if let Flt(DecimalOrInf::PlusInf) = other {
                        Some(Equal)
                    } else {
                        Some(Less)
                    }
                }
            },
        }
    }
}

impl Ord for Constant {
    fn cmp(&self, other: &Self) -> Ordering {
        match self {
            Int(l) => {
                if let Int(r) = other {
                    l.cmp(r)
                } else {
                    panic!("Only supports equality on two Constant::Int")
                }
            }
            Str(s) => {
                if let Str(s1) = other {
                    s.cmp(s1)
                } else {
                    panic!("Only supports equality on two Constant::Str")
                }
            }
            Flt(f) => {
                if let Flt(f1) = other {
                    match f {
                        DecimalOrInf::Decimal(f_f) => match f1 {
                            DecimalOrInf::Decimal(y_f) => {
                                f_f.clone().reverse().total_cmp(&y_f.clone().reverse())
                            }
                            DecimalOrInf::MinusInf => Greater,
                            DecimalOrInf::PlusInf => Less,
                        },
                        DecimalOrInf::MinusInf => {
                            if let DecimalOrInf::MinusInf = f1 {
                                Equal
                            } else {
                                Greater
                            }
                        }
                        DecimalOrInf::PlusInf => {
                            if let DecimalOrInf::PlusInf = f1 {
                                Equal
                            } else {
                                Less
                            }
                        }
                    }
                } else {
                    panic!("Only supports equality on two Constant::Flt")
                }
            }
        }
    }
}

impl ops::AddAssign<Constant> for Constant {
    fn add_assign(&mut self, rhs: Constant) {
        match self {
            Int(lhs) => match rhs {
                Int(rhs) => *lhs += rhs,
                _ => panic!("Unsupported operation"),
            },
            Str(_) => panic!("Unsupported operation"),
            Flt(lhs) => match lhs {
                DecimalOrInf::Decimal(dec_x) => match rhs {
                    Int(i) => {
                        *lhs =
                            DecimalOrInf::Decimal(Decimal::new(dec_x.clone().reverse() + i as f64));
                    }
                    Flt(DecimalOrInf::Decimal(dec_y)) => {
                        *lhs = DecimalOrInf::Decimal(Decimal::new(
                            dec_x.clone().reverse() + dec_y.reverse(),
                        ));
                    }
                    _ => panic!("Unsupported operation"),
                },
                _ => panic!("Unsupported operation"),
            },
        }
    }
}

impl ops::SubAssign<Constant> for Constant {
    fn sub_assign(&mut self, rhs: Constant) {
        match self {
            Int(lhs) => match rhs {
                Int(rhs) => *lhs -= rhs,
                _ => panic!("Unsupported operation"),
            },
            Str(_) => panic!("Unsupported operation"),
            Flt(DecimalOrInf::Decimal(lhs_f)) => match rhs {
                Int(x) => {
                    *self = Flt(DecimalOrInf::Decimal(Decimal::new(
                        lhs_f.clone().reverse() - x as f64,
                    )));
                }
                Flt(DecimalOrInf::Decimal(rhs_f)) => {
                    *self = Flt(DecimalOrInf::Decimal(Decimal::new(
                        lhs_f.clone().reverse() - rhs_f.clone().reverse(),
                    )))
                }
                _ => panic!("Unsupported operation"),
            },
            _ => panic!("Unsupported operation"),
        }
    }
}

impl ops::Add<Constant> for Constant {
    type Output = Constant;

    fn add(self, rhs: Constant) -> Self::Output {
        match self {
            Int(lhs) => {
                if let Int(rhs) = rhs {
                    Int(lhs + rhs)
                } else {
                    panic!("Unsupported operation")
                }
            }
            Str(_lhs) => panic!("Unsupported operation"),
            Flt(DecimalOrInf::Decimal(lhs)) => match rhs {
                Int(rhs) => Flt(DecimalOrInf::Decimal(Decimal::new(
                    lhs.reverse() + rhs as f64,
                ))),
                Flt(DecimalOrInf::Decimal(rhs)) => Flt(DecimalOrInf::Decimal(Decimal::new(
                    lhs.reverse() + rhs.reverse(),
                ))),
                _ => panic!("Unsupported operation"),
            },
            _ => panic!("Unsupported operation"),
        }
    }
}

impl ops::Sub<Constant> for Constant {
    type Output = Constant;

    fn sub(self, rhs: Constant) -> Self::Output {
        match self {
            Int(lhs) => match rhs {
                Int(rhs) => Int(lhs - rhs),
                Flt(DecimalOrInf::Decimal(rhs)) => Flt(DecimalOrInf::Decimal(Decimal::new(
                    lhs as f64 - rhs.reverse(),
                ))),
                _ => panic!("Unsupported operation"),
            },
            Flt(DecimalOrInf::Decimal(lhs)) => match rhs {
                Int(rhs) => Flt(DecimalOrInf::Decimal(Decimal::new(
                    lhs.reverse() - rhs as f64,
                ))),
                Flt(DecimalOrInf::Decimal(rhs)) => Flt(DecimalOrInf::Decimal(Decimal::new(
                    lhs.reverse() - rhs.reverse(),
                ))),
                _ => panic!("Unsupported operation"),
            },
            _ => panic!("Unsupported operation"),
        }
    }
}

impl ops::Div<Constant> for Constant {
    type Output = Constant;

    fn div(self, rhs: Constant) -> Self::Output {
        match self {
            Int(lhs) => match rhs {
                Int(rhs) => Flt(DecimalOrInf::Decimal(Decimal::new(lhs as f64 / rhs as f64))),
                Flt(DecimalOrInf::Decimal(rhs)) => Flt(DecimalOrInf::Decimal(Decimal::new(
                    lhs as f64 / rhs.reverse(),
                ))),
                _ => panic!("Unsupported operation"),
            },
            Flt(DecimalOrInf::Decimal(lhs)) => match rhs {
                Int(rhs) => Flt(DecimalOrInf::Decimal(Decimal::new(
                    lhs.reverse() / rhs as f64,
                ))),
                Flt(DecimalOrInf::Decimal(rhs)) => Flt(DecimalOrInf::Decimal(Decimal::new(
                    lhs.reverse() / rhs.reverse(),
                ))),
                _ => panic!("Unsupported operation"),
            },
            _ => panic!("Unsupported operation"),
        }
    }
}

#[derive(Hash, Eq, Clone, PartialEq, Ord, PartialOrd, Serialize, Deserialize)]
pub enum DecimalOrInf {
    Decimal(Decimal),
    MinusInf,
    PlusInf,
}

impl fmt::Debug for DecimalOrInf {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            DecimalOrInf::Decimal(n) => write!(f, "{:?}", n.clone().reverse()),
            DecimalOrInf::MinusInf => write!(f, "-inf"),
            DecimalOrInf::PlusInf => write!(f, "inf"),
        }
    }
}

#[derive(Hash, Eq, Clone, PartialEq, Ord, PartialOrd, Serialize, Deserialize)]
pub struct Decimal {
    pub mantissa: u64,
    pub exponent: i16,
    pub sign: i8,
}

impl Decimal {
    pub fn new(val: f64) -> Decimal {
        let (mantissa, exponent, sign) = integer_decode(val);
        Decimal {
            mantissa,
            exponent,
            sign,
        }
    }
    pub fn reverse(self) -> f64 {
        let Decimal {
            mantissa,
            exponent,
            sign,
        } = self;
        integer_encode(mantissa, exponent, sign)
    }

    pub fn to_number(self) -> f64 {
        let Decimal {
            mantissa: m0,
            exponent: e0,
            sign: s0,
        } = self;
        integer_encode(m0, e0, s0)
    }
}

impl fmt::Debug for Decimal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let n = self.clone().reverse();
        write!(f, "{}", n)
    }
}

pub fn integer_decode(val: f64) -> (u64, i16, i8) {
    let bits: u64 = val.to_bits();
    let sign: i8 = if bits >> 63 == 0 { 1 } else { -1 };
    let mut exponent: i16 = ((bits >> 52) & 0x7ff) as i16;
    let mantissa = if exponent == 0 {
        (bits & 0xfffffffffffff) << 1
    } else {
        (bits & 0xfffffffffffff) | 0x10000000000000
    };

    exponent -= 1023 + 52;
    (mantissa, exponent, sign)
}

pub fn integer_encode(mantissa: u64, exponent: i16, sign: i8) -> f64 {
    let mantissa_f = mantissa as f64;
    let exponent_f = exponent as f64;
    let sign_f = sign as f64;
    return sign_f * mantissa_f * (2f64).powf(exponent_f);
}

#[derive(Hash, Eq, Copy, Clone, Debug, PartialEq, Ord, PartialOrd, Serialize, Deserialize)]
pub enum AggFunc {
    Sum,
    Avg,
    Cnt,
    Max,
    Min,
    Med,
}

#[derive(Hash, Eq, Clone, Debug, PartialEq, Ord, PartialOrd, Serialize, Deserialize)]
pub enum Arg {
    Cst(Constant),
    Var(String),
}

pub fn is_var(f: &Arg) -> bool {
    if let Arg::Var(_) = f {
        true
    } else {
        false
    }
}

impl fmt::Display for Constant {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "{}",
            match self {
                Int(i) => i.to_string(),
                Str(s) => format!("'{}'", s.to_string()).to_string(),
                Flt(d) => format!("{:?}", d),
            }
        )
    }
}

impl fmt::Display for Arg {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "{}",
            match self {
                Arg::Cst(i) => match i {
                    Int(i) => i.to_string(),
                    Str(s) => format!("'{}'", s.to_string()),
                    Flt(d) => format!("{:?}", d),
                },
                Arg::Var(v) => format!("{}", v),
            }
        )
    }
}

impl fmt::Display for Formula {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let mut str = String::new();

        match self.clone() {
            Not(f) => {
                str.push('~');
                str.push_str(&(*f).to_string())
            }
            CstFact(name, args) => {
                str.push_str(&name);

                if !args.is_empty() {
                    let mut tmp = String::new();
                    for i in 0..(args.len() - 1) {
                        tmp.push_str(&args[i].to_string());
                        tmp.push(',');
                    }
                    tmp.push_str(&args[args.len() - 1].to_string());

                    str.push_str(&bracket_string(tmp));
                } else {
                    str.push_str("()");
                }
            }
            Fact(name, args) => {
                str.push_str(&name);

                if !args.is_empty() {
                    let mut tmp = String::new();
                    for i in 0..(args.len() - 1) {
                        tmp.push_str(&args[i].to_string());
                        tmp.push(',');
                    }
                    tmp.push_str(&args[args.len() - 1].to_string());

                    str.push_str(&bracket_string(tmp));
                } else {
                    str.push_str("()");
                }
            }
            Once(lhs, time) => {
                let mut tmp = String::new();
                tmp.push_str(&"<O>");
                tmp.push_str(&"[");
                tmp.push_str(&*time.start.to_string());
                tmp.push_str(&", ");
                tmp.push_str(&*time.end.to_string());
                tmp.push_str(&"]");
                tmp.push_str(&(*lhs).to_string());
                str.push_str(&bracket_string(tmp))
            }
            Eventually(lhs, time) => {
                let mut tmp = String::new();
                tmp.push_str(&"<E>");
                tmp.push_str(&"[");
                tmp.push_str(&*time.start.to_string());
                tmp.push_str(&", ");
                tmp.push_str(&*time.end.to_string());
                tmp.push_str(&"]");
                tmp.push_str(&(*lhs).to_string());
                str.push_str(&bracket_string(tmp))
            }
            Since(lhs, rhs, time) => {
                let mut tmp = String::new();
                tmp.push_str(&(*lhs).to_string());
                tmp.push_str(&"<S>");
                tmp.push_str(&(rhs).to_string());
                tmp.push_str(&"[");
                tmp.push_str(&*time.start.to_string());
                tmp.push_str(&", ");
                tmp.push_str(&*time.end.to_string());
                tmp.push_str(&"]");
                str.push_str(&bracket_string(tmp))
            }
            Until(lhs, rhs, time) => {
                let mut tmp = String::new();
                tmp.push_str(&(*lhs).to_string());
                tmp.push_str(&"<U>");
                tmp.push_str(&(rhs).to_string());
                tmp.push_str(&"[");
                tmp.push_str(&*time.start.to_string());
                tmp.push_str(&", ");
                tmp.push_str(&*time.end.to_string());
                tmp.push_str(&"]");
                str.push_str(&bracket_string(tmp))
            }
            NegSince(lhs, rhs, time) => {
                let mut tmp = String::new();
                tmp.push_str(&(*lhs).to_string());
                tmp.push_str(&"<Neg_S>");
                tmp.push_str(&(rhs).to_string());
                tmp.push_str(&"[");
                tmp.push_str(&*time.start.to_string());
                tmp.push_str(&", ");
                tmp.push_str(&*time.end.to_string());
                tmp.push_str(&"]");
                str.push_str(&bracket_string(tmp))
            }
            NegUntil(lhs, rhs, time) => {
                let mut tmp = String::new();
                tmp.push_str(&(*lhs).to_string());
                tmp.push_str(&"<Neg_U>");
                tmp.push_str(&(rhs).to_string());
                tmp.push_str(&"[");
                tmp.push_str(&*time.start.to_string());
                tmp.push_str(&", ");
                tmp.push_str(&*time.end.to_string());
                tmp.push_str(&"]");
                str.push_str(&bracket_string(tmp))
            }
            LetSimple(name, args, alpha, beta) => {
                let mut tmp: String = String::new();
                tmp.push_str(&name);
                for i in 0..(args.len() - 1) {
                    tmp.push_str(&args[i].to_string());
                    tmp.push(',');
                }
                tmp.push_str(&(*alpha).to_string());
                tmp.push_str(&(*beta).to_string());
                str.push_str(&bracket_string(tmp))
            }
            LetPast(name, args, alpha, beta) => {
                let mut tmp: String = String::new();
                tmp.push_str(&name);
                for i in 0..(args.len() - 1) {
                    tmp.push_str(&args[i].to_string());
                    tmp.push(',');
                }
                tmp.push_str(&(*alpha).to_string());
                tmp.push_str(&(*beta).to_string());
                str.push_str(&bracket_string(tmp))
            }
            Equals(var, val, bin_op) => {
                str.push_str(&format!("{} {bin_op} {}", var.to_string(), val.to_string()));
            }
            Conj(f1, f2) => {
                let mut tmp = String::new();
                tmp.push_str(&(*f1).to_string());
                tmp.push_str(&"&&");
                tmp.push_str(&(f2).to_string());
                str.push_str(&bracket_string(tmp));
            }
            Disj(f1, f2) => {
                let mut tmp = String::new();
                tmp.push_str(&(*f1).to_string());
                tmp.push_str(&"||");
                tmp.push_str(&(f2).to_string());
                str.push_str(&bracket_string(tmp));
            }
            AntiConj(f1, f2) => {
                str.push_str(&Conj(Box::new(*f1), Box::new(Not(Box::new(*f2)))).to_string());
            }
            Exists(v, f) => {
                str.push('E');

                for i in 0..v.len() {
                    str.push_str(&v[i]);
                    str.push(".".parse().unwrap());
                }

                str.push('.');
                str.push_str(&(*f).to_string());
            }
            True => {
                str.push_str("true");
            }
            False => {
                str.push_str("false");
            }
            VALUE => {
                str.push_str("value");
            }
            Next(lhs, time) => {
                let mut tmp = String::new();
                tmp.push_str(&"next");
                tmp.push_str(&"[");
                tmp.push_str(&*time.start.to_string());
                tmp.push_str(&", ");
                tmp.push_str(&*time.end.to_string());
                tmp.push_str(&"]");
                tmp.push_str(&(*lhs).to_string());
                str.push_str(&bracket_string(tmp))
            }
            Prev(lhs, time) => {
                let mut tmp = String::new();
                tmp.push_str(&"prev");
                tmp.push_str(&"[");
                tmp.push_str(&*time.start.to_string());
                tmp.push_str(&", ");
                tmp.push_str(&*time.end.to_string());
                tmp.push_str(&"]");
                tmp.push_str(&(*lhs).to_string());
                str.push_str(&bracket_string(tmp))
            }
            Aggregation(_a, _b, _c, _d, _e) => {
                str.push_str("Aggr todo");
            }
            FormulaError(message) => println!("{}", message),
        }

        write!(f, "{}", str)
    }
}

fn bracket_string(s: String) -> String {
    format!("({})", s)
}

pub fn free_variables_expr(expr: Expr) -> BTreeSet<Arg> {
    match expr.clone() {
        Expr::Fact(_, args) => args.into_iter().filter(|x| is_var(x)).collect(),
        Expr::Not(sub) => free_variables_expr(*sub),

        Expr::Antijoin(lhs, rhs) | Expr::Join(lhs, rhs) | Expr::UnionJoin(lhs, rhs) => {
            let mut l = free_variables_expr(*lhs);
            let mut r = free_variables_expr(*rhs);
            l.append(&mut r);
            l
        }

        Expr::Since(lhs, rhs, _)
        | Expr::Until(lhs, rhs, _)
        | Expr::NegSince(lhs, rhs, _)
        | Expr::NegUntil(lhs, rhs, _) => {
            let mut l = free_variables_expr(*lhs);
            let mut r = free_variables_expr(*rhs);
            l.append(&mut r);
            l
        }

        Expr::Next(lhs, _) | Expr::Prev(lhs, _) | Expr::Once(lhs, _) | Expr::Eventually(lhs, _) => {
            free_variables_expr(*lhs)
        }

        Expr::ExtendVal(name, _, _) => {
            let mut l = BTreeSet::new();
            l.insert(Arg::Var(name));
            l
        }

        Expr::LetSimple(_, args, lhs, rhs) | Expr::LetPast(_, args, lhs, rhs) => {
            let mut b: BTreeSet<Arg> = args.into_iter().filter(|x| is_var(x)).collect();
            let mut l = free_variables_expr(*lhs);
            let mut r = free_variables_expr(*rhs);
            l.append(&mut r);
            l.append(&mut b);
            l
        }

        Expr::Project(v, lhs) => {
            let mut l = free_variables_expr(*lhs);
            for v_ in v {
                l.remove(&Arg::Var(v_));
            }
            l
        }

        _ => BTreeSet::new(),
    }
}

pub fn free_variables(f: Formula) -> BTreeSet<Arg> {
    match f.clone() {
        Not(f) => free_variables(*f),
        Fact(_name, args) => args.into_iter().filter(|x| is_var(x)).collect(),
        Next(lhs, _time) | Prev(lhs, _time) => {
            let l = free_variables(*lhs);
            return l;
        }
        Once(lhs, _time) | Eventually(lhs, _time) => {
            let l = free_variables(*lhs);
            return l;
        }
        Since(lhs, rhs, _time)
        | Until(lhs, rhs, _time)
        | NegSince(lhs, rhs, _time)
        | NegUntil(lhs, rhs, _time) => {
            let mut l = free_variables(*lhs);
            let mut r = free_variables(*rhs);
            l.append(&mut r);
            return l;
        }
        Conj(lhs, rhs) | Disj(lhs, rhs) | AntiConj(lhs, rhs) => {
            let mut l = free_variables(*lhs);
            let mut r = free_variables(*rhs);
            l.append(&mut r);
            return l;
        }
        CstFact(var, _) => {
            let mut l = BTreeSet::new();
            l.insert(Arg::Var(var));
            return l;
        }
        Equals(_, val, _) => {
            let mut l = BTreeSet::new();
            l.insert(*val);
            return l;
        }
        Exists(v, f) => {
            let mut l = free_variables(*f);
            for v_ in v {
                l.remove(&Arg::Var(v_));
            }
            return l;
        }
        LetSimple(_, args, lhs, rhs) | LetPast(_, args, lhs, rhs) => {
            let mut b: BTreeSet<Arg> = args.into_iter().filter(|x| is_var(x)).collect();
            let mut l = free_variables(*lhs);
            let mut r = free_variables(*rhs);
            l.append(&mut r);
            l.append(&mut b);
            l
        }
        _ => BTreeSet::new(),
    }
}

pub fn merge_variables(lhs: Vec<Arg>, rhs: Vec<Arg>) -> Vec<Arg> {
    let mut result = lhs.clone();
    let mut lhs_string = HashSet::with_capacity(lhs.len());
    for l in lhs {
        if let Arg::Var(s) = l {
            lhs_string.insert(s.clone());
        }
    }
    for r in rhs {
        if let Arg::Var(s) = r.clone() {
            if !lhs_string.contains(&s.clone()) {
                result.push(r.clone());
            }
        }
    }
    result
}

pub fn merge_variables_string(lhs: Vec<String>, rhs: Vec<String>) -> Vec<String> {
    let mut result = lhs.clone();
    for r in rhs {
        if !lhs.contains(&r.clone()) {
            result.push(r.clone());
        }
    }
    result
}

pub fn free_variables_original_order(f: Formula) -> Vec<Arg> {
    match f.clone() {
        Not(f) => free_variables_original_order(*f),
        Fact(_name, args) => args.clone(),
        Next(lhs, _time) | Prev(lhs, _time) => free_variables_original_order(*lhs),
        Once(lhs, _time) | Eventually(lhs, _time) => free_variables_original_order(*lhs),
        Since(_lhs, rhs, _time)
        | Until(_lhs, rhs, _time)
        | NegSince(_lhs, rhs, _time)
        | NegUntil(_lhs, rhs, _time) => free_variables_original_order(*rhs),
        Conj(lhs, rhs) | Disj(lhs, rhs) | AntiConj(lhs, rhs) => merge_variables(
            free_variables_original_order(*lhs),
            free_variables_original_order(*rhs),
        ),
        CstFact(var, _) | Equals(var, _, _) => vec![Arg::Var(var)],
        Exists(v, f) => {
            let mut l = free_variables_original_order(*f);

            let mut v_arg = Vec::new();
            for v_ in v {
                v_arg.push(Arg::Var(v_))
            }

            let _ = l.iter_mut().filter(|elem| {
                let b = v_arg.contains(elem);
                b
            });
            return l;
        }
        _ => Vec::new(),
    }
}

// ====================== FORMULA BUILDERS ========================

pub fn build_true() -> Formula {
    True
}

pub fn build_false() -> Formula {
    False
}

pub fn build_value() -> Formula {
    VALUE
}

pub fn build_fact_args(name: &str, args: Vec<Arg>) -> Formula {
    Fact(name.to_string(), args)
}

pub fn build_agg(
    result_var: &str,
    agg_func: AggFunc,
    term: &str,
    group_by: Vec<&str>,
    f: Formula,
) -> Formula {
    let group_by: Vec<String> = group_by.iter().map(|&g| g.into()).collect();
    Aggregation(
        result_var.to_string(),
        agg_func,
        term.to_string(),
        group_by,
        Box::new(f),
    )
}

pub fn build_fact_const(name: &str, args: Vec<Constant>) -> Formula {
    CstFact(name.to_string(), args)
}

pub fn build_fact(name: &str, vs: Vec<&str>) -> Formula {
    let mut vec = Vec::new();
    for v in vs {
        vec.push(if let Ok(i) = v.parse::<i64>() {
            Arg::Cst(Int(i))
        } else if v.contains("'") {
            Arg::Cst(Str(v[1..v.len() - 1].to_string()))
        } else {
            Arg::Var(v.to_string())
        });
    }
    Fact(name.into(), vec)
}

pub fn build_fact_int(name: &str, vs: Vec<i64>) -> Formula {
    Fact(
        name.into(),
        vs.into_iter()
            .map(|v| Arg::Cst(Int(v)))
            .collect::<Vec<Arg>>(),
    )
}

pub fn build_not(f: Formula) -> Formula {
    match f.clone() {
        Not(subf) => *subf,
        _ => Not(Box::new(f)),
    }
}

pub fn build_equals(var: &str, val: Arg, bin_op: &str) -> Formula {
    Equals(var.to_string(), Box::new(val), bin_op.to_string())
}

pub fn build_conj(lhs: Formula, rhs: Formula) -> Formula {
    match (lhs.clone(), rhs.clone()) {
        (Not(_), Not(_)) => FormulaError(format!("{}: {}", CONJ_NEG_ERROR, lhs.to_string())),
        (Not(lhs), rhs) | (rhs, Not(lhs)) => build_anticonj(rhs, *lhs),
        _ => Conj(Box::new(lhs), Box::new(rhs)),
    }
}

pub fn build_anticonj(lhs: Formula, rhs: Formula) -> Formula {
    AntiConj(Box::new(lhs), Box::new(rhs))
}

pub fn build_disj(lhs: Formula, rhs: Formula) -> Formula {
    Disj(Box::new(lhs), Box::new(rhs))
}

pub fn build_implication(lhs: Formula, rhs: Formula) -> Formula {
    build_not(build_conj(build_not(lhs), rhs))
}

pub fn build_iff(lhs: Formula, rhs: Formula) -> Formula {
    build_conj(
        build_implication(lhs.clone(), rhs.clone()),
        build_implication(rhs, lhs),
    )
}

pub fn build_exists(var: Vec<&str>, expr: Formula) -> Formula {
    Exists(
        var.into_iter().map(|x| x.to_string()).collect(),
        Box::new(expr),
    )
}

pub fn build_forall(var: Vec<&str>, f: Formula) -> Formula {
    build_not(build_exists(var, build_not(f)))
}

pub fn build_since(lhs: Formula, rhs: Formula, interval: TimeInterval) -> Formula {
    Since(Box::new(lhs), Box::new(rhs), interval)
}

pub fn build_neg_since(lhs: Formula, rhs: Formula, interval: TimeInterval) -> Formula {
    NegSince(Box::new(lhs), Box::new(rhs), interval)
}

pub fn build_until(lhs: Formula, rhs: Formula, interval: TimeInterval) -> Formula {
    Until(Box::new(lhs), Box::new(rhs), interval)
}

pub fn build_neg_until(lhs: Formula, rhs: Formula, interval: TimeInterval) -> Formula {
    NegUntil(Box::new(lhs), Box::new(rhs), interval)
}

pub fn build_let_simple(name: &str, args: Vec<Arg>, alpha: Formula, beta: Formula) -> Formula {
    LetSimple(name.to_string(), args, Box::new(alpha), Box::new(beta))
}

pub fn build_let_past(name: &str, args: Vec<Arg>, alpha: Formula, beta: Formula) -> Formula {
    LetPast(name.to_string(), args, Box::new(alpha), Box::new(beta))
}

pub fn build_once(rhs: Formula, interval: TimeInterval) -> Formula {
    Once(Box::new(rhs), interval)
}

pub fn build_eventually(rhs: Formula, interval: TimeInterval) -> Formula {
    Eventually(Box::new(rhs), interval)
}

pub fn build_historically(rhs: Formula, interval: TimeInterval) -> Formula {
    build_not(build_once(build_not(rhs), interval))
}

pub fn build_always(rhs: Formula, interval: TimeInterval) -> Formula {
    build_not(build_eventually(build_not(rhs), interval))
}

pub fn build_next(rhs: Formula, interval: TimeInterval) -> Formula {
    Next(Box::new(rhs), interval)
}

pub fn build_prev(rhs: Formula, interval: TimeInterval) -> Formula {
    Prev(Box::new(rhs), interval)
}

#[cfg(test)]
mod tests {
    use crate::parse_formula;
    use crate::parser::formula_syntax_tree::{free_variables_original_order, merge_variables, Arg};

    #[test]
    fn test_merge_variables() {
        let lhs = vec![Arg::Var("y".to_string()), Arg::Var("x".to_string())];
        let rhs = vec![Arg::Var("x".to_string()), Arg::Var("y".to_string())];
        assert_eq!(
            vec![Arg::Var("y".to_string()), Arg::Var("x".to_string())],
            merge_variables(lhs, rhs)
        );
    }

    #[test]
    fn test_merge_variables_1() {
        let lhs = vec![Arg::Var("y".to_string()), Arg::Var("x".to_string())];
        let rhs = vec![
            Arg::Var("z".to_string()),
            Arg::Var("y".to_string()),
            Arg::Var("x".to_string()),
        ];
        assert_eq!(
            vec![
                Arg::Var("y".to_string()),
                Arg::Var("x".to_string()),
                Arg::Var("z".to_string())
            ],
            merge_variables(lhs, rhs)
        );
    }

    #[test]
    fn test_original_order() {
        let formula = parse_formula(&"P() SINCE[0,1] (x2 = 0)");
        let res = free_variables_original_order(formula);
        assert_eq!(vec![Arg::Var("x2".to_string())], res)
    }

    #[test]
    fn test_original_order1() {
        let formula = parse_formula(&"P() SINCE[0,1] (P2(x1) AND (x2 = 0))");
        let res = free_variables_original_order(formula);
        assert_eq!(
            vec![Arg::Var("x1".to_string()), Arg::Var("x2".to_string())],
            res
        )
    }

    #[test]
    fn test_original_order2() {
        let formula = parse_formula(&"P() SINCE[0,1] (A(x,u,i) AND B(x,i,u,n,m))");
        let res = free_variables_original_order(formula);
        assert_eq!(
            vec![
                Arg::Var("x".to_string()),
                Arg::Var("u".to_string()),
                Arg::Var("i".to_string()),
                Arg::Var("n".to_string()),
                Arg::Var("m".to_string())
            ],
            res
        )
    }
}
