use crate::DataRepresentation::trace_representation::{Arguments, Valuation};

#[derive(Copy, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum TS {
    FINITE(usize),
    INFINITY,
}

#[derive(Copy, Clone, PartialEq, Eq, Hash, PartialOrd, Ord. Debug)]
pub struct TimeInterval {
    pub start: TS,
    pub end: TS,
}

#[derive(Hash, Eq, Copy, Clone, Debug, PartialEq, Ord, PartialOrd)]
pub enum AggFunc { Sum, Avg, Cnt, Max, Min, Med, }


#[derive(Debug, PartialEq, Eq, Clone, Ord, PartialOrd, Hash)]
pub enum Expr {
    FULL,
    EMPTY,
    Fact(String, Vec<Arguments>),

    Not(Box<Expr>),
    Join(Box<Expr>, Box<Expr>),
    UnionJoin(Box<Expr>, Box<Expr>),
    Equals(String, Box<Arguments>, String),

    Since(Box<Expr>, Box<Expr>, TimeInterval),
    Until(Box<Expr>, Box<Expr>, TimeInterval),
    Once(Box<Expr>, TimeInterval),
    Eventually(Box<Expr>, TimeInterval),
    Next(Box<Expr>, TimeInterval),
    Prev(Box<Expr>, TimeInterval),

    Aggregation(String, AggFunc, String, Vec<String>, Box<Expr>),
    Let(String, Valuation, Box<Expr>, Box<Expr>),

    VarEquals(String, Arguments, String),
    Project(Vec<String>, Box<Expr>),
    ExtendVar(String, String, Box<Expr>),
    ExtendVal(String, Arguments, Box<Expr>),
    Filter(String, Arguments, Box<Expr>, String),
}