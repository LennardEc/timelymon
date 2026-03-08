use crate::DataRepresentation::policy_representation::OperatorArity::{Binary, Bottom, Unary};
use crate::DataRepresentation::trace_representation::{Arguments, Valuation};

#[derive(Copy, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Debug)]
pub enum TS {
    FINITE(usize),
    INFINITY,
}

#[derive(Copy, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Debug)]
pub struct TimeInterval {
    pub start: TS,
    pub end: TS,
}

impl TimeInterval {
    pub fn new(start: TS, end: TS) -> TimeInterval {
        TimeInterval { start, end }
    }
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

    Since(Box<Expr>, Box<Expr>, TimeInterval),
    Until(Box<Expr>, Box<Expr>, TimeInterval),
    Once(Box<Expr>, TimeInterval),
    Eventually(Box<Expr>, TimeInterval),
    Next(Box<Expr>, TimeInterval),
    Prev(Box<Expr>, TimeInterval),

    Aggregation(String, AggFunc, String, Vec<String>, Box<Expr>),
    Let(String, Valuation, Box<Expr>, Box<Expr>),

    Project(Vec<String>, Box<Expr>),
    ExtendVar(String, String, Box<Expr>),
    ExtendVal(String, Arguments, Box<Expr>),
    Filter(String, Arguments, Box<Expr>, String),
}

enum OperatorArityPeek { Bottom, Unary, Binary }
enum OperatorArity { Bottom(Expr), Unary(Expr), Binary(Expr, Expr) }

impl Expr {
    fn peek(self) -> OperatorArityPeek {
        match self {
            Expr::FULL | Expr::EMPTY | Expr::Fact(_, _) => OperatorArityPeek::Bottom,

            Expr::Not(_) | Expr::Once(_, _) | Expr::Eventually(_, _) |
            Expr::Next(_, _) | Expr::Prev(_, _) | Expr::Project(_, _) |
            Expr::ExtendVar(_, _, _) |Expr::ExtendVal(_, _, _) |
            Expr::Filter(_, _, _, _) => OperatorArityPeek::Unary,

            Expr::Aggregation(_, _, _, _, _) | Expr::Join(_, _) | Expr::UnionJoin(_, _) |
            Expr::Since(_, _, _) |Expr::Until(_, _, _) | Expr::Let(_, _, _, _) => OperatorArityPeek::Binary,
        }
    }
}

enum SubFormulaChoice { No, Left, Right }
impl SubFormulaChoice {
    fn invert(self) -> SubFormulaChoice {
        match self {
            SubFormulaChoice::No => SubFormulaChoice::No,
            SubFormulaChoice::Left => SubFormulaChoice::Right,
            SubFormulaChoice::Right => SubFormulaChoice::Left
        }
    }
}

pub struct Policy {
    expression: Expr,
    history: Vec<Expr>,
}

pub trait PolicyMutations {
    fn reduce(&mut self) -> OperatorArity;
    fn undo(&mut self);
}

impl PolicyMutations for Policy {
    fn reduce(&mut self) -> OperatorArity {
        // 1. adjust interval if temporal else no-op
        self.expression = normalize_interval(self.expression.clone());
        // 2. strip if unary, split if binary
        match self.expression.clone().peek() {
            OperatorArityPeek::Bottom => Bottom(self.expression.clone()),
            OperatorArityPeek::Unary => {
                self.history.push(self.expression.clone());
                Unary(strip(self.expression.clone()))
            }
            OperatorArityPeek::Binary => {
                self.history.push(self.expression.clone());
                let (lhs, rhs) = split(self.expression.clone());
                Binary(lhs, rhs)
            }
        }
    }

    fn undo(&mut self) {
        if let Some(prev) = self.history.pop() { self.expression = prev; }
    }
}

fn strip(expr: Expr) -> Expr {
    match expr {
        Expr::Not(lhs) | Expr::Aggregation(_, _, _, _, lhs) |
        Expr::Project(_, lhs) | Expr::ExtendVar(_, _, lhs) |
        Expr::Once(lhs, _) | Expr::Eventually(lhs, _) |
        Expr::Next(lhs, _) | Expr::Prev(lhs, _) |
        Expr::ExtendVal(_, _, lhs) | Expr::Filter(_, _, lhs, _) => *lhs,
        _ => unreachable!()
    }
}

fn split(expr: Expr) -> (Expr, Expr) {
    match expr {
        Expr::Join(lhs, rhs) |
        Expr::UnionJoin(lhs, rhs) |
        Expr::Since(lhs, rhs, _) |
        Expr::Until(lhs,rhs, _) => (*lhs, *rhs),
        _ => unreachable!()
    }
}

fn normalize_interval(expr: Expr) -> Expr {
    fn _normalize(interval: TimeInterval) -> TimeInterval {
        TimeInterval { start: TS::FINITE(0), end: interval.end}
    }

    match expr {
        Expr::Once(lhs, interval) => Expr::Once(lhs, _normalize(interval)),
        Expr::Eventually(lhs, interval) => Expr::Eventually(lhs, _normalize(interval)),
        Expr::Since(lhs, rhs, interval) => Expr::Since(lhs, rhs, _normalize(interval)),
        Expr::Until(lhs,rhs, interval) => Expr::Until(lhs, rhs, _normalize(interval)),
        Expr::Next(lhs, interval) => Expr::Next(lhs, _normalize(interval)),
        Expr::Prev(lhs, interval) => Expr::Prev(lhs, _normalize(interval)),
        _ => expr
    }
}