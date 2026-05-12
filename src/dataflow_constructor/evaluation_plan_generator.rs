use std::collections::HashSet;
use std::fmt;

use crate::parser::formula_syntax_tree::Formula::*;
use crate::parser::formula_syntax_tree::*;
use crate::timeunits::*;

use crate::dataflow_constructor::evaluation_plan_generator::Expr::*;
use crate::operators::aggregation::aggregation::get_group_by_indices;
use crate::operators::merged_operators::merged_relational_operators::shared_types::OperatorTyp;
use crate::operators::merged_operators::shared_types::MergedTemporalOperator;
use crate::operators::non_temporal_shared_functions::{get_wanted_indices, split_keys};

#[derive(Debug, PartialEq, Eq, Clone, Ord, PartialOrd, Hash)]
pub enum Expr {
    FULL,
    EMPTY,
    Fact(String, Vec<Arg>),

    Not(Box<Expr>),
    Join(Box<Expr>, Box<Expr>),
    UnionJoin(Box<Expr>, Box<Expr>),
    Equals(String, Box<Arg>, String),
    // Since and Until
    Since(Box<Expr>, Box<Expr>, TimeInterval),
    Until(Box<Expr>, Box<Expr>, TimeInterval),
    NegSince(Box<Expr>, Box<Expr>, TimeInterval),
    NegUntil(Box<Expr>, Box<Expr>, TimeInterval),
    Once(Box<Expr>, TimeInterval),
    Eventually(Box<Expr>, TimeInterval),
    MultiTemporal(Vec<(MergedTemporalOperator, TimeInterval)>, Box<Expr>),
    TemporalConnectiveJoin(OperatorTyp, OperatorTyp, Box<Expr>, Box<Expr>),
    TemporalConnectiveUnion(OperatorTyp, OperatorTyp, Box<Expr>, Box<Expr>),
    TemporalConnectiveAntiJoin(OperatorTyp, OperatorTyp, Box<Expr>, Box<Expr>),

    Aggregation(String, AggFunc, String, Vec<String>, Box<Expr>),
    OnceAgg(
        String,
        AggFunc,
        String,
        Vec<String>,
        Box<Expr>,
        TimeInterval,
    ),
    EventuallyAgg(
        String,
        AggFunc,
        String,
        Vec<String>,
        Box<Expr>,
        TimeInterval,
    ),
    SinceAgg(
        String,
        AggFunc,
        String,
        Vec<String>,
        Box<Expr>,
        Box<Expr>,
        TimeInterval,
    ),
    UntilAgg(
        String,
        AggFunc,
        String,
        Vec<String>,
        Box<Expr>,
        Box<Expr>,
        TimeInterval,
    ),

    LetSimple(String, Vec<Arg>, Box<Expr>, Box<Expr>),
    LetPast(String, Vec<Arg>, Box<Expr>, Box<Expr>),

    Next(Box<Expr>, TimeInterval),
    Prev(Box<Expr>, TimeInterval),

    VarEquals(String, Arg, String),
    Project(Vec<String>, Box<Expr>),
    ExtendVar(String, String, Box<Expr>),
    ExtendVal(String, Constant, Box<Expr>),
    Filter(String, Arg, Box<Expr>, String),
    NegFilter(String, Arg, Box<Expr>),
    Antijoin(Box<Expr>, Box<Expr>),
    Error(String),
}

impl Expr {
    pub fn is_fact(&self) -> bool {
        if let Expr::Fact(_, _) = self {
            true
        } else {
            false
        }
    }
    pub fn get_fact(&self) -> (String, Vec<Arg>) {
        if let Expr::Fact(name, args) = self {
            (name.clone(), args.clone())
        } else {
            panic!("Only call on fact")
        }
    }
}

fn build_nested_multi_temporal(
    v: &mut Vec<Vec<(MergedTemporalOperator, TimeInterval)>>,
    rest_expr: Expr,
) -> Box<Expr> {
    build_nested_multi_temporal_inner(v, rest_expr)
}

fn build_nested_multi_temporal_inner(
    vs: &mut Vec<Vec<(MergedTemporalOperator, TimeInterval)>>,
    rest_expr: Expr,
) -> Box<Expr> {
    if vs.is_empty() {
        Box::new(rest_expr)
    } else {
        Box::new(MultiTemporal(
            vs.remove(0),
            build_nested_multi_temporal_inner(vs, rest_expr),
        ))
    }
}

fn find_multi_temporal_depth(expr: Expr, count: usize) -> usize {
    match expr {
        Expr::Once(lhs, _) | Expr::Next(lhs, _) | Expr::Prev(lhs, _) | Expr::Eventually(lhs, _) => {
            find_multi_temporal_depth(*lhs, count + 1)
        }
        _ => count,
    }
}

fn default_expr(expr: Expr) -> (MergedTemporalOperator, TimeInterval) {
    match expr {
        Expr::Once(_, i) => (MergedTemporalOperator::Once, i),
        Expr::Next(_, i) => (MergedTemporalOperator::Next, i),
        Expr::Prev(_, i) => (MergedTemporalOperator::Prev, i),
        Expr::Eventually(_, i) => (MergedTemporalOperator::Eventually, i),
        _ => panic!("Expected (Once, Eventually, Next, Prev) found {:?}", expr),
    }
}

fn take_next_temporal(expr: Expr) -> ((MergedTemporalOperator, TimeInterval), Expr) {
    match expr.clone() {
        Expr::Once(beta, _)
        | Expr::Next(beta, _)
        | Expr::Prev(beta, _)
        | Expr::Eventually(beta, _) => (default_expr(expr), *beta),
        _ => panic!("Expected (Once, Eventually, Next, Prev) found {:?}", expr),
    }
}

pub fn multi_temporal(expr: Expr, min_depth: usize, max_depth: usize) -> Expr {
    multi_temporal_inner(expr, min_depth, max_depth)
}

fn multi_temporal_inner(expr: Expr, min_depth: usize, max_depth: usize) -> Expr {
    match expr.clone() {
        Expr::Equals(_, _, _) | FULL | EMPTY | VarEquals(_, _, _) | Expr::Fact(_, _) => expr,
        Expr::Not(lhs) => Expr::Not(Box::new(multi_temporal_inner(*lhs, min_depth, max_depth))),

        Join(lhs, rhs) => Join(
            Box::new(multi_temporal_inner(*lhs, min_depth, max_depth)),
            Box::new(multi_temporal_inner(*rhs, min_depth, max_depth)),
        ),
        UnionJoin(lhs, rhs) => UnionJoin(
            Box::new(multi_temporal_inner(*lhs, min_depth, max_depth)),
            Box::new(multi_temporal_inner(*rhs, min_depth, max_depth)),
        ),
        Antijoin(lhs, rhs) => Antijoin(
            Box::new(multi_temporal_inner(*lhs, min_depth, max_depth)),
            Box::new(multi_temporal_inner(*rhs, min_depth, max_depth)),
        ),

        Expr::Since(lhs, rhs, i) => Expr::Since(
            Box::new(multi_temporal_inner(*lhs, min_depth, max_depth)),
            Box::new(multi_temporal_inner(*rhs, min_depth, max_depth)),
            i,
        ),
        Expr::Until(lhs, rhs, i) => Expr::Until(
            Box::new(multi_temporal_inner(*lhs, min_depth, max_depth)),
            Box::new(multi_temporal_inner(*rhs, min_depth, max_depth)),
            i,
        ),
        Expr::NegSince(lhs, rhs, i) => Expr::NegSince(
            Box::new(multi_temporal_inner(*lhs, min_depth, max_depth)),
            Box::new(multi_temporal_inner(*rhs, min_depth, max_depth)),
            i,
        ),
        Expr::NegUntil(lhs, rhs, i) => Expr::NegUntil(
            Box::new(multi_temporal_inner(*lhs, min_depth, max_depth)),
            Box::new(multi_temporal_inner(*rhs, min_depth, max_depth)),
            i,
        ),

        TemporalConnectiveJoin(x, y, lhs, rhs) => TemporalConnectiveJoin(
            x,
            y,
            Box::new(multi_temporal_inner(*lhs, min_depth, max_depth)),
            Box::new(multi_temporal_inner(*rhs, min_depth, max_depth)),
        ),

        TemporalConnectiveUnion(x, y, lhs, rhs) => TemporalConnectiveUnion(
            x,
            y,
            Box::new(multi_temporal_inner(*lhs, min_depth, max_depth)),
            Box::new(multi_temporal_inner(*rhs, min_depth, max_depth)),
        ),

        TemporalConnectiveAntiJoin(x, y, lhs, rhs) => TemporalConnectiveAntiJoin(
            x,
            y,
            Box::new(multi_temporal_inner(*lhs, min_depth, max_depth)),
            Box::new(multi_temporal_inner(*rhs, min_depth, max_depth)),
        ),

        Expr::Next(beta, _)
        | Expr::Prev(beta, _)
        | Expr::Eventually(beta, _)
        | Expr::Once(beta, _) => {
            let depth = find_multi_temporal_depth(*beta.clone(), 0usize);

            if depth >= min_depth && depth <= max_depth {
                let mut v = Vec::new();
                v.push(default_expr(expr));
                let (x, mut y) = take_next_temporal(*beta);
                v.push(x);
                for _ in 2..depth {
                    let (x, new_y) = take_next_temporal(y);
                    y = new_y;
                    v.push(x);
                }
                // build multi and call y
                MultiTemporal(v, Box::new(multi_temporal_inner(y, min_depth, max_depth)))
            } else if depth >= min_depth {
                let full_chunks = depth / max_depth;
                let mut vs = Vec::new();

                let mut v = Vec::new();
                v.push(default_expr(expr));
                let (x, mut y) = take_next_temporal(*beta);
                v.push(x);
                for _ in 2..max_depth {
                    let (x, new_y) = take_next_temporal(y);
                    y = new_y;
                    v.push(x);
                }
                vs.push(v);

                let mut opt_y = None;
                for _ in 0..full_chunks {
                    let mut v = Vec::new();
                    let (x, mut y) = take_next_temporal(y.clone());
                    v.push(x);
                    for _ in 1..max_depth {
                        let (x, new_y) = take_next_temporal(y);
                        y = new_y;
                        v.push(x);
                    }
                    vs.push(v);
                    opt_y = Some(y.clone());
                }

                if let Some(y) = opt_y {
                    *build_nested_multi_temporal(&mut vs, y)
                } else {
                    *build_nested_multi_temporal(&mut vs, y)
                }
            } else {
                match expr {
                    Expr::Once(lhs, i) => Expr::Once(
                        Box::new(multi_temporal_inner(*lhs, min_depth, max_depth)),
                        i,
                    ),
                    Expr::Next(lhs, i) => Expr::Next(
                        Box::new(multi_temporal_inner(*lhs, min_depth, max_depth)),
                        i,
                    ),
                    Expr::Prev(lhs, i) => Expr::Prev(
                        Box::new(multi_temporal_inner(*lhs, min_depth, max_depth)),
                        i,
                    ),
                    Expr::Eventually(lhs, i) => Expr::Eventually(
                        Box::new(multi_temporal_inner(*lhs, min_depth, max_depth)),
                        i,
                    ),
                    _ => panic!("Expected (Once, Eventually, Next, Prev) found {:?}", expr),
                }
            }
        }

        Expr::LetSimple(a, b, c, d) => Expr::LetSimple(
            a,
            b,
            Box::new(multi_temporal_inner(*c, min_depth, max_depth)),
            Box::new(multi_temporal_inner(*d, min_depth, max_depth)),
        ),
        Expr::LetPast(a, b, c, beta) => Expr::LetPast(
            a,
            b,
            c,
            Box::new(multi_temporal_inner(*beta, min_depth, max_depth)),
        ),

        Project(a, b) => Project(a, Box::new(multi_temporal_inner(*b, min_depth, max_depth))),

        ExtendVar(a, b, v) => ExtendVar(
            a,
            b,
            Box::new(multi_temporal_inner(*v, min_depth, max_depth)),
        ),
        ExtendVal(a, b, v) => ExtendVal(
            a,
            b,
            Box::new(multi_temporal_inner(*v, min_depth, max_depth)),
        ),

        Filter(a, b, c, d) => Filter(
            a,
            b,
            Box::new(multi_temporal_inner(*c, min_depth, max_depth)),
            d,
        ),
        NegFilter(a, b, c) => NegFilter(
            a,
            b,
            Box::new(multi_temporal_inner(*c, min_depth, max_depth)),
        ),

        MultiTemporal(_, _) | Error(_) => {
            panic!("Error")
        }
        Expr::Aggregation(result_var, agg_f, term_var, group_by, f) => Expr::Aggregation(
            result_var,
            agg_f,
            term_var,
            group_by,
            Box::new(multi_temporal_inner(*f, min_depth, max_depth)),
        ),

        EventuallyAgg(result_var, agg_f, term_var, group_by, lhs, interval) => EventuallyAgg(
            result_var,
            agg_f,
            term_var,
            group_by,
            Box::new(multi_temporal_inner(*lhs, min_depth, max_depth)),
            interval,
        ),
        OnceAgg(result_var, agg_f, term_var, group_by, lhs, interval) => OnceAgg(
            result_var,
            agg_f,
            term_var,
            group_by,
            Box::new(multi_temporal_inner(*lhs, min_depth, max_depth)),
            interval,
        ),
        SinceAgg(result_var, agg_f, term_var, group_by, lhs, rhs, interval) => SinceAgg(
            result_var,
            agg_f,
            term_var,
            group_by,
            Box::new(multi_temporal_inner(*lhs, min_depth, max_depth)),
            Box::new(multi_temporal_inner(*rhs, min_depth, max_depth)),
            interval,
        ),
        UntilAgg(result_var, agg_f, term_var, group_by, lhs, rhs, interval) => UntilAgg(
            result_var,
            agg_f,
            term_var,
            group_by,
            Box::new(multi_temporal_inner(*lhs, min_depth, max_depth)),
            Box::new(multi_temporal_inner(*rhs, min_depth, max_depth)),
            interval,
        ),
    }
}

#[allow(unused)]
enum RecSafety {
    U,
    P,
    NF,
    A,
}

#[allow(unused)]
impl RecSafety {
    fn combine(lhs: RecSafety, rhs: RecSafety) -> RecSafety {
        match (lhs, rhs) {
            (RecSafety::U, _) | (_, RecSafety::U) => RecSafety::U,
            (RecSafety::A, _) | (_, RecSafety::A) => RecSafety::A,
            (RecSafety::P, _) | (_, RecSafety::P) => RecSafety::P,
            (RecSafety::NF, RecSafety::NF) => RecSafety::NF,
        }
    }

    fn least_upper_bound(lhs: RecSafety, rhs: RecSafety) -> RecSafety {
        match (lhs, rhs) {
            (RecSafety::A, _) | (_, RecSafety::A) => RecSafety::A,
            (RecSafety::NF, _) | (_, RecSafety::NF) => RecSafety::NF,
            (RecSafety::P, _) | (_, RecSafety::P) => RecSafety::P,
            (RecSafety::U, RecSafety::U) => RecSafety::U,
        }
    }
}

#[allow(unused)]
fn slp(name: String, arity: usize, expr: Expr) -> RecSafety {
    match expr {
        Expr::Fact(f_n, f_args) => {
            if f_n == name && arity == f_args.len() {
                RecSafety::NF
            } else {
                RecSafety::U
            }
        }
        Project(_, sub_expr) | Expr::Not(sub_expr) => slp(name, arity, *sub_expr),
        Antijoin(lhs, rhs) | UnionJoin(lhs, rhs) | Join(lhs, rhs) => {
            RecSafety::least_upper_bound(slp(name.clone(), arity, *lhs), slp(name, arity, *rhs))
        }
        Expr::NegSince(lhs, rhs, interval) | Expr::Since(lhs, rhs, interval) => {
            RecSafety::least_upper_bound(
                slp(name.clone(), arity, *lhs),
                RecSafety::combine(
                    slp(name, arity, *rhs),
                    if interval.get_start() == 0 {
                        RecSafety::NF
                    } else {
                        RecSafety::P
                    },
                ),
            )
        }
        Expr::NegUntil(lhs, rhs, _) | Expr::Until(lhs, rhs, _) => RecSafety::combine(
            RecSafety::A,
            RecSafety::least_upper_bound(slp(name.clone(), arity, *lhs), slp(name, arity, *rhs)),
        ),
        Expr::Once(lhs, interval) => RecSafety::least_upper_bound(
            if interval.get_start() == 0 {
                RecSafety::NF
            } else {
                RecSafety::P
            },
            slp(name, arity, *lhs),
        ),
        Expr::Eventually(lhs, _) => RecSafety::combine(RecSafety::A, slp(name, arity, *lhs)),
        Expr::LetSimple(pred, args, lhs, rhs) => RecSafety::least_upper_bound(
            RecSafety::combine(
                slp(name.clone(), arity, *lhs),
                slp(name.clone(), arity, *rhs.clone()),
            ),
            if pred == name && arity == args.len() {
                RecSafety::U
            } else {
                slp(name, arity, *rhs)
            },
        ),
        Expr::LetPast(pred, args, lhs, rhs) => RecSafety::least_upper_bound(
            if pred == name && arity == args.len() {
                RecSafety::U
            } else {
                RecSafety::combine(
                    slp(name.clone(), arity, *rhs.clone()),
                    slp(name.clone(), arity, *lhs),
                )
            },
            slp(name, arity, *rhs),
        ),
        Expr::Next(lhs, _) => RecSafety::combine(RecSafety::A, slp(name, arity, *lhs)),
        Expr::Prev(lhs, _) => RecSafety::combine(RecSafety::P, slp(name, arity, *lhs)),
        VarEquals(_, _, _)
        | ExtendVar(_, _, _)
        | ExtendVal(_, _, _)
        | Filter(_, _, _, _)
        | NegFilter(_, _, _)
        | Expr::Equals(_, _, _) => RecSafety::U,
        // aggregation => slp(name, arity, *lhs)
        _ => {
            panic!("safe let past (slp) hits default case")
        }
    }
}

// assume: all not's are already in the Operator AntiJoin, NegSince/Unitl, NegFilter
//         join was already seperated into filter, extend, etc
//         functions are optimized, no true or false might be in let tbc todo
#[allow(unused)]
fn monitorable(expr: Expr) -> bool {
    match expr {
        // if lhs intersect rhs = {} it is carthesian product or ()
        Join(lhs, rhs) => monitorable(*lhs) && monitorable(*rhs),
        UnionJoin(lhs, rhs) => {
            let lhs_fv = free_variables_expr(*lhs.clone());
            let rhs_fv = free_variables_expr(*rhs.clone());
            let x = lhs_fv == rhs_fv;
            x && monitorable(*lhs) && monitorable(*rhs)
        }
        Antijoin(lhs, rhs) => {
            let lhs_fv = free_variables_expr(*lhs.clone());
            let rhs_fv = free_variables_expr(*rhs.clone());
            let is_subset_eq = rhs_fv.is_subset(&mut lhs_fv.clone()) || rhs_fv == lhs_fv;
            is_subset_eq && monitorable(*lhs) && monitorable(*rhs)
        }

        Expr::LetSimple(_, _args, lhs, rhs) | Expr::LetPast(_, _args, lhs, rhs) => {
            let lhs_fv = free_variables_expr(*lhs.clone());
            let rhs_fv = free_variables_expr(*rhs.clone());
            let is_subset_eq = rhs_fv.is_subset(&mut lhs_fv.clone()) || rhs_fv == lhs_fv;
            is_subset_eq && monitorable(*lhs) && monitorable(*rhs)
        }

        Expr::NegSince(lhs, rhs, _)
        | Expr::NegUntil(lhs, rhs, _)
        | Expr::Since(lhs, rhs, _)
        | Expr::Until(lhs, rhs, _) => {
            let lhs_fv = free_variables_expr(*lhs.clone());
            let rhs_fv = free_variables_expr(*rhs.clone());
            let is_sub = lhs_fv.is_subset(&mut rhs_fv.clone());
            is_sub && monitorable(*lhs) && monitorable(*rhs)
        }

        Expr::Once(sub, _) | Expr::Eventually(sub, _) | Expr::Next(sub, _) | Expr::Prev(sub, _) => {
            monitorable(*sub)
        }

        Project(_, sub) => monitorable(*sub),
        Expr::Equals(_, _, _)
        | Expr::Fact(_, _)
        | VarEquals(_, _, _)
        | ExtendVar(_, _, _)
        | ExtendVal(_, _, _)
        | Filter(_, _, _, _)
        | NegFilter(_, _, _) => true,

        //Expr::Not(sub) => monitorable(*sub),
        _ => false,
    }
}

#[allow(unused)]
fn check_let_past(_expr: Expr) -> bool {
    false
}

impl fmt::Display for Expr {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let mut s = String::new();

        match self.clone() {
            FULL => s.push_str(&"FULL"),
            EMPTY => s.push_str(&"EMPTY"),
            UnionJoin(lhs, rhs) => {
                s.push_str(&format!(
                    "UnionJoin({}, {})",
                    lhs.to_string(),
                    rhs.to_string()
                ));
            }
            VarEquals(var, x, bin_op) => {
                s.push_str(&format!("VarEquals({var} {bin_op} {})", x.to_string()));
            }
            Join(lhs, rhs) => {
                s.push_str(&format!("Join({}, {})", lhs, rhs));
            }
            Expr::Next(lhs, _) => {
                s.push_str(&format!("Next({})", lhs));
            }
            Expr::Prev(lhs, _) => {
                s.push_str(&format!("Prev({})", lhs));
            }
            Expr::Once(lhs, _) => {
                s.push_str(&format!("Once({})", lhs));
            }
            Expr::Eventually(lhs, _) => {
                s.push_str(&format!("Until({})", lhs));
            }
            Expr::Since(lhs, rhs, _) => {
                s.push_str(&format!("Since({}, {})", lhs, rhs));
            }
            Expr::Until(lhs, rhs, _) => {
                s.push_str(&format!("Until({}, {})", lhs, rhs));
            }
            Expr::NegSince(lhs, rhs, _) => {
                s.push_str(&format!("NegSince({}, {})", lhs, rhs));
            }
            Expr::NegUntil(lhs, rhs, _) => {
                s.push_str(&format!("NegUntil({}, {})", lhs, rhs));
            }
            ExtendVar(var1, var2, expr) => {
                s.push_str(&format!("Extend column {} with {} in {}", var1, var2, expr));
            }
            Project(var, expr) => {
                s.push_str(&format!("Cut column {:?} from {}", var, expr));
            }
            Antijoin(lhs, rhs) => {
                s.push_str(&format!(
                    "Antijoin({}, {})",
                    lhs.to_string(),
                    rhs.to_string()
                ));
            }
            Filter(var, val, expr, _) => {
                s.push_str(&format!(
                    "Filter all {} != {} from {}",
                    var,
                    val,
                    expr.to_string()
                ));
            }
            NegFilter(var, val, expr) => {
                s.push_str(&format!(
                    "Filter all {} == {} from {}",
                    var,
                    val,
                    expr.to_string()
                ));
            }
            Error(message) => s.push_str(&message),
            _ => {}
        }
        write!(f, "{}", s)
    }
}

pub fn format_record_args(rec: Vec<Arg>) -> String {
    let str_arg = rec
        .into_iter()
        .map(|arg| match arg {
            Arg::Cst(x) => x.to_string(),
            Arg::Var(v) => v.to_string(),
        })
        .collect::<Vec<String>>()
        .join(",");
    format!("{}", str_arg)
}

pub fn print_expression_as_mfotl(plan: Expr) -> String {
    match plan {
        FULL => "TRUE".to_string(),
        EMPTY => "FALSE".to_string(),

        Expr::Fact(name, v) => format!("{name}({})", format_record_args(v)),
        Expr::Not(sub) => format!("(NOT {})", print_expression_as_mfotl(*sub)),
        Join(lhs, rhs) => format!(
            "({} AND {})",
            print_expression_as_mfotl(*lhs),
            print_expression_as_mfotl(*rhs)
        ),
        UnionJoin(lhs, rhs) => format!(
            "({} OR {})",
            print_expression_as_mfotl(*lhs),
            print_expression_as_mfotl(*rhs)
        ),
        Antijoin(lhs, rhs) => format!(
            "({} AND (NOT {}))",
            print_expression_as_mfotl(*lhs),
            print_expression_as_mfotl(*rhs)
        ),
        Expr::Since(lhs, rhs, interval) => format!(
            "({} SINCE {:?} {})",
            print_expression_as_mfotl(*lhs),
            interval,
            print_expression_as_mfotl(*rhs)
        ),
        Expr::Until(lhs, rhs, interval) => format!(
            "({} UNTIL {:?} {})",
            print_expression_as_mfotl(*lhs),
            interval,
            print_expression_as_mfotl(*rhs)
        ),
        Expr::NegSince(lhs, rhs, interval) => format!(
            "((NOT {}) SINCE {:?} {})",
            print_expression_as_mfotl(*lhs),
            interval,
            print_expression_as_mfotl(*rhs)
        ),
        Expr::NegUntil(lhs, rhs, interval) => format!(
            "((NOT {}) UNTIL {:?} {})",
            print_expression_as_mfotl(*lhs),
            interval,
            print_expression_as_mfotl(*rhs)
        ),
        Expr::Once(lhs, interval) => {
            format!("(ONCE {:?} {})", interval, print_expression_as_mfotl(*lhs))
        }
        Expr::Eventually(lhs, interval) => format!(
            "(EVENTUALLY {:?} {})",
            interval,
            print_expression_as_mfotl(*lhs)
        ),
        Expr::Next(lhs, interval) => {
            format!("(NEXT {:?} {})", interval, print_expression_as_mfotl(*lhs))
        }
        Expr::Prev(lhs, interval) => format!(
            "(PREVIOUS {:?} {})",
            interval,
            print_expression_as_mfotl(*lhs)
        ),
        Expr::Equals(var, val, bin_op) => format!("({var} {bin_op} {val})"),

        Expr::Aggregation(result_var, agg, term, group_by, lhs) => format!(
            "({result_var} <- {agg:?} {term}; {} ({}))",
            group_by.join(","),
            print_expression_as_mfotl(*lhs)
        ),
        OnceAgg(result_var, agg, term, group_by, lhs, interval) => format!(
            "({result_var} <- {agg:?} {term}; {} (ONCE {interval:?} {}))",
            group_by.join(","),
            print_expression_as_mfotl(*lhs)
        ),
        EventuallyAgg(result_var, agg, term, group_by, lhs, interval) => format!(
            "({result_var} <- {agg:?} {term}; {} (EVENTUALLY {interval:?} {}))",
            group_by.join(","),
            print_expression_as_mfotl(*lhs)
        ),
        SinceAgg(result_var, agg, term, group_by, lhs, rhs, interval) => format!(
            "({result_var} <- {agg:?} {term}; {} ({} SINCE {:?} {}))",
            group_by.join(","),
            print_expression_as_mfotl(*lhs),
            interval,
            print_expression_as_mfotl(*rhs)
        ),
        UntilAgg(result_var, agg, term, group_by, lhs, rhs, interval) => format!(
            "({result_var} <- {agg:?} {term}; {} ({} UNTIL {:?} {}))",
            group_by.join(","),
            print_expression_as_mfotl(*lhs),
            interval,
            print_expression_as_mfotl(*rhs)
        ),

        Expr::LetSimple(name, args, lhs, rhs) => format!(
            "(LET {name}({}) = {} IN {})",
            format_record_args(args),
            print_expression_as_mfotl(*lhs),
            print_expression_as_mfotl(*rhs)
        ),
        Expr::LetPast(name, args, lhs, rhs) => format!(
            "(LETPAST {name}({}) = {} IN {})",
            format_record_args(args),
            print_expression_as_mfotl(*lhs),
            print_expression_as_mfotl(*rhs)
        ),

        VarEquals(var, arg, bin_op) => format!("({var} {bin_op} {arg})"),
        Project(project, lhs) => format!(
            "(EXISTS {}. {})",
            project.join(","),
            print_expression_as_mfotl(*lhs)
        ),

        ExtendVar(var, var1, lhs) => {
            format!("({} AND ({var} = {var1}))", print_expression_as_mfotl(*lhs))
        }
        ExtendVal(var, cst, lhs) => {
            format!("({} AND ({var} = {cst}))", print_expression_as_mfotl(*lhs))
        }

        Filter(var, val, lhs, bin_op) => format!(
            "({} AND ({var} {bin_op} {val}))",
            print_expression_as_mfotl(*lhs)
        ),
        NegFilter(var, val, lhs) => {
            format!("({} AND ({var} != {val}))", print_expression_as_mfotl(*lhs))
        }

        /*MultiTemporal(_, _) => {}
        TemporalConnectiveJoin(_, _, _, _) => {}
        TemporalConnectiveUnion(_, _, _, _) => {}
        TemporalConnectiveAntiJoin(_, _, _, _) => {}
        Error(_) => {}*/
        _ => {
            panic!("Not a valid expression {plan}");
        }
    }
}

pub fn optimize_evaluation_plan(plan: Expr) -> Expr {
    fn optimize_cases(plan: Expr) -> Expr {
        match plan.clone() {
            FULL
            | EMPTY
            | Expr::Fact(_, _)
            | VarEquals(_, _, _)
            | ExtendVar(_, _, _)
            | ExtendVal(_, _, _)
            | Expr::Aggregation(_, _, _, _, _)
            | SinceAgg(_, _, _, _, _, _, _)
            | UntilAgg(_, _, _, _, _, _, _)
            | Filter(_, _, _, _)
            | NegFilter(_, _, _)
            | Expr::LetPast(_, _, _, _)
            | OnceAgg(_, _, _, _, _, _)
            | EventuallyAgg(_, _, _, _, _, _)
            | Expr::Equals(_, _, _) => plan,

            /*Expr::LetPast(pred, args, lhs, rhs) => {
                if !contains_fact(pred.clone(), args.clone(), *rhs.clone()) { optimize_cases(*rhs) } else {
                    Expr::LetPast(pred.clone(), args.clone(),
                                  Box::new(optimize_cases(*lhs)),
                                  Box::new(optimize_cases(*rhs)))
                }
            }*/
            Expr::LetSimple(pred, args, lhs, rhs) => {
                if !contains_fact(pred.clone(), args.clone(), *rhs.clone()) {
                    optimize_cases(*rhs)
                } else {
                    Expr::LetSimple(
                        pred.clone(),
                        args.clone(),
                        Box::new(optimize_cases(*lhs)),
                        Box::new(optimize_cases(*rhs)),
                    )
                }
            }
            Expr::Next(lhs, interval) => match optimize_cases(*lhs) {
                EMPTY => EMPTY,
                lhs => Expr::Next(Box::new(lhs), interval),
            },
            Expr::Prev(lhs, interval) => match optimize_cases(*lhs) {
                EMPTY => EMPTY,
                lhs => Expr::Prev(Box::new(lhs), interval),
            },
            Project(vals, rhs) => match optimize_cases(*rhs) {
                FULL => FULL,
                EMPTY => EMPTY,
                rhs => Project(vals, Box::new(rhs)),
            },
            Expr::Once(lhs, interval) => match optimize_cases(*lhs) {
                EMPTY => EMPTY,
                lhs => Expr::Once(Box::new(lhs), interval),
            },
            Expr::Eventually(lhs, interval) => match optimize_cases(*lhs) {
                EMPTY => EMPTY,
                lhs => Expr::Eventually(Box::new(lhs), interval),
            },
            UnionJoin(lhs, rhs) => {
                match (optimize_cases(*lhs), optimize_cases(*rhs)) {
                    (FULL, _) | (_, FULL) => FULL,
                    (EMPTY, EMPTY) => EMPTY,
                    (expr, EMPTY) | (EMPTY, expr) => expr,

                    /*(Expr::Once(lhs, lhs_t), Expr::Once(rhs,rhs_t)) =>
                                            TemporalConnectiveUnion(OperatorTyp::PastOp(lhs_t), OperatorTyp::PastOp(rhs_t), lhs, rhs),
                                        (Expr::Eventually(lhs,lhs_t), Expr::Once(rhs,rhs_t)) =>
                                            TemporalConnectiveUnion(OperatorTyp::FutureOp(lhs_t), OperatorTyp::PastOp(rhs_t), lhs, rhs),
                                        (Expr::Once(lhs,lhs_t), Expr::Eventually(rhs,rhs_t)) =>
                                            TemporalConnectiveUnion(OperatorTyp::PastOp(lhs_t), OperatorTyp::FutureOp(rhs_t), lhs, rhs),
                                        (Expr::Eventually(lhs,lhs_t), Expr::Eventually(rhs,rhs_t)) =>
                                            TemporalConnectiveUnion(OperatorTyp::FutureOp(lhs_t), OperatorTyp::FutureOp(rhs_t), lhs, rhs),
                    */
                                        /*(lhs, Expr::Once(rhs, rhs_t)) => TemporalConnectiveUnion(OperatorTyp::BaseOp, OperatorTyp::PastOp(rhs_t), Box::new(lhs), rhs),
                                        (lhs, Expr::Eventually(rhs, rhs_t)) => TemporalConnectiveUnion(OperatorTyp::BaseOp, OperatorTyp::FutureOp(rhs_t), Box::new(lhs), rhs),
                                        (Expr::Once(lhs, lhs_t), rhs) => TemporalConnectiveUnion(OperatorTyp::PastOp(lhs_t), OperatorTyp::BaseOp, lhs, Box::new(rhs)),
                                        (Expr::Eventually(lhs, lhs_t), rhs) => TemporalConnectiveUnion(OperatorTyp::FutureOp(lhs_t), OperatorTyp::BaseOp, lhs, Box::new(rhs)),*/
                    (lhs, rhs) => {
                        if lhs == rhs {
                            lhs
                        } else {
                            UnionJoin(Box::new(lhs), Box::new(rhs))
                        }
                    }
                }
            }
            Join(lhs, rhs) => {
                match (optimize_cases(*lhs), optimize_cases(*rhs)) {
                    (EMPTY, _) | (_, EMPTY) => EMPTY,
                    (FULL, FULL) => FULL,
                    (FULL, expr) | (expr, FULL) => expr,

                    /*(Expr::Once(lhs, lhs_t), Expr::Once(rhs,rhs_t)) =>
                                            TemporalConnectiveJoin(OperatorTyp::PastOp(lhs_t), OperatorTyp::PastOp(rhs_t), lhs, rhs),
                                        (Expr::Eventually(lhs,lhs_t), Expr::Once(rhs,rhs_t)) =>
                                            TemporalConnectiveJoin(OperatorTyp::FutureOp(lhs_t), OperatorTyp::PastOp(rhs_t), lhs, rhs),
                                        (Expr::Once(lhs,lhs_t), Expr::Eventually(rhs,rhs_t)) =>
                                            TemporalConnectiveJoin(OperatorTyp::PastOp(lhs_t), OperatorTyp::FutureOp(rhs_t), lhs, rhs),
                                        (Expr::Eventually(lhs,lhs_t), Expr::Eventually(rhs,rhs_t)) =>
                                            TemporalConnectiveJoin(OperatorTyp::FutureOp(lhs_t), OperatorTyp::FutureOp(rhs_t), lhs, rhs),

                                        (lhs, Expr::Once(rhs, rhs_t)) => TemporalConnectiveJoin(OperatorTyp::BaseOp, OperatorTyp::PastOp(rhs_t), Box::new(lhs), rhs),
                                        (lhs, Expr::Eventually(rhs, rhs_t)) => TemporalConnectiveJoin(OperatorTyp::BaseOp, OperatorTyp::FutureOp(rhs_t), Box::new(lhs), rhs),
                                        (Expr::Once(lhs, lhs_t), rhs) => TemporalConnectiveJoin(OperatorTyp::PastOp(lhs_t), OperatorTyp::BaseOp, lhs, Box::new(rhs)),
                                        (Expr::Eventually(lhs, lhs_t), rhs) => TemporalConnectiveJoin(OperatorTyp::FutureOp(lhs_t), OperatorTyp::BaseOp, lhs, Box::new(rhs)),
                    */
                    (lhs, rhs) => {
                        if lhs == rhs {
                            return lhs;
                        }
                        Join(Box::new(lhs), Box::new(rhs))
                    }
                }
            }
            Antijoin(lhs, rhs) => {
                match (optimize_cases(*lhs), optimize_cases(*rhs)) {
                    (FULL, FULL) | (EMPTY, FULL) | (EMPTY, EMPTY) => EMPTY,
                    (FULL, EMPTY) => FULL,
                    (lhs, EMPTY) => lhs,
                    (EMPTY, _) => EMPTY,
                    (_, FULL) => EMPTY,
                    /*
                                        (Expr::Once(lhs, lhs_t), Expr::Once(rhs,rhs_t)) =>
                                            TemporalConnectiveAntiJoin(OperatorTyp::PastOp(lhs_t), OperatorTyp::PastOp(rhs_t), lhs, rhs),
                                        (Expr::Eventually(lhs,lhs_t), Expr::Once(rhs,rhs_t)) =>
                                            TemporalConnectiveAntiJoin(OperatorTyp::FutureOp(lhs_t), OperatorTyp::PastOp(rhs_t), lhs, rhs),
                                        (Expr::Once(lhs,lhs_t), Expr::Eventually(rhs,rhs_t)) =>
                                            TemporalConnectiveAntiJoin(OperatorTyp::PastOp(lhs_t), OperatorTyp::FutureOp(rhs_t), lhs, rhs),
                                        (Expr::Eventually(lhs,lhs_t), Expr::Eventually(rhs,rhs_t)) =>
                                            TemporalConnectiveAntiJoin(OperatorTyp::FutureOp(lhs_t), OperatorTyp::FutureOp(rhs_t), lhs, rhs),
                    */
                                        /*(lhs, Expr::Once(rhs, rhs_t)) => TemporalConnectiveAntiJoin(OperatorTyp::BaseOp, OperatorTyp::PastOp(rhs_t), Box::new(lhs), rhs),
                                        (lhs, Expr::Eventually(rhs, rhs_t)) => TemporalConnectiveAntiJoin(OperatorTyp::BaseOp, OperatorTyp::FutureOp(rhs_t), Box::new(lhs), rhs),
                                        (Expr::Once(lhs, lhs_t), rhs) => TemporalConnectiveAntiJoin(OperatorTyp::PastOp(lhs_t), OperatorTyp::BaseOp, lhs, Box::new(rhs)),
                                        (Expr::Eventually(lhs, lhs_t), rhs) => TemporalConnectiveAntiJoin(OperatorTyp::FutureOp(lhs_t), OperatorTyp::BaseOp, lhs, Box::new(rhs)),*/
                    (lhs, rhs) => Antijoin(Box::new(lhs), Box::new(rhs)),
                }
            }
            Expr::Since(lhs, rhs, interval) => match (optimize_cases(*lhs), optimize_cases(*rhs)) {
                (_, EMPTY) => EMPTY,
                (EMPTY, rhs) => {
                    if interval.get_start() == 0 {
                        rhs
                    } else {
                        EMPTY
                    }
                }
                (FULL, rhs) => Expr::Once(Box::new(rhs), interval),
                (lhs, rhs) => Expr::Since(Box::new(lhs), Box::new(rhs), interval),
            },
            Expr::Until(lhs, rhs, interval) => match (optimize_cases(*lhs), optimize_cases(*rhs)) {
                (_, EMPTY) => EMPTY,
                (EMPTY, rhs) => {
                    if interval.get_start() == 0 {
                        rhs
                    } else {
                        EMPTY
                    }
                }
                (FULL, rhs) => Expr::Eventually(Box::new(rhs), interval),
                (lhs, rhs) => Expr::Until(Box::new(lhs), Box::new(rhs), interval),
            },
            Expr::NegSince(lhs, rhs, interval) => {
                match (optimize_cases(*lhs), optimize_cases(*rhs)) {
                    (EMPTY, EMPTY) | (FULL, EMPTY) => EMPTY,
                    (FULL, rhs) => {
                        if interval.get_start() == 0 {
                            rhs
                        } else {
                            EMPTY
                        }
                    }
                    (lhs, rhs) => Expr::NegSince(Box::new(lhs), Box::new(rhs), interval),
                }
            }
            Expr::NegUntil(lhs, rhs, interval) => {
                match (optimize_cases(*lhs), optimize_cases(*rhs)) {
                    (EMPTY, EMPTY) | (FULL, EMPTY) => EMPTY,
                    (FULL, rhs) => {
                        if interval.get_start() == 0 {
                            rhs
                        } else {
                            EMPTY
                        }
                    }
                    (lhs, rhs) => Expr::NegUntil(Box::new(lhs), Box::new(rhs), interval),
                }
            }
            _ => {
                println!("Plan {:?}", plan);
                Error("Unhandled Case in optimize cases".to_string())
            }
        }
    }

    optimize_cases(plan)
}

fn contains_fact(fact_name: String, args: Vec<Arg>, expr: Expr) -> bool {
    fn contains_fact_inner(fact: Expr, expr: Expr) -> bool {
        match expr {
            Expr::Equals(_, _, _) | VarEquals(_, _, _) | FULL | EMPTY => false,
            Expr::Fact(sub_name, sub_args) => {
                if let Expr::Fact(name, args) = fact {
                    sub_name == name && sub_args.len() == args.len()
                } else {
                    false
                }
            }

            Expr::Not(sub) => contains_fact_inner(fact, *sub),

            Join(lhs, rhs)
            | UnionJoin(lhs, rhs)
            | Antijoin(lhs, rhs)
            | Expr::Since(lhs, rhs, _)
            | Expr::Until(lhs, rhs, _)
            | Expr::NegSince(lhs, rhs, _)
            | Expr::NegUntil(lhs, rhs, _) => {
                contains_fact_inner(fact.clone(), *lhs) || contains_fact_inner(fact, *rhs)
            }

            Expr::Next(lhs, _)
            | Expr::Prev(lhs, _)
            | Expr::Once(lhs, _)
            | Expr::Eventually(lhs, _) => contains_fact_inner(fact, *lhs),

            Expr::LetSimple(pred_name, pred_args, lhs, rhs)
            | Expr::LetPast(pred_name, pred_args, lhs, rhs) => {
                let is_pred = if let Expr::Fact(name, args) = fact.clone() {
                    pred_name == name && pred_args.len() == args.len()
                } else {
                    false
                };
                is_pred
                    || contains_fact_inner(fact.clone(), *lhs)
                    || contains_fact_inner(fact.clone(), *rhs)
            }

            MultiTemporal(_, lhs) => contains_fact_inner(fact.clone(), *lhs),
            TemporalConnectiveUnion(_, _, lhs, rhs)
            | TemporalConnectiveAntiJoin(_, _, lhs, rhs)
            | TemporalConnectiveJoin(_, _, lhs, rhs) => {
                contains_fact_inner(fact.clone(), *lhs) || contains_fact_inner(fact.clone(), *rhs)
            }

            Project(_, rhs)
            | ExtendVar(_, _, rhs)
            | ExtendVal(_, _, rhs)
            | Filter(_, _, rhs, _)
            | NegFilter(_, _, rhs) => contains_fact_inner(fact, *rhs),

            Expr::Aggregation(_, _, _, _, lhs) => contains_fact_inner(fact, *lhs),

            EventuallyAgg(_, _, _, _, lhs, _) | OnceAgg(_, _, _, _, lhs, _) => {
                contains_fact_inner(fact, *lhs)
            }
            SinceAgg(_, _, _, _, lhs, rhs, _) | UntilAgg(_, _, _, _, lhs, rhs, _) => {
                contains_fact_inner(fact.clone(), *lhs) || contains_fact_inner(fact.clone(), *rhs)
            }

            Error(_) => false,
        }
    }

    let fact = Expr::Fact(fact_name, args);
    contains_fact_inner(fact, expr)
}

//fn build_var_equals(var: String, lhs: Arg, bin_op: String) -> Expr { VarEquals(var, lhs, bin_op) }

fn build_union(lhs: Expr, rhs: Expr) -> Expr {
    UnionJoin(Box::new(lhs), Box::new(rhs))
}

fn build_join(lhs: Expr, rhs: Expr) -> Expr {
    Join(Box::new(lhs), Box::new(rhs))
}
fn build_neg_projection(var: Vec<String>, expr: Expr) -> Expr {
    Project(var, Box::new(expr))
}

fn build_antijoin(lhs: Expr, rhs: Expr) -> Expr {
    Antijoin(Box::new(lhs), Box::new(rhs))
}

fn build_since(lhs: Expr, rhs: Expr, interval: TimeInterval) -> Expr {
    Expr::Since(Box::new(lhs), Box::new(rhs), interval)
}

fn build_neg_since(lhs: Expr, rhs: Expr, interval: TimeInterval) -> Expr {
    Expr::NegSince(Box::new(lhs), Box::new(rhs), interval)
}

fn build_next(lhs: Expr, interval: TimeInterval) -> Expr {
    Expr::Next(Box::new(lhs), interval)
}

fn build_prev(lhs: Expr, interval: TimeInterval) -> Expr {
    Expr::Prev(Box::new(lhs), interval)
}

fn build_until(lhs: Expr, rhs: Expr, interval: TimeInterval) -> Expr {
    Expr::Until(Box::new(lhs), Box::new(rhs), interval)
}

fn build_neg_until(lhs: Expr, rhs: Expr, interval: TimeInterval) -> Expr {
    Expr::NegUntil(Box::new(lhs), Box::new(rhs), interval)
}

fn build_once(lhs: Expr, interval: TimeInterval) -> Expr {
    match lhs.clone() {
        EMPTY => EMPTY,
        _ => Expr::Once(Box::new(lhs), interval),
    }
}

fn build_eventually(lhs: Expr, interval: TimeInterval) -> Expr {
    match lhs.clone() {
        EMPTY => EMPTY,
        _ => Expr::Eventually(Box::new(lhs), interval),
    }
}

fn build_let_simple(name: String, args: Vec<Arg>, alpha: Expr, beta: Expr) -> Expr {
    Expr::LetSimple(name, args, Box::new(alpha), Box::new(beta))
}

fn build_let_past(name: String, args: Vec<Arg>, alpha: Expr, beta: Expr) -> Expr {
    Expr::LetPast(name, args, Box::new(alpha), Box::new(beta))
}

fn build_filter(var: String, val: Arg, expr: Expr, bin_op: String) -> Expr {
    Filter(var, val, Box::new(expr), bin_op)
}

fn build_extend_var(var1: String, var2: String, expr: Expr) -> Expr {
    ExtendVar(var1, var2, Box::new(expr))
}

fn build_extend_val(name: String, val: Constant, expr: Expr) -> Expr {
    ExtendVal(name, val, Box::new(expr))
}

fn build_neg_filter(var: String, val: Arg, expr: Expr) -> Expr {
    NegFilter(var, val, Box::new(expr))
}

fn build_expr_equals(var: String, val: Arg, bin_op: String) -> Expr {
    Expr::Equals(var, Box::new(val), bin_op)
}

pub fn generate_evaluation_plan(f: &Formula) -> Expr {
    build_assignment(f.clone())
}

pub fn build_assignment(f: Formula) -> Expr {
    match f.clone() {
        True => FULL,
        False => EMPTY,
        Formula::Fact(x, y) => Expr::Fact(x, y),
        Formula::Not(lhs) => Expr::Not(Box::new(build_assignment(*lhs))),
        Formula::Equals(x, y, bin_op) => build_expr_equals(x, *y, bin_op),
        Conj(lhs, rhs) => {
            let fv = free_variables(*lhs.clone());
            let lhs_expr = build_assignment(*lhs.clone());
            match *rhs.clone() {
                Formula::Equals(var, val, bin_op) => {
                    let val_is_data = match *val.clone() {
                        Arg::Cst(_) => true,
                        Arg::Var(_) => false,
                    };
                    // reorder val and var, if necessary
                    if fv.contains(&Arg::Var(var.clone())) && val_is_data {
                        build_filter(var, *val, lhs_expr, bin_op)
                    } else {
                        if fv.contains(&val) {
                            build_filter(var, *val, lhs_expr, bin_op)
                        } else {
                            if let Arg::Var(var2) = *val {
                                build_extend_var(var, var2, lhs_expr)
                            } else {
                                if let Arg::Cst(v) = *val {
                                    build_extend_val(var, v, lhs_expr)
                                } else {
                                    unreachable!()
                                }
                            }
                        }
                    }
                }
                _ => {
                    let rhs_expr = build_assignment(*rhs);
                    build_join(lhs_expr, rhs_expr)
                }
            }
        }
        Disj(lhs, rhs) => build_union(build_assignment(*lhs), build_assignment(*rhs)),
        AntiConj(lhs, rhs) => match *rhs {
            Formula::Equals(var, val, _) => {
                let fv = free_variables(*lhs.clone());
                if fv.contains(&Arg::Var(var.clone())) {
                    build_neg_filter(var, *val, build_assignment(*lhs))
                } else {
                    panic!("Variable of Negative Filter must be in lhs\nLHS free variables {:?} does not contain {:?}", fv, var)
                }
            }
            _ => build_antijoin(build_assignment(*lhs), build_assignment(*rhs)),
        },
        Exists(vals, rhs) => build_neg_projection(vals, build_assignment(*rhs)),
        Formula::Since(lhs, rhs, interval) => {
            build_since(build_assignment(*lhs), build_assignment(*rhs), interval)
        }
        Formula::Until(lhs, rhs, interval) => {
            build_until(build_assignment(*lhs), build_assignment(*rhs), interval)
        }
        Formula::NegSince(lhs, rhs, interval) => {
            build_neg_since(build_assignment(*lhs), build_assignment(*rhs), interval)
        }
        Formula::NegUntil(lhs, rhs, interval) => {
            build_neg_until(build_assignment(*lhs), build_assignment(*rhs), interval)
        }
        Formula::Once(lhs, interval) => build_once(build_assignment(*lhs), interval),
        Formula::Eventually(lhs, interval) => build_eventually(build_assignment(*lhs), interval),
        Formula::Next(lhs, interval) => build_next(build_assignment(*lhs), interval),
        Formula::Prev(lhs, interval) => build_prev(build_assignment(*lhs), interval),
        Formula::LetSimple(name, args, alpha, beta) => build_let_simple(
            name,
            args,
            build_assignment(*alpha),
            build_assignment(*beta),
        ),
        Formula::LetPast(name, args, alpha, beta) => build_let_past(
            name,
            args,
            build_assignment(*alpha),
            build_assignment(*beta),
        ),
        Formula::Aggregation(result_var, agg_func, term, group_by, sub) => {
            let expr = build_assignment(*sub);
            if group_by.is_empty() {
                Expr::Aggregation(result_var, agg_func, term, group_by, Box::new(expr))
            } else {
                match expr {
                    Expr::Since(lhs, rhs, interval) => {
                        SinceAgg(result_var, agg_func, term, group_by, lhs, rhs, interval)
                    }
                    Expr::Until(lhs, rhs, interval) => {
                        UntilAgg(result_var, agg_func, term, group_by, lhs, rhs, interval)
                    }
                    Expr::Once(lhs, interval) => {
                        OnceAgg(result_var, agg_func, term, group_by, lhs, interval)
                    }
                    Expr::Eventually(lhs, interval) => {
                        EventuallyAgg(result_var, agg_func, term, group_by, lhs, interval)
                    }
                    _ => Expr::Aggregation(result_var, agg_func, term, group_by, Box::new(expr)),
                }
            }
        }
        _ => Error("build assignment missing case".to_string()),
    }
}

pub fn variable_ordering(expr: Expr) -> Vec<String> {
    fn _clean_arg_vec(vv: Vec<Arg>) -> Vec<String> {
        let mut res = vec![];
        for v in vv {
            if let Arg::Var(var) = v {
                res.push(var)
            }
        }
        res
    }

    fn _inner(expr: Expr) -> Vec<String> {
        match expr {
            FULL | EMPTY => vec![],
            Expr::Fact(_, vars) => _clean_arg_vec(vars),
            Expr::Not(e) => _inner(*e),
            Join(lhs, rhs) => {
                let mut lhs_attrs = _inner(*lhs);
                let rhs_attrs = _inner(*rhs);

                let set1: HashSet<_> = lhs_attrs.iter().cloned().collect();
                let set2: HashSet<_> = rhs_attrs.iter().cloned().collect();

                if set1.is_disjoint(&set2) {
                    lhs_attrs.append(&mut rhs_attrs.clone());
                    return lhs_attrs;
                }

                if lhs_attrs == rhs_attrs {
                    return lhs_attrs;
                }

                merge_variables_string(lhs_attrs.clone(), rhs_attrs.clone())
            }
            UnionJoin(lhs, _) | Antijoin(lhs, _) => _inner(*lhs),

            Expr::Since(_, rhs, _)
            | Expr::Until(_, rhs, _)
            | Expr::NegSince(_, rhs, _)
            | Expr::NegUntil(_, rhs, _) => _inner(*rhs),

            Expr::Once(lhs, _)
            | Expr::Eventually(lhs, _)
            | Expr::Next(lhs, _)
            | Expr::Prev(lhs, _) => _inner(*lhs),

            Expr::Equals(var, _, _) | Expr::VarEquals(var, _, _) => {
                vec![var]
            }

            SinceAgg(result_var, _, _, group_by, _, lhs, _)
            | UntilAgg(result_var, _, _, group_by, _, lhs, _)
            | Expr::EventuallyAgg(result_var, _, _, group_by, lhs, _)
            | Expr::OnceAgg(result_var, _, _, group_by, lhs, _) => {
                let attrs = _inner(*lhs);
                let group_by_indices = get_group_by_indices(&attrs, &group_by);
                let mut new_attrs = split_keys(attrs.clone(), &group_by_indices).0;
                new_attrs.insert(0, result_var);
                new_attrs
            }

            Expr::Aggregation(res_var, _, _, group_by, lhs) => {
                if group_by.is_empty() {
                    return vec![res_var];
                }

                let attrs = _inner(*lhs);

                let group_by_indices = get_group_by_indices(&attrs, &group_by);
                let mut new_attrs = split_keys(attrs, &group_by_indices).0;
                new_attrs.insert(0, res_var);
                new_attrs
            }

            Expr::LetSimple(_, _, _, lhs) | Expr::LetPast(_, _, _, lhs) => _inner(*lhs),

            Project(rem, lhs) => get_wanted_indices(&_inner(*lhs), &rem).1,

            ExtendVar(_, var, lhs) | ExtendVal(var, _, lhs) => {
                let mut attrs = _inner(*lhs);
                attrs.push(var);
                attrs
            }

            Filter(_, _, lhs, _) => _inner(*lhs),
            NegFilter(_, _, lhs) => _inner(*lhs),

            _ => {
                vec![]
            }
        }
    }
    _inner(expr)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::constants::test_formula;
    use crate::parse_formula;
    use crate::parser::formula_syntax_tree;
    use crate::parser::formula_syntax_tree::Arg::Cst;
    use crate::parser::formula_syntax_tree::Constant::Int;
    use crate::timeunits::TS;

    fn test_bool_formula(f: Formula, expected: Expr) {
        let actual = generate_evaluation_plan(&f);

        assert_eq!(expected, actual);
    }

    #[test]
    fn equals_var_equals_1() {
        let f = parse_formula("P0() SINCE[0,10] (x2 = 0)");
        let expected = build_since(
            build_assignment(build_fact("P0", vec![])),
            build_assignment(build_equals("x2", Cst(Int(0)), "=")),
            TimeInterval::new(0, TS::new(10)),
        );

        test_bool_formula(f, expected);
    }

    #[test]
    fn fact_plan() {
        let f = test_formula(None);

        let expected = build_assignment(f.clone());

        test_bool_formula(f, expected);
    }

    #[test]
    fn conj_plan() {
        let lhs = test_formula(Some(vec![1]));
        let rhs = test_formula(Some(vec![2]));

        let f = build_conj(lhs.clone(), rhs.clone());

        let expected = build_join(build_assignment(lhs), build_assignment(rhs));

        test_bool_formula(f, expected)
    }

    #[test]
    fn conj_plan_var_equals_int() {
        let variable = "x";
        let lhs = build_fact("p", vec![variable]);
        let rhs = build_equals(variable, Cst(Int(5)), "=");

        let f = build_conj(lhs.clone(), rhs.clone());

        let expected = build_filter(
            "x".to_string(),
            Cst(Int(5)),
            build_assignment(lhs),
            "=".to_string(),
        );

        test_bool_formula(f, expected)
    }

    #[test]
    fn conj_plan_var_equals_var() {
        let variable1 = "x";
        let variable2 = "y";
        let lhs = build_fact("p", vec![variable1, variable2]);
        let rhs = build_equals(variable1, Arg::Var(variable2.to_string()), "=");

        let f = build_conj(lhs.clone(), rhs.clone());

        let expected = build_filter(
            variable1.to_string(),
            Arg::Var(variable2.to_string()),
            build_assignment(lhs),
            "=".to_string(),
        );

        test_bool_formula(f, expected)
    }

    #[test]
    fn disj_plan() {
        let lhs = test_formula(Some(vec![1]));
        let rhs = test_formula(Some(vec![2]));

        let f = build_disj(lhs.clone(), rhs.clone());

        let expected = build_union(build_assignment(lhs), build_assignment(rhs));

        test_bool_formula(f, expected)
    }

    #[test]
    fn exists_plan() {
        let subf = test_formula(None);
        let f = build_exists(vec!["x"], subf.clone());

        let expected = build_neg_projection(vec!["x".into()], build_assignment(subf));

        test_bool_formula(f, expected)
    }

    #[test]
    fn conj_neg_plan() {
        let lhs = test_formula(Some(vec![1]));
        let rhs = test_formula(Some(vec![2]));

        let f = build_conj(lhs.clone(), build_not(rhs.clone()));

        let expected = build_antijoin(build_assignment(lhs), build_assignment(rhs));

        test_bool_formula(f, expected);
    }

    #[test]
    fn since_plan() {
        let lhs = test_formula(Some(vec![1]));
        let rhs = test_formula(Some(vec![2]));

        let f = formula_syntax_tree::build_since(
            lhs.clone(),
            rhs.clone(),
            TimeInterval::new(1, TS::new(5)),
        );

        let expected = build_since(
            build_assignment(lhs),
            build_assignment(rhs),
            TimeInterval::new(1, TS::new(5)),
        );

        test_bool_formula(f, expected);
    }

    #[test]
    fn neg_since_plan() {
        let lhs = build_not(test_formula(Some(vec![1])));
        let rhs = test_formula(Some(vec![2]));

        let f = formula_syntax_tree::build_neg_since(
            lhs.clone(),
            rhs.clone(),
            TimeInterval::new(1, TS::new(5)),
        );

        let expected = build_neg_since(
            build_assignment(lhs),
            build_assignment(rhs),
            TimeInterval::new(1, TS::new(5)),
        );

        test_bool_formula(f, expected);
    }

    #[test]
    fn until_plan() {
        let lhs = test_formula(Some(vec![1]));
        let rhs = test_formula(Some(vec![2]));

        let f = formula_syntax_tree::build_until(
            lhs.clone(),
            rhs.clone(),
            TimeInterval::new(1, TS::new(5)),
        );

        let expected = build_until(
            build_assignment(lhs),
            build_assignment(rhs),
            TimeInterval::new(1, TS::new(5)),
        );

        test_bool_formula(f, expected);
    }

    #[test]
    fn prev_zero_inf() {
        let rhs = test_formula(Some(vec![2]));

        let f = formula_syntax_tree::build_prev(rhs.clone(), TimeInterval::new(1, TS::INFINITY));

        let expected = build_prev(build_assignment(rhs), TimeInterval::new(1, TS::INFINITY));

        test_bool_formula(f, expected);
    }

    #[test]
    fn prev_one_seven() {
        let rhs = test_formula(Some(vec![2]));

        let f = formula_syntax_tree::build_prev(rhs.clone(), TimeInterval::new(1, TS::new(7)));

        let expected = build_prev(build_assignment(rhs), TimeInterval::new(1, TS::new(7)));

        test_bool_formula(f, expected);
    }

    #[test]
    fn next_zero_inf() {
        let rhs = test_formula(Some(vec![2]));
        let f = formula_syntax_tree::build_next(rhs.clone(), TimeInterval::new(1, TS::INFINITY));
        let expected = build_next(build_assignment(rhs), TimeInterval::new(1, TS::INFINITY));
        test_bool_formula(f, expected);
    }

    #[test]
    fn next_one_seven() {
        let rhs = test_formula(Some(vec![2]));
        let f = formula_syntax_tree::build_next(rhs.clone(), TimeInterval::new(1, TS::new(7)));
        let expected = build_next(build_assignment(rhs), TimeInterval::new(1, TS::new(7)));
        test_bool_formula(f, expected);
    }

    #[test]
    fn once_plan() {
        let rhs = test_formula(Some(vec![2]));

        let f = formula_syntax_tree::build_once(rhs.clone(), TimeInterval::new(1, TS::new(5)));

        let expected = build_once(build_assignment(rhs), TimeInterval::new(1, TS::new(5)));

        test_bool_formula(f, expected);
    }

    #[test]
    fn eventually_plan() {
        let rhs = test_formula(Some(vec![2]));

        let f =
            formula_syntax_tree::build_eventually(rhs.clone(), TimeInterval::new(1, TS::new(5)));

        let expected = build_eventually(build_assignment(rhs), TimeInterval::new(1, TS::new(5)));

        test_bool_formula(f, expected);
    }

    #[test]
    fn once_formula_test() {
        let lhs = build_fact("A", vec!["a", "b"]);
        let rhs = build_fact("B", vec!["b", "c"]);
        let con = build_conj(lhs.clone(), rhs.clone());
        let f = formula_syntax_tree::build_once(
            build_conj(lhs.clone(), rhs.clone()),
            TimeInterval::new(0, TS::new(7)),
        );

        let expected = build_once(build_assignment(con), TimeInterval::new(0, TS::new(7)));

        test_bool_formula(f, expected);
    }
}
