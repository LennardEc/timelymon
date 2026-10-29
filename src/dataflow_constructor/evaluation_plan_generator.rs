use std::collections::{BTreeSet, HashSet};
use std::fmt;

use crate::parser::formula_syntax_tree::Formula::*;
use crate::parser::formula_syntax_tree::*;
use crate::timeunits::*;

use crate::dataflow_constructor::evaluation_plan_generator::Expr::*;
use crate::operators::aggregation::aggregation::get_group_by_indices;
use crate::operators::merged_operators::merged_relational_operators::shared_types::OperatorTyp;
use crate::operators::merged_operators::shared_types::MergedTemporalOperator;
use crate::operators::non_temporal_shared_functions::{get_wanted_indices, split_keys};
use crate::types::OperatorOptions;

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

/// Is every producer in this subtree's dataflow COVERING, i.e. does every
/// message's stamp cover its payload? That is the soundness premise of the
/// anti-join's settled-set release gate: the settled set is the complement of
/// the frontier, and reading gaps out of it is valid only where nothing on the
/// stream under-covers.
///
/// Since the covering-stamp flip, every operator emits covers, so the check is
/// an EXCLUSION list rather than an allow list:
///
/// * `LetPast` subtrees: their emissions may be CLAMP-covered (the
///   terminal-emission waiver re-surfaces feedback rounds below the tail), the
///   one recorded waiver of stamp-covers-payload. See the flip design points in
///   OPERATOR_PROGRESS_STRATEGY.md.
/// * `Fact`s that are LET-BOUND at this point: resolved through the binding.
///   A `LET` name inherits its alpha's covering status (`let_stream` is
///   transparent-preserving); a `LETPAST` name is never covering (the waiver
///   above). Bindings introduced inside `e` are tracked by the walk itself,
///   innermost-first; enclosing ones are answered by the caller's `resolve`
///   (None = unbound = base predicate).
/// * `Error`: never.
pub fn subtree_is_covering(
    e: &Expr,
    resolve: &dyn Fn(&str, usize) -> Option<bool>,
) -> bool {
    fn walk(
        e: &Expr,
        env: &mut Vec<((String, usize), bool)>,
        resolve: &dyn Fn(&str, usize) -> Option<bool>,
    ) -> bool {
        use Expr::*;
        match e {
            FULL | EMPTY | Equals(_, _, _) | VarEquals(_, _, _) => true,
            Fact(name, args) => {
                // Innermost binding wins (shadowing); then the enclosing scope
                // the CALLER resolves; an unbound name is a base predicate.
                if let Some((_, c)) = env
                    .iter()
                    .rev()
                    .find(|((n, a), _)| n == name && *a == args.len())
                {
                    *c
                } else {
                    resolve(name, args.len()).unwrap_or(true)
                }
            }
            Not(inner)
            | Once(inner, _)
            | Eventually(inner, _)
            | Next(inner, _)
            | Prev(inner, _)
            | MultiTemporal(_, inner)
            | Aggregation(_, _, _, _, inner)
            | OnceAgg(_, _, _, _, inner, _)
            | EventuallyAgg(_, _, _, _, inner, _)
            | Project(_, inner)
            | ExtendVar(_, _, inner)
            | ExtendVal(_, _, inner)
            | Filter(_, _, inner, _)
            | NegFilter(_, _, inner) => walk(inner, env, resolve),
            Join(a, b)
            | UnionJoin(a, b)
            | Antijoin(a, b)
            | Since(a, b, _)
            | Until(a, b, _)
            | NegSince(a, b, _)
            | NegUntil(a, b, _)
            | SinceAgg(_, _, _, _, a, b, _)
            | UntilAgg(_, _, _, _, a, b, _)
            | TemporalConnectiveJoin(_, _, a, b)
            | TemporalConnectiveUnion(_, _, a, b)
            | TemporalConnectiveAntiJoin(_, _, a, b) => {
                walk(a, env, resolve) && walk(b, env, resolve)
            }
            // The binding IS alpha's stream: `let_stream` re-emits the buffer
            // under the incoming stamp (transparent-preserving), so the bound
            // name inherits alpha's covering status exactly. Alpha itself is
            // walked in the OUTER scope: a plain Let is not recursive, and the
            // constructor builds alpha before installing the binding.
            LetSimple(name, args, alpha, body) => {
                let status = walk(alpha, env, resolve);
                env.push(((name.clone(), args.len()), status));
                let r = walk(body, env, resolve);
                env.pop();
                r
            }
            // The bound stream comes out of a feedback cycle whose emissions
            // may be CLAMP-covered (the terminal-emission waiver), so the
            // binding is never covering. The NODE's output is the body's
            // stream, though, and a body that does not consume the binding is
            // as covering as it ever was, so recurse rather than blanket-false.
            LetPast(name, args, _alpha, body) => {
                env.push(((name.clone(), args.len()), false));
                let r = walk(body, env, resolve);
                env.pop();
                r
            }
            Error(_) => false,
        }
    }
    walk(e, &mut Vec::new(), resolve)
}

#[cfg(test)]
mod covering_subtree {
    use super::subtree_is_covering;
    use super::Expr::{self, *};
    use crate::timeunits::{TimeInterval, TS};

    fn fact(n: &str) -> Expr {
        Fact(n.to_string(), vec![])
    }
    fn iv() -> TimeInterval {
        TimeInterval::new(0, TS::FINITE(3))
    }
    /// Nothing in scope: every name is a base predicate.
    const FREE: fn(&str, usize) -> Option<bool> = |_, _| None;

    /// The widening itself: composites of covering producers qualify where the
    /// pilot's `matches!(Fact)` did not.
    #[test]
    fn composites_of_covering_producers_qualify() {
        for e in [
            fact("B"),
            UnionJoin(Box::new(fact("B")), Box::new(fact("C"))),
            Once(Box::new(fact("B")), iv()),
            Antijoin(
                Box::new(Once(Box::new(fact("B")), iv())),
                Box::new(fact("C")),
            ),
        ] {
            assert!(subtree_is_covering(&e, &FREE), "{e:?}");
        }
    }

    /// The standing constraint: a name bound by LETPAST is never covering (the
    /// clamp-cover waiver), so a body CONSUMING it is excluded however deep.
    /// But the node's output is the body's stream, so a body that never touches
    /// the binding is as covering as it ever was.
    #[test]
    fn letpast_excludes_exactly_its_consumers() {
        let lp_consuming = LetPast(
            "rec".to_string(),
            vec![],
            Box::new(fact("A")),
            Box::new(fact("rec")),
        );
        let deep = UnionJoin(
            Box::new(fact("B")),
            Box::new(Once(Box::new(lp_consuming), iv())),
        );
        assert!(!subtree_is_covering(&deep, &FREE));

        let lp_ignoring = LetPast(
            "rec".to_string(),
            vec![],
            Box::new(fact("A")),
            Box::new(fact("C")),
        );
        assert!(subtree_is_covering(&lp_ignoring, &FREE));
    }

    /// A LET binding inherits its alpha's covering status, both for bindings
    /// the walk sees itself and for enclosing ones answered by `resolve`.
    #[test]
    fn let_bindings_resolve_to_their_alpha() {
        // introduced inside the subtree: covering alpha -> covering use
        let ls = LetSimple(
            "r".to_string(),
            vec![],
            Box::new(fact("A")),
            Box::new(fact("r")),
        );
        assert!(subtree_is_covering(&ls, &FREE));

        // non-covering alpha (a LETPAST-consuming body) poisons the use
        let bad_alpha = LetPast(
            "rec".to_string(),
            vec![],
            Box::new(fact("A")),
            Box::new(fact("rec")),
        );
        let ls_bad = LetSimple(
            "r".to_string(),
            vec![],
            Box::new(bad_alpha),
            Box::new(fact("r")),
        );
        assert!(!subtree_is_covering(&ls_bad, &FREE));

        // enclosing bindings come from the resolver, either status
        let enclosing = |n: &str, a: usize| (n == "r" && a == 0).then_some(true);
        assert!(subtree_is_covering(&fact("r"), &enclosing));
        let enclosing_bad = |n: &str, a: usize| (n == "r" && a == 0).then_some(false);
        assert!(!subtree_is_covering(&fact("r"), &enclosing_bad));
    }

    /// Shadowing: the innermost binding wins over both an outer binding in the
    /// walk's own env and the caller's resolver.
    #[test]
    fn innermost_binding_shadows() {
        // outer resolver says "r" is NOT covering; an inner LET rebinds it to a
        // covering alpha, and the use under the inner LET must see the inner one
        let inner = LetSimple(
            "r".to_string(),
            vec![],
            Box::new(fact("A")),
            Box::new(fact("r")),
        );
        let outer_bad = |n: &str, a: usize| (n == "r" && a == 0).then_some(false);
        assert!(subtree_is_covering(&inner, &outer_bad));
    }
}

impl Expr {
    /// The direct sub-plans of a node, in operand order (a binary node's
    /// left operand first).
    pub fn children(&self) -> Vec<&Expr> {
        match self {
            Expr::FULL | Expr::EMPTY | Expr::Fact(..) | Expr::Equals(..) | Expr::VarEquals(..) | Expr::Error(_) => Vec::new(),
            Expr::Not(a)
            | Expr::Once(a, _)
            | Expr::Eventually(a, _)
            | Expr::Next(a, _)
            | Expr::Prev(a, _)
            | Expr::Project(_, a)
            | Expr::ExtendVar(_, _, a)
            | Expr::ExtendVal(_, _, a)
            | Expr::Filter(_, _, a, _)
            | Expr::NegFilter(_, _, a)
            | Expr::Aggregation(_, _, _, _, a)
            | Expr::OnceAgg(_, _, _, _, a, _)
            | Expr::EventuallyAgg(_, _, _, _, a, _)
            | Expr::MultiTemporal(_, a) => vec![a],
            Expr::Join(a, b)
            | Expr::UnionJoin(a, b)
            | Expr::Antijoin(a, b)
            | Expr::Since(a, b, _)
            | Expr::Until(a, b, _)
            | Expr::NegSince(a, b, _)
            | Expr::NegUntil(a, b, _)
            | Expr::SinceAgg(_, _, _, _, a, b, _)
            | Expr::UntilAgg(_, _, _, _, a, b, _)
            | Expr::LetSimple(_, _, a, b)
            | Expr::LetPast(_, _, a, b)
            | Expr::TemporalConnectiveJoin(_, _, a, b)
            | Expr::TemporalConnectiveUnion(_, _, a, b)
            | Expr::TemporalConnectiveAntiJoin(_, _, a, b) => vec![a, b],
        }
    }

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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RecSafety {
    U,  // Unused
    P,  // PastRec
    NF, // NonFutuRec
    A,  // AnyRec
}

impl RecSafety {
    /// VeriMon `times_rec_safety` (Safety.thy): composition of recursion
    /// contexts. Unused annihilates, then AnyRec dominates, then PastRec;
    /// NonFutuRec is the identity.
    fn combine(lhs: RecSafety, rhs: RecSafety) -> RecSafety {
        match (lhs, rhs) {
            (RecSafety::U, _) | (_, RecSafety::U) => RecSafety::U,
            (RecSafety::A, _) | (_, RecSafety::A) => RecSafety::A,
            (RecSafety::P, _) | (_, RecSafety::P) => RecSafety::P,
            (RecSafety::NF, RecSafety::NF) => RecSafety::NF,
        }
    }

    /// VeriMon `sup_rec_safety`: least upper bound in U < P < NF < A.
    fn least_upper_bound(lhs: RecSafety, rhs: RecSafety) -> RecSafety {
        match (lhs, rhs) {
            (RecSafety::A, _) | (_, RecSafety::A) => RecSafety::A,
            (RecSafety::NF, _) | (_, RecSafety::NF) => RecSafety::NF,
            (RecSafety::P, _) | (_, RecSafety::P) => RecSafety::P,
            (RecSafety::U, RecSafety::U) => RecSafety::U,
        }
    }
}

/// The `memL I 0` factor of VeriMon's `safe_letpast` Since/Once cases: a
/// past-temporal operator whose interval includes 0 still reaches the current
/// time point (NonFutuRec); with a lower bound > 0 it is strictly past
/// (PastRec).
fn since_factor(interval: &TimeInterval) -> RecSafety {
    if interval.get_start() == 0 {
        RecSafety::NF
    } else {
        RecSafety::P
    }
}

/// VeriMon `safe_letpast` (MFODL_Monitor_Devel Safety.thy:268-295): how the
/// predicate `name/arity` may recursively occur in `expr`.
fn slp(name: &str, arity: usize, expr: &Expr) -> RecSafety {
    match expr {
        FULL | EMPTY | Error(_) => RecSafety::U,
        VarEquals(_, _, _) | Expr::Equals(_, _, _) => RecSafety::U,
        Expr::Fact(f_n, f_args) => {
            if f_n.as_str() == name && arity == f_args.len() {
                RecSafety::NF
            } else {
                RecSafety::U
            }
        }
        Project(_, sub) | Expr::Not(sub) => slp(name, arity, sub),
        // Filter/Extend conjuncts are `phi AND <constraint>`; the constraint
        // itself contributes Unused, so the sub-expression decides. (The
        // dormant version returned Unused WITHOUT recursing, hiding
        // recursion behind any filter.)
        Filter(_, _, sub, _) | NegFilter(_, _, sub) | ExtendVar(_, _, sub)
        | ExtendVal(_, _, sub) => slp(name, arity, sub),
        Antijoin(lhs, rhs) | UnionJoin(lhs, rhs) | Join(lhs, rhs) => {
            RecSafety::least_upper_bound(slp(name, arity, lhs), slp(name, arity, rhs))
        }
        Expr::NegSince(lhs, rhs, interval) | Expr::Since(lhs, rhs, interval) => {
            RecSafety::least_upper_bound(
                slp(name, arity, lhs),
                RecSafety::combine(since_factor(interval), slp(name, arity, rhs)),
            )
        }
        Expr::NegUntil(lhs, rhs, _) | Expr::Until(lhs, rhs, _) => RecSafety::combine(
            RecSafety::A,
            RecSafety::least_upper_bound(slp(name, arity, lhs), slp(name, arity, rhs)),
        ),
        // ONCE I phi == TRUE SINCE I phi: the interval factor MULTIPLIES the
        // sub-result (the dormant lub wrongly forced NF/P even when the
        // predicate does not occur at all).
        Expr::Once(sub, interval) => {
            RecSafety::combine(since_factor(interval), slp(name, arity, sub))
        }
        Expr::Eventually(sub, _) | Expr::Next(sub, _) => {
            RecSafety::combine(RecSafety::A, slp(name, arity, sub))
        }
        Expr::Prev(sub, _) => RecSafety::combine(RecSafety::P, slp(name, arity, sub)),
        // Aggregations recurse into the aggregated sub-expression
        // (safe_letpast Agg case, Safety.thy:284); the fused temporal
        // variants inherit the corresponding temporal case.
        Expr::Aggregation(_, _, _, _, sub) => slp(name, arity, sub),
        OnceAgg(_, _, _, _, sub, interval) => {
            RecSafety::combine(since_factor(interval), slp(name, arity, sub))
        }
        EventuallyAgg(_, _, _, _, sub, _) => {
            RecSafety::combine(RecSafety::A, slp(name, arity, sub))
        }
        SinceAgg(_, _, _, _, lhs, rhs, interval) => RecSafety::least_upper_bound(
            slp(name, arity, lhs),
            RecSafety::combine(since_factor(interval), slp(name, arity, rhs)),
        ),
        UntilAgg(_, _, _, _, lhs, rhs, _) => RecSafety::combine(
            RecSafety::A,
            RecSafety::least_upper_bound(slp(name, arity, lhs), slp(name, arity, rhs)),
        ),
        // safe_letpast p (Let e phi psi) =
        //   (safe_letpast (e,nfv phi) psi * safe_letpast p phi)
        //   lub (if p = (e,nfv phi) then Unused else safe_letpast p psi)
        Expr::LetSimple(pred, args, inner, body) => {
            let shadowed = pred.as_str() == name && arity == args.len();
            RecSafety::least_upper_bound(
                RecSafety::combine(slp(pred, args.len(), body), slp(name, arity, inner)),
                if shadowed {
                    RecSafety::U
                } else {
                    slp(name, arity, body)
                },
            )
        }
        // safe_letpast p (LetPast e phi psi) = (if p = (e,nfv phi) then Unused
        //   else (safe_letpast (e,nfv phi) psi * safe_letpast p phi)
        //        lub safe_letpast p psi)
        Expr::LetPast(pred, args, inner, body) => {
            if pred.as_str() == name && arity == args.len() {
                RecSafety::U
            } else {
                RecSafety::least_upper_bound(
                    RecSafety::combine(slp(pred, args.len(), body), slp(name, arity, inner)),
                    slp(name, arity, body),
                )
            }
        }
        // Only produced by later optimization passes (the gate runs on the
        // unoptimized plan); be conservative.
        MultiTemporal(_, sub) => RecSafety::combine(RecSafety::A, slp(name, arity, sub)),
        TemporalConnectiveJoin(_, _, lhs, rhs)
        | TemporalConnectiveUnion(_, _, lhs, rhs)
        | TemporalConnectiveAntiJoin(_, _, lhs, rhs) => RecSafety::combine(
            RecSafety::A,
            RecSafety::least_upper_bound(slp(name, arity, lhs), slp(name, arity, rhs)),
        ),
    }
}

/// VeriMon LETPAST condition (Safety.thy:661):
///   safe_letpast (p, nfv phi) phi <= PastRec
/// i.e. every recursive occurrence of the bound predicate in its own
/// definition must be strictly past-guarded.
fn check_let_past(name: &str, arity: usize, inner: &Expr) -> Result<(), String> {
    match slp(name, arity, inner) {
        RecSafety::U | RecSafety::P => Ok(()),
        RecSafety::NF => Err(format!(
            "LETPAST rule (VeriMon Rec_safety): the recursive predicate {name}/{arity} can refer to itself at the current time point; every recursive occurrence must be strictly past-guarded (e.g. under PREVIOUS, or under ONCE/SINCE with a lower interval bound > 0)"
        )),
        RecSafety::A => Err(format!(
            "LETPAST rule (VeriMon Rec_safety): the recursive predicate {name}/{arity} occurs under a future operator (NEXT/UNTIL/EVENTUALLY); LETPAST recursion may only refer to the strict past"
        )),
    }
}

/// Free variables of a plan expression. (`free_variables_expr` in the parser
/// module predates the full Expr type and returns wrong results for LET,
/// Filter/Extend and aggregation nodes; the gate needs the exact MFOTL fv.)
fn fv_expr(expr: &Expr) -> BTreeSet<String> {
    fn arg_var(arg: &Arg, out: &mut BTreeSet<String>) {
        if let Arg::Var(v) = arg {
            out.insert(v.clone());
        }
    }
    let mut out = BTreeSet::new();
    match expr {
        FULL | EMPTY | Error(_) => {}
        Expr::Fact(_, args) => {
            for a in args {
                arg_var(a, &mut out);
            }
        }
        Expr::Not(sub) => out = fv_expr(sub),
        Join(lhs, rhs)
        | UnionJoin(lhs, rhs)
        | Antijoin(lhs, rhs)
        | Expr::Since(lhs, rhs, _)
        | Expr::Until(lhs, rhs, _)
        | Expr::NegSince(lhs, rhs, _)
        | Expr::NegUntil(lhs, rhs, _) => {
            out = fv_expr(lhs);
            out.append(&mut fv_expr(rhs));
        }
        TemporalConnectiveJoin(_, _, lhs, rhs)
        | TemporalConnectiveUnion(_, _, lhs, rhs)
        | TemporalConnectiveAntiJoin(_, _, lhs, rhs) => {
            out = fv_expr(lhs);
            out.append(&mut fv_expr(rhs));
        }
        Expr::Once(sub, _) | Expr::Eventually(sub, _) | Expr::Next(sub, _)
        | Expr::Prev(sub, _) => out = fv_expr(sub),
        MultiTemporal(_, sub) => out = fv_expr(sub),
        Expr::Equals(var, val, _) => {
            out.insert(var.clone());
            arg_var(val, &mut out);
        }
        VarEquals(var, val, _) => {
            out.insert(var.clone());
            arg_var(val, &mut out);
        }
        Filter(var, val, sub, _) => {
            out = fv_expr(sub);
            out.insert(var.clone());
            arg_var(val, &mut out);
        }
        NegFilter(var, val, sub) => {
            out = fv_expr(sub);
            out.insert(var.clone());
            arg_var(val, &mut out);
        }
        ExtendVar(src, new_var, sub) => {
            out = fv_expr(sub);
            out.insert(src.clone());
            out.insert(new_var.clone());
        }
        ExtendVal(var, _, sub) => {
            out = fv_expr(sub);
            out.insert(var.clone());
        }
        Project(vars, sub) => {
            out = fv_expr(sub);
            for v in vars {
                out.remove(v);
            }
        }
        // fv(LET p(..) = phi IN psi) = fv(psi): the binder closes over phi.
        Expr::LetSimple(_, _, _, body) | Expr::LetPast(_, _, _, body) => out = fv_expr(body),
        // fv of an aggregation: the group-by variables plus the result.
        Expr::Aggregation(res, _, _, group_by, _)
        | OnceAgg(res, _, _, group_by, _, _)
        | EventuallyAgg(res, _, _, group_by, _, _) => {
            out.insert(res.clone());
            for g in group_by {
                out.insert(g.clone());
            }
        }
        SinceAgg(res, _, _, group_by, _, _, _) | UntilAgg(res, _, _, group_by, _, _, _) => {
            out.insert(res.clone());
            for g in group_by {
                out.insert(g.clone());
            }
        }
    }
    out
}

fn fmt_vars(vs: &BTreeSet<String>) -> String {
    if vs.is_empty() {
        "{}".to_string()
    } else {
        format!("{{{}}}", vs.iter().cloned().collect::<Vec<_>>().join(", "))
    }
}

/// VeriMon safe_formula (Agg): the aggregated term and every group-by
/// variable must be free in the sub-expression, and the result variable must
/// be fresh.
fn check_agg(
    result_var: &str,
    term_var: &str,
    group_by: &[String],
    sub_fv: &BTreeSet<String>,
) -> Result<(), String> {
    if !sub_fv.contains(term_var) {
        return Err(format!(
            "aggregation rule: aggregated variable {term_var} does not occur free in the aggregated subformula (its free variables are {})",
            fmt_vars(sub_fv)
        ));
    }
    for g in group_by {
        if !sub_fv.contains(g.as_str()) {
            return Err(format!(
                "aggregation rule: group-by variable {g} does not occur free in the aggregated subformula (its free variables are {})",
                fmt_vars(sub_fv)
            ));
        }
    }
    if sub_fv.contains(result_var) {
        return Err(format!(
            "aggregation rule: result variable {result_var} must not occur free in the aggregated subformula"
        ));
    }
    Ok(())
}

/// The monitorable fragment (VeriMon `safe_formula`, Safety.thy:640-700),
/// checked on the UNOPTIMIZED evaluation plan — i.e. after the parser's
/// desugaring (IMPLIES/EQUIV/ALWAYS/HISTORICALLY/FORALL all reduce to
/// negation shapes) but before `optimize_evaluation_plan`, whose catch-all
/// would otherwise turn unhandled shapes into a runtime panic (P6).
///
/// Deliberate deviation from MonPoly: NO bounded-future restriction —
/// TimelyMon monitors [a,*) future intervals via gap-based finality.
/// Deliberate restrictions beyond VeriMon: bare negation is rejected even
/// when closed (the engine has no Not operator), and a comparison whose
/// filtered variable is unbound is rejected instead of compiled to a vacuous
/// filter.
///
/// Children are checked before local rules, so messages point at the
/// innermost violation and printed subformulas never contain Error nodes.
pub(crate) fn monitorable(expr: &Expr) -> Result<(), String> {
    match expr {
        FULL | EMPTY | Expr::Fact(_, _) | VarEquals(_, _, _) => Ok(()),

        Expr::Equals(var, val, bin_op) => {
            if bin_op.as_str() == "=" && matches!(val.as_ref(), Arg::Cst(_)) {
                Ok(())
            } else {
                Err(format!(
                    "comparison rule: standalone `{var} {bin_op} {val}` is not monitorable — a comparison that is not conjoined with a formula binding its variables must be an assignment `x = <constant>`"
                ))
            }
        }

        Expr::Not(sub) => {
            monitorable(sub)?;
            Err(format!(
                "negation rule: bare `NOT {}` is not monitorable — negation is only supported as `a AND (NOT b)` with fv(b) a subset of fv(a), `(NOT a) SINCE/UNTIL b`, or an `x != c` filter; note that IMPLIES, EQUIV, ALWAYS, HISTORICALLY/PAST_ALWAYS and FORALL desugar to such unsupported negations",
                print_expression_as_mfotl(*sub.clone())
            ))
        }

        Join(lhs, rhs) => {
            monitorable(lhs)?;
            monitorable(rhs)
        }

        UnionJoin(lhs, rhs) => {
            monitorable(lhs)?;
            monitorable(rhs)?;
            let lfv = fv_expr(lhs);
            let rfv = fv_expr(rhs);
            if lfv == rfv {
                Ok(())
            } else {
                Err(format!(
                    "OR rule: both sides of OR must have exactly the same free variables; left {} has {}, right {} has {}",
                    print_expression_as_mfotl(*lhs.clone()),
                    fmt_vars(&lfv),
                    print_expression_as_mfotl(*rhs.clone()),
                    fmt_vars(&rfv)
                ))
            }
        }

        Antijoin(lhs, rhs) => {
            monitorable(lhs)?;
            monitorable(rhs)?;
            let lfv = fv_expr(lhs);
            let rfv = fv_expr(rhs);
            if rfv.is_subset(&lfv) {
                Ok(())
            } else {
                Err(format!(
                    "AND NOT rule: the negated side's free variables must be a subset of the positive side's; the positive side binds {}, the negated side {} has {}",
                    fmt_vars(&lfv),
                    print_expression_as_mfotl(*rhs.clone()),
                    fmt_vars(&rfv)
                ))
            }
        }

        Expr::Since(lhs, rhs, _)
        | Expr::Until(lhs, rhs, _)
        | Expr::NegSince(lhs, rhs, _)
        | Expr::NegUntil(lhs, rhs, _) => {
            monitorable(lhs)?;
            monitorable(rhs)?;
            let lfv = fv_expr(lhs);
            let rfv = fv_expr(rhs);
            if lfv.is_subset(&rfv) {
                Ok(())
            } else {
                Err(format!(
                    "SINCE/UNTIL rule: the left side's free variables must be a subset of the right side's; left {} has {}, right has {}",
                    print_expression_as_mfotl(*lhs.clone()),
                    fmt_vars(&lfv),
                    fmt_vars(&rfv)
                ))
            }
        }

        Expr::Once(sub, _) | Expr::Eventually(sub, _) | Expr::Next(sub, _)
        | Expr::Prev(sub, _) => monitorable(sub),

        Project(vars, sub) => {
            monitorable(sub)?;
            let sfv = fv_expr(sub);
            for v in vars {
                if !sfv.contains(v) {
                    return Err(format!(
                        "EXISTS rule: bound variable {v} does not occur free in the body {} (its free variables are {})",
                        print_expression_as_mfotl(*sub.clone()),
                        fmt_vars(&sfv)
                    ));
                }
            }
            Ok(())
        }

        Filter(var, val, sub, bin_op) => {
            monitorable(sub)?;
            let sfv = fv_expr(sub);
            let mut unbound = Vec::new();
            if !sfv.contains(var) {
                unbound.push(var.clone());
            }
            if let Arg::Var(v) = val {
                if !sfv.contains(v) {
                    unbound.push(v.clone());
                }
            }
            if unbound.is_empty() {
                Ok(())
            } else {
                Err(format!(
                    "comparison rule: `{var} {bin_op} {val}` uses variable(s) {} that are not bound by the conjoined formula (its free variables are {})",
                    unbound.join(", "),
                    fmt_vars(&sfv)
                ))
            }
        }

        NegFilter(var, val, sub) => {
            monitorable(sub)?;
            let sfv = fv_expr(sub);
            let mut unbound = Vec::new();
            if !sfv.contains(var) {
                unbound.push(var.clone());
            }
            if let Arg::Var(v) = val {
                if !sfv.contains(v) {
                    unbound.push(v.clone());
                }
            }
            if unbound.is_empty() {
                Ok(())
            } else {
                Err(format!(
                    "comparison rule: `{var} != {val}` uses variable(s) {} that are not bound by the conjoined formula (its free variables are {})",
                    unbound.join(", "),
                    fmt_vars(&sfv)
                ))
            }
        }

        ExtendVar(src, new_var, sub) => {
            monitorable(sub)?;
            let sfv = fv_expr(sub);
            if sfv.contains(src) {
                Ok(())
            } else {
                Err(format!(
                    "comparison rule: `{src} = {new_var}` has no bound operand — neither variable occurs in the conjoined formula (its free variables are {}); a variable-to-variable equality must copy from a bound variable",
                    fmt_vars(&sfv)
                ))
            }
        }

        ExtendVal(_, _, sub) => monitorable(sub),

        Expr::LetSimple(name, args, inner, body) | Expr::LetPast(name, args, inner, body) => {
            monitorable(inner)?;
            monitorable(body)?;
            let mut binder = BTreeSet::new();
            for a in args {
                match a {
                    Arg::Var(v) => {
                        if !binder.insert(v.clone()) {
                            return Err(format!(
                                "LET rule: the binder {name}({}) repeats the variable {v}; binder arguments must be distinct variables",
                                format_record_args(args.clone())
                            ));
                        }
                    }
                    Arg::Cst(c) => {
                        return Err(format!(
                            "LET rule: the binder {name}({}) contains the constant {c}; binder arguments must be distinct variables",
                            format_record_args(args.clone())
                        ));
                    }
                }
            }
            let ifv = fv_expr(inner);
            if binder != ifv {
                return Err(format!(
                    "LET rule (VeriMon): the binder of {name} must list exactly the free variables of its definition; the binder is {}, the definition has {}",
                    fmt_vars(&binder),
                    fmt_vars(&ifv)
                ));
            }
            if let Expr::LetPast(..) = expr {
                check_let_past(name, args.len(), inner)?;
            }
            Ok(())
        }

        Expr::Aggregation(result_var, _, term_var, group_by, sub) => {
            monitorable(sub)?;
            check_agg(result_var, term_var, group_by, &fv_expr(sub))
        }
        OnceAgg(result_var, _, term_var, group_by, sub, _)
        | EventuallyAgg(result_var, _, term_var, group_by, sub, _) => {
            monitorable(sub)?;
            check_agg(result_var, term_var, group_by, &fv_expr(sub))
        }
        SinceAgg(result_var, _, term_var, group_by, lhs, rhs, _)
        | UntilAgg(result_var, _, term_var, group_by, lhs, rhs, _) => {
            monitorable(lhs)?;
            monitorable(rhs)?;
            let lfv = fv_expr(lhs);
            let rfv = fv_expr(rhs);
            if !lfv.is_subset(&rfv) {
                return Err(format!(
                    "SINCE/UNTIL rule (inside an aggregation): the left side's free variables {} must be a subset of the right side's {}",
                    fmt_vars(&lfv),
                    fmt_vars(&rfv)
                ));
            }
            let tfv: BTreeSet<String> = lfv.union(&rfv).cloned().collect();
            check_agg(result_var, term_var, group_by, &tfv)
        }

        // Only produced by later optimization passes; the gate runs on the
        // unoptimized plan, so just recurse.
        MultiTemporal(_, sub) => monitorable(sub),
        TemporalConnectiveJoin(_, _, lhs, rhs)
        | TemporalConnectiveUnion(_, _, lhs, rhs)
        | TemporalConnectiveAntiJoin(_, _, lhs, rhs) => {
            monitorable(lhs)?;
            monitorable(rhs)
        }

        Error(msg) => Err(msg.clone()),
    }
}

/// Surface `FormulaError` nodes the parser embeds in the syntax tree (e.g.
/// EQUIV desugaring into a conjunction of two negations) before plan
/// generation, so the gate reports the parser's own message.
fn first_formula_error(f: &Formula) -> Option<String> {
    match f {
        Formula::FormulaError(msg) => Some(msg.clone()),
        Formula::Not(sub)
        | Formula::Exists(_, sub)
        | Formula::Once(sub, _)
        | Formula::Eventually(sub, _)
        | Formula::Next(sub, _)
        | Formula::Prev(sub, _)
        | Formula::Aggregation(_, _, _, _, sub) => first_formula_error(sub),
        Formula::Conj(lhs, rhs)
        | Formula::Disj(lhs, rhs)
        | Formula::AntiConj(lhs, rhs)
        | Formula::Since(lhs, rhs, _)
        | Formula::Until(lhs, rhs, _)
        | Formula::NegSince(lhs, rhs, _)
        | Formula::NegUntil(lhs, rhs, _)
        | Formula::LetSimple(_, _, lhs, rhs)
        | Formula::LetPast(_, _, lhs, rhs) => {
            first_formula_error(lhs).or_else(|| first_formula_error(rhs))
        }
        _ => None,
    }
}

/// P6 gate — returns a human-readable reason when `policy` is outside the
/// monitorable fragment (JACM-2015 safe-range fragment / VeriMon
/// `safe_formula` + `Rec_safety` for LETPAST, WITHOUT MonPoly's
/// bounded-future restriction). Called by the `timelymon` and `verify`
/// binaries before any dataflow is constructed, so unmonitorable input is a
/// clean error (exit 2) instead of a worker panic deep in plan construction.
pub fn check_monitorable(policy: &Formula) -> Result<(), String> {
    if let Some(msg) = first_formula_error(policy) {
        return Err(format!(
            "the formula did not parse into a valid syntax tree: {msg}"
        ));
    }
    monitorable(&generate_evaluation_plan(policy))
}

impl fmt::Display for Expr {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let mut s = String::new();

        match self.clone() {
            FULL => s.push_str(&"FULL"),
            EMPTY => s.push_str(&"EMPTY"),
            Expr::Fact(name, args) => {
                s.push_str(&format!("{name}({})", format_record_args(args)));
            }
            Expr::Not(lhs) => {
                s.push_str(&format!("Not({})", lhs));
            }
            Expr::Equals(var, x, bin_op) => {
                s.push_str(&format!("Equals({var} {bin_op} {})", x));
            }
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
                s.push_str(&format!("Eventually({})", lhs));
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
            MultiTemporal(ops, lhs) => {
                s.push_str(&format!("MultiTemporal({:?}, {})", ops, lhs));
            }
            TemporalConnectiveJoin(l_op, r_op, lhs, rhs) => {
                s.push_str(&format!("TemporalConnectiveJoin({:?}, {:?}, {}, {})", l_op, r_op, lhs, rhs));
            }
            TemporalConnectiveUnion(l_op, r_op, lhs, rhs) => {
                s.push_str(&format!("TemporalConnectiveUnion({:?}, {:?}, {}, {})", l_op, r_op, lhs, rhs));
            }
            TemporalConnectiveAntiJoin(l_op, r_op, lhs, rhs) => {
                s.push_str(&format!("TemporalConnectiveAntiJoin({:?}, {:?}, {}, {})", l_op, r_op, lhs, rhs));
            }
            Expr::Aggregation(result_var, agg, term, group_by, lhs) => {
                s.push_str(&format!("Aggregation({result_var} <- {agg:?} {term}; {}, {})", group_by.join(","), lhs));
            }
            OnceAgg(result_var, agg, term, group_by, lhs, _) => {
                s.push_str(&format!("OnceAgg({result_var} <- {agg:?} {term}; {}, {})", group_by.join(","), lhs));
            }
            EventuallyAgg(result_var, agg, term, group_by, lhs, _) => {
                s.push_str(&format!("EventuallyAgg({result_var} <- {agg:?} {term}; {}, {})", group_by.join(","), lhs));
            }
            SinceAgg(result_var, agg, term, group_by, lhs, rhs, _) => {
                s.push_str(&format!("SinceAgg({result_var} <- {agg:?} {term}; {}, {}, {})", group_by.join(","), lhs, rhs));
            }
            UntilAgg(result_var, agg, term, group_by, lhs, rhs, _) => {
                s.push_str(&format!("UntilAgg({result_var} <- {agg:?} {term}; {}, {}, {})", group_by.join(","), lhs, rhs));
            }
            Expr::LetSimple(name, args, lhs, rhs) => {
                s.push_str(&format!("LetSimple({name}({}), {}, {})", format_record_args(args), lhs, rhs));
            }
            Expr::LetPast(name, args, lhs, rhs) => {
                s.push_str(&format!("LetPast({name}({}), {}, {})", format_record_args(args), lhs, rhs));
            }
            ExtendVar(var1, var2, expr) => {
                s.push_str(&format!("Extend column {} with {} in {}", var1, var2, expr));
            }
            ExtendVal(var, cst, expr) => {
                s.push_str(&format!("Extend column {} with {} in {}", var, cst, expr));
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

/// Phase-2 merged-operator revival (2026-07): flag-gated routing pass for the
/// TemporalConnective{Join,Union,AntiJoin} family.
///
/// create_dataflow calls this right after optimize_evaluation_plan. With
/// `--merged-connectives` OFF (the default) it is a PURE NO-OP -- the plan is
/// returned untouched, so flag-off plans are byte-identical to the
/// pre-revival planner output (guarded by route_merged_flag_off_is_identity).
///
/// With the flag ON it rewrites exactly the conjunction / disjunction /
/// anti-join shapes the historical in-optimize productions covered before
/// they were disabled in four waves (3d92e690 2025-10-22, 0f3a1784
/// 2026-01-26, c3cf7856 2026-04-11, 19276a26/b66ea8a2 2026-04-16): a side
/// that is a unary ONCE / EVENTUALLY becomes a PastOp / FutureOp leg, any
/// other side a BaseOp leg. The TemporalConnective* lowering arms in
/// dataflow_constructor.rs are live code, so this planner pass is the only
/// enablement needed for the connectives.
///
/// Deliberately NOT hosted here: the MultiTemporal tower pass
/// (`multi_temporal()`). Its operator predates the capability/notificator
/// architecture (never downgrades, no cleaner, quadratic replay) and stays
/// uncalled until its own revival phase.
pub fn route_merged(plan: Expr, options: &OperatorOptions) -> Expr {
    if !options.get_merged_connectives() {
        return plan;
    }
    route_merged_connectives(plan)
}

/// Bottom-up rewrite mirroring optimize_evaluation_plan's recursion skeleton:
/// recurse only where optimize_cases recurses (Join / UnionJoin / Antijoin,
/// Since / Until / NegSince / NegUntil, Once / Eventually / Next / Prev,
/// Project, LetSimple) and treat as leaves exactly what optimize_cases
/// treats as leaves (Fact, Filter / NegFilter, ExtendVar / ExtendVal, the
/// aggregation nodes, LetPast, Equals / VarEquals, FULL / EMPTY). The pass
/// therefore fires on exactly the shapes the disabled productions could have
/// fired on -- no new shapes. Match-arm ORDER inside the connective arms is
/// load-bearing and copied from the historical productions: the four
/// temporal-temporal pairings first, then the base-temporal orientations.
// Routing contract (repair-lane item 3): infinite-FUTURE sides (EVENTUALLY
// [a,*)) are NOT routed to a fused leg -- SafeCleanUp pins the capability
// until EOS for them (no sound mid-stream bound exists), which is safe but
// operationally degenerate (unbounded state, all output at EOS). The match
// guards below make such sides fall through to the mixed arms, where they
// stay UNFUSED (lowered separately, fed as a BaseOp input) while a bounded
// co-side still fuses. Infinite-PAST sides (ONCE[0,*)) stay routable: their
// safe bound is the plain frontier.

// Bug 7 (2026-07-16, FIXED): fused anti-joins with an EVENTUALLY leg emitted
// spurious verdicts even in-order ('B AND NOT (EVENTUALLY [1,7] A)' fused:
// 30 verdict tps vs the oracle's 9). merged_anti_join parked/unparked its
// alpha emissions against the RAW rhs tp frontier, which for a future rhs
// does not certify absence (the witness A@j, j > i, may still be in flight).
// The operator now parks against the rhs DECIDABILITY frontier (window
// closure via safe_cut_off), mirroring the join contract: finite future
// legs are routable, infinite ones stay unfused (no mid-stream bound).
fn merged_antijoin_future_leg_routable(interval: &TimeInterval) -> bool {
    !interval.is_infinite()
}

fn route_merged_connectives(expr: Expr) -> Expr {
    match expr {
        Join(lhs, rhs) => {
            match (route_merged_connectives(*lhs), route_merged_connectives(*rhs)) {
                (Expr::Once(lhs, lhs_t), Expr::Once(rhs, rhs_t)) => TemporalConnectiveJoin(
                    OperatorTyp::PastOp(lhs_t),
                    OperatorTyp::PastOp(rhs_t),
                    lhs,
                    rhs,
                ),
                (Expr::Eventually(lhs, lhs_t), Expr::Once(rhs, rhs_t)) if !lhs_t.is_infinite() => TemporalConnectiveJoin(
                    OperatorTyp::FutureOp(lhs_t),
                    OperatorTyp::PastOp(rhs_t),
                    lhs,
                    rhs,
                ),
                (Expr::Once(lhs, lhs_t), Expr::Eventually(rhs, rhs_t)) if !rhs_t.is_infinite() => TemporalConnectiveJoin(
                    OperatorTyp::PastOp(lhs_t),
                    OperatorTyp::FutureOp(rhs_t),
                    lhs,
                    rhs,
                ),
                (Expr::Eventually(lhs, lhs_t), Expr::Eventually(rhs, rhs_t)) if !lhs_t.is_infinite() && !rhs_t.is_infinite() => {
                    TemporalConnectiveJoin(
                        OperatorTyp::FutureOp(lhs_t),
                        OperatorTyp::FutureOp(rhs_t),
                        lhs,
                        rhs,
                    )
                }
                (lhs, Expr::Once(rhs, rhs_t)) => TemporalConnectiveJoin(
                    OperatorTyp::BaseOp,
                    OperatorTyp::PastOp(rhs_t),
                    Box::new(lhs),
                    rhs,
                ),
                (lhs, Expr::Eventually(rhs, rhs_t)) if !rhs_t.is_infinite() => TemporalConnectiveJoin(
                    OperatorTyp::BaseOp,
                    OperatorTyp::FutureOp(rhs_t),
                    Box::new(lhs),
                    rhs,
                ),
                (Expr::Once(lhs, lhs_t), rhs) => TemporalConnectiveJoin(
                    OperatorTyp::PastOp(lhs_t),
                    OperatorTyp::BaseOp,
                    lhs,
                    Box::new(rhs),
                ),
                (Expr::Eventually(lhs, lhs_t), rhs) if !lhs_t.is_infinite() => TemporalConnectiveJoin(
                    OperatorTyp::FutureOp(lhs_t),
                    OperatorTyp::BaseOp,
                    lhs,
                    Box::new(rhs),
                ),
                (lhs, rhs) => Join(Box::new(lhs), Box::new(rhs)),
            }
        }
        UnionJoin(lhs, rhs) => {
            match (route_merged_connectives(*lhs), route_merged_connectives(*rhs)) {
                (Expr::Once(lhs, lhs_t), Expr::Once(rhs, rhs_t)) => TemporalConnectiveUnion(
                    OperatorTyp::PastOp(lhs_t),
                    OperatorTyp::PastOp(rhs_t),
                    lhs,
                    rhs,
                ),
                (Expr::Eventually(lhs, lhs_t), Expr::Once(rhs, rhs_t)) if !lhs_t.is_infinite() => TemporalConnectiveUnion(
                    OperatorTyp::FutureOp(lhs_t),
                    OperatorTyp::PastOp(rhs_t),
                    lhs,
                    rhs,
                ),
                (Expr::Once(lhs, lhs_t), Expr::Eventually(rhs, rhs_t)) if !rhs_t.is_infinite() => TemporalConnectiveUnion(
                    OperatorTyp::PastOp(lhs_t),
                    OperatorTyp::FutureOp(rhs_t),
                    lhs,
                    rhs,
                ),
                (Expr::Eventually(lhs, lhs_t), Expr::Eventually(rhs, rhs_t)) if !lhs_t.is_infinite() && !rhs_t.is_infinite() => {
                    TemporalConnectiveUnion(
                        OperatorTyp::FutureOp(lhs_t),
                        OperatorTyp::FutureOp(rhs_t),
                        lhs,
                        rhs,
                    )
                }
                (lhs, Expr::Once(rhs, rhs_t)) => TemporalConnectiveUnion(
                    OperatorTyp::BaseOp,
                    OperatorTyp::PastOp(rhs_t),
                    Box::new(lhs),
                    rhs,
                ),
                (lhs, Expr::Eventually(rhs, rhs_t)) if !rhs_t.is_infinite() => TemporalConnectiveUnion(
                    OperatorTyp::BaseOp,
                    OperatorTyp::FutureOp(rhs_t),
                    Box::new(lhs),
                    rhs,
                ),
                (Expr::Once(lhs, lhs_t), rhs) => TemporalConnectiveUnion(
                    OperatorTyp::PastOp(lhs_t),
                    OperatorTyp::BaseOp,
                    lhs,
                    Box::new(rhs),
                ),
                (Expr::Eventually(lhs, lhs_t), rhs) if !lhs_t.is_infinite() => TemporalConnectiveUnion(
                    OperatorTyp::FutureOp(lhs_t),
                    OperatorTyp::BaseOp,
                    lhs,
                    Box::new(rhs),
                ),
                (lhs, rhs) => UnionJoin(Box::new(lhs), Box::new(rhs)),
            }
        }
        Antijoin(lhs, rhs) => {
            match (route_merged_connectives(*lhs), route_merged_connectives(*rhs)) {
                (Expr::Once(lhs, lhs_t), Expr::Once(rhs, rhs_t)) => TemporalConnectiveAntiJoin(
                    OperatorTyp::PastOp(lhs_t),
                    OperatorTyp::PastOp(rhs_t),
                    lhs,
                    rhs,
                ),
                (Expr::Eventually(lhs, lhs_t), Expr::Once(rhs, rhs_t)) if merged_antijoin_future_leg_routable(&lhs_t) => {
                    TemporalConnectiveAntiJoin(
                        OperatorTyp::FutureOp(lhs_t),
                        OperatorTyp::PastOp(rhs_t),
                        lhs,
                        rhs,
                    )
                }
                (Expr::Once(lhs, lhs_t), Expr::Eventually(rhs, rhs_t)) if merged_antijoin_future_leg_routable(&rhs_t) => {
                    TemporalConnectiveAntiJoin(
                        OperatorTyp::PastOp(lhs_t),
                        OperatorTyp::FutureOp(rhs_t),
                        lhs,
                        rhs,
                    )
                }
                (Expr::Eventually(lhs, lhs_t), Expr::Eventually(rhs, rhs_t)) if merged_antijoin_future_leg_routable(&lhs_t)
                        && merged_antijoin_future_leg_routable(&rhs_t) => {
                    TemporalConnectiveAntiJoin(
                        OperatorTyp::FutureOp(lhs_t),
                        OperatorTyp::FutureOp(rhs_t),
                        lhs,
                        rhs,
                    )
                }
                (lhs, Expr::Once(rhs, rhs_t)) => TemporalConnectiveAntiJoin(
                    OperatorTyp::BaseOp,
                    OperatorTyp::PastOp(rhs_t),
                    Box::new(lhs),
                    rhs,
                ),
                (lhs, Expr::Eventually(rhs, rhs_t)) if merged_antijoin_future_leg_routable(&rhs_t) => TemporalConnectiveAntiJoin(
                    OperatorTyp::BaseOp,
                    OperatorTyp::FutureOp(rhs_t),
                    Box::new(lhs),
                    rhs,
                ),
                (Expr::Once(lhs, lhs_t), rhs) => TemporalConnectiveAntiJoin(
                    OperatorTyp::PastOp(lhs_t),
                    OperatorTyp::BaseOp,
                    lhs,
                    Box::new(rhs),
                ),
                (Expr::Eventually(lhs, lhs_t), rhs) if merged_antijoin_future_leg_routable(&lhs_t) => TemporalConnectiveAntiJoin(
                    OperatorTyp::FutureOp(lhs_t),
                    OperatorTyp::BaseOp,
                    lhs,
                    Box::new(rhs),
                ),
                (lhs, rhs) => Antijoin(Box::new(lhs), Box::new(rhs)),
            }
        }

        Expr::Once(lhs, interval) => Expr::Once(Box::new(route_merged_connectives(*lhs)), interval),
        Expr::Eventually(lhs, interval) => {
            Expr::Eventually(Box::new(route_merged_connectives(*lhs)), interval)
        }
        Expr::Next(lhs, interval) => Expr::Next(Box::new(route_merged_connectives(*lhs)), interval),
        Expr::Prev(lhs, interval) => Expr::Prev(Box::new(route_merged_connectives(*lhs)), interval),
        Project(vals, rhs) => Project(vals, Box::new(route_merged_connectives(*rhs))),
        Expr::Since(lhs, rhs, interval) => Expr::Since(
            Box::new(route_merged_connectives(*lhs)),
            Box::new(route_merged_connectives(*rhs)),
            interval,
        ),
        Expr::Until(lhs, rhs, interval) => Expr::Until(
            Box::new(route_merged_connectives(*lhs)),
            Box::new(route_merged_connectives(*rhs)),
            interval,
        ),
        Expr::NegSince(lhs, rhs, interval) => Expr::NegSince(
            Box::new(route_merged_connectives(*lhs)),
            Box::new(route_merged_connectives(*rhs)),
            interval,
        ),
        Expr::NegUntil(lhs, rhs, interval) => Expr::NegUntil(
            Box::new(route_merged_connectives(*lhs)),
            Box::new(route_merged_connectives(*rhs)),
            interval,
        ),
        Expr::LetSimple(pred, args, lhs, rhs) => Expr::LetSimple(
            pred,
            args,
            Box::new(route_merged_connectives(*lhs)),
            Box::new(route_merged_connectives(*rhs)),
        ),

        // Leaves, and anything optimize_cases does not recurse into, pass
        // through untouched.
        other => other,
    }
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
    // PLANNER LOWERING: a LETPAST whose alpha never references the binding is
    // not a recursion. The fixpoint it defines is alpha itself, so it is
    // exactly LET, and VeriMon's own safety calculus says so: `safe_letpast`
    // returning `Unused` is precisely "no recursive occurrence", with
    // shadowing by inner Lets already handled by the walk.
    //
    // Lowering matters beyond tidiness. The LETPAST arm wires a timely
    // feedback loop and builds every operator whose operand reads the binding
    // with its LETPAST roles, which keep the widening `By(1)` summaries and
    // route aggregations to the *_let_past operator variants. A loop that
    // carries no dependency still pins progress: any bounded claim at a late
    // fact held in the loop returns through the strict-past guard's summary
    // as `open(lo + 1)`, so the subtree's published frontier can never carry
    // a gap (measured: `[TimePoint(0), Interval(1, MAX)]` pinned for a whole
    // run). A non-recursive binding gets none of that machinery and inherits
    // the gap transparency of its body. For a genuine recursion the prefix is
    // what the fixed, timestamp-free summaries force, the best a
    // frontier-shaped release can do; the semantics allow more, since a
    // bounded-window chain breaks at a timestamp gap wider than the window's
    // end, and per key at a breaker such as `NOT A`.
    if slp(&name, args.len(), &alpha) == RecSafety::U {
        return build_let_simple(name, args, alpha, beta);
    }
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
                    let var_bound = fv.contains(&Arg::Var(var.clone()));
                    match *val.clone() {
                        Arg::Cst(c) => {
                            if var_bound {
                                // bound comparison: filter with the operator applied
                                build_filter(var, *val, lhs_expr, bin_op)
                            } else if bin_op == "=" {
                                // safe-range assignment: var := c
                                build_extend_val(var, c, lhs_expr)
                            } else {
                                // Not safe-range: flows to the P6 gate as a plan
                                // Error so both binaries reject cleanly (exit 2)
                                // instead of panicking mid-planning.
                                Error(format!(
                                    "comparison rule: `{var} {bin_op} {c:?}` — `{var}` is not bound by the left conjunct (free variables {fv:?}); a non-equality comparison over an unbound variable denotes an infinite relation"
                                ))
                            }
                        }
                        Arg::Var(var2) => {
                            let val_bound = fv.contains(&Arg::Var(var2.clone()));
                            let op_is_eq = bin_op == "=";
                            match (var_bound, val_bound) {
                                // both sides bound: comparison filter with the operator
                                (true, true) => build_filter(var, *val, lhs_expr, bin_op),
                                // exactly one side bound + equality: safe-range assignment
                                // ExtendVar(a, b) copies the existing column a into a NEW column b
                                (true, false) if op_is_eq => build_extend_var(var, var2, lhs_expr),
                                (false, true) if op_is_eq => build_extend_var(var2, var, lhs_expr),
                                _ => Error(format!(
                                    "comparison rule: `{var} {bin_op} {var2}` (left conjunct free variables {fv:?}) — both sides must be bound, unless it is an equality with exactly one bound side (a safe-range assignment)"
                                )),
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
            Formula::Equals(var, val, bin_op) => {
                let fv = free_variables(*lhs.clone());
                let val_bound = match &*val {
                    Arg::Cst(_) => true,
                    Arg::Var(v2) => fv.contains(&Arg::Var(v2.clone())),
                };
                if !fv.contains(&Arg::Var(var.clone())) || !val_bound {
                    return Error(format!(
                        "comparison rule: `NOT ({var} {bin_op} {val})` — every variable of a negated comparison must be bound by the positive conjunct (free variables {fv:?})"
                    ));
                }
                let lhs_expr = build_assignment(*lhs);
                match bin_op.as_str() {
                    // NOT (x = t): dedicated negated-equality filter
                    "=" => build_neg_filter(var, *val, lhs_expr),
                    // NOT (x op t): filter with the complement operator
                    "<" => build_filter(var, *val, lhs_expr, ">=".to_string()),
                    "<=" => build_filter(var, *val, lhs_expr, ">".to_string()),
                    ">" => build_filter(var, *val, lhs_expr, "<=".to_string()),
                    ">=" => build_filter(var, *val, lhs_expr, "<".to_string()),
                    other => panic!("Unknown comparison operator `{other}` under negation"),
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
        _ => Error(format!(
            "unsupported construct reached plan generation: {:?}",
            f
        )),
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

    /// FLAG-OFF GUARD (merged-operator revival Phase 2): with
    /// --merged-connectives absent, route_merged must be a pure no-op --
    /// produced plans stay byte-identical to today's planner output. The set
    /// covers all six candidate connective shapes (incl. an unbounded ONCE
    /// side), a nested Linear-preset join, a SINCE preset (no production
    /// exists) and a pure relational triangle.
    #[test]
    fn route_merged_flag_off_is_identity() {
        use crate::types::OperatorOptions;
        let formulas = [
            "B(x0,x1) AND (ONCE [0,7] A(x0,x1))",
            "B(x0,x1) AND (EVENTUALLY [1,7] A(x0,x1))",
            "(ONCE [0,4] A(x0,x1)) AND (EVENTUALLY [0,4] B(x0,x1))",
            "B(x0,x1) AND (NOT ONCE [0,7] A(x0,x1))",
            "(ONCE [0,4] A(x0,x1)) OR (EVENTUALLY [0,4] B(x0,x1))",
            "B(x0,x1) AND (ONCE [0,*) A(x0,x1))",
            "B(x0,x1) AND (EVENTUALLY [0,*) A(x0,x1))",
            "((ONCE [0,7] A(a,b)) AND B(b,c)) AND (ONCE [0,7] C(c,d))",
            "EXISTS b. (EXISTS a. A(a,b) SINCE [0,20) B(b,c)) SINCE [0,20) C(c,d)",
            "(A(a,b) AND B(b,c)) AND C(c,a)",
        ];
        let options = OperatorOptions::new(); // merged_connectives defaults off
        assert!(!options.get_merged_connectives());
        for f in formulas {
            let plan = optimize_evaluation_plan(generate_evaluation_plan(&parse_formula(f)));
            assert_eq!(
                route_merged(plan.clone(), &options),
                plan,
                "flag-off route_merged must be a no-op for {f}"
            );
        }
    }

    /// Flag ON: the six candidate connective shapes route to the expected
    /// TemporalConnective nodes; shapes without a production (SINCE, pure
    /// relational joins) stay untouched even with the flag set.
    #[test]
    fn route_merged_flag_on_routes_connective_shapes() {
        use crate::types::OperatorOptions;
        let mut options = OperatorOptions::new();
        options.set_merged_connectives(true);
        let route = |f: &str| {
            route_merged(
                optimize_evaluation_plan(generate_evaluation_plan(&parse_formula(f))),
                &options,
            )
        };

        match route("B(x0,x1) AND (ONCE [0,7] A(x0,x1))") {
            TemporalConnectiveJoin(OperatorTyp::BaseOp, OperatorTyp::PastOp(_), _, _) => {}
            other => panic!("expected TemporalConnectiveJoin(BaseOp, PastOp), got {other:?}"),
        }
        match route("B(x0,x1) AND (ONCE [0,*) A(x0,x1))") {
            TemporalConnectiveJoin(OperatorTyp::BaseOp, OperatorTyp::PastOp(_), _, _) => {}
            other => panic!("expected TemporalConnectiveJoin(BaseOp, PastOp[0,*)), got {other:?}"),
        }
        match route("B(x0,x1) AND (EVENTUALLY [1,7] A(x0,x1))") {
            TemporalConnectiveJoin(OperatorTyp::BaseOp, OperatorTyp::FutureOp(_), _, _) => {}
            other => panic!("expected TemporalConnectiveJoin(BaseOp, FutureOp), got {other:?}"),
        }
        match route("(ONCE [0,4] A(x0,x1)) AND (EVENTUALLY [0,4] B(x0,x1))") {
            TemporalConnectiveJoin(OperatorTyp::PastOp(_), OperatorTyp::FutureOp(_), _, _) => {}
            other => panic!("expected TemporalConnectiveJoin(PastOp, FutureOp), got {other:?}"),
        }
        match route("(ONCE [0,4] A(x0,x1)) OR (EVENTUALLY [0,4] B(x0,x1))") {
            TemporalConnectiveUnion(OperatorTyp::PastOp(_), OperatorTyp::FutureOp(_), _, _) => {}
            other => panic!("expected TemporalConnectiveUnion(PastOp, FutureOp), got {other:?}"),
        }
        match route("B(x0,x1) AND (NOT ONCE [0,7] A(x0,x1))") {
            TemporalConnectiveAntiJoin(OperatorTyp::BaseOp, OperatorTyp::PastOp(_), _, _) => {}
            other => panic!("expected TemporalConnectiveAntiJoin(BaseOp, PastOp), got {other:?}"),
        }

        // No production exists for SINCE or purely relational joins: the plan
        // must come back untouched even with the flag on.
        for f in [
            "EXISTS b. (EXISTS a. A(a,b) SINCE [0,20) B(b,c)) SINCE [0,20) C(c,d)",
            "(A(a,b) AND B(b,c)) AND C(c,a)",
        ] {
            let plan = optimize_evaluation_plan(generate_evaluation_plan(&parse_formula(f)));
            assert_eq!(route_merged(plan.clone(), &options), plan, "{f} must not route");
        }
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

    /// A comparison on an aggregation's result variable filters the
    /// aggregation's output: the result variable is bound by the aggregation.
    /// Before, the planner saw no free variables in an aggregation, rejected
    /// `c > 20` as unbound and planned `c = 20` as an assignment of a second
    /// `c` column.
    #[test]
    fn conj_plan_filters_on_aggregation_result() {
        let agg = parse_formula("c <- CNT x; y P(x,y)");
        for op in [">", "<", "="] {
            let f = parse_formula(&format!("(c <- CNT x; y P(x,y)) AND c {op} 20"));
            let expected = build_filter(
                "c".to_string(),
                Cst(Int(20)),
                build_assignment(agg.clone()),
                op.to_string(),
            );
            test_bool_formula(f.clone(), expected);
            assert_eq!(check_monitorable(&f), Ok(()), "`c {op} 20` must be monitorable");
        }
        // group-by variables are bound as well
        let f = parse_formula("(c <- CNT x; y P(x,y)) AND y > 3");
        assert_eq!(
            generate_evaluation_plan(&f),
            build_filter("y".to_string(), Cst(Int(3)), build_assignment(agg.clone()), ">".to_string())
        );
        // the aggregated variable is not free in the aggregation's output
        let f = parse_formula("(c <- CNT x; y P(x,y)) AND x > 3");
        assert!(check_monitorable(&f).is_err());
        // AND NOT on the result variable filters as well
        let f = parse_formula("(c <- CNT x; y P(x,y)) AND NOT c = 20");
        assert_eq!(check_monitorable(&f), Ok(()));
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

    /// PLANNER LOWERING: a LETPAST whose alpha never references the binding
    /// is exactly LET (safe_letpast = Unused), so it must not get the feedback
    /// loop, the `is_in_let_past` operator variants, or the loop's progress
    /// pin. A genuinely recursive one must keep all three.
    #[test]
    fn nonrecursive_letpast_lowers_to_let_simple() {
        use crate::parser::formula_syntax_tree::{build_fact, build_let_past, build_once, build_disj};
        // degenerate: alpha = A(x,y), never mentions rec
        let f = build_let_past(
            "rec",
            vec![Arg::Var("x".into()), Arg::Var("y".into())],
            build_fact("A", vec!["x", "y"]),
            build_fact("rec", vec!["x", "y"]),
        );
        assert!(
            matches!(generate_evaluation_plan(&f), Expr::LetSimple(..)),
            "a non-recursive LETPAST must lower to LET"
        );

        // genuine: alpha references rec under a strict-past guard
        let g = build_let_past(
            "rec",
            vec![Arg::Var("x".into()), Arg::Var("y".into())],
            build_disj(
                build_fact("B", vec!["x", "y"]),
                build_once(build_fact("rec", vec!["x", "y"]), TimeInterval::new(1, TS::new(3))),
            ),
            build_fact("rec", vec!["x", "y"]),
        );
        assert!(
            matches!(generate_evaluation_plan(&g), Expr::LetPast(..)),
            "a genuinely recursive LETPAST must keep the loop"
        );

        // shadowed: the only `rec` occurrences in alpha sit under an inner LET
        // binding the same (name, arity), so the OUTER binding is unused
        let h = build_let_past(
            "rec",
            vec![Arg::Var("x".into()), Arg::Var("y".into())],
            crate::parser::formula_syntax_tree::build_let_simple(
                "rec",
                vec![Arg::Var("x".into()), Arg::Var("y".into())],
                build_fact("A", vec!["x", "y"]),
                build_fact("rec", vec!["x", "y"]),
            ),
            build_fact("rec", vec!["x", "y"]),
        );
        assert!(
            matches!(generate_evaluation_plan(&h), Expr::LetSimple(..)),
            "occurrences shadowed by an inner Let do not make the outer binding recursive"
        );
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

    /// A plan prints every node under its own name with its operands: an
    /// EVENTUALLY as Eventually, not as Until, and the facts, aggregations and
    /// merged connectives a message names too.
    #[test]
    fn a_plan_prints_every_node_by_its_name() {
        use crate::types::OperatorOptions;
        let plan = |f: &str| optimize_evaluation_plan(generate_evaluation_plan(&parse_formula(f))).to_string();
        let eventually = plan("B(x0,x1) AND (EVENTUALLY [1,7] A(x0,x1))");
        assert!(eventually.contains("Eventually(A(x0,x1))") && !eventually.contains("Until"), "{eventually}");
        let aggregation = plan("z <- CNT x0; x1 (A(x0,x1))");
        assert!(aggregation.starts_with("Aggregation(z <- Cnt x0; x1, A(x0,x1)"), "{aggregation}");
        let mut options = OperatorOptions::new();
        options.set_merged_connectives(true);
        let merged = route_merged(
            optimize_evaluation_plan(generate_evaluation_plan(&parse_formula("B(x0,x1) AND (ONCE [0,7] A(x0,x1))"))),
            &options,
        )
        .to_string();
        assert!(merged.starts_with("TemporalConnectiveJoin(") && merged.contains("A(x0,x1)"), "{merged}");
    }
}
