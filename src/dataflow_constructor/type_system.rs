use crate::operators::aggregation::aggregation::{get_group_by_indices, get_term_index};
use crate::operators::non_temporal_shared_functions::{get_wanted_indices, split_keys};
use crate::operators::source::source::is_simple_mode;
use crate::parser::formula_syntax_tree::{AggFunc, Arg, Constant};
use crate::parser::signature_parser::SigType::{FLOAT, INT, STRING};
use crate::parser::signature_parser::{parse_signature, SigType};
use crate::Expr;
use crate::Expr::Fact;
use crate::building_blocks::fast_hash::{FastMap as HashMap, FastSet as HashSet};
use std::iter::zip;

pub struct TypeSystem {
    pred_to_sig: HashMap<String, Vec<SigType>>,
}

impl TypeSystem {
    pub fn build_type_system(sig_file: Option<String>) -> Self {
        if let None = sig_file {
            return TypeSystem {
                pred_to_sig: HashMap::default(),
            };
        } else {
            if let Some(list) = parse_signature(sig_file.unwrap()) {
                TypeSystem {
                    pred_to_sig: HashMap::from_iter(list),
                }
            } else {
                TypeSystem {
                    pred_to_sig: HashMap::default(),
                }
            }
        }
    }

    pub fn type_pred(&mut self, name: String, length: usize) -> Vec<SigType> {
        if self.pred_to_sig.is_empty() {
            vec![INT; length]
        } else {
            if let Some(types) = self.pred_to_sig.get(&name) {
                types.clone()
            } else {
                panic!("Predicate not in Signature {}/{}", name, length);
            }
        }
    }

    pub fn infuse_signature(&mut self, exprs: Vec<Expr>) -> Vec<(Vec<SigType>, Expr)> {
        if self.pred_to_sig.is_empty() {
            exprs
                .iter()
                .map(|expr| {
                    let (name, args) = expr.get_fact();
                    (self.type_pred(name, args.len()), expr.clone())
                })
                .collect()
        } else {
            exprs
                .iter()
                .map(|expr| {
                    let (name, args) = expr.get_fact();
                    let sig = self.type_pred(name, args.len());
                    if is_simple_mode(args.clone()) {
                        (sig, expr.clone())
                    } else {
                        (fit_sig(args.clone(), sig.clone()), expr.clone())
                    }
                })
                .collect()
        }
    }

    pub fn infer_type(
        &mut self,
        pred_name: String,
        args: Vec<Arg>,
        expr: Expr,
        base_to_expr: HashMap<Expr, Vec<SigType>>,
    ) -> Vec<SigType> {
        // Let bindings are identified by (name, arity) — the same key the
        // dataflow's let_map and types.rs::extract_base use — so recursive
        // uses with renamed or reordered arguments are still recognized.
        fn _inner(
            let_past_map: HashSet<(String, usize)>,
            expr: Expr,
            base_to_expr: HashMap<Expr, Vec<SigType>>,
        ) -> (Vec<String>, Option<Vec<SigType>>) {
            match expr.clone() {
                Expr::FULL | Expr::EMPTY => (vec![], Some(vec![])),
                Expr::Fact(name, args) => {
                    if let_past_map.contains(&(name.clone(), args.len())) {
                        (vec_arg_to_attrs(args), None)
                    } else {
                        // The base map is keyed by the exact `Expr`; fall back
                        // to name+arity so a use site with renamed arguments
                        // still resolves to its predicate.
                        let sig = base_to_expr.get(&expr).cloned().or_else(|| {
                            base_to_expr
                                .iter()
                                .find_map(|(candidate, sig)| match candidate {
                                    Fact(n, a) if *n == name && a.len() == args.len() => {
                                        Some(sig.clone())
                                    }
                                    _ => None,
                                })
                        });
                        let sig = sig.unwrap_or_else(|| {
                            panic!("No signature known for predicate {}/{}", name, args.len())
                        });
                        let (attrs, sig) = fit_sig_args(args.clone(), sig);
                        (attrs, Some(sig))
                    }
                }

                Expr::Join(lhs, rhs) => {
                    let (lhs_attrs, lhs_sig) =
                        _inner(let_past_map.clone(), *lhs, base_to_expr.clone());
                    let (rhs_attrs, rhs_sig) = _inner(let_past_map, *rhs, base_to_expr);
                    agree(&lhs_attrs, &lhs_sig, &rhs_attrs, &rhs_sig);

                    if lhs_sig.is_none() || rhs_sig.is_none() {
                        if lhs_sig.is_none() {
                            let new_indicies = lhs_attrs
                                .iter()
                                .map(|lhs| {
                                    rhs_attrs
                                        .iter()
                                        .enumerate()
                                        .flat_map(
                                            |(index, rhs)| {
                                                if rhs == lhs {
                                                    Some(index)
                                                } else {
                                                    None
                                                }
                                            },
                                        )
                                        .collect::<Vec<usize>>()[0]
                                })
                                .collect::<Vec<usize>>();
                            let rhs_sig = rhs_sig.unwrap();
                            let new_sig = new_indicies
                                .iter()
                                .map(|i| rhs_sig[*i].clone())
                                .collect::<Vec<SigType>>();
                            (lhs_attrs, Some(new_sig))
                        } else {
                            (lhs_attrs, lhs_sig)
                        }
                    } else {
                        (lhs_attrs, lhs_sig)
                    }
                }
                Expr::UnionJoin(lhs, rhs) => {
                    let (lhs_attrs, lhs_sig) =
                        _inner(let_past_map.clone(), *lhs, base_to_expr.clone());
                    let (rhs_attrs, rhs_sig) = _inner(let_past_map, *rhs, base_to_expr);
                    agree(&lhs_attrs, &lhs_sig, &rhs_attrs, &rhs_sig);

                    if lhs_attrs == rhs_attrs {
                        let sig = match (lhs_sig, rhs_sig) {
                            (Some(sig), _) => sig,
                            (_, Some(sig)) => sig,
                            _ => panic!("Error"),
                        };
                        (lhs_attrs, Some(sig))
                    } else {
                        if lhs_sig.is_none() {
                            let new_indicies = lhs_attrs
                                .iter()
                                .map(|lhs| {
                                    rhs_attrs
                                        .iter()
                                        .enumerate()
                                        .flat_map(
                                            |(index, rhs)| {
                                                if rhs == lhs {
                                                    Some(index)
                                                } else {
                                                    None
                                                }
                                            },
                                        )
                                        .collect::<Vec<usize>>()[0]
                                })
                                .collect::<Vec<usize>>();
                            let rhs_sig = rhs_sig.unwrap();
                            let new_sig = new_indicies
                                .iter()
                                .map(|i| rhs_sig[*i].clone())
                                .collect::<Vec<SigType>>();
                            (lhs_attrs, Some(new_sig))
                        } else {
                            (lhs_attrs, lhs_sig)
                        }
                    }
                }
                Expr::Antijoin(lhs, rhs) => {
                    let (lhs_attrs, lhs_sig) =
                        _inner(let_past_map.clone(), *lhs, base_to_expr.clone());
                    let (rhs_attrs, rhs_sig) = _inner(let_past_map, *rhs, base_to_expr);
                    agree(&lhs_attrs, &lhs_sig, &rhs_attrs, &rhs_sig);
                    (lhs_attrs, lhs_sig)
                }

                Expr::LetPast(name, args, alpha, beta) => {
                    // Recursive Let: alpha is typed WITH the binding in scope
                    // (any same-name+arity use, however its arguments are
                    // renamed or reordered, is the recursion).
                    let let_key = (name.clone(), args.len());
                    let mut alpha_scope = let_past_map.clone();
                    alpha_scope.insert(let_key.clone());
                    let (_, lhs_sig) = _inner(alpha_scope, *alpha.clone(), base_to_expr.clone());

                    // The binding hides any outer predicate of its name and arity.
                    let mut base_to_expr = base_to_expr;
                    base_to_expr.retain(|e, _| {
                        !matches!(e, Fact(n, a) if *n == name && a.len() == args.len())
                    });
                    base_to_expr.insert(Fact(name, args), lhs_sig.unwrap());

                    let mut let_past_map = let_past_map;
                    let_past_map.remove(&let_key);
                    // Alpha once more with the binding's types: each recursive
                    // use now meets what it is joined with, as in VeriMon.
                    _inner(let_past_map.clone(), *alpha, base_to_expr.clone());
                    _inner(let_past_map, *beta, base_to_expr)
                }
                Expr::LetSimple(name, args, alpha, beta) => {
                    // Non-recursive Let: inside alpha the name still refers to
                    // the outer scope, so alpha is typed WITHOUT the binding.
                    let (_, lhs_sig) = _inner(let_past_map.clone(), *alpha, base_to_expr.clone());

                    let let_key = (name.clone(), args.len());
                    let mut base_to_expr = base_to_expr;
                    base_to_expr.insert(Fact(name, args), lhs_sig.unwrap());

                    let mut let_past_map = let_past_map;
                    let_past_map.remove(&let_key);
                    _inner(let_past_map, *beta, base_to_expr)
                }

                Expr::Aggregation(_, agg_f, term_var, group_by, lhs)
                | Expr::OnceAgg(_, agg_f, term_var, group_by, lhs, _)
                | Expr::EventuallyAgg(_, agg_f, term_var, group_by, lhs, _)
                | Expr::SinceAgg(_, agg_f, term_var, group_by, _, lhs, _)
                | Expr::UntilAgg(_, agg_f, term_var, group_by, _, lhs, _) => {
                    let (attrs, sig) = _inner(let_past_map, *lhs, base_to_expr);
                    let term_index = get_term_index(&attrs, term_var.clone()).unwrap();
                    if sig.is_none() {
                        (attrs, None)
                    } else {
                        let sig = sig.unwrap();
                        // SUM/AVG/MED are undefined on a string column; the dataflow
                        // builder's decide_default_type otherwise aborts a worker deep
                        // inside construction. Reject here so the main-thread pre-flight
                        // (preflight_type_check) turns it into a clean exit-2 diagnostic.
                        if matches!(agg_f, AggFunc::Sum | AggFunc::Avg | AggFunc::Med)
                            && sig[term_index] == STRING
                        {
                            panic!(
                                "aggregation {:?} is undefined on the string column bound to '{}'",
                                agg_f, term_var
                            );
                        }
                        let group_by_indices = get_group_by_indices(&attrs, &group_by);
                        let mut new_sig = split_keys(sig.clone(), &group_by_indices).0;
                        new_sig
                            .insert(0, aggregation_result_type(sig[term_index].clone(), &agg_f));
                        (attrs, Some(new_sig))
                    }
                }

                Expr::Since(_, rhs, _)
                | Expr::Until(_, rhs, _)
                | Expr::NegSince(_, rhs, _)
                | Expr::NegUntil(_, rhs, _) => _inner(let_past_map, *rhs, base_to_expr),

                Expr::Not(lhs)
                | Expr::Once(lhs, _)
                | Expr::Eventually(lhs, _)
                | Expr::Next(lhs, _)
                | Expr::Prev(lhs, _)
                | Expr::Filter(_, _, lhs, _)
                | Expr::NegFilter(_, _, lhs) => _inner(let_past_map, *lhs, base_to_expr),

                // cutting the signature and attrs
                Expr::Project(vars, lhs) => {
                    let (at, sig) = _inner(let_past_map, *lhs, base_to_expr);
                    let new_attrs = get_wanted_indices(&at, &vars).1;
                    if sig.is_none() {
                        (new_attrs, None)
                    } else {
                        let sig = sig.unwrap();
                        let new_sig = get_wanted_indices(&at, &vars)
                            .0
                            .iter()
                            .map(|i| sig[*i].clone())
                            .collect::<Vec<SigType>>();
                        (new_attrs, Some(new_sig))
                    }
                }

                Expr::ExtendVar(old, new, lhs) => {
                    let (attr, sig) = _inner(let_past_map, *lhs, base_to_expr);
                    let mut new_attrs = attr.clone();
                    new_attrs.push(new);
                    if sig.is_none() {
                        (new_attrs, None)
                    } else {
                        let mut target_index = 0;
                        for (ind, fv) in attr.into_iter().enumerate() {
                            if fv == old {
                                target_index = ind;
                                break;
                            }
                        }
                        let sig = sig.unwrap().clone();
                        let mut new_sig = sig.clone();
                        new_sig.push(sig[target_index].clone());
                        (new_attrs, Some(new_sig))
                    }
                }

                Expr::ExtendVal(var, val, lhs) => {
                    let (attr, sig) = _inner(let_past_map, *lhs, base_to_expr);
                    let mut new_attr = attr.clone();
                    new_attr.push(var);
                    if sig.is_none() {
                        (new_attr, None)
                    } else {
                        let mut new_sig = sig.unwrap().clone();
                        let new = constant_to_type(Arg::Cst(val));
                        new_sig.push(new);
                        (new_attr, Some(new_sig))
                    }
                }

                _ => panic!("Unhandled {}", expr),
            }
        }

        _inner(
            HashSet::from_iter([(pred_name, args.len())]),
            expr,
            base_to_expr,
        )
        .1
        .unwrap()
    }
}

/// A variable both sides of a join, union or anti-join bind has one type, as
/// VeriMon's type check requires; otherwise the plan is refused (the
/// pre-flight turns the panic into an exit-2 diagnostic).
fn agree(
    lhs_attrs: &[String],
    lhs_sig: &Option<Vec<SigType>>,
    rhs_attrs: &[String],
    rhs_sig: &Option<Vec<SigType>>,
) {
    let (Some(lhs_sig), Some(rhs_sig)) = (lhs_sig, rhs_sig) else {
        return;
    };
    for (var, lhs_type) in zip(lhs_attrs, lhs_sig) {
        if let Some(rhs_type) = rhs_attrs
            .iter()
            .position(|v| v == var)
            .and_then(|i| rhs_sig.get(i))
        {
            if rhs_type != lhs_type {
                panic!(
                    "the variable '{}' has the type {:?} on one side and {:?} on the other",
                    var, lhs_type, rhs_type
                );
            }
        }
    }
}

fn vec_arg_to_attrs(args: Vec<Arg>) -> Vec<String> {
    args.iter()
        .flat_map(|arg| {
            if let Arg::Var(x) = arg {
                Some(x.clone())
            } else {
                None
            }
        })
        .collect()
}

fn fit_sig(args: Vec<Arg>, sig: Vec<SigType>) -> Vec<SigType> {
    let mut tmp_args = zip(args.clone(), sig.clone()).collect::<Vec<(Arg, SigType)>>();
    // remove constants
    tmp_args.retain(|(arg, _)| if let Arg::Cst(_) = arg { false } else { true });
    // remove duplicate occurrences
    let mut vars = HashSet::default();
    tmp_args.retain(|(arg, _)| {
        if vars.contains(arg) {
            false
        } else {
            vars.insert(arg.clone())
        }
    });
    tmp_args.iter().map(|(_, sig)| sig.clone()).collect()
}

fn fit_sig_args(args: Vec<Arg>, sig: Vec<SigType>) -> (Vec<String>, Vec<SigType>) {
    let mut tmp_args = zip(args.clone(), sig.clone()).collect::<Vec<(Arg, SigType)>>();
    // remove constants
    tmp_args.retain(|(arg, _)| if let Arg::Cst(_) = arg { false } else { true });
    // remove duplicate occurrences
    let mut vars = HashSet::default();
    tmp_args.retain(|(arg, _)| {
        if vars.contains(arg) {
            false
        } else {
            vars.insert(arg.clone())
        }
    });

    let tmp: (Vec<String>, Vec<SigType>) = tmp_args
        .iter()
        .map(|(arg, sig)| {
            if let Arg::Var(s) = arg {
                (s.clone(), sig.clone())
            } else {
                panic!("Cst survived")
            }
        })
        .collect::<Vec<(String, SigType)>>()
        .into_iter()
        .unzip();
    tmp
}

pub fn get_reordered_signature(indices: Vec<usize>, sig: Vec<SigType>) -> Vec<SigType> {
    // `indices` is the scatter map of the let operators' `Scatter`
    // (alpha column i moves TO position indices[i]). The signature must be
    // scattered identically; gathering `sig[indices[i]]` applies the INVERSE
    // permutation and mistypes every column of any non-involution reordering
    // (e.g. a 3-cycle Let head) while coinciding with the data path only on
    // identities and swaps.
    let mut new_sig = vec![INT; indices.len()];
    for (sig_type, index) in zip(sig, indices.iter()) {
        new_sig[*index] = sig_type;
    }
    new_sig
}

// Result-column type of an aggregation. CNT counts (INT regardless of the
// aggregated term: AggrCnt::extract returns Int); AVG and MED divide, and
// `Constant::div` yields Flt even for Int/Int, so their results are always
// FLOAT; SUM/MIN/MAX stay in the term's own type (SUM over STRING remains
// invalid and is still rejected by `decide_default_type`).
pub fn aggregation_result_type(term_type: SigType, agg_fn: &AggFunc) -> SigType {
    match agg_fn {
        AggFunc::Cnt => INT,
        AggFunc::Avg | AggFunc::Med => FLOAT,
        AggFunc::Sum | AggFunc::Min | AggFunc::Max => term_type,
    }
}

pub fn merge_signature(
    lhs: Vec<String>,
    lhs_sig: Vec<SigType>,
    rhs: Vec<String>,
    rhs_sig: Vec<SigType>,
) -> Vec<SigType> {
    let mut result = lhs_sig.clone();
    for (i, r) in rhs.iter().enumerate() {
        if !lhs.contains(&r.clone()) {
            result.push(rhs_sig[i].clone());
        }
    }
    result
}

pub fn constant_to_type(arg: Arg) -> SigType {
    match arg {
        Arg::Cst(cst) => match cst {
            Constant::Int(_) => INT,
            Constant::Str(_) => STRING,
            Constant::Flt(_) => FLOAT,
        },
        Arg::Var(_) => STRING,
    }
}

#[cfg(test)]
mod tests {
    use crate::dataflow_constructor::type_system::TypeSystem;
    use crate::parser::formula_syntax_tree::{AggFunc, Arg};
    use crate::parser::signature_parser::SigType::{INT, STRING};
    use crate::timeunits::TimeInterval;
    use crate::Expr::Fact;
    use crate::{Expr, TS};
    use crate::building_blocks::fast_hash::FastMap as HashMap;

    #[test]
    fn let_past_test() {
        let q_type = vec![INT, STRING];
        let mut t = TypeSystem {
            pred_to_sig: HashMap::from_iter([("Q".to_string(), q_type.clone())]),
        };

        let q_fact = Expr::Fact(
            "Q".to_string(),
            vec![Arg::Var("x".to_string()), Arg::Var("y".to_string())],
        );

        let p_name = "P".to_string();
        let p_arg = vec![Arg::Var("y".to_string()), Arg::Var("x".to_string())];
        let p_fact = Fact("P".to_string(), p_arg.clone());

        let alpha = Expr::LetPast(
            p_name.clone(),
            p_arg.clone(),
            Box::new(Expr::UnionJoin(
                Box::new(Expr::Once(
                    Box::new(p_fact.clone()),
                    TimeInterval::new(1, TS::FINITE(10)),
                )),
                Box::new(q_fact.clone()),
            )),
            Box::new(p_fact),
        );

        let x = t.infer_type(
            p_name,
            p_arg,
            alpha,
            HashMap::from_iter([(q_fact.clone(), q_type)]),
        );
        println!("Infered type {:?}", x);
    }

    #[test]
    fn aggregation_test() {
        let q_type = vec![STRING, STRING];
        let q_fact = Fact(
            "Q".to_string(),
            vec![Arg::Var("x".to_string()), Arg::Var("y".to_string())],
        );
        let mut t = TypeSystem {
            pred_to_sig: HashMap::from_iter([("Q".to_string(), q_type.clone())]),
        };

        let alpha = Expr::Aggregation(
            "X".to_string(),
            AggFunc::Max,
            "x".to_string(),
            vec![],
            Box::new(q_fact.clone()),
        );

        let x = t.infer_type(
            "".to_string(),
            vec![],
            alpha,
            HashMap::from_iter([(q_fact.clone(), q_type)]),
        );
        println!("Infered type {:?}", x);
    }
}
