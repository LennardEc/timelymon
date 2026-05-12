use crate::operators::aggregation::aggregation::{get_group_by_indices, get_term_index};
use crate::operators::non_temporal_shared_functions::{get_wanted_indices, split_keys};
use crate::operators::source::source::is_simple_mode;
use crate::parser::formula_syntax_tree::{Arg, Constant};
use crate::parser::signature_parser::SigType::{FLOAT, INT, STRING};
use crate::parser::signature_parser::{parse_signature, SigType};
use crate::types::extract_base_blue_prints;
use crate::Expr;
use crate::Expr::Fact;
use std::collections::{HashMap, HashSet};
use std::iter::zip;

pub struct TypeSystem {
    pred_to_sig: HashMap<String, Vec<SigType>>,
}

impl TypeSystem {
    pub fn build_type_system(sig_file: Option<String>) -> Self {
        if let None = sig_file {
            return TypeSystem {
                pred_to_sig: HashMap::new(),
            };
        } else {
            if let Some(list) = parse_signature(sig_file.unwrap()) {
                TypeSystem {
                    pred_to_sig: HashMap::from_iter(list),
                }
            } else {
                TypeSystem {
                    pred_to_sig: HashMap::new(),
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
        fn _inner(
            let_past_map: HashSet<Expr>,
            expr: Expr,
            base_to_expr: HashMap<Expr, Vec<SigType>>,
        ) -> (Vec<String>, Option<Vec<SigType>>) {
            match expr.clone() {
                Expr::FULL | Expr::EMPTY => (vec![], Some(vec![])),
                Expr::Fact(_, args) => {
                    if let_past_map.contains(&expr) {
                        (vec_arg_to_attrs(args), None)
                    } else {
                        let (attrs, sig) =
                            fit_sig_args(args.clone(), base_to_expr.get(&expr).unwrap().clone());
                        (attrs, Some(sig))
                    }
                }

                Expr::Join(lhs, rhs) => {
                    let (lhs_attrs, lhs_sig) =
                        _inner(let_past_map.clone(), *lhs, base_to_expr.clone());
                    let (rhs_attrs, rhs_sig) = _inner(let_past_map, *rhs, base_to_expr);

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
                    let (_, _) = _inner(let_past_map, *rhs, base_to_expr);
                    (lhs_attrs, lhs_sig)
                }

                Expr::LetPast(name, args, alpha, beta)
                | Expr::LetSimple(name, args, alpha, beta) => {
                    let mut new_let_past_map = let_past_map.clone();
                    new_let_past_map.insert(Fact(name.clone(), args.clone()));

                    let (_, lhs_sig) =
                        _inner(new_let_past_map.clone(), *alpha, base_to_expr.clone());

                    let inferred_fact = Fact(name, args);
                    let mut base_to_expr = base_to_expr;
                    base_to_expr.insert(inferred_fact.clone(), lhs_sig.unwrap());

                    let mut let_past_map = let_past_map;
                    let_past_map.remove(&inferred_fact);
                    _inner(let_past_map, *beta, base_to_expr)
                }

                Expr::Aggregation(_, _, term_var, group_by, lhs)
                | Expr::OnceAgg(_, _, term_var, group_by, lhs, _)
                | Expr::EventuallyAgg(_, _, term_var, group_by, lhs, _)
                | Expr::SinceAgg(_, _, term_var, group_by, _, lhs, _)
                | Expr::UntilAgg(_, _, term_var, group_by, _, lhs, _) => {
                    let (attrs, sig) = _inner(let_past_map, *lhs, base_to_expr);
                    let term_index = get_term_index(&attrs, term_var.clone()).unwrap();
                    if sig.is_none() {
                        (attrs, None)
                    } else {
                        let sig = sig.unwrap();
                        let group_by_indices = get_group_by_indices(&attrs, &group_by);
                        let mut new_sig = split_keys(sig.clone(), &group_by_indices).0;
                        new_sig.insert(0, sig[term_index].clone());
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

        let mut base = extract_base_blue_prints(expr.clone());
        base.retain(|expr| {
            if let Fact(n, vs) = expr {
                !(n.clone() == pred_name.clone() && vs.len() == args.len())
            } else {
                true
            }
        });

        _inner(HashSet::from([Fact(pred_name, args)]), expr, base_to_expr)
            .1
            .unwrap()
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
    let mut vars = HashSet::new();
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
    let mut vars = HashSet::new();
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
    indices.iter().map(|i| sig[*i].clone()).collect()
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
    use std::collections::HashMap;

    #[test]
    fn let_past_test() {
        let q_type = vec![INT, STRING];
        let mut t = TypeSystem {
            pred_to_sig: HashMap::from([("Q".to_string(), q_type.clone())]),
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
            HashMap::from([(q_fact.clone(), q_type)]),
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
            pred_to_sig: HashMap::from([("Q".to_string(), q_type.clone())]),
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
            HashMap::from([(q_fact.clone(), q_type)]),
        );
        println!("Infered type {:?}", x);
    }
}
