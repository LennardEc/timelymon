use std::collections::{HashMap, HashSet};
use timely::dataflow::{Scope, Stream};
use timely::dataflow::channels::pact::{Exchange};
use timely::dataflow::operators::{FrontierNotificator};
use crate::{Expr};
use crate::constants::calculate_hash;
use crate::dataflow_constructor::dataflow_constructor::{is_simple_mode, match_vars, MonitorStream, new_split_fact};
use crate::Formula;
use crate::operators::operator_templates::general_operators_template::unary_frontier_n_out;
use crate::parser::formula_syntax_tree::{Arg, Constant};
use crate::parser::formula_syntax_tree::Arg::{Cst, Var};
use crate::types::{TDataTime};
use crate::types::TDataTime::{TimePoint};
use crate::types::TransmissionRange::Single;

pub trait SourceBase<G: Scope<Timestamp = TDataTime>> {
    fn source_base(&self, blue_prints: Vec<Expr>) -> HashMap<Expr, MonitorStream<G>>;
}

impl<G: Scope<Timestamp = TDataTime>> SourceBase<G> for Stream<G, Formula> {
    fn source_base(&self, blue_print: Vec<Expr>) -> HashMap<Expr, MonitorStream<G>> {
        let mut expr_to_output = HashMap::new();
        let exchange = Exchange::new(move |event|
            if let Formula::Fact(name,_) = event { calculate_hash(&name) } else { calculate_hash(event) }
        );

        if blue_print.is_empty() { return HashMap::new() }

        // initialize all prints
        let mut dedup_blue = HashSet::with_capacity(blue_print.len());
        for b in blue_print.clone() { dedup_blue.insert(b); }

        let mut new_blue_prints: HashMap<String, HashMap<usize, (Vec<(Expr, usize)>, Vec<(Expr, usize)>)>> = HashMap::new();
        let mut expr_to_id = Vec::new();
        let mut i = 0usize;
        for blue in dedup_blue.iter() {
            if let Expr::Fact(name, args) = blue.clone() {
                if new_blue_prints.contains_key(&name) {
                    let mut inner_map = new_blue_prints.get_mut(&name).unwrap();
                    if inner_map.contains_key(&args.len()) {
                        let mut tup = inner_map.get_mut(&args.len()).unwrap();
                        if is_simple_mode(args.clone()) {
                            if tup.0.is_empty() {
                                tup.0.push((blue.clone(), i));
                                expr_to_id.push((blue.clone(), i));
                                i += 1;
                            } else { expr_to_id.push((blue.clone(), tup.0[0].1)); }
                        } else {
                            tup.1.push((blue.clone(), i));
                            expr_to_id.push((blue.clone(), i));
                            i += 1;
                        }
                    } else {
                        inner_map.insert(args.len(), if is_simple_mode(args.clone()) { (vec![(blue.clone(), i)], vec![]) } else { (vec![], vec![(blue.clone(), i)]) });
                        expr_to_id.push((blue.clone(), i));
                        i += 1;
                    }
                } else {
                    let mut inner_map = HashMap::new();
                    inner_map.insert(args.len(), if is_simple_mode(args.clone()) { (vec![(blue.clone(), i)], vec![]) } else {(vec![], vec![(blue.clone(), i)])});
                    new_blue_prints.insert(name, inner_map);
                    expr_to_id.push((blue.clone(), i));
                    i += 1;
                }
            }
        }

        // create blue print to output handle
        let outputs = unary_frontier_n_out(self,exchange,"Source Base Stream", i, move |_cap, _info| {
            let mut notifier = FrontierNotificator::default();
            let mut stash: HashMap<usize, HashSet<Formula>> = HashMap::new();

            move |input, mut outputs| {
                input.for_each(|time, data| {
                    notifier.notify_at(time.delayed(&time));
                    let tp_opt = if let TimePoint(x) = time.time() { Some(x) } else { None };
                    if data.len() == 0 { return; }

                    for d in data.iter() {
                        if let Formula::Fact(name, vec) = d.clone() {
                            if let Some(inner_map) = new_blue_prints.get(&name) {
                                if let Some((simple, complex)) = inner_map.get(&vec.len()) {
                                    for (_, output_id) in simple {
                                        if let Some(tp) = tp_opt {
                                            let mut tmp = Vec::with_capacity(vec.len());
                                            for v in vec.clone() {
                                                if let Cst(x) = v { tmp.push(x) }
                                            }

                                            if stash.contains_key(&tp) {
                                                if !stash.entry(*tp).or_default().contains(d) {
                                                    stash.entry(*tp).or_default().insert(d.clone());
                                                    outputs[*output_id].session(&time).give(vec![(tmp, vec![Single(*tp)])]);
                                                }
                                            } else {
                                                let mut tmp1 = HashSet::with_capacity(8);
                                                tmp1.insert(d.clone());
                                                stash.insert(*tp, tmp1);
                                                outputs[*output_id].session(&time).give(vec![(tmp, vec![Single(*tp)])]);
                                            }
                                        }
                                    }

                                    for (expr, output_id) in complex {
                                        let args = new_split_fact(expr).1;
                                        if let Some(mapping) = match_vars(args.clone(), vec.clone()) {
                                            let mut duplicates : HashSet<Arg> = HashSet::new();
                                            let mut new_vars: Vec<Constant> = Vec::with_capacity(vec.len());
                                            for arg in &args {
                                                if let Var(_) = arg {
                                                    if let Some(res) = mapping.get(arg) {
                                                        if let Cst(x) = res {
                                                            if !duplicates.contains(arg) {
                                                                new_vars.push(x.clone());
                                                                duplicates.insert(arg.clone());
                                                            }
                                                        }
                                                    }
                                                }
                                            }

                                            if let Some(tp) = tp_opt {
                                                if stash.contains_key(&tp) {
                                                    if !stash.entry(*tp).or_default().contains(d) {
                                                        stash.entry(*tp).or_default().insert(d.clone());
                                                        outputs[*output_id].session(&time).give(vec![(new_vars, vec![Single(*tp)])]);
                                                    }
                                                } else {
                                                    let mut tmp = HashSet::with_capacity(8);
                                                    tmp.insert(d.clone());
                                                    stash.insert(*tp, tmp);
                                                    outputs[*output_id].session(&time).give(vec![(new_vars, vec![Single(*tp)])]);
                                                }
                                            }
                                        }
                                    }

                                }
                            }
                        }
                    }
                });

                notifier.for_each(&[input.frontier()], |time, _| {
                    if let TimePoint(tp) = time.time() {
                        stash.remove(&tp);
                    }
                });
            }
        });

        for (expr, i) in expr_to_id.clone() {
            expr_to_output.insert(expr, outputs[i].clone());
        }

        expr_to_output
    }
}

pub fn extract_base_blue_prints(plan: Expr) -> Vec<Expr> {
    let mut res = Vec::new();
    extract_base(plan, &mut res);
    res
}

fn extract_base(plan: Expr, x: &mut Vec<Expr>) {
    match plan {
        Expr::Fact(_, _) => {
            x.push(plan)
        }

        Expr::Join(lhs, rhs) | Expr::UnionJoin(lhs, rhs)
        | Expr::Antijoin(lhs, rhs) | Expr::Since(lhs, rhs, _) |
        Expr::Until(lhs, rhs, _) | Expr::NegSince(lhs, rhs, _)
        | Expr::NegUntil(lhs, rhs, _) => {
            extract_base(*lhs, x);
            extract_base(*rhs, x)
        }

        Expr::LetPast(name, args, alpha, beta) |
        Expr::LetSimple(name, args, alpha, beta) => {
            let mut tmp_res = Vec::new();
            extract_base(*alpha, x);
            extract_base(*beta,  &mut tmp_res);
            tmp_res.retain(|expr| {
                match expr.clone() {
                    Expr::Fact(n, vs) => {
                        !(n == name && vs.len() == args.len())
                    }
                    _ => { true }
                }});
            x.append(&mut tmp_res);
        }

        Expr::Not(lhs) | Expr::Once(lhs, _)
        | Expr::Eventually(lhs, _) | Expr::Next(lhs, _) | Expr::Prev(lhs, _) => {
            extract_base(*lhs, x)
        }

        Expr::Project(_, lhs) | Expr::Extend(_, _, lhs) |
        Expr::Filter(_, _, lhs) | Expr::NegFilter(_, _, lhs) => {
            extract_base(*lhs, x)
        }

        Expr::FULL | Expr::EMPTY | Expr::VarEquals(_, _) |
        Expr::Error(_) | Expr::Equals(_, _)=> {}
    }
}