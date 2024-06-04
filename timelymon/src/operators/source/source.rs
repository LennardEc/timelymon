use std::collections::{HashMap, HashSet};
use timely::dataflow::{Scope, Stream};
use timely::dataflow::channels::pact::{Exchange};
use timely::dataflow::operators::{FrontierNotificator};
use ::{Expr};
use constants::calculate_hash;
use dataflow_constructor::dataflow_constructor::{is_simple_mode, match_vars, new_split_fact};
use Formula;
use operators::operator_templates::unary_frontier_n_out;
use parser::formula_syntax_tree::{Arg, Constant};
use parser::formula_syntax_tree::Arg::{Cst, Var};
use types::{Record, TDataTime};
use types::TDataTime::{TimePoint};

pub trait SourceBase<G: Scope<Timestamp = TDataTime>> {
    fn source_base(&self, blue_prints: Vec<Expr>) -> (HashMap<Expr, usize>, Vec<Stream<G, Record>>);
}

impl<G: Scope<Timestamp = TDataTime>> SourceBase<G> for Stream<G, Formula> {
    fn source_base(&self, blue_print: Vec<Expr>) -> (HashMap<Expr, usize>, Vec<Stream<G, Record>>) {
        let mut expr_to_output = HashMap::new();
        let mut blue_prints : HashMap<String, Vec<(bool, Expr, usize, usize)>> = HashMap::new();
        let exchange = Exchange::new(move |event|
            if let Formula::Fact(name,_) = event {
                calculate_hash(&name)
            } else {
                calculate_hash(event)
            }
        );

        if blue_print.is_empty() {
            return (HashMap::new(), Vec::new())
        }

        // initialize all prints
        for (i, blue) in blue_print.iter().enumerate() {
            if let Expr::Fact(name, args) = blue.clone() {
                expr_to_output.insert(blue.clone(), i);
                //println!("{:?} -> {:?}", name, blue);
                let simple = is_simple_mode(args.clone());
                blue_prints.entry(name).or_insert_with(|| Vec::new()).push((simple, blue.clone(), 0, i));
            }
        }

        // create blue print to output handle
        let output = unary_frontier_n_out(self, blue_print.len(),"Source Base Stream", exchange, move |_cap, _info| {
            let mut notifier = FrontierNotificator::new();
            let mut stash: HashMap<usize, HashSet<Formula>> = HashMap::new();

            move |input, mut outputs| {
                input.for_each(|time, data| {
                    notifier.notify_at(time.delayed(&time));
                    let tp_opt = if let TimePoint(x) = time.time() { Some(x) } else { None };
                    if tp_opt.is_none() {
                        for output in outputs.iter_mut() {
                            output.session(&time).give(vec![]);
                        }
                        return;
                    }
                    if data.len() == 0 {
                        return;
                    }

                    for d in data.iter() {
                        match d.clone() {
                            Formula::Fact(name, vec) => {
                                if let Some(blue_print) = blue_prints.get_mut(&name) {
                                    //println!("  {:?}", blue_print);
                                    for blue_print_tuple in blue_print {
                                        let (_, args) = new_split_fact(&blue_print_tuple.1);
                                        if vec.is_empty()  {
                                            blue_print_tuple.2 += 1;
                                            //println!("out");
                                            outputs[blue_print_tuple.3].session(&time).give(vec![]);
                                            break;
                                        }

                                        if blue_print_tuple.0 {
                                            //println!("simple mode");
                                            // simple mode
                                            if let Some(tp) = tp_opt {
                                                let mut tmp = Vec::with_capacity(vec.len());
                                                for v in vec {
                                                    if let Cst(x) = v { tmp.push(x) }
                                                }

                                                if stash.contains_key(&tp) {
                                                    if !stash.entry(*tp).or_default().contains(d) {
                                                        stash.entry(*tp).or_default().insert(d.clone());
                                                        blue_print_tuple.2 += 1;
                                                        //println!("out");
                                                        outputs[blue_print_tuple.3].session(&time).give(tmp);
                                                        break;
                                                    } else {
                                                        break;
                                                    }
                                                } else {
                                                    let mut tmp1 = HashSet::with_capacity(8);
                                                    tmp1.insert(d.clone());
                                                    stash.insert(*tp, tmp1);
                                                    blue_print_tuple.2 += 1;
                                                    //println!("out");
                                                    outputs[blue_print_tuple.3].session(&time).give(tmp);
                                                    break;
                                                }
                                            }
                                        } else {
                                            // not simple mode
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
                                                            blue_print_tuple.2 += 1;
                                                            //println!("out");
                                                            outputs[blue_print_tuple.3].session(&time).give(new_vars);
                                                            break;
                                                        } else {
                                                            break;
                                                        }
                                                    } else {
                                                        let mut tmp = HashSet::with_capacity(8);
                                                        tmp.insert(d.clone());
                                                        stash.insert(*tp, tmp);
                                                        blue_print_tuple.2 += 1;
                                                        //println!("out");
                                                        outputs[blue_print_tuple.3].session(&time).give(new_vars);
                                                        break;
                                                    }
                                                }
                                            }
                                        }
                                    }
                                }
                                //println!("");
                            }
                            _ => {}
                        }
                    }
                });

                notifier.for_each(&[input.frontier()], |time, _inf| {
                    if let TimePoint(tp) = time.time() {
                        stash.remove(&tp);

                        // reorder blue prints by sorting after key.2
                        for (_, tup) in blue_prints.iter_mut() {
                            tup.sort_by(|a, b| b.2.cmp(&a.2))
                        }
                    }
                });
            }
        });

        (expr_to_output, output)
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

        Expr::Not(lhs) | Expr::Once(lhs, _) | Expr::LhsLogic(lhs, _, _) | Expr::RhsLogic(lhs, _, _)
        | Expr::Eventually(lhs, _) | Expr::Next(lhs, _) | Expr::Prev(lhs, _) => {
            extract_base(*lhs, x)
        }

        Expr::TemporalBaseJoin(lhs, rhs, _, _) | Expr::MergedJoinProto(lhs, rhs, _) |
        Expr::TemporalTemporalJoin(lhs, rhs, _, _, _, _) => {
            extract_base(*lhs, x);
            extract_base(*rhs, x)
        }

        Expr::Project(_, lhs) | Expr::Extend(_, _, lhs) |
        Expr::Filter(_, _, lhs) | Expr::NegFilter(_, _, lhs) => {
            extract_base(*lhs, x)
        }

        Expr::FULL | Expr::EMPTY | Expr::VarEquals(_, _) |
        Expr::Error(_) | Expr::Equals(_, _)=> {}
    }
}