use crate::constants::calculate_hash;
use crate::dataflow_constructor::dataflow_constructor::{split_fact, MonitorStream};
use crate::operators::operator_templates::general_operators_template::unary_frontier_n_out;
use crate::operators::source::source::Signature::{SigCst, SigVar};
use crate::parser::formula_syntax_tree::Arg::{Cst, Var};
use crate::parser::formula_syntax_tree::{Arg, Constant};
use crate::parser::signature_parser::SigType;
use crate::types::TDataTime;
use crate::types::TransmissionRange::Single;
use crate::Expr;
use crate::Formula;
use crate::building_blocks::fast_hash::{FastMap as HashMap, FastSet as HashSet};
use std::iter;
use timely::dataflow::channels::pact::Exchange;
use crate::building_blocks::progress_data_structures::tp_notifier::TpNotifier;
use crate::progress::settled::SettledView;
use timely::dataflow::Stream;
use timely::progress::Timestamp;

pub trait SourceBase<'scope, T: Timestamp> {
    fn source_base(
        self,
        blue_print: Vec<(Vec<SigType>, Expr)>,
    ) -> HashMap<Expr, (Vec<SigType>, MonitorStream<'scope, T>)>;
}

impl<'scope> SourceBase<'scope, TDataTime> for Stream<'scope, TDataTime, Vec<Formula>> {
    fn source_base(
        self,
        blue_print: Vec<(Vec<SigType>, Expr)>,
    ) -> HashMap<Expr, (Vec<SigType>, MonitorStream<'scope, TDataTime>)> {
        let mut expr_to_output = HashMap::default();
        // Hash the full fact (name + argument constants) so tuples of one
        // predicate spread across workers; identical duplicates still co-locate,
        // which is all the per-worker dedup below relies on. Keyed consumers
        // re-partition via distribute/distribute_agg or their own Exchange.
        let exchange = Exchange::new(move |event: &Formula| calculate_hash(event));

        if blue_print.is_empty() {
            return HashMap::default();
        }

        // initialize all prints
        let dedup_blue: HashSet<(Vec<SigType>, Expr)> = HashSet::from_iter(blue_print.into_iter());
        let mut new_blue_prints: HashMap<
            String,
            HashMap<usize, (Vec<(Expr, usize)>, Vec<(Expr, usize)>)>,
        > = HashMap::default();
        let mut expr_to_id = Vec::new();
        let mut i = 0usize;

        for (sig, blue) in dedup_blue.iter() {
            if let Expr::Fact(name, args) = blue.clone() {
                if new_blue_prints.contains_key(&name) {
                    let inner_map = new_blue_prints.get_mut(&name).unwrap();
                    if inner_map.contains_key(&args.len()) {
                        let tup = inner_map.get_mut(&args.len()).unwrap();
                        if is_simple_mode(args.clone()) {
                            if tup.0.is_empty() {
                                tup.0.push((blue.clone(), i));
                                expr_to_id.push((sig.clone(), blue.clone(), i));
                                i += 1;
                            } else {
                                expr_to_id.push((sig.clone(), blue.clone(), tup.0[0].1));
                            }
                        } else {
                            if let Some(output_id) = complex_plan_exists(args, tup.1.clone()) {
                                expr_to_id.push((sig.clone(), blue.clone(), output_id));
                            } else {
                                tup.1.push((blue.clone(), i));
                                expr_to_id.push((sig.clone(), blue.clone(), i));
                                i += 1;
                            }
                        }
                    } else {
                        inner_map.insert(
                            args.len(),
                            if is_simple_mode(args.clone()) {
                                (vec![(blue.clone(), i)], vec![])
                            } else {
                                (vec![], vec![(blue.clone(), i)])
                            },
                        );
                        expr_to_id.push((sig.clone(), blue.clone(), i));
                        i += 1;
                    }
                } else {
                    let mut inner_map = HashMap::default();
                    inner_map.insert(
                        args.len(),
                        if is_simple_mode(args.clone()) {
                            (vec![(blue.clone(), i)], vec![])
                        } else {
                            (vec![], vec![(blue.clone(), i)])
                        },
                    );
                    new_blue_prints.insert(name, inner_map);
                    expr_to_id.push((sig.clone(), blue.clone(), i));
                    i += 1;
                }
            }
        }

        // Flatten the planning map into per-record runtime data: simple blueprints
        // only need their output ids, complex ones their (loop-invariant) argument
        // lists, so the hot loop below neither re-splits facts nor clones exprs.
        let runtime_blue_prints: HashMap<
            String,
            HashMap<usize, (Vec<usize>, Vec<(Vec<Arg>, usize)>)>,
        > = new_blue_prints
            .into_iter()
            .map(|(name, inner_map)| {
                let inner_map = inner_map
                    .into_iter()
                    .map(|(arity, (simple, complex))| {
                        let simple = simple.into_iter().map(|(_, id)| id).collect();
                        let complex = complex
                            .into_iter()
                            .map(|(expr, id)| (split_fact(&expr).1, id))
                            .collect();
                        (arity, (simple, complex))
                    })
                    .collect();
                (name, inner_map)
            })
            .collect();

        // create blue print to output handle
        let outputs = unary_frontier_n_out(
            self,
            exchange,
            "Source Base Stream",
            i,
            move |_cap, _info| {
                // Time points whose duplicate stash is cleared once the input
                // frontier no longer holds them. No capability per request (see
                // TpNotifier): the source emits within the activation, under
                // the incoming message's time. With timely's FrontierNotificator
                // every time point held a capability until the frontier passed
                // it, and each activation re-sorted all of them; without claims
                // the frontier never moves, so that work grew with every time
                // point of the input, and once the open tail went at the end of
                // input the held time points, pairwise incomparable, became
                // every downstream frontier.
                let mut notifier = TpNotifier::default();
                // The input frontier as a settled set, reread while a time
                // point waits for its stash to be cleared.
                let mut view = SettledView::new();
                let mut dedup: Vec<HashMap<usize, HashSet<Formula>>> =
                    Vec::from_iter(iter::repeat_with(HashMap::default).take(i));

                move |(input, input_frontier), mut outputs| {
                    input.for_each_time(|time, data| {
                        let tp_opt = time.time().bounds().map(|(lo, _)| lo);
                        if let Some(tp) = tp_opt {
                            notifier.notify_at(tp);
                        }

                        for d in data.flat_map(|d| d.drain(..)) {
                            if let Formula::Fact(name, vec) = &d {
                                if let Some(inner_map) = runtime_blue_prints.get(name) {
                                    if let Some((simple, complex)) = inner_map.get(&vec.len()) {
                                        for output_id in simple {
                                            if let Some(tp) = tp_opt {
                                                let mut tmp = Vec::with_capacity(vec.len());
                                                for v in vec {
                                                    if let Cst(x) = v {
                                                        tmp.push(x.clone())
                                                    }
                                                }

                                                let stash = &mut dedup[*output_id];
                                                if stash.contains_key(&tp) {
                                                    if !stash.entry(tp).or_default().contains(&d) {
                                                        stash
                                                            .entry(tp)
                                                            .or_default()
                                                            .insert(d.clone());
                                                        outputs[*output_id]
                                                            .session(&time)
                                                            .give((tmp, vec![Single(tp)]));
                                                    }
                                                } else {
                                                    let mut tmp1 = HashSet::with_capacity_and_hasher(8, Default::default());
                                                    tmp1.insert(d.clone());
                                                    stash.insert(tp, tmp1);
                                                    outputs[*output_id]
                                                        .session(&time)
                                                        .give((tmp, vec![Single(tp)]));
                                                }
                                            }
                                        }

                                        for (args, output_id) in complex {
                                            if let Some(mapping) =
                                                match_vars(args.clone(), vec.clone())
                                            {
                                                let mut duplicates: HashSet<&Arg> = HashSet::default();
                                                let mut new_vars: Vec<Constant> =
                                                    Vec::with_capacity(vec.len());
                                                for arg in args {
                                                    if let Var(_) = arg {
                                                        if let Some(res) = mapping.get(arg) {
                                                            if let Cst(x) = res {
                                                                if !duplicates.contains(arg) {
                                                                    new_vars.push(x.clone());
                                                                    duplicates.insert(arg);
                                                                }
                                                            }
                                                        }
                                                    }
                                                }

                                                if let Some(tp) = tp_opt {
                                                    let stash = &mut dedup[*output_id];
                                                    if stash.contains_key(&tp) {
                                                        if !stash
                                                            .entry(tp)
                                                            .or_default()
                                                            .contains(&d)
                                                        {
                                                            stash
                                                                .entry(tp)
                                                                .or_default()
                                                                .insert(d.clone());
                                                            outputs[*output_id]
                                                                .session(&time)
                                                                .give((
                                                                    new_vars,
                                                                    vec![Single(tp)],
                                                                ));
                                                        }
                                                    } else {
                                                        let mut tmp = HashSet::with_capacity_and_hasher(8, Default::default());
                                                        tmp.insert(d.clone());
                                                        stash.insert(tp, tmp);
                                                        outputs[*output_id]
                                                            .session(&time)
                                                            .give((new_vars, vec![Single(tp)]));
                                                    }
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    });

                    // Every settled time point, as FrontierNotificator delivered
                    // them: above a live stretch too, not only the prefix.
                    if notifier.has_pending() {
                        view.reread(iter::once(input_frontier.frontier()));
                        notifier.for_each_settled(&view, |tp| {
                            for inners in dedup.iter_mut() {
                                inners.remove(&tp);
                            }
                        });
                    }
                }
            },
        );

        for (sig, expr, i) in expr_to_id.clone() {
            expr_to_output.insert(expr, (sig, outputs[i].clone()));
        }

        expr_to_output
    }
}

#[derive(PartialEq, Debug)]
enum Signature {
    SigCst(Constant),
    SigVar(usize),
}

fn complex_plan_exists(new: Vec<Arg>, olds: Vec<(Expr, usize)>) -> Option<usize> {
    for (old_blue, output_id) in olds {
        if let Expr::Fact(_, old) = old_blue {
            if complex_but_equal(new.clone(), old.clone()) {
                return Some(output_id);
            }
        }
    }
    None
}

pub fn complex_but_equal(new: Vec<Arg>, old: Vec<Arg>) -> bool {
    create_signature(new) == create_signature(old)
}

fn create_signature(new: Vec<Arg>) -> Vec<Signature> {
    let mut new_dups: HashMap<Arg, usize> = HashMap::default();
    let mut new_signature = Vec::with_capacity(new.len());
    for (index, arg) in new.iter().enumerate() {
        if new_dups.contains_key(arg) {
            let prev_index = *new_dups.get(&arg).unwrap();
            new_signature.push(SigVar(prev_index));
        } else {
            if let Var(_) = arg {
                new_dups.insert(arg.clone(), index);
            }
            new_signature.push(match arg {
                Cst(x) => SigCst(x.clone()),
                Var(_) => SigVar(index),
            });
        }
    }
    new_signature
}

pub fn is_simple_mode(args: Vec<Arg>) -> bool {
    let mut duplicates = HashSet::with_capacity_and_hasher(args.len(), Default::default());
    let mut no_duplicate = true;
    let mut no_constant = true;

    for arg in args {
        match arg {
            Cst(_) => no_constant = false,
            Var(x) => {
                if duplicates.contains(&x) {
                    no_duplicate = false;
                } else {
                    duplicates.insert(x);
                }
            }
        }
    }

    return no_duplicate && no_constant;
}

pub fn match_vars(ts: Vec<Arg>, ds: Vec<Arg>) -> Option<HashMap<Arg, Arg>> {
    fn match_vars_internal_iter(
        ts: Vec<Arg>,
        ds: Vec<Arg>,
        mapping: &mut HashMap<Arg, Arg>,
    ) -> Option<&mut HashMap<Arg, Arg>> {
        for i in 0..ds.len() {
            let t = ts[i].clone();
            let d = ds[i].clone();

            match t {
                Var(xt) => match mapping.get(&Var(xt.clone())) {
                    None => {
                        mapping.insert(Var(xt), d);
                    }
                    Some(v) => {
                        if v.clone() != d {
                            return None;
                        }
                    }
                },
                Cst(_) => {
                    if t.clone() != d {
                        return None;
                    }
                }
            }
        }

        return Some(mapping);
    }

    return match match_vars_internal_iter(ts, ds.clone(), &mut HashMap::with_capacity_and_hasher(ds.len(), Default::default())) {
        None => None,
        Some(res) => Some(res.clone()),
    };
}
