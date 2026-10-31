#![allow(dead_code)]

use crate::building_blocks::fast_hash::{FastMap as HashMap, FastSet as HashSet};
use std::iter::zip;

use timely::dataflow::channels::pact::Pipeline;
use timely::dataflow::operators::Feedback;

use timely::dataflow::operators::vec::Map;

use crate::dataflow_constructor::evaluation_plan_generator::{
    generate_evaluation_plan, optimize_evaluation_plan,
};
use crate::parse_formula;
use crate::progress::cycle::{port_lag, CycleOperator, CyclePorts};
use crate::progress::frontiers::Port;
use crate::types::{
    extract_base_blue_prints, DistributeOperatorType, OperatorOptions, TDataTime,
    TransmissionRange, TransmissionType,
};
use timely::dataflow::operators::vec::Broadcast;
use timely::dataflow::operators::ConnectLoop;
use timely::dataflow::Stream;
use timely::progress::operate::FrontierInterest;
use timely::progress::Timestamp;

use crate::operators::operator_templates::general_operators_template::{
    binary_with_notify, unary_with_notify,
};

use crate::dataflow_constructor::evaluation_plan_generator::Expr::*;
use crate::dataflow_constructor::evaluation_plan_generator::*;
use crate::dataflow_constructor::type_system::{
    aggregation_result_type, constant_to_type, fit_sig_args, get_reordered_signature,
    merge_signature, LetPastHeads, TypeSystem,
};
use crate::operators::aggregation::aggregation::{
    get_group_by_indices, get_term_index, AggregationOperators,
};

use crate::parser::formula_syntax_tree::Arg::*;
use crate::parser::formula_syntax_tree::*;

use crate::operators::filter::filters::FilterOperators;
use crate::operators::future_temporal::future_operators::FutureOperators;
use crate::core::projection::Scatter;
use crate::operators::let_stream::let_stream::LetBase;
use crate::operators::merged_operators::merged_relational_operators::merged_anti_join::MergedAntiJoinOperator;
use crate::operators::merged_operators::merged_relational_operators::merged_join::MergedJoinOperator;
use crate::operators::merged_operators::merged_relational_operators::merged_union::MergedUnionOperator;
use crate::operators::non_temporal_shared_functions::{get_wanted_indices, split_keys};
use crate::operators::framework::holding_probe::Keep;
use crate::operators::merged_operators::merged_relational_operators::shared_types::OperatorTyp;
use crate::operators::past_temporal::past_operators::PastOperators;
use crate::operators::quantifiers::quantifier_operator::QuantifierOperators;
use crate::operators::relational::relational_operators::RelationalOperators;
use crate::operators::source::repeats::facts_sent_once;
use crate::operators::source::source::SourceBase;
use crate::operators::support::support_operators::SupportOperators;
use crate::parser::formula_syntax_tree::Constant::{Flt, Int};
use crate::parser::formula_syntax_tree::DecimalOrInf::{MinusInf, PlusInf};
use crate::parser::signature_parser::{constant_to_sig_type, SigType};
use crate::operators::data_structures::observation_sequence::TimestampLookup;
use crate::progress::TraceDomain;
use crate::timeunits::TimeInterval;
use crate::types::DistributeOperator::{Relational, Temporal};
use crate::types::DistributeSide::{LHS, RHS};
use crate::types::TDataTime::Top;
use crate::types::TransmissionRange::Single;

pub type MonitorStream<'scope, T> = Stream<'scope, T, Vec<TransmissionType>>;
type DataStream<'scope, T> = Stream<'scope, T, Vec<Formula>>;
pub type TimeStream<'scope, T> = Stream<'scope, T, Vec<usize>>;
pub type MonitorReturn<'scope, T> = (Vec<String>, MonitorStream<'scope, T>);

struct DataflowConstructor<'scope> {
    data_stream: DataStream<'scope, TDataTime>,
    /// The sub-plans built so far, by plan and the heads of its LETPASTs:
    /// equal sub-plans that the formula types differently are built apart.
    stream_map: HashMap<(Expr, LetPastHeads), (Vec<SigType>, Vec<String>, MonitorStream<'scope, TDataTime>)>,
    time_stream: Stream<'scope, TDataTime, Vec<usize>>,
    broadcast_time_stream: Option<Stream<'scope, TDataTime, Vec<usize>>>,
    expr_to_base: HashMap<Expr, (Vec<SigType>, MonitorStream<'scope, TDataTime>)>,
    /// Covering status of the bindings currently in scope, mirroring
    /// `let_map`'s install/shadow/restore exactly. `subtree_is_covering`
    /// resolves ENCLOSING bindings through this (bindings inside the checked
    /// subtree are tracked by its own walk).
    covering_map: HashMap<(String, usize), bool>,
    /// The names whose stream carries the LETPAST feedback while the
    /// definition being built is in scope, each with the fewest strict-past
    /// guards between a read of the feedback and that stream: 0 for a LETPAST
    /// binding inside its own definition; for a LET or nested LETPAST name
    /// whose definition reads the feedback, its definition's count. A subtree
    /// reads the cycle exactly when it mentions one of these, which is the
    /// per-port fact `is_in_let_past` cannot express. Same install / shadow /
    /// restore discipline as `covering_map`.
    letpast_guards: HashMap<(String, usize), usize>,
    /// The run is under `--tp-eq-ts`: the trace starts at the lowest time
    /// point the input names. The flag of the whole run, which a LETPAST body
    /// keeps (its operators know only the time points the time messages
    /// named, and its leaves hold only inside the trace, as everywhere).
    tp_eq_ts: bool,
}

impl<'scope> DataflowConstructor<'scope> {
    /// The fewest strict-past guards between a read of the LETPAST feedback
    /// and the output of `e`, `None` when `e` does not read the feedback.
    fn fewest_guards(&self, e: &Expr) -> Option<usize> {
        if self.letpast_guards.is_empty() {
            return None;
        }
        fewest_guards(e, &self.letpast_guards)
    }

    /// The data ports of the operator `plan` builds that read the LETPAST
    /// feedback.
    fn cycle_ports(&self, plan: &Expr) -> CyclePorts {
        if self.letpast_guards.is_empty() {
            return CyclePorts::NONE;
        }
        cycle_ports(plan, &self.letpast_guards)
    }

    /// Sets the guard count of `key` (`None` shadows the name: it does not
    /// carry the feedback) and returns the one it replaces, which a second
    /// call puts back once the scope ends.
    fn set_letpast_guards(&mut self, key: &(String, usize), guards: Option<usize>) -> Option<usize> {
        match guards {
            Some(g) => self.letpast_guards.insert(key.clone(), g),
            None => self.letpast_guards.remove(key),
        }
    }
}

/// The data ports of the operator `plan` builds that read a name in
/// `guards`, each with its fewest guards.
fn cycle_ports(plan: &Expr, guards: &HashMap<(String, usize), usize>) -> CyclePorts {
    let (_, operands) = cycle_reading(plan);
    Port::ALL.into_iter().zip(operands).fold(CyclePorts::NONE, |ports, (port, operand)| {
        match fewest_guards(operand, guards) {
            Some(g) => ports.with(port, g),
            None => ports,
        }
    })
}

/// The operator a plan node builds, as the LETPAST loop sees it, and its data
/// operands in port order. A LET or LETPAST node builds no operator of its
/// own and is walked by [`fewest_guards`] instead.
fn cycle_reading(e: &Expr) -> (CycleOperator, Vec<&Expr>) {
    let starts_at_zero = |interval: &TimeInterval| interval.get_start() == 0;
    let op = match e {
        Prev(..) => CycleOperator::Previous,
        Once(_, i) => CycleOperator::Once { starts_at_zero: starts_at_zero(i) },
        OnceAgg(_, _, _, _, _, i) => CycleOperator::OnceAggregation { starts_at_zero: starts_at_zero(i) },
        Since(_, _, i) => CycleOperator::Since { starts_at_zero: starts_at_zero(i) },
        NegSince(_, _, i) => CycleOperator::NegSince { starts_at_zero: starts_at_zero(i) },
        SinceAgg(_, _, _, _, _, _, i) => CycleOperator::SinceAggregation { starts_at_zero: starts_at_zero(i) },
        LetSimple(..) | LetPast(..) => return (CycleOperator::Pointwise, Vec::new()),
        _ => CycleOperator::Pointwise,
    };
    (op, e.children())
}

/// The fewest strict-past guards between a read of a name in `guards` (other
/// than `key`) and the output of the LETPAST definition `alpha` of `key`:
/// inside its own definition `key` is that definition's own feedback, another
/// loop.
fn letpast_definition_guards(
    key: &(String, usize),
    alpha: &Expr,
    guards: &HashMap<(String, usize), usize>,
) -> Option<usize> {
    if guards.is_empty() || (guards.len() == 1 && guards.contains_key(key)) {
        return None;
    }
    let mut enclosing = guards.clone();
    enclosing.remove(key);
    fewest_guards(alpha, &enclosing)
}

/// The fewest strict-past guards between a read of a name in `guards` and the
/// output of `e`, `None` when `e` reads none of them: the minimum over `e`'s
/// operands of their count plus the guard the operand's port adds
/// ([`port_lag`]). LET and LETPAST bind and shadow names exactly as VeriMon's
/// `safe_letpast` reads them: a LET name stands for its definition's count
/// inside the body; a LETPAST name is its own feedback inside its definition
/// (another loop, not one of `guards`) and its definition's count inside the
/// body.
fn fewest_guards(e: &Expr, guards: &HashMap<(String, usize), usize>) -> Option<usize> {
    let with_name = |name: &String, arity: usize, definition: Option<usize>| {
        let mut inner = guards.clone();
        match definition {
            Some(g) => inner.insert((name.clone(), arity), g),
            None => inner.remove(&(name.clone(), arity)),
        };
        inner
    };
    match e {
        Fact(name, args) => guards.get(&(name.clone(), args.len())).copied(),
        LetSimple(name, args, alpha, beta) => {
            fewest_guards(beta, &with_name(name, args.len(), fewest_guards(alpha, guards)))
        }
        LetPast(name, args, alpha, beta) => {
            let definition = letpast_definition_guards(&(name.clone(), args.len()), alpha, guards);
            fewest_guards(beta, &with_name(name, args.len(), definition))
        }
        _ => {
            let (op, operands) = cycle_reading(e);
            Port::ALL
                .into_iter()
                .zip(operands)
                .filter_map(|(port, operand)| fewest_guards(operand, guards).map(|g| g + port_lag(op, port)))
                .min()
        }
    }
}

pub fn create_dataflow<'scope, T: Timestamp>(
    policy: Formula,
    data_stream: DataStream<'scope, TDataTime>,
    time_stream: TimeStream<'scope, TDataTime>,
    options: OperatorOptions,
) -> (Vec<String>, MonitorStream<'scope, TDataTime>) {
    // The merged connectives read one time point per time message; under
    // --tp-eq-ts a time message names a range of them. The binaries refuse
    // the combination with exit code 2.
    assert!(
        !(options.get_merged_connectives() && options.lookup().tp_eq_ts()),
        "--merged-connectives cannot be combined with --tp-eq-ts"
    );
    let plan = generate_evaluation_plan(&policy);
    // Merged-connective routing (Phase-2 revival): a pure no-op unless
    // options.get_merged_connectives() is set, so flag-off plans stay
    // byte-identical to the pre-revival planner output.
    let optimized_plan = route_merged(optimize_evaluation_plan(plan.clone()), &options);
    //println!("Optimized plan: {:?}", optimized_plan);
    //println!("EXPR: {}", print_expression_as_mfotl(optimized_plan.clone()));

    // The two stubs that used to sit here were the intended enforcement point
    // since this file's creation. Their absence was demonstrated by audit: a
    // formula with a future operator ON the LETPAST cycle passes the parser,
    // builds a feedback loop whose every summary is By(0), reports "Cycle
    // detected without timestamp increment" and HANGS. The binaries gate
    // earlier (check_monitorable, exit 2) and never reach this; the panic
    // covers every other caller of the public API, where a loud rejection
    // beats a silent non-terminating dataflow. Gated on the UNOPTIMIZED plan,
    // matching check_monitorable.
    if let Err(reason) = crate::dataflow_constructor::evaluation_plan_generator::monitorable(&plan)
    {
        panic!("formula is not monitorable: {reason}");
    }

    let blue_prints = extract_base_blue_prints(optimized_plan.clone());
    let mut type_system = TypeSystem::build_type_system(options.get_signature_file());
    let infused_signature = type_system.infuse_signature(blue_prints);
    let heads = type_system.type_plan(&optimized_plan);
    let sent_once = facts_sent_once(&optimized_plan);
    let mapping = SourceBase::source_base(data_stream.clone(), infused_signature, &sent_once);

    let mut dataflow_constructor = DataflowConstructor {
        data_stream,
        stream_map: HashMap::default(),
        time_stream,
        broadcast_time_stream: None,
        expr_to_base: mapping,
        covering_map: HashMap::default(),
        letpast_guards: HashMap::default(),
        tp_eq_ts: options.tp_eq_ts(),
    };
    dataflow_constructor.create_stream(optimized_plan.clone(), &heads, options.clone());

    if dataflow_constructor.stream_exists(optimized_plan.clone(), &heads) {
        let (_, tmp_str, tmp_stream) = dataflow_constructor.get_stream(optimized_plan.clone(), &heads);
        (tmp_str.clone(), tmp_stream.sink_costume(options))
    } else {
        panic!("Error - output stream missing");
    }
}

type InternalReturn<'scope, T> = (Vec<SigType>, Vec<String>, MonitorStream<'scope, T>);

/// A comparison that reaches the dataflow constructor as its own plan node (top level,
/// disjunct, join leg, temporal operand, ...) has no context variables to evaluate
/// against. The only such shape denoting a finite relation is `x = <constant>` — the
/// unit relation {(c)}. Every other shape (`x < c`, `x = y`, ...) is infinite: the
/// monitorability check must reject the formula before this point, so reaching one of
/// these panics indicates a plan-construction/monitorability gap, never a data bug.
fn assert_standalone_equality(var: &str, arg: &Arg, bin_op: &str) {
    match (arg, bin_op) {
        (Cst(_), "=") => {}
        (Cst(_), op) => panic!(
            "Unmonitorable standalone comparison `{var} {op} {arg}`: only `{var} = <constant>` is evaluable as a unit relation; a non-equality comparison denotes an infinite relation and the formula must be rejected"
        ),
        (Var(v2), op) => panic!(
            "Unmonitorable standalone comparison `{var} {op} {v2}`: neither side is bound, the result is infinite and the formula must be rejected"
        ),
    }
}

impl<'a, 'scope> DataflowConstructor<'scope> {
    fn create_stream(&mut self, plan: Expr, heads: &LetPastHeads, options: OperatorOptions) {
        self.create_stream_from_evaluation_plan(plan, heads, options, &mut HashMap::default());
    }

    // Broadcast the time stream across the worker mesh once; every consumer
    // clones the shared broadcast output and still sees the full record multiset.
    fn broadcast_time_stream(&mut self) -> Stream<'scope, TDataTime, Vec<usize>> {
        if self.broadcast_time_stream.is_none() {
            self.broadcast_time_stream = Some(self.time_stream.clone().broadcast());
        }
        self.broadcast_time_stream.clone().unwrap()
    }

    /// A leaf that holds with the same payload at every time point of the
    /// trace (TRUE, `x = c`), from the trace's start up to the highest time
    /// point either input has heard of. Without `--tp-eq-ts` the trace starts
    /// at 0. Under the flag it starts at the lowest time point the time input
    /// named (`progress::trace_domain`): a time point below it is not one of
    /// the trace, and an operator that answers timestamps by the identity
    /// would read a verdict there as a real one. When the trace grows
    /// downwards, the leaf holds at the time points that join it.
    fn range_leaf(&self, name: &'static str, payload: Vec<Constant>) -> MonitorStream<'scope, TDataTime> {
        let tp_eq_ts = self.tp_eq_ts;
        binary_with_notify(
            self.time_stream.clone(),
            self.data_stream.clone(),
            Pipeline, Pipeline, name, FrontierInterest::IfCapability,
            move |cap, _info| {
                // The single OPEN tail; None once both inputs have drained.
                let mut tail = Some(cap);
                // Under the flag, the time points the time input named.
                let mut named = tp_eq_ts.then(TraceDomain::default);
                // The highest time point heard of on either input.
                let mut highest: Option<usize> = None;
                // The time points the leaf holds at so far: from the trace's
                // start to `highest`, as far as both were known.
                let mut released = TraceDomain::default();
                move |(times, times_frontier), (facts, facts_frontier), output| {
                    let mut hear = |tp: usize| {
                        highest = Some(highest.map_or(tp, |h| h.max(tp)));
                    };
                    // A time message names its time points, a fact its own.
                    times.for_each_time(|time, _| {
                        if let Some((lo, hi)) = time.time().bounds() {
                            if let Some(named) = named.as_mut() {
                                named.name_range(lo, hi);
                            }
                            hear(hi);
                        }
                    });
                    facts.for_each_time(|time, _| {
                        if let Some((tp, _)) = time.time().bounds() {
                            hear(tp);
                        }
                    });
                    let start = match &named {
                        None => Some(0),
                        Some(named) => named.lowest(),
                    };
                    if let (Some(start), Some(h), Some(t)) = (start, highest, &tail) {
                        // Never below the tail's floor: such a time point is past
                        // both input frontiers and was never heard of, and the
                        // output has already declared it complete. Settled
                        // stretches above the floor are still open in the
                        // output. A time point that joins the trace from below
                        // is live (its time message was in flight), so it lies
                        // at or above the floor.
                        let floor = t.time().bounds().map_or(h + 1, |(lo, _)| lo);
                        for joined in released.reach_span(start, h) {
                            let (lo, hi) = ((*joined.start()).max(floor), *joined.end());
                            if lo > hi {
                                continue;
                            }
                            let range = if lo == hi {
                                Single(hi)
                            } else {
                                TransmissionRange::Multiple(lo, hi)
                            };
                            // Covering stamp for [lo, hi]; legal because the open
                            // tail covers everything from its floor on.
                            output
                                .session(&t.delayed(&TDataTime::covering(lo, hi)))
                                .give((payload.clone(), vec![range]));
                        }
                    }
                    // Clip the open tail to the floor of both input frontiers
                    // (monotone, so the forward delay is legal); drop it when
                    // both empty so the capability set drains.
                    let floor = times_frontier
                        .frontier()
                        .iter()
                        .chain(facts_frontier.frontier().iter())
                        .filter_map(|t| t.bounds().map(|(lo, _)| lo))
                        .min();
                    tail = match (tail.take(), floor) {
                        (Some(t), Some(f)) => Some(t.delayed(&TDataTime::open(f))),
                        _ => None,
                    };
                }
            },
        )
    }

    fn create_true_stream(&mut self) -> InternalReturn<'scope, TDataTime> {
        // True holds the empty nullary tuple at every existing time-point.
        let output = self.range_leaf("True Stream", Vec::new());
        self.stream_map
            .insert((FULL, LetPastHeads::default()), (vec![], vec![], output.clone()));
        (vec![], vec![], output)
    }

    fn create_value_stream(&mut self, f: String, value: Arg) -> InternalReturn<'scope, TDataTime> {
        let val_type = constant_to_type(value.clone());
        let val = match value {
            Cst(x) => x,
            Var(x) => panic!("Value stream cannot be built from unbound variable `{x}`"),
        };

        // The fixed value holds the singleton (val) at every existing tp.
        let output = self.range_leaf("Fixed Value Stream", vec![val]);

        let plan = generate_evaluation_plan(&parse_formula("VALUE"));
        let f_vars = vec![f.clone()];
        let val_sig = vec![val_type];
        self.stream_map
            .insert((plan, LetPastHeads::default()), (val_sig.clone(), f_vars.clone(), output.clone()));
        (val_sig, f_vars, output)
    }

    fn create_false_stream(&mut self) -> InternalReturn<'scope, TDataTime> {
        let output = unary_with_notify(
            self.time_stream.clone(),
            Pipeline,
            "False Stream",
            FrontierInterest::Never,
            move |_cap, _info| {
                move |(input, _frontier), output| {
                    input.for_each_time(|time, _| {
                        if let Top = time.time() {
                            output.session(&time).give((Vec::new(), Vec::new()));
                        }
                    })
                }
            },
        );
        self.stream_map
            .insert((EMPTY, LetPastHeads::default()), (vec![], vec![], output.clone()));
        (vec![], vec![], output)
    }

    /// The stream of `plan`, whose LETPASTs have the head column types
    /// `heads` (`TypeSystem::type_plan`).
    fn create_stream_from_evaluation_plan(
        &mut self,
        plan: Expr,
        heads: &LetPastHeads,
        options: OperatorOptions,
        let_map: &mut HashMap<(String, usize), (Vec<SigType>, MonitorStream<'scope, TDataTime>)>,
    ) -> InternalReturn<'scope, TDataTime> {
        if !plan.is_fact() && !mentions_let_bound_fact(&plan, let_map) {
            if let Some(built) = self.stream_map.get(&(plan.clone(), heads.clone())) {
                return built.clone();
            }
        }
        let operands = heads.of_operands(&plan);
        // tp = ts: does this node's consumer discard its verdicts at time
        // points no fact names (see `domain_cut`)? The operands are judged
        // afresh: `cut1` / `cut2` for the arms that pass a cut on, none for
        // the others.
        let cut = options.tp_eq_ts() && options.domain_cut();
        let (cut1, cut2) = operand_cuts(&plan, cut, options.tp_eq_ts(), let_map);
        let mut options = options;
        options.set_domain_cut(false);
        // The ports of this node's operator that read the LETPAST feedback,
        // set afresh at every node, so that an operand never sees its
        // parent's.
        options.set_cycle_ports(self.cycle_ports(&plan));
        let out = match plan.clone() {
            FULL => self.create_true_stream(),
            EMPTY => self.create_false_stream(),
            VarEquals(var, arg, bin_op) => {
                assert_standalone_equality(&var, &arg, &bin_op);
                self.create_value_stream(var.clone(), arg)
            }
            Equals(var, arg, bin_op) => {
                assert_standalone_equality(&var, &arg, &bin_op);
                self.create_value_stream(var.clone(), *arg)
            }
            LetPast(pred, pred_args, alpha, beta) => {
                let scope = self.data_stream.scope();
                let (handle, stream) = scope.feedback(crate::types::TpOffset::By(0));

                // The head's column types are those the typing of the whole
                // plan gave this occurrence.
                let inferred_alpha_sig = heads.own();

                // MFOTL scope: the binding is visible only inside this Let
                // (alpha, recursively, and the IN body). Remember any shadowed
                // outer binding and restore it once beta is built.
                let let_key = (pred.clone(), pred_args.len());
                let shadowed = let_map.insert(let_key.clone(), (inferred_alpha_sig, stream));
                // A LETPAST binding is never covering: the cycle's emissions
                // may be CLAMP-covered (the terminal-emission waiver). In scope
                // for alpha AND beta, like the stream binding above.
                let shadowed_covering = self.covering_map.insert(let_key.clone(), false);
                // Inside ALPHA the name is the feedback stream itself, read
                // through no guard. VeriMon's condition puts a strict-past
                // guard on every path from a read of it to the definition's
                // output, and those guards are what make the loop's summary
                // advance (timely only warns about a loop that does not), so a
                // plan without one must not be built.
                let own_loop = std::iter::once((let_key.clone(), 0)).collect();
                assert!(
                    fewest_guards(&alpha, &own_loop).map_or(true, |g| g >= 1),
                    "LETPAST {pred}: a read of the recursion reaches its definition through no strict-past guard"
                );
                let shadowed_guards = self.set_letpast_guards(&let_key, Some(0));
                let mut new_options = options.clone();
                new_options.set_is_in_let_past(true);
                // The recursion unfolds one feedback round per time point the
                // time stream names. Answering by arithmetic, the body would
                // know every later timestamp at once and unfold the fixpoint
                // ahead of the clock without end, so it knows the timestamps of
                // the time points the time stream named only.
                new_options.set_lookup(options.lookup().in_trace());

                let (alpha_sig, alpha_attrs, alpha_stream) =
                    self.create_stream_from_evaluation_plan(*alpha.clone(), &operands[0], new_options.clone(), let_map);
                // In BETA the name reads `ordered_alpha`, the definition's
                // output, not the feedback stream: it is on no loop of its own,
                // but on an enclosing definition's loop when this definition
                // reads that one's feedback, through as many guards as it does.
                self.set_letpast_guards(&let_key, shadowed_guards);
                let definition_guards = letpast_definition_guards(&let_key, &alpha, &self.letpast_guards);
                let shadowed_in_beta = self.set_letpast_guards(&let_key, definition_guards);
                let reorder_alpha_to_pred =
                    get_reordered_indices(&mut pred_args.clone(), &alpha_attrs);
                let reorder_alpha_sig =
                    get_reordered_signature(reorder_alpha_to_pred.clone(), alpha_sig);
                let to_pred = Scatter::new(reorder_alpha_to_pred);
                let ordered_alpha = alpha_stream.map(move |mut valuation| {
                    to_pred.apply_in_place(&mut valuation.0);
                    valuation
                });

                ordered_alpha.clone().connect_loop(handle);
                let_map.insert(let_key.clone(), (reorder_alpha_sig, ordered_alpha));

                let (sig, beta_attrs, beta_stream) = self.create_stream_from_evaluation_plan(
                    *beta.clone(),
                    &operands[1],
                    options.clone(),
                    let_map,
                );
                self.set_letpast_guards(&let_key, shadowed_in_beta);
                match shadowed {
                    Some(outer) => {
                        let_map.insert(let_key.clone(), outer);
                    }
                    None => {
                        let_map.remove(&let_key);
                    }
                }
                match shadowed_covering {
                    Some(outer) => {
                        self.covering_map.insert(let_key, outer);
                    }
                    None => {
                        self.covering_map.remove(&let_key);
                    }
                }
                (sig, beta_attrs, beta_stream)
            }
            LetSimple(pred, pred_args, alpha, beta) => {
                // Alpha is built BEFORE the binding is installed: inside alpha
                // the name still refers to the outer scope (non-recursive Let).
                let (sig, alpha_attrs, alpha_stream) = self.create_stream_from_evaluation_plan(
                    *alpha.clone(),
                    &operands[0],
                    options.clone(),
                    let_map,
                );
                let reorder_alpha_to_pred =
                    get_reordered_indices(&mut pred_args.clone(), &alpha_attrs);
                let reorder_alpha_sig = get_reordered_signature(reorder_alpha_to_pred.clone(), sig);
                let to_pred = Scatter::new(reorder_alpha_to_pred);
                let ordered_alpha = alpha_stream.map(move |mut valuation| {
                    to_pred.apply_in_place(&mut valuation.0);
                    valuation
                });
                // Key by the declared head arity — the key every use site (and
                // LetPast) looks up — and scope the binding to the IN body:
                // save any shadowed outer binding, restore it after beta.
                let let_key = (pred.clone(), pred_args.len());
                // The binding inherits alpha's covering status (let_stream is
                // transparent-preserving), judged in the OUTER scope, exactly
                // like the stream itself. Mirrors let_map's scoping below.
                let alpha_covering = {
                    let cm = &self.covering_map;
                    crate::dataflow_constructor::evaluation_plan_generator::subtree_is_covering(
                        &alpha,
                        &|n, a| cm.get(&(n.to_string(), a)).copied(),
                    )
                };
                // A LET name whose alpha reads the LETPAST feedback IS a cycle
                // operand, through as many guards as its alpha: at an anti-join
                // or cross product sitting inside THIS body the operand is just
                // `Fact(q, n)`, and without the name's count the off-cycle
                // operator is installed on the feedback edge -- where it has
                // neither the quiescent teardown nor the domain ceiling, and its
                // owed tail chases its own reflected capability for ever
                // (measured: exit 134 on a formula whose alias-free twin
                // finishes in 3ms with an identical oracle). A non-recursive
                // alias SHADOWS an outer name of the same name and arity:
                // inside this body that name is no longer the cycle.
                //
                // Judged in the OUTER scope and scoped to the body, exactly like
                // `alpha_covering` above. The count is transitive by
                // construction: the next `LET` up asks the same question
                // against guard counts that already carry this alias.
                let alpha_guards = self.fewest_guards(&alpha);
                let shadowed_guards = self.set_letpast_guards(&let_key, alpha_guards);
                let shadowed = let_map.insert(let_key.clone(), (reorder_alpha_sig, ordered_alpha));
                let shadowed_covering = self.covering_map.insert(let_key.clone(), alpha_covering);
                let result =
                    self.create_stream_from_evaluation_plan(*beta.clone(), &operands[1], options.clone(), let_map);
                self.set_letpast_guards(&let_key, shadowed_guards);
                match shadowed {
                    Some(outer) => {
                        let_map.insert(let_key.clone(), outer);
                    }
                    None => {
                        let_map.remove(&let_key);
                    }
                }
                match shadowed_covering {
                    Some(outer) => {
                        self.covering_map.insert(let_key, outer);
                    }
                    None => {
                        self.covering_map.remove(&let_key);
                    }
                }
                result
            }
            Fact(f_name, f_args) => {
                if let Some((sig, let_stream)) = let_map.get(&(f_name, f_args.len())) {
                    let (attrs, stream) =
                        <Stream<'scope, TDataTime, Vec<TransmissionType>> as LetBase<
                            'scope,
                            TDataTime,
                        >>::let_base(let_stream.clone(), plan);
                    // The binding's types are in head-argument order; a use
                    // site with a constant or a repeated variable has fewer
                    // attributes, like a base predicate's.
                    return (fit_sig_args(f_args, sig.clone()).1, attrs, stream);
                }

                if let Some((sig, output)) = self.expr_to_base.get(&plan) {
                    let mut new_attrs = Vec::new();
                    let mut has_seen = HashSet::default();
                    for arg in f_args {
                        if let Var(a) = arg {
                            if has_seen.insert(a.clone()) {
                                new_attrs.push(a.clone());
                            }
                        }
                    }
                    (sig.clone(), new_attrs, output.clone())
                } else {
                    panic!("Output stream for {:?} is missing", plan)
                }
            }
            Join(e1, e2) => {
                if let Some(out) = self.asked_join(&plan, &operands, &options, let_map) {
                    return self.memoized(plan, heads, out, cut, let_map);
                }
                // Per INPUT, not per side: either operand can carry the LETPAST
                // feedback. A cross product inside the cycle needs the domain
                // bound for the same reason the anti-joins do -- its owed tail
                // is otherwise pinned by its own reflected capability.
                let cp_in_cycle = !options.cycle_ports().on_cycle().is_empty();
                let (sig, at, lhs) = self.create_stream_from_evaluation_plan(
                    *e1.clone(),
                    &operands[0],
                    options.with_domain_cut(cut1),
                    let_map,
                );
                let (sig1, at1, rhs) = self.create_stream_from_evaluation_plan(
                    *e2.clone(),
                    &operands[1],
                    options.with_domain_cut(cut2),
                    let_map,
                );

                let set1: HashSet<_> = at.iter().cloned().collect();
                let set2: HashSet<_> = at1.iter().cloned().collect();

                if set1.is_disjoint(&set2) {
                    let segment_size = 25usize;
                    let (attrs, stream) = if cp_in_cycle {
                        lhs.partition_hashing(segment_size).cross_product_let_past(
                            rhs.partition_hashing(segment_size),
                            self.broadcast_time_stream(),
                            &at,
                            &at1,
                        )
                    } else {
                        lhs.partition_hashing(segment_size).cross_product(
                            rhs.partition_hashing(segment_size),
                            &at,
                            &at1,
                        )
                    };
                    let mut new_sig = sig;
                    new_sig.append(&mut sig1.clone());
                    (new_sig, attrs, stream)
                } else if at == at1 {
                    (
                        sig,
                        at.clone(),
                        lhs.distribute(LHS, Relational, DistributeOperatorType::Other, &at, &at1)
                            .join(
                                rhs.distribute(
                                    RHS,
                                    Relational,
                                    DistributeOperatorType::Other,
                                    &at,
                                    &at1,
                                ),
                                &at,
                                &at1,
                                options.clone(),
                            )
                            .1,
                    )
                } else {
                    (
                        merge_signature(at.clone(), sig.clone(), at1.clone(), sig1.clone()),
                        merge_variables_string(at.clone(), at1.clone()),
                        lhs.distribute(LHS, Relational, DistributeOperatorType::Other, &at, &at1)
                            .join(
                                rhs.distribute(
                                    RHS,
                                    Relational,
                                    DistributeOperatorType::Other,
                                    &at,
                                    &at1,
                                ),
                                &at,
                                &at1,
                                options.clone(),
                            )
                            .1,
                    )
                }
            }
            UnionJoin(e1, e2) => {
                let (sig, at, lhs) = self.create_stream_from_evaluation_plan(
                    *e1.clone(),
                    &operands[0],
                    options.with_domain_cut(cut1),
                    let_map,
                );
                let (_, at1, rhs) = self.create_stream_from_evaluation_plan(
                    *e2.clone(),
                    &operands[1],
                    options.with_domain_cut(cut2),
                    let_map,
                );
                let (at, stream) = if at == at1 {
                    (
                        at.clone(),
                        lhs.distribute(LHS, Relational, DistributeOperatorType::Other, &at, &at1)
                            .union(
                                rhs.distribute(
                                    RHS,
                                    Relational,
                                    DistributeOperatorType::Other,
                                    &at,
                                    &at1,
                                ),
                                &at,
                                &at1,
                                options.clone(),
                            )
                            .1,
                    )
                } else {
                    (
                        at.clone(),
                        lhs.distribute(LHS, Relational, DistributeOperatorType::Other, &at, &at1)
                            .union(
                                rhs.distribute(
                                    RHS,
                                    Relational,
                                    DistributeOperatorType::Other,
                                    &at,
                                    &at1,
                                ),
                                &at,
                                &at1,
                                options.clone(),
                            )
                            .1,
                    )
                };
                (sig, at, stream)
            }
            Antijoin(e1, e2) => {
                if let Some(out) = self.asked_join(&plan, &operands, &options, let_map) {
                    return self.memoized(plan, heads, out, cut, let_map);
                }
                // The set-shaped release gate is sound only when every producer
                // on the negated side's stream is COVERING. Since the
                // covering-stamp flip that is every subtree EXCEPT those
                // containing LETPAST (whose emissions may be clamp-covered, the
                // terminal-emission waiver) and let-bound names (invisible
                // subtrees, conservative). The recursive check replaces the
                // pilot's syntactic base-predicate match, which also had a hole:
                // a let-bound Fact is not a base predicate.
                let mut aj_options = options.clone();
                let cm = &self.covering_map;
                aj_options.set_rhs_is_covering(crate::dataflow_constructor::evaluation_plan_generator::subtree_is_covering(
                    &e2,
                    &|n, a| cm.get(&(n.to_string(), a)).copied(),
                ));
                // Per INPUT, not per side: either operand can carry the LETPAST
                // feedback. Routes to the `_let_past` twin so the off-cycle
                // operators keep their hot path free of cycle bookkeeping.
                let aj_in_cycle = !aj_options.cycle_ports().on_cycle().is_empty();

                let (sig, at, lhs) = self.create_stream_from_evaluation_plan(
                    *e1.clone(),
                    &operands[0],
                    options.with_domain_cut(cut1),
                    let_map,
                );
                let (_, at1, rhs) = self.create_stream_from_evaluation_plan(
                    *e2.clone(),
                    &operands[1],
                    options.with_domain_cut(cut2),
                    let_map,
                );
                // Only the twins take it, and only they need it: off the cycle
                // there is no ratchet to end, and materialising the broadcast
                // would add an operator for nothing.
                let aj_time = if aj_in_cycle {
                    Some(self.broadcast_time_stream())
                } else {
                    None
                };
                let lhs = lhs.distribute(LHS, Relational, DistributeOperatorType::AntiJoin, &at, &at1);
                let rhs = rhs.distribute(RHS, Relational, DistributeOperatorType::AntiJoin, &at, &at1);
                let (at, stream) = match aj_time {
                    Some(time) => lhs.anti_join_let_past(rhs, time, &at, &at1, aj_options),
                    None => lhs.anti_join(rhs, &at, &at1, aj_options),
                };
                (sig, at, stream)
            }
            Next(e1, interval) => {
                let (sig, at, stream) =
                    self.create_stream_from_evaluation_plan(*e1.clone(), &operands[0], options.clone(), let_map);
                (
                    sig,
                    at.clone(),
                    stream
                        .distribute(RHS, Temporal, DistributeOperatorType::Other, &vec![], &at)
                        .next(self.broadcast_time_stream(), &at, interval, options)
                        .1,
                )
            }
            Prev(e1, interval) => {
                let (sig, at, stream) =
                    self.create_stream_from_evaluation_plan(*e1.clone(), &operands[0], options.clone(), let_map);
                (
                    sig,
                    at.clone(),
                    stream
                        .distribute(RHS, Temporal, DistributeOperatorType::Other, &vec![], &at)
                        .prev(
                            self.broadcast_time_stream(),
                            &at,
                            interval,
                            options.clone(),
                        )
                        .1,
                )
            }
            Once(e1, interval) => {
                let (sig, at, stream) =
                    self.create_stream_from_evaluation_plan(*e1.clone(), &operands[0], options.clone(), let_map);
                // A bounded window reads its timestamps by arithmetic when the
                // plan answers that way, else in the trace; an unbounded one
                // reads them in the trace (`once`).
                let mut once_options = options.clone();
                if !interval.is_infinite() {
                    once_options.set_lookup(if answers_by_arithmetic(&plan, cut, let_map) {
                        TimestampLookup::Identity
                    } else {
                        options.lookup().in_trace()
                    });
                }
                (
                    sig,
                    at.clone(),
                    stream
                        .distribute(RHS, Temporal, DistributeOperatorType::Other, &vec![], &at)
                        .once(self.broadcast_time_stream(), &at, interval, once_options)
                        .1,
                )
            }
            Eventually(e1, interval) => {
                let (sig, at, stream) =
                    self.create_stream_from_evaluation_plan(*e1.clone(), &operands[0], options.clone(), let_map);
                (
                    sig,
                    at.clone(),
                    stream
                        .distribute(RHS, Temporal, DistributeOperatorType::Other, &vec![], &at)
                        .eventually(self.broadcast_time_stream(), &at, interval, options)
                        .1,
                )
            }
            Since(e1, e2, interval) => {
                let (_, at, alpha_stream) =
                    self.create_stream_from_evaluation_plan(*e1.clone(), &operands[0], options.clone(), let_map);
                let (sig1, at1, beta_stream) =
                    self.create_stream_from_evaluation_plan(*e2.clone(), &operands[1], options.clone(), let_map);
                let (attrs, stream) = alpha_stream
                    .distribute(LHS, Temporal, DistributeOperatorType::Other, &at, &at1)
                    .since(
                        beta_stream.distribute(RHS, Temporal, DistributeOperatorType::Other, &at, &at1),
                        self.broadcast_time_stream(),
                        &at,
                        &at1,
                        interval,
                        options,
                    );
                (sig1, attrs, stream)
            }
            Until(e1, e2, interval) => {
                let (_, at, lhs) =
                    self.create_stream_from_evaluation_plan(*e1.clone(), &operands[0], options.clone(), let_map);
                let (sig, at1, rhs) =
                    self.create_stream_from_evaluation_plan(*e2.clone(), &operands[1], options.clone(), let_map);
                let (attrs, stream) = lhs
                    .distribute(LHS, Temporal, DistributeOperatorType::Other, &at, &at1)
                    .until(
                        rhs.distribute(RHS, Temporal, DistributeOperatorType::Other, &at, &at1),
                        self.broadcast_time_stream(),
                        &at,
                        &at1,
                        interval,
                        options,
                    );
                (sig, attrs, stream)
            }
            NegSince(e1, e2, interval) => {
                let (_, at, lhs) =
                    self.create_stream_from_evaluation_plan(*e1.clone(), &operands[0], options.clone(), let_map);
                let (sig, at1, rhs) =
                    self.create_stream_from_evaluation_plan(*e2.clone(), &operands[1], options.clone(), let_map);
                let (attrs, stream) = lhs
                    .distribute(LHS, Temporal, DistributeOperatorType::Other, &at, &at1)
                    .neg_since(
                        rhs.distribute(RHS, Temporal, DistributeOperatorType::Other, &at, &at1),
                        self.broadcast_time_stream(),
                        &at,
                        &at1,
                        interval,
                        // The caller's options, matching every sibling arm. This
                        // was `default_options()`, the only such call site in the
                        // file: it withheld the GC flags from this operator and,
                        // more importantly, everything that tells neg_since
                        // whether it sits on a LETPAST cycle (now its cycle
                        // ports).
                        options.clone(),
                    );
                (sig, attrs, stream)
            }
            NegUntil(e1, e2, interval) => {
                let (_, at, lhs) =
                    self.create_stream_from_evaluation_plan(*e1.clone(), &operands[0], options.clone(), let_map);
                let (sig, at1, rhs) =
                    self.create_stream_from_evaluation_plan(*e2.clone(), &operands[1], options.clone(), let_map);
                let (attrs, stream) = lhs
                    .distribute(LHS, Temporal, DistributeOperatorType::Other, &at, &at1)
                    .neg_until(
                        rhs.distribute(RHS, Temporal, DistributeOperatorType::Other, &at, &at1),
                        self.broadcast_time_stream(),
                        &at,
                        &at1,
                        interval,
                        options.clone(),
                    );
                (sig, attrs, stream)
            }
            Project(vars, expr) => {
                let (sig, at, stream) = self.create_stream_from_evaluation_plan(
                    *expr.clone(),
                    &operands[0],
                    options.with_domain_cut(cut1),
                    let_map,
                );
                let new_sig = get_wanted_indices(&at, &vars)
                    .0
                    .iter()
                    .map(|i| sig[*i].clone())
                    .collect::<Vec<SigType>>();
                let (at, stream) = stream.projection(&at, &vars);
                (new_sig, at, stream)
            }
            ExtendVar(var1, var2, expr) => {
                let (mut sig, at, stream) = self.create_stream_from_evaluation_plan(
                    *expr.clone(),
                    &operands[0],
                    options.with_domain_cut(cut1),
                    let_map,
                );
                let target_index = at
                    .iter()
                    .position(|fv| fv == &var1)
                    .expect("target attribute must exist");
                let (at, stream) = stream.equality(&mut at.clone(), &var1, &var2);
                sig.push(sig[target_index].clone());
                (sig, at, stream)
            }
            ExtendVal(name, arg, expr) => {
                let (mut sig, at, stream) = self.create_stream_from_evaluation_plan(
                    *expr.clone(),
                    &operands[0],
                    options.with_domain_cut(cut1),
                    let_map,
                );
                let (at, stream) = stream.extend(&mut at.clone(), &name, arg.clone());
                sig.push(constant_to_sig_type(arg));
                (sig, at, stream)
            }
            Filter(var, val, expr, bin_op) => {
                let (sig, at, stream) = self.create_stream_from_evaluation_plan(
                    *expr.clone(),
                    &operands[0],
                    options.with_domain_cut(cut1),
                    let_map,
                );
                let (at, stream) = stream.stream_filter(at, var, val, bin_op);
                (sig, at, stream)
            }
            NegFilter(var, val, expr) => {
                let (sig, at, stream) = self.create_stream_from_evaluation_plan(
                    *expr.clone(),
                    &operands[0],
                    options.with_domain_cut(cut1),
                    let_map,
                );
                let (at, stream) = stream.stream_filter_neg(at, var, val);
                (sig, at, stream)
            }
            Aggregation(result_var, agg_f, term_var, group_by, sub_f) => {
                if let Some(out) = self.neg_since_agg(&result_var, agg_f, &term_var, &group_by, &sub_f, &operands[0], &options, let_map) {
                    return self.memoized(plan, heads, out, cut, let_map);
                }
                if let Some(out) = self.neg_until_agg(&result_var, agg_f, &term_var, &group_by, &sub_f, &operands[0], &options, let_map) {
                    return self.memoized(plan, heads, out, cut, let_map);
                }
                let (sig, attrs, stream) = self.create_stream_from_evaluation_plan(
                    *sub_f.clone(),
                    &operands[0],
                    options.clone(),
                    let_map,
                );
                let term_index = get_term_index(&attrs, term_var.clone()).unwrap();
                let default_type = decide_default_type(sig[term_index].clone(), agg_f.clone());
                let result_type = aggregation_result_type(sig[term_index].clone(), &agg_f);
                if group_by.is_empty() {
                    let (new_attrs, new_stream) = stream.aggregation(
                        self.broadcast_time_stream(),
                        attrs.clone(),
                        result_var,
                        agg_f,
                        term_var,
                        group_by,
                        default_type,
                        &options,
                    );
                    (vec![result_type], new_attrs, new_stream)
                } else {
                    let group_by_indices = get_group_by_indices(&attrs, &group_by);
                    let mut new_sig = split_keys(sig.clone(), &group_by_indices).0;
                    new_sig.insert(0, result_type);
                    let (new_attrs, new_stream) = stream.aggregation(
                        self.broadcast_time_stream(),
                        attrs.clone(),
                        result_var,
                        agg_f,
                        term_var,
                        group_by,
                        default_type,
                        &options,
                    );
                    (new_sig, new_attrs, new_stream)
                }
            }
            OnceAgg(result_var, agg_f, term_var, group_by, lhs, interval) => {
                let (sig, attrs, stream) =
                    self.create_stream_from_evaluation_plan(*lhs.clone(), &operands[0], options.clone(), let_map);
                let term_index = get_term_index(&attrs, term_var.clone()).unwrap();
                let group_by_indices = get_group_by_indices(&attrs, &group_by);
                let mut new_sig = split_keys(sig.clone(), &group_by_indices).0;
                new_sig.insert(0, aggregation_result_type(sig[term_index].clone(), &agg_f));
                // On the LETPAST cycle exactly when the operand reads the
                // feedback (`options.cycle_ports()`).
                let (new_attrs, new_stream) = stream
                    .distribute_agg(RHS, &vec![], &attrs, &group_by)
                    .once_agg(
                        self.broadcast_time_stream(),
                        &attrs,
                        interval,
                        options,
                        agg_f,
                        result_var,
                        term_var,
                        group_by,
                    );
                (new_sig, new_attrs, new_stream)
            }
            EventuallyAgg(result_var, agg_f, term_var, group_by, lhs, interval) => {
                let (sig, attrs, stream) =
                    self.create_stream_from_evaluation_plan(*lhs.clone(), &operands[0], options.clone(), let_map);
                let term_index = get_term_index(&attrs, term_var.clone()).unwrap();
                let group_by_indices = get_group_by_indices(&attrs, &group_by);
                let mut new_sig = split_keys(sig.clone(), &group_by_indices).0;
                new_sig.insert(0, aggregation_result_type(sig[term_index].clone(), &agg_f));
                let (new_attrs, new_stream) = stream
                    .distribute_agg(RHS, &vec![], &attrs, &group_by)
                    .eventually_agg(
                        self.broadcast_time_stream(),
                        &attrs,
                        interval,
                        options,
                        agg_f,
                        result_var,
                        term_var,
                        group_by,
                    );
                (new_sig, new_attrs, new_stream)
            }
            SinceAgg(result_var, agg_f, term_var, group_by, lhs, rhs, interval) => {
                let (_, lhs_attrs, lhs_stream) =
                    self.create_stream_from_evaluation_plan(*lhs.clone(), &operands[0], options.clone(), let_map);
                let (sig, rhs_attrs, rhs_stream) =
                    self.create_stream_from_evaluation_plan(*rhs.clone(), &operands[1], options.clone(), let_map);

                let term_index = get_term_index(&rhs_attrs, term_var.clone()).unwrap();
                let group_by_indices = get_group_by_indices(&rhs_attrs, &group_by);
                let mut new_sig = split_keys(sig.clone(), &group_by_indices).0;
                new_sig.insert(0, aggregation_result_type(sig[term_index].clone(), &agg_f));

                // On the LETPAST cycle exactly when an operand reads the
                // feedback (`options.cycle_ports()`).
                let (new_attrs, new_stream) = lhs_stream
                    .distribute_agg(LHS, &lhs_attrs, &rhs_attrs, &group_by)
                    .since_agg(
                        rhs_stream.distribute_agg(RHS, &lhs_attrs, &rhs_attrs, &group_by),
                        self.broadcast_time_stream(),
                        &lhs_attrs,
                        &rhs_attrs,
                        interval,
                        options,
                        agg_f,
                        result_var,
                        term_var,
                        group_by,
                    );
                (new_sig, new_attrs, new_stream)
            }
            UntilAgg(result_var, agg_f, term_var, group_by, lhs, rhs, interval) => {
                let (_, lhs_attrs, lhs_stream) =
                    self.create_stream_from_evaluation_plan(*lhs.clone(), &operands[0], options.clone(), let_map);
                let (sig, rhs_attrs, rhs_stream) =
                    self.create_stream_from_evaluation_plan(*rhs.clone(), &operands[1], options.clone(), let_map);

                let term_index = get_term_index(&rhs_attrs, term_var.clone()).unwrap();
                let group_by_indices = get_group_by_indices(&rhs_attrs, &group_by);
                let mut new_sig = split_keys(sig.clone(), &group_by_indices).0;
                new_sig.insert(0, aggregation_result_type(sig[term_index].clone(), &agg_f));
                let (new_attrs, new_stream) = lhs_stream
                    .distribute_agg(LHS, &lhs_attrs, &rhs_attrs, &group_by)
                    .until_agg(
                        rhs_stream.distribute_agg(RHS, &lhs_attrs, &rhs_attrs, &group_by),
                        self.broadcast_time_stream(),
                        &lhs_attrs,
                        &rhs_attrs,
                        interval,
                        options,
                        agg_f,
                        result_var,
                        term_var,
                        group_by,
                    );
                (new_sig, new_attrs, new_stream)
            }
            /*MultiTemporal(mut ops, inner) => {
                let (sig, at, stream) = self.create_stream_from_evaluation_plan(*inner.clone(), options.clone(), let_map);
                let (top_level, top_interval) = ops.remove(0);
                let (lower_ops, lower_interval): (Vec<MergedTemporalOperator>, Vec<TimeInterval>) = ops.into_iter().unzip();
                let (attrs, stream) =stream
                    .distribute(RHS, Temporal, DistributeOperatorType::Other,&vec![], &at)
                    .multi_temporal_operator(self.time_stream.broadcast(), &at, top_interval, top_level, lower_interval,  lower_ops, options);
                (sig, attrs, stream)
            }*/
            TemporalConnectiveJoin(lhs_op, rhs_op, lhs, rhs) => {
                let (sig, at, lhs_stream) =
                    self.create_stream_from_evaluation_plan(*lhs, &operands[0], options.clone(), let_map);
                let (sig1, at1, rhs_stream) =
                    self.create_stream_from_evaluation_plan(*rhs, &operands[1], options.clone(), let_map);

                let new_sig = merge_signature(at.clone(), sig.clone(), at1.clone(), sig1.clone());
                let (new_attrs, new_stream) = if at == at1 {
                    lhs_stream
                        .distribute(LHS, Temporal, DistributeOperatorType::Other, &at, &at1)
                        .merged_join_operator_eq_attrs(
                            rhs_stream.distribute(
                                RHS,
                                Temporal,
                                DistributeOperatorType::Other,
                                &at,
                                &at1,
                            ),
                            self.broadcast_time_stream(),
                            &at,
                            lhs_op,
                            rhs_op,
                            options,
                        )
                } else {
                    lhs_stream
                        .distribute(LHS, Temporal, DistributeOperatorType::Other, &at, &at1)
                        .merged_join_operator(
                            rhs_stream.distribute(
                                RHS,
                                Temporal,
                                DistributeOperatorType::Other,
                                &at,
                                &at1,
                            ),
                            self.broadcast_time_stream(),
                            &at,
                            &at1,
                            lhs_op,
                            rhs_op,
                            options,
                        )
                };
                (new_sig, new_attrs, new_stream)
            }
            TemporalConnectiveUnion(lhs_op, rhs_op, lhs, rhs) => {
                let (sig, at, lhs_stream) =
                    self.create_stream_from_evaluation_plan(*lhs, &operands[0], options.clone(), let_map);
                let (sig1, at1, rhs_stream) =
                    self.create_stream_from_evaluation_plan(*rhs, &operands[1], options.clone(), let_map);

                let new_sig = merge_signature(at.clone(), sig.clone(), at1.clone(), sig1.clone());
                let (new_attrs, new_stream) = lhs_stream
                    .distribute(LHS, Temporal, DistributeOperatorType::Other, &at, &at1)
                    .merged_union_operator(
                        rhs_stream.distribute(
                            RHS,
                            Temporal,
                            DistributeOperatorType::Other,
                            &at,
                            &at1,
                        ),
                        self.broadcast_time_stream(),
                        &at,
                        &at1,
                        lhs_op,
                        rhs_op,
                        options,
                    );
                (new_sig, new_attrs, new_stream)
            }
            TemporalConnectiveAntiJoin(lhs_op, rhs_op, lhs, rhs) => {
                // The fused form of `lhs AND NOT ONCE_I rhs` answers what the
                // plain plan's node answers, by the same operator.
                if let Some(out) = self.asked_join(&plan, &operands, &options, let_map) {
                    return self.memoized(plan, heads, out, cut, let_map);
                }
                let (sig, at, lhs_stream) =
                    self.create_stream_from_evaluation_plan(*lhs, &operands[0], options.clone(), let_map);
                let (sig1, at1, rhs_stream) =
                    self.create_stream_from_evaluation_plan(*rhs, &operands[1], options.clone(), let_map);

                let new_sig = merge_signature(at.clone(), sig.clone(), at1.clone(), sig1.clone());
                let (new_attrs, new_stream) = lhs_stream
                    .distribute(LHS, Temporal, DistributeOperatorType::Other, &at, &at1)
                    .merged_anti_join_operator(
                        rhs_stream.distribute(
                            RHS,
                            Temporal,
                            DistributeOperatorType::Other,
                            &at,
                            &at1,
                        ),
                        self.broadcast_time_stream(),
                        &at,
                        &at1,
                        lhs_op,
                        rhs_op,
                        options,
                    );
                (new_sig, new_attrs, new_stream)
            }
            Error(m) => {
                panic!("{:?}", m);
            }
            _ => panic!("Evaluation operator not recognised: {:?}", plan),
        };

        self.memoized(plan, heads, out, cut, let_map)
    }

    fn memoized(
        &mut self,
        plan: Expr,
        heads: &LetPastHeads,
        out: InternalReturn<'scope, TDataTime>,
        cut: bool,
        let_map: &HashMap<(String, usize), (Vec<SigType>, MonitorStream<'scope, TDataTime>)>,
    ) -> InternalReturn<'scope, TDataTime> {
        // A subformula built under a cut may hold outside the time domain, so it
        // is not shared with an occurrence whose verdicts there are kept.
        if !mentions_let_bound_fact(&plan, let_map) && !cut {
            self.stream_map.insert((plan, heads.clone()), out.clone());
        }
        out
    }

    /// `r <- f t; g ((NOT A) SINCE_I C)` with g not empty as NOT SINCE's family
    /// read for where each valuation of C holds (`PastOperators::neg_since_agg`),
    /// outside LETPAST definitions (so never on a cycle), with or without
    /// `--tp-eq-ts`: the plain NOT SINCE sends every live valuation of C again
    /// at every settled time point, the family only where one starts or stops
    /// holding; A's, t's and g's variables are checked when the streams are
    /// built. Signature and attributes are the plain aggregation's. None when
    /// the shape does not apply; the streams built for the check are memoized,
    /// so the plain plan reuses them.
    fn neg_since_agg(
        &mut self,
        result_var: &String,
        agg_f: AggFunc,
        term_var: &String,
        group_by: &Vec<String>,
        sub_f: &Expr,
        sub_heads: &LetPastHeads,
        options: &OperatorOptions,
        let_map: &mut HashMap<(String, usize), (Vec<SigType>, MonitorStream<'scope, TDataTime>)>,
    ) -> Option<InternalReturn<'scope, TDataTime>> {
        if !options.asked_joins() || options.get_is_in_let_past() || group_by.is_empty() {
            return None;
        }
        let NegSince(alpha_plan, beta_plan, interval) = sub_f else {
            return None;
        };
        let operands = sub_heads.of_operands(sub_f);
        let (_, alpha_attrs, alpha_stream) =
            self.create_stream_from_evaluation_plan(*alpha_plan.clone(), &operands[0], options.clone(), let_map);
        let (beta_sig, beta_attrs, beta_stream) =
            self.create_stream_from_evaluation_plan(*beta_plan.clone(), &operands[1], options.clone(), let_map);
        let among = |inner: &Vec<String>| inner.iter().all(|v| beta_attrs.contains(v));
        if !among(&alpha_attrs) || !among(group_by) || !beta_attrs.contains(term_var) {
            return None;
        }
        let term_index = get_term_index(&beta_attrs, term_var.clone()).unwrap();
        let group_by_indices = get_group_by_indices(&beta_attrs, group_by);
        let mut sig = split_keys(beta_sig.clone(), &group_by_indices).0;
        sig.insert(0, aggregation_result_type(beta_sig[term_index].clone(), &agg_f));
        let alpha = alpha_stream.distribute_agg(LHS, &alpha_attrs, &beta_attrs, group_by);
        let beta = beta_stream.distribute_agg(RHS, &alpha_attrs, &beta_attrs, group_by);
        let (attrs, stream) = alpha.neg_since_agg(
            beta,
            self.broadcast_time_stream(),
            &alpha_attrs,
            &beta_attrs,
            *interval,
            options.clone(),
            agg_f,
            result_var.clone(),
            term_var.clone(),
            group_by.clone(),
        );
        Some((sig, attrs, stream))
    }

    /// `r <- f t; g ((NOT A) UNTIL_I C)` with g not empty as NOT UNTIL's family
    /// read for where each valuation of C holds
    /// (`FutureOperators::neg_until_agg`): lazy, outside LETPAST definitions,
    /// without `--tp-eq-ts`, A's, t's and g's variables among C's. None when
    /// the shape does not apply; the streams built for the check are memoized,
    /// so the plain plan reuses them.
    fn neg_until_agg(
        &mut self,
        result_var: &String,
        agg_f: AggFunc,
        term_var: &String,
        group_by: &Vec<String>,
        sub_f: &Expr,
        sub_heads: &LetPastHeads,
        options: &OperatorOptions,
        let_map: &mut HashMap<(String, usize), (Vec<SigType>, MonitorStream<'scope, TDataTime>)>,
    ) -> Option<InternalReturn<'scope, TDataTime>> {
        if !options.asked_joins() || options.get_is_in_let_past() || options.tp_eq_ts() || group_by.is_empty() {
            return None;
        }
        let NegUntil(alpha_plan, beta_plan, interval) = sub_f else {
            return None;
        };
        let operands = sub_heads.of_operands(sub_f);
        let (_, alpha_attrs, alpha_stream) =
            self.create_stream_from_evaluation_plan(*alpha_plan.clone(), &operands[0], options.clone(), let_map);
        let (beta_sig, beta_attrs, beta_stream) =
            self.create_stream_from_evaluation_plan(*beta_plan.clone(), &operands[1], options.clone(), let_map);
        let among = |inner: &Vec<String>| inner.iter().all(|v| beta_attrs.contains(v));
        if !among(&alpha_attrs) || !among(group_by) || !beta_attrs.contains(term_var) {
            return None;
        }
        let term_index = get_term_index(&beta_attrs, term_var.clone()).unwrap();
        let group_by_indices = get_group_by_indices(&beta_attrs, group_by);
        let mut sig = split_keys(beta_sig.clone(), &group_by_indices).0;
        sig.insert(0, aggregation_result_type(beta_sig[term_index].clone(), &agg_f));
        let alpha = alpha_stream.distribute_agg(LHS, &alpha_attrs, &beta_attrs, group_by);
        let beta = beta_stream.distribute_agg(RHS, &alpha_attrs, &beta_attrs, group_by);
        let (attrs, stream) = alpha.neg_until_agg(
            beta,
            self.broadcast_time_stream(),
            &alpha_attrs,
            &beta_attrs,
            *interval,
            options.clone(),
            agg_f,
            result_var.clone(),
            term_var.clone(),
            group_by.clone(),
        );
        Some((sig, attrs, stream))
    }

    /// A join or an anti-join of an operand free of temporal operators (the
    /// asker) with a past formula, as the past formula's family asked by the
    /// asker's facts at their own time points (`asked_shape`):
    /// `B AND ((NOT A) SINCE_I C)` in either order (`neg_since_join`), and
    /// `A AND NOT ONCE_I B`, also fused under `--merged-connectives`
    /// (`once_join`). Outside LETPAST definitions (so never on a cycle), the
    /// asker free of LET-bound predicates, the asked formula's variables
    /// among the asker's (and A's among C's). A bounded ONCE erodes only over
    /// a covering operand, the anti-join's own gate. Signature and attribute
    /// order are the join's, the anti-join's the asker's. None when the shape
    /// does not apply; the streams built for the check are memoized, so the
    /// plain plan reuses them.
    fn asked_join(
        &mut self,
        plan: &Expr,
        operands: &[LetPastHeads],
        options: &OperatorOptions,
        let_map: &mut HashMap<(String, usize), (Vec<SigType>, MonitorStream<'scope, TDataTime>)>,
    ) -> Option<InternalReturn<'scope, TDataTime>> {
        if !options.asked_joins() || options.get_is_in_let_past() {
            return None;
        }
        let AskedShape { asker, asker_first, asked, keep } = asked_shape(plan)?;
        if mentions_let_bound_fact(asker, let_map) {
            return None;
        }
        // The asker's settled set is read per stretch: it is covering, as
        // every subtree free of temporal operators and LET-bound predicates.
        #[cfg(any(test, debug_assertions, feature = "checks"))]
        {
            let cm = &self.covering_map;
            assert!(subtree_is_covering(asker, &|n, a| cm.get(&(n.to_string(), a)).copied()), "an asker that is not covering: {asker:?}");
        }
        let (asker_heads, asked_heads) = if asker_first { (&operands[0], &operands[1]) } else { (&operands[1], &operands[0]) };
        // The asked formula's operands: those of the asked node, or, in the
        // fused node, the node's own second operand.
        let asked_operands = match plan {
            TemporalConnectiveAntiJoin(..) => vec![asked_heads.clone()],
            Join(e1, e2) | Antijoin(e1, e2) => asked_heads.of_operands(if asker_first { e2 } else { e1 }),
            _ => unreachable!("asked_shape reads joins and anti-joins only"),
        };
        let (asker_sig, asker_attrs, asker_stream) =
            self.create_stream_from_evaluation_plan(asker.clone(), asker_heads, options.clone(), let_map);
        let among = |inner: &Vec<String>, outer: &Vec<String>| inner.iter().all(|v| outer.contains(v));
        match asked {
            AskedPast::NegSince { alpha, beta, interval } => {
                let (_, alpha_attrs, alpha_stream) =
                    self.create_stream_from_evaluation_plan(alpha.clone(), &asked_operands[0], options.clone(), let_map);
                let (beta_sig, beta_attrs, beta_stream) =
                    self.create_stream_from_evaluation_plan(beta.clone(), &asked_operands[1], options.clone(), let_map);
                if !among(&beta_attrs, &asker_attrs) || !among(&alpha_attrs, &beta_attrs) {
                    return None;
                }
                let ((at, sig), (at1, sig1)) = if asker_first {
                    ((asker_attrs.clone(), asker_sig), (beta_attrs.clone(), beta_sig))
                } else {
                    ((beta_attrs.clone(), beta_sig), (asker_attrs.clone(), asker_sig))
                };
                let out_sig = merge_signature(at.clone(), sig, at1.clone(), sig1);
                let out_attrs = merge_variables_string(at, at1);
                // tp = ts: the window is arithmetic. It measures between B's time
                // point (the question) and C's (the witness), and both are time
                // points of the trace, whose timestamp is its number: B holds only
                // where facts are, and no C holds below the trace's start (TRUE and
                // `x = c` hold from there on, see `range_leaf`; an operator that
                // puts verdicts before its operand holds them back below it, see
                // `operators::start_rule`).
                let stream = alpha_stream.neg_since_join(
                    beta_stream,
                    asker_stream,
                    self.broadcast_time_stream(),
                    &alpha_attrs,
                    &beta_attrs,
                    &asker_attrs,
                    &out_attrs,
                    interval,
                    options.clone(),
                );
                Some((out_sig, out_attrs, stream))
            }
            AskedPast::Once { beta, interval } => {
                let (_, beta_attrs, beta_stream) =
                    self.create_stream_from_evaluation_plan(beta.clone(), &asked_operands[0], options.clone(), let_map);
                if !among(&beta_attrs, &asker_attrs) {
                    return None;
                }
                // The anti-join's gate: a bounded ONCE erodes only over an
                // operand whose stamps cover their payloads.
                let mut once_options = options.clone();
                let cm = &self.covering_map;
                once_options.set_rhs_is_covering(subtree_is_covering(beta, &|n, a| cm.get(&(n.to_string(), a)).copied()));
                // tp = ts: the window is arithmetic, as for the NOT SINCE join
                // above: the question is a fact's time point.
                let stream = beta_stream.once_join(
                    asker_stream,
                    self.broadcast_time_stream(),
                    &beta_attrs,
                    &asker_attrs,
                    &asker_attrs,
                    interval,
                    keep,
                    once_options,
                );
                Some((asker_sig, asker_attrs, stream))
            }
        }
    }

    fn stream_exists(&self, plan: Expr, heads: &LetPastHeads) -> bool {
        self.stream_map.contains_key(&(plan, heads.clone()))
    }

    fn get_stream(&self, plan: Expr, heads: &LetPastHeads) -> InternalReturn<'scope, TDataTime> {
        if !self.stream_exists(plan.clone(), heads) {
            panic!(
                "Attempting to use an uninitialised stream for {:?}",
                plan.clone()
            )
        }
        self.stream_map.get(&(plan, heads.clone())).unwrap().clone()
    }
}

pub fn split_fact(f: &Expr) -> (String, Vec<Arg>) {
    if let Fact(n, v) = f {
        (n.clone(), v.clone())
    } else {
        (String::new(), Vec::new())
    }
}

pub fn assign_d_vars(f_args: &[Arg], d_args: Vec<Constant>) -> Option<Vec<Constant>> {
    let mut assignment: HashMap<String, Constant> = HashMap::default();
    let mut new_d_vars = vec![];
    for (f_arg, d_arg) in zip(f_args.iter(), d_args.iter()) {
        match f_arg {
            Var(var_name) => match assignment.get(var_name) {
                None => {
                    assignment.insert(var_name.to_string(), d_arg.clone());
                    new_d_vars.push(d_arg.clone())
                }
                Some(v) => {
                    if v != d_arg {
                        return None;
                    }
                }
            },
            Cst(v) => {
                if v != d_arg {
                    return None;
                }
            }
        }
    }

    Some(new_d_vars)
}

/// tp = ts: the domain cuts (see `OperatorOptions::domain_cut`) the operands of
/// `plan` are built under, given the cut on `plan` itself. A bounded ONCE that
/// answers by arithmetic also answers for the time points after the trace,
/// and holds there where one the time stream feeds does not. A verdict there
/// is harmless only once something meets it with a side that holds only at
/// time points facts name: a join partner, or the positive side of an
/// anti-join for its negated side. Projections, extensions, filters and
/// unions keep their operands' time points, so a cut on them passes through;
/// every other operator needs exact operands. (Only ONCE reads the cut: every
/// other operator on the identity puts its verdicts where its operands hold,
/// or at or before them, inside the trace.)
fn operand_cuts<V>(
    plan: &Expr,
    cut: bool,
    tp_eq_ts: bool,
    let_map: &HashMap<(String, usize), V>,
) -> (bool, bool) {
    if !tp_eq_ts {
        return (false, false);
    }
    match plan {
        // Under a cut both operands pass it on. Otherwise one side is the
        // partner, built without a cut and so exact.
        Join(a, b) => {
            if cut {
                (true, true)
            } else if reaches_window(b) && holds_only_at_fact_time_points(a, let_map) {
                (false, true)
            } else if reaches_window(a) && holds_only_at_fact_time_points(b, let_map) {
                (true, false)
            } else {
                (false, false)
            }
        }
        Antijoin(a, _) => (cut, cut || holds_only_at_fact_time_points(a, let_map)),
        UnionJoin(_, _)
        | Project(_, _)
        | ExtendVar(_, _, _)
        | ExtendVal(_, _, _)
        | Filter(_, _, _, _)
        | NegFilter(_, _, _) => (cut, cut),
        _ => (false, false),
    }
}

/// tp = ts: does the bounded ONCE `plan` answer by arithmetic? Only under a
/// cut, and only over an operand that holds at time points facts name alone:
/// a beta there has, at every time point a fact names, exactly the window the
/// time stream gives it. Every other bounded ONCE, among them one over another
/// window, knows only the timestamps of the time points the time messages
/// named (`TimestampLookup::IdentityInTrace`).
fn answers_by_arithmetic<V>(plan: &Expr, cut: bool, let_map: &HashMap<(String, usize), V>) -> bool {
    match plan {
        Once(a, interval) => cut && !interval.is_infinite() && holds_only_at_fact_time_points(a, let_map),
        _ => false,
    }
}

/// tp = ts: does every verdict of `e` lie at a time point a fact names?
/// Conservative, true only where each verdict sits at a fact's time point:
/// base predicates and the relational connectives over them. Not a temporal
/// operator: a window also holds at a time point no fact names (an empty one,
/// one only a claim settles, one after the last fact), and TRUE also before
/// the first one. Nor a let-bound name.
fn holds_only_at_fact_time_points<V>(e: &Expr, let_map: &HashMap<(String, usize), V>) -> bool {
    match e {
        EMPTY => true,
        Fact(name, args) => !let_map.contains_key(&(name.clone(), args.len())),
        Join(a, b) => holds_only_at_fact_time_points(a, let_map) || holds_only_at_fact_time_points(b, let_map),
        UnionJoin(a, b) => holds_only_at_fact_time_points(a, let_map) && holds_only_at_fact_time_points(b, let_map),
        Antijoin(a, _) => holds_only_at_fact_time_points(a, let_map),
        Project(_, a)
        | ExtendVar(_, _, a)
        | ExtendVal(_, _, a)
        | Filter(_, _, a, _)
        | NegFilter(_, _, a) => holds_only_at_fact_time_points(a, let_map),
        _ => false,
    }
}

/// tp = ts: the operators of `policy`'s plan that answer timestamps by the
/// identity under the flag, decided by the same rules as the constructor's
/// walk: SINCE, UNTIL, their negations and aggregations (the lazy negated
/// SINCE join is its NegSince), EVENTUALLY, its aggregation and NEXT, and the
/// bounded ONCE that answer by arithmetic. A LETPAST body knows only the time
/// points the time messages named.
#[cfg(test)]
pub(crate) fn identity_operators(policy: &str) -> Vec<Expr> {
    fn walk(e: &Expr, cut: bool, identity: bool, bound: &mut HashMap<(String, usize), ()>, out: &mut Vec<Expr>) {
        let cut = cut && identity;
        let on_identity = match e {
            Since(..)
            | Until(..)
            | NegSince(..)
            | NegUntil(..)
            | SinceAgg(..)
            | UntilAgg(..)
            | Eventually(..)
            | EventuallyAgg(..)
            | Next(..) => identity,
            _ => answers_by_arithmetic(e, cut, bound),
        };
        if on_identity {
            out.push(e.clone());
        }
        let (cut1, cut2) = operand_cuts(e, cut, identity, bound);
        match e {
            Join(a, b) | UnionJoin(a, b) | Antijoin(a, b) => {
                walk(a, cut1, identity, bound, out);
                walk(b, cut2, identity, bound, out);
            }
            Project(_, a)
            | ExtendVar(_, _, a)
            | ExtendVal(_, _, a)
            | Filter(_, _, a, _)
            | NegFilter(_, _, a) => walk(a, cut1, identity, bound, out),
            Once(a, _)
            | Eventually(a, _)
            | Prev(a, _)
            | Next(a, _)
            | Aggregation(_, _, _, _, a)
            | OnceAgg(_, _, _, _, a, _)
            | EventuallyAgg(_, _, _, _, a, _) => walk(a, cut1, identity, bound, out),
            Since(a, b, _)
            | Until(a, b, _)
            | NegSince(a, b, _)
            | NegUntil(a, b, _)
            | SinceAgg(_, _, _, _, a, b, _)
            | UntilAgg(_, _, _, _, a, b, _) => {
                walk(a, cut1, identity, bound, out);
                walk(b, cut2, identity, bound, out);
            }
            // A LETPAST body knows only the time points the time messages
            // named; both bodies bind the name for the IN part.
            LetPast(name, args, a, b) | LetSimple(name, args, a, b) => {
                walk(a, false, identity && matches!(e, LetSimple(..)), bound, out);
                let key = (name.clone(), args.len());
                let shadowed = bound.insert(key.clone(), ());
                walk(b, false, identity, bound, out);
                if shadowed.is_none() {
                    bound.remove(&key);
                }
            }
            FULL | EMPTY | Fact(_, _) | Equals(_, _, _) | VarEquals(_, _, _) => {}
            other => panic!("identity_operators does not cover {other:?}"),
        }
    }
    let plan = optimize_evaluation_plan(generate_evaluation_plan(&parse_formula(policy)));
    let mut out = Vec::new();
    walk(&plan, false, true, &mut HashMap::default(), &mut out);
    out
}

/// tp = ts: can a cut on `e` reach a bounded ONCE?
fn reaches_window(e: &Expr) -> bool {
    match e {
        Once(_, interval) => !interval.is_infinite(),
        Project(_, a)
        | ExtendVar(_, _, a)
        | ExtendVal(_, _, a)
        | Filter(_, _, a, _)
        | NegFilter(_, _, a) => reaches_window(a),
        Join(a, b) | UnionJoin(a, b) | Antijoin(a, b) => reaches_window(a) || reaches_window(b),
        _ => false,
    }
}

/// The shape of a join or an anti-join that a past formula's family answers,
/// asked by the other operand's facts (`DataflowConstructor::asked_join`).
pub(crate) struct AskedShape<'p> {
    /// The operand whose facts ask: free of temporal operators.
    pub asker: &'p Expr,
    /// Whether the asker is the left operand (the join's attribute order).
    pub asker_first: bool,
    pub asked: AskedPast<'p>,
    /// What the join keeps of the asker's facts.
    pub keep: Keep,
}

/// The past formula an asked join asks.
pub(crate) enum AskedPast<'p> {
    /// `(NOT alpha) SINCE_interval beta`.
    NegSince { alpha: &'p Expr, beta: &'p Expr, interval: TimeInterval },
    /// `ONCE_interval beta`.
    Once { beta: &'p Expr, interval: TimeInterval },
}

/// The asked joins (`AskedShape`): `B AND ((NOT A) SINCE_I C)` in either order,
/// `A AND NOT ONCE_I B`, and its fused form under `--merged-connectives`, the
/// asker free of temporal operators. The variables are checked when the
/// streams are built (`DataflowConstructor::asked_join`).
pub(crate) fn asked_shape(plan: &Expr) -> Option<AskedShape<'_>> {
    let (asker, asker_first, asked, keep) = match plan {
        Join(l, r) => {
            let (b, asker_first, other) = match (l.as_ref(), r.as_ref()) {
                (b, other @ NegSince(..)) if is_non_temporal(b) => (b, true, other),
                (other @ NegSince(..), b) if is_non_temporal(b) => (b, false, other),
                _ => return None,
            };
            let NegSince(alpha, beta, interval) = other else { unreachable!("matched above") };
            (b, asker_first, AskedPast::NegSince { alpha, beta, interval: *interval }, Keep::Holding)
        }
        Antijoin(a, other) if is_non_temporal(a) => {
            let Once(beta, interval) = other.as_ref() else { return None };
            (a.as_ref(), true, AskedPast::Once { beta, interval: *interval }, Keep::NotHolding)
        }
        TemporalConnectiveAntiJoin(OperatorTyp::BaseOp, OperatorTyp::PastOp(interval), a, beta) if is_non_temporal(a) => {
            (a.as_ref(), true, AskedPast::Once { beta, interval: *interval }, Keep::NotHolding)
        }
        _ => return None,
    };
    Some(AskedShape { asker, asker_first, asked, keep })
}

/// Whether every verdict of `plan` is at the time point of the facts it rests
/// on: no temporal operator and no LET.
fn is_non_temporal(plan: &Expr) -> bool {
    match plan {
        FULL | EMPTY | Fact(_, _) | Equals(_, _, _) | VarEquals(_, _, _) => true,
        Not(e)
        | Project(_, e)
        | ExtendVar(_, _, e)
        | ExtendVal(_, _, e)
        | Filter(_, _, e, _)
        | NegFilter(_, _, e)
        | Aggregation(_, _, _, _, e) => is_non_temporal(e),
        Join(l, r) | UnionJoin(l, r) | Antijoin(l, r) => is_non_temporal(l) && is_non_temporal(r),
        _ => false,
    }
}

// A subplan that mentions a Let-bound predicate (by name+arity — the let_map
// key) is only meaningful under the bindings active while it is built: exclude
// such plans from the `stream_map` memoization in both directions.
// A lookup could resurrect a stream wired under DIFFERENT bindings (or none),
// and an insert would leak this Let's wiring past its scope.
// `extract_base_blue_prints` already filters occurrences bound by Lets inside
// `plan` itself, so only free predicate uses are consulted.
fn mentions_let_bound_fact<V>(plan: &Expr, let_map: &HashMap<(String, usize), V>) -> bool {
    if let_map.is_empty() {
        return false;
    }
    extract_base_blue_prints(plan.clone()).iter().any(|f| {
        if let Fact(name, args) = f {
            let_map.contains_key(&(name.clone(), args.len()))
        } else {
            false
        }
    })
}

pub fn get_reordered_indices(pred_args: &mut Vec<Arg>, alpha_attrs: &Vec<String>) -> Vec<usize> {
    let mut indices = Vec::with_capacity(alpha_attrs.len());
    let alpha_args: Vec<Arg> = alpha_attrs
        .iter()
        .map(|attr| Var(attr.to_string()))
        .collect();
    for arg in alpha_args {
        let index = pred_args.iter().position(|a| arg == *a).unwrap();
        indices.push(index)
    }
    return indices;
}

pub fn decide_default_type(default: SigType, agg_fn: AggFunc) -> Constant {
    match default {
        SigType::INT => Int(0),
        SigType::STRING => match agg_fn {
            AggFunc::Cnt => Int(0),
            AggFunc::Max | AggFunc::Min => Constant::Str("".to_string()),
            AggFunc::Sum | AggFunc::Avg | AggFunc::Med => {
                panic!("Aggregation SUM/AVG/MED Operation undefined on Strings")
            }
        },
        SigType::FLOAT => match agg_fn {
            AggFunc::Sum | AggFunc::Avg | AggFunc::Cnt | AggFunc::Med => {
                Flt(DecimalOrInf::Decimal(Decimal::new(0f64)))
            }
            AggFunc::Max => Flt(MinusInf),
            AggFunc::Min => Flt(PlusInf),
        },
    }
}

/// The cycle ports the constructor's walk sets for each operator of
/// `policy`'s plan that has a port on a LETPAST loop, in walk order, decided
/// by the same rules as that walk: a LETPAST name is its own feedback (no
/// guards) inside its definition and its definition's count in its body, a
/// LET name its definition's count in its body.
#[cfg(test)]
pub(crate) fn letpast_cycle_ports(policy: &str) -> Vec<(Expr, CyclePorts)> {
    fn set(guards: &mut HashMap<(String, usize), usize>, key: &(String, usize), g: Option<usize>) -> Option<usize> {
        match g {
            Some(g) => guards.insert(key.clone(), g),
            None => guards.remove(key),
        }
    }
    fn walk(e: &Expr, guards: &mut HashMap<(String, usize), usize>, out: &mut Vec<(Expr, CyclePorts)>) {
        match e {
            LetPast(name, args, alpha, beta) => {
                let key = (name.clone(), args.len());
                let shadowed = set(guards, &key, Some(0));
                walk(alpha, guards, out);
                set(guards, &key, shadowed);
                let definition = letpast_definition_guards(&key, alpha, guards);
                let shadowed = set(guards, &key, definition);
                walk(beta, guards, out);
                set(guards, &key, shadowed);
            }
            LetSimple(name, args, alpha, beta) => {
                walk(alpha, guards, out);
                let key = (name.clone(), args.len());
                let definition = if guards.is_empty() { None } else { fewest_guards(alpha, guards) };
                let shadowed = set(guards, &key, definition);
                walk(beta, guards, out);
                set(guards, &key, shadowed);
            }
            _ => {
                let ports = if guards.is_empty() { CyclePorts::NONE } else { cycle_ports(e, guards) };
                if ports != CyclePorts::NONE {
                    out.push((e.clone(), ports));
                }
                for child in e.children() {
                    walk(child, guards, out);
                }
            }
        }
    }
    let plan = optimize_evaluation_plan(generate_evaluation_plan(&parse_formula(policy)));
    let mut out = Vec::new();
    walk(&plan, &mut HashMap::default(), &mut out);
    out
}

#[cfg(test)]
mod letpast_cycle_ports_tests {
    use super::{fewest_guards, letpast_cycle_ports};
    use crate::dataflow_constructor::evaluation_plan_generator::{
        generate_evaluation_plan, monitorable, optimize_evaluation_plan, Expr,
    };
    use crate::parse_formula;
    use crate::progress::frontiers::Port;

    /// The LETPAST formulas of the repository's sources the gate accepts:
    /// the verify matrix, `tools/regression_replays.sh`, the LETPAST tests.
    const ACCEPTED: &[&str] = &[
        // verify_matrix.rs: lp-1, lp-2, lp-3, lp-4, lp-5, oaggl-2
        "LETPAST rec(x,y) = (ONCE[1,5] ((rec(x,y) OR A(x,y)) AND (NOT B(x,y)))) IN rec(x,y)",
        "LETPAST rec(x,y) = (ONCE[1,5] (EXISTS u. (EXISTS v. ((rec(x,y) OR A(x,y)) AND B(u,v))))) IN rec(x,y)",
        "LETPAST rec(x,y) = ((B(x,y)) OR ((NOT A(x,y)) SINCE [1,5] rec(x,y))) IN rec(x,y)",
        "LETPAST rec(x,y) = (B(x,y)) OR (LET q(x,y) = ((PREVIOUS [1,5] rec(x,y)) OR (BB(x,y))) IN ((A(x,y)) AND (NOT q(x,y)))) IN rec(x,y)",
        "LETPAST rec(x,y) = ((B(x,y)) OR ((NOT A(x,y)) SINCE [1,*) rec(x,y))) IN rec(x,y)",
        "LETPAST rec(z,y) = (z <- CNT x; y (ONCE [1,5] (A(x,y) AND (NOT rec(x,y))))) IN rec(z,y)",
        // regression_replays.sh
        "LETPAST rec(x,y) = (ONCE[1,5] (A(x,y) AND (NOT rec(x,y)))) IN rec(x,y)",
        "LETPAST rec(x,y) = (ONCE[1,5] ((rec(x,y) OR A(x,y)) AND (NOT (rec(x,y) OR B(x,y))))) IN rec(x,y)",
        "LETPAST rec(z,y) = (z <- CNT x; y (ONCE [1,5] ((A(x,y) OR rec(x,y)) AND (NOT C(x,y))))) IN rec(z,y)",
        "LETPAST rec(z,y) = (z <- CNT x; y (ONCE [1,5] (A(x,y) AND (NOT (PREVIOUS [1,5] rec(x,y)))))) IN rec(z,y)",
        "LETPAST rec(x,y) = ((NOT A(x,y)) SINCE [1,5] ((B(x,y)) OR (rec(x,y)))) IN rec(x,y)",
        "LETPAST rec(z,y) = (z <- CNT x; y ((NOT B(x,y)) SINCE [1,5] (A(x,y) OR rec(x,y)))) IN rec(z,y)",
        "LETPAST rec(x,y) = (B(x,y)) OR (LET q(x,y) = ((PREVIOUS [1,5] rec(x,y)) OR (BB(x,y))) IN ((q(x,y)) AND (NOT A(x,y)))) IN rec(x,y)",
        "LETPAST rec(x,y) = (B(x,y)) OR (LET q(x,y) = ((PREVIOUS [1,5] rec(x,y)) OR (BB(x,y))) IN (EXISTS u. (EXISTS v. ((q(x,y)) AND (A(u,v)))))) IN rec(x,y)",
        "LETPAST rec(x,y) = (ONCE[1,5] (A(x,y) AND (NOT (rec(x,y) OR B(x,y))))) IN rec(x,y)",
        "LETPAST rec(x,y) = (ONCE[1,5] (A(x,y) AND (NOT (B(x,y) OR rec(x,y))))) IN rec(x,y)",
        // dataflow_constructor_test.rs, tp_eq_ts_equivalence_test.rs, monitorability_gate.rs
        "LETPAST rec(x) = (a(x) OR ONCE [1,10) rec(x)) IN rec(x) AND b(x)",
        "LETPAST rec(x) = a(x) OR PREVIOUS [0,*) rec(x) IN rec(x) AND b(x)",
        "LETPAST rec(x) = PREVIOUS [1,1] (a(x) OR rec(x)) IN rec(x)",
        "LETPAST rec(x0) = ONCE [1,2] (C(x0) OR rec(x0)) IN rec(x0)",
        "LETPAST P(x) = (ONCE [0,5] A(x)) OR (PREVIOUS [0,5] P(x)) IN P(y)",
    ];

    fn plan(policy: &str) -> Expr {
        optimize_evaluation_plan(generate_evaluation_plan(&parse_formula(policy)))
    }

    /// The fewest guards between a read of the recursion and the output of
    /// the outermost LETPAST definition of `policy`.
    fn definition_guards(policy: &str) -> Option<usize> {
        let Expr::LetPast(name, args, alpha, _) = plan(policy) else {
            panic!("`{policy}` is not planned as a LETPAST");
        };
        fewest_guards(&alpha, &std::iter::once(((name, args.len()), 0)).collect())
    }

    /// Every accepted definition has a strict-past guard on every path from
    /// a read of the recursion, which is what VeriMon's condition requires
    /// and the constructor asserts; the ONCE aggregation over `NOT PREVIOUS
    /// rec` has two on its only path.
    #[test]
    fn every_accepted_definition_has_a_guard_on_every_path() {
        for (i, policy) in ACCEPTED.iter().enumerate() {
            assert!(monitorable(&generate_evaluation_plan(&parse_formula(policy))).is_ok(), "`{policy}`");
            assert_eq!(definition_guards(policy), Some(if i == 9 { 2 } else { 1 }), "`{policy}`");
        }
        // monitorability_gate.rs: the recursion at the current time point.
        let unguarded = "LETPAST P(x) = A(x) OR P(x) IN P(y)";
        assert!(monitorable(&generate_evaluation_plan(&parse_formula(unguarded))).is_err());
        assert_eq!(definition_guards(unguarded), Some(0));
    }

    /// A compact spelling of an operator's cycle ports: its kind and the
    /// guards below each port on the loop.
    fn spelled(policy: &str) -> Vec<(&'static str, Option<usize>, Option<usize>)> {
        letpast_cycle_ports(policy)
            .into_iter()
            .map(|(e, ports)| {
                let kind = match e {
                    Expr::Once(..) => "ONCE",
                    Expr::OnceAgg(..) => "ONCE agg",
                    Expr::NegSince(..) => "NOT SINCE",
                    Expr::Prev(..) => "PREVIOUS",
                    Expr::Antijoin(..) => "anti-join",
                    Expr::Join(..) => "join",
                    Expr::UnionJoin(..) => "union",
                    Expr::Project(..) => "projection",
                    Expr::Aggregation(..) => "aggregation",
                    other => panic!("unexpected operator on the loop: {other:?}"),
                };
                (kind, ports.guards_below(Port::Alpha), ports.guards_below(Port::Beta))
            })
            .collect()
    }

    /// The ports on the loop are exactly those whose operand reads the
    /// recursion, through LET names, with the guards below them; an operator
    /// of the definition that reads no recursion, and every operator of the
    /// body, has none.
    #[test]
    fn the_ports_on_the_loop_read_the_recursion() {
        let rows: &[(&str, &[(&str, Option<usize>, Option<usize>)])] = &[
            // lp-1: the ONCE and the anti-join's positive side read rec
            // directly.
            (ACCEPTED[0], &[("ONCE", Some(0), None), ("anti-join", Some(0), None), ("union", Some(0), None)]),
            // lp-3: the right operand of the NOT SINCE, one guard below the
            // union above it.
            (ACCEPTED[2], &[("union", None, Some(1)), ("NOT SINCE", None, Some(0))]),
            // lp-4: the negated side of the anti-join reads q, one PREVIOUS
            // above the recursion.
            (
                ACCEPTED[3],
                &[("union", None, Some(1)), ("union", Some(1), None), ("PREVIOUS", Some(0), None), ("anti-join", None, Some(1))],
            ),
            // oaggl-2: the fused aggregation's operand, negated below it.
            (ACCEPTED[5], &[("ONCE agg", Some(0), None), ("anti-join", None, Some(0))]),
            // both sides of the anti-join on the loop.
            (
                ACCEPTED[7],
                &[("ONCE", Some(0), None), ("anti-join", Some(0), Some(0)), ("union", Some(0), None), ("union", Some(0), None)],
            ),
            // the ONCE aggregation over NOT PREVIOUS rec.
            (ACCEPTED[9], &[("ONCE agg", Some(1), None), ("anti-join", None, Some(1)), ("PREVIOUS", Some(0), None)]),
            // the non-temporal aggregation over a NOT SINCE.
            (ACCEPTED[11], &[("aggregation", Some(1), None), ("NOT SINCE", None, Some(0)), ("union", None, Some(0))]),
            // the alias on the anti-join's positive side.
            (
                ACCEPTED[12],
                &[("union", None, Some(1)), ("union", Some(1), None), ("PREVIOUS", Some(0), None), ("anti-join", Some(1), None)],
            ),
            // the alias under a cross product.
            (
                ACCEPTED[13],
                &[
                    ("union", None, Some(1)),
                    ("union", Some(1), None),
                    ("PREVIOUS", Some(0), None),
                    ("projection", Some(1), None),
                    ("projection", Some(1), None),
                    ("join", Some(1), None),
                ],
            ),
            // the body `rec(x) AND b(x)` reads the definition's output, on no
            // loop.
            (ACCEPTED[16], &[("union", None, Some(1)), ("ONCE", Some(0), None)]),
            // monitorability_gate.rs: `ONCE [0,5] A(x)` reads no recursion.
            (ACCEPTED[20], &[("union", None, Some(1)), ("PREVIOUS", Some(0), None)]),
        ];
        for (policy, want) in rows {
            assert_eq!(spelled(policy), *want, "`{policy}`");
        }
    }
}
