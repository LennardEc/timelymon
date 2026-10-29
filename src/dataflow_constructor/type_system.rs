use crate::operators::aggregation::aggregation::{get_group_by_indices, get_term_index};
use crate::operators::non_temporal_shared_functions::get_wanted_indices;
use crate::operators::source::source::is_simple_mode;
use crate::parser::formula_syntax_tree::{merge_variables_string, AggFunc, Arg, Constant};
use crate::parser::signature_parser::SigType::{FLOAT, INT, STRING};
use crate::parser::signature_parser::{parse_signature, SigType};
use crate::Expr;
use crate::building_blocks::fast_hash::{FastMap as HashMap, FastSet as HashSet};
use std::iter::zip;

pub struct TypeSystem {
    pred_to_sig: HashMap<String, Vec<SigType>>,
    /// Refuse a variable that two operands bind with different types. Only
    /// the pre-flight refuses: it types the whole plan, where a column that
    /// nothing grounds stays unknown. A worker types each LETPAST definition
    /// against the column types its bindings have in the dataflow, where such
    /// a column is INT, and would refuse a formula VeriMon accepts.
    refuses_conflicts: bool,
}

impl TypeSystem {
    pub fn build_type_system(sig_file: Option<String>) -> Self {
        let pred_to_sig = match sig_file.and_then(parse_signature) {
            Some(list) => HashMap::from_iter(list),
            None => HashMap::default(),
        };
        TypeSystem {
            pred_to_sig,
            refuses_conflicts: false,
        }
    }

    /// The pre-flight's type system, which refuses conflicting types.
    pub fn refusing_conflicts(self) -> Self {
        TypeSystem {
            refuses_conflicts: true,
            ..self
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

    /// Column types of a LETPAST head `pred_name(args)` whose definition is
    /// `expr`, in head-argument order. `scope` holds the LET and LETPAST
    /// bindings visible at the definition, keyed by (name, arity) like the
    /// dataflow's `let_map`, each in its own head-argument order. Recursive
    /// uses with renamed or reordered arguments are recognized by that key.
    ///
    /// Types are tracked per attribute: a recursive use starts with every
    /// column unknown, and the head is solved as a fixpoint over the
    /// definition, so a column that only some operand grounds (a join
    /// partner, the other side of an OR, another pass through the recursion)
    /// still gets its type. A column no operand ever grounds can hold no
    /// value; it is INT, the type of the signature-less type system.
    ///
    /// The pre-flight types the whole plan through this entry point, with an
    /// empty name and no arguments.
    pub fn infer_type(
        &mut self,
        pred_name: String,
        args: Vec<Arg>,
        expr: Expr,
        scope: HashMap<(String, usize), Vec<SigType>>,
    ) -> Vec<SigType> {
        let scope: Scope = scope
            .into_iter()
            .map(|(key, sig)| (key, sig.into_iter().map(Some).collect()))
            .collect();
        self.infer_head(&scope, &pred_name, &args, &expr)
            .into_iter()
            .map(|column| column.unwrap_or(INT))
            .collect()
    }

    /// Every pass can only turn unknown head columns into known ones, so the
    /// fixpoint is reached after at most arity + 1 passes. The last pass types
    /// the definition under the head's final types: each recursive use then
    /// meets what it is joined with, as in VeriMon.
    fn infer_head(
        &mut self,
        scope: &Scope,
        name: &str,
        args: &[Arg],
        definition: &Expr,
    ) -> Vec<Option<SigType>> {
        let key = (name.to_string(), args.len());
        let mut head: Vec<Option<SigType>> = vec![None; args.len()];
        loop {
            let mut recursive_scope = scope.clone();
            recursive_scope.insert(key.clone(), head.clone());
            let (attrs, columns) = self.infer(&recursive_scope, definition);
            let next: Vec<Option<SigType>> = zip(&head, args)
                .map(|(known, arg)| {
                    known.clone().or_else(|| match arg {
                        Arg::Var(v) => column_of(&attrs, &columns, v),
                        Arg::Cst(_) => None,
                    })
                })
                .collect();
            if next == head {
                return head;
            }
            head = next;
        }
    }

    /// Attributes of `expr` in the order the dataflow constructor produces
    /// them, each with its type once known.
    fn infer(&mut self, scope: &Scope, expr: &Expr) -> Typed {
        match expr {
            Expr::FULL | Expr::EMPTY => (vec![], vec![]),
            // The monitorability gate refuses a plan with an error before it
            // is typed.
            Expr::Error(msg) => panic!("{}", msg),

            // A let-bound name hides any predicate of its name and arity.
            Expr::Fact(name, args) => match scope.get(&(name.clone(), args.len())) {
                Some(head) => fit_columns(args, head),
                None => {
                    let sig = self.type_pred(name.clone(), args.len());
                    let (attrs, sig) = fit_sig_args(args.clone(), sig);
                    (attrs, sig.into_iter().map(Some).collect())
                }
            },
            // A standalone equality `x = c` is the unit relation {(c)}.
            Expr::Equals(var, arg, _) => equality_typed(var, arg),
            Expr::VarEquals(var, arg, _) => equality_typed(var, arg),

            Expr::Join(lhs, rhs)
            | Expr::TemporalConnectiveJoin(_, _, lhs, rhs)
            | Expr::TemporalConnectiveUnion(_, _, lhs, rhs)
            | Expr::TemporalConnectiveAntiJoin(_, _, lhs, rhs) => {
                let lhs = self.infer(scope, lhs);
                let rhs = self.infer(scope, rhs);
                self.agree(&lhs, &rhs);
                join_typed(lhs, rhs)
            }
            Expr::UnionJoin(lhs, rhs) => {
                let lhs = self.infer(scope, lhs);
                let rhs = self.infer(scope, rhs);
                self.agree(&lhs, &rhs);
                let ((attrs, columns), (rhs_attrs, rhs_columns)) = (lhs, rhs);
                let columns = zip(&attrs, columns)
                    .map(|(attr, column)| {
                        column.or_else(|| column_of(&rhs_attrs, &rhs_columns, attr))
                    })
                    .collect();
                (attrs, columns)
            }
            Expr::Antijoin(lhs, rhs) => {
                let lhs = self.infer(scope, lhs);
                let rhs = self.infer(scope, rhs);
                self.agree(&lhs, &rhs);
                lhs
            }

            // The verdicts are the right operand's valuations; the left
            // operand is typed too, and a variable both bind has one type.
            Expr::Since(lhs, rhs, _)
            | Expr::Until(lhs, rhs, _)
            | Expr::NegSince(lhs, rhs, _)
            | Expr::NegUntil(lhs, rhs, _) => {
                let lhs = self.infer(scope, lhs);
                let rhs = self.infer(scope, rhs);
                self.agree(&lhs, &rhs);
                rhs
            }
            Expr::Not(sub)
            | Expr::Once(sub, _)
            | Expr::Eventually(sub, _)
            | Expr::Next(sub, _)
            | Expr::Prev(sub, _)
            | Expr::MultiTemporal(_, sub)
            | Expr::Filter(_, _, sub, _)
            | Expr::NegFilter(_, _, sub) => self.infer(scope, sub),

            // `vars` are the attributes the projection drops.
            Expr::Project(vars, sub) => {
                let (attrs, columns) = self.infer(scope, sub);
                let (kept, kept_attrs) = get_wanted_indices(&attrs, vars);
                (kept_attrs, kept.iter().map(|i| columns[*i].clone()).collect())
            }
            Expr::ExtendVar(source, new, sub) => {
                let (mut attrs, mut columns) = self.infer(scope, sub);
                let column = column_of(&attrs, &columns, source);
                attrs.push(new.clone());
                columns.push(column);
                (attrs, columns)
            }
            Expr::ExtendVal(var, val, sub) => {
                let (mut attrs, mut columns) = self.infer(scope, sub);
                attrs.push(var.clone());
                columns.push(Some(constant_to_type(Arg::Cst(val.clone()))));
                (attrs, columns)
            }

            Expr::Aggregation(result, agg_f, term, group_by, sub)
            | Expr::OnceAgg(result, agg_f, term, group_by, sub, _)
            | Expr::EventuallyAgg(result, agg_f, term, group_by, sub, _) => {
                let typed = self.infer(scope, sub);
                aggregate_typed(typed, result, agg_f, term, group_by)
            }
            Expr::SinceAgg(result, agg_f, term, group_by, lhs, rhs, _)
            | Expr::UntilAgg(result, agg_f, term, group_by, lhs, rhs, _) => {
                let lhs = self.infer(scope, lhs);
                let rhs = self.infer(scope, rhs);
                self.agree(&lhs, &rhs);
                aggregate_typed(rhs, result, agg_f, term, group_by)
            }

            // A LETPAST binding is visible in its definition (the recursion)
            // and its body, a LET binding only in its body, as in
            // types.rs::extract_base.
            Expr::LetPast(name, args, alpha, beta) => {
                let head = self.infer_head(scope, name, args, alpha);
                let mut body_scope = scope.clone();
                body_scope.insert((name.clone(), args.len()), head);
                self.infer(&body_scope, beta)
            }
            Expr::LetSimple(name, args, alpha, beta) => {
                let (attrs, columns) = self.infer(scope, alpha);
                let head = args
                    .iter()
                    .map(|arg| match arg {
                        Arg::Var(v) => column_of(&attrs, &columns, v),
                        Arg::Cst(_) => None,
                    })
                    .collect();
                let mut body_scope = scope.clone();
                body_scope.insert((name.clone(), args.len()), head);
                self.infer(&body_scope, beta)
            }
        }
    }

    /// A variable both operands bind has one type, as VeriMon's type check
    /// requires: the two sides of a join, union or anti-join, and the two
    /// operands of SINCE and UNTIL. Otherwise the plan is refused (the
    /// pre-flight turns the panic into an exit-2 diagnostic). A column whose
    /// type is not known yet agrees with any.
    fn agree(&self, lhs: &Typed, rhs: &Typed) {
        if !self.refuses_conflicts {
            return;
        }
        let (lhs_attrs, lhs_columns) = lhs;
        let (rhs_attrs, rhs_columns) = rhs;
        for (var, lhs_type) in zip(lhs_attrs, lhs_columns) {
            if let (Some(lhs_type), Some(rhs_type)) =
                (lhs_type, column_of(rhs_attrs, rhs_columns, var))
            {
                if rhs_type != *lhs_type {
                    panic!(
                        "the variable '{}' has the type {:?} on one side and {:?} on the other",
                        var, lhs_type, rhs_type
                    );
                }
            }
        }
    }
}

/// Attribute names with one optional type each (parallel vectors).
type Typed = (Vec<String>, Vec<Option<SigType>>);
/// LET and LETPAST bindings in scope: (name, arity) -> head column types.
type Scope = HashMap<(String, usize), Vec<Option<SigType>>>;

fn column_of(attrs: &[String], columns: &[Option<SigType>], var: &str) -> Option<SigType> {
    attrs
        .iter()
        .position(|attr| attr == var)
        .and_then(|i| columns[i].clone())
}

/// A use site of a let-bound predicate: constants filter and drop out, a
/// repeated variable keeps its first position (the attributes `let_base`
/// produces) and takes a later position's type if the first is unknown.
fn fit_columns(args: &[Arg], head: &[Option<SigType>]) -> Typed {
    let mut attrs: Vec<String> = Vec::with_capacity(args.len());
    let mut columns: Vec<Option<SigType>> = Vec::with_capacity(args.len());
    for (arg, column) in zip(args, head) {
        if let Arg::Var(v) = arg {
            match attrs.iter().position(|attr| attr == v) {
                None => {
                    attrs.push(v.clone());
                    columns.push(column.clone());
                }
                Some(i) => {
                    if columns[i].is_none() {
                        columns[i] = column.clone();
                    }
                }
            }
        }
    }
    (attrs, columns)
}

/// A standalone equality binds its variable to the constant's type. One
/// between two variables grounds neither; the monitorability gate refuses it.
fn equality_typed(var: &str, arg: &Arg) -> Typed {
    let column = match arg {
        Arg::Cst(_) => Some(constant_to_type(arg.clone())),
        Arg::Var(_) => None,
    };
    (vec![var.to_string()], vec![column])
}

/// Join attributes: the lhs ones, then the rhs-only ones
/// (`merge_variables_string`, which the join, the cross product and the
/// merged connectives all produce). A shared attribute keeps the lhs type and
/// takes the rhs type while the lhs one is unknown.
fn join_typed(lhs: Typed, rhs: Typed) -> Typed {
    let (lhs_attrs, lhs_columns) = lhs;
    let (rhs_attrs, rhs_columns) = rhs;
    let attrs = merge_variables_string(lhs_attrs.clone(), rhs_attrs.clone());
    let columns = attrs
        .iter()
        .map(|attr| match lhs_attrs.iter().position(|a| a == attr) {
            Some(i) => lhs_columns[i]
                .clone()
                .or_else(|| column_of(&rhs_attrs, &rhs_columns, attr)),
            None => column_of(&rhs_attrs, &rhs_columns, attr),
        })
        .collect();
    (attrs, columns)
}

/// Output of every aggregation operator: the result, then the group-by
/// attributes in `get_group_by_indices` order.
fn aggregate_typed(
    typed: Typed,
    result: &String,
    agg_f: &AggFunc,
    term: &String,
    group_by: &Vec<String>,
) -> Typed {
    let (attrs, columns) = typed;
    let term_type = get_term_index(&attrs, term.clone()).and_then(|i| columns[i].clone());
    // SUM/AVG/MED are undefined on a string column; the dataflow builder's
    // decide_default_type otherwise aborts a worker deep inside construction.
    // Reject here so the main-thread pre-flight (preflight_type_check) turns it
    // into a clean exit-2 diagnostic.
    if matches!(agg_f, AggFunc::Sum | AggFunc::Avg | AggFunc::Med) && term_type == Some(STRING) {
        panic!(
            "aggregation {:?} is undefined on the string column bound to '{}'",
            agg_f, term
        );
    }
    let result_type = match (term_type, agg_f) {
        (Some(term_type), _) => Some(aggregation_result_type(term_type, agg_f)),
        (None, AggFunc::Cnt) => Some(INT),
        (None, AggFunc::Avg | AggFunc::Med) => Some(FLOAT),
        (None, _) => None,
    };
    let mut new_attrs = vec![result.clone()];
    let mut new_columns = vec![result_type];
    for i in get_group_by_indices(&attrs, group_by) {
        new_attrs.push(attrs[i].clone());
        new_columns.push(columns[i].clone());
    }
    (new_attrs, new_columns)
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

pub(crate) fn fit_sig_args(args: Vec<Arg>, sig: Vec<SigType>) -> (Vec<String>, Vec<SigType>) {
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
    use crate::building_blocks::fast_hash::FastMap as HashMap;
    use crate::dataflow_constructor::evaluation_plan_generator::{
        generate_evaluation_plan, optimize_evaluation_plan,
    };
    use crate::dataflow_constructor::type_system::TypeSystem;
    use crate::parse_formula;
    use crate::parser::formula_syntax_tree::{AggFunc, Arg};
    use crate::parser::signature_parser::SigType;
    use crate::parser::signature_parser::SigType::{FLOAT, INT, STRING};
    use crate::timeunits::TimeInterval;
    use crate::Expr::Fact;
    use crate::{Expr, TS};

    /// The pre-flight's type system over `sigs`.
    fn type_system(sigs: &[(&str, Vec<SigType>)]) -> TypeSystem {
        TypeSystem {
            pred_to_sig: HashMap::from_iter(
                sigs.iter().map(|(name, sig)| (name.to_string(), sig.clone())),
            ),
            refuses_conflicts: true,
        }
    }

    fn plan(policy: &str) -> Expr {
        optimize_evaluation_plan(generate_evaluation_plan(&parse_formula(policy)))
    }

    /// The head types of the outermost LETPAST of `policy`, typed on the plan
    /// the dataflow constructor lowers, with `scope` as the bindings around it.
    fn head_types(
        t: &mut TypeSystem,
        policy: &str,
        scope: &[(&str, Vec<SigType>)],
    ) -> Vec<SigType> {
        let scope = HashMap::from_iter(
            scope
                .iter()
                .map(|(name, sig)| ((name.to_string(), sig.len()), sig.clone())),
        );
        match plan(policy) {
            Expr::LetPast(name, args, alpha, _) => t.infer_type(name, args, *alpha, scope),
            plan => panic!("expected a LETPAST plan, got {:?}", plan),
        }
    }

    /// Types the whole plan as the pre-flight does.
    fn type_whole_plan(t: &mut TypeSystem, policy: &str) {
        let _ = t.infer_type(String::new(), vec![], plan(policy), HashMap::default());
    }

    #[test]
    fn let_past_test() {
        let mut t = type_system(&[("Q", vec![INT, STRING])]);

        let q_fact = Expr::Fact(
            "Q".to_string(),
            vec![Arg::Var("x".to_string()), Arg::Var("y".to_string())],
        );

        let p_name = "P".to_string();
        let p_arg = vec![Arg::Var("y".to_string()), Arg::Var("x".to_string())];
        let p_fact = Fact("P".to_string(), p_arg.clone());

        let alpha = Expr::UnionJoin(
            Box::new(Expr::Once(
                Box::new(p_fact.clone()),
                TimeInterval::new(1, TS::FINITE(10)),
            )),
            Box::new(q_fact),
        );

        let x = t.infer_type(p_name, p_arg, alpha, HashMap::default());
        assert_eq!(x, vec![STRING, INT]);
    }

    #[test]
    fn aggregation_test() {
        let q_fact = Fact(
            "Q".to_string(),
            vec![Arg::Var("x".to_string()), Arg::Var("y".to_string())],
        );
        let mut t = type_system(&[("Q", vec![STRING, INT])]);

        let alpha = Expr::Aggregation(
            "X".to_string(),
            AggFunc::Max,
            "x".to_string(),
            vec![],
            Box::new(q_fact),
        );

        let x = t.infer_type(
            "R".to_string(),
            vec![Arg::Var("X".to_string())],
            alpha,
            HashMap::default(),
        );
        assert_eq!(x, vec![STRING]);
    }

    // A standalone equality binds its variable to the constant's type.
    #[test]
    fn equality_in_a_definition() {
        let mut t = type_system(&[("P", vec![STRING])]);
        for (policy, head) in [
            ("LETPAST r(x) = (x = 1) OR (PREVIOUS [0,5] r(x)) IN r(x)", vec![INT]),
            ("LETPAST r(x) = (x = 1.5) OR (PREVIOUS [0,5] r(x)) IN r(x)", vec![FLOAT]),
            (
                "LETPAST r(x) = (x = \"a\") OR (PREVIOUS [0,5] (r(x) AND P(x))) IN r(x)",
                vec![STRING],
            ),
        ] {
            assert_eq!(head_types(&mut t, policy, &[]), head, "{}", policy);
        }
    }

    #[test]
    #[should_panic(expected = "'x' has the type")]
    fn equality_of_another_type_than_its_partner_is_refused() {
        let mut t = type_system(&[("P", vec![STRING])]);
        head_types(
            &mut t,
            "LETPAST r(x) = (x = 1) OR (PREVIOUS [0,5] (r(x) AND P(x))) IN r(x)",
            &[],
        );
    }

    // The join partner binds only some of the recursion's columns, in both
    // operand orders, and a projection on the cycle.
    #[test]
    fn join_partner_binding_a_subset_of_the_recursion() {
        let sigs = [("dep", vec![STRING, INT]), ("keep", vec![STRING])];
        for policy in [
            "LETPAST r(u,a) = dep(u,a) OR ((PREVIOUS [0,*) r(u,a)) AND keep(u)) IN r(u,a)",
            "LETPAST r(u,a) = (keep(u) AND (PREVIOUS [0,*) r(u,a))) OR dep(u,a) IN r(u,a)",
            "LETPAST r(u,a) = dep(u,a) OR (EXISTS b. ((PREVIOUS [0,*) r(u,b)) AND dep(u,a))) IN r(u,a)",
        ] {
            let mut t = type_system(&sigs);
            assert_eq!(head_types(&mut t, policy, &[]), vec![STRING, INT], "{}", policy);
        }
    }

    // A LET alias of a base predicate is typed from the scope, never looked up
    // in the signature (which does not know it).
    #[test]
    fn let_bound_predicate_in_scope() {
        let mut t = type_system(&[("dep", vec![STRING, INT])]);
        let policy = "LETPAST r(u,a) = q(u,a) OR (PREVIOUS [0,*) r(u,a)) IN r(u,a)";
        assert_eq!(
            head_types(&mut t, policy, &[("q", vec![STRING, INT])]),
            vec![STRING, INT]
        );
    }

    // The same through the pre-flight's whole-plan entry point: the LET scope
    // reaches the nested LETPAST.
    #[test]
    fn whole_plan_threads_let_scope_into_let_past() {
        let mut t = type_system(&[("dep", vec![STRING, INT])]);
        type_whole_plan(
            &mut t,
            "LET q(u,a) = dep(u,a) IN LETPAST r(u,a) = q(u,a) OR (PREVIOUS [0,*) r(u,a)) IN r(u,a)",
        );
    }

    // A column the definition never grounds can hold no value: INT, like the
    // signature-less type system, instead of a panic.
    #[test]
    fn no_base_case_defaults_to_int() {
        let mut t = type_system(&[]);
        let policy = "LETPAST r(u) = PREVIOUS [0,*) r(u) IN r(u)";
        assert_eq!(head_types(&mut t, policy, &[]), vec![INT]);
    }

    // Unknown in the body as well: the body may join it with any type.
    #[test]
    fn no_base_case_joins_any_type_in_the_body() {
        let mut t = type_system(&[("S", vec![STRING])]);
        type_whole_plan(&mut t, "LETPAST r(u) = PREVIOUS [0,*) r(u) IN r(u) AND S(u)");
    }

    // A worker types a definition against its bindings' dataflow types, where
    // that column is INT: it reads the types and leaves refusing to the
    // pre-flight.
    #[test]
    fn worker_types_a_definition_over_an_ungrounded_binding() {
        let policy = "LETPAST q(v) = S(v) OR ((PREVIOUS [0,*) q(v)) AND NOT r(v)) IN q(v)";
        let mut worker = TypeSystem {
            refuses_conflicts: false,
            ..type_system(&[("S", vec![STRING])])
        };
        assert_eq!(head_types(&mut worker, policy, &[("r", vec![INT])]), vec![STRING]);
        let mut t = type_system(&[("S", vec![STRING])]);
        type_whole_plan(
            &mut t,
            "LETPAST r(u) = PREVIOUS [0,*) r(u) IN (LETPAST q(v) = S(v) OR ((PREVIOUS [0,*) q(v)) AND NOT r(v)) IN q(v))",
        );
    }

    // y is grounded only through the recursion with swapped arguments, which
    // takes a second pass of the fixpoint.
    #[test]
    fn column_grounded_through_the_recursion() {
        let mut t = type_system(&[("a", vec![STRING]), ("b", vec![STRING])]);
        let policy = "LETPAST r(x,y) = (a(x) AND (PREVIOUS [0,*) r(x,y))) OR ((PREVIOUS [0,*) r(y,x)) AND b(x)) IN r(x,y)";
        assert_eq!(head_types(&mut t, policy, &[]), vec![STRING, STRING]);
    }

    // The head is in its argument order, not the definition's.
    #[test]
    fn head_in_argument_order() {
        let mut t = type_system(&[("D", vec![STRING, INT])]);
        let policy = "LETPAST r(a,u) = D(u,a) OR (PREVIOUS [0,*) r(a,u)) IN r(a,u)";
        assert_eq!(head_types(&mut t, policy, &[]), vec![INT, STRING]);
        type_whole_plan(&mut t, policy);
    }

    // The aggregation's output is (result, group-by...), mapped back to the
    // head's argument order (u, s), not the definition's.
    #[test]
    fn aggregation_head_in_argument_order() {
        let mut t = type_system(&[("dep", vec![STRING, INT])]);
        for policy in [
            "LETPAST bal(u,s) = s <- SUM a; u ONCE[1,1] (dep(u,a) OR bal(u,a)) IN bal(u,s)",
            "LETPAST bal(u,s) = s <- SUM a; u (TRUE SINCE[1,1] (dep(u,a) OR bal(u,a))) IN bal(u,s)",
        ] {
            assert_eq!(head_types(&mut t, policy, &[]), vec![STRING, INT], "{}", policy);
        }
    }

    // An aggregation's group-by attribute keeps its own type next to a
    // partner that binds it.
    #[test]
    fn aggregation_joined_on_its_group_by() {
        let mut t = type_system(&[("D", vec![STRING, INT])]);
        type_whole_plan(&mut t, "(s <- SUM y; x D(x,y)) AND D(x,y)");
    }

    // The left operand of SINCE and UNTIL is typed: an aggregation in it is
    // checked, and a variable both operands bind has one type.
    #[test]
    #[should_panic(expected = "undefined on the string column")]
    fn string_sum_in_a_left_operand_is_rejected() {
        let mut t = type_system(&[("A", vec![STRING]), ("B", vec![INT])]);
        type_whole_plan(&mut t, "(s <- SUM x A(x)) SINCE [0,3] B(s)");
    }

    #[test]
    #[should_panic(expected = "'x' has the type")]
    fn mixed_types_in_a_left_operand_are_refused() {
        let mut t = type_system(&[("I", vec![INT]), ("F", vec![FLOAT]), ("B", vec![INT])]);
        type_whole_plan(&mut t, "(s <- MED x (I(x) OR F(x))) UNTIL [0,3] B(s)");
    }

    #[test]
    fn operands_of_since_and_until_agree() {
        let sigs = [("A", vec![STRING]), ("B", vec![INT]), ("C", vec![INT])];
        for (policy, refused) in [
            ("A(x) SINCE [0,3] B(x)", true),
            ("(NOT A(x)) SINCE [0,3] B(x)", true),
            ("B(x) UNTIL [0,3] A(x)", true),
            ("(NOT B(x)) UNTIL [0,3] A(x)", true),
            ("s <- SUM x (A(x) SINCE [0,3] B(x))", true),
            ("C(x) SINCE [0,3] B(x)", false),
            ("(NOT C(x)) UNTIL [0,3] B(x)", false),
            ("s <- SUM x (C(x) SINCE [0,3] B(x))", false),
        ] {
            let mut t = type_system(&sigs);
            let typed = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                type_whole_plan(&mut t, policy)
            }));
            assert_eq!(typed.is_err(), refused, "{}", policy);
        }
    }

    #[test]
    #[should_panic(expected = "undefined on the string column")]
    fn string_sum_is_still_rejected() {
        let mut t = type_system(&[("dep", vec![STRING, STRING])]);
        let policy = "LETPAST bal(u,s) = s <- SUM a; u ONCE[1,1] (dep(u,a) OR bal(u,a)) IN bal(u,s)";
        head_types(&mut t, policy, &[]);
    }
}
