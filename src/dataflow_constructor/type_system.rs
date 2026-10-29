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
    /// Refuse a plan whose types conflict: a variable of two types or a SUM,
    /// AVG or MED over a string column. Only the pre-flight refuses; a worker
    /// reads the types of a plan the pre-flight accepted.
    refuses_conflicts: bool,
}

/// The head column types of the LETPASTs in one occurrence of a plan, each in
/// its head's argument order, in pre-order: a LETPAST before its definition,
/// its definition before its body, operands in `Expr::children` order. Each
/// occurrence of a LETPAST has a head of its own, so two equal sub-plans that
/// the formula types differently have different heads, and the dataflow
/// builds them apart.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub struct LetPastHeads(Vec<Vec<SigType>>);

impl LetPastHeads {
    /// The head of `plan`, the LETPAST these are the heads of.
    pub fn own(&self) -> Vec<SigType> {
        self.0[0].clone()
    }

    /// The heads of each operand of `plan`, in `Expr::children` order.
    pub fn of_operands(&self, plan: &Expr) -> Vec<LetPastHeads> {
        let operands = plan.children();
        if self.0.is_empty() {
            return vec![LetPastHeads::default(); operands.len()];
        }
        let mut rest = match plan {
            Expr::LetPast(..) => &self.0[1..],
            _ => &self.0[..],
        };
        operands
            .into_iter()
            .map(|operand| {
                let (heads, tail) = rest.split_at(let_past_count(operand));
                rest = tail;
                LetPastHeads(heads.to_vec())
            })
            .collect()
    }
}

/// The LETPASTs in `plan`, `plan` itself included.
fn let_past_count(plan: &Expr) -> usize {
    let own = usize::from(matches!(plan, Expr::LetPast(..)));
    own + plan.children().into_iter().map(let_past_count).sum::<usize>()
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

    /// Types the whole `plan` and returns the head column types of its
    /// LETPASTs.
    ///
    /// Every column is a type variable. The columns of a variable two
    /// operands share, a let-bound predicate's definition and its uses, and
    /// an aggregation's term and its SUM, MIN or MAX are one variable, which
    /// has a type once some column of it is grounded: a predicate of the
    /// signature, a constant, a CNT, AVG or MED. So a head column takes its
    /// type from wherever the plan grounds it, the LETPAST's body and the
    /// formula around it included, as in VeriMon's type check. Each
    /// occurrence of a LETPAST has head variables of its own: two equal ones
    /// may take two types. A column nothing grounds is INT, the type of the
    /// signature-less type system. It holds values only through an ungrouped
    /// SUM, MIN or MAX over it, whose result VeriMon refuses to type.
    pub fn type_plan(&mut self, plan: &Expr) -> LetPastHeads {
        let mut inference = Inference {
            types: self,
            variables: TypeVariables::default(),
            numeric_terms: Vec::new(),
            let_pasts: Vec::new(),
        };
        inference.infer(&Scope::default(), plan);
        inference.check_numeric_terms();
        LetPastHeads(inference.let_pasts.iter().map(|head| inference.resolved(head)).collect())
    }
}

/// A type variable: an index into `TypeVariables`.
type TypeVar = usize;
/// Attribute names with one type variable each (parallel vectors).
type Typed = (Vec<String>, Vec<TypeVar>);
/// LET and LETPAST bindings in scope: (name, arity) -> head type variables.
type Scope = HashMap<(String, usize), Vec<TypeVar>>;

/// Type variables in classes (union-find): the variables of a class are one
/// type, known once some variable of it is grounded.
#[derive(Default)]
struct TypeVariables {
    parent: Vec<TypeVar>,
    /// The class's type, at its root.
    known: Vec<Option<SigType>>,
}

impl TypeVariables {
    fn fresh(&mut self, known: Option<SigType>) -> TypeVar {
        self.parent.push(self.parent.len());
        self.known.push(known);
        self.parent.len() - 1
    }

    fn root(&self, mut var: TypeVar) -> TypeVar {
        while self.parent[var] != var {
            var = self.parent[var];
        }
        var
    }

    fn get(&self, var: TypeVar) -> Option<SigType> {
        self.known[self.root(var)].clone()
    }

    /// Makes the classes of `a` and `b` one. Two different known types stay
    /// apart, and are returned.
    fn unify(&mut self, a: TypeVar, b: TypeVar) -> Result<(), (SigType, SigType)> {
        let (a, b) = (self.root(a), self.root(b));
        if a == b {
            return Ok(());
        }
        match (self.known[a].clone(), self.known[b].clone()) {
            (Some(a_type), Some(b_type)) if a_type != b_type => Err((a_type, b_type)),
            (a_type, b_type) => {
                self.parent[b] = a;
                self.known[a] = a_type.or(b_type);
                Ok(())
            }
        }
    }
}

/// One typing of a whole plan (`TypeSystem::type_plan`).
struct Inference<'a> {
    types: &'a mut TypeSystem,
    variables: TypeVariables,
    /// The terms of SUM, AVG and MED, which must not be strings, checked once
    /// the whole plan is typed.
    numeric_terms: Vec<(AggFunc, String, TypeVar)>,
    /// The head of every LETPAST, in the pre-order of `LetPastHeads`: `infer`
    /// visits the operands of a node in `Expr::children` order.
    let_pasts: Vec<Vec<TypeVar>>,
}

impl Inference<'_> {
    /// Attributes of `expr` in the order the dataflow constructor produces
    /// them, each with its type variable.
    fn infer(&mut self, scope: &Scope, expr: &Expr) -> Typed {
        match expr {
            Expr::FULL | Expr::EMPTY => (vec![], vec![]),
            // The monitorability gate refuses a plan with an error before it
            // is typed.
            Expr::Error(msg) => panic!("{}", msg),

            // A let-bound name hides any predicate of its name and arity.
            Expr::Fact(name, args) => match scope.get(&(name.clone(), args.len())) {
                Some(head) => self.use_site(args, head),
                None => {
                    let sig = self.types.type_pred(name.clone(), args.len());
                    let (attrs, sig) = fit_sig_args(args.clone(), sig);
                    let columns = sig.into_iter().map(|t| self.variables.fresh(Some(t))).collect();
                    (attrs, columns)
                }
            },
            // A standalone equality `x = c` is the unit relation {(c)}. One
            // between two variables grounds neither; the monitorability gate
            // refuses it.
            Expr::Equals(var, arg, _) => self.equality(var, arg),
            Expr::VarEquals(var, arg, _) => self.equality(var, arg),

            Expr::Join(lhs, rhs)
            | Expr::TemporalConnectiveJoin(_, _, lhs, rhs)
            | Expr::TemporalConnectiveUnion(_, _, lhs, rhs)
            | Expr::TemporalConnectiveAntiJoin(_, _, lhs, rhs) => {
                let lhs = self.infer(scope, lhs);
                let rhs = self.infer(scope, rhs);
                self.agree(&lhs, &rhs);
                join_typed(lhs, rhs)
            }
            Expr::UnionJoin(lhs, rhs) | Expr::Antijoin(lhs, rhs) => {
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
            | Expr::MultiTemporal(_, sub) => self.infer(scope, sub),
            Expr::Filter(var, arg, sub, _) | Expr::NegFilter(var, arg, sub) => {
                let typed = self.infer(scope, sub);
                self.compare(&typed, var, arg);
                typed
            }

            // `vars` are the attributes the projection drops.
            Expr::Project(vars, sub) => {
                let (attrs, columns) = self.infer(scope, sub);
                let (kept, kept_attrs) = get_wanted_indices(&attrs, vars);
                (kept_attrs, kept.iter().map(|i| columns[*i]).collect())
            }
            Expr::ExtendVar(source, new, sub) => {
                let (mut attrs, mut columns) = self.infer(scope, sub);
                let column = match column_of(&attrs, &columns, source) {
                    Some(column) => column,
                    None => self.variables.fresh(None),
                };
                attrs.push(new.clone());
                columns.push(column);
                (attrs, columns)
            }
            Expr::ExtendVal(var, val, sub) => {
                let (mut attrs, mut columns) = self.infer(scope, sub);
                attrs.push(var.clone());
                columns.push(self.variables.fresh(Some(constant_to_type(Arg::Cst(val.clone())))));
                (attrs, columns)
            }

            Expr::Aggregation(result, agg_f, term, group_by, sub)
            | Expr::OnceAgg(result, agg_f, term, group_by, sub, _)
            | Expr::EventuallyAgg(result, agg_f, term, group_by, sub, _) => {
                let typed = self.infer(scope, sub);
                self.aggregate(typed, result, agg_f, term, group_by)
            }
            Expr::SinceAgg(result, agg_f, term, group_by, lhs, rhs, _)
            | Expr::UntilAgg(result, agg_f, term, group_by, lhs, rhs, _) => {
                let lhs = self.infer(scope, lhs);
                let rhs = self.infer(scope, rhs);
                self.agree(&lhs, &rhs);
                self.aggregate(rhs, result, agg_f, term, group_by)
            }

            // A LETPAST binding is visible in its definition (the recursion)
            // and its body, a LET binding only in its body, as in
            // types.rs::extract_base. A head argument is the definition's
            // variable of its name.
            Expr::LetPast(name, args, alpha, beta) => {
                let head: Vec<TypeVar> = args.iter().map(|_| self.variables.fresh(None)).collect();
                // Before the LETPASTs of its definition and body.
                self.let_pasts.push(head.clone());
                let mut inner_scope = scope.clone();
                inner_scope.insert((name.clone(), args.len()), head.clone());
                let definition = self.infer(&inner_scope, alpha);
                self.agree(&head_typed(args, &head), &definition);
                self.infer(&inner_scope, beta)
            }
            Expr::LetSimple(name, args, alpha, beta) => {
                let (attrs, columns) = self.infer(scope, alpha);
                let head = args
                    .iter()
                    .map(|arg| match arg {
                        Arg::Var(v) => column_of(&attrs, &columns, v),
                        Arg::Cst(_) => None,
                    })
                    .map(|column| column.unwrap_or_else(|| self.variables.fresh(None)))
                    .collect();
                let mut body_scope = scope.clone();
                body_scope.insert((name.clone(), args.len()), head);
                self.infer(&body_scope, beta)
            }
        }
    }

    /// A variable both operands bind has one type, as VeriMon's type check
    /// requires: the two sides of a join, union or anti-join, the two
    /// operands of SINCE and UNTIL, and a LETPAST's head and definition.
    /// Otherwise the plan is refused (the pre-flight turns the panic into an
    /// exit-2 diagnostic).
    fn agree(&mut self, lhs: &Typed, rhs: &Typed) {
        let (lhs_attrs, lhs_columns) = lhs;
        let (rhs_attrs, rhs_columns) = rhs;
        for (var, lhs_column) in zip(lhs_attrs, lhs_columns) {
            if let Some(rhs_column) = column_of(rhs_attrs, rhs_columns, var) {
                if let Err((lhs_type, rhs_type)) = self.variables.unify(*lhs_column, rhs_column) {
                    if self.types.refuses_conflicts {
                        panic!(
                            "the variable '{}' has the type {:?} on one side and {:?} on the other",
                            var, lhs_type, rhs_type
                        );
                    }
                }
            }
        }
    }

    /// A comparison `var op arg` gives an untyped side the other side's
    /// type. It refuses nothing: TimelyMon compares an int with a float.
    fn compare(&mut self, typed: &Typed, var: &str, arg: &Arg) {
        let (attrs, columns) = typed;
        if let Some(column) = column_of(attrs, columns, var) {
            self.compare_column(attrs, columns, column, arg);
        }
    }

    /// Compares `column` with `arg`, a constant or a variable of `attrs`.
    fn compare_column(&mut self, attrs: &[String], columns: &[TypeVar], column: TypeVar, arg: &Arg) {
        let other = match arg {
            Arg::Cst(_) => Some(self.variables.fresh(Some(constant_to_type(arg.clone())))),
            Arg::Var(v) => column_of(attrs, columns, v),
        };
        if let Some(other) = other {
            let _ = self.variables.unify(column, other);
        }
    }

    /// A use site of a let-bound predicate: its columns are the binding's.
    /// Constants filter and drop out, a repeated variable keeps its first
    /// position (the attributes `let_base` produces); both are compared with
    /// their column, as in `compare`.
    fn use_site(&mut self, args: &[Arg], head: &[TypeVar]) -> Typed {
        let mut attrs: Vec<String> = Vec::with_capacity(args.len());
        let mut columns: Vec<TypeVar> = Vec::with_capacity(args.len());
        for (arg, column) in zip(args, head) {
            match arg {
                Arg::Var(v) if !attrs.contains(v) => {
                    attrs.push(v.clone());
                    columns.push(*column);
                }
                _ => self.compare_column(&attrs, &columns, *column, arg),
            }
        }
        (attrs, columns)
    }

    fn equality(&mut self, var: &str, arg: &Arg) -> Typed {
        let column = match arg {
            Arg::Cst(_) => self.variables.fresh(Some(constant_to_type(arg.clone()))),
            Arg::Var(_) => self.variables.fresh(None),
        };
        (vec![var.to_string()], vec![column])
    }

    /// Output of every aggregation operator: the result, then the group-by
    /// attributes in `get_group_by_indices` order. The result's type is
    /// `aggregation_result_type`'s: CNT an INT, AVG and MED a FLOAT, SUM, MIN
    /// and MAX the term's.
    fn aggregate(
        &mut self,
        typed: Typed,
        result: &String,
        agg_f: &AggFunc,
        term: &String,
        group_by: &Vec<String>,
    ) -> Typed {
        let (attrs, columns) = typed;
        let term_column = match get_term_index(&attrs, term.clone()) {
            Some(i) => columns[i],
            None => self.variables.fresh(None),
        };
        if matches!(agg_f, AggFunc::Sum | AggFunc::Avg | AggFunc::Med) {
            self.numeric_terms.push((agg_f.clone(), term.clone(), term_column));
        }
        let result_column = match agg_f {
            AggFunc::Cnt => self.variables.fresh(Some(INT)),
            AggFunc::Avg | AggFunc::Med => self.variables.fresh(Some(FLOAT)),
            AggFunc::Sum | AggFunc::Min | AggFunc::Max => term_column,
        };
        let mut new_attrs = vec![result.clone()];
        let mut new_columns = vec![result_column];
        for i in get_group_by_indices(&attrs, group_by) {
            new_attrs.push(attrs[i].clone());
            new_columns.push(columns[i]);
        }
        (new_attrs, new_columns)
    }

    /// SUM/AVG/MED are undefined on a string column; the dataflow builder's
    /// decide_default_type otherwise aborts a worker deep inside
    /// construction. Refused here so the main-thread pre-flight
    /// (preflight_type_check) turns it into a clean exit-2 diagnostic.
    fn check_numeric_terms(&self) {
        if !self.types.refuses_conflicts {
            return;
        }
        for (agg_f, term, column) in &self.numeric_terms {
            if self.variables.get(*column) == Some(STRING) {
                panic!(
                    "aggregation {:?} is undefined on the string column bound to '{}'",
                    agg_f, term
                );
            }
        }
    }

    /// The types of a LETPAST head. A column nothing grounds is INT.
    fn resolved(&self, columns: &[TypeVar]) -> Vec<SigType> {
        columns.iter().map(|column| self.variables.get(*column).unwrap_or(INT)).collect()
    }
}

fn column_of(attrs: &[String], columns: &[TypeVar], var: &str) -> Option<TypeVar> {
    attrs.iter().position(|attr| attr == var).map(|i| columns[i])
}

/// A LETPAST head as attributes: its variables with their head columns.
fn head_typed(args: &[Arg], head: &[TypeVar]) -> Typed {
    zip(args, head)
        .filter_map(|(arg, column)| match arg {
            Arg::Var(v) => Some((v.clone(), *column)),
            Arg::Cst(_) => None,
        })
        .unzip()
}

/// Join attributes: the lhs ones, then the rhs-only ones
/// (`merge_variables_string`, which the join, the cross product and the
/// merged connectives all produce). A shared attribute is one variable once
/// the operands agree.
fn join_typed(lhs: Typed, rhs: Typed) -> Typed {
    let (lhs_attrs, lhs_columns) = lhs;
    let (rhs_attrs, rhs_columns) = rhs;
    let attrs = merge_variables_string(lhs_attrs.clone(), rhs_attrs.clone());
    let columns = attrs
        .iter()
        .map(|attr| {
            column_of(&lhs_attrs, &lhs_columns, attr)
                .or_else(|| column_of(&rhs_attrs, &rhs_columns, attr))
                .unwrap()
        })
        .collect();
    (attrs, columns)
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
    use crate::dataflow_constructor::type_system::{LetPastHeads, TypeSystem};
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

    /// Types the whole plan as the pre-flight does.
    fn type_whole_plan(t: &mut TypeSystem, policy: &str) -> LetPastHeads {
        t.type_plan(&plan(policy))
    }

    /// The names of the LETPASTs in `plan`, in the pre-order of
    /// `LetPastHeads`.
    fn let_past_names(plan: &Expr) -> Vec<String> {
        let own = match plan {
            Expr::LetPast(name, ..) => vec![name.clone()],
            _ => vec![],
        };
        own.into_iter().chain(plan.children().into_iter().flat_map(let_past_names)).collect()
    }

    /// The heads of the LETPASTs named `name` of `policy`, in pre-order.
    fn heads(t: &mut TypeSystem, policy: &str, name: &str) -> Vec<Vec<SigType>> {
        let LetPastHeads(heads) = type_whole_plan(t, policy);
        let names = let_past_names(&plan(policy));
        assert_eq!(names.len(), heads.len(), "{}", policy);
        names.into_iter().zip(heads).filter(|(n, _)| n == name).map(|(_, head)| head).collect()
    }

    /// The head types of the one LETPAST named `name` of `policy`, typed on
    /// the plan the dataflow constructor lowers.
    fn head_types(t: &mut TypeSystem, policy: &str, name: &str) -> Vec<SigType> {
        let mut heads = heads(t, policy, name);
        assert_eq!(heads.len(), 1, "{}", policy);
        heads.remove(0)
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

        let let_past = Expr::LetPast(p_name, p_arg, Box::new(alpha), Box::new(p_fact));
        let x = t.type_plan(&let_past).own();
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
        let r_args = vec![Arg::Var("X".to_string())];
        let r_fact = Fact("R".to_string(), r_args.clone());

        let let_past = Expr::LetPast("R".to_string(), r_args, Box::new(alpha), Box::new(r_fact));
        let x = t.type_plan(&let_past).own();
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
            assert_eq!(head_types(&mut t, policy, "r"), head, "{}", policy);
        }
    }

    #[test]
    #[should_panic(expected = "'x' has the type")]
    fn equality_of_another_type_than_its_partner_is_refused() {
        let mut t = type_system(&[("P", vec![STRING])]);
        type_whole_plan(
            &mut t,
            "LETPAST r(x) = (x = 1) OR (PREVIOUS [0,5] (r(x) AND P(x))) IN r(x)",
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
            assert_eq!(head_types(&mut t, policy, "r"), vec![STRING, INT], "{}", policy);
        }
    }

    // A LET alias of a base predicate is typed from its binding, never looked
    // up in the signature (which does not know it).
    #[test]
    fn let_bound_predicate_in_scope() {
        let mut t = type_system(&[("dep", vec![STRING, INT])]);
        let policy =
            "LET q(u,a) = dep(u,a) IN LETPAST r(u,a) = q(u,a) OR (PREVIOUS [0,*) r(u,a)) IN r(u,a)";
        assert_eq!(head_types(&mut t, policy, "r"), vec![STRING, INT]);
    }

    // A column nothing grounds is INT, like the signature-less type system,
    // instead of a panic.
    #[test]
    fn no_base_case_defaults_to_int() {
        let mut t = type_system(&[]);
        let policy = "LETPAST r(u) = PREVIOUS [0,*) r(u) IN r(u)";
        assert_eq!(head_types(&mut t, policy, "r"), vec![INT]);
    }

    // The body grounds what the definition does not.
    #[test]
    fn no_base_case_takes_its_body_type() {
        let mut t = type_system(&[("S", vec![STRING])]);
        let policy = "LETPAST r(u) = PREVIOUS [0,*) r(u) IN r(u) AND S(u)";
        assert_eq!(head_types(&mut t, policy, "r"), vec![STRING]);
    }

    // The inner definition's anti-join grounds the outer recursion's column.
    #[test]
    fn nested_definition_over_an_ungrounded_column() {
        let mut t = type_system(&[("S", vec![STRING])]);
        let policy = "LETPAST r(u) = PREVIOUS [0,*) r(u) IN (LETPAST q(v) = S(v) OR ((PREVIOUS [0,*) q(v)) AND NOT r(v)) IN q(v))";
        assert_eq!(head_types(&mut t, policy, "r"), vec![STRING]);
        assert_eq!(head_types(&mut t, policy, "q"), vec![STRING]);
    }

    // y is grounded only through the recursion with swapped arguments.
    #[test]
    fn column_grounded_through_the_recursion() {
        let mut t = type_system(&[("a", vec![STRING]), ("b", vec![STRING])]);
        let policy = "LETPAST r(x,y) = (a(x) AND (PREVIOUS [0,*) r(x,y))) OR ((PREVIOUS [0,*) r(y,x)) AND b(x)) IN r(x,y)";
        assert_eq!(head_types(&mut t, policy, "r"), vec![STRING, STRING]);
    }

    // The head is in its argument order, not the definition's.
    #[test]
    fn head_in_argument_order() {
        let mut t = type_system(&[("D", vec![STRING, INT])]);
        let policy = "LETPAST r(a,u) = D(u,a) OR (PREVIOUS [0,*) r(a,u)) IN r(a,u)";
        assert_eq!(head_types(&mut t, policy, "r"), vec![INT, STRING]);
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
            assert_eq!(head_types(&mut t, policy, "bal"), vec![STRING, INT], "{}", policy);
        }
    }

    // An aggregation's group-by attribute keeps its own type next to a
    // partner that binds it.
    #[test]
    fn aggregation_joined_on_its_group_by() {
        let mut t = type_system(&[("D", vec![STRING, INT])]);
        type_whole_plan(&mut t, "(s <- SUM y; x D(x,y)) AND D(x,y)");
    }

    // An ungrouped SUM, MIN or MAX over a column nothing in its definition
    // grounds holds its default at every time point. The column takes the
    // type the rest of the plan gives it: the body, the formula around the
    // LETPAST, a comparison or a constant at a use.
    #[test]
    fn the_plan_grounds_a_default_aggregate() {
        let sigs = [("F", vec![FLOAT]), ("S", vec![STRING])];
        let sum = "LETPAST r(s) = s <- SUM x (PREVIOUS [0,*) r(x)) IN r(s)";
        for (policy, head) in [
            (format!("{sum} AND F(s)"), vec![FLOAT]),
            (format!("({sum}) AND F(s)"), vec![FLOAT]),
            (format!("LET q(s) = ({sum}) IN q(s) AND F(s)"), vec![FLOAT]),
            (format!("{sum} AND s = 0.0"), vec![FLOAT]),
            ("LETPAST r(s) = s <- SUM x (PREVIOUS [0,*) r(x)) IN r(0.5)".to_string(), vec![FLOAT]),
            (
                "LETPAST r(s) = s <- MAX x (PREVIOUS [0,*) r(x)) IN r(s) AND S(s)".to_string(),
                vec![STRING],
            ),
            ("LETPAST r(s) = s <- SUM x (PREVIOUS [0,*) r(x)) IN EXISTS s. r(s)".to_string(), vec![INT]),
        ] {
            let mut t = type_system(&sigs);
            assert_eq!(head_types(&mut t, &policy, "r"), head, "{}", policy);
        }
    }

    #[test]
    #[should_panic(expected = "undefined on the string column")]
    fn a_sum_the_body_grounds_as_a_string_is_refused() {
        let mut t = type_system(&[("S", vec![STRING])]);
        type_whole_plan(
            &mut t,
            "LETPAST r(s) = s <- SUM x (PREVIOUS [0,*) r(x)) IN r(s) AND S(s)",
        );
    }

    // Equal LETPASTs that read differently typed bindings have the heads of
    // their bindings.
    #[test]
    fn equal_let_pasts_over_different_bindings_are_typed_apart() {
        let mut t = type_system(&[("I", vec![INT]), ("S", vec![STRING])]);
        let let_past = "LETPAST r(x) = q(x) OR (PREVIOUS [0,*) r(x)) IN EXISTS x. r(x)";
        let policy = format!("(LET q(x) = I(x) IN ({let_past})) AND (LET q(x) = S(x) IN ({let_past}))");
        assert_eq!(heads(&mut t, &policy, "r"), vec![vec![INT], vec![STRING]]);
    }

    // Each occurrence of equal LETPASTs takes the type the formula around it
    // gives it, as in VeriMon, whether or not it reads a binding from outside.
    #[test]
    fn equal_let_pasts_are_typed_apart() {
        let sigs = [("F", vec![FLOAT]), ("I", vec![INT]), ("S", vec![STRING])];
        let no_base = "LETPAST r(u) = PREVIOUS [0,*) r(u) IN r(u)";
        let sum = "LETPAST r(s) = s <- SUM x (PREVIOUS [0,*) r(x)) IN r(s)";
        let reads_q = "LETPAST r(s) = s <- SUM x (PREVIOUS [0,*) r(x)) IN (r(s) AND (EXISTS y. q(y)))";
        for (policy, expected) in [
            (
                format!("(EXISTS u. (({no_base}) AND S(u))) AND (EXISTS u. {no_base})"),
                vec![vec![STRING], vec![INT]],
            ),
            (
                format!("(EXISTS s. (({sum}) AND F(s))) AND (EXISTS s. (({sum}) AND I(s)))"),
                vec![vec![FLOAT], vec![INT]],
            ),
            (
                format!("(EXISTS s. ((ONCE [0,*) ({sum})) AND F(s))) AND (EXISTS s. ((ONCE [0,*) ({sum})) AND I(s)))"),
                vec![vec![FLOAT], vec![INT]],
            ),
            (
                format!("LET q(x) = I(x) IN ((EXISTS s. (({reads_q}) AND F(s))) AND (EXISTS s. (({reads_q}) AND I(s))))"),
                vec![vec![FLOAT], vec![INT]],
            ),
        ] {
            let mut t = type_system(&sigs);
            assert_eq!(heads(&mut t, &policy, "r"), expected, "{}", policy);
        }
    }

    // An operand has the heads of the LETPASTs inside it; a LETPAST's own
    // head comes before those of its definition and its body.
    #[test]
    fn operands_have_the_heads_of_their_let_pasts() {
        let mut t = type_system(&[("F", vec![FLOAT]), ("I", vec![INT]), ("S", vec![STRING])]);
        let sum = "LETPAST r(s) = s <- SUM x (PREVIOUS [0,*) r(x)) IN r(s)";
        let policy = format!("(EXISTS s. (({sum}) AND F(s))) AND (EXISTS s. ((ONCE [0,*) ({sum})) AND I(s)))");
        let joined = plan(&policy);
        let operands = type_whole_plan(&mut t, &policy).of_operands(&joined);
        assert_eq!(operands, vec![LetPastHeads(vec![vec![FLOAT]]), LetPastHeads(vec![vec![INT]])]);

        let policy = "LETPAST r(u) = PREVIOUS [0,*) r(u) IN (LETPAST q(v) = S(v) OR ((PREVIOUS [0,*) q(v)) AND NOT r(v)) IN q(v))";
        let outer = plan(policy);
        let heads = type_whole_plan(&mut t, policy);
        assert_eq!(heads.own(), vec![STRING]);
        assert_eq!(
            heads.of_operands(&outer),
            vec![LetPastHeads::default(), LetPastHeads(vec![vec![STRING]])]
        );
    }

    // The left operand of SINCE and UNTIL is typed: an aggregation in it is
    // checked, and a variable both operands bind has one type.
    #[test]
    #[should_panic(expected = "undefined on the string column")]
    fn string_sum_in_a_left_operand_is_rejected() {
        let mut t = type_system(&[("A", vec![STRING])]);
        type_whole_plan(&mut t, "(s <- SUM x A(x)) SINCE [0,3] A(s)");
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
        type_whole_plan(&mut t, policy);
    }
}
