//! `GroupTerms`: a group's aggregate over the terms of the valuations that
//! hold, kept as a multiset, for the aggregations that follow a negated
//! temporal operator by its changes (`neg_since_agg`, `neg_until_agg`).
//!
//! The aggregate is the plain aggregation's (`AggregationLogic`) over the
//! multiset, read in value order: SUM and AVG over floating-point terms may
//! round differently from a sum in arrival order.

use std::collections::BTreeMap;
use std::ops::Range;

use crate::building_blocks::fast_hash::FastMap as HashMap;
use crate::operators::data_structures::aggregations::aggregation_types::init_aggregation_logic_term;
use crate::parser::formula_syntax_tree::{AggFunc, Constant};
use crate::types::Valuation;

/// The terms of a group's holding valuations, with multiplicity.
#[derive(Default)]
pub(crate) struct GroupTerms {
    count: usize,
    terms: BTreeMap<Constant, usize>,
    /// The aggregate while the multiset is unchanged.
    cached: Option<Constant>,
}

impl GroupTerms {
    pub(crate) fn add(&mut self, term: Constant) {
        self.count += 1;
        *self.terms.entry(term).or_insert(0) += 1;
        self.cached = None;
    }

    pub(crate) fn remove(&mut self, term: &Constant) {
        self.count -= 1;
        let left = self.terms.get_mut(term).expect("removing a term the group does not hold");
        *left -= 1;
        if *left == 0 {
            self.terms.remove(term);
        }
        self.cached = None;
    }

    /// Whether some valuation of the group holds.
    pub(crate) fn holds(&self) -> bool {
        self.count > 0
    }

    fn value(&mut self, agg: AggFunc) -> Constant {
        if let Some(v) = &self.cached {
            return v.clone();
        }
        let v = match agg {
            AggFunc::Cnt => Constant::Int(self.count as i64),
            AggFunc::Min => self.terms.keys().next().unwrap().clone(),
            AggFunc::Max => self.terms.keys().next_back().unwrap().clone(),
            _ => {
                let mut terms = self.terms.iter().flat_map(|(t, &n)| std::iter::repeat_n(t, n));
                let mut logic = init_aggregation_logic_term(agg, terms.next().unwrap().clone());
                for t in terms {
                    logic.add_cst(t.clone());
                }
                logic.extract()
            }
        };
        self.cached = Some(v.clone());
        v
    }

    /// The aggregate's verdict for `group`: the value, then the group's
    /// columns.
    pub(crate) fn verdict(&mut self, agg: AggFunc, group: &Valuation) -> Valuation {
        let mut out = Vec::with_capacity(group.len() + 1);
        out.push(self.value(agg));
        out.extend(group.iter().cloned());
        out
    }
}

/// One step of a changes-following aggregation over `[from, end)`: the
/// verdicts of the groups that hold, one range per run of the same
/// aggregate, from the step's `changes` (time point, valuation, holds from
/// there on), in time-point order. `group_of` gives a valuation's group and
/// term. The groups with no holding valuation left are dropped.
pub(crate) fn emit_step(
    groups: &mut HashMap<Valuation, GroupTerms>,
    changes: impl IntoIterator<Item = (usize, Valuation, bool)>,
    from: usize,
    end: usize,
    agg: AggFunc,
    group_of: impl Fn(&Valuation) -> (Valuation, Constant),
    mut emit: impl FnMut(Valuation, Range<usize>),
) {
    let mut by_group: HashMap<Valuation, Vec<(usize, Constant, bool)>> = HashMap::default();
    for (t, valuation, holds) in changes {
        let (group, term) = group_of(&valuation);
        by_group.entry(group).or_default().push((t, term, holds));
    }
    // The groups with a value before the step that do not change, then the
    // ones that do.
    for (group, terms) in groups.iter_mut() {
        if !by_group.contains_key(group) {
            emit(terms.verdict(agg, group), from..end);
        }
    }
    for (group, group_changes) in by_group {
        let terms = groups.entry(group.clone()).or_default();
        let mut start = from;
        for (t, term, holds) in group_changes {
            if t > start && terms.holds() {
                emit(terms.verdict(agg, &group), start..t);
            }
            start = start.max(t);
            if holds {
                terms.add(term);
            } else {
                terms.remove(&term);
            }
        }
        if terms.holds() {
            emit(terms.verdict(agg, &group), start..end);
        } else {
            groups.remove(&group);
        }
    }
}
