use std::collections::{BTreeSet, HashSet};
use crate::parser::formula_syntax_tree::Constant;

// todo define inline (+,-) for Constant

pub struct AggrCnt { count: usize }

pub struct AggrSum { sum: usize }
pub struct AggrAvg { count: usize, sum: Constant}

pub struct AggrMin { mins: HashSet<Constant> }
pub struct AggrMax { maxs: HashSet<Constant> }
pub struct AggrMinUb { min: Constant } // unbound
pub struct AggrMaxUb { max: Constant } // unbound

pub struct AggrMed { meds: BTreeSet<Constant> }