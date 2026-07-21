#![allow(unused_macros)]
#![allow(dead_code)]

use crate::parser::formula_syntax_tree::build_fact_int;
use crate::parser::formula_syntax_tree::Arg::Cst;
use crate::parser::formula_syntax_tree::Constant::Str;
use crate::{Formula, TS};
use std::hash::Hash;
use Formula::Fact;

pub fn default_start_time() -> usize {
    0
}

pub fn default_end_time() -> TS {
    TS::INFINITY
}

pub fn start_time() -> TS {
    TS::new(0)
}

pub fn end_time() -> TS {
    TS::new(1)
}

pub fn test_formula(input: Option<Vec<i64>>) -> Formula {
    match input {
        None => Fact("p".into(), vec![Cst(Str("foo".into()))]),
        Some(x) => build_fact_int("x", x),
    }
}

pub const DEBUGPRINT: bool = false;
pub fn dprintln(s: String) {
    if DEBUGPRINT {
        println!("{}", s)
    }
}

pub const RESERVED_EXTRA_SPACE: usize = 3;

pub const TEST_FACT: &'static str = "p(\'foo\')";

pub const CONJ_NEG_ERROR: &str = "Negation on left hand side of conjunction is not allowed";

pub fn calculate_hash<T: Hash>(t: &T) -> u64 {
    // FastHasher, not SipHash: exchange closures call this once per fact and
    // the profiled SipHash cost was ~38% of busy time on high-volume runs.
    // Deterministic (no random seed), so all workers agree on the shard.
    crate::building_blocks::fast_hash::fast_hash(t)
}
