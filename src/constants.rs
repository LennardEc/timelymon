#![allow(unused_macros)]
#![allow(dead_code)]

use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use crate::{Formula, TS};
use Formula::Fact;
use crate::parser::formula_syntax_tree::Arg::Cst;
use crate::parser::formula_syntax_tree::{build_fact_int, Constant};
use crate::parser::formula_syntax_tree::Constant::{Int, Str};
use crate::types::Valuation;


pub fn default_start_time() -> TS {
    TS::new(0)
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

pub fn test_formula(input : Option<Vec<i32>>) -> Formula {
    match input {
        None => Fact("p".into(), vec![Cst(Str("foo".into()))]),
        Some(x) => build_fact_int("x", x)
    }
}

macro_rules! key_exchange_non_temporal {
    ($indices:expr) => {{
        let is = $indices.clone();
        Exchange::new(move |rec: &Valuation| calculate_hash(&split_keys_ref(rec, &is)))
    }};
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
    let mut s = DefaultHasher::new();
    t.hash(&mut s);
    s.finish()
}
