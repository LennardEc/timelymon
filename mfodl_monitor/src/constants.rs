#![allow(unused_macros)]
#![allow(dead_code)]

use std::collections::hash_map::DefaultHasher;
use std::collections::HashSet;
use std::hash::{Hash, Hasher};
use std::iter::FromIterator;
use timely::dataflow::channels::pact::Exchange;
use Formula::Fact;
use ::{Formula, TS};
use parser::formula_syntax_tree::Arg::Cst;
use parser::formula_syntax_tree::build_fact_int;
use parser::formula_syntax_tree::Constant::Str;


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
        PactExchange::new(move |event: &Record| match event {
            Data(_, rec) => calculate_hash(&split_keys_ref(rec, &is)),
            _ => 0,
        })
    }};
}

pub const TEST_FACT: &'static str = "p(\'foo\')";

pub const CONJ_NEG_ERROR: &str = "Negation on left hand side of conjunction is not allowed";

pub fn calculate_hash<T: Hash>(t: &T) -> u64 {
    let mut s = DefaultHasher::new();
    t.hash(&mut s);
    s.finish()
}
