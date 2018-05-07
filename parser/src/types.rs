use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};

#[derive(Hash, Eq, Clone, Debug, PartialEq)]
pub enum Formula {
    Fact(String, Vec<String>),
    And(Box<Formula>, Box<Formula>),
    Not(Box<Formula>),
    Exists(String, Box<Formula>),
    Temporal(Box<Regex>, i32, i32),
    FormulaError,
    FormulaIncomplete
}

#[derive(Hash, Eq, Clone, Debug, PartialEq)]
pub enum Regex {
    Stub,
    Eval(Box<Formula>),
    Union(Box<Regex>, Box<Regex>),
    Concat(Box<Regex>, Box<Regex>),
    Multi(Box<Regex>)
}

pub fn calculate_hash<T: Hash>(t: &T) -> u64 {
    let mut s = DefaultHasher::new();
    t.hash(&mut s);
    s.finish()
}

pub fn build_possibly(f: Formula, r: Regex) -> Formula {
    return build_temporal(0, 0, build_concat(build_eval(f), r));
}

pub fn build_necessarily(f: Formula, r: Regex) -> Formula {
    return build_not(build_temporal(0, 0, build_concat(build_eval(build_not(f)), r)));
}

pub fn build_prev(f: Formula) -> Formula {
    return build_temporal(0, 0, build_concat(build_regex_shortcut(f), build_stub()));
}

pub fn build_since(lhs: Formula, rhs: Formula) -> Formula {
    return build_temporal(0, 0, build_concat(build_regex_shortcut(rhs), build_multi(build_regex_shortcut(lhs))));
}

pub fn build_trigger(lhs: Formula, rhs: Formula) -> Formula {
    return build_not(build_temporal(0, 0, build_concat(build_regex_shortcut(build_not(rhs)), build_multi(build_regex_shortcut(build_not(lhs))))));
}

pub fn build_once(f: Formula) -> Formula {
   return build_temporal(0, 0, build_concat(build_regex_shortcut(f), build_multi(build_stub())));
}

pub fn build_always(f: Formula) -> Formula {
    return build_temporal(0, 0, build_multi(build_regex_shortcut(f)));
}

pub fn build_regex_shortcut(f: Formula) -> Regex {
    return build_concat(build_eval(f), build_stub());
}

pub fn build_iff(lhs: Formula, rhs: Formula) -> Formula {
    return build_and(lhs, rhs);
}

pub fn build_implication(lhs: Formula, rhs: Formula) -> Formula {
    return build_and(lhs, build_not(rhs));
}

pub fn build_fact(name: &str, vs: Vec<&str>) -> Formula {
    let mut vec = vec![];
    for v in vs {
        vec.push(v.into());
    }
    return Formula::Fact(name.into(), vec);
}

pub fn build_fact_int(name: &str, vs: Vec<i32>) -> Formula {
    let mut vec = vec![];
    for v in vs {
        vec.push(v.to_string());
    }
    return Formula::Fact(name.into(), vec);
}

pub fn build_and(lhs: Formula, rhs: Formula) -> Formula {
    return Formula::And(Box::new(lhs), Box::new(rhs));
}

pub fn build_or(lhs: Formula, rhs: Formula) -> Formula {
    return build_not(build_and(build_not(lhs), build_not(rhs)))
}

pub fn build_exists(var: &str, expr: Formula) -> Formula {
    return Formula::Exists(var.into(), Box::new(expr));
}

pub fn build_not(f: Formula) -> Formula {
    return Formula::Not(Box::new(f));
}

pub fn build_temporal(start_time: i32, end_time: i32, r: Regex) -> Formula {
    return Formula::Temporal(Box::new(r), start_time, end_time);
}

pub fn build_stub() -> Regex {
    return Regex::Stub;
}

pub fn build_eval(f: Formula) -> Regex {
    return Regex::Eval(Box::new(f));
} 

pub fn build_multi(r: Regex) -> Regex {
    return Regex::Multi(Box::new(r));
}

pub fn build_union(lhs: Regex, rhs: Regex) -> Regex {
    return Regex::Union(Box::new(lhs), Box::new(rhs));
}

pub fn build_concat(lhs: Regex, rhs: Regex) -> Regex {
    return Regex::Concat(Box::new(lhs), Box::new(rhs));
}
