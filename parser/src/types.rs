use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};

#[derive(Hash, Eq, Clone, Debug, PartialEq)]
pub enum Formula {
    Fact(String, Vec<String>),
    Conj(Box<Formula>, Box<Formula>),
    Not(Box<Formula>),
    Exists(String, Box<Formula>),
    Temporal(Box<Regex>, i32, i32),
    True,
    False,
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

// ====================== FORMULA BUILDERS ========================

pub fn build_true() -> Formula {
    Formula::True
}

pub fn build_false() -> Formula {
    Formula::False
}

pub fn build_fact(name: &str, vs: Vec<&str>) -> Formula {
    let mut vec = vec![];
    for v in vs {
        vec.push(v.into());
    }
    Formula::Fact(name.into(), vec)
}

pub fn build_fact_int(name: &str, vs: Vec<i32>) -> Formula {
    let mut vec = vec![];
    for v in vs {
        vec.push(v.to_string());
    }
    Formula::Fact(name.into(), vec)
}

pub fn build_not(f: Formula) -> Formula {
    match f.clone() {
        Formula::Not(subf) => {return *subf;},
        _ => ()
    }
    Formula::Not(Box::new(f))
}

pub fn build_conj(lhs: Formula, rhs: Formula) -> Formula {
    Formula::Conj(Box::new(lhs), Box::new(rhs))
}

pub fn build_disj(lhs: Formula, rhs: Formula) -> Formula {
    return build_not(build_conj(build_not(lhs), build_not(rhs)))
}

pub fn build_implication(lhs: Formula, rhs: Formula) -> Formula {
    build_not(build_conj(lhs, build_not(rhs)))
}

pub fn build_iff(lhs: Formula, rhs: Formula) -> Formula {
    build_conj(build_implication(lhs.clone(), rhs.clone()), build_implication(rhs, lhs))
}

pub fn build_exists(var: &str, expr: Formula) -> Formula {
    Formula::Exists(var.into(), Box::new(expr))
}

pub fn build_forall(var: &str, f: Formula) -> Formula {
    build_not(build_exists(var.into(), build_not(f)))
}

pub fn build_temporal(r: Regex, start_time: i32, end_time: i32) -> Formula {
    Formula::Temporal(Box::new(r), start_time, end_time)
}

pub fn build_possibly(f: Formula, r: Regex, start: i32, end: i32) -> Formula {
    build_temporal(build_concat(build_eval(f), r), start, end)
}

pub fn build_necessarily(f: Formula, r: Regex, start: i32, end: i32) -> Formula {
    build_not(build_temporal(build_concat(build_eval(build_not(f)), r), start, end))
}

pub fn build_prev(f: Formula, start: i32, end: i32) -> Formula {
    build_temporal(build_concat(build_regex_shortcut(f), build_stub()), start, end)
}

pub fn build_since(lhs: Formula, rhs: Formula, start: i32, end: i32) -> Formula {
    build_temporal(build_concat(build_regex_shortcut(rhs), build_multi(build_regex_shortcut(lhs))), start, end)
}

pub fn build_trigger(lhs: Formula, rhs: Formula, start: i32, end: i32) -> Formula {
    build_not(build_temporal(build_concat(build_regex_shortcut(build_not(rhs)), build_multi(build_regex_shortcut(build_not(lhs)))), start, end))
}

pub fn build_once(f: Formula, start: i32, end: i32) -> Formula {
   build_temporal(build_concat(build_regex_shortcut(f), build_multi(build_stub())), start, end)
}

pub fn build_always(f: Formula, start: i32, end: i32) -> Formula {
    build_temporal(build_multi(build_regex_shortcut(f)), start, end)
}

pub fn build_regex_shortcut(f: Formula) -> Regex {
    build_concat(build_eval(f), build_stub())
}

// ======================== REGEX BUILDERS ==========================

pub fn build_stub() -> Regex {
    Regex::Stub
}

pub fn build_eval(f: Formula) -> Regex {
    Regex::Eval(Box::new(f))
} 

pub fn build_multi(r: Regex) -> Regex {
    Regex::Multi(Box::new(r))
}

pub fn build_union(lhs: Regex, rhs: Regex) -> Regex {
    Regex::Union(Box::new(lhs), Box::new(rhs))
}

pub fn build_concat(lhs: Regex, rhs: Regex) -> Regex {
    match (lhs.clone(), rhs.clone()) {
        (Regex::Multi(boxed_r), r) => {
            if (*boxed_r == r) {
                return lhs;
            }
        },
        (r, Regex::Eval(f)) => {
            if *f == Formula::True {
                return rhs;
            }
        }
        _ => ()
    }

    Regex::Concat(Box::new(lhs), Box::new(rhs))
}
