use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::fmt;

use timeunit::*;
use constants::{CONJ_NEG_ERROR, TYPES_PRINT_ERROR};

#[derive(Hash, Eq, Clone, Debug, PartialEq)]
pub enum Formula {
    Fact(String, Vec<String>),
    Conj(Box<Formula>, Box<Formula>),
    Not(Box<Formula>),
    Exists(String, Box<Formula>),
    Temporal(Box<Regex>, TimeInterval),
    True,
    False,
    FormulaError(String)
}

#[derive(Hash, Eq, Clone, Debug, PartialEq)]
pub enum Regex {
    Stub,
    Eval(Box<Formula>),
    Union(Box<Regex>, Box<Regex>),
    Concat(Box<Regex>, Box<Regex>),
    Multi(Box<Regex>)
}

impl fmt::Display for Formula {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let mut str = String::new();
    
        match self.clone() {
            Formula::Not(f) => {
                str.push('~');
                match *f { 
                    Formula::Conj(_, _) => {
                        str.push_str(&bracket_string((*f).to_string()));
                    },
                    _ => {
                        str.push_str(&(*f).to_string())
                    }
                }
            },
            Formula::Fact(a, b) => { 
                str.push_str(&a);
                
                let mut tmp = String::new();
                for i in 0..(b.len()-1) {
                    tmp.push_str(&b[i]);
                    tmp.push(',');
                }
                tmp.push_str(&b[b.len()-1]);
                
                str.push_str(&bracket_string(tmp));
            },
            Formula::Conj(f1, f2) => {
                match *f1 {
                    Formula::Conj(_, _) => {
                        str.push_str(&bracket_string((*f1).to_string()));
                    },
                    _ => {
                        str.push_str(&(*f1).to_string());
                    } 
                };
                str.push_str(&"&&");
                str.push_str(&(*f2).to_string()); 
            },
            Formula::Exists(v, f) => {
                str.push('E');
                str.push_str(&v);
                str.push('.');
                match *f {
                    Formula::Conj(_, _) => {
                        str.push_str(&bracket_string((*f).to_string()));
                    },
                    _ => { 
                        str.push_str(&(*f).to_string());
                    }
                }
            },
            Formula::Temporal(f, time_interval) => {
                str.push('<');
                str.push_str(&(*f).to_string());
                str.push_str(&"|[");
                str.push_str(&time_interval.start.to_string());
                str.push(',');
                str.push_str(&time_interval.end.to_string());
                str.push(']');
            },
            Formula::True => {
                str.push_str("true");
            },
            Formula::False => {
                str.push_str("false");
            },
            Formula::FormulaError(message) => println!("{}", message)
        }
        
        write!(f, "{}", str)
    }
}

impl fmt::Display for Regex {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let mut str = String::new();
        let r = (*self).clone();
 
        match r {
            Regex::Stub => str.push('@'),
            Regex::Eval(f) => {
                str.push_str(&(*f).to_string());
                str.push('?');
            },
            Regex::Multi(r) => {
                match *r {
                    Regex::Stub | Regex::Eval(_) => {
                        str.push_str(&(*r).to_string());
                    },
                    _ => {
                        str.push_str(&bracket_string((*r).to_string()));
                    }
                }
                str.push('*');
            },
            Regex::Union(r1, r2) => {
                match *r1 {
                    Regex::Union(_, _) => {
                        str.push_str(&bracket_string((*r1).to_string()));
                    },
                    _ => {str.push_str(&(*r1).to_string());}
                };
                str.push('+');
                str.push_str(&(*r2).to_string());
            },
            Regex::Concat(r1, r2) => {
                match *r1 {
                    Regex::Union(_, _) | Regex::Concat(_, _) => {
                        str.push_str(&bracket_string((*r1).to_string()));
                    },
                    _ => {str.push_str(&(*r1).to_string());}
                };
                str.push('.');
                match *r2 {
                    Regex::Union(_, _) | Regex::Concat(_, _) => {
                        str.push_str(&bracket_string((*r2).to_string()));
                    },
                    _ => {
                        str.push_str(&(*r2).to_string());
                    }
                }
            }
        }
        
        write!(f, "{}", str)
    }
}

fn bracket_string(s: String) -> String {
    let mut str = String::new();
    
    str.push('(');
    str.push_str(&s);
    str.push(')');
    
    str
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
    if cfg!(feature = "simplify_formulas") {
        match f.clone() {
            Formula::Not(subf) => {return *subf;},
            _ => ()
        }
    }

    Formula::Not(Box::new(f))
}

pub fn build_conj(lhs: Formula, rhs: Formula) -> Formula {
    match lhs {
        Formula::Not(_) => Formula::FormulaError(
            format!("{}: {}", CONJ_NEG_ERROR, lhs.to_string())),
        _ => Formula::Conj(Box::new(lhs), Box::new(rhs))
    }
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

pub fn build_temporal(r: Regex, start_time: TS, end_time: TS) -> Formula {
    if cfg!(feature = "simplify_formulas") {
        match r.clone() {
            Regex::Eval(f) => {
                if *f == Formula::True || *f == Formula::False {
                    return *f;
                };
            },
            _ => ()
        }
    }

    Formula::Temporal(Box::new(r), TimeInterval::new(start_time, end_time))
}

pub fn build_possibly(f: Formula, r: Regex, start: TS, end: TS) -> Formula {
    build_temporal(build_concat(build_eval(f), r), start, end)
}

pub fn build_necessarily(f: Formula, r: Regex, start: TS, end: TS) -> Formula {
    build_not(build_temporal(build_concat(build_eval(build_not(f)), r), start, end))
}

pub fn build_prev(f: Formula, start: TS, end: TS) -> Formula {
    build_temporal(build_concat(build_eval(f), build_stub()), start, end)
}

pub fn build_since(lhs: Formula, rhs: Formula, start: TS, end: TS) -> Formula {
    build_temporal(build_concat(build_regex_shortcut(rhs), build_multi(build_regex_shortcut(lhs))), start, end)
}

pub fn build_trigger(lhs: Formula, rhs: Formula, start: TS, end: TS) -> Formula {
    build_not(build_temporal(build_concat(build_regex_shortcut(build_not(rhs)), build_multi(build_regex_shortcut(build_not(lhs)))), start, end))
}

pub fn build_once(f: Formula, start: TS, end: TS) -> Formula {
   build_temporal(build_concat(build_regex_shortcut(f), build_multi(build_stub())), start, end)
}

pub fn build_always(f: Formula, start: TS, end: TS) -> Formula {
    build_temporal(build_multi(build_regex_shortcut(f)), start, end)
}

pub fn build_regex_shortcut(f: Formula) -> Regex {
    build_concat(build_stub(), build_eval(f))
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
    if cfg!(feature = "simplify_formulas") {
        match lhs.clone() {
            Regex::Multi(boxed_r) => {
                if *boxed_r == rhs {
                    return lhs;
                }
            },
            _ => ()
        };

        match rhs.clone() {
            Regex::Eval(f) => {
                if *f == Formula::True {
                    return lhs;
                }
            }
            _ => ()
        }

    }
    Regex::Concat(Box::new(lhs), Box::new(rhs))
}
