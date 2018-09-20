use std::fmt;

use timeunits::*;
use constants::CONJ_NEG_ERROR;
use parser::formula_syntax_tree::Formula::*;
use parser::formula_syntax_tree::Regex::*;
use abomonation::Abomonation;

#[derive(Hash, Eq, Clone, Debug, PartialEq, Ord, PartialOrd, Abomonation)]
pub enum Formula {
    True,
    False,
    Fact(String, Vec<Arg>),
    Not(Box<Formula>),
    Equals(String, Box<Arg>),
    NotEquals(String, Box<Arg>),
    Conj(Box<Formula>, Box<Formula>),
    AntiConj(Box<Formula>, Box<Formula>),
    Exists(String, Box<Formula>),
    Temporal(Box<Regex>, TimeInterval),
    FormulaError(String)
}

#[derive(Hash, Eq, Clone, Debug, PartialEq, Ord, PartialOrd, Abomonation)]
pub enum Arg {
    Int(i32),
    Str(String),
    Var(String)
}

#[derive(Hash, Eq, Clone, Debug, PartialEq, Ord, PartialOrd, Abomonation)]
pub enum Regex {
    Stub,
    Eval(Box<Formula>),
    Union(Box<Regex>, Box<Regex>),
    Concat(Box<Regex>, Box<Regex>),
    Multi(Box<Regex>),
    RegexError(String)
}

impl fmt::Display for Arg {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{}", match self {
            Arg::Int(i) => i.to_string(),
            Arg::Str(s) => format!("'{}'", s.to_string()).to_string(),
            Arg::Var(v) => format!("{}", v).to_string()
        })
    }
}

impl fmt::Display for Formula {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let mut str = String::new();
    
        match self.clone() {
            Not(f) => {
                str.push('~');
                str.push_str(&(*f).to_string())
            },
            Fact(name, args) => { 
                str.push_str(&name);
                
                let mut tmp = String::new();
                for i in 0..(args.len()-1) {
                    tmp.push_str(&args[i].to_string());
                    tmp.push(',');
                }
                tmp.push_str(&args[args.len()-1].to_string());
                
                str.push_str(&bracket_string(tmp));
            },
            Equals(var, val) => {
                str.push_str(&format!("{} == {}", var.to_string(),
                                                  val.to_string()));
            },
            NotEquals(var, val) => {
                str.push_str(&format!("{} != {}", var.to_string(),
                                                  val.to_string()));
            },
            Conj(f1, f2) => {
                let mut tmp = String::new();
                tmp.push_str(&(*f1).to_string());
                tmp.push_str(&"&&");
                tmp.push_str(&(f2).to_string());
                str.push_str(&bracket_string(tmp));
            },
            AntiConj(f1, f2) => {
                str.push_str(&Conj(Box::new(*f1), Box::new(Not(Box::new(*f2)))).to_string());
            },
            Exists(v, f) => {
                str.push('E');
                str.push_str(&v);
                str.push('.');
                str.push_str(&(*f).to_string());
            },
            Temporal(f, time_interval) => {
                str.push('<');
                str.push_str(&(*f).to_string());
                str.push_str(&"|");
                if time_interval.end != TS::infinity() {
                    str.push_str(&"[");
                    str.push_str(&time_interval.start.to_string());
                    str.push(',');
                    str.push_str(&time_interval.end.to_string());
                    str.push(']');
                }
            },
            True => {
                str.push_str("true");
            },
            False => {
                str.push_str("false");
            },
            FormulaError(message) => println!("{}", message)
        }
        
        write!(f, "{}", str)
    }
}

impl fmt::Display for Regex {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let mut str = String::new();
        let r = (*self).clone();
 
        match r {
            Stub => str.push('@'),
            Eval(f) => {
                str.push_str(&(*f).to_string());
                str.push('?');
            },
            Multi(r) => {
                match *r {
                    Stub | Eval(_) => {
                        str.push_str(&(*r).to_string());
                    },
                    _ => {
                        str.push_str(&bracket_string((*r).to_string()));
                    }
                }
                str.push('*');
            },
            Union(r1, r2) => {
                match *r1 {
                    Union(_, _) => {
                        str.push_str(&bracket_string((*r1).to_string()));
                    },
                    _ => {str.push_str(&(*r1).to_string());}
                };
                str.push('+');
                str.push_str(&(*r2).to_string());
            },
            Concat(r1, r2) => {
                match *r1 {
                    Union(_, _) | Concat(_, _) => {
                        str.push_str(&bracket_string((*r1).to_string()));
                    },
                    _ => {str.push_str(&(*r1).to_string());}
                };
                str.push('.');
                match *r2 {
                    Union(_, _) | Concat(_, _) => {
                        str.push_str(&bracket_string((*r2).to_string()));
                    },
                    _ => {
                        str.push_str(&(*r2).to_string());
                    }
                }
            },
            RegexError(message) => {
                str.push_str(&format!("Regex error: {:?}", message));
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

// ====================== FORMULA BUILDERS ========================

pub fn build_true() -> Formula {
    True
}

pub fn build_false() -> Formula {
    False
}

pub fn build_fact_args(name: &str, args: Vec<Arg>) -> Formula {
    Fact(name.to_string(), args)
}

pub fn build_fact(name: &str, vs: Vec<&str>) -> Formula {
    let mut vec = Vec::new();
    for v in vs {
        vec.push(if let Ok(i) = v.clone().parse::<i32>() {
                Arg::Int(i)
            } else if v.contains("'") {
                Arg::Str(v[1..v.len()-1].to_string())
            } else {
                Arg::Var(v.to_string())
            }
        );
    }
    Fact(name.into(), vec)
}

pub fn build_fact_int(name: &str, vs: Vec<i32>) -> Formula {
    let mut vec = vec![];
    for v in vs {
        vec.push(Arg::Int(v));
    }
    Fact(name.into(), vec)
}

pub fn build_not(f: Formula) -> Formula {
    if !cfg!(feature = "simplify_formulas") {
        match f.clone() {
            Not(subf) => {return *subf;},
            Equals(var, val) => {
                return build_not_equals(&var, *val);
            },
            NotEquals(var, val) => {
                return build_equals(&var, *val);
            },
            _ => ()
        }
    }

    Not(Box::new(f))
}

pub fn build_equals(var: &str, val: Arg) -> Formula {
    Equals(var.to_string(), Box::new(val))
}

pub fn build_not_equals(var: &str, val: Arg) -> Formula {
    NotEquals(var.to_string(), Box::new(val))
}

pub fn build_conj(lhs: Formula, rhs: Formula) -> Formula {
    match (lhs.clone(), rhs.clone()) {
        (Not(_), Not(_)) => FormulaError(
            format!("{}: {}", CONJ_NEG_ERROR, lhs.to_string())),
        (Not(lhs), rhs) | (rhs, Not(lhs))=> build_anticonj(rhs, *lhs),
        _ => Conj(Box::new(lhs), Box::new(rhs))
    }
}

pub fn build_anticonj(lhs:Formula, rhs: Formula) -> Formula {
    AntiConj(Box::new(lhs), Box::new(rhs))
}

pub fn build_disj(lhs: Formula, rhs: Formula) -> Formula {
    build_not(build_conj(build_not(lhs), build_not(rhs)))
}

pub fn build_implication(lhs: Formula, rhs: Formula) -> Formula {
    build_not(build_conj(build_not(lhs), rhs))
}

pub fn build_iff(lhs: Formula, rhs: Formula) -> Formula {
    build_conj(build_implication(lhs.clone(), rhs.clone()), build_implication(rhs, lhs))
}

pub fn build_exists(var: &str, expr: Formula) -> Formula {
    Exists(var.into(), Box::new(expr))
}

pub fn build_forall(var: &str, f: Formula) -> Formula {
    build_not(build_exists(var.into(), build_not(f)))
}

pub fn build_temporal(r: Regex, start_time: TS, end_time: TS) -> Formula {
    if !cfg!(feature = "simplify_formulas") {
        match r.clone() {
            Eval(f) => {
                if *f == True || *f == False {
                    return *f;
                };

                if let Fact(_, _) = *f.clone() {
                    if start_time == TS::new(0) {
                        return *f;
                    }
                }
            },
            _ => ()
        }
    }

    Temporal(Box::new(r), TimeInterval::new(start_time, end_time))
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
    Stub
}

pub fn build_eval(f: Formula) -> Regex {
    Eval(Box::new(f))
} 

pub fn build_multi(r: Regex) -> Regex {
    Multi(Box::new(r))
}

pub fn build_union(lhs: Regex, rhs: Regex) -> Regex {
    Union(Box::new(lhs), Box::new(rhs))
}

pub fn build_concat(lhs: Regex, rhs: Regex) -> Regex {
    if !cfg!(feature = "simplify_formulas") {
        match lhs.clone() {
            Multi(boxed_r) => {
                if *boxed_r == rhs {
                    return lhs;
                }
            },
            _ => ()
        };

        match rhs.clone() {
            Eval(f) => {
                if *f == True {
                    return lhs;
                }
            }
            _ => ()
        }

    }
    Concat(Box::new(lhs), Box::new(rhs))
}
