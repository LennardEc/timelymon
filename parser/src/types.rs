#[derive(Debug)]
#[derive(PartialEq)]
pub enum Formula {
    Fact(String, Vec<String>),
    And(Box<Formula>, Box<Formula>),
    Not(Box<Formula>),
    Exists(String, Box<Formula>),
    Temporal(Box<Regex>, i32, i32),
    FormulaError,
    FormulaIncomplete
}

#[derive(Debug)]
#[derive(PartialEq)]
pub enum Regex {
    Stub,
    EvalFormula(Box<Formula>),
    Union(Box<Regex>, Box<Regex>),
    Concat(Box<Regex>, Box<Regex>),
    KleeneStar(Box<Regex>)
}

pub fn fact(name: &str, vs: Vec<&str>) -> Formula {
    let mut vec = vec![];
    for v in vs {
        vec.push(v.into());
    }
    return Formula::Fact(name.into(), vec);
}

pub fn fact_int(name: &str, vs: Vec<i32>) -> Formula {
    let mut vec = vec![];
    for v in vs {
        vec.push(v.to_string());
    }
    return Formula::Fact(name.into(), vec);
}

pub fn and(lhs: Formula, rhs: Formula) -> Formula {
    return Formula::And(Box::new(lhs), Box::new(rhs));
}

pub fn exists(var: &str, expr: Formula) -> Formula {
    return Formula::Exists(var.into(), Box::new(expr));
}

pub fn not(f: Formula) -> Formula {
    return Formula::Not(Box::new(f));
}

pub fn temporal(start_time: i32, end_time: i32, r: Regex) -> Formula {
    return Formula::Temporal(Box::new(r), start_time, end_time);
}

pub fn stub() -> Regex {
    return Regex::Stub;
}

pub fn eval_f(f: Formula) -> Regex {
    return Regex::EvalFormula(Box::new(f));
} 

pub fn multi(r: Regex) -> Regex {
    return Regex::KleeneStar(Box::new(r));
}

pub fn union(lhs: Regex, rhs: Regex) -> Regex {
    return Regex::Union(Box::new(lhs), Box::new(rhs));
}
 pub fn build_concat(lhs: Regex, rhs: Regex) -> Regex {
     return Regex::Concat(Box::new(lhs), Box::new(rhs));
 }
