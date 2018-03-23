#[derive(Debug)]
pub enum Formula {
    Fact(String, Vec<String>),
    And(Box<Formula>, Box<Formula>),
    Not(Box<Formula>),
    Exists(String, Box<Formula>),
    Temporal(Box<Regex>, i32, i32)
}

#[derive(Debug)]
pub enum Regex {
    Stub,
    EvalFormula(Box<Formula>),
    Union(Box<Regex>, Box<Regex>),
    Concat(Box<Regex>, Box<Regex>),
    KleeneStar(Box<Regex>)
}

