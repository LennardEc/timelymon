#[macro_use]

extern crate nom;

use nom::{digit, alpha, alphanumeric};

fn main() {
    let res = formula("~p(5)&&~p(6)");
    println!("{:?}", res);
}

// ============== STRUCTS ================

#[derive(Debug)]
enum Formula {
    Fact(String, Vec<String>),
    And(Box<Formula>, Box<Formula>),
    Not(Box<Formula>),
    Exists(String, Box<Formula>),
    Temporal(Box<Regex>, i32, i32)
}

#[derive(Debug)]
enum Regex {
    Stub,
    EvalFormula(Box<Formula>),
    Union(Box<Regex>, Box<Regex>),
    Concat(Box<Regex>, Box<Regex>),
    KleeneStar(Box<Regex>)
}

// ============== FORMULA PARSERS ==============

/// Arguments to predicates can be of the forms:
///  - digit, e.g. 5
///  - strings, e.g. 'hey'
///  - bounded varibales, e.g. x
named!(arg<&str, &str>,
    ws!(alt!(
        delimited!(
            tag_s!("'"),
            alphanumeric,
            tag_s!("'")
        ) |
        digit |
        // bounded_variables
        alphanumeric
    ))
    
);

/// Parses predicate arguments of the form:
///   1,2,3
/// Returns a Vec<String> with each argument being a separate item in the vector.
named!(get_arguments<&str, Vec<String>>,
    do_parse!(
        first_arg: arg >>
        args_vec: fold_many0!(
           do_parse!(
               tag_s!(",") >>
               arg: arg >>
               (arg)
           ),
           vec![first_arg.into()],
           |mut acc: Vec<String>, item:&str| {
               acc.push(item.into());
               acc
        }) >>
        (args_vec)
));

/// Predicates are of the form:
///   predicate_name(arg+)
/// Returns a Predicate struct.
named!(fact<&str, Formula>,
       do_parse!(
            name: alpha >>
            tag_s!("(") >>
            args: get_arguments >>
            tag_s!(")") >> 
            (Formula::Fact(name.into(), args))
        )
    
);

///// Parses AND formulas in the form:
/////   predicate && predicate
///// Returns an AndFormula struct.
named!(and<&str, Formula>,
    ws!(do_parse!(
        lhs: take_until_and_consume_s!("&&") >>
        rhs: formula >>
        (Formula::And(Box::new(formula(lhs).unwrap().1), Box::new(rhs)))
    ))       
);

/// Parses a NOT formula of the form:
///   ~ predicate
/// Returns a NotFormula struct.
named!(not<&str, Formula>,
    do_parse!(
        tag_s!("~") >>
        f: formula >>
        (Formula::Not(Box::new(f)))
    )
);

/// Parses a THERE EXISTS formula of the form:
///   Ex.predicate
/// Returns a ExistsFormula struct.
named!(exists<&str, Formula>,
    do_parse!(
        tag_s!("E") >>
        var: alpha >>
        tag_s!(".") >>
        f: formula >>
        (Formula::Exists(var.into(), Box::new(f)))
    )
);

/// Parses a TEMPORAL formula of the form:
/// < regex |[start_time, end_time]
named!(temporal<&str, Formula>,
    ws!(do_parse!(
        tag_s!("<") >>
        r: regex >>
        tag_s!("|") >>
        tag_s!("[") >>
        start: digit >>
        tag_s!(",") >>
        end: digit >>
        tag_s!("]")>>
        (Formula::Temporal(Box::new(r), 
                           start.parse::<i32>().unwrap(),
                           end.parse::<i32>().unwrap() )))
    )   
);


named!(formula<&str, Formula>,
        alt!(temporal | exists | and | not | fact)
);

// ============ REGEX PARSERS ============

named!(regex<&str, Regex>,
    alt!(concat | union | kleene_star | eval_formula | stub)       
);

named!(stub<&str, Regex>,
    do_parse!(
        tag_s!("@") >>
        (Regex::Stub)
    )
);

named!(eval_formula<&str, Regex>,
    do_parse!(
        f: take_until_and_consume_s!("?") >>
        (Regex::EvalFormula(Box::new(formula(f).unwrap().1)))
    )           
);

named!(union<&str, Regex>,
    ws!(do_parse!(
      lhs: take_until_and_consume_s!("+") >>
      rhs: regex >>
      (Regex::Union(Box::new(regex(lhs).unwrap().1), Box::new(rhs)))
    ))
);

named!(concat<&str, Regex>,
    ws!(do_parse!(
      lhs: take_until_and_consume_s!(".") >>
      rhs: regex >>
      (Regex::Concat(Box::new(regex(lhs).unwrap().1), Box::new(rhs)))
    ))       
);

named!(kleene_star<&str, Regex>,
    ws!(do_parse!(
        r: take_until_and_consume_s!("*") >>
        (Regex::KleeneStar(Box::new(regex(r).unwrap().1)))
    ))
);
