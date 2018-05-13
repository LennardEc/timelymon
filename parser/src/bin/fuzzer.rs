extern crate rand;
extern crate parser;
extern crate pbr;

use rand::Rng;
use parser::types::*;
use pbr::ProgressBar;

static MAX_RANDOM_NUMBER: i32  = 5; // This is used for the number of parameters a fact has.
static FORMULA_TREE_DEPTH: i32 = 100000;
static NUM_TESTS: i32          = 1000;
static DEBUG: bool             = false;

macro_rules! rnd_num {
    () => (rand::thread_rng().gen_range(1, MAX_RANDOM_NUMBER));
}

macro_rules! rnd_num_range {
    ($min: expr, $max: expr) => (rand::thread_rng().gen_range($min, $max));
}

macro_rules! rnd_str {
    () => ({let alphanumeric = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ";
           let length:i32 = rnd_num!();
    
           let mut s: String = String::new();

           for _i in 0..length {
               let r: i32 = rnd_num_range!(0, alphanumeric.len() as i32);
               let c: char = alphanumeric.chars().nth(r as usize).unwrap();
               s.push(c); 
           }

           s
    })
}

macro_rules! rnd_vec {
    () => ({
        let num_args = rnd_num!();
        let mut vs: Vec<String> = Vec::new();
        for _i in 0..num_args {
            vs.push(rnd_str!());
        }
        vs
    })
}

fn main() {
    let count = NUM_TESTS;
    let mut pb = ProgressBar::new(count as u64);
    for _i in 0..NUM_TESTS {
        pb.inc();
        let f_tree: Formula = gen_random_formula_tree(FORMULA_TREE_DEPTH);
        let copy = f_tree.clone();
        let f: String = gen_random_formula(f_tree, String::new()); 
        if DEBUG { 
            println!("{:?}", f);
        }
        let f_t: Formula = parser::parse_formula(&f);
        assert_eq!(f_t, copy);
    }

    pb.finish_print(&format!("Ran {} tests successfully. No failures were found.", NUM_TESTS));
}

fn gen_random_formula(f_tree: Formula, acc: String) -> String {

    let mut owned_string = acc.to_owned();
    match f_tree {
        Formula::Not(f) => {
            owned_string.push('~');
            match *f { 
                Formula::Conj(_, _) => {
                    owned_string.push('(');
                    owned_string = gen_random_formula(*f, owned_string);
                    owned_string.push(')');
                },
                _ => {
                    owned_string = gen_random_formula(*f, owned_string)
                }
            }
        },
        Formula::Fact(a, b) => { 
            owned_string.push_str(&a);
            owned_string.push('(');
            for i in 0..(b.len()-1) {
                owned_string.push_str(&b[i]);
                owned_string.push(',');
            }
            owned_string.push_str(&b[b.len()-1]);

            owned_string.push(')');
        },
        Formula::Conj(a, b) => {
            match *a {
                Formula::Conj(_, _) => {
                    owned_string.push('(');
                    owned_string = gen_random_formula(*a, owned_string);
                    owned_string.push(')'); 
                },
                _ => {
                    owned_string = gen_random_formula(*a, owned_string);
                } 
            };
            owned_string.push_str(&"&&");
            owned_string = gen_random_formula(*b, owned_string);
                   
        },
        Formula::Exists(a, b) => {
            owned_string.push('E');
            owned_string.push_str(&a);
            owned_string.push('.');
            match *b {
                Formula::Conj(_, _) => {
                    owned_string.push('(');
                    owned_string = gen_random_formula(*b, owned_string);
                    owned_string.push(')'); 
                },
                _ => { 
                    owned_string = gen_random_formula(*b, owned_string);
                }
            }
        },
        Formula::Temporal(f, start, end) => {
            owned_string.push('<');
            owned_string = gen_regex_string(*f, owned_string);
            owned_string.push_str(&"|[");
            owned_string.push_str(&start.to_string());
            owned_string.push(',');
            owned_string.push_str(&end.to_string());
            owned_string.push(']');
        }
        _ => println!("found smth weird")
    }
    return owned_string;
}

fn gen_regex_string(r: Regex, s: String) -> String {
    let mut str = s.to_owned(); 
    match r {
        Regex::Stub => str.push('@'),
        Regex::Eval(f) => {
            str = gen_random_formula(*f, str);
            str.push('?');
        },
        Regex::Multi(r) => {
            match *r {
                Regex::Stub => {
                    str = gen_regex_string(*r, str);
                },
                Regex::Eval(_) => {
                    str = gen_regex_string(*r, str);
                },
                _ => {
                    str.push('(');
                    str = gen_regex_string(*r, str);
                    str.push(')');
            
                }
            }
            str.push('*');
        },
        Regex::Union(a, b) => {
            match *a {
                Regex::Union(_, _) => {
                    str.push('(');
                    str = gen_regex_string(*a, str);
                    str.push(')');
                    
                },
                _ => {str = gen_regex_string(*a, str)}
            };
            str.push('+');
            str = gen_regex_string(*b, str);

        },
        Regex::Concat(a, b) => {
            match *a {
                Regex::Union(_, _) => {
                    str.push('(');
                    str = gen_regex_string(*a, str);
                    str.push(')');
                    
                },
                Regex::Concat(_, _) => {
                    str.push('(');
                    str = gen_regex_string(*a, str);
                    str.push(')');
                },
                _ => {str = gen_regex_string(*a, str)}
            };
            str.push('.');
            match *b {
                Regex::Union(_, _) => {
                    str.push('(');
                    str = gen_regex_string(*b, str);
                    str.push(')');
                
                },
                _ => {str = gen_regex_string(*b, str);}
            }
        },
    }
    return str;
}

fn gen_random_formula_tree(n: i32) -> Formula {
    if n == 0 {
        let args = rnd_vec!();
        return Formula::Fact(rnd_str!(), args);
    }
    
    let r = rand::thread_rng().gen_range(0, 5);
    let mut gnr = rand::thread_rng(); 

    match r {
        0 => build_not(gen_random_formula_tree(rnd_num_range!(0, n))),
        1 => build_conj(gen_random_formula_tree(rnd_num_range!(0, n)), 
                       gen_random_formula_tree(rnd_num_range!(0, n))),
        2 => build_exists(&rnd_str!(),
                          gen_random_formula_tree(rnd_num_range!(0, n))),
        3 => build_temporal(gen_random_regex_tree(rnd_num_range!(0, n)),
                            rnd_num!(),
                            rnd_num!()),
        4 => {
            let args = rnd_vec!();
            Formula::Fact(rnd_str!(), args)
        },
        _ => gen_random_formula_tree(0),
    }
}

fn gen_random_regex_tree(n: i32) -> Regex {
    if n == 0 {
        return build_stub();
    }
    let r = rand::thread_rng().gen_range(0, 5);
    let mut gnr = rand::thread_rng(); 
    
    match r {
        0 => build_stub(),
        1 => build_eval(gen_random_formula_tree(n - 1)),
        2 => {
            let mut r = gen_random_regex_tree(n - 1);
            loop {
                match r {
                    Regex::Multi(_) => {
                        r = gen_random_regex_tree(gnr.gen_range(0, n));
                    },
                    _ => {break;}
                }
            }
            build_multi(r)
        },
        3 => build_union(gen_random_regex_tree(gnr.gen_range(0, n)),
                         gen_random_regex_tree(gnr.gen_range(0, n))),
        4 => build_concat(gen_random_regex_tree(gnr.gen_range(0, n)),
                          gen_random_regex_tree(gnr.gen_range(0, n))),
        _ => build_stub()
    }
}
