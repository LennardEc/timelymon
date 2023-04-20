extern crate rand;
extern crate mfodl_monitor;
extern crate pbr;

use rand::Rng;
use mfodl_monitor::parser::formula_syntax_tree::*;
use pbr::ProgressBar;
use mfodl_monitor::timeunits::TS;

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
    /*let count = NUM_TESTS;
    let mut pb = ProgressBar::new(count as u64);
    for _i in 0..NUM_TESTS {
        pb.inc();
        let f_tree: Formula = gen_random_formula_tree(FORMULA_TREE_DEPTH);
        let formula_string = f_tree.to_string();
        if DEBUG { 
            println!("{}", formula_string);
        }
        let f_t: Formula = mfodl_monitor::parse_formula(&formula_string);
        assert_eq!(f_t, f_tree);
    }

    pb.finish_print(&format!("Ran {} tests successfully. No failures were found.", NUM_TESTS));*/
}
/*
fn gen_random_formula_tree(n: i32) -> Formula {
    let args = rnd_vec!();
    let fact_args = args.into_iter().map(|a| Arg::Str(a)).collect();
    if n == 0 {
        return Formula::Fact(rnd_str!(), fact_args);
    }
    
    let r = rand::thread_rng().gen_range(0, 5);
    let gnr = rand::thread_rng(); 

    match r {
        0 => build_not(gen_random_formula_tree(rnd_num_range!(0, n))),
        1 => build_conj(gen_random_formula_tree(rnd_num_range!(0, n)), 
                       gen_random_formula_tree(rnd_num_range!(0, n))),
        2 => build_exists(&rnd_str!(),
                          gen_random_formula_tree(rnd_num_range!(0, n))),
        3 => build_temporal(gen_random_regex_tree(rnd_num_range!(0, n)),
                            TS::new(rnd_num!() as usize),
                            TS::new(rnd_num!() as usize)),
        4 => {
            Formula::Fact(rnd_str!(), fact_args)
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
}*/
