#[macro_use]

extern crate nom;

mod types;
mod parser;

use parser::formula;

pub fn main() {
    let res = formula("<~p(5)&&~p(6)?|[10, 0]");
    println!("{:?}", res);
}

