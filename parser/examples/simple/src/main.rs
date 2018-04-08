extern crate parser;

fn main() {
    let f = parser::parse_formula("p(6)");
    println!("Formula result: {:?}", f);
}
