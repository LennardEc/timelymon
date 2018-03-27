#[macro_use]

extern crate nom;

mod types;
mod parser;

use parser::formula;

pub fn main() {
    let input = "t(5)";
    println!("Bulding syntax tree for {:?}...", input);
    let res = formula(input);
    println!("{:?}", res);
}

#[cfg(test)]

mod tests {

    use parser::formula;
    use parser::regex;
    use types::*;
    use types::Formula::*;
    use nom::IResult::*;

    fn get_formula(s: &str) -> Formula {
        let res = formula(s);
        match res {
            Done(i, o) => return o,
            Error(e) => return FormulaError,
            Incomplete(i) => return FormulaIncomplete
        }
    }

    static TEST_FACT: &'static str = "p(\'foo\')";
    macro_rules! TEST_FORMULA { 
        () => {Fact("p".into(), vec!["foo".into()])}
    }

    #[test]
    fn fact_basic() {
        let output =  get_formula("p(5)");
        let expected_output = fact_int("p", vec![5]); 
        assert_eq!(expected_output, output);
    }

    #[test]
    fn fact_multiple_arguments_integers() {
        let output =  get_formula("p(4, 3, 2, 1)");
        let expected_output = fact_int("p", vec![4, 3, 2, 1]);
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn fact_basic_string() {
        let output = get_formula(TEST_FACT);
        let expected_output = TEST_FORMULA!();
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn fact_multiple_arguments_strings() {
        let output = get_formula("p('foo', 'bar')");
        let expected_output = fact("p", vec!["foo","bar"]);
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn fact_multiple_arguments_mixed_strings_and_integers() {
        let output = get_formula("p('foo', 1, 'bar', 'foobar', 2)");
        let expected_output = fact("p", vec!["foo", "1", "bar", "foobar", "2"]);
        
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn and_basic() {
        let output = get_formula(&format!("{s}&&{s}", s = TEST_FACT));
        let expected_output = and(TEST_FORMULA!(), TEST_FORMULA!()); 
        assert_eq!(expected_output, output);
    }

    #[test]
    fn and_multiple() {
        let input = &format!("{s}&&{s}&&{s}", s = TEST_FACT);
        let output = get_formula(input);
        let expected_output = and(TEST_FORMULA!(), and(TEST_FORMULA!(), TEST_FORMULA!())); 

        assert_eq!(expected_output, output);
    }

    #[test]
    fn not_basic() {
        let input = &format!("~{}", TEST_FACT);
        
        let output = get_formula(input);
        let expected_output = not(TEST_FORMULA!());    
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn not_double() {
        let input = &format!("~~{}", TEST_FACT);
        
        let output = get_formula(input);
        let expected_output = not(not(TEST_FORMULA!()));
        
        assert_eq!(expected_output, output);
    }

    #[test]
    fn not_and_combination_left() {
        let input = &format!("~{s} && {s}", s = TEST_FACT);

        let output = get_formula(input);
        let expected_output = and(not(TEST_FORMULA!()), TEST_FORMULA!());

        assert_eq!(expected_output, output);
    }

    #[test]
    fn not_and_combination_right() {
        let input = &format!("{s} && ~{s}", s = TEST_FACT);

        let output = get_formula(input);
        let expected_output = and(TEST_FORMULA!(), not(TEST_FORMULA!()));
        assert_eq!(expected_output, output);
    }

    #[test]
    fn not_and_combination_left_right() {
        let input = &format!("~{s} && ~{s}", s = TEST_FACT);

        let output = get_formula(input);
        let expected_output = and(not(TEST_FORMULA!()), not(TEST_FORMULA!()));

        assert_eq!(expected_output, output);
    }

    #[test]
    fn not_and_multiple_combination_left_right() {
        let input = &format!("~{s} && {s} && ~{s}", s = TEST_FACT);

        let output = get_formula(input);
        let expected_output = and(not(TEST_FORMULA!()), and(TEST_FORMULA!(), not(TEST_FORMULA!())));
        assert_eq!(expected_output, output);
    }

    #[test]
    fn exists_basic() {
        let input = &format!("Ex.{}", s = TEST_FACT);

        let output = get_formula(input);
        let expected_output = exists("x", TEST_FORMULA!());

        assert_eq!(expected_output, output);
    }

    #[test]
    fn exists_not_basic() {
        let input = &format!("Ex.~{}", s = TEST_FACT);

        let output = get_formula(input);
        let expected_output = exists("x", not(TEST_FORMULA!()));

        assert_eq!(expected_output, output);
    }

    #[test]
    fn exists_and_basic() {
        let input = &format!("Ex.{s}&&{s}", s = TEST_FACT);

        let output =  get_formula(input);
        let expected_output = and(exists("x", TEST_FORMULA!()), TEST_FORMULA!());
        assert_eq!(expected_output, output);
    }

    #[test]
    fn exists_nested_and() {
        let input = &format!("Ex.({s}&&{s})", s = TEST_FACT);

        let output = get_formula(input);
        let expected_output = exists("x", and(TEST_FORMULA!(), TEST_FORMULA!()));
        assert_eq!(expected_output, output);
    }

    #[test]
    fn exists_and_not() {
        let input = &format!("Ex.~{s}&&~{s})", s = TEST_FACT);

        let output = get_formula(input);
        let expected_output = and(exists("x", not(TEST_FORMULA!())), not(TEST_FORMULA!()));
        assert_eq!(expected_output, output);
    }

    #[test]
    fn and_exists_not() {
        let input = &format!("{s}&&Ex.{s}", s = TEST_FACT);

        let output = get_formula(input);
        let expected_output = and(TEST_FORMULA!(), exists("x", TEST_FORMULA!()));
        assert_eq!(expected_output, output);
    }

    #[test]
    fn and_not_exists() {
        let input = &format!("{s}&&~Ex.{s}", s = TEST_FACT);

        let output = get_formula(input);
        let expected_output = and(TEST_FORMULA!(), not(exists("x", TEST_FORMULA!())));

        assert_eq!(expected_output, output);
    }

    #[test]
    fn brackets_test() {
        let input = &format!("~({s}&&{s})&&Ex.({s}&&~{s}&&Ey.{s})", s = TEST_FACT);

        let output = get_formula(input);
        let expected_output = and(not(and(TEST_FORMULA!(), TEST_FORMULA!())), exists("x", and(TEST_FORMULA!(), and(not(TEST_FORMULA!()), exists("y", TEST_FORMULA!())))));

        assert_eq!(expected_output, output);
    }

    #[test]
    fn temporal_stub() {
        let input = &format!("<@|[0, 0]");

        let output = get_formula(input);
        let expected_output = temporal(0, 0, stub());

        assert_eq!(expected_output, output);
    }

    #[test]
    fn stub_and() {
        let input = &format!("{s} && <@|[0, 0]", s = TEST_FACT);

        let output = get_formula(input);
        let expected_output = and(TEST_FORMULA!(),temporal(0, 0, stub()));

        assert_eq!(expected_output, output);
    }

    #[test]
    fn eval_f_test() {
        let input = &format!("<{s}?|[0, 1]", s = TEST_FACT);

        let output = get_formula(input);
        let expected_output = temporal(0, 1, eval_f(TEST_FORMULA!()));

        assert_eq!(expected_output, output);
    }

    #[test]
    fn eval_f_and() {
        let input = &format!("<{s}&&{s}?|[0, 1]", s = TEST_FACT);

        let output = get_formula(input);
        let expected_output = temporal(0, 1, eval_f(and(TEST_FORMULA!(), TEST_FORMULA!())));

        assert_eq!(expected_output, output);
    }

    #[test]
    fn multi_basic() {
        let input = regex("@*");

        let expected_output = multi(stub());

        assert_eq!(expected_output, input.unwrap().1);
    }




























}

