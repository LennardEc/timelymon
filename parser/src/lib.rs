#[macro_use]

extern crate nom;

mod types;
mod parser;

use parser::formula;

pub fn main() {
    let res = formula("p(1)&&~Ex.r(5)&&q(4)");
    println!("{:?}", res);
}

#[cfg(test)]

mod tests {

    use parser::formula;
    
    #[test]
    fn fact_basic() {
        let input =  formula("p(4)");
        let expected_output = "Done(\"\", Fact(\"p\", [\"4\"]))";
        let output = format!("{:?}", input);
        assert_eq!(expected_output, output);
    }

    #[test]
    fn fact_multiple_arguments_integers() {
        let input =  formula("p(4, 3, 2, 1)");
        let expected_output = "Done(\"\", Fact(\"p\", [\"4\", \"3\", \"2\", \"1\"]))";
        let output = format!("{:?}", input);
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn fact_basic_string() {
        let input =  formula("p('foo')");
        let expected_output = "Done(\"\", Fact(\"p\", [\"foo\"]))";
        let output = format!("{:?}", input);
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn fact_multiple_arguments_strings() {
        let input =  formula("p('foo', 'bar')");
        let expected_output = "Done(\"\", Fact(\"p\", [\"foo\", \"bar\"]))";
        let output = format!("{:?}", input);
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn fact_multiple_arguments_mixed_strings_and_integers() {
        let input =  formula("p('foo', 1, 'bar', 'foobar', 2)");
        let expected_output = "Done(\"\", Fact(\"p\", [\"foo\", \"1\", \"bar\", \"foobar\", \"2\"]))";
        let output = format!("{:?}", input);
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn and_basic() {
        let input =  formula("p(4) && p(2)");
        let expected_output = "Done(\"\", And(Fact(\"p\", [\"4\"]), Fact(\"p\", [\"2\"])))";
        let output = format!("{:?}", input);
        assert_eq!(expected_output, output);
    }

    #[test]
    fn and_multiple() {
        let input =  formula("p(1) && r(2) && q(6)");
        let expected_output = "Done(\"\", And(Fact(\"p\", [\"1\"]), And(Fact(\"r\", [\"2\"]), Fact(\"q\", [\"6\"]))))";
        let output = format!("{:?}", input);
        assert_eq!(expected_output, output);
    }

    #[test]
    fn not_basic() {
        let input =  formula("~p(4)");
        let expected_output = "Done(\"\", Not(Fact(\"p\", [\"4\"])))";
        let output = format!("{:?}", input);
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn not_double() {
        let input =  formula("~~p(4)");
        let expected_output = "Done(\"\", Not(Not(Fact(\"p\", [\"4\"]))))";
        let output = format!("{:?}", input);
        assert_eq!(expected_output, output);
    }

    #[test]
    fn not_and_combination_left() {
        let input =  formula("~p(4) && r(5)");
        let expected_output = "Done(\"\", And(Not(Fact(\"p\", [\"4\"])), Fact(\"r\", [\"5\"])))";
        let output = format!("{:?}", input);
        assert_eq!(expected_output, output);
    }

    #[test]
    fn not_and_combination_right() {
        let input =  formula("p(4) && ~r(5)");
        let expected_output = "Done(\"\", And(Fact(\"p\", [\"4\"]), Not(Fact(\"r\", [\"5\"]))))";
        let output = format!("{:?}", input);
        assert_eq!(expected_output, output);
    }

    #[test]
    fn not_and_combination_left_right() {
        let input =  formula("~p(4) && ~r(5)");
        let expected_output = "Done(\"\", And(Not(Fact(\"p\", [\"4\"])), Not(Fact(\"r\", [\"5\"]))))";
        let output = format!("{:?}", input);
        assert_eq!(expected_output, output);
    }

    #[test]
    fn not_and_multiple_combination_left_right() {
        let input =  formula("~p(4) && q(2) &&~r(5)");
        let expected_output = "Done(\"\", And(Not(Fact(\"p\", [\"4\"])), And(Fact(\"q\", [\"2\"]), Not(Fact(\"r\", [\"5\"])))))";
        let output = format!("{:?}", input);
        assert_eq!(expected_output, output);
    }

    #[test]
    fn exists_basic() {
        let input =  formula("Ex.r(5)");
        let expected_output = "Done(\"\", Exists(\"x\", Fact(\"r\", [\"5\"])))";
        let output = format!("{:?}", input);
        assert_eq!(expected_output, output);
    }

    #[test]
    fn exists_not_basic() {
        let input =  formula("Ex.~r(5)");
        let expected_output = "Done(\"\", Exists(\"x\", Not(Fact(\"r\", [\"5\"]))))";
        let output = format!("{:?}", input);
        assert_eq!(expected_output, output);
    }

    #[test]
    fn exists_and_basic() {
        let input =  formula("Ex.r(5)&&p(6)");
        let expected_output = "Done(\"\", Exists(\"x\", And(Fact(\"r\", [\"5\"]), Fact(\"p\", [\"6\"]))))";
        let output = format!("{:?}", input);
        assert_eq!(expected_output, output);
    }

    #[test]
    fn exists_and_double() {
        let input =  formula("Ex.r(5)&&p(6)&&q(7)");
        let expected_output = "Done(\"\", Exists(\"x\", And(Fact(\"r\", [\"5\"]), And(Fact(\"p\", [\"6\"]), Fact(\"q\", [\"7\"])))))";
        let output = format!("{:?}", input);
        assert_eq!(expected_output, output);
    }

    #[test]
    fn exists_and_not() {
        let input =  formula("Ex.~r(5)&&~p(6)");
        let expected_output = "Done(\"\", Exists(\"x\", And(Not(Fact(\"r\", [\"5\"])), Not(Fact(\"p\", [\"6\"])))))";
        let output = format!("{:?}", input);
        assert_eq!(expected_output, output);
    }

    #[test]
    fn and_exists_not() {
        let input =  formula("p(1)&&Ex.~r(5)");
        let expected_output = "Done(\"\", And(Fact(\"p\", [\"1\"]), Exists(\"x\", Not(Fact(\"r\", [\"5\"])))))";
        let output = format!("{:?}", input);
        assert_eq!(expected_output, output);
    }

    #[test]
    fn and_not_exists() {
        let input =  formula("p(1)&&~Ex.r(5)");
        let expected_output = "Done(\"\", And(Fact(\"p\", [\"1\"]), Not(Exists(\"x\", Fact(\"r\", [\"5\"])))))";
        let output = format!("{:?}", input);
        assert_eq!(expected_output, output);
    }


    



}

