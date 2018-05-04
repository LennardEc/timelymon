#[cfg(test)]
mod tests {
    use types::*;
    use types::Formula::*;
    use parse_formula;
    use constants::INFINITY;
    
    static TEST_FACT: &'static str = "p(\'foo\')";
    macro_rules! TEST_FORMULA { 
        () => {Fact("p".into(), vec!["foo".into()])}
    }
    
    #[test]
    fn implication_basic() {
        let input =  &format!("{s}->{s}", s = TEST_FACT);
        let output = parse_formula(input);
        let expected_output = build_implication(TEST_FORMULA!(), TEST_FORMULA!()); 
        assert_eq!(expected_output, output);
    }

    #[test]
    fn fact_basic() {
        let output =  parse_formula("p(5)");
        let expected_output = build_fact_int("p", vec![5]); 
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn since_basic() {
        let input =  &format!("{s}<S>{s}", s = TEST_FACT);
        let output = parse_formula(input);
        let expected_output = build_since(TEST_FORMULA!(), TEST_FORMULA!()); 
        assert_eq!(expected_output, output);
    }

    #[test]
    fn trigger_basic() {
        let input =  &format!("{s}<T>{s}", s = TEST_FACT);
        let output = parse_formula(input);
        let expected_output = build_trigger(TEST_FORMULA!(), TEST_FORMULA!()); 
        assert_eq!(expected_output, output);
    }

    #[test]
    fn once_basic() {
        let input =  &format!("<1>{s}", s = TEST_FACT);
        let output = parse_formula(input);
        let expected_output = build_once(TEST_FORMULA!()); 
        assert_eq!(expected_output, output);
    }

    #[test]
    fn always_basic() {
        let input =  &format!("<8>{s}", s = TEST_FACT);
        let output = parse_formula(input);
        let expected_output = build_always(TEST_FORMULA!()); 
        assert_eq!(expected_output, output);
    }

    #[test]
    fn prev_basic() {
        let input =  &format!("<prev> {s}", s = TEST_FACT);
        let output = parse_formula(input);
        let expected_output = build_prev(TEST_FORMULA!()); 
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn formula_shortcut_basic() {
        let input =  &format!("<(regex){s}|[0, 1]", s = TEST_FACT);
        let output = parse_formula(input);
        let expected_output = build_temporal(0, 1, build_regex_shortcut(TEST_FORMULA!()));
        assert_eq!(expected_output, output);
    }

    #[test]
    fn possibly_basic() {
        let input =  &format!("{s}<?>@", s = TEST_FACT);
        let output = parse_formula(input);
        let expected_output = build_possibly(TEST_FORMULA!(), build_stub()); 
        assert_eq!(expected_output, output);
    }

    #[test]
    fn necesarily_basic() {
        let input =  &format!("{s}<!>@", s = TEST_FACT);
        let output = parse_formula(input);
        let expected_output = build_necessarily(TEST_FORMULA!(), build_stub());
        assert_eq!(expected_output, output);
    }

    #[test]
    fn fact_multiple_arguments_integers() {
        let output =  parse_formula("p(4, 3, 2, 1)");
        let expected_output = build_fact_int("p", vec![4, 3, 2, 1]);
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn fact_basic_string() {
        let output = parse_formula(TEST_FACT);
        let expected_output = TEST_FORMULA!();
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn fact_multiple_arguments_strings() {
        let output = parse_formula("p('foo', 'bar')");
        let expected_output = build_fact("p", vec!["foo","bar"]);
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn fact_multiple_arguments_mixed_strings_and_integers() {
        let output = parse_formula("p('foo', 1, 'bar', 'foobar', 2)");
        let expected_output = build_fact("p", vec!["foo", "1", "bar", "foobar", "2"]);
        
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn and_basic() {
        let output = parse_formula(&format!("{s}&&{s}", s = TEST_FACT));
        let expected_output = build_and(TEST_FORMULA!(), TEST_FORMULA!()); 
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn and_multiple() {
        let input = &format!("{s}&&{s}&&{s}", s = TEST_FACT);
        let output = parse_formula(input);
        let expected_output = build_and(TEST_FORMULA!(), build_and(TEST_FORMULA!(), TEST_FORMULA!())); 
    
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn disjunction_simple() {
        let input = &format!("{s}||{s}", s = TEST_FACT);
        let output = parse_formula(input);
        let expected_output = build_or(TEST_FORMULA!(), TEST_FORMULA!()); 
    
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn disjunction_and_precedence() {
        let input = &format!("{s}||{s}&&{s}||{s}", s = TEST_FACT);
        let output = parse_formula(input);
        let expected_output = build_and(build_or(TEST_FORMULA!(), TEST_FORMULA!()), build_or(TEST_FORMULA!(), TEST_FORMULA!())); 
    
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn disjunction_exists() {
        let input = &format!("Ex.{s}||{s}", s = TEST_FACT);
        let output = parse_formula(input);
        let expected_output = build_or(build_exists("x", TEST_FORMULA!()), TEST_FORMULA!()); 
    
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn not_basic() {
        let input = &format!("~{}", TEST_FACT);
        
        let output = parse_formula(input);
        let expected_output = build_not(TEST_FORMULA!());    
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn not_double() {
        let input = &format!("~~{}", TEST_FACT);
        
        let output = parse_formula(input);
        let expected_output = build_not(build_not(TEST_FORMULA!()));
        
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn not_and_combination_left() {
        let input = &format!("~{s} && {s}", s = TEST_FACT);
    
        let output = parse_formula(input);
        let expected_output = build_and(build_not(TEST_FORMULA!()), TEST_FORMULA!());
    
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn not_and_combination_right() {
        let input = &format!("{s} && ~{s}", s = TEST_FACT);
    
        let output = parse_formula(input);
        let expected_output = build_and(TEST_FORMULA!(), build_not(TEST_FORMULA!()));
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn not_and_combination_left_right() {
        let input = &format!("~{s} && ~{s}", s = TEST_FACT);
    
        let output = parse_formula(input);
        let expected_output = build_and(build_not(TEST_FORMULA!()), build_not(TEST_FORMULA!()));
    
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn not_and_multiple_combination_left_right() {
        let input = &format!("~{s} && {s} && ~{s}", s = TEST_FACT);
    
        let output = parse_formula(input);
        let expected_output = build_and(build_not(TEST_FORMULA!()), build_and(TEST_FORMULA!(), build_not(TEST_FORMULA!())));
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn exists_basic() {
        let input = &format!("Ex.{}", s = TEST_FACT);
    
        let output = parse_formula(input);
        let expected_output = build_exists("x", TEST_FORMULA!());
    
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn exists_not_basic() {
        let input = &format!("Ex.~{}", s = TEST_FACT);
    
        let output = parse_formula(input);
        let expected_output = build_exists("x", build_not(TEST_FORMULA!()));
    
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn exists_and_basic() {
        let input = &format!("Ex.{s}&&{s}", s = TEST_FACT);
    
        let output =  parse_formula(input);
        let expected_output = build_and(build_exists("x", TEST_FORMULA!()), TEST_FORMULA!());
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn exists_nested_and() {
        let input = &format!("Ex.({s}&&{s})", s = TEST_FACT);
    
        let output = parse_formula(input);
        let expected_output = build_exists("x", build_and(TEST_FORMULA!(), TEST_FORMULA!()));
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn exists_and_not() {
        let input = &format!("Ex.~{s}&&~{s})", s = TEST_FACT);
    
        let output = parse_formula(input);
        let expected_output = build_and(build_exists("x", build_not(TEST_FORMULA!())), build_not(TEST_FORMULA!()));
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn and_exists_not() {
        let input = &format!("{s}&&Ex.{s}", s = TEST_FACT);
    
        let output = parse_formula(input);
        let expected_output = build_and(TEST_FORMULA!(), build_exists("x", TEST_FORMULA!()));
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn and_not_exists() {
        let input = &format!("{s}&&~Ex.{s}", s = TEST_FACT);
    
        let output = parse_formula(input);
        let expected_output = build_and(TEST_FORMULA!(), build_not(build_exists("x", TEST_FORMULA!())));
    
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn brackets_test() {
        let input = &format!("~({s}&&{s})&&Ex.({s}&&~{s}&&Ey.{s})", s = TEST_FACT);
    
        let output = parse_formula(input);
        let expected_output = build_and(build_not(build_and(TEST_FORMULA!(), TEST_FORMULA!())), build_exists("x", build_and(TEST_FORMULA!(), build_and(build_not(TEST_FORMULA!()), build_exists("y", TEST_FORMULA!())))));
    
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn temporal_build_stub() {
        let input = &format!("<@|[0, 0]");
    
        let output = parse_formula(input);
        let expected_output = build_temporal(0, 0, build_stub());
    
        assert_eq!(expected_output, output);
    }

    #[test]
    fn temporal_no_time_frame() {
        let input = &format!("<@|");

        let output = parse_formula(input);
        let expected_output = build_temporal(INFINITY, INFINITY, build_stub());

        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn stub_and() {
        let input = &format!("{s} && <@|[0, 0]", s = TEST_FACT);
    
        let output = parse_formula(input);
        let expected_output = build_and(TEST_FORMULA!(),build_temporal(0, 0, build_stub()));
    
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn eval_f_test() {
        let input = &format!("<{s}?|[0, 1]", s = TEST_FACT);
    
        let output = parse_formula(input);
        let expected_output = build_temporal(0, 1, build_eval(TEST_FORMULA!()));
    
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn eval_f_and() {
        let input = &format!("<{s}&&{s}?|[0, 1]", s = TEST_FACT);
    
        let output = parse_formula(input);
        let expected_output = build_temporal(0, 1, build_eval(build_and(TEST_FORMULA!(), TEST_FORMULA!())));
    
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn multi_basic() {
        let output = parse_formula("<@*|[0,0]");
    
        let expected_output = build_temporal(0, 0, build_multi(build_stub()));
    
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn multi_eval_basic() {
        let input = &format!("<{s}?*|[0,0]", s = TEST_FACT);
        let output = parse_formula(input);
    
        let expected_output = build_temporal(0, 0, build_multi(build_eval(TEST_FORMULA!())));
    
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn multi_eval_and() {
        let input = &format!("<{s}&&{s}?*|[0,0]", s = TEST_FACT);
        let output = parse_formula(input);
    
        let expected_output = build_temporal(0, 0, build_multi(build_eval(build_and(TEST_FORMULA!(),TEST_FORMULA!()))));
    
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn multi_eval_not() {
        let input = &format!("<~{s}?*|[0,0]", s = TEST_FACT);
        let output = parse_formula(input);
    
        let expected_output = build_temporal(0, 0, build_multi(build_eval(build_not(TEST_FORMULA!()))));
    
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn multi_eval_exists() {
        let input = &format!("<Ex.{s}?*|[0,0]", s = TEST_FACT);
        let output = parse_formula(input);
    
        let expected_output = build_temporal(0, 0, build_multi(build_eval(build_exists("x", TEST_FORMULA!()))));
    
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn multi_eval_exists_and() {
        let input = &format!("<Ex.{s}&&{s}?*|[0,0]", s = TEST_FACT);
        let output = parse_formula(input);
    
        let expected_output = build_temporal(0, 0, build_multi(build_eval(build_and(build_exists("x", TEST_FORMULA!()),TEST_FORMULA!()))));
    
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn union_basic() {
        let input = &format!("<@+@|[0,0]");
        let output = parse_formula(input);
    
        let expected_output = build_temporal(0, 0, build_union(build_stub(), build_stub()));
    
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn union_eval_basic() {
        let input = &format!("<{s}?+{s}?|[0,0]", s = TEST_FACT);
        let output = parse_formula(input);
    
        let expected_output = build_temporal(0, 0, build_union(build_eval(TEST_FORMULA!()), build_eval(TEST_FORMULA!())));
    
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn union_eval_multi() {
        let input = &format!("<{s}?*+{s}?*|[0,0]", s = TEST_FACT);
        let output = parse_formula(input);
    
        let expected_output = build_temporal(0, 0, build_union(build_multi(build_eval(TEST_FORMULA!())), build_multi(build_eval(TEST_FORMULA!()))));
    
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn union_eval_double() {
        let input = &format!("<{s}?+{s}?+{s}?|[0,0]", s = TEST_FACT);
        let output = parse_formula(input);
    
        let expected_output = build_temporal(0, 0, build_union(build_eval(TEST_FORMULA!()), build_union(build_eval(TEST_FORMULA!()), build_eval(TEST_FORMULA!()))));
    
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn bracket_dominance_basic() {
        let input = &format!("<(@+@)+@|[0,0]");
        let output = parse_formula(input);
    
        let expected_output = build_temporal(0, 0, build_union(build_union(build_stub(), build_stub()), build_stub()));
    
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn bracket_dominance_multi() {
        let input = &format!("<(@+@)*|[0,0]");
        let output = parse_formula(input);
    
        let expected_output = build_temporal(0, 0, build_multi(build_union(build_stub(), build_stub())));
    
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn bracket_dominance_complex() {
        let input = &format!("<((@+@)*+({s}?*)*)+{s}?|[0,0]", s = TEST_FACT);
        let output = parse_formula(input);
    
        let expected_output = build_temporal(0, 0, build_union(build_union(build_multi(build_union(build_stub(),build_stub())),build_multi(build_multi(build_eval(TEST_FORMULA!())))),build_eval(TEST_FORMULA!()))); 
    
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn nested_build_temporal() {
        let input = &format!("<<{s}?|[1, 1]?|[0,0]", s = TEST_FACT);
        let output = parse_formula(input);
    
        let expected_output = build_temporal(0, 0, build_eval(build_temporal(1, 1, build_eval(TEST_FORMULA!())))); 
    
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn concat_basic() {
        let input = &format!("<@.@|[0, 0]");
        let output = parse_formula(input);
    
        let expected_output = build_temporal(0, 0, build_concat(build_stub(), build_stub())); 
    
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn concat_basic_multi() {
        let input = &format!("<@*.@*|[0, 0]");
        let output = parse_formula(input);
    
        let expected_output = build_temporal(0, 0, build_concat(build_multi(build_stub()), build_multi(build_stub()))); 
    
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn concat_eval_basic() {
        let input = &format!("<{s}?.{s}?|[0, 0]", s = TEST_FACT);
        let output = parse_formula(input);
    
        let expected_output = build_temporal(0, 0, build_concat(build_eval(TEST_FORMULA!()), build_eval(TEST_FORMULA!()))); 
    
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn concat_eval_multi() {
        let input = &format!("<{s}?*.{s}?*|[0, 0]", s = TEST_FACT);
        let output = parse_formula(input);
    
        let expected_output = build_temporal(0, 0, build_concat(build_multi(build_eval(TEST_FORMULA!())), build_multi(build_eval(TEST_FORMULA!())))); 
    
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn concat_union_basic() {
        let input = &format!("<@.@ + @|[0, 0]");
        let output = parse_formula(input);
    
        let expected_output = build_temporal(0, 0, build_union(build_concat(build_stub(), build_stub()), build_stub())); 
    
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn concat_union_basic_bracket_dominance() {
        let input = &format!("<@.(@ + @)|[0, 0]");
        let output = parse_formula(input);
    
        let expected_output = build_temporal(0, 0, build_concat(build_stub(), build_union(build_stub(), build_stub()))); 
    
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn concat_union_basic_multi_bracket_dominance() {
        let input = &format!("<@.(@ + @)*|[0, 0]");
        let output = parse_formula(input);
    
        let expected_output = build_temporal(0, 0, build_concat(build_stub(), build_multi(build_union(build_stub(), build_stub())))); 
    
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn concat_union_basic_eval_multi_bracket_dominance() {
        let input = &format!("<{s}?.({s}? + {s}?)*|[0, 0]", s = TEST_FACT);
        let output = parse_formula(input);
    
        let expected_output = build_temporal(0, 0, build_concat(build_eval(TEST_FORMULA!()), build_multi(build_union(build_eval(TEST_FORMULA!()), build_eval(TEST_FORMULA!()))))); 
    
        assert_eq!(expected_output, output);
    }
    
    #[test]
    fn concat_double() {
        let input = &format!("<@.@.@|[0, 0]");
        let output = parse_formula(input);
    
        let expected_output = build_temporal(0, 0, build_concat(build_stub(), build_concat(build_stub(), build_stub()))); 
    
        assert_eq!(expected_output, output);
    }
    
}
