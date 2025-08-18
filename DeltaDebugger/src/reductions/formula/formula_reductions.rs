use std::fs;
use std::process::{Command, Stdio};
use ooomonitor::Expr;
use ooomonitor::parser::formula_syntax_tree::{AggFunc, Arg};
use ooomonitor::timeunits::TimeInterval;
use ooomonitor::tools::paths::PATH_TO_VERIMON;
use crate::paths::PATH_TO_DELTA_DEBUG;

pub fn expr_to_formula_string(expr: Expr) -> String {
    fn _interval_cast(t: TimeInterval) -> String {
        if t.is_infinite() { format!("[{},*)", t.get_raw_start()) } else { format!("[{},{})", t.get_raw_start(), t.get_raw_end()) }
    }
    fn _inner_to_fact(name: String, args: Vec<Arg>) -> String {
        format!("{name}({})", args.into_iter().map(|x| format!("{}", x)).collect::<Vec<String>>().join(","))
    }

    fn _agg_to_string(agg: AggFunc) -> String {
        match agg {
            AggFunc::Sum => "SUM".to_string(),
            AggFunc::Avg => "AVG".to_string(),
            AggFunc::Cnt => "CNT".to_string(),
            AggFunc::Max => "MAX".to_string(),
            AggFunc::Min => "MIN".to_string(),
            AggFunc::Med => "MED".to_string()
        }
    }

    fn _inner(expr: Expr) -> String {
        match expr {
            Expr::FULL => "True".to_string(),
            Expr::EMPTY => "FALSE".to_string(),
            Expr::Fact(name, d) => _inner_to_fact(name, d),
            Expr::Not(lhs) => format!("(NOT {})", _inner(*lhs)),
            Expr::Join(lhs, rhs) => format!("({} AND {})", _inner(*lhs), _inner(*rhs)),
            Expr::UnionJoin(lhs, rhs) => format!("({} OR {})", _inner(*lhs), _inner(*rhs)),
            Expr::Antijoin(lhs, rhs) =>  format!("({} AND (NOT {}))", _inner(*lhs), _inner(*rhs)),
            Expr::Next(lhs, i) => format!("(NEXT {} {})", _interval_cast(i), _inner(*lhs)),
            Expr::Prev(lhs, i) => format!("(PREVIOUS {} {})", _interval_cast(i), _inner(*lhs)),
            Expr::Once(lhs, i) => format!("(ONCE {} {})", _interval_cast(i), _inner(*lhs)),
            Expr::Eventually(lhs, i) => format!("(EVENTUALLY {} {})", _interval_cast(i), _inner(*lhs)),
            Expr::Since(lhs, rhs, i) => format!("({} SINCE {} {})", _inner(*lhs), _interval_cast(i), _inner(*rhs)),
            Expr::Until(lhs, rhs, i) => format!("({} UNTIL {} {})", _inner(*lhs), _interval_cast(i), _inner(*rhs)),
            Expr::NegSince(lhs, rhs, i) => format!("((NOT {}) SINCE {} {})", _inner(*lhs), _interval_cast(i), _inner(*rhs)),
            Expr::NegUntil(lhs, rhs, i) => format!("((NOT {}) UNTIL {} {})", _inner(*lhs), _interval_cast(i), _inner(*rhs)),
            Expr::LetSimple(p, args, lhs, rhs) => format!("(LET {} = {} IN {})", _inner_to_fact(p, args), _inner(*lhs), _inner(*rhs)),
            Expr::LetPast(p, args, lhs, rhs) => format!("(LETPAST {} = {} IN {})", _inner_to_fact(p, args), _inner(*lhs), _inner(*rhs)),
            Expr::Project(args, lhs) => format!("(EXISTS {}. {})", args.join(","), _inner(*lhs)),
            Expr::Equals(x, y, z) => format!("({} {} {})", x, z, y),
            Expr::VarEquals(x, y, z) => format!("({} {} {})", x, z, y),
            Expr::ExtendVar(x, y, lhs) => format!("({} AND ({}={}))", _inner(*lhs), x, y),
            Expr::ExtendVal(x, y, lhs) => format!("({} AND ({}={}))", _inner(*lhs), x, y),
            Expr::Filter(x, y, lhs, bin_op) => format!("({} AND ({} {} {}))", _inner(*lhs), x, bin_op, y),
            Expr::NegFilter(x, y, lhs) => format!("({} AND ({} != {}))", _inner(*lhs), x, y),
            Expr::TemporalConnectiveJoin(_, _, lhs, rhs) => format!("({} AND {})", _inner(*lhs), _inner(*rhs)),
            Expr::MultiTemporal(_, _) | Expr::Error(_) => panic!("Expr not expected {:?}", expr),
            Expr::Aggregation(result_var, func, term, group_by, f) => format!("({} <- {} {}; {} ({}))", result_var, _agg_to_string(func), term, group_by.join(","), _inner(*f)),
            //Expr::OnceAgg(_, _, _, _, _, _) | Expr::EventuallyAgg(_, _, _, _, _, _) => ,
            //Expr::SinceAgg(_,_,_,_,_,_,_) | Expr::UntilAgg(_,_,_,_,_,_,_) => ,*/
            _ => {panic!("Aggregation not implemented")}
        }
    }

    _inner(expr)
}

pub fn get_all_valid_formulas(expr: Expr, path: String) -> Vec<String> {
    fn _monitorable_check(formula: &String, sig_file_path: &String) -> bool {
        let tmp_file = format!("{}/tmp_formula.mfotl", PATH_TO_DELTA_DEBUG);
        let _ = fs::write(tmp_file.clone(), formula);

        // contains The analyzed formula is monitorable.
        let verimon_args = vec!["-sig", &*sig_file_path, "-formula", &*tmp_file, "-check"];
        let verdict = if let Ok(out) = Command::new(PATH_TO_VERIMON).args(&verimon_args).stdout(Stdio::piped()).stderr(Stdio::piped()).output() {
            let std_out = String::from_utf8_lossy(&out.stderr).to_string();
            std_out.contains("The analyzed formula is monitorable.")
        } else { false };

        let _ = fs::remove_file(tmp_file.clone());
        verdict
    }
    fn _collect_all_formulas(expr: Expr) -> Vec<Expr> {
        let mut res = vec![expr.clone()];
        match expr.clone() {
            Expr::Equals(_, _, _) | Expr::VarEquals(_, _, _) | Expr::FULL | Expr::EMPTY | Expr::Fact(_, _) => vec![expr],
            Expr::Not(lhs) => {
                res.append(&mut _collect_all_formulas(*lhs));
                res
            }
            Expr::TemporalConnectiveJoin(_, _, lhs, rhs) | Expr::Join(lhs, rhs) | Expr::UnionJoin(lhs, rhs)
            | Expr::Antijoin(lhs, rhs) => {
                res.append(&mut _collect_all_formulas(*lhs));
                res.append(&mut _collect_all_formulas(*rhs));
                res
            },
            Expr::Since(lhs, rhs, _) | Expr::Until(lhs, rhs, _)
            | Expr::NegSince(lhs, rhs, _) | Expr::NegUntil(lhs, rhs, _) => {
                res.append(&mut _collect_all_formulas(*lhs));
                res.append(&mut _collect_all_formulas(*rhs));
                res
            },

            Expr::Once(lhs, _) | Expr::Eventually(lhs, _)
            | Expr::Next(lhs, _) | Expr::Prev(lhs, _) => {
                res.append(&mut _collect_all_formulas(*lhs));
                res
            }

            Expr::MultiTemporal(_, _) | Expr::LetSimple(_, _, _, _) | Expr::LetPast(_, _, _, _) => {
                println!("No good strategy yet.");
                res
            }

            Expr::Project(_, lhs) | Expr::ExtendVar(_, _, lhs) | Expr::ExtendVal(_, _, lhs)
            | Expr::Filter(_, _, lhs, _) | Expr::NegFilter(_, _, lhs) => {
                res.append(&mut _collect_all_formulas(*lhs));
                res
            }
            Expr::Aggregation(_, _, _, _, f) => {
                res.append(&mut _collect_all_formulas(*f));
                res
            }
            _ => panic!("Expr::Error encountered or Aggregation")
        }
    }

    let subformula_string = _collect_all_formulas(expr).into_iter()
        .map(|expr| expr_to_formula_string(expr))
        .collect::<Vec<String>>();

    subformula_string.into_iter()
        .filter(|p| _monitorable_check(p, &path))
        .collect::<Vec<String>>()
}

#[allow(unused)]
pub fn modify_intervals(expr: Expr, t: TimeInterval) -> Expr {
    fn inner_modify_interval(expr: Expr, t: TimeInterval) -> Expr {
        match expr {
            Expr::VarEquals(_, _, _) | Expr::Equals(_, _, _) | Expr::FULL | Expr::EMPTY | Expr::Fact(_, _) => expr,
            Expr::Not(lhs) => Expr::Not(Box::new(inner_modify_interval(*lhs, t))),

            Expr::Join(lhs, rhs) => Expr::Join(Box::new(inner_modify_interval(*lhs, t)), Box::new(inner_modify_interval(*rhs, t))),
            Expr::UnionJoin(lhs, rhs) => Expr::UnionJoin(Box::new(inner_modify_interval(*lhs, t)), Box::new(inner_modify_interval(*rhs, t))),
            Expr::Antijoin(lhs, rhs) => Expr::Antijoin(Box::new(inner_modify_interval(*lhs, t)), Box::new(inner_modify_interval(*rhs, t))),


            Expr::Since(lhs, rhs, t) => {
                Expr::Since(Box::new(inner_modify_interval(*lhs, t)),Box::new(inner_modify_interval(*rhs, t)), t)
            }
            Expr::Until(lhs, rhs, t) => {
                Expr::Until(Box::new(inner_modify_interval(*lhs, t)), Box::new(inner_modify_interval(*rhs, t)), t)
            }
            Expr::NegSince(lhs, rhs, t) => {
                Expr::NegSince(Box::new(inner_modify_interval(*lhs, t)), Box::new(inner_modify_interval(*rhs, t)), t)
            }
            Expr::NegUntil(lhs, rhs, t) => {
                Expr::NegUntil(Box::new(inner_modify_interval(*lhs, t)), Box::new(inner_modify_interval(*rhs, t)), t)
            }
            Expr::Once(lhs, _) => {
                Expr::Once(Box::new(inner_modify_interval(*lhs, t)), t)
            }
            Expr::Eventually(lhs, _) => {
                Expr::Eventually(Box::new(inner_modify_interval(*lhs, t)), t)
            }
            Expr::Next(lhs, _) => {
                Expr::Next(Box::new(inner_modify_interval(*lhs, t)), t)
            }
            Expr::Prev(lhs, _) => {
                Expr::Prev(Box::new(inner_modify_interval(*lhs, t)), t)
            }

            Expr::LetSimple(x, y, lhs, rhs) => {
                Expr::LetSimple(x, y, Box::new(inner_modify_interval(*lhs, t)), Box::new(inner_modify_interval(*rhs, t)))
            }
            Expr::LetPast(x, y, lhs, rhs) => {
                Expr::LetPast(x, y, Box::new(inner_modify_interval(*lhs, t)), Box::new(inner_modify_interval(*rhs, t)))
            }

            Expr::Project(x,lhs) => Expr::Project(x,Box::new(inner_modify_interval(*lhs, t))),
            Expr::ExtendVar(x,y,lhs) => Expr::ExtendVar(x,y,Box::new(inner_modify_interval(*lhs, t))),
            Expr::ExtendVal(x,y,lhs) => Expr::ExtendVal(x,y,Box::new(inner_modify_interval(*lhs, t))),
            Expr::Filter(x,y,lhs,a) => Expr::Filter(x,y,Box::new(inner_modify_interval(*lhs, t)),a),
            Expr::NegFilter(x,y,lhs) => Expr::NegFilter(x,y,Box::new(inner_modify_interval(*lhs, t))),

            Expr::MultiTemporal(_, _) | Expr::TemporalConnectiveJoin(_, _, _, _) | Expr::Error(_) | _ => panic!("")
        }
    }
    inner_modify_interval(expr, t)
}

#[allow(unused)]
pub fn count_operators(expr: Expr) -> usize {
    fn _inner(expr: Expr) -> usize {
        match expr {
            Expr::Equals(_, _, _) | Expr::FULL | Expr::VarEquals(_, _, _)
            | Expr::EMPTY | Expr::Fact(_, _) => 1usize,
            Expr::Not(lhs) => _inner(*lhs),

            Expr::UnionJoin(lhs, rhs)
            | Expr::TemporalConnectiveJoin(_, _, lhs, rhs)
            | Expr::Since(lhs, rhs, _)
            | Expr::Until(lhs, rhs, _)
            | Expr::NegSince(lhs, rhs, _)
            | Expr::NegUntil(lhs, rhs, _)
            | Expr::Antijoin(lhs, rhs)
            | Expr::Join(lhs, rhs) => _inner(*lhs) + 1usize + _inner(*rhs),

            Expr::Once(lhs, _)
            | Expr::Eventually(lhs, _)
            | Expr::Next(lhs, _)
            | Expr::Prev(lhs, _) => _inner(*lhs) + 1usize,

            Expr::MultiTemporal(lhs, rhs) => lhs.len() + _inner(*rhs),

            Expr::LetSimple(_, _, lhs, rhs)
            | Expr::LetPast(_, _, lhs, rhs) => _inner(*lhs) + 1usize + _inner(*rhs),

            Expr::Project(_, lhs)
            | Expr::ExtendVar(_, _, lhs)
            | Expr::ExtendVal(_, _, lhs)
            | Expr::Filter(_, _, lhs, _)
            | Expr::NegFilter(_, _, lhs) => _inner(*lhs) + 1usize,

            _ => panic!("Error or Aggregation")
        }
    }
    _inner(expr)
}