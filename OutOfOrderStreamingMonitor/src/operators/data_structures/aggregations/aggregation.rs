use crate::types::{Valuation};
use crate::parser::formula_syntax_tree::{Constant};
use dyn_clone::{clone_trait_object, DynClone};


pub trait AggregationLogic : DynClone {
    fn init(rec: &Valuation, term_index: usize) -> Box<dyn AggregationLogic> where Self: Sized + 'static {
        Box::new(Self::lift(rec, term_index))
    }

    fn lift(rec: &Valuation, term_index: usize) -> Self where Self: Sized;

    fn extract(&mut self) -> Constant;

    fn add(&mut self, rec: &Valuation, term_index: usize);

    fn add_cst(&mut self, cst: Constant);
}

clone_trait_object!(AggregationLogic);