use crate::parser::formula_syntax_tree::Constant;
use dyn_clone::{clone_trait_object, DynClone};
use std::any::Any;

pub trait AggregationLogic: DynClone + Any {
    fn init(cst: Constant) -> Box<dyn AggregationLogic>
    where
        Self: Sized + 'static,
    {
        Box::new(Self::lift(cst))
    }

    fn lift(cst: Constant) -> Self
    where
        Self: Sized;

    fn extract(&mut self) -> Constant;

    fn add_cst(&mut self, cst: Constant);

    fn eq_dyn(&self, other: &dyn AggregationLogic) -> bool;

    fn as_any(&self) -> &dyn Any;
}

impl PartialEq for dyn AggregationLogic {
    fn eq(&self, other: &Self) -> bool {
        self.eq_dyn(other)
    }
}

clone_trait_object!(AggregationLogic);
