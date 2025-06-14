pub mod support;
pub mod filter;
pub mod non_temporal_shared_functions;
pub mod relational;
pub mod quantifiers;
pub mod temporal_shared_functions;
pub mod past_temporal;
pub(crate) mod data_structures;
pub mod future_temporal;
pub mod source;
pub mod let_stream;

pub mod merged_operators;
mod test_infrastructure;
pub mod operator_templates;
pub mod aggregation;