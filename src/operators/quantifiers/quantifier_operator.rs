use crate::constants::calculate_hash;
use crate::dataflow_constructor::dataflow_constructor::{MonitorReturn, MonitorStream};
use crate::operators::non_temporal_shared_functions::get_wanted_indices;
use crate::operators::quantifiers::dedup_sequence::DedupSequence;
use crate::parser::formula_syntax_tree::Constant;
use crate::types::{TDataTime, TransmissionType, Valuation};
use std::collections::hash_map::Entry;
use std::collections::HashMap;
use timely::dataflow::channels::pact::Exchange;
use timely::dataflow::operators::Operator;
use timely::progress::Timestamp;
use crate::operators::data_structures::types::CleanUp;

pub trait QuantifierOperators<'scope, T: Timestamp> {
    /// Project tuples by removing attributes listed in `unwanted_vars`.
    ///
    /// Inputs:
    /// - `attrs`: full attribute list for the tuples in the stream.
    /// - `unwanted_vars`: attributes to remove from each tuple.
    ///
    /// Returns a pair of (new attribute list, transformed stream).
    fn projection(self, attrs: &[String], unwanted_vars: &[String]) -> MonitorReturn<'scope, T>;
}

impl<'scope> QuantifierOperators<'scope, TDataTime> for MonitorStream<'scope, TDataTime> {
    fn projection(
        self,
        attrs: &[String],
        unwanted_vars: &[String],
    ) -> MonitorReturn<'scope, TDataTime> {
        let (indices, new_attrs) = get_wanted_indices(attrs, unwanted_vars);
        let value = indices.clone();
        let exchange = Exchange::new(move |event: &TransmissionType| {
            calculate_hash(&get_wanted_values(&event.0, &value))
        });

        let mut stash: HashMap<Valuation, DedupSequence> = HashMap::new();
        let stream = self.unary_notify(
            exchange,
            "Projection",
            None,
            move |input, output, notificator| {
                input.for_each(|time, data| {
                    for transmission_type in data.iter() {
                        let new_valuation = get_wanted_values(&transmission_type.0, &indices);

                        match stash.entry(new_valuation.clone()) {
                            Entry::Occupied(mut entry) => {
                                let seqs = entry.get_mut();
                                let raw_out = seqs.dedup(transmission_type.1.clone());
                                if !raw_out.is_empty() {
                                    let mut outputs = vec![(new_valuation.clone(), raw_out)];
                                    output.session(&time).give_container(&mut outputs);
                                }
                            }
                            Entry::Vacant(entry) => {
                                let mut seqs = DedupSequence::new();
                                let raw_out = seqs.dedup(transmission_type.1.clone());
                                if !raw_out.is_empty() {
                                    let mut outputs = vec![(new_valuation.clone(), raw_out)];
                                    output.session(&time).give_container(&mut outputs);
                                }
                                entry.insert(seqs);
                            }
                        }
                    }

                    notificator.notify_at(time.delayed(&time, output.output_index()));
                });

                notificator.for_each(|time, _, _| {
                    stash.retain(|_, seq| { seq.clean_up(time.time().unwrap()) != CleanUp::Keep });
                });
            },
        );
        (new_attrs, stream)
    }
}

fn get_wanted_values(tuple: &[Constant], indices: &[usize]) -> Vec<Constant> {
    indices.iter().map(|&i| tuple[i].clone()).collect()
}
