use crate::constants::calculate_hash;
use crate::dataflow_constructor::dataflow_constructor::{MonitorReturn, MonitorStream};
use crate::operators::non_temporal_shared_functions::get_wanted_indices;
use crate::operators::quantifiers::dedup_sequence::DedupSequence;
use crate::parser::formula_syntax_tree::Constant;
use crate::types::{TDataTime, TransmissionType, Valuation};
use crate::building_blocks::fast_hash::FastMap as HashMap;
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

        let mut stash: HashMap<Valuation, DedupSequence> = HashMap::default();
        let mut notifications_since_sweep: usize = 0;
        let stream = self.unary_notify(
            exchange,
            "Projection",
            None,
            move |input, output, notificator| {
                input.for_each(|time, data| {
                    for transmission_type in data.iter() {
                        let new_valuation = get_wanted_values(&transmission_type.0, &indices);

                        // Clone-free hit path: the key is only cloned when a
                        // NEW dedup sequence is stored (once per distinct
                        // key); on hits and on emission it moves.
                        let raw_out = match stash.get_mut(&new_valuation) {
                            Some(seqs) => seqs.dedup(transmission_type.1.clone()),
                            None => {
                                let mut seqs = DedupSequence::new();
                                let raw_out = seqs.dedup(transmission_type.1.clone());
                                stash.insert(new_valuation.clone(), seqs);
                                raw_out
                            }
                        };
                        if !raw_out.is_empty() {
                            let mut outputs = vec![(new_valuation, raw_out)];
                            output.session(&time).give_container(&mut outputs);
                        }
                    }

                    notificator.notify_at(time.delayed(&time, output.output_index()));
                });

                notificator.for_each(|time, _, _| {
                    // The sweep is pure GC: tps below the frontier can never
                    // re-arrive, so retained history only re-suppresses
                    // duplicates. Sweeping every notified time is O(#keys)
                    // per tp (quadratic on high-cardinality keys); amortize
                    // so total sweep cost stays linear in notifications.
                    notifications_since_sweep += 1;
                    if notifications_since_sweep * 4 >= stash.len().max(256) {
                        stash.retain(|_, seq| { seq.clean_up(time.time().unwrap()) == CleanUp::Keep });
                        notifications_since_sweep = 0;
                    }
                });
            },
        );
        (new_attrs, stream)
    }
}

fn get_wanted_values(tuple: &[Constant], indices: &[usize]) -> Vec<Constant> {
    indices.iter().map(|&i| tuple[i].clone()).collect()
}
