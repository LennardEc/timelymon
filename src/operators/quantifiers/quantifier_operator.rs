use crate::constants::calculate_hash;
use crate::dataflow_constructor::dataflow_constructor::{MonitorReturn, MonitorStream};
use crate::operators::non_temporal_shared_functions::get_wanted_indices;
use crate::operators::quantifiers::dedup_sequence::DedupSequence;
use crate::operators::relational::rel_due::{RelCut, RelDue};
use crate::operators::relational::relational_operators::ends_sooner;
use crate::parser::formula_syntax_tree::Constant;
use crate::types::{FrontierScalar, TDataTime, TransmissionType, Valuation};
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

        let stream = self.unary_frontier(exchange, "Projection", move |_capability, _info| {
            let mut stash: HashMap<Valuation, DedupSequence> = HashMap::default();
            // Clean-up at due points (see rel_due): every key is filed under the
            // end of its earliest recorded interval and visited only once the cut,
            // the last time point below the input frontier, has reached it. Time
            // points at or below the cut can never re-arrive, so a visit forgets
            // only intervals no later input can overlap, and no pass walks all keys.
            //
            // The cut ends the settled PREFIX, below the frontier's floor: under
            // the interval order a frontier of `{[4, 6], open(10)}` has settled
            // 7..=9 while 4..=6 are live, and forgetting the history of a live
            // time point would let its duplicates through (MFOTL verdicts are a
            // set per time point, with no downstream dedup). No notifications,
            // so no capability per input batch (see TpNotifier for what those
            // cost under the interval order): the projection emits within the
            // activation, under the incoming message's time.
            let mut cut_of = RelCut::new();
            let mut due = RelDue::new();
            move |(input, frontier), output| {
                input.for_each(|time, data| {
                    for transmission_type in data.iter() {
                        let new_valuation = get_wanted_values(&transmission_type.0, &indices);

                        // Clone-free hit path: the key is only cloned when a
                        // NEW dedup sequence is stored and filed (once per
                        // distinct key); on hits and on emission it moves.
                        let raw_out = match stash.get_mut(&new_valuation) {
                            Some(seqs) => {
                                let before = seqs.first_end();
                                let raw_out = seqs.dedup(transmission_type.1.clone());
                                let after = seqs.first_end();
                                if ends_sooner(before, after) {
                                    due.touch(&new_valuation, after);
                                }
                                raw_out
                            }
                            None => {
                                let mut seqs = DedupSequence::new();
                                let raw_out = seqs.dedup(transmission_type.1.clone());
                                due.file(new_valuation.clone(), seqs.first_end());
                                stash.insert(new_valuation.clone(), seqs);
                                raw_out
                            }
                        };
                        if !raw_out.is_empty() {
                            let mut outputs = vec![(new_valuation, raw_out)];
                            output.session(&time).give_container(&mut outputs);
                        }
                    }

                    cut_of.register_time(time.time().clone());
                });

                if let Some(cut) = cut_of.advance(vec![frontier.frontier().scalar()]) {
                    due.clean(cut, &mut stash, |seqs| {
                        let before = seqs.len();
                        // An empty record holds nothing to dedup against.
                        let verdict = if before == 0 {
                            CleanUp::CleanUp
                        } else {
                            seqs.clean_up(cut + 1)
                        };
                        (verdict, seqs.len() < before, seqs.first_end())
                    });
                }
            }
        });
        (new_attrs, stream)
    }
}

fn get_wanted_values(tuple: &[Constant], indices: &[usize]) -> Vec<Constant> {
    indices.iter().map(|&i| tuple[i].clone()).collect()
}
