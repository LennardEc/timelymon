use crate::constants::calculate_hash;
use crate::dataflow_constructor::dataflow_constructor::{MonitorReturn, MonitorStream};
use crate::operators::non_temporal_shared_functions::get_wanted_indices;
use crate::operators::quantifiers::dedup_sequence::DedupSequence;
use crate::parser::formula_syntax_tree::Constant;
use crate::types::{FrontierScalar, TDataTime, TransmissionType, Valuation};
use crate::building_blocks::fast_hash::FastMap as HashMap;
use crate::building_blocks::progress_data_structures::tp_notifier::TpNotifier;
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
            let mut notifications_since_sweep: usize = 0;
            // Time points that trigger the amortized sweep once the input
            // frontier no longer holds them. No capability per request (see
            // TpNotifier): the projection emits within the activation, under the
            // incoming message's time. With timely's notificator every input
            // batch held a capability until its time point settled; without
            // claims the frontier never moves, so those piled up, one per time
            // point, and once the open tail went at the end of input the held
            // time points, pairwise incomparable, became every downstream
            // frontier and the drain never finished.
            let mut notifier = TpNotifier::default();
            move |(input, input_frontier), output| {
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

                    if let Some((tp, _)) = time.time().bounds() {
                        notifier.notify_at(tp);
                    }
                });

                // The sweep cut is the settled PREFIX, not the notified time. A
                // notification at `tp` says only that `tp` is settled: under the
                // interval order distinct time-points are incomparable, so a
                // frontier of `{TimePoint(3), TimePoint(7)}` delivers 5 while 3 is
                // still live. Sweeping to 5 would drop the dedup history for 3 and
                // let its duplicates through, and duplicate verdicts are wrong
                // (MFOTL verdicts are a set per time-point, with no downstream
                // dedup). Everything strictly below the frontier floor is settled.
                let sweep_cut = input_frontier.frontier().floor_tp().and_then(|f| f.checked_sub(1));
                // Every settled time point, as the notificator delivered them:
                // above a live island too, not only the prefix. The cut stays the
                // settled prefix either way.
                notifier.for_each_settled(&[input_frontier], |tp| {
                    // Sweeping every notified time is O(#keys) per tp (quadratic on
                    // high-cardinality keys); amortize so total sweep cost stays
                    // linear in notifications.
                    notifications_since_sweep += 1;
                    if notifications_since_sweep * 4 >= stash.len().max(256) {
                        let cut = match sweep_cut {
                            Some(c) => c.min(tp),
                            // drained input: everything observed is settled
                            None => tp,
                        };
                        stash.retain(|_, seq| { seq.clean_up(cut) == CleanUp::Keep });
                        notifications_since_sweep = 0;
                    }
                });
            }
        });
        (new_attrs, stream)
    }
}

fn get_wanted_values(tuple: &[Constant], indices: &[usize]) -> Vec<Constant> {
    indices.iter().map(|&i| tuple[i].clone()).collect()
}
