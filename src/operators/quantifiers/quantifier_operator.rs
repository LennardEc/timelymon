use crate::core::projection::{OutOfRange, Projection};
use crate::dataflow_constructor::dataflow_constructor::{MonitorReturn, MonitorStream};
use crate::operators::non_temporal_shared_functions::get_wanted_indices;
use crate::operators::quantifiers::dedup_store::{DedupStore, DueRecords};
use crate::progress::settled::SettledView;
use crate::types::{TDataTime, TransmissionType};
use timely::dataflow::channels::pact::Exchange;
use timely::dataflow::operators::Operator;
use timely::progress::Timestamp;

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
        // The kept columns, in order. A tuple goes to the worker the hash of
        // its kept columns picks, so equal projections meet in one store.
        let kept = Projection::new(indices, attrs.len(), OutOfRange::Panic);
        let route = kept.clone();
        let exchange = Exchange::new(move |event: &TransmissionType| route.hash(&event.0));

        let stream = self.unary_frontier(exchange, "Projection", move |_capability, _info| {
            // No notifications, so no capability per input batch (see
            // TpNotifier for what those cost under the interval order): the
            // projection emits within the activation, under the incoming
            // message's time, and cleans its store at due windows.
            let mut store = ProjectionStore::new();
            let mut data = SettledView::new();
            move |(input, frontier), output| {
                input.for_each(|time, data| {
                    for transmission_type in data.iter() {
                        let new_valuation = kept.gather(&transmission_type.0);
                        let raw_out = store.dedup(&new_valuation, transmission_type.1.clone());
                        if !raw_out.is_empty() {
                            let mut outputs = vec![(new_valuation, raw_out)];
                            output.session(&time).give_container(&mut outputs);
                        }
                    }

                    store.register_time(time.time());
                });

                data.reread([frontier.frontier()]);
                store.clean(&data);
            }
        });
        (new_attrs, stream)
    }
}

/// The projection's dedup store: per projected value, the time points it was
/// emitted at, forgotten at due windows (`DueRecords`).
pub(crate) type ProjectionStore = DedupStore<DueRecords>;
