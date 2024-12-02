use std::collections::{HashMap, HashSet};
use timely::dataflow::{Scope, Stream};
use timely::dataflow::channels::pact::Pipeline;
use timely::dataflow::operators::{FrontierNotificator, Operator};
use crate::dataflow_constructor::dataflow_constructor::MonitorStream;
use crate::types::{TDataTime, Valuation};
use crate::types::TDataTime::TimePoint;

pub trait Sink<G: Scope<Timestamp = TDataTime>> {
    fn sink(&self, options: OperatorOptions) -> Stream<G, Valuation>;
}

impl<G: Scope<Timestamp = TDataTime>> Sink<G> for Stream<G, Valuation> {
    fn sink(&self, options: OperatorOptions) -> MonitorStream<G> {

        let out = self.unary_frontier(Pipeline, "Sink", |default_cap, _info| {
            let mut notifier = FrontierNotificator::new();

            move |input, output| {
                input.for_each(|time, datas| {
                    if let TimePoint(tp) = time.time() {

                    } else {
                        output.session(&time).give(vec![]);
                    }
                });

                notifier.for_each(&[input.frontier()], |time, _inf| {
                    if let TimePoint(tp) = time.time() {

                    }
                });
            }
        });

        out
    }
}
