use std::collections::VecDeque;
use timely::dataflow::Scope;
use timely::dataflow::channels::pact::Pipeline;
use timely::dataflow::operators::Operator;
use crate::dataflow_constructor::dataflow_constructor::{MonitorStream, TimeStream};
use crate::types::TDataTime;

pub trait TimeBuffers<G: Scope<Timestamp = TDataTime>> {
    fn time_buffer(&self, cycle: &MonitorStream<G>) -> TimeStream<G>;
}

impl<G: Scope<Timestamp = TDataTime>> TimeBuffers<G> for TimeStream<G> {
    fn time_buffer(&self, cycle: &MonitorStream<G>) -> TimeStream<G> {
        let mut stash = VecDeque::new();
        let mut send_data = true;

        let out = self.binary_frontier(&cycle, Pipeline, Pipeline, "Time Buffer", move |_, _info| {
            move |input1, input2, output| {
                input1.for_each(|time, data| {
                    if let TDataTime::TimePoint(_) = time.time() {
                        stash.push_back((time.retain(), data.clone()));
                    }
                });

                input2.for_each(|_time, data| {
                    if !data.is_empty() {
                        send_data = true;
                        data.clear();
                    }
                });

                if send_data {
                    if !stash.is_empty() {
                        if let Some((t, d)) = stash.pop_front() {
                            output.session(&t).give_container(&mut d.clone());
                        }
                        send_data = false;
                    }
                }
            }
        });
        out
    }
}