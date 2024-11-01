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
            let mut vector = Vec::new();
            let mut vector1 = Vec::new();

            move |input1, input2, output| {
                input1.for_each(|time, data| {
                    if let TDataTime::TimePoint(_) = time.time() {
                        data.swap(&mut vector);
                        stash.push_back((time.retain(), vector.clone()));
                    } else {
                        output.session(&time.delayed(&time)).give(0);
                    }
                });

                input2.for_each(|_time, data| {
                    data.swap(&mut vector1);
                    if !vector1.is_empty() {
                        send_data = true;
                        vector1.clear();
                    }
                });

                if send_data {
                    if !stash.is_empty() {
                        if let Some((t, d)) = stash.pop_front() {
                            output.session(&t).give_iterator(d.into_iter());
                        }
                        send_data = false;
                    }
                }
            }
        });
        out
    }
}