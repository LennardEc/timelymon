/* given a sequence of binary temporal operators {once,eventually,next,previous}
 state:
          entry operator: the first operator in the sequence
              ingesting the data from buffer
          entry operator interval:

          assoc_interval: Vector with intervals
          children: the compuational logic of all following operators stored as a vector
               a vector of HashMap<Key, OverlapFreeblablablas>
          pruners: a list of pruner functions, that describe how a sequence could be cut
          obs_seq: global obs_seq
          output: the results of the last operator pushed into the output

Logic
    on new input, insert into top level operator, pipe output into the next and so on
    compute and retain minimal frontier

 */

use std::collections::HashMap;
use std::iter::zip;
use std::ops::Range;
use timely::dataflow::channels::pact::Pipeline;
use timely::dataflow::operators::Operator;
use timely::dataflow::Scope;
use crate::dataflow_constructor::dataflow_constructor::{MonitorStream, TimeStream};
use crate::operators::data_structures::observation_sequence::{ObservationSequence, TimeMode, TimeSeq};
use crate::operators::data_structures::overlap_free_sequences::future_eventually::overlap_free_sequence::{init_overlap_free_future_eventually, init_overlap_free_future_next, OverlapFreeSequencesFuture};
use crate::operators::data_structures::overlap_free_sequences::past_once::overlap_free_sequence::{init_overlap_free_past_once, init_overlap_free_past_prev, OverlapFreeSequencesPast};
use crate::operators::future_temporal::future_shared_functionalities::{eventually_relevant_range_0_b_special, eventually_relevant_range_a_b_special};
use crate::operators::merged_operators::shared_types::{MergedTemporalOperator, MergedTemporalOperatorFuture, MergedTemporalOperatorPast, RelevantRangeFunction, TemporalWrapper};
use crate::operators::merged_operators::shared_types::TemporalWrapper::{FutureOperator, PastOperator};
use crate::operators::operator_templates::future_operators_template::FutureOperatorTemplates;
use crate::operators::past_temporal::past_shared_functionalities::{once_relevant_range_0_b_special, once_relevant_range_a_b_special};
use crate::timeunits::TimeInterval;
use crate::TS;
use crate::types::{OperatorOptions, TDataTime};
use crate::types::TDataTime::TimePoint;

enum X {
    Past(Box<dyn OverlapFreeSequencesPast>),
    Future(Box<dyn OverlapFreeSequencesFuture>),
}

/*fn main() {
    let x = init_overlap_free_past_once(TimeInterval::new(TS::FINITE(0), TS::INFINITY));
    let y = init_overlap_free_past_prev();
    let a = init_overlap_free_future_eventually(TimeInterval::new(TS::FINITE(0), TS::INFINITY));
    let b = init_overlap_free_future_next();
    let y = vec![Past(y), Future(a), Future(b)];

    { // timely dataflow closure
        // for non empty output call [insert, update] else [update]
        for v in vec![] {
            // 1. update obs_seq
            // 2. tmp_res = call update on top_level
            // 3. start loop i in 0..len
              //    if tmp_res non empty
              //    then trim tmp_res
              //        -> tmp_res = children[i].insert(tmp_res)
              //    anyways children[i].update
        }

        for v in vec![] {
            // 1. update obs_seq
            // 2. tmp_res = call update on top_level
            // 3. start loop i in 0..len
            //    if tmp_res != empty
            //    then trim tmp_res
            //          -> tmp_res = children[i].insert(tmp_res)
        }
    }

}*/


pub trait MultiTemporalOperator<G: Scope<Timestamp = TDataTime>> {
    fn multi_temporal_operator(
        self, visitor: &mut usize,
        time_stream: TimeStream<G>,
        lhs_attrs: &Vec<String>,
        rhs_attrs: &Vec<String>,
        interval: TimeInterval,
        operator: MergedTemporalOperator,
        intervals: Vec<TimeInterval>,
        operators: Vec<MergedTemporalOperator>,
        options: OperatorOptions
    ) -> (Vec<String>, MonitorStream<G>);
}

impl<G: Scope<Timestamp = TDataTime>> MultiTemporalOperator<G> for MonitorStream<G> {
    fn multi_temporal_operator(self, visitor: &mut usize, time_stream: TimeStream<G>, lhs_attrs: &Vec<String>, rhs_attrs: &Vec<String>, interval: TimeInterval, operator: MergedTemporalOperator, intervals: Vec<TimeInterval>, operators: Vec<MergedTemporalOperator>, options: OperatorOptions) -> (Vec<String>, MonitorStream<G>) {
        let mut obs_seq = ObservationSequence::init();

        let mut top_level_operator = init_temporal_wrapper(operator, interval);
        let top_level_relevant_range = init_relevant_range_function(operator, interval);

        let mut sub_level_operators = zip(operators, intervals).into_iter()
            .map(|(op, interval)| {
                init_temporal_wrapper(op, interval)
            }).collect::<Vec<TemporalWrapper>>();

        let output = self.future_binary_frontier(&time_stream, Pipeline, Pipeline, "Merged Temporal Operator",move |capability, _| {
            let mut time_vec = Vec::new();
            let mut data_vec = Vec::new();

            move |time_input, data_input, output| {
                time_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        data.swap(&mut time_vec);
                        let ts = time_vec.pop().unwrap();
                        obs_seq.insert(tp, ts);

                        // compute relevant range
                        if let Some(relevant_range) = top_level_relevant_range(ts, interval, &mut obs_seq, tp) {

                        }

                    }
                });

                data_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        data.swap(&mut data_vec);
                        for transmission_data in data_vec.drain(..) {
                            output.session(&time.delayed(&TimePoint(tp))).give(transmission_data)
                        }
                    }
                });
            }
        });

        (vec![], output)
    }
}

pub fn init_temporal_wrapper(operator: MergedTemporalOperator, interval: TimeInterval) -> TemporalWrapper {
    match operator {
        MergedTemporalOperator::Eventually => FutureOperator(HashMap::new(), interval, MergedTemporalOperatorFuture::Eventually, init_relevant_range_function(operator, interval)),
        MergedTemporalOperator::Next => FutureOperator(HashMap::new(), interval, MergedTemporalOperatorFuture::Next, init_relevant_range_function(operator, interval)),
        MergedTemporalOperator::Once => PastOperator(HashMap::new(), interval, MergedTemporalOperatorPast::Once, init_relevant_range_function(operator, interval)),
        MergedTemporalOperator::Prev => PastOperator(HashMap::new(), interval, MergedTemporalOperatorPast::Prev, init_relevant_range_function(operator, interval))
    }
}

pub fn init_relevant_range_function(operator: MergedTemporalOperator, interval: TimeInterval) -> RelevantRangeFunction {
    match operator {
        MergedTemporalOperator::Eventually => if interval.get_raw_start() == 0 { eventually_relevant_range_0_b_special } else { eventually_relevant_range_a_b_special },
        MergedTemporalOperator::Once => if interval.get_raw_start() == 0 { once_relevant_range_0_b_special } else { once_relevant_range_a_b_special },
        MergedTemporalOperator::Next | MergedTemporalOperator::Prev => |_,_,_,tp| { Some((if tp > 0 { tp-1 } else { 0 })..tp+1) }
    }
}