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
    compute and retain minimal frontier*/

use std::cmp::max;
use std::collections::HashMap;
use std::iter::zip;
use std::ops::Range;
use timely::dataflow::channels::pact::Pipeline;
use timely::dataflow::Scope;
use crate::dataflow_constructor::dataflow_constructor::{MonitorStream, TimeStream};
use crate::operators::data_structures::observation_sequence::{ObservationSequence, TimeSeq};
use crate::operators::data_structures::overlap_free_sequences::future_eventually::overlap_free_sequence::{OverlapFreeSequencesFuture};
use crate::operators::data_structures::overlap_free_sequences::past_once::overlap_free_sequence::{OverlapFreeSequencesPast};
use crate::operators::merged_operators::shared_functions::init_temporal;
use crate::operators::merged_operators::shared_types::{MergedTemporalOperator, OperatorPipe, OperatorPipeline};
use crate::operators::operator_templates::future_operators_template::FutureOperatorTemplates;
use crate::operators::temporal_shared_functions::ranges_to_result;
use crate::timeunits::TimeInterval;
use crate::types::{get_last, MultiTemporal, OperatorOptions, TDataTime, TransmissionRange, Valuation};
use crate::types::TDataTime::TimePoint;

pub trait MultiTemporalOperator<G: Scope<Timestamp = TDataTime>> {
    fn multi_temporal_operator(
        self, visitor: &mut usize,
        time_stream: TimeStream<G>,
        attrs: &Vec<String>,
        interval: TimeInterval,
        operator: MergedTemporalOperator,
        intervals: Vec<TimeInterval>,
        operators: Vec<MergedTemporalOperator>,
        options: OperatorOptions
    ) -> (Vec<String>, MonitorStream<G>);
}

impl<G: Scope<Timestamp = TDataTime>> MultiTemporalOperator<G> for MonitorStream<G> {
    fn multi_temporal_operator(self, visitor: &mut usize, time_stream: TimeStream<G>, attrs: &Vec<String>, init_interval: TimeInterval, operator: MergedTemporalOperator, intervals: Vec<TimeInterval>, operators: Vec<MergedTemporalOperator>, options: OperatorOptions) -> (Vec<String>, MonitorStream<G>) {
        *visitor += 1;
        let mut obs_seq = ObservationSequence::init();

        let (mut top_level_state, interval, seq_constructor, relevant_range_fn, truncate_fn) = init_temporal(operator, init_interval);
        let mut top_level_results: HashMap<Valuation, Vec<TransmissionRange>> = HashMap::with_capacity(8);

        let mut sub_level_operators = zip(operators, intervals).into_iter()
            .map(|(op, interval)| { init_temporal(op, interval) }).collect::<Vec<_>>();

        let output = self.future_binary_frontier(&time_stream, Pipeline, Pipeline, "Merged Temporal Operator",move |capability, _| {
            let mut time_vec = Vec::new();
            let mut data_vec = Vec::new();

            // for now this operator is not appearing in let past
            let mut cap = Some(capability);
            let mut ts_stack = Vec::new();
            let mut highest_tp: usize = 0;

            move |time_input, data_input, output| {
                time_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        highest_tp = max(highest_tp, tp);
                        data.swap(&mut time_vec);
                        let ts = time_vec.pop().unwrap();
                        ts_stack.push((ts, tp));
                        obs_seq.insert(tp, ts);

                        if let Some(relevant_range) = relevant_range_fn(ts, interval.clone(), &mut obs_seq, tp) {
                            top_level_state.iter_mut().for_each(|(tup, beta_sats)| {
                                let vals = beta_sats.wrapper_update(&mut obs_seq, relevant_range.clone());
                                if !vals.is_empty() { ranges_to_result(tup.clone(), vals, &mut top_level_results);}
                            });
                        }
                    }
                });

                data_input.for_each(|time, data| {
                    if let TimePoint(tp) = time.time().clone() {
                        data.swap(&mut data_vec);
                        for transmission_data in data_vec.drain(..) {

                            for (tuple, sats) in transmission_data {
                                if !top_level_state.contains_key(&tuple) {
                                    top_level_state.insert(tuple.clone(), seq_constructor(interval));
                                }

                                let beta_sats = top_level_state.get_mut(&tuple).unwrap();
                                beta_sats.wrapper_set_max_tp(get_last(&sats));
                                let vals = truncate_fn(sats, interval, &mut obs_seq).iter().flat_map(|tp| {
                                    beta_sats.wrapper_insert(*tp, &mut obs_seq)
                                }).collect::<Vec<Range<usize>>>();

                                // add vals to
                                if !vals.is_empty() { ranges_to_result(tuple.clone(), vals, &mut top_level_results);}
                            }
                        }
                    }
                });

                let mut result = process_pipeline(&mut sub_level_operators, ts_stack.clone(), top_level_results.clone(), &mut obs_seq, highest_tp);
                if !result.is_empty() {
                    let lowest_tp = result.iter().map(|(_, vec)| vec[0].start()).min().unwrap();
                    let send_result = result.drain().map(|(tup, data)| (tup, data)).collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                    if let Some(capas) = cap.as_mut() {
                        output.session(&capas.delayed(&TimePoint(lowest_tp))).give(send_result);
                    }
                }

            }
        });

        (attrs.clone(), output)
    }
}

// Creator function

// unify all operators, once infinite beta insert still different
// define the truncation function
// define capability mechanism

fn process_pipeline(operator_pipeline: &mut OperatorPipeline, ts_stack: Vec<(usize, usize)>,
                    top_level_result: HashMap<Valuation, Vec<TransmissionRange>>,
                    obs_seq: &mut ObservationSequence, highest_tp: usize) -> HashMap<Valuation, Vec<TransmissionRange>> {
    let mut input = top_level_result;
    for pipe in operator_pipeline.iter_mut() {
        input = process_pipe(input.clone(), pipe, obs_seq, ts_stack.clone(), highest_tp);
    }
    input
}

fn process_pipe(transmission_data: HashMap<Valuation, Vec<TransmissionRange>>, op: &mut OperatorPipe, obs_seq: &mut ObservationSequence, ts_stack: Vec<(usize, usize)>, highest_tp: usize) -> HashMap<Valuation, Vec<TransmissionRange>> {
    let mut results = HashMap::new();
    let (state, interval, seq_constructor, relevant_range_fn, truncate_fn) = op;

    // add ts
    for (tp, ts) in ts_stack {
        if let Some(relevant_range) = relevant_range_fn(ts, interval.clone(), obs_seq, tp) {
            state.iter_mut().for_each(|(tup, beta_sats)| {
                let vals = beta_sats.wrapper_update(obs_seq, relevant_range.clone());
                if !vals.is_empty() { ranges_to_result(tup.clone(), vals, &mut results);}
            });
        }
    }

    // beta first
    for (tuple, sats) in transmission_data {
        if !state.contains_key(&tuple) {
            state.insert(tuple.clone(), seq_constructor(*interval));
        }

        let beta_sats = state.get_mut(&tuple).unwrap();
        beta_sats.wrapper_set_max_tp(get_last(&sats));
        let vals = truncate_fn(sats, *interval, obs_seq).iter().flat_map(|tp| {
            beta_sats.wrapper_insert(*tp, obs_seq)
        }).collect::<Vec<Range<usize>>>();

        // add vals to
        if !vals.is_empty() { ranges_to_result(tuple.clone(), vals, &mut results);}
    }

    results
}