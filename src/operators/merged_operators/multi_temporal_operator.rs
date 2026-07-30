use crate::dataflow_constructor::dataflow_constructor::{MonitorStream, TimeStream};
use crate::operators::data_structures::observation_sequence::{ObservationSequence, TimeSeq};
use crate::operators::merged_operators::shared_functions::init_temporal;
use crate::operators::merged_operators::shared_types::{
    MergedTemporalOperator, OperatorPipe, OperatorPipeline,
};
use crate::operators::operator_templates::future_operators_template::FutureOperatorTemplates;
use crate::operators::temporal_shared_functions::ranges_to_result;
use crate::timeunits::TimeInterval;
use crate::types::TDataTime::{TimePoint, Top};
use crate::types::{get_last_elem, OperatorOptions, TDataTime, TransmissionRange, Valuation};
use std::cmp::max;
use crate::building_blocks::fast_hash::FastMap as HashMap;
use std::iter::zip;
use std::ops::Range;
use timely::dataflow::channels::pact::Pipeline;
use timely::progress::{Antichain, Timestamp};

#[allow(unused)]
pub trait MultiTemporalOperator<'scope, T: Timestamp> {
    fn multi_temporal_operator(
        self,
        time_stream: TimeStream<'scope, T>,
        attrs: &Vec<String>,
        interval: TimeInterval,
        operator: MergedTemporalOperator,
        intervals: Vec<TimeInterval>,
        operators: Vec<MergedTemporalOperator>,
        options: OperatorOptions,
    ) -> (Vec<String>, MonitorStream<'scope, T>);
}

impl<'scope> MultiTemporalOperator<'scope, TDataTime> for MonitorStream<'scope, TDataTime> {
    fn multi_temporal_operator(
        self,
        time_stream: TimeStream<'scope, TDataTime>,
        attrs: &Vec<String>,
        init_interval: TimeInterval,
        operator: MergedTemporalOperator,
        intervals: Vec<TimeInterval>,
        operators: Vec<MergedTemporalOperator>,
        _options: OperatorOptions,
    ) -> (Vec<String>, MonitorStream<'scope, TDataTime>) {
        println!("Multi temporal");
        // todo use different data structure or store references, such that the vector is not reallocating the whole time
        let mut obs_seq = ObservationSequence::init();

        let (mut top_level_state, interval, seq_constructor, relevant_range_fn, truncate_fn) =
            init_temporal(operator, init_interval);
        let mut top_level_results: HashMap<Valuation, Vec<TransmissionRange>> =
            HashMap::with_capacity_and_hasher(8, Default::default());

        let mut sub_level_operators = zip(operators, intervals)
            .into_iter()
            .map(|(op, interval)| init_temporal(op, interval))
            .collect::<Vec<_>>();

        let top_chain = Antichain::from_elem(Top);

        let output = self.future_binary_frontier(
            time_stream,
            Pipeline,
            Pipeline,
            "Merged Temporal Operator",
            move |capability, _| {
                // for now this operator is not appearing in let past
                let mut cap = Some(capability);
                let mut ts_stack = Vec::new();
                let mut highest_tp: usize = 0;

                let mut c = 0usize;
                let mut c1 = 0usize;

                move |(time_input, time_frontier), (data_input, _data_frontier), output| {
                    time_input.for_each_time(|time, data| {
                        if let Some((tp, _)) = time.time().bounds() {
                            highest_tp = max(highest_tp, tp);
                            let ts = data.flat_map(|d| d.drain(..)).next().unwrap();
                            ts_stack.push((ts, tp));
                            obs_seq.insert(tp, ts);

                            if let Some(relevant_range) =
                                relevant_range_fn(ts, interval.clone(), &mut obs_seq, tp)
                            {
                                top_level_state.iter_mut().for_each(|(tup, beta_sats)| {
                                    let vals = beta_sats
                                        .wrapper_update(&mut obs_seq, relevant_range.clone());
                                    ranges_to_result(tup.clone(), vals, &mut top_level_results);
                                });
                            }
                        }
                    });

                    data_input.for_each_time(|time, data| {
                        if let Some((_tp, _)) = time.time().bounds() {
                            for (tuple, sats) in data.flat_map(|d| d.drain(..)) {
                                if !top_level_state.contains_key(&tuple) {
                                    top_level_state
                                        .insert(tuple.clone(), seq_constructor(interval));
                                }

                                let beta_sats = top_level_state.get_mut(&tuple).unwrap();
                                beta_sats.wrapper_set_max_tp(max(highest_tp, get_last_elem(&sats)));
                                let vals = truncate_fn(sats, interval, &mut obs_seq)
                                    .iter()
                                    .flat_map(|tp| beta_sats.wrapper_insert(*tp, &mut obs_seq))
                                    .collect::<Vec<Range<usize>>>();

                                ranges_to_result(tuple.clone(), vals, &mut top_level_results);
                            }
                        }
                    });

                    c1 += if ts_stack.is_empty() && top_level_results.is_empty() {
                        1
                    } else {
                        0
                    };
                    // there needs to be a case handling the top_level is empty
                    let mut result = process_pipeline(
                        &mut sub_level_operators,
                        ts_stack.clone(),
                        top_level_results.clone(),
                        &mut obs_seq,
                        highest_tp,
                    );
                    c += 1usize;
                    if !result.is_empty() {
                        let lowest_tp = result.iter().map(|(_, vec)| vec[0].start()).min().unwrap();
                        let mut send_result = result
                            .drain()
                            .map(|(tup, data)| (tup, data))
                            .collect::<Vec<(Valuation, Vec<TransmissionRange>)>>();
                        if let Some(capas) = cap.as_mut() {
                            output
                                .session(&capas.delayed(&TimePoint(lowest_tp)))
                                .give_container(&mut send_result);
                        }
                    }

                    if [&time_frontier]
                        .iter()
                        .all(|f| !f.less_equal(&Top) || f.frontier() == top_chain.borrow())
                    {
                        println!("Pipeline calls {:?}", c);
                        println!("Empty calls {:?}", c1);
                        cap = None;
                    }
                }
            },
        );

        (attrs.clone(), output)
    }
}

// Creator function

// unify all operators, once infinite beta insert still different
// define the truncation function
// define capability mechanism

fn process_pipeline(
    operator_pipeline: &mut OperatorPipeline,
    ts_stack: Vec<(usize, usize)>,
    top_level_result: HashMap<Valuation, Vec<TransmissionRange>>,
    obs_seq: &mut ObservationSequence,
    highest_tp: usize,
) -> HashMap<Valuation, Vec<TransmissionRange>> {
    let mut input = top_level_result;
    for pipe in operator_pipeline.iter_mut() {
        input = process_pipe(&mut input, pipe, obs_seq, &ts_stack, highest_tp);
    }
    input
}

fn process_pipe(
    transmission_data: &mut HashMap<Valuation, Vec<TransmissionRange>>,
    op: &mut OperatorPipe,
    obs_seq: &mut ObservationSequence,
    ts_stack: &Vec<(usize, usize)>,
    _highest_tp: usize,
) -> HashMap<Valuation, Vec<TransmissionRange>> {
    let mut results = HashMap::default();
    let (state, interval, seq_constructor, relevant_range_fn, truncate_fn) = op;

    // add ts
    for (ts, tp) in ts_stack {
        if let Some(relevant_range) = relevant_range_fn(*ts, interval.clone(), obs_seq, *tp) {
            state.iter_mut().for_each(|(tup, beta_sats)| {
                let vals = beta_sats.wrapper_update(obs_seq, relevant_range.clone());
                if !vals.is_empty() {
                    ranges_to_result(tup.clone(), vals, &mut results);
                }
            });
        }
    }

    // beta first
    for (tuple, sats) in transmission_data.drain() {
        if !state.contains_key(&tuple) {
            state.insert(tuple.clone(), seq_constructor(*interval));
        }

        let beta_sats = state.get_mut(&tuple).unwrap();
        beta_sats.wrapper_set_max_tp(get_last_elem(&sats));
        let vals = truncate_fn(sats, *interval, obs_seq)
            .iter()
            .flat_map(|tp| beta_sats.wrapper_insert(*tp, obs_seq))
            .collect::<Vec<Range<usize>>>();

        // add vals to
        if !vals.is_empty() {
            ranges_to_result(tuple.clone(), vals, &mut results);
        }
    }

    results
}
