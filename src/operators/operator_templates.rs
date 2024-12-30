use timely::dataflow::{Scope, Stream};
use timely::dataflow::channels::pact::ParallelizationContract;
use timely::dataflow::channels::pushers::Tee;
use timely::dataflow::operators::Capability;
use timely::dataflow::operators::generic::{FrontieredInputHandle, OperatorInfo, OutputHandle};
use timely::dataflow::operators::generic::builder_rc::OperatorBuilder;
use timely::progress::{Antichain, Timestamp};
use crate::Formula;
use crate::types::{TDataTime};

pub fn ternary_frontier<Data: 'static + Clone, B, L, G, P1, P2, P3>(
    lhs_stream : Stream<G, Data>, rhs_stream : Stream<G, Data>, time_stream: Stream<G, usize>, name: &str,
    lhs_pact : P1, rhs_pact : P2, time_pact: P3, constructor: B) -> Stream<G, Data>
    where
        G: Scope<Timestamp = TDataTime>,
        B: FnOnce(Capability<TDataTime>, OperatorInfo) -> L,
        L: FnMut(&mut FrontieredInputHandle<G::Timestamp, usize, P3::Puller>,
            &mut FrontieredInputHandle<G::Timestamp, Data, P1::Puller>,
            &mut FrontieredInputHandle<G::Timestamp, Data, P2::Puller>,
            &mut OutputHandle<G::Timestamp, Data, Tee<G::Timestamp, Data>>)+'static,
        P1: ParallelizationContract<TDataTime, Data>,
        P2: ParallelizationContract<TDataTime, Data>,
        P3: ParallelizationContract<TDataTime, usize> {
    let scope = time_stream.scope();
    let mut builder = OperatorBuilder::new(name.to_owned(), scope.clone());
    let operator_info = builder.operator_info();

    let mut time_input = builder.new_input(&time_stream, time_pact);
    let mut lhs_input = builder.new_input(&lhs_stream, lhs_pact);
    let mut rhs_input = builder.new_input(&rhs_stream, rhs_pact);
    let (mut output_wrapper, output_stream) = builder.new_output();

    builder.build(move |mut capability| {
        let capability_1 = capability.pop().unwrap();
        let mut logic = constructor(capability_1, operator_info);
        move |frontiers| {
            let mut time_handle = FrontieredInputHandle::new(&mut time_input, &frontiers[0]);
            let mut lhs_handle = FrontieredInputHandle::new(&mut lhs_input, &frontiers[1]);
            let mut rhs_handle = FrontieredInputHandle::new(&mut rhs_input, &frontiers[2]);
            let mut output_handle = output_wrapper.activate();
            logic(&mut time_handle, &mut lhs_handle, &mut rhs_handle, &mut output_handle);
        }
    });
    output_stream
}

pub fn unary_frontier_n_out<Data: 'static + Clone, B, L, G, P1>(lhs_stream : &Stream<G, Formula>, n_outs: usize, name: &str, lhs_pact : P1, constructor: B) -> Vec<Stream<G, Data>>
    where
        G: Scope<Timestamp = TDataTime>,
        B: FnOnce(Capability<TDataTime>, OperatorInfo) -> L,
        L: FnMut(
            &mut FrontieredInputHandle<G::Timestamp, Formula, P1::Puller>,
            Vec<OutputHandle<G::Timestamp, Data, Tee<G::Timestamp, Data>>>)+'static,
        P1: ParallelizationContract<TDataTime, Formula> {
    let scope = lhs_stream.scope();
    let mut builder = OperatorBuilder::new(name.to_owned(), scope.clone());
    let operator_info = builder.operator_info();

    let mut lhs_input = builder.new_input(&lhs_stream, lhs_pact);
    let mut wrappers = Vec::with_capacity(n_outs);
    let mut streams = Vec::with_capacity(n_outs);
    for _ in 0..n_outs {
        let (wrap, handle) = builder.new_output();
        wrappers.push(wrap);
        streams.push(handle);
    }

    builder.build(move |mut capability| {
        let capability = capability.pop().unwrap();
        let mut logic = constructor(capability, operator_info);

        move |frontiers| {
            let mut lhs_handle = FrontieredInputHandle::new(&mut lhs_input, &frontiers[0]);
            let mut handles = Vec::new();//with_capacity(n_outs);
            for wrapper in wrappers.iter_mut() {
                let handle = wrapper.activate();
                handles.push(handle)
            }
            logic(&mut lhs_handle, handles);
        }
    });
    streams
}


pub fn binary_advanced_loop_frontier<Data: 'static + Clone, B, L, G, P1, P2>(
    lhs_stream : &Stream<G, Data>, time_stream: &Stream<G, usize>, name: &str,
    lhs_pact : P1, time_pact: P2, constructor: B) -> (Stream<G, Data>, Stream<G, Data>, Stream<G, Data>)
    where
        G: Scope<Timestamp = TDataTime>,
        B: FnOnce(Capability<TDataTime>, OperatorInfo) -> L,
        L: FnMut(&mut FrontieredInputHandle<G::Timestamp, usize, P2::Puller>,
            &mut FrontieredInputHandle<G::Timestamp, Data, P1::Puller>,
            &mut OutputHandle<G::Timestamp, Data, Tee<G::Timestamp, Data>>,
            &mut OutputHandle<G::Timestamp, Data, Tee<G::Timestamp, Data>>,
            &mut OutputHandle<G::Timestamp, Data, Tee<G::Timestamp, Data>>)+'static,
        P1: ParallelizationContract<TDataTime, Data>,
        P2: ParallelizationContract<TDataTime, usize> {
    let scope = time_stream.scope();
    let mut builder = OperatorBuilder::new(name.to_owned(), scope.clone());
    let operator_info = builder.operator_info();

    let mut time_input = builder.new_input(&time_stream, time_pact);
    let mut lhs_input = builder.new_input(&lhs_stream, lhs_pact);
    let (mut loop_output_wrapper, loop_output_stream) = builder.new_output();
    let (mut loop_output_wrapper1, loop_output_stream1) = builder.new_output();
    let (mut output_wrapper, output_stream) = builder.new_output();

    builder.build(move |mut capability| {
        let capability = capability.pop().unwrap();
        let mut logic = constructor(capability, operator_info);
        move |frontiers| {
            let mut time_handle = FrontieredInputHandle::new(&mut time_input, &frontiers[0]);
            let mut lhs_handle = FrontieredInputHandle::new(&mut lhs_input, &frontiers[1]);
            let mut output_handle = output_wrapper.activate();
            let mut loop_output_handle = loop_output_wrapper.activate();
            let mut loop_output_handle1 = loop_output_wrapper1.activate();
            logic(&mut time_handle, &mut lhs_handle, &mut output_handle, &mut loop_output_handle, &mut loop_output_handle1);
        }
    });
    (output_stream, loop_output_stream, loop_output_stream1)
}

pub fn ternary_frontier_flow_control<Data: 'static + Clone, B, L, G, P1, P2, P3>(
    lhs_stream : Stream<G, Data>, rhs_stream : Stream<G, Data>, time_stream: Stream<G, usize>, name: &str,
    lhs_pact : P1, rhs_pact : P2, time_pact: P3, constructor: B) -> (Stream<G, Data>, Stream<G, Data>, Stream<G, Data>, Stream<G, Data>) where
        G: Scope<Timestamp = TDataTime>,
        B: FnOnce(Capability<TDataTime>, OperatorInfo) -> L,
        L: FnMut(&mut FrontieredInputHandle<G::Timestamp, usize, P3::Puller>,
            &mut FrontieredInputHandle<G::Timestamp, Data, P1::Puller>,
            &mut FrontieredInputHandle<G::Timestamp, Data, P2::Puller>,
            &mut OutputHandle<G::Timestamp, Data, Tee<G::Timestamp, Data>>,
            &mut OutputHandle<G::Timestamp, Data, Tee<G::Timestamp, Data>>,
            &mut OutputHandle<G::Timestamp, Data, Tee<G::Timestamp, Data>>,
            &mut OutputHandle<G::Timestamp, Data, Tee<G::Timestamp, Data>>,
        )+'static,
        P1: ParallelizationContract<TDataTime, Data>,
        P2: ParallelizationContract<TDataTime, Data>,
        P3: ParallelizationContract<TDataTime, usize> {
    let scope = time_stream.scope();
    let mut builder = OperatorBuilder::new(name.to_owned(), scope.clone());
    let operator_info = builder.operator_info();

    let mut time_input = builder.new_input(&time_stream, time_pact);
    let mut lhs_input = builder.new_input(&lhs_stream, lhs_pact);
    let mut rhs_input = builder.new_input(&rhs_stream, rhs_pact);
    let (mut loop_output_wrapper_alpha, loop_output_alpha) = builder.new_output();
    let (mut loop_putput_wrapper_beta, loop_output_beta) = builder.new_output();
    let (mut loop_output_wrapper_time, loop_output_time) = builder.new_output();
    let (mut output_wrapper, output_stream) = builder.new_output();

    builder.build(move |mut capability| {
        let capability_1 = capability.pop().unwrap();
        let mut logic = constructor(capability_1, operator_info);
        move |frontiers| {
            let mut time_handle = FrontieredInputHandle::new(&mut time_input, &frontiers[0]);
            let mut lhs_handle = FrontieredInputHandle::new(&mut lhs_input, &frontiers[1]);
            let mut rhs_handle = FrontieredInputHandle::new(&mut rhs_input, &frontiers[2]);
            let mut output_handle = output_wrapper.activate();
            let mut times_handle = loop_output_wrapper_time.activate();
            let mut alpha_handle = loop_output_wrapper_alpha.activate();
            let mut beta_handle = loop_putput_wrapper_beta.activate();
            logic(&mut time_handle, &mut lhs_handle, &mut rhs_handle, &mut output_handle, &mut alpha_handle, &mut beta_handle, &mut times_handle);
        }
    });
    (output_stream, loop_output_alpha, loop_output_beta, loop_output_time)
}

pub trait OperatorsWithSummary<G, Data> where G: Scope, Data: timely::Data {
    fn temporal_binary_frontier_with_sum<Time: 'static + Clone, Constructor, Logic, TimePuller, DataPuller>(&self, other: &Stream<G, Time>, time_pact: TimePuller, data_pact: DataPuller, name: &str, summary_data: <G::Timestamp as Timestamp>::Summary, constructor: Constructor) -> Stream<G, Data>
        where
            Constructor: FnOnce(Capability<G::Timestamp>, OperatorInfo) -> Logic,
            Logic: FnMut(&mut FrontieredInputHandle<G::Timestamp, Time, TimePuller::Puller>,
                &mut FrontieredInputHandle<G::Timestamp, Data, DataPuller::Puller>,
                &mut OutputHandle<G::Timestamp, Data, Tee<G::Timestamp, Data>>)+'static,
            TimePuller: ParallelizationContract<G::Timestamp, Time>,
            DataPuller: ParallelizationContract<G::Timestamp, Data>;

    fn relational_binary_frontier_with_sum<Constructor, Logic, DataPullerLhs, DataPullerRhs>(&self, rhs: &Stream<G, Data>, lhs_pact: DataPullerLhs, rhs_pact: DataPullerRhs, name: &str, summary_data: <G::Timestamp as Timestamp>::Summary, constructor: Constructor) -> Stream<G, Data>
        where
            Constructor: FnOnce(Capability<G::Timestamp>, OperatorInfo) -> Logic,
            Logic: FnMut(&mut FrontieredInputHandle<G::Timestamp, Data, DataPullerLhs::Puller>,
                &mut FrontieredInputHandle<G::Timestamp, Data, DataPullerRhs::Puller>,
                &mut OutputHandle<G::Timestamp, Data, Tee<G::Timestamp, Data>>)+'static,
            DataPullerLhs: ParallelizationContract<G::Timestamp, Data>,
            DataPullerRhs: ParallelizationContract<G::Timestamp, Data>;

    fn temporal_binary_frontier_flow_control_with_sum<Time: 'static + Clone, Constructor, Logic, TimePuller, DataPuller>(&self, other: &Stream<G, Time>, time_pact: TimePuller, data_pact: DataPuller, name: &str, summary_data: <G::Timestamp as Timestamp>::Summary, constructor: Constructor) -> (Stream<G, Data>, Stream<G, Data>, Stream<G, Data>)
        where Constructor: FnOnce(Capability<G::Timestamp>, OperatorInfo) -> Logic,
                Logic: FnMut(&mut FrontieredInputHandle<G::Timestamp, Time, TimePuller::Puller>,
                    &mut FrontieredInputHandle<G::Timestamp, Data, DataPuller::Puller>,
                    &mut OutputHandle<G::Timestamp, Data, Tee<G::Timestamp, Data>>,
                    &mut OutputHandle<G::Timestamp, Data, Tee<G::Timestamp, Data>>,
                    &mut OutputHandle<G::Timestamp, Data, Tee<G::Timestamp, Data>>)+'static,
                DataPuller: ParallelizationContract<G::Timestamp, Data>,
                TimePuller: ParallelizationContract<G::Timestamp, Time>;

    fn temporal_ternary_frontier_flow_control_with_sum<Time: 'static + Clone, Constructor, Logic, TimePuller, DataPuller>(
        &self, data_stream: &Stream<G, Data>, time_stream: &Stream<G, Time>,
        time_pact: TimePuller, lhs_pact: DataPuller, rhs_pact: DataPuller, name: &str,
        summary_data: <G::Timestamp as Timestamp>::Summary, constructor: Constructor) -> (Stream<G, Data>, Stream<G, Data>, Stream<G, Data>, Stream<G, Data>,)
        where Constructor: FnOnce(Capability<G::Timestamp>, OperatorInfo) -> Logic,
              Logic: FnMut(&mut FrontieredInputHandle<G::Timestamp, Time, TimePuller::Puller>,
                  &mut FrontieredInputHandle<G::Timestamp, Data, DataPuller::Puller>,
                  &mut FrontieredInputHandle<G::Timestamp, Data, DataPuller::Puller>,
                  &mut OutputHandle<G::Timestamp, Data, Tee<G::Timestamp, Data>>,
                  &mut OutputHandle<G::Timestamp, Data, Tee<G::Timestamp, Data>>,
                  &mut OutputHandle<G::Timestamp, Data, Tee<G::Timestamp, Data>>,
                  &mut OutputHandle<G::Timestamp, Data, Tee<G::Timestamp, Data>>)+'static,
              DataPuller: ParallelizationContract<G::Timestamp, Data>,
              TimePuller: ParallelizationContract<G::Timestamp, Time>;
}

impl<G: Scope, Data: timely::Data> OperatorsWithSummary<G, Data> for Stream<G, Data> {
    fn temporal_binary_frontier_with_sum<Time: 'static + Clone, B, L, TimePuller, DataPuller>(&self, other: &Stream<G, Time>, time_pact: TimePuller, data_pact: DataPuller, name: &str, summary_data: <G::Timestamp as Timestamp>::Summary, constructor: B) -> Stream<G, Data>
        where
            B: FnOnce(Capability<G::Timestamp>, OperatorInfo) -> L,
            L: FnMut(&mut FrontieredInputHandle<G::Timestamp, Time, TimePuller::Puller>,
                &mut FrontieredInputHandle<G::Timestamp, Data, DataPuller::Puller>,
                &mut OutputHandle<G::Timestamp, Data, Tee<G::Timestamp, Data>>)+'static,
            TimePuller: ParallelizationContract<G::Timestamp, Time>,
            DataPuller: ParallelizationContract<G::Timestamp, Data> {

        let mut builder = OperatorBuilder::new(name.to_owned(), self.scope());
        let operator_info = builder.operator_info();

        let (mut output, stream) = builder.new_output();
        let mut input1 = builder.new_input(&other, time_pact);
        let mut input2 = builder.new_input_connection(self, data_pact, vec![Antichain::from_elem(summary_data.clone())]);

        builder.build(move |mut capabilities| {
            // capabilities should be a single-element vector.
            let capability = capabilities.pop().unwrap();
            let mut logic = constructor(capability, operator_info);
            move |frontiers| {
                let mut time_handle = FrontieredInputHandle::new(&mut input1, &frontiers[0]);
                let mut data_handle = FrontieredInputHandle::new(&mut input2, &frontiers[1]);
                let mut output_handle = output.activate();
                logic(&mut time_handle, &mut data_handle, &mut output_handle);
            }
        });

        stream
    }

    fn relational_binary_frontier_with_sum<Constructor, Logic, DataPullerLhs, DataPullerRhs>(&self, rhs: &Stream<G, Data>, lhs_pact: DataPullerLhs, rhs_pact: DataPullerRhs, name: &str, summary_data: <G::Timestamp as Timestamp>::Summary, constructor: Constructor) -> Stream<G, Data>
        where Constructor: FnOnce(Capability<G::Timestamp>, OperatorInfo) -> Logic,
              Logic: FnMut(&mut FrontieredInputHandle<G::Timestamp, Data, DataPullerLhs::Puller>,
                  &mut FrontieredInputHandle<G::Timestamp, Data, DataPullerRhs::Puller>,
                  &mut OutputHandle<G::Timestamp, Data, Tee<G::Timestamp, Data>>) + 'static,
              DataPullerLhs: ParallelizationContract<G::Timestamp, Data>,
              DataPullerRhs: ParallelizationContract<G::Timestamp, Data> {
        let mut builder = OperatorBuilder::new(name.to_owned(), self.scope());
        let operator_info = builder.operator_info();

        let (mut output, stream) = builder.new_output();
        let mut input1 = builder.new_input_connection(&self, lhs_pact,vec![Antichain::from_elem(summary_data.clone())]);
        let mut input2 = builder.new_input_connection(rhs, rhs_pact,vec![Antichain::from_elem(summary_data.clone())]);

        builder.build(move |mut capabilities| {
            // capabilities should be a single-element vector.
            let capability = capabilities.pop().unwrap();
            let mut logic = constructor(capability, operator_info);
            move |frontiers| {
                let mut time_handle = FrontieredInputHandle::new(&mut input1, &frontiers[0]);
                let mut data_handle = FrontieredInputHandle::new(&mut input2, &frontiers[1]);
                let mut output_handle = output.activate();
                logic(&mut time_handle, &mut data_handle, &mut output_handle);
            }
        });

        stream
    }

    fn temporal_binary_frontier_flow_control_with_sum<Time: 'static + Clone, B, L, TimePuller, DataPuller>(&self, time_stream: &Stream<G, Time>, time_pact: TimePuller, data_pact: DataPuller, name: &str, summary_data: <G::Timestamp as Timestamp>::Summary, constructor: B) -> (Stream<G, Data>, Stream<G, Data>, Stream<G, Data>)
        where
            B: FnOnce(Capability<G::Timestamp>, OperatorInfo) -> L,
            L: FnMut(&mut FrontieredInputHandle<G::Timestamp, Time, TimePuller::Puller>,
                &mut FrontieredInputHandle<G::Timestamp, Data, DataPuller::Puller>,
                &mut OutputHandle<G::Timestamp, Data, Tee<G::Timestamp, Data>>,
                &mut OutputHandle<G::Timestamp, Data, Tee<G::Timestamp, Data>>,
                &mut OutputHandle<G::Timestamp, Data, Tee<G::Timestamp, Data>>) + 'static,
            DataPuller: ParallelizationContract<G::Timestamp, Data>,
            TimePuller: ParallelizationContract<G::Timestamp, Time> {
        let scope = time_stream.scope();
        let mut builder = OperatorBuilder::new(name.to_owned(), scope.clone());
        let operator_info = builder.operator_info();

        let (mut loop_output_wrapper, loop_output_stream) = builder.new_output();
        let (mut loop_output_wrapper1, loop_output_stream1) = builder.new_output();
        let (mut output_wrapper, output_stream) = builder.new_output();

        let mut time_input = builder.new_input(&time_stream, time_pact);//, vec![Antichain::from_elem(summary_data.clone()); 3usize]);
        let mut data_input = builder.new_input_connection(&self, data_pact,
        vec![Antichain::from_elem(Default::default()), Antichain::from_elem(Default::default()), Antichain::from_elem(summary_data.clone())]);

        builder.build(move |mut capability| {
            let capability = capability.pop().unwrap();
            let mut logic = constructor(capability, operator_info);
            move |frontiers| {
                let mut time_handle = FrontieredInputHandle::new(&mut time_input, &frontiers[0]);
                let mut data_handle = FrontieredInputHandle::new(&mut data_input, &frontiers[1]);
                let mut output_handle = output_wrapper.activate();
                let mut loop_output_handle = loop_output_wrapper.activate();
                let mut loop_output_handle1 = loop_output_wrapper1.activate();
                logic(&mut time_handle, &mut data_handle, &mut output_handle, &mut loop_output_handle, &mut loop_output_handle1);
            }
        });
        (output_stream, loop_output_stream, loop_output_stream1)
    }

    fn temporal_ternary_frontier_flow_control_with_sum<Time: 'static + Clone, Constructor, Logic, TimePuller, DataPuller>(&self, rhs_stream: &Stream<G, Data>, time_stream: &Stream<G, Time>, time_pact: TimePuller, lhs_pact: DataPuller, rhs_pact: DataPuller, name: &str, summary_data: <G::Timestamp as Timestamp>::Summary, constructor: Constructor) -> (Stream<G, Data>, Stream<G, Data>, Stream<G, Data>, Stream<G, Data>)
        where Constructor: FnOnce(Capability<G::Timestamp>, OperatorInfo) -> Logic,
              Logic: FnMut(&mut FrontieredInputHandle<G::Timestamp, Time, TimePuller::Puller>,
                  &mut FrontieredInputHandle<G::Timestamp, Data, DataPuller::Puller>,
                  &mut FrontieredInputHandle<G::Timestamp, Data, DataPuller::Puller>,
                  &mut OutputHandle<G::Timestamp, Data, Tee<G::Timestamp, Data>>,
                  &mut OutputHandle<G::Timestamp, Data, Tee<G::Timestamp, Data>>,
                  &mut OutputHandle<G::Timestamp, Data, Tee<G::Timestamp, Data>>,
                  &mut OutputHandle<G::Timestamp, Data, Tee<G::Timestamp, Data>>) + 'static,
              DataPuller: ParallelizationContract<G::Timestamp, Data>,
              TimePuller: ParallelizationContract<G::Timestamp, Time> {
        let scope = time_stream.scope();
        let mut builder = OperatorBuilder::new(name.to_owned(), scope.clone());
        let operator_info = builder.operator_info();

        let mut time_input = builder.new_input(&time_stream, time_pact);
        let mut lhs_input = builder.new_input_connection(&self, lhs_pact, vec![Antichain::from_elem(summary_data.clone()); 4usize]);
        let mut rhs_input = builder.new_input(&rhs_stream, rhs_pact);
        let (mut loop_output_wrapper_alpha, loop_output_alpha) = builder.new_output();
        let (mut loop_putput_wrapper_beta, loop_output_beta) = builder.new_output();
        let (mut loop_output_wrapper_time, loop_output_time) = builder.new_output();
        let (mut output_wrapper, output_stream) = builder.new_output();

        builder.build(move |mut capability| {
            let capability_1 = capability.pop().unwrap();
            let mut logic = constructor(capability_1, operator_info);
            move |frontiers| {
                let mut time_handle = FrontieredInputHandle::new(&mut time_input, &frontiers[0]);
                let mut lhs_handle = FrontieredInputHandle::new(&mut lhs_input, &frontiers[1]);
                let mut rhs_handle = FrontieredInputHandle::new(&mut rhs_input, &frontiers[2]);
                let mut output_handle = output_wrapper.activate();
                let mut times_handle = loop_output_wrapper_time.activate();
                let mut alpha_handle = loop_output_wrapper_alpha.activate();
                let mut beta_handle = loop_putput_wrapper_beta.activate();
                logic(&mut time_handle, &mut lhs_handle, &mut rhs_handle, &mut output_handle, &mut alpha_handle, &mut beta_handle, &mut times_handle);
            }
        });
        (output_stream, loop_output_alpha, loop_output_beta, loop_output_time)
    }
}