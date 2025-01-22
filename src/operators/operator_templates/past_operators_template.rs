use timely::{Container, Data};
use timely::container::ContainerBuilder;
use timely::dataflow::channels::pact::ParallelizationContract;
use timely::dataflow::channels::pushers::Tee;
use timely::dataflow::operators::Capability;
use timely::dataflow::operators::generic::{FrontieredInputHandleCore, OperatorInfo, OutputHandleCore};
use timely::dataflow::{Scope, StreamCore};
use timely::progress::{Antichain, Timestamp};
use timely::dataflow::operators::generic::builder_rc::OperatorBuilder;

pub trait PastOperatorsTemplate<G, D> where G: Scope, D: Container + Data {
    fn past_binary_frontier<Time, CB, Constructor, Logic, TimePuller, DataPuller>(&self, other: &StreamCore<G, Time>, time_pact: TimePuller, data_pact: DataPuller, name: &str, summary_data: <G::Timestamp as Timestamp>::Summary, constructor: Constructor) -> StreamCore<G, CB::Container>
        where
            Time: Container + Data,
            CB: ContainerBuilder,
            Constructor: FnOnce(Capability<G::Timestamp>, OperatorInfo) -> Logic,
            Logic: FnMut(&mut FrontieredInputHandleCore<G::Timestamp, Time, TimePuller::Puller>,
                &mut FrontieredInputHandleCore<G::Timestamp, D, DataPuller::Puller>,
                &mut OutputHandleCore<G::Timestamp, CB, Tee<G::Timestamp, CB::Container>>)+'static,
            TimePuller: ParallelizationContract<G::Timestamp, Time>,
            DataPuller: ParallelizationContract<G::Timestamp, D>;

    fn past_binary_frontier_flow_control<Time, CB, Constructor, Logic, TimePuller, DataPuller>(&self, other: &StreamCore<G, Time>, time_pact: TimePuller, data_pact: DataPuller, name: &str, summary_data: <G::Timestamp as Timestamp>::Summary, constructor: Constructor) -> (StreamCore<G, CB::Container>, StreamCore<G, CB::Container>, StreamCore<G, CB::Container>)
        where
            Time: Container + Data, CB: ContainerBuilder,
            Constructor: FnOnce(Capability<G::Timestamp>, OperatorInfo) -> Logic,
              Logic: FnMut(&mut FrontieredInputHandleCore<G::Timestamp, Time, TimePuller::Puller>,
                  &mut FrontieredInputHandleCore<G::Timestamp, D, DataPuller::Puller>,
                  &mut OutputHandleCore<G::Timestamp, CB, Tee<G::Timestamp, CB::Container>>,
                  &mut OutputHandleCore<G::Timestamp, CB, Tee<G::Timestamp, CB::Container>>,
                  &mut OutputHandleCore<G::Timestamp, CB, Tee<G::Timestamp, CB::Container>>)+'static,
              DataPuller: ParallelizationContract<G::Timestamp, D>,
              TimePuller: ParallelizationContract<G::Timestamp, Time>;

    fn past_ternary_frontier_flow_control<Time, CB, Constructor, Logic, TimePuller, DataPuller>(
        &self, data_stream: &StreamCore<G, D>, time_stream: &StreamCore<G, Time>,
        time_pact: TimePuller, lhs_pact: DataPuller, rhs_pact: DataPuller, name: &str,
        summary_data: <G::Timestamp as Timestamp>::Summary, constructor: Constructor) -> (StreamCore<G, CB::Container>, StreamCore<G, CB::Container>, StreamCore<G, CB::Container>, StreamCore<G, CB::Container>)
        where
            Time: Container + Data, CB: ContainerBuilder,
            Constructor: FnOnce(Capability<G::Timestamp>, OperatorInfo) -> Logic,
            Logic: FnMut(&mut FrontieredInputHandleCore<G::Timestamp, Time, TimePuller::Puller>,
                  &mut FrontieredInputHandleCore<G::Timestamp, D, DataPuller::Puller>,
                  &mut FrontieredInputHandleCore<G::Timestamp, D, DataPuller::Puller>,
                  &mut OutputHandleCore<G::Timestamp, CB, Tee<G::Timestamp, CB::Container>>,
                  &mut OutputHandleCore<G::Timestamp, CB, Tee<G::Timestamp, CB::Container>>,
                  &mut OutputHandleCore<G::Timestamp, CB, Tee<G::Timestamp, CB::Container>>,
                  &mut OutputHandleCore<G::Timestamp, CB, Tee<G::Timestamp, CB::Container>>)+'static,
              DataPuller: ParallelizationContract<G::Timestamp, D>,
              TimePuller: ParallelizationContract<G::Timestamp, Time>;

    fn past_ternary_frontier<Time, CB, Constructor, Logic, TimePuller, DataPuller>(
        &self, data_stream: &StreamCore<G, D>, time_stream: &StreamCore<G, Time>,
        time_pact: TimePuller, lhs_pact: DataPuller, rhs_pact: DataPuller, name: &str,
        summary_data: <G::Timestamp as Timestamp>::Summary, constructor: Constructor) -> StreamCore<G, CB::Container>
        where
            Time: Container + Data, CB: ContainerBuilder,
            Constructor: FnOnce(Capability<G::Timestamp>, OperatorInfo) -> Logic,
            Logic: FnMut(&mut FrontieredInputHandleCore<G::Timestamp, Time, TimePuller::Puller>,
                  &mut FrontieredInputHandleCore<G::Timestamp, D, DataPuller::Puller>,
                  &mut FrontieredInputHandleCore<G::Timestamp, D, DataPuller::Puller>,
                  &mut OutputHandleCore<G::Timestamp, CB, Tee<G::Timestamp, CB::Container>>)+'static,
              DataPuller: ParallelizationContract<G::Timestamp, D>,
              TimePuller: ParallelizationContract<G::Timestamp, Time>;
}





impl<G: Scope, D: Container + Data> PastOperatorsTemplate<G, D> for StreamCore<G, D> {
    fn past_binary_frontier<Time, CB, B, L, TimePuller, DataPuller>(&self, other: &StreamCore<G, Time>, time_pact: TimePuller, data_pact: DataPuller, name: &str, summary_data: <G::Timestamp as Timestamp>::Summary, constructor: B) -> StreamCore<G, CB::Container>
        where
            Time: Container + Data,
            CB: ContainerBuilder,
            B: FnOnce(Capability<G::Timestamp>, OperatorInfo) -> L,
            L: FnMut(&mut FrontieredInputHandleCore<G::Timestamp, Time, TimePuller::Puller>,
                &mut FrontieredInputHandleCore<G::Timestamp, D, DataPuller::Puller>,
                &mut OutputHandleCore<G::Timestamp, CB, Tee<G::Timestamp, CB::Container>>)+'static,
            TimePuller: ParallelizationContract<G::Timestamp, Time>,
            DataPuller: ParallelizationContract<G::Timestamp, D> {
        let mut builder = OperatorBuilder::new(name.to_owned(), self.scope());
        let operator_info = builder.operator_info();

        let (mut output, stream) = builder.new_output();
        let mut input1 = builder.new_input(&other, time_pact);
        let mut input2 = builder.new_input_connection(self, data_pact, vec![Antichain::from_elem(summary_data.clone())]);

        builder.build(move |mut capabilities| {
            let mut logic = constructor(capabilities.pop().unwrap(), operator_info);
            move |frontiers| {
                let mut time_handle = FrontieredInputHandleCore::new(&mut input1, &frontiers[0]);
                let mut data_handle = FrontieredInputHandleCore::new(&mut input2, &frontiers[1]);
                let mut output_handle = output.activate();
                logic(&mut time_handle, &mut data_handle, &mut output_handle);
            }
        });

        stream
    }

    fn past_binary_frontier_flow_control<Time, CB, B, L, TimePuller, DataPuller>(&self, time_stream: &StreamCore<G, Time>, time_pact: TimePuller, data_pact: DataPuller, name: &str, summary_data: <G::Timestamp as Timestamp>::Summary, constructor: B) -> (StreamCore<G, CB::Container>, StreamCore<G, CB::Container>, StreamCore<G, CB::Container>)
        where
            Time: Container + Data, CB: ContainerBuilder,
            B: FnOnce(Capability<G::Timestamp>, OperatorInfo) -> L,
            L: FnMut(&mut FrontieredInputHandleCore<G::Timestamp, Time, TimePuller::Puller>,
                &mut FrontieredInputHandleCore<G::Timestamp, D, DataPuller::Puller>,
                &mut OutputHandleCore<G::Timestamp, CB, Tee<G::Timestamp, CB::Container>>,
                &mut OutputHandleCore<G::Timestamp, CB, Tee<G::Timestamp, CB::Container>>,
                &mut OutputHandleCore<G::Timestamp, CB, Tee<G::Timestamp, CB::Container>>) + 'static,
            TimePuller: ParallelizationContract<G::Timestamp, Time>,
            DataPuller: ParallelizationContract<G::Timestamp, D> {
        let mut builder = OperatorBuilder::new(name.to_owned(), self.scope());
        let operator_info = builder.operator_info();

        let (mut loop_output_wrapper, loop_output_stream) = builder.new_output();
        let (mut loop_output_wrapper1, loop_output_stream1) = builder.new_output();
        let (mut output_wrapper, output_stream) = builder.new_output();

        //let mut time_input = builder.new_input_connection(&time_stream, time_pact, vec![Antichain::from_elem(summary_data.clone()); 3usize]);
        let mut time_input = builder.new_input(&time_stream, time_pact);
        let mut data_input = builder.new_input_connection(&self, data_pact, vec![Antichain::from_elem(summary_data.clone()); 3usize]);

        builder.build(move |mut capability| {
            let mut logic = constructor(capability.pop().unwrap(), operator_info);
            move |frontiers| {
                let mut time_handle = FrontieredInputHandleCore::new(&mut time_input, &frontiers[0]);
                let mut data_handle = FrontieredInputHandleCore::new(&mut data_input, &frontiers[1]);
                let mut output_handle = output_wrapper.activate();
                let mut loop_output_handle = loop_output_wrapper.activate();
                let mut loop_output_handle1 = loop_output_wrapper1.activate();
                logic(&mut time_handle, &mut data_handle, &mut output_handle, &mut loop_output_handle, &mut loop_output_handle1);
            }
        });
        (output_stream, loop_output_stream, loop_output_stream1)
    }

    fn past_ternary_frontier_flow_control<Time, CB, Constructor, Logic, TimePuller, DataPuller>(&self, rhs_stream: &StreamCore<G, D>, time_stream: &StreamCore<G, Time>, time_pact: TimePuller, lhs_pact: DataPuller, rhs_pact: DataPuller, name: &str, summary_data: <G::Timestamp as Timestamp>::Summary, constructor: Constructor) -> (StreamCore<G, CB::Container>, StreamCore<G, CB::Container>, StreamCore<G, CB::Container>, StreamCore<G, CB::Container>)
        where
            Time: Container + Data, CB: ContainerBuilder,
            Constructor: FnOnce(Capability<G::Timestamp>, OperatorInfo) -> Logic,
              Logic: FnMut(&mut FrontieredInputHandleCore<G::Timestamp, Time, TimePuller::Puller>,
                  &mut FrontieredInputHandleCore<G::Timestamp, D, DataPuller::Puller>,
                  &mut FrontieredInputHandleCore<G::Timestamp, D, DataPuller::Puller>,
                  &mut OutputHandleCore<G::Timestamp, CB, Tee<G::Timestamp, CB::Container>>,
                  &mut OutputHandleCore<G::Timestamp, CB, Tee<G::Timestamp, CB::Container>>,
                  &mut OutputHandleCore<G::Timestamp, CB, Tee<G::Timestamp, CB::Container>>,
                  &mut OutputHandleCore<G::Timestamp, CB, Tee<G::Timestamp, CB::Container>>) + 'static,
              DataPuller: ParallelizationContract<G::Timestamp, D>,
              TimePuller: ParallelizationContract<G::Timestamp, Time> {
        let scope = time_stream.scope();
        let mut builder = OperatorBuilder::new(name.to_owned(), scope.clone());
        let operator_info = builder.operator_info();

        let (mut loop_output_wrapper_time, loop_output_time) = builder.new_output();
        let (mut loop_output_wrapper_alpha, loop_output_alpha) = builder.new_output();
        let (mut loop_putput_wrapper_beta, loop_output_beta) = builder.new_output();
        let (mut output_wrapper, output_stream) = builder.new_output();

        let mut time_input = builder.new_input_connection(&time_stream, time_pact, vec![Antichain::from_elem(Default::default()), Antichain::from_elem(Default::default()), Antichain::from_elem(Default::default()), Antichain::from_elem(summary_data.clone())]);
        let mut lhs_input = builder.new_input_connection(&self, lhs_pact, vec![Antichain::from_elem(Default::default()), Antichain::from_elem(Default::default()), Antichain::from_elem(Default::default()), Antichain::from_elem(summary_data.clone())]);
        let mut rhs_input = builder.new_input_connection(&rhs_stream, rhs_pact, vec![Antichain::from_elem(Default::default()), Antichain::from_elem(Default::default()), Antichain::from_elem(Default::default()), Antichain::from_elem(summary_data.clone())]);

        builder.build(move |mut capability| {
            let mut logic = constructor(capability.pop().unwrap(), operator_info);
            move |frontiers| {
                let mut time_handle = FrontieredInputHandleCore::new(&mut time_input, &frontiers[0]);
                let mut lhs_handle = FrontieredInputHandleCore::new(&mut lhs_input, &frontiers[1]);
                let mut rhs_handle = FrontieredInputHandleCore::new(&mut rhs_input, &frontiers[2]);
                let mut output_handle = output_wrapper.activate();
                let mut times_handle = loop_output_wrapper_time.activate();
                let mut alpha_handle = loop_output_wrapper_alpha.activate();
                let mut beta_handle = loop_putput_wrapper_beta.activate();
                logic(&mut time_handle, &mut lhs_handle, &mut rhs_handle, &mut output_handle, &mut alpha_handle, &mut beta_handle, &mut times_handle);
            }
        });
        (output_stream, loop_output_alpha, loop_output_beta, loop_output_time)
    }

    fn past_ternary_frontier<Time, CB, Constructor, Logic, TimePuller, DataPuller>(&self, rhs_stream: &StreamCore<G, D>, time_stream: &StreamCore<G, Time>, time_pact: TimePuller, lhs_pact: DataPuller, rhs_pact: DataPuller, name: &str, summary_data: <G::Timestamp as Timestamp>::Summary, constructor: Constructor) -> StreamCore<G, CB::Container>
        where Time: Container + Data, CB: ContainerBuilder,
              Constructor: FnOnce(Capability<G::Timestamp>, OperatorInfo) -> Logic,
              Logic: FnMut(&mut FrontieredInputHandleCore<G::Timestamp, Time, TimePuller::Puller>,
                  &mut FrontieredInputHandleCore<G::Timestamp, D, DataPuller::Puller>,
                  &mut FrontieredInputHandleCore<G::Timestamp, D, DataPuller::Puller>,
                  &mut OutputHandleCore<G::Timestamp, CB, Tee<G::Timestamp, CB::Container>>) + 'static,
              DataPuller: ParallelizationContract<G::Timestamp, D>,
              TimePuller: ParallelizationContract<G::Timestamp, Time> {
        let scope = time_stream.scope();
        let mut builder = OperatorBuilder::new(name.to_owned(), scope.clone());
        let operator_info = builder.operator_info();

        let (mut output_wrapper, output_stream) = builder.new_output();
        let mut time_input = builder.new_input_connection(&time_stream, time_pact, vec![Antichain::from_elem(summary_data.clone())]);
        let mut lhs_input = builder.new_input_connection(&self, lhs_pact, vec![Antichain::from_elem(summary_data.clone())]);
        let mut rhs_input = builder.new_input_connection(&rhs_stream, rhs_pact, vec![Antichain::from_elem(summary_data.clone())]);

        builder.build(move |mut capability| {
            let capability_1 = capability.pop().unwrap();
            let mut logic = constructor(capability_1, operator_info);
            move |frontiers| {
                let mut time_handle = FrontieredInputHandleCore::new(&mut time_input, &frontiers[0]);
                let mut lhs_handle = FrontieredInputHandleCore::new(&mut lhs_input, &frontiers[1]);
                let mut rhs_handle = FrontieredInputHandleCore::new(&mut rhs_input, &frontiers[2]);
                let mut output_handle = output_wrapper.activate();
                logic(&mut time_handle, &mut lhs_handle, &mut rhs_handle, &mut output_handle);
            }
        });
        output_stream
    }
}