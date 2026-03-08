use timely::{Container, ContainerBuilder, Data};
use timely::dataflow::channels::pact::ParallelizationContract;
use timely::dataflow::operators::Capability;
use timely::dataflow::operators::generic::{OperatorInfo, InputHandleCore, OutputBuilder, OutputBuilderSession};
use timely::dataflow::{Scope, StreamCore};
use timely::progress::{Antichain, Timestamp};
use timely::dataflow::operators::generic::builder_rc::OperatorBuilder;
use timely::progress::frontier::MutableAntichain;

pub trait PastOperatorsTemplate<G, D> where G: Scope, D: Container + Data {
    fn past_binary_frontier<Time, CB, Constructor, Logic, TimePuller, DataPuller>(&self, other: &StreamCore<G, Time>, time_pact: TimePuller, data_pact: DataPuller, name: &str, summary_data: <G::Timestamp as Timestamp>::Summary, constructor: Constructor) -> StreamCore<G, CB::Container>
        where
            Time: Container + Data,
            CB: ContainerBuilder,
            Constructor: FnOnce(Capability<G::Timestamp>, OperatorInfo) -> Logic,
            Logic: FnMut(
                    (&mut InputHandleCore<G::Timestamp, Time, TimePuller::Puller>, &MutableAntichain<G::Timestamp>),
                    (&mut InputHandleCore<G::Timestamp, D, DataPuller::Puller>, &MutableAntichain<G::Timestamp>),
                    &mut OutputBuilderSession<'_, G::Timestamp, CB>)+'static,
            TimePuller: ParallelizationContract<G::Timestamp, Time>,
            DataPuller: ParallelizationContract<G::Timestamp, D>;

    fn past_ternary_frontier<Time, CB, Constructor, Logic, TimePuller, DataPuller>(
        &self, data_stream: &StreamCore<G, D>, time_stream: &StreamCore<G, Time>,
        time_pact: TimePuller, lhs_pact: DataPuller, rhs_pact: DataPuller, name: &str,
        summary_data: <G::Timestamp as Timestamp>::Summary, constructor: Constructor) -> StreamCore<G, CB::Container>
        where
            Time: Container + Data,
            CB: ContainerBuilder,
            Constructor: FnOnce(Capability<G::Timestamp>, OperatorInfo) -> Logic,
            Logic: FnMut(
                (&mut InputHandleCore<G::Timestamp, Time, TimePuller::Puller>, &MutableAntichain<G::Timestamp>),
                (&mut InputHandleCore<G::Timestamp, D, DataPuller::Puller>, &MutableAntichain<G::Timestamp>),
                (&mut InputHandleCore<G::Timestamp, D, DataPuller::Puller>, &MutableAntichain<G::Timestamp>),
                &mut OutputBuilderSession<'_, G::Timestamp, CB>)+'static,
              DataPuller: ParallelizationContract<G::Timestamp, D>,
              TimePuller: ParallelizationContract<G::Timestamp, Time>;
}





impl<G: Scope, D: Container + Data> PastOperatorsTemplate<G, D> for StreamCore<G, D> {
    fn past_binary_frontier<Time, CB, B, L, TimePuller, DataPuller>(&self, other: &StreamCore<G, Time>, time_pact: TimePuller, data_pact: DataPuller, name: &str, summary_data: <G::Timestamp as Timestamp>::Summary, constructor: B) -> StreamCore<G, CB::Container>
        where
            Time: Container + Data,
            CB: ContainerBuilder,
            B: FnOnce(Capability<G::Timestamp>, OperatorInfo) -> L,
            L: FnMut(
                (&mut InputHandleCore<G::Timestamp, Time, TimePuller::Puller>, &MutableAntichain<G::Timestamp>),
                (&mut InputHandleCore<G::Timestamp, D, DataPuller::Puller>, &MutableAntichain<G::Timestamp>),
                &mut OutputBuilderSession<'_, G::Timestamp, CB>)+'static,
            TimePuller: ParallelizationContract<G::Timestamp, Time>,
            DataPuller: ParallelizationContract<G::Timestamp, D> {
        let mut builder = OperatorBuilder::new(name.to_owned(), self.scope());
        let operator_info = builder.operator_info();

        let (output, stream) = builder.new_output();
        let mut output = OutputBuilder::from(output);
        let mut input1 = builder.new_input(&other, time_pact);
        let mut input2 = builder.new_input_connection(self, data_pact, [(0usize, Antichain::from_elem(summary_data.clone()))]);

        builder.build(move |mut capabilities| {
            let mut logic = constructor(capabilities.pop().unwrap(), operator_info);
            move |frontiers| {
                let mut output_handle = output.activate();
                logic((&mut input1, &frontiers[0]), (&mut input2, &frontiers[1]), &mut output_handle);
            }
        });

        stream
    }

    fn past_ternary_frontier<Time, CB, Constructor, Logic, TimePuller, DataPuller>(&self, rhs_stream: &StreamCore<G, D>, time_stream: &StreamCore<G, Time>, time_pact: TimePuller, lhs_pact: DataPuller, rhs_pact: DataPuller, name: &str, summary_data: <G::Timestamp as Timestamp>::Summary, constructor: Constructor) -> StreamCore<G, CB::Container>
        where Time: Container + Data,
              CB: ContainerBuilder,
              Constructor: FnOnce(Capability<G::Timestamp>, OperatorInfo) -> Logic,
              Logic: FnMut(
                  (&mut InputHandleCore<G::Timestamp, Time, TimePuller::Puller>, &MutableAntichain<G::Timestamp>),
                  (&mut InputHandleCore<G::Timestamp, D, DataPuller::Puller>, &MutableAntichain<G::Timestamp>),
                  (&mut InputHandleCore<G::Timestamp, D, DataPuller::Puller>, &MutableAntichain<G::Timestamp>),
                  &mut OutputBuilderSession<'_, G::Timestamp, CB>)+'static,
              DataPuller: ParallelizationContract<G::Timestamp, D>,
              TimePuller: ParallelizationContract<G::Timestamp, Time> {
        let scope = time_stream.scope();
        let mut builder = OperatorBuilder::new(name.to_owned(), scope.clone());
        let operator_info = builder.operator_info();

        let (output, output_stream) = builder.new_output();
        let mut output = OutputBuilder::from(output);
        let mut time_input = builder.new_input_connection(&time_stream, time_pact, [(0usize, Antichain::from_elem(summary_data.clone()))]);
        let mut lhs_input = builder.new_input_connection(&self, lhs_pact, [(0usize, Antichain::from_elem(summary_data.clone()))]);
        let mut rhs_input = builder.new_input_connection(&rhs_stream, rhs_pact, [(0usize, Antichain::from_elem(summary_data.clone()))]);


        builder.build(move |mut capability| {
            let capability_1 = capability.pop().unwrap();
            let mut logic = constructor(capability_1, operator_info);
            move |frontiers| {
                let mut output_handle = output.activate();
                logic((&mut time_input, &frontiers[0]), (&mut lhs_input, &frontiers[1]), (&mut rhs_input, &frontiers[2]), &mut output_handle);
            }
        });
        output_stream
    }
}