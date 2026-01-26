use timely::{Container, ContainerBuilder, Data};
use timely::dataflow::channels::pact::ParallelizationContract;
use timely::dataflow::operators::Capability;
use timely::dataflow::operators::generic::{InputHandleCore, OperatorInfo, OutputBuilder, OutputBuilderSession};
use timely::dataflow::{Scope, StreamCore};
use timely::dataflow::operators::generic::builder_rc::OperatorBuilder;
use timely::progress::frontier::MutableAntichain;

pub trait FutureOperatorTemplates<G, D> where G: Scope, D: Data + Container {
    fn future_binary_frontier<Time, CB, Constructor, Logic, TimePuller, DataPuller>(&self, other: &StreamCore<G, Time>, time_pact: TimePuller, data_pact: DataPuller, name: &str, constructor: Constructor) -> StreamCore<G, CB::Container>
        where
            Time: Data + Container, CB: ContainerBuilder,
            Constructor: FnOnce(Capability<G::Timestamp>, OperatorInfo) -> Logic,
            Logic: FnMut(
                (&mut InputHandleCore<G::Timestamp, Time, TimePuller::Puller>, &MutableAntichain<G::Timestamp>),
                (&mut InputHandleCore<G::Timestamp, D, DataPuller::Puller>, &MutableAntichain<G::Timestamp>),
                &mut OutputBuilderSession<'_, G::Timestamp, CB>)+'static,
            TimePuller: ParallelizationContract<G::Timestamp, Time>,
            DataPuller: ParallelizationContract<G::Timestamp, D>;

    fn future_ternary_frontier<Time, CB, Constructor, Logic, TimePuller, DataPuller>(
        &self, data_stream: &StreamCore<G, D>, time_stream: &StreamCore<G, Time>,
        time_pact: TimePuller, lhs_pact: DataPuller, rhs_pact: DataPuller, name: &str,
        constructor: Constructor) -> StreamCore<G, CB::Container>
        where Time: Data + Container, CB: ContainerBuilder,
              Constructor: FnOnce(Capability<G::Timestamp>, OperatorInfo) -> Logic,
              Logic: FnMut(
                  (&mut InputHandleCore<G::Timestamp, Time, TimePuller::Puller>, &MutableAntichain<G::Timestamp>),
                  (&mut InputHandleCore<G::Timestamp, D, DataPuller::Puller>, &MutableAntichain<G::Timestamp>),
                  (&mut InputHandleCore<G::Timestamp, D, DataPuller::Puller>, &MutableAntichain<G::Timestamp>),
                  &mut OutputBuilderSession<'_, G::Timestamp, CB>)+'static,
              DataPuller: ParallelizationContract<G::Timestamp, D>,
              TimePuller: ParallelizationContract<G::Timestamp, Time>;
}





impl<G: Scope, D: Data + Container> FutureOperatorTemplates<G, D> for StreamCore<G, D> {
    fn future_binary_frontier<Time, CB, Constructor, Logic, TimePuller, DataPuller>(&self, other: &StreamCore<G, Time>, time_pact: TimePuller, data_pact: DataPuller, name: &str, constructor: Constructor) -> StreamCore<G, CB::Container>
        where Time: Data + Container, CB: ContainerBuilder,
              Constructor: FnOnce(Capability<G::Timestamp>, OperatorInfo) -> Logic,
              Logic: FnMut(
                  (&mut InputHandleCore<G::Timestamp, Time, TimePuller::Puller>, &MutableAntichain<G::Timestamp>),
                  (&mut InputHandleCore<G::Timestamp, D, DataPuller::Puller>, &MutableAntichain<G::Timestamp>),
                  &mut OutputBuilderSession<'_, G::Timestamp, CB>) + 'static,
              TimePuller: ParallelizationContract<G::Timestamp, Time>,
              DataPuller: ParallelizationContract<G::Timestamp, D> {
        let mut builder = OperatorBuilder::new(name.to_owned(), self.scope());
        let operator_info = builder.operator_info();

        let (output, output_stream) = builder.new_output();
        let mut output = OutputBuilder::from(output);
        let mut input1 = builder.new_input(&other, time_pact);
        let mut input2 = builder.new_input(self, data_pact);

        builder.build(move |mut capabilities| {
            // capabilities should be a single-element vector.
            let capability = capabilities.pop().unwrap();
            let mut logic = constructor(capability, operator_info);
            move |frontiers| {
                let mut output_handle = output.activate();
                logic((&mut input1, &frontiers[0]), (&mut input2, &frontiers[1]), &mut output_handle);
            }
        });

        output_stream
    }

    fn future_ternary_frontier<Time, CB, Constructor, Logic, TimePuller, DataPuller>(&self, data_stream: &StreamCore<G, D>, time_stream: &StreamCore<G, Time>, time_pact: TimePuller, lhs_pact: DataPuller, rhs_pact: DataPuller, name: &str, constructor: Constructor) -> StreamCore<G, CB::Container>
        where Time: Data + Container, CB: ContainerBuilder,
              Constructor: FnOnce(Capability<G::Timestamp>, OperatorInfo) -> Logic,
              Logic: FnMut(
                  (&mut InputHandleCore<G::Timestamp, Time, TimePuller::Puller>, &MutableAntichain<G::Timestamp>),
                  (&mut InputHandleCore<G::Timestamp, D, DataPuller::Puller>, &MutableAntichain<G::Timestamp>),
                  (&mut InputHandleCore<G::Timestamp, D, DataPuller::Puller>, &MutableAntichain<G::Timestamp>),
                  &mut OutputBuilderSession<'_, G::Timestamp, CB>) + 'static,
              DataPuller: ParallelizationContract<G::Timestamp, D>, TimePuller: ParallelizationContract<G::Timestamp, Time> {
        let mut builder = OperatorBuilder::new(name.to_owned(), self.scope());
        let operator_info = builder.operator_info();

        let mut time_input = builder.new_input(&time_stream, time_pact);
        let mut lhs_input = builder.new_input(&self, lhs_pact);
        let mut rhs_input = builder.new_input(&data_stream, rhs_pact);
        let (output, output_stream) = builder.new_output();
        let mut output = OutputBuilder::from(output);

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