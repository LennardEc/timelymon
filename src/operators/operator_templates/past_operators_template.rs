use timely::dataflow::channels::pact::ParallelizationContract;
use timely::dataflow::operators::generic::builder_rc::OperatorBuilder;
use timely::dataflow::operators::generic::{
    InputHandleCore, OperatorInfo, OutputBuilder, OutputBuilderSession,
};
use timely::dataflow::operators::Capability;
use timely::dataflow::Stream;
use timely::progress::frontier::MutableAntichain;
use timely::progress::operate::FrontierInterest;
use timely::progress::{Antichain, Timestamp};
use timely::{Container, ContainerBuilder};

pub trait PastOperatorsTemplate<'scope, T, D>
where
    T: Timestamp,
    D: Container,
{
    fn past_binary_frontier<Time, CB, Constructor, Logic, TimePuller, DataPuller>(
        self,
        other: Stream<'scope, T, Time>,
        time_pact: TimePuller,
        data_pact: DataPuller,
        name: &str,
        summary_data: <T as Timestamp>::Summary,
        constructor: Constructor,
    ) -> Stream<'scope, T, CB::Container>
    where
        Time: Container,
        CB: ContainerBuilder,
        Constructor: FnOnce(Capability<T>, OperatorInfo) -> Logic,
        Logic: FnMut(
                (
                    &mut InputHandleCore<T, Time, TimePuller::Puller>,
                    &MutableAntichain<T>,
                ),
                (
                    &mut InputHandleCore<T, D, DataPuller::Puller>,
                    &MutableAntichain<T>,
                ),
                &mut OutputBuilderSession<'_, T, CB>,
            ) + 'static,
        TimePuller: ParallelizationContract<T, Time>,
        DataPuller: ParallelizationContract<T, D>;

    /// `summaries` are the summaries from the time input, the lhs and the rhs
    /// to the output, in that order.
    fn past_ternary_frontier<Time, CB, Constructor, Logic, TimePuller, DataPuller>(
        self,
        data_stream: Stream<'scope, T, D>,
        time_stream: Stream<'scope, T, Time>,
        time_pact: TimePuller,
        lhs_pact: DataPuller,
        rhs_pact: DataPuller,
        name: &str,
        summaries: [<T as Timestamp>::Summary; 3],
        constructor: Constructor,
    ) -> Stream<'scope, T, CB::Container>
    where
        Time: Container,
        CB: ContainerBuilder,
        Constructor: FnOnce(Capability<T>, OperatorInfo) -> Logic,
        Logic: FnMut(
                (
                    &mut InputHandleCore<T, Time, TimePuller::Puller>,
                    &MutableAntichain<T>,
                ),
                (
                    &mut InputHandleCore<T, D, DataPuller::Puller>,
                    &MutableAntichain<T>,
                ),
                (
                    &mut InputHandleCore<T, D, DataPuller::Puller>,
                    &MutableAntichain<T>,
                ),
                &mut OutputBuilderSession<'_, T, CB>,
            ) + 'static,
        DataPuller: ParallelizationContract<T, D>,
        TimePuller: ParallelizationContract<T, Time>;
}

impl<'scope, T: Timestamp, D: Container> PastOperatorsTemplate<'scope, T, D>
    for Stream<'scope, T, D>
{
    fn past_binary_frontier<Time, CB, B, L, TimePuller, DataPuller>(
        self,
        other: Stream<'scope, T, Time>,
        time_pact: TimePuller,
        data_pact: DataPuller,
        name: &str,
        summary_data: <T as Timestamp>::Summary,
        constructor: B,
    ) -> Stream<'scope, T, CB::Container>
    where
        Time: Container,
        CB: ContainerBuilder,
        B: FnOnce(Capability<T>, OperatorInfo) -> L,
        L: FnMut(
                (
                    &mut InputHandleCore<T, Time, TimePuller::Puller>,
                    &MutableAntichain<T>,
                ),
                (
                    &mut InputHandleCore<T, D, DataPuller::Puller>,
                    &MutableAntichain<T>,
                ),
                &mut OutputBuilderSession<'_, T, CB>,
            ) + 'static,
        TimePuller: ParallelizationContract<T, Time>,
        DataPuller: ParallelizationContract<T, D>,
    {
        let mut builder = OperatorBuilder::new(name.to_owned(), self.scope());
        let operator_info = builder.operator_info();

        let (output, stream) = builder.new_output();
        let mut output = OutputBuilder::from(output);
        let mut input1 = builder.new_input(other, time_pact);
        let mut input2 = builder.new_input_connection(
            self,
            data_pact,
            [(0usize, Antichain::from_elem(summary_data.clone()))],
        );
        builder.set_notify_for(0, FrontierInterest::IfCapability);

        builder.build(move |mut capabilities| {
            let mut logic = constructor(capabilities.pop().unwrap(), operator_info);
            move |frontiers| {
                let mut output_handle = output.activate();
                logic(
                    (&mut input1, &frontiers[0]),
                    (&mut input2, &frontiers[1]),
                    &mut output_handle,
                );
            }
        });

        stream
    }

    fn past_ternary_frontier<Time, CB, Constructor, Logic, TimePuller, DataPuller>(
        self,
        rhs_stream: Stream<'scope, T, D>,
        time_stream: Stream<'scope, T, Time>,
        time_pact: TimePuller,
        lhs_pact: DataPuller,
        rhs_pact: DataPuller,
        name: &str,
        summaries: [<T as Timestamp>::Summary; 3],
        constructor: Constructor,
    ) -> Stream<'scope, T, CB::Container>
    where
        Time: Container,
        CB: ContainerBuilder,
        Constructor: FnOnce(Capability<T>, OperatorInfo) -> Logic,
        Logic: FnMut(
                (
                    &mut InputHandleCore<T, Time, TimePuller::Puller>,
                    &MutableAntichain<T>,
                ),
                (
                    &mut InputHandleCore<T, D, DataPuller::Puller>,
                    &MutableAntichain<T>,
                ),
                (
                    &mut InputHandleCore<T, D, DataPuller::Puller>,
                    &MutableAntichain<T>,
                ),
                &mut OutputBuilderSession<'_, T, CB>,
            ) + 'static,
        DataPuller: ParallelizationContract<T, D>,
        TimePuller: ParallelizationContract<T, Time>,
    {
        let scope = time_stream.scope();
        let mut builder = OperatorBuilder::new(name.to_owned(), scope.clone());
        let operator_info = builder.operator_info();

        let (output, output_stream) = builder.new_output();
        let mut output = OutputBuilder::from(output);
        let [time_summary, lhs_summary, rhs_summary] = summaries;
        let mut time_input = builder.new_input_connection(
            time_stream,
            time_pact,
            [(0usize, Antichain::from_elem(time_summary))],
        );
        let mut lhs_input = builder.new_input_connection(
            self,
            lhs_pact,
            [(0usize, Antichain::from_elem(lhs_summary))],
        );
        let mut rhs_input = builder.new_input_connection(
            rhs_stream,
            rhs_pact,
            [(0usize, Antichain::from_elem(rhs_summary))],
        );
        builder.set_notify_for(0, FrontierInterest::IfCapability);

        builder.build(move |mut capability| {
            let capability_1 = capability.pop().unwrap();
            let mut logic = constructor(capability_1, operator_info);
            move |frontiers| {
                let mut output_handle = output.activate();
                logic(
                    (&mut time_input, &frontiers[0]),
                    (&mut lhs_input, &frontiers[1]),
                    (&mut rhs_input, &frontiers[2]),
                    &mut output_handle,
                );
            }
        });
        output_stream
    }
}
