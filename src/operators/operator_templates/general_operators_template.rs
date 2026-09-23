use timely::dataflow::channels::pact::ParallelizationContract;
use timely::dataflow::operators::generic::builder_rc::OperatorBuilder;
use timely::dataflow::operators::generic::{
    InputHandleCore, OperatorInfo, OutputBuilder, OutputBuilderSession,
};
use timely::dataflow::operators::Capability;
use timely::dataflow::Stream;
use timely::progress::frontier::MutableAntichain;
use timely::progress::operate::FrontierInterest;
use timely::progress::Timestamp;
use timely::{Container, ContainerBuilder};

pub fn unary_frontier_n_out<'scope, T, D, CB, B, L, P1>(
    stream: Stream<'scope, T, D>,
    pact: P1,
    name: &str,
    n_outs: usize,
    constructor: B,
) -> Vec<Stream<'scope, T, CB::Container>>
where
    T: Timestamp,
    D: Container,
    CB: ContainerBuilder,
    B: FnOnce(Capability<T>, OperatorInfo) -> L,
    L: FnMut(
            (&mut InputHandleCore<T, D, P1::Puller>, &MutableAntichain<T>),
            Vec<OutputBuilderSession<'_, T, CB>>,
        ) + 'static,
    P1: ParallelizationContract<T, D>,
{
    let mut builder = OperatorBuilder::new(name.to_owned(), stream.scope());
    let operator_info = builder.operator_info();

    let mut data_input = builder.new_input(stream, pact);

    let mut wrappers = Vec::with_capacity(n_outs);
    let mut streams = Vec::with_capacity(n_outs);
    for _ in 0..n_outs {
        let (output, output_stream) = builder.new_output();
        let output = OutputBuilder::from(output);
        wrappers.push(output);
        streams.push(output_stream);
    }

    builder.build(move |mut capability| {
        let capability = capability.pop().unwrap();
        let mut logic = constructor(capability, operator_info);

        move |frontiers| {
            let mut handles = Vec::new();
            for wrapper in wrappers.iter_mut() {
                let handle = wrapper.activate();
                handles.push(handle)
            }
            logic((&mut data_input, &frontiers[0]), handles);
        }
    });
    streams
}

/// A single-input, single-output operator (like `Stream::unary`) that additionally lets the
/// caller declare its `FrontierInterest`. Use `FrontierInterest::Never` for stateless operators
/// that hold no capability and never react to the frontier (they emit via the input's capability).
pub fn unary_with_notify<'scope, T, D, CB, B, L, P1>(
    stream: Stream<'scope, T, D>,
    pact: P1,
    name: &str,
    notify: FrontierInterest,
    constructor: B,
) -> Stream<'scope, T, CB::Container>
where
    T: Timestamp,
    D: Container,
    CB: ContainerBuilder,
    B: FnOnce(Capability<T>, OperatorInfo) -> L,
    L: FnMut(
            (&mut InputHandleCore<T, D, P1::Puller>, &MutableAntichain<T>),
            &mut OutputBuilderSession<'_, T, CB>,
        ) + 'static,
    P1: ParallelizationContract<T, D>,
{
    let mut builder = OperatorBuilder::new(name.to_owned(), stream.scope());
    let operator_info = builder.operator_info();

    let mut data_input = builder.new_input(stream, pact);
    let (output, output_stream) = builder.new_output();
    let mut output = OutputBuilder::from(output);
    builder.set_notify_for(0, notify);

    builder.build(move |mut capability| {
        let capability = capability.pop().unwrap();
        let mut logic = constructor(capability, operator_info);
        move |frontiers| {
            let mut output_handle = output.activate();
            logic((&mut data_input, &frontiers[0]), &mut output_handle);
        }
    });

    output_stream
}

/// Two-input, single-output counterpart of `unary_with_notify`: one held capability, both
/// inputs with the same `FrontierInterest`, and the logic sees each input with its frontier.
pub fn binary_with_notify<'scope, T, D1, D2, CB, B, L, P1, P2>(
    stream1: Stream<'scope, T, D1>,
    stream2: Stream<'scope, T, D2>,
    pact1: P1,
    pact2: P2,
    name: &str,
    notify: FrontierInterest,
    constructor: B,
) -> Stream<'scope, T, CB::Container>
where
    T: Timestamp,
    D1: Container,
    D2: Container,
    CB: ContainerBuilder,
    B: FnOnce(Capability<T>, OperatorInfo) -> L,
    L: FnMut(
            (&mut InputHandleCore<T, D1, P1::Puller>, &MutableAntichain<T>),
            (&mut InputHandleCore<T, D2, P2::Puller>, &MutableAntichain<T>),
            &mut OutputBuilderSession<'_, T, CB>,
        ) + 'static,
    P1: ParallelizationContract<T, D1>,
    P2: ParallelizationContract<T, D2>,
{
    let mut builder = OperatorBuilder::new(name.to_owned(), stream1.scope());
    let operator_info = builder.operator_info();

    let mut input1 = builder.new_input(stream1, pact1);
    let mut input2 = builder.new_input(stream2, pact2);
    let (output, output_stream) = builder.new_output();
    let mut output = OutputBuilder::from(output);
    builder.set_notify_for(0, notify);
    builder.set_notify_for(1, notify);

    builder.build(move |mut capability| {
        let capability = capability.pop().unwrap();
        let mut logic = constructor(capability, operator_info);
        move |frontiers| {
            let mut output_handle = output.activate();
            logic(
                (&mut input1, &frontiers[0]),
                (&mut input2, &frontiers[1]),
                &mut output_handle,
            );
        }
    });

    output_stream
}

pub fn unary_sink<'scope, T, D, Constructor, Logic, DataPuller>(
    data_stream: Stream<'scope, T, D>,
    data_pact: DataPuller,
    name: &str,
    constructor: Constructor,
) where
    T: Timestamp,
    D: Container,
    Constructor: FnOnce(OperatorInfo) -> Logic,
    Logic: FnMut(
            (
                &mut InputHandleCore<T, D, DataPuller::Puller>,
                &MutableAntichain<T>,
            ),
        ) + 'static,
    DataPuller: ParallelizationContract<T, D>,
{
    let mut builder = OperatorBuilder::new(name.to_owned(), data_stream.scope());
    let operator_info = builder.operator_info();

    let mut data_input = builder.new_input(data_stream, data_pact);
    builder.build(move |_| {
        let mut logic = constructor(operator_info);
        move |frontiers| {
            logic((&mut data_input, &frontiers[0]));
        }
    });
}

pub fn binary_sink<'scope, T, D, Time, Constructor, Logic, TimePuller, DataPuller>(
    data_stream: Stream<'scope, T, D>,
    time_stream: Stream<T, Time>,
    time_pact: TimePuller,
    data_pact: DataPuller,
    name: &str,
    constructor: Constructor,
) where
    T: Timestamp,
    D: Container,
    Time: Container,
    Constructor: FnOnce(OperatorInfo) -> Logic,
    Logic: FnMut(
            (
                &mut InputHandleCore<T, Time, TimePuller::Puller>,
                &MutableAntichain<T>,
            ),
            (
                &mut InputHandleCore<T, D, DataPuller::Puller>,
                &MutableAntichain<T>,
            ),
        ) + 'static,
    TimePuller: ParallelizationContract<T, Time>,
    DataPuller: ParallelizationContract<T, D>,
{
    let mut builder = OperatorBuilder::new(name.to_owned(), data_stream.scope());
    let operator_info = builder.operator_info();

    let mut time_input = builder.new_input(time_stream, time_pact);
    let mut data_input = builder.new_input(data_stream, data_pact);

    builder.build(move |_| {
        let mut logic = constructor(operator_info);
        move |frontiers| {
            logic(
                (&mut time_input, &frontiers[0]),
                (&mut data_input, &frontiers[1]),
            );
        }
    });
}
