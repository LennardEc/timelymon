use timely::Container;
use timely::container::ContainerBuilder;
use timely::Data;
use timely::dataflow::{Scope, StreamCore};
use timely::dataflow::channels::pact::ParallelizationContract;
use timely::dataflow::channels::pushers::Tee;
use timely::dataflow::operators::Capability;
use timely::dataflow::operators::generic::{FrontieredInputHandleCore, OperatorInfo, OutputHandleCore};
use timely::dataflow::operators::generic::builder_rc::OperatorBuilder;
use crate::types::TDataTime;

pub fn unary_frontier_n_out<D, CB, B, L, G, P1>(stream : &StreamCore<G, D>, pact: P1, name: &str, n_outs: usize, constructor: B) -> Vec<StreamCore<G, CB::Container>>
    where
        D: Container+Data,
        CB: ContainerBuilder,
        G: Scope<Timestamp = TDataTime>,
        B: FnOnce(Capability<TDataTime>, OperatorInfo) -> L,
        L: FnMut(&mut FrontieredInputHandleCore<G::Timestamp, D, P1::Puller>,
            Vec<OutputHandleCore<G::Timestamp, CB, Tee<G::Timestamp, CB::Container>>>)+'static,
        P1: ParallelizationContract<TDataTime, D> {
    let mut builder = OperatorBuilder::new(name.to_owned(), stream.scope());
    let operator_info = builder.operator_info();

    let mut lhs_input = builder.new_input(&stream, pact);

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
            let mut lhs_handle = FrontieredInputHandleCore::new(&mut lhs_input, &frontiers[0]);
            let mut handles = Vec::new();
            for wrapper in wrappers.iter_mut() {
                let handle = wrapper.activate();
                handles.push(handle)
            }
            logic(&mut lhs_handle, handles);
        }
    });
    streams
}


pub fn binary_sink<G, D, Time, Constructor, Logic, TimePuller, DataPuller>(data_stream : &StreamCore<G, D>, time_stream : &StreamCore<G, Time>, time_pact: TimePuller, data_pact: DataPuller, name: &str, constructor: Constructor)
    where G: Scope<Timestamp = TDataTime>, D: Container+Data, Time: Data + Container,
          Constructor: FnOnce(OperatorInfo) -> Logic,
          Logic: FnMut(&mut FrontieredInputHandleCore<G::Timestamp, Time, TimePuller::Puller>,
              &mut FrontieredInputHandleCore<G::Timestamp, D, DataPuller::Puller>) + 'static,
          TimePuller: ParallelizationContract<TDataTime, Time>,
          DataPuller: ParallelizationContract<TDataTime, D> {
    let mut builder = OperatorBuilder::new(name.to_owned(), data_stream.scope());
    let operator_info = builder.operator_info();

    let mut time_input = builder.new_input(&time_stream, time_pact);
    let mut data_input = builder.new_input(&data_stream, data_pact);

    builder.build(move |_| {
        let mut logic = constructor(operator_info);
        move |frontiers| {
            let mut time_handle = FrontieredInputHandleCore::new(&mut time_input, &frontiers[0]);
            let mut data_handle = FrontieredInputHandleCore::new(&mut data_input, &frontiers[1]);
            logic(&mut time_handle, &mut data_handle);
        }
    });
}