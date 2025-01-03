use timely::dataflow::{Scope, Stream};
use timely::dataflow::channels::pact::ParallelizationContract;
use timely::dataflow::channels::pushers::Tee;
use timely::dataflow::operators::Capability;
use timely::dataflow::operators::generic::{FrontieredInputHandle, OperatorInfo, OutputHandle};
use timely::dataflow::operators::generic::builder_rc::OperatorBuilder;
use crate::Formula;
use crate::types::TDataTime;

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