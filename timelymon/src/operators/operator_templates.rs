use timely::dataflow::{Scope, Stream};
use timely::dataflow::channels::pact::ParallelizationContract;
use timely::dataflow::channels::pushers::Tee;
use timely::dataflow::operators::Capability;
use timely::dataflow::operators::generic::{FrontieredInputHandle, OperatorInfo, OutputHandle};
use timely::dataflow::operators::generic::builder_rc::OperatorBuilder;
use timely::progress::{Antichain, Timestamp};
use crate::Formula;
use crate::types::{Valuation, TDataTime};

pub trait OperatorsWithSummary<G, D1> where G: Scope, D1: timely::Data {
    fn binary_frontier_sum<D2, D3, B, L, P1, P2>(&self, other: &Stream<G, D2>, pact1: P1, pact2: P2, name: &str, summary_time: <G::Timestamp as Timestamp>::Summary, summary_data: <G::Timestamp as Timestamp>::Summary, constructor: B) -> Stream<G, D3>
        where
            D2: timely::Data,
            D3: timely::Data,
            B: FnOnce(Capability<G::Timestamp>, OperatorInfo) -> L,
            L: FnMut(&mut FrontieredInputHandle<G::Timestamp, D1, P1::Puller>,
                &mut FrontieredInputHandle<G::Timestamp, D2, P2::Puller>,
                &mut OutputHandle<G::Timestamp, D3, Tee<G::Timestamp, D3>>)+'static,
            P1: ParallelizationContract<G::Timestamp, D1>,
            P2: ParallelizationContract<G::Timestamp, D2>;

    fn unary_frontier_sum<D2, B, L, P>(&self, pact: P, name: &str, summary: <G::Timestamp as Timestamp>::Summary, constructor: B) -> Stream<G, D2>
        where
            D2: timely::Data, // Data,
            B: FnOnce(Capability<G::Timestamp>, OperatorInfo) -> L,
            L: FnMut(&mut FrontieredInputHandle<G::Timestamp, D1, P::Puller>,
                &mut OutputHandle<G::Timestamp, D2, Tee<G::Timestamp, D2>>)+'static,
            P: ParallelizationContract<G::Timestamp, D1>;

}
impl<G: Scope, D1: timely::Data> OperatorsWithSummary<G, D1> for Stream<G, D1> {
    fn binary_frontier_sum<D2, D3, B, L, P1, P2>(&self, other: &Stream<G, D2>, pact1: P1, pact2: P2, name: &str, summary_time: <G::Timestamp as Timestamp>::Summary, summary_data: <G::Timestamp as Timestamp>::Summary, constructor: B) -> Stream<G, D3>
        where
            D2: timely::Data,
            D3: timely::Data,
            B: FnOnce(Capability<G::Timestamp>, OperatorInfo) -> L,
            L: FnMut(&mut FrontieredInputHandle<G::Timestamp, D1, P1::Puller>,
                &mut FrontieredInputHandle<G::Timestamp, D2, P2::Puller>,
                &mut OutputHandle<G::Timestamp, D3, Tee<G::Timestamp, D3>>)+'static,
            P1: ParallelizationContract<G::Timestamp, D1>,
            P2: ParallelizationContract<G::Timestamp, D2> {

        let mut builder = OperatorBuilder::new(name.to_owned(), self.scope());
        let operator_info = builder.operator_info();

        let (mut output, stream) = builder.new_output();
        let mut input1 = builder.new_input_connection(self, pact1, vec![Antichain::from_elem(summary_data.clone())]);
        let mut input2 = builder.new_input_connection(other, pact2, vec![Antichain::from_elem(summary_time.clone())]);

        builder.build(move |mut capabilities| {
            // capabilities should be a single-element vector.
            let capability = capabilities.pop().unwrap();
            let mut logic = constructor(capability, operator_info);
            move |frontiers| {
                let mut input1_handle = FrontieredInputHandle::new(&mut input1, &frontiers[0]);
                let mut input2_handle = FrontieredInputHandle::new(&mut input2, &frontiers[1]);
                let mut output_handle = output.activate();
                logic(&mut input1_handle, &mut input2_handle, &mut output_handle);
            }
        });


        stream
    }

    fn unary_frontier_sum<D2, B, L, P>(&self, pact: P, name: &str, summary: <G::Timestamp as Timestamp>::Summary, constructor: B) -> Stream<G, D2>
        where
            D2: timely::Data,
            B: FnOnce(Capability<G::Timestamp>, OperatorInfo) -> L,
            L: FnMut(&mut FrontieredInputHandle<G::Timestamp, D1, P::Puller>,
                &mut OutputHandle<G::Timestamp, D2, Tee<G::Timestamp, D2>>)+'static,
            P: ParallelizationContract<G::Timestamp, D1> {

        let mut builder = OperatorBuilder::new(name.to_owned(), self.scope());
        let operator_info = builder.operator_info();

        let (mut output, stream) = builder.new_output();
        let mut input = builder.new_input_connection(self, pact, vec![Antichain::from_elem(summary.clone())]);

        builder.build(move |mut capabilities| {
            let capability = capabilities.pop().unwrap();
            let mut logic = constructor(capability, operator_info);
            move |frontiers| {
                let mut input_handle = FrontieredInputHandle::new(&mut input, &frontiers[0]);
                let mut output_handle = output.activate();
                logic(&mut input_handle, &mut output_handle);
            }
        });

        stream
    }
}

pub fn ternary_frontier<B, L, G, P1, P2, P3>(
    lhs_stream : Stream<G, Valuation>, rhs_stream : Stream<G, Valuation>, time_stream: Stream<G, usize>, name: &str,
    lhs_pact : P1, rhs_pact : P2, time_pact: P3, constructor: B) -> Stream<G, Valuation>
    where
        G: Scope<Timestamp = TDataTime>,
        B: FnOnce(Capability<TDataTime>, OperatorInfo) -> L,
        L: FnMut(&mut FrontieredInputHandle<G::Timestamp, usize, P3::Puller>,
            &mut FrontieredInputHandle<G::Timestamp, Valuation, P1::Puller>,
            &mut FrontieredInputHandle<G::Timestamp, Valuation, P2::Puller>,
            &mut OutputHandle<G::Timestamp, Valuation, Tee<G::Timestamp, Valuation>>)+'static,
        P1: ParallelizationContract<TDataTime, Valuation>,
        P2: ParallelizationContract<TDataTime, Valuation>,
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

/*pub fn binary_simple_loop_frontier<B, L, G, P1, P2>(
    lhs_stream : Stream<G, Record>, time_stream: Stream<G, usize>, name: &str,
    lhs_pact : P1, time_pact: P2, constructor: B) -> (Stream<G, Record>, Stream<G, Record>)
    where
        G: Scope<Timestamp = TDataTime>,
        B: FnOnce(Capability<TDataTime>, OperatorInfo) -> L,
        L: FnMut(&mut FrontieredInputHandle<G::Timestamp, usize, P2::Puller>,
            &mut FrontieredInputHandle<G::Timestamp, Record, P1::Puller>,
            &mut OutputHandle<G::Timestamp, Record, Tee<G::Timestamp, Record>>,
            &mut OutputHandle<G::Timestamp, Record, Tee<G::Timestamp, Record>>)+'static,
        P1: ParallelizationContract<TDataTime, Record>,
        P2: ParallelizationContract<TDataTime, usize> {
    let scope = time_stream.scope();
    let mut builder = OperatorBuilder::new(name.to_owned(), scope.clone());
    let operator_info = builder.operator_info();

    let mut time_input = builder.new_input(&time_stream, time_pact);
    let mut lhs_input = builder.new_input(&lhs_stream, lhs_pact);
    let (mut loop_output_wrapper, loop_output_stream) = builder.new_output();
    let (mut output_wrapper, output_stream) = builder.new_output();

    builder.build(move |mut capability| {
        let capability = capability.pop().unwrap();
        let mut logic = constructor(capability, operator_info);
        move |frontiers| {
            let mut time_handle = FrontieredInputHandle::new(&mut time_input, &frontiers[0]);
            let mut lhs_handle = FrontieredInputHandle::new(&mut lhs_input, &frontiers[1]);
            let mut loop_output_handle = loop_output_wrapper.activate();
            let mut output_handle = output_wrapper.activate();
            logic(&mut time_handle, &mut lhs_handle, &mut output_handle, &mut loop_output_handle);
        }
    });
    (output_stream, loop_output_stream)
}*/

pub fn unary_simple_loop_frontier<B, L, G, P1>(lhs_stream : &Stream<G, Valuation>, name: &str, lhs_pact : P1, constructor: B) -> (Stream<G, Valuation>, Stream<G, Valuation>)
    where
        G: Scope<Timestamp = TDataTime>,
        B: FnOnce(Capability<TDataTime>, OperatorInfo) -> L,
        L: FnMut(
            &mut FrontieredInputHandle<G::Timestamp, Valuation, P1::Puller>,
            &mut OutputHandle<G::Timestamp, Valuation, Tee<G::Timestamp, Valuation>>,
            &mut OutputHandle<G::Timestamp, Valuation, Tee<G::Timestamp, Valuation>>)+'static,
        P1: ParallelizationContract<TDataTime, Valuation> {
    let scope = lhs_stream.scope();
    let mut builder = OperatorBuilder::new(name.to_owned(), scope.clone());
    let operator_info = builder.operator_info();

    let mut lhs_input = builder.new_input(&lhs_stream, lhs_pact);
    let (mut loop_output_wrapper, loop_output_stream) = builder.new_output();
    let (mut output_wrapper, output_stream) = builder.new_output();

    builder.build(move |mut capability| {
        let capability = capability.pop().unwrap();
        let mut logic = constructor(capability, operator_info);
        move |frontiers| {
            let mut lhs_handle = FrontieredInputHandle::new(&mut lhs_input, &frontiers[0]);
            let mut loop_output_handle = loop_output_wrapper.activate();
            let mut output_handle = output_wrapper.activate();
            logic(&mut lhs_handle, &mut output_handle, &mut loop_output_handle);
        }
    });
    (output_stream, loop_output_stream)
}


pub fn unary_frontier_n_out<B, L, G, P1>(lhs_stream : &Stream<G, Formula>, n_outs: usize, name: &str, lhs_pact : P1, constructor: B) -> Vec<Stream<G, Valuation>>
    where
        G: Scope<Timestamp = TDataTime>,
        B: FnOnce(Capability<TDataTime>, OperatorInfo) -> L,
        L: FnMut(
            &mut FrontieredInputHandle<G::Timestamp, Formula, P1::Puller>,
            Vec<OutputHandle<G::Timestamp, Valuation, Tee<G::Timestamp, Valuation>>>)+'static,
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


pub fn binary_advanced_loop_frontier<B, L, G, P1, P2>(
    lhs_stream : &Stream<G, Valuation>, time_stream: &Stream<G, usize>, name: &str,
    lhs_pact : P1, time_pact: P2, constructor: B) -> (Stream<G, Valuation>, Stream<G, Valuation>, Stream<G, Valuation>)
    where
        G: Scope<Timestamp = TDataTime>,
        B: FnOnce(Capability<TDataTime>, OperatorInfo) -> L,
        L: FnMut(&mut FrontieredInputHandle<G::Timestamp, usize, P2::Puller>,
            &mut FrontieredInputHandle<G::Timestamp, Valuation, P1::Puller>,
            &mut OutputHandle<G::Timestamp, Valuation, Tee<G::Timestamp, Valuation>>,
            &mut OutputHandle<G::Timestamp, Valuation, Tee<G::Timestamp, Valuation>>,
            &mut OutputHandle<G::Timestamp, Valuation, Tee<G::Timestamp, Valuation>>)+'static,
        P1: ParallelizationContract<TDataTime, Valuation>,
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

pub fn ternary_frontier_flow_control<B, L, G, P1, P2, P3>(
    lhs_stream : Stream<G, Valuation>, rhs_stream : Stream<G, Valuation>, time_stream: Stream<G, usize>, name: &str,
    lhs_pact : P1, rhs_pact : P2, time_pact: P3, constructor: B) -> (Stream<G, Valuation>, Stream<G, Valuation>, Stream<G, Valuation>, Stream<G, Valuation>)
    where
        G: Scope<Timestamp = TDataTime>,
        B: FnOnce(Capability<TDataTime>, OperatorInfo) -> L,
        L: FnMut(&mut FrontieredInputHandle<G::Timestamp, usize, P3::Puller>,
            &mut FrontieredInputHandle<G::Timestamp, Valuation, P1::Puller>,
            &mut FrontieredInputHandle<G::Timestamp, Valuation, P2::Puller>,
            &mut OutputHandle<G::Timestamp, Valuation, Tee<G::Timestamp, Valuation>>,
            &mut OutputHandle<G::Timestamp, Valuation, Tee<G::Timestamp, Valuation>>,
            &mut OutputHandle<G::Timestamp, Valuation, Tee<G::Timestamp, Valuation>>,
            &mut OutputHandle<G::Timestamp, Valuation, Tee<G::Timestamp, Valuation>>,
        )+'static,
        P1: ParallelizationContract<TDataTime, Valuation>,
        P2: ParallelizationContract<TDataTime, Valuation>,
        P3: ParallelizationContract<TDataTime, usize> {
    let scope = time_stream.scope();
    let mut builder = OperatorBuilder::new(name.to_owned(), scope.clone());
    let operator_info = builder.operator_info();

    let mut time_input = builder.new_input(&time_stream, time_pact);
    let mut lhs_input = builder.new_input(&lhs_stream, lhs_pact);
    let mut rhs_input = builder.new_input(&rhs_stream, rhs_pact);
    let (mut output_wrapper, output_stream) = builder.new_output();
    let (mut loop_output_wrapper_alpha, loop_output_alpha) = builder.new_output();
    let (mut loop_putput_wrapper_beta, loop_output_beta) = builder.new_output();
    let (mut loop_output_wrapper_time, loop_output_time) = builder.new_output();

    builder.build(move |mut capability| {
        let capability_1 = capability.pop().unwrap();
        let mut logic = constructor(capability_1, operator_info);
        move |frontiers| {
            let mut time_handle = FrontieredInputHandle::new(&mut time_input, &frontiers[0]);
            let mut lhs_handle = FrontieredInputHandle::new(&mut lhs_input, &frontiers[1]);
            let mut rhs_handle = FrontieredInputHandle::new(&mut rhs_input, &frontiers[2]);
            let mut output_handle = output_wrapper.activate();
            let mut alpha_handle = loop_output_wrapper_alpha.activate();
            let mut beta_handle = loop_putput_wrapper_beta.activate();
            let mut times_handle = loop_output_wrapper_time.activate();
            logic(&mut time_handle, &mut lhs_handle, &mut rhs_handle, &mut output_handle, &mut alpha_handle, &mut beta_handle, &mut times_handle);
        }
    });
    (output_stream, loop_output_alpha, loop_output_beta, loop_output_time)
}
