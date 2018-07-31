
#[macro_use]

extern crate text_io;
extern crate parser;
extern crate timely;

use std::io;
use std::io::Write;
use std::collections::HashSet;
use parser::*;
use parser::dependency_graph::DependencyGraph;
use parser::TS;
use parser::EvaluationPlanHolder;
use parser::Expr;
use parser::Formula::*;
use parser::Expr::*;
use parser::monitor::Monitor;
use parser::types::Formula;
use std::io::BufReader;
use std::io::BufRead;
use std::fs::File;
use std::collections::HashMap;
use timely::dataflow::operators::Input;
use timely::dataflow::operators::Capture;
use timely::dataflow::operators::ToStream;
use timely::dataflow::operators::capture::Event::Messages;
use timely::dataflow::Stream;
use timely::dataflow::channels::pact::Pipeline;
use timely::dataflow::InputHandle;
use parser::operators::Join;
use timely::dataflow::operators::capture::Extract;
use timely::dataflow::operators::Inspect;
use timely::progress::nested::product::Product;
use timely::progress::timestamp::RootTimestamp;
use timely::dataflow::operators::Probe;
use std::time::SystemTime;

fn main() {
    let (send, recv) = ::std::sync::mpsc::channel();
    let send = std::sync::Arc::new(std::sync::Mutex::new(send));

    let (send_latency, recv_latency) = ::std::sync::mpsc::channel();
    let send_latency = std::sync::Arc::new(std::sync::Mutex::new(send_latency));

    let input_error = "\n\n\nInvalid input. The verifier takes 4 arguments: \n
        verify <policy> <data_file_path> <number_of_workers> <event_rate>\n
        E.g. cargo run --bin verify -- 'p(x)' ./data/one_hour 1000\n\n";
    let args: Vec<String> = std::env::args().collect();
    let policy = args.get(1).unwrap_or_else(|| panic!(input_error));
    let input_data_file = args.get(2).unwrap_or_else(|| panic!(input_error)).clone();
    let num_threads = args.get(3).unwrap_or_else(|| panic!(input_error)).parse::<usize>().unwrap();
    let event_rate = args.get(4).unwrap_or_else(|| panic!(input_error)).parse::<usize>().unwrap();

    let f = parse_formula(policy);
    timely::execute(timely::Configuration::Process(num_threads), move |worker| {
        let send = send.lock().unwrap().clone();
        let send_latency = send_latency.lock().unwrap().clone();
        
        let (mut input, mut time_input, probe)
                    = worker.dataflow::<usize,_,_>(|scope| {
            let (input, stream) = scope.new_input::<String>();
            let (time_input, time_stream) = scope.new_input::<usize>();
            
            let (attrs, output) = Monitor::init(stream, time_stream, f.to_string());
            
            output.capture_into(send);
            (input, time_input, output.probe())
        });
       
        if let Ok(fi) = File::open(input_data_file.clone()) {
            let mut file = BufReader::new(&fi);
            let mut curr_tp = 0;
            let mut curr_ts = 0;
            let mut counter = 0;
            let mut tp_to_ts: HashMap<usize, usize> = HashMap::new();

            for line in file.lines() {
                let mut l = line.unwrap();
                let args: Vec<&str> = l.splitn(3, ' ').collect();  
                
                let data_tp = args[0].parse::<usize>().unwrap();
                let data_ts = args[1].parse::<usize>().unwrap();

                // Initialise the timer with the data initial time. After that
                // we can choose what rate to send the data at.
                if curr_ts == 0 {
                    curr_tp = data_tp;
                    curr_ts = data_ts;
                }

                // If the event rate was input as 0, we don't modify the data
                // rate and send it as it is in the original data.
                // If the event rate was specified as anything else, we send it
                // at that rate.
                if event_rate == 0 {
                    curr_tp = data_tp;
                    curr_ts = data_ts;
                   
                    let start = SystemTime::now();
                            
                    time_input.advance_to(curr_tp);
                    time_input.send(curr_ts);

                    input.advance_to(curr_tp);

                    worker.step_while(|| probe.less_than(input.time()));

                    let duration = start.elapsed().unwrap();
			        let in_ms = duration.as_secs() * 1000 +
            	    duration.subsec_nanos() as u64 / 1000000;
                    send_latency.send(in_ms);
                } else {
                    tp_to_ts.insert(data_tp, data_ts);
                
                    if counter == event_rate {
                        let new_ts = tp_to_ts.get(&(curr_tp+1));
                        if let Some(ts) = new_ts {
                            curr_tp += 1;
                            curr_ts = ts.clone();
                
                            time_input.advance_to(curr_tp);
                            time_input.send(curr_ts);

                            let start = SystemTime::now();
                            
                            input.advance_to(curr_tp);
                            worker.step_while(|| probe.less_than(input.time()));

                            let duration = start.elapsed().unwrap();
			                let in_ms = duration.as_secs() * 1000 +
            	            duration.subsec_nanos() as u64 / 1000000;
                            send_latency.send(in_ms);
                        } else {
                            continue;
                        }
                        counter = 0;
                    }
                    
                    counter += 1;
                }
                
                
                if worker.index() == 0 {
                    input.send(args[2].to_string().clone());
                }
            }
            
            let start = SystemTime::now();
            
            input.advance_to(curr_tp+1);
            worker.step_while(|| probe.less_than(input.time()));

            let duration = start.elapsed().unwrap();
			let in_ms = duration.as_secs() * 1000 +
            duration.subsec_nanos() as u64 / 1000000;
            send_latency.send(in_ms);
        }
    }).unwrap();
    
    let mut all_durations = Vec::new();
    
    while let Ok(duration) = recv_latency.recv() {
        all_durations.push(duration);
    }
    all_durations.sort();
    let mid = all_durations.len()/2;
    let latency_median = all_durations[mid];
    println!("{}", latency_median);

    let mut res: Vec<_> = recv.extract().iter().cloned()
        .map(|(time, tuples)| (time.inner, tuples))
        .collect();

//   res.iter().for_each(|(time, tuples)| {
//       println!("Tp {}: ", time.to_string());
//       for tuple in tuples {
//           print!("    ");
//           tuple.into_iter().for_each(|d| {
//               print!("  {}  ", d.to_string());
//           });
//           println!();
//       }
//   });
}
