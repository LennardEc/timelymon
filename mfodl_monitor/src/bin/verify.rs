extern crate text_io;
extern crate mfodl_monitor;
extern crate timely;
extern crate pbr;

use mfodl_monitor::*;
use std::io::BufReader;
use std::io::BufRead;
use std::fs::File;
use std::io::Write;
use std::collections::HashMap;
use timely::dataflow::operators::Input;
use timely::dataflow::operators::Capture;
use timely::dataflow::operators::capture::Extract;
use timely::dataflow::operators::Probe;
use std::time::SystemTime;
use pbr::ProgressBar;
use timely::dataflow::operators::Inspect;

fn main() {
    let (send, recv) = ::std::sync::mpsc::channel();
    let send = std::sync::Arc::new(std::sync::Mutex::new(send));

    let (send_latency, recv_latency) = ::std::sync::mpsc::channel();
    let send_latency = std::sync::Arc::new(std::sync::Mutex::new(send_latency));

    let input_error = "\n\n\nInvalid input. The verifier takes 4 arguments: \n
        verify <policy> <data_file_path> <number_of_workers> <event_rate>\n
        E.g. cargo run --bin verify -- 'p(x)' ./data/one_hour 2 1000\n\n";
    let args: Vec<String> = std::env::args().collect();
    let policy = args.get(1).unwrap_or_else(|| panic!(input_error));
    let input_data_file = args.get(2).unwrap_or_else(|| panic!(input_error)).clone();
    let num_threads = args.get(3).unwrap_or_else(|| panic!(input_error)).parse::<usize>().unwrap();
    let event_rate = args.get(4).unwrap_or_else(|| panic!(input_error)).parse::<usize>().unwrap();
    let output_file = args.get(5).unwrap_or_else(|| panic!(input_error));

    let f = parse_formula(policy);
    let graph = build_dependency_graph(&f);
    timely::execute(timely::Configuration::Process(num_threads), move |worker| {
        let send = send.lock().unwrap().clone();
        let send_latency = send_latency.lock().unwrap().clone();
        
        let (mut input, mut time_input, probe)
                    = worker.dataflow::<usize,_,_>(|scope| {
            let (input, stream) = scope.new_input::<String>();
            let (time_input, time_stream) = scope.new_input::<usize>();
            
            let (attrs, output) = create_dataflow(graph.clone(), stream, time_stream);
   
            //output.inspect(|d| eprintln!("\rFound violation: {:?}", d));
            output.capture_into(send);
            (input, time_input, output.probe())
        });
        
        eprintln!("Monitor ready...");

        eprintln!("Estimating duration of calculation...");
        let mut count: u64 = 0;
        if let Ok(file) = File::open(input_data_file.clone()) {
            count = BufReader::new(&file).lines().count() as u64;
        }

        let mut pb = ProgressBar::new(count);

        if let Ok(fi) = File::open(input_data_file.clone()) {
            eprintln!("File opened");
            
            let mut prev_tp: i32   = 0;
            let mut curr_tp: usize = 0;
            let mut curr_ts: usize = 0;
            let mut counter: usize = 0;
            let mut tp_diff: usize = 0;
            let mut tss = Vec::new();


            println!("Thread IDnit: {:?}", std::thread::current().id());
            let mut file = BufReader::new(&fi);
            for line in file.lines() {
                pb.inc();
                
                let mut l = line.unwrap();
                let args: Vec<&str> = l.splitn(3, ' ').collect();  
                
                let data_tp = args[0].parse::<usize>().unwrap();
                let data_ts = args[1].parse::<usize>().unwrap();

                // Initialise the timer with the data initial time. After that
                // we can choose what rate to send the data at.
                if curr_ts == 0 {
                    tp_diff = data_tp;
                    curr_ts = data_ts;
                }
       
                // If the event rate was input as 0, we don't modify the data
                // rate and send it as it is in the original data.
                // If the event rate was specified as anything else, we send it
                // at that rate.
                if event_rate == 0 {
                    curr_tp = data_tp - tp_diff;
                    curr_ts = data_ts;
                } else {
                    if !tss.contains(&data_ts) {
                        tss.push(data_ts);
                    }
                
                    if counter >= event_rate {
                        let new_ts = tss.pop();
                        if let Some(ts) = new_ts {
                            curr_tp += 1;
                            curr_ts = ts;
                            counter = 0;
                        } else {
                            continue;
                        }
                    }
        
                    counter += 1;
                }
                
                if worker.index() == 0 {
                    input.send(args[2].to_string().clone());
                }
                
                if prev_tp < (curr_tp as i32) {
                    let start = SystemTime::now();
                    
                    time_input.advance_to(curr_tp);
                    time_input.send(curr_ts);
                            
                    input.advance_to(curr_tp);
                    worker.step_while(|| probe.less_than(input.time()));

                    let duration = start.elapsed().unwrap();
	                let in_ms = duration.as_secs() * 1000 +
            	                    duration.subsec_nanos() as u64 / 1000000;
                    send_latency.send(in_ms);
                    prev_tp = curr_tp as i32;
                }
            }
            
            pb.finish_print(&format!(""));
        } else {
            eprintln!("Could not open file");
        }
    }).unwrap();
    
    let mut all_durations = Vec::new();
    
    while let Ok(duration) = recv_latency.recv() {
        all_durations.push(duration);
    }
    all_durations.sort();
    let mid = all_durations.len()/2;
    let latency_median = all_durations[mid];
    println!("\nAverage latency: {}", latency_median);

    let mut latencies_str = String::new();
    latencies_str.push_str(&format!("{}\n",latency_median.to_string()));

    let fst = all_durations.remove(0);
    latencies_str.push_str(&fst.to_string());
    
    for d in all_durations {
        latencies_str.push_str(&format!(",{}", d));
    }
    
    latencies_str.push('\n');
    std::fs::write(output_file, latencies_str);

    let res: Vec<_> = recv.extract().iter().cloned()
        .map(|(time, tuples)| (time.inner, tuples))
        .collect();

//   println!("\nResult:");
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
