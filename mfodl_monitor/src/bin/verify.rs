extern crate text_io;
extern crate mfodl_monitor;
extern crate timely;
extern crate pbr;

use mfodl_monitor::*;
use mfodl_monitor::dataflow_constructor::dataflow_constructor::create_dataflow;
use std::io::BufReader;
use std::io::BufRead;
use std::fs::File;
use std::io::Write;
use std::collections::HashMap;
use timely::Configuration;
use timely::dataflow::operators::Input;
use timely::dataflow::operators::Capture;
use timely::dataflow::operators::capture::Extract;
use timely::dataflow::operators::Probe;
use std::time::SystemTime;
use pbr::ProgressBar;
use timely::dataflow::operators::Inspect;

fn main() {
    //let (send, recv) = ::std::sync::mpsc::channel();
    //let send = std::sync::Arc::new(std::sync::Mutex::new(send));

    let (send_latency, recv_latency) = ::std::sync::mpsc::channel();
    let send_latency = std::sync::Arc::new(std::sync::Mutex::new(send_latency));

    let input_error = "\n\n\nInvalid input. The verifier takes 5 arguments: \n
        verify <policy> <data_file_path> <number_of_workers> <event_rate> <output_file>\n
        E.g. cargo run --bin verify -- 'p(x)' ./data/one_hour 2 1000 ./tmp \n\n";
    let args: Vec<String> = std::env::args().collect();
    let policy = args.get(1).unwrap_or_else(|| panic!(input_error)).clone();
    let input_data_file = args.get(2).unwrap_or_else(|| panic!(input_error)).clone();
    let num_threads = args.get(3).unwrap_or_else(|| panic!(input_error)).parse::<usize>().unwrap().clone();
    let event_rate = args.get(4).unwrap_or_else(|| panic!(input_error)).parse::<usize>().unwrap().clone();
    let output_file = args.get(5).unwrap_or_else(|| panic!(input_error)).clone();

    timely::execute(timely::Configuration::Process(num_threads), move |worker| {
        //let send = send.lock().unwrap().clone();
        let send_latency = send_latency.lock().unwrap().clone();
        
        let (mut input, mut time_input, probe)
                    = worker.dataflow::<usize,_,_>(|scope| {
            
            let (input, data_stream) = scope.new_input::<String>();
            let (time_input, time_stream) = scope.new_input::<usize>();
            
            let syntax_tree = parse_formula(&policy);
            eprintln!("Recognised formula: {}...", syntax_tree.to_string());
            let dependency_graph = build_dependency_graph(&syntax_tree);
            let (attrs, output) = create_dataflow(dependency_graph,
                                                  data_stream,
                                                  time_stream);
            
            //let mut prev_tp = 0;
            //output.inspect_time(move |time, tuple| {
            //    print_result(tuple, time.inner, &mut prev_tp);
            //});

            //output.capture_into(send);
            (input, time_input, output.probe())
        });
       
        eprintln!("Estimating duration of calculation...");
        let mut count: u64 = 0;
        if let Ok(file) = File::open(input_data_file.clone()) {
            count = BufReader::new(&file).lines().count() as u64;
        }

        let mut pb = ProgressBar::new(count);

        if let Ok(fi) = File::open(&input_data_file) {
            println!("Opened file");
            let mut file = BufReader::new(&fi);
            let mut prev_tp: i32 = -1;
            for line in file.lines() {
                pb.inc();
                
                let (tp, ts, event) = extract_data(line);

                if tp as i32 > prev_tp {
                    let start = SystemTime::now();
                    time_input.advance_to(tp);
                    time_input.send(ts);
                    input.advance_to(tp);
                    worker.step_while(|| probe.less_than(input.time()));
                    
                    let duration = start.elapsed().unwrap();
                        let in_ms = duration.as_secs() * 1000 +
                	                duration.subsec_nanos() as u64 / 1000000;
                    send_latency.send(in_ms);
                    prev_tp = tp as i32;
                }

                // Send data.
                if worker.index() == 0 {
                    input.send(event.to_string().clone());
                }
            }
            
            pb.finish_print(&format!(""));
        } else {
            println!("Could not open data file.");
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

    //let res: Vec<_> = recv.extract().iter().cloned()
    //    .map(|(time, tuples)| (time.inner, tuples))
    //    .collect();
}

fn print_result<T: ToString>(tuple: &Vec<T>, tp: usize, prev_tp: &mut usize) {
    if tp > *prev_tp {
        println!("Tp {}: ", tp);
        *prev_tp = tp;
    }

    print!("    ");
    for t in tuple {
        print!("  {}  ", t.to_string());
    }
    println!();
}

fn extract_data(line: Result<String, ::std::io::Error>) -> (usize, usize, String) {
    let mut l = line.unwrap();

    let args: Vec<&str> = l.splitn(3, ' ').collect();  
    let tp = args[0].parse::<usize>().unwrap();
    let ts = args[1].parse::<usize>().unwrap();
    let event = args[2].to_owned();

    (tp, ts, event)
}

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
//}
