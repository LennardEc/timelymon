use std::os::unix::process::CommandExt;
use std::process::{Command, Stdio};
use std::thread::sleep;
use std::time::{Duration, Instant};
use ooomonitor::tools::paths::{PATH_TO_TIMELYMON, PATH_TO_VERIMON};
use ooomonitor::tools::shared_functions::{verify_monpoly_result, verify_timely_result_print, write_data_file};
use ooomonitor::tools::shared_types::InputMode;
use crate::analysis::data_types::{RunParameters, RunResult, RunResultAggregator};
use crate::data_types::Tools;
use crate::RerunableExperiment;

pub fn run_mon(name: String, rerun: &mut RerunableExperiment, tool: Tools, num_ops: usize, num_fv: usize, run: usize, data_set: usize, timeout: Duration, check_rate: u64){
    let _ = Command::new(PATH_TO_VERIMON).arg("-h").output();
    let mut runresults = RunResult {
        tool: tool.clone(),
        id: RunParameters::Mode(num_ops, num_fv, run, data_set, 1usize),
        order: InputMode::InOrder,
        runs: vec![],
    };

    let tool_name = if let Tools::MonPoly = tool.clone() { format!("MonPoly") } else { format!("VeriMon") };
    let tool_name_lower = if let Tools::MonPoly = tool.clone() { format!("monpoly") } else { format!("verimon") };

    for _ in 0..rerun.experiment_data.data_setup.number_of_runs_per_setting {
        let (binding, binding1, binding2) = (&*format!("{name}.sig"), &*format!("{name}.mfotl"), &*format!("{name}_verimon_{data_set}"));
        let args = if let Tools::MonPoly = tool {
            vec!["-sig", binding, "-formula", binding1, "-log", binding2]
        } else {
            vec!["-sig", binding, "-formula", binding1, "-verified", "-log", binding2]
        };

        let start = Instant::now();
        let mut child = match Command::new(PATH_TO_VERIMON).args(&args)
            .stdout(Stdio::piped()).stderr(Stdio::piped()).process_group(0) .spawn() {
            Ok(c) => c,
            Err(_) => panic!("failed to spawn {tool_name} Thread"),
        };

        while start.elapsed() < timeout {
            match child.try_wait() {
                Ok(Some(_)) => { break },
                Ok(None) => { sleep(Duration::from_millis(check_rate)); },
                Err(e) => { panic!("failed at running {tool_name} {}", e); }
            }
        }

        if let Ok(Some(_)) = child.try_wait() {
            println!("{tool_name} {}", start.elapsed().as_micros() as usize);
            runresults.add_result(Some(start.elapsed().as_micros() as usize));
            if let Ok(output) = child.wait_with_output() {
                write_data_file(output, format!("{name}_result_{tool_name_lower}_{data_set}"), "".to_string(), false);
            }
            if !verify_monpoly_result(format!("{name}_result_verimon_{data_set}"), format!("{name}_result_{tool_name_lower}_{data_set}")) {
                rerun.experiment_result.errors.entry(tool.clone()).or_insert_with(|| Vec::new()).push((num_ops, num_fv, data_set, run, 1usize, InputMode::InOrder));
                println!("{tool_name} ==> ERROR in :Operators {num_ops} fv {num_fv} trace {data_set}");
            }
        } else {
            let _ = child.kill();
            let _ = child.wait();
            rerun.experiment_result.time_outs.entry(tool.clone()).or_insert_with(|| Vec::new()).push((num_ops, num_fv, data_set, run, 1usize, InputMode::InOrder));
            println!(" Time out");
            runresults.add_result(None);
        }
    }
    rerun.add_result(runresults);
}

pub fn run_timely(name: String, rerun: &mut RerunableExperiment, num_ops: usize, num_fv: usize, run: usize, data_set: usize, timeout: Duration, check_rate: u64) {
    let path_to_formula = format!("{name}.mfotl");
    let path_to_sig = format!("{name}.sig");
    for mode in rerun.experiment_data.data_setup.input_modes.clone() {
        for worker in rerun.experiment_data.data_setup.number_of_workers.clone() {
            let _ = Command::new(PATH_TO_TIMELYMON).arg("-h").output();
            let mut runresults = RunResult {
                tool: Tools::TimelyMon,
                id: RunParameters::Mode(num_ops, num_fv, run, data_set, worker),
                order: mode.clone(),
                runs: vec![],
            };

            for _ in 0..rerun.experiment_data.data_setup.number_of_runs_per_setting {
                let input_file = match mode {
                    InputMode::InOrder => &*format!("{name}_{data_set}.csv"),
                    InputMode::OooTuple => &*format!("{name}_{data_set}_ooo_tuple.csv"),
                    InputMode::OooEpoch => &*format!("{name}_{data_set}_ooo_epoch.csv"),
                    InputMode::Delay => &*format!("{name}_{data_set}_delay.csv"),
                    InputMode::Reverse => &*format!("{name}_{data_set}_reverse.csv"),
                };
                // run timely over command line
                let (binding, binding1) = (&*format!("{name}_result_timely_{data_set}_{mode}.csv"),  &*format!("{worker}"));
                let timely_args = vec![
                    &*path_to_formula, input_file, "--sig-file", &*path_to_sig, "-m", "0",
                    "-o", binding, "-w", binding1
                ];

                let start = Instant::now();
                let mut child = match Command::new(PATH_TO_TIMELYMON).args(&timely_args)
                    .stdout(Stdio::piped()).stderr(Stdio::piped()).spawn(){
                    Ok(c) => c,
                    Err(_) => panic!("failed to spawn Timely Thread"),
                };

                while start.elapsed() < timeout {
                    match child.try_wait() {
                        Ok(Some(_)) => { break },
                        Ok(None) => { sleep(Duration::from_millis(check_rate)); },
                        Err(e) => { panic!("failed at running TimelyMon {}", e); }
                    }
                }

                // todo timeout disqualify a tool setting for larger instances
                if let Ok(Some(_)) = child.try_wait() {
                    println!("Timely ==> Data: {data_set} Ops: {num_ops} fv: {num_fv} formula {run} worker: {worker} {mode}      {:?}", start.elapsed().as_micros() as usize);
                    runresults.add_result(Some(start.elapsed().as_micros() as usize));
                    if !verify_timely_result_print(format!("{name}_result_verimon_{data_set}"), format!("{name}_result_timely_{data_set}_{mode}.csv")) {
                        rerun.experiment_result.errors.entry(Tools::TimelyMon).or_insert_with(|| Vec::new()).push((num_ops, num_fv, data_set, run, worker, mode));
                        println!("Timely ==> ERROR in: Operators {num_ops} fv {num_fv} trace {data_set}  mode {mode} ==========================");
                    }
                } else {
                    let _ = child.kill();
                    let _ = child.wait();
                    rerun.experiment_result.time_outs.entry(Tools::TimelyMon).or_insert_with(|| Vec::new()).push((num_ops, num_fv, data_set, run, worker, mode));
                    println!("Timely ==> Data: {data_set} Ops: {num_ops} fv: {num_fv} formula {run} worker: {worker} {mode}      Time out xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx");
                    runresults.add_result(None);
                }
            }
            rerun.add_result(runresults);
        }
    }
}
