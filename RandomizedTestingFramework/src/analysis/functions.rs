use std::collections::HashMap;
use std::fs;
use itertools::Itertools;
use polars::frame::DataFrame;
use polars::prelude::{NamedFrom, PlSmallStr, Series};

use tabled::Table;
use monitor::tools::paths::PATH_TO_LOCAL_STORAGE;
use crate::analysis::data_types::{ExperimentResults, RunResultAggregator};
use crate::persist_experiments::data_types::PersistedExperimentMetaData;

pub fn single_run_analysis(res: ExperimentResults, time_out: usize) {
    // create a report
    struct NamedTable {
        num_ops: usize,
        length_data_set: usize,
        table: Table
    }

    struct NamedDataFrame {
        num_ops: usize,
        length_data_set: usize,
        frame: DataFrame
    }

    // one table per operator and data set setting
    let mut frames: Vec<NamedDataFrame> = vec![];
    let mut grouped_by_size_and_op = HashMap::new();
    for run in res.raw_results.clone() {
        grouped_by_size_and_op
            .entry(run.id.clone().data_set()).or_insert(HashMap::new())
            .entry(run.id.clone().num_ops()).or_insert(Vec::new()).push(run);
    }

    let mut data_set_sizes = grouped_by_size_and_op.keys();
    for kez in data_set_sizes.sorted() {
        let sub_map = grouped_by_size_and_op.get(kez).unwrap();
        let ops_num = sub_map.keys();
        for key in ops_num.sorted() {
            let mut tmp_data_frame = DataFrame::empty();
            // group tools by name and input order
            let mut aggr_tool = HashMap::new();
            for raw in sub_map.get(key).unwrap() {
                let tool_name = raw.tool.clone();
                let order_type = raw.order.clone();
                aggr_tool
                    .entry(tool_name).or_insert(HashMap::new())
                    .entry(order_type).or_insert(Vec::new()).push(raw.clone());
            }

            let kkey = aggr_tool.keys();
            for key in kkey.sorted() {
                let inner_map = aggr_tool.get(key).unwrap();
                let order_key = inner_map.keys();
                for ke in order_key.sorted() {
                    let mut res = inner_map.get(ke).unwrap().clone();
                    res.sort_by_key(|run| run.id.clone().worker());
                    for (worker, grp) in &res.into_iter().group_by(|elem| elem.id.clone().worker()) {
                        let mut tmp_res: Vec<f64> = grp.into_iter().map(|g| g.clone().tainted_average(time_out)).collect();
                        let (min, max) = min_max_naive(tmp_res.clone()).unwrap();
                        let average: f64 = tmp_res.iter().sum::<f64>() / tmp_res.len() as f64;
                        tmp_res.append(&mut vec![min, max, average]);
                        let _ = tmp_data_frame.with_column(Series::new(PlSmallStr::from(format!("{key} {ke} {}", worker)), tmp_res));
                    }
                }
            }

            let _ = tmp_data_frame.with_column(Series::new(PlSmallStr::from(format!("Min")), row_min(tmp_data_frame.clone())));
            let _ = tmp_data_frame.with_column(Series::new(PlSmallStr::from(format!("Max")), row_max(tmp_data_frame.clone())));
            let _ = tmp_data_frame.with_column(Series::new(PlSmallStr::from(format!("Avg")), row_avg(tmp_data_frame.clone())));

            // sort by worker
            frames.push(NamedDataFrame { num_ops: *key, length_data_set: *kez, frame: tmp_data_frame                         })
        }
    }

    for t in frames {
        println!("Operators {} with {} Time-Points\n{:?}", t.num_ops, t.length_data_set, t.frame);
    }

    // scalability plots per formula over different data sets sizes
}

pub fn multiple_run_analysis(res: ExperimentResults, previous_results: &mut Vec<(PersistedExperimentMetaData, ExperimentResults)>, time_out: usize) {
    // todo forget the analysis via data frames and spent the effort on Tabled not Polaris for representation, to all compuations
    // on vectors, rather create more expressive data types

    // multiple run scalability
    // sort previous runs by unix_time_stamp
    previous_results.sort_by_key(|(_, res)| res.run_time_stamp);
    for (meta_data, prev_sub_res) in previous_results.iter() {
        println!("{:?}", prev_sub_res.run_time_stamp);
        //prev_sub_res.raw_results
    }
    // process res.raw_run
    let mut aggr_by_formula_dataset_tool_mode_worker = HashMap::new();
    for raw in res.raw_results {
        aggr_by_formula_dataset_tool_mode_worker
            .entry(raw.id.clone().formula_num()).or_insert(HashMap::new())
            .entry(raw.id.clone().data_set()).or_insert(HashMap::new())
            .entry(raw.id.clone().num_fv()).or_insert(HashMap::new())
            .entry(raw.order).or_insert(HashMap::new())
            .entry(raw.tool).or_insert(HashMap::new())
            .entry(raw.id.clone().worker()).or_insert(Vec::new())
            .push(raw);
    }

    let mut keys_formula = aggr_by_formula_dataset_tool_mode_worker.keys();
    for formula_key in keys_formula.sorted() {

        let mut data_set_size_map = aggr_by_formula_dataset_tool_mode_worker.get(formula_key).unwrap();
        let keys_data_set = data_set_size_map.keys();
        for data_set_key in keys_data_set.sorted() {

            let mut free_variable_map = data_set_size_map.get(data_set_key).unwrap();
            let keys_fv = free_variable_map.keys();
            for fv_key in keys_fv.sorted() {

                let mut input_order_map = free_variable_map.get(fv_key).unwrap();
                let keys_order = input_order_map.keys();
                for order_key in keys_order.sorted() {

                    let mut tools_map = input_order_map.get(order_key).unwrap();
                    let keys_tools = tools_map.keys();
                    for tool_key in keys_tools.sorted() {

                        let mut worker_map = tools_map.get(tool_key).unwrap();
                        let keys_worker = worker_map.keys();
                        for worker_key in keys_worker.sorted() {
                            let raw_result = worker_map.get(worker_key).unwrap();
                            println!("\nVec Raw result {:?}\n", raw_result);
                        }
                    }
                }
            }
        }
    }
}





pub fn create_data_base(run_name: String, prev_results: &mut Vec<(PersistedExperimentMetaData, ExperimentResults)>) {
    let file_format = format!("{PATH_TO_LOCAL_STORAGE}/{run_name}.results.csv");
    let _ = fs::remove_file(file_format.clone());
    for (meta_data, results) in prev_results.iter_mut() {
        let x = results.to_csv(meta_data.clone());
        let _ = fs::write(file_format.clone(), x.join("\n"));
    }
}












fn min_max_naive(values: Vec<f64>) -> Option<(f64, f64)> {
    if values.is_empty() { return None; }
    let mut min = values[0];
    let mut max = values[0];
    for &value in values.iter() {
        if value < min { min = value; }
        if value > max { max = value; }
    }
    Some((min, max))
}

fn row_min(df: DataFrame) -> Vec<f64> {
    let columns = df.get_columns().iter().map(|s| s.f64().unwrap()).collect::<Vec<_>>();
    (0..(df.height()))
        .map(|row_idx| {
            let row = columns.iter().map(|col| col.get(row_idx).unwrap_or(f64::NAN)).collect::<Vec<f64>>();
            let (min,_) = min_max_naive(row.clone()).unwrap();
            min }).collect()
}

fn row_max(df: DataFrame) -> Vec<f64> {
    let columns = df.get_columns().iter().map(|s| s.f64().unwrap()).collect::<Vec<_>>();
    (0..(df.height()))
        .map(|row_idx| {
            let row = columns.iter().map(|col| col.get(row_idx).unwrap_or(f64::NAN)).collect::<Vec<f64>>();
            let (_, max) = min_max_naive(row.clone()).unwrap();
            max }).collect()
}

fn row_avg(df: DataFrame) -> Vec<f64> {
    let columns = df.get_columns().iter().map(|s| s.f64().unwrap()).collect::<Vec<_>>();
    (0..(df.height())).
        map(|row_idx| {
            let row = columns.iter()
                .map(|col| col.get(row_idx).unwrap_or(f64::NAN)).collect::<Vec<f64>>()
                .iter().sum::<f64>();
            row / columns.len() as f64 }).collect()
}