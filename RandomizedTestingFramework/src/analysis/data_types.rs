use std::collections::HashMap;
use itertools::Itertools;
use ooomonitor::tools::shared_types::InputMode;
use crate::analysis::data_types::TaintedResult::{TimeOutFree, TimeOutIncluded};
use crate::data_types::Tools;
use serde::{Serialize, Deserialize};
use crate::persist_experiments::data_types::PersistedExperimentMetaData;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum RunParameters {
    // number of operators, free variables, file number, data set, worker
    Mode(usize, usize, usize, usize, usize)
}

impl RunParameters {
    pub(crate) fn num_ops(self) -> usize {
        match self { RunParameters::Mode(num, _, _, _, _) => {num} }
    }

    pub(crate) fn num_fv(self) -> usize {
        match self { RunParameters::Mode(_, num, _, _, _) => {num} }
    }

    pub(crate) fn formula_num(self) -> usize {
        match self { RunParameters::Mode(_, _,num, _, _) => {num} }
    }

    pub(crate) fn data_set(self) -> usize {
        match self { RunParameters::Mode(_, _, _, num, _) => {num} }
    }

    pub(crate) fn worker(self) -> usize {
        match self { RunParameters::Mode(_, _, _, _, num) => {num} }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunResult {
    pub tool: Tools,
    pub id: RunParameters,
    pub order: InputMode,
    pub runs: Vec<Option<usize>>
}

impl RunResult {
    pub fn to_csv(&mut self, meta: PersistedExperimentMetaData) -> Option<String> {
        if self.runs.iter().all(|x| x.is_none()) { None } else {
            // tool order dataset fv ops worker id vals
            Some(format!("{};{};{:?};{};{};{};{};{};{:?}", meta.git_summaries.get(&self.tool).unwrap(), self.tool.to_string(), self.order,
                    self.id.clone().data_set(), self.id.clone().num_fv(), self.id.clone().num_ops(),
                    self.id.clone().worker(), self.id.clone().formula_num(),
                    self.runs
            ))
        }
    }
}


#[derive(PartialEq, Debug)]
pub enum TaintedResult {
    TimeOutFree(f64),
    TimeOutIncluded(usize, Option<f64>)
}

impl TaintedResult {
    pub fn to_string(self) -> String {
        match self {
            TimeOutFree(x) => format!("Time out free {x}"),
            TimeOutIncluded(x, y) => format!("{x} Time outs, tainted average {:?}", y)
        }
    }
}

pub trait RunResultAggregator {
    fn add_result(&mut self, opt: Option<usize>);
    fn all_runs(&mut self) -> Vec<Option<usize>>;
    fn min(&mut self) -> Option<usize>;
    fn max(&mut self) -> Option<usize>;
    fn average(&mut self) -> TaintedResult;
    fn tainted_average(&mut self, default_val: usize) -> f64;
    fn median(&mut self) -> TaintedResult;
    fn standard_deviation(&mut self) -> TaintedResult;
}

impl RunResultAggregator for RunResult {
    fn add_result(&mut self, opt: Option<usize>) { self.runs.push(opt) }

    fn all_runs(&mut self) -> Vec<Option<usize>> { self.runs.clone() }

    fn min(&mut self) -> Option<usize> {
        self.runs.clone().iter()
            .filter(|opt| opt.is_some())
            .map(|x| x.unwrap())
            .min()
    }

    fn max(&mut self) -> Option<usize> {
        self.runs.clone().iter()
            .filter(|opt| opt.is_some())
            .map(|x| x.unwrap())
            .max()
    }

    fn average(&mut self) -> TaintedResult {
        let time_outs = *self.runs.iter().counts().entry(&None).or_default();
        let somes = self.runs.iter().filter(|opt| opt.is_some())
            .collect::<Vec<&Option<usize>>>();
        let num_elems = somes.len() as f64;
        let nums = somes.iter().map(|x| x.unwrap()).collect::<Vec<usize>>();
        let nums = nums.iter().sum::<usize>() as f64;

        if time_outs == 0 {
            TimeOutFree(nums / num_elems)
        } else {
            if time_outs == self.runs.len() {
                TimeOutIncluded(time_outs, None)
            } else {
                TimeOutIncluded(time_outs, Some(nums / num_elems))
            }
        }
    }

    fn tainted_average(&mut self, default_val: usize) -> f64 {
        let nums: Vec<usize> = self.runs.iter().map(|x| {
            match x {
                None => default_val,
                Some(x) => *x
            }

        }).collect();

        let sum: usize = nums.iter().sum();
        sum as f64 / nums.len() as f64
    }

    fn median(&mut self) -> TaintedResult {
        let time_outs = *self.runs.iter().counts().entry(&None).or_default();
        let mut somes = self.runs.iter().filter(|opt| opt.is_some())
            .map(|x| x.unwrap()).collect::<Vec<usize>>();

        if somes.is_empty() {
            TimeOutIncluded(time_outs, None)
        } else if somes.len() == 1 {
            TimeOutFree(somes[0] as f64)
        } else {
            somes.sort();

            let s_len = somes.len();
            let median = if somes.len() % 2 == 0 {
                ((somes[(s_len/2)-1] + somes[(s_len)/2]) / 2) as f64
            } else {
                somes[(s_len-1)/2] as f64
            };

            if time_outs == 0 {
                TimeOutFree(median)
            } else {
                TimeOutIncluded(time_outs, Some(median))
            }
        }
    }

    fn standard_deviation(&mut self) -> TaintedResult {
        let time_outs = *self.runs.iter().counts().entry(&None).or_default();
        let mut somes = self.runs.iter().filter(|opt| opt.is_some())
            .map(|x| x.unwrap()).collect::<Vec<usize>>();


        if somes.len() < 2 || time_outs == self.runs.len() {
            return TimeOutIncluded(time_outs, None)
        }

        let sum: usize = somes.iter().sum();
        let mean = sum as f64 / somes.len() as f64;

        let variance = somes.iter()
            .map(|&x| {
                let diff = x as f64 - mean;
                diff * diff
            })
            .sum::<f64>() / (somes.len() - 1) as f64;

        if time_outs == 0 {
            TimeOutFree(variance.sqrt())
        } else {
            TimeOutIncluded(time_outs, Some(variance.sqrt()))
        }
    }
}

#[derive(Serialize, Deserialize, Clone)]
pub struct ExperimentResults {
    pub(crate) run_time_stamp: usize,
    // consider add the git version as String, unify the order of parameters and parse a vector of csv lines pack to Experiment results
    pub(crate) errors: HashMap<Tools, Vec<(usize, usize, usize, usize, usize, InputMode)>>,
    pub(crate) time_outs: HashMap<Tools, Vec<(usize, usize, usize, usize, usize, InputMode)>>,
    pub(crate) raw_results: Vec<RunResult>,
}

impl ExperimentResults {
    pub fn to_csv(&mut self, meta: PersistedExperimentMetaData) -> Vec<String> {
        let mut vals : Vec<String> = self.raw_results.iter_mut()
            .map(|x| x.to_csv(meta.clone()))
            .filter(|x| x.is_some())
            .map(|x| format!("{};{}", self.run_time_stamp, x.unwrap())).collect();

        let mut errors: Vec<String> = self.errors.iter().flat_map(|(t, vals)| {
            vals.iter().map(|val |
                format!("{};{};{};{:?};{};{};{};{};{};{:?}", self.run_time_stamp, meta.git_summaries.get(t).unwrap(), t,
                        val.5, val.2, val.1, val.0, val.4, val.3, format!("ERROR"))).collect::<Vec<String>>()
        }).collect();
        let mut time_out: Vec<String> = self.time_outs.iter().flat_map(|(t, vals)| {
            vals.iter().map(|val |
                format!("{};{};{};{:?};{};{};{};{};{};{:?}", self.run_time_stamp, meta.git_summaries.get(t).unwrap(), t,
                        val.5, val.2, val.1, val.0, val.4, val.3, format!("TIMEOUT"))).collect::<Vec<String>>()
        }).collect();

        vals.append(&mut errors);
        vals.append(&mut time_out);
        vals
    }

    pub fn to_experiment_results(raw_lines: Vec<String>) -> Self {
        todo!()
    }
}

// todo given a vector of ExperimentResults and a setting, find all RunResults and compare

enum ToolResult { Empty, Values(Vec<Option<usize>>) }



pub struct MultipleRunsAggregator {
    // probably not
    data_set_size: usize,
    free_variables: usize,
    formula_num: usize,
    worker: usize,
    results: Vec<Vec<(Tools, Vec<Option<usize>>)>>,

    avgs: Vec<f64>,
    mins: Vec<usize>,
    maxs: Vec<usize>,
    index_min: usize,
    index_max: usize,
}

pub struct ExperimentContainer {
    // combining a collection of VersionRunContainer

    // tbd format

    // must support combined run analysis and  global visual representation
}

pub struct VersionRunContainer {
    // structural representation of all data that was stored in single run_experiments

    // commit meta data of all used tools
    // settings and values

    // must support run analysis, and give local highlighting hints
}

pub struct SingleSettingContainer {

}
pub struct SingleRunContainer {
    // store the results of a single run such as timely reverse 3 workers formula 4
}

//todo change analysis not only visually, report improvements and digression