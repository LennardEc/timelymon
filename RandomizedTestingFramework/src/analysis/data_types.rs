use std::collections::HashMap;
use itertools::Itertools;
use monitor::tools::shared_types::InputMode;
use crate::analysis::data_types::TaintedResult::{TimeOutFree, TimeOutIncluded};
use crate::data_types::Tools;
use serde::{Serialize, Deserialize};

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
    pub(crate) errors: HashMap<Tools, Vec<(usize, usize, usize, usize, usize, InputMode)>>,
    pub(crate) time_outs: HashMap<Tools, Vec<(usize, usize, usize, usize, usize, InputMode)>>,
    pub(crate) raw_results: Vec<RunResult>,
}

enum ToolResult { Empty, Values(Vec<Option<usize>>) }



pub struct MultipleRunsAggregator {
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

pub struct VersionRunContainer {
    // structural representation
}