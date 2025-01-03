use std::collections::{HashMap, HashSet};
use std::ops::Range;
use crate::types::Valuation;
use crate::operators::data_structures::partial_sequence::{SatisfactionDs};
use crate::parser::formula_syntax_tree::Constant;

pub fn deduplicated_output(vals : Vec<(usize, Vec<Constant>)>, results : &mut HashMap<usize, Vec<Valuation>>, unique_res : &mut HashMap<usize, HashSet<Vec<Constant>>>) {
    for (tp_tmp, sat) in vals {
        let has_tp = unique_res.contains_key(&tp_tmp);
        let is_in_set = if has_tp { unique_res.entry(tp_tmp).or_default().contains(&sat) } else { false };
        if !is_in_set {
            results.entry(tp_tmp)
                .or_insert(Vec::new())
                .push(sat.clone());
            unique_res.entry(tp_tmp).or_default().insert(sat.clone());
        }
    }
}

pub fn not_deduplicated_output(vals : Vec<(usize, Vec<Constant>)>, results : &mut HashMap<usize, Vec<Valuation>>, _unique_res : &mut HashMap<usize, HashSet<Vec<Constant>>>) {
    for (tp_tmp, sat) in vals {
        results.entry(tp_tmp)
            .or_insert(Vec::new())
            .push(sat.clone());
    }
}

pub fn stream_out_range(vals : Vec<Range<usize>>, tuple: Vec<Constant>, results : &mut HashMap<usize, Vec<Valuation>>) {
    for tp_tmp in vals {
        for tp in tp_tmp {
            results.entry(tp).or_insert(Vec::new()).push(tuple.clone());
        }
    }
}
pub fn build_range(range: Range<usize>, tp: usize) -> Range<usize> {
    if tp < range.end {
        tp..range.end
    } else if tp > range.end {
        range.start..tp
    } else {
        range
    }
}