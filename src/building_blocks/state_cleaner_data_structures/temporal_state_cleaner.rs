use std::collections::hash_map::Entry;
use std::collections::HashMap;
use crate::building_blocks::shared::{max_opt, min_opt};
use crate::building_blocks::stats_data_structures::range_stats::RangeStats;
use crate::building_blocks::stats_data_structures::sequence_stats::SequenceStats;

use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::future_temporal::future_shared_functionalities::safe_cut_off;

use crate::types::{TDataTime, Valuation};
use crate::types::TDataTime::TimePoint;

pub struct TemporalStateCleanerSpecial {
    notified_until: Option<usize>,
    lowest_time_point: Option<usize>,
    highest_time_point: Option<usize>,
    state_aggregator: RangeStats,
    adaptation_threshold: f64
}

impl TemporalStateCleanerSpecial {
    pub fn init(minimal_percentage_of_outdated: f64, update_step: f64) -> Self {
        Self {
            notified_until: None, lowest_time_point: None,
            highest_time_point: None, state_aggregator: RangeStats::init(minimal_percentage_of_outdated, update_step),
            adaptation_threshold: 0.75
        }
    }

    pub fn set_adaptation_threshold(&mut self, threshold: f64) {
        self.adaptation_threshold = threshold;
    }

    pub fn register_remove(&mut self) { self.state_aggregator.register_remove() }
    pub fn register_modified(&mut self) { self.state_aggregator.register_modified() }
    pub fn register_nothing(&mut self) { self.state_aggregator.register_nothing() }

    pub fn dynamic_adapting(&mut self) {
        let use_ful_work = self.state_aggregator.modified() + self.state_aggregator.removed();
        let use_less_work = self.state_aggregator.nothing();
        let total_num_operations = use_less_work + use_ful_work;

        if total_num_operations == 0 { return; }

        if use_ful_work == total_num_operations {
            // all useful ==> reduce threshold
            self.state_aggregator.decrement_minimal_percentage();
        } else if use_less_work == total_num_operations {
            // all useless ==> increase threshold
            self.state_aggregator.increment_minimal_percentage();
        } else {
            // mixed decide increase or decrease
            let ratio_use_less = use_less_work as f64 / total_num_operations as f64;
            let ratio_use_ful = use_ful_work as f64 / total_num_operations as f64;

            // dynamically adapt the adaptation threshold itself based on the moving average of ratios
            self.adaptation_threshold = (self.adaptation_threshold * 0.9) + (ratio_use_ful * 0.1);

            // bound the threshold to reasonable limits (e.g., between 0.5 and 0.95)
            self.adaptation_threshold = self.adaptation_threshold.clamp(0.5, 0.95);

            // only update the threshold if
            if ratio_use_less > self.adaptation_threshold { self.state_aggregator.increment_minimal_percentage(); }
            if ratio_use_ful > self.adaptation_threshold { self.state_aggregator.decrement_minimal_percentage(); }
        }
    }

    pub fn insert_range(&mut self, new_min: usize, new_max: usize, n: usize) {
        self.state_aggregator.add_range(new_min as f64, new_max as f64, n)
    }

    pub fn update_range(&mut self, old_min: usize, old_max: usize, new_min: usize, new_max: usize, old_n: usize, new_n: usize) {
        self.state_aggregator.update_range(old_min as f64, old_max as f64, new_min as f64, new_max as f64, old_n, new_n)
    }

    pub fn register_time(self: &mut Self, time_point: TDataTime) {
        if let TimePoint(time_point) = time_point {
            self.lowest_time_point = min_opt(self.lowest_time_point, time_point);
            self.highest_time_point = max_opt(self.highest_time_point, time_point);
        }
    }

    pub fn highest_tp_to_clean_up_future(self: &mut Self, frontier: Vec<Option<&TDataTime>>, upper_bound: usize, obs_seq: &mut ObservationSequence) -> Option<usize> {
        fn _inner(nu: Option<usize>, new: usize) -> bool { match nu { None => false, Some(old) => new <= old } }

        if frontier.is_empty() { return None }
        let new_high = if let Some(val) = get_new_highest_special(frontier, self.highest_time_point) { val } else { return None };

        if _inner(self.notified_until, new_high) { None } else {
            if let Some(safe_tp) = safe_cut_off(new_high, upper_bound, obs_seq) {
                self.notified_until = Some(safe_tp);
                if !verdict_range_stats(&mut self.state_aggregator, safe_tp) { None } else {
                    reset_special(self);
                    Some(safe_tp)
                }
            } else { None }
        }
    }

    pub fn highest_tp_to_clean_up_past(self: &mut Self, frontier: Vec<Option<&TDataTime>>) -> Option<usize> {
        fn _inner(nu: Option<usize>, new: usize) -> bool { match nu { None => false, Some(old) => new <= old } }

        let new_high = if let Some(val) = get_new_highest_special(frontier, self.highest_time_point) { val } else { return None };

        if _inner(self.notified_until, new_high) { None } else {
            self.notified_until = Some(new_high);
            if !verdict_range_stats(&mut self.state_aggregator, new_high) { None } else {
                reset_special(self);
                Some(new_high)
            }
        }
    }
}

fn get_new_highest_special(frontier: Vec<Option<&TDataTime>>, highest_time_point: Option<usize>) -> Option<usize> {
    if frontier.iter().all(|x| x.is_none()) { highest_time_point } else {
        let tps = frontier.iter()
            .filter(|opt| opt.is_some())
            .map(|front| front.unwrap().unwrap())
            .collect::<Vec<usize>>();
        let new_min = *tps.iter().min().unwrap();
        if new_min == 0 { return None }
        Some(new_min-1)
    }
}

fn reset_special(stc: &mut TemporalStateCleanerSpecial) {
    stc.state_aggregator = RangeStats::init(stc.state_aggregator.get_minimal_percentage(), stc.state_aggregator.get_update_step());
}

fn verdict_range_stats(state_aggregator: &mut RangeStats, highest_elapsed: usize) -> bool {
    let mean_min_val = state_aggregator.mean_min();
    if mean_min_val > highest_elapsed as f64 { return false }

    let mean_max_val = state_aggregator.mean_max();
    if mean_max_val == mean_min_val { return false }

    let percentage_above_threshold_tmp = (highest_elapsed as f64 - mean_min_val / mean_max_val - mean_min_val) * 0.01f64;
    percentage_above_threshold_tmp > state_aggregator.get_minimal_percentage()
}



pub struct TemporalStateCleanerGeneral {
    notified_until: Option<usize>,
    lowest_time_point: Option<usize>,
    highest_time_point: Option<usize>,
    pub state_aggregators: HashMap<Valuation, (RangeStats, SequenceStats)>,
    minimal_percentage_of_outdated: f64,
    clean_up_threshold: f64,
    update_step: f64
}


impl TemporalStateCleanerGeneral {
    pub fn init(minimal_percentage_of_outdated: f64, update_step: f64, threshold: f64) -> Self {
        Self {
            notified_until: None, lowest_time_point: None,
            highest_time_point: None, state_aggregators: HashMap::new(),
            minimal_percentage_of_outdated, clean_up_threshold: threshold, update_step
        }
    }

    pub fn get_mut(&mut self, valuation: &Valuation) -> &mut RangeStats {
        if self.state_aggregators.get_mut(valuation).is_none() { println!("XXX {:?}", valuation) }
        &mut self.state_aggregators.get_mut(valuation).unwrap().0
    }

    pub fn register_alpha(&mut self, valuation: Valuation) {
        if let Entry::Vacant(entry) = self.state_aggregators.entry(valuation) {
            let _ = entry.insert((RangeStats::init(self.minimal_percentage_of_outdated, self.update_step), SequenceStats::init()));
        }
    }

    pub fn update_time(&mut self, valuation: Valuation, old_vals: (Vec<usize>, Vec<usize>, Vec<usize>), new_vals: (Vec<usize>, Vec<usize>, Vec<usize>)) {
        let (sub_range, _) = self.state_aggregators.get_mut(&valuation).unwrap();

        let (old_min, old_max, old_len) = old_vals;
        let (new_min, new_max, new_len) = new_vals;

        for i in 0..old_min.len() {
            sub_range.update_range(old_min[i] as f64, old_max[i] as f64, new_min[i] as f64,
                                   new_max[i] as f64, old_len[i], new_len[i]);
        }
    }

    pub fn update_alpha(&mut self, valuation: Valuation, old_vals: (Vec<usize>, Vec<usize>, Vec<usize>), new_vals: (Vec<usize>, Vec<usize>, Vec<usize>), gap: Option<usize>) {
        let (sub_range, pseq_range) = self.state_aggregators.get_mut(&valuation).unwrap();
        let (old_min, old_max, old_len) = old_vals;
        let (new_min, new_max, new_len) = new_vals;

        for i in 0..old_min.len() {
            sub_range.update_range(old_min[i] as f64, old_max[i] as f64, new_min[i] as f64,
                                   new_max[i] as f64, old_len[i], new_len[i]);
        }
        pseq_range.update_sequence(gap);
    }

    pub fn register_time(self: &mut Self, time_point: TDataTime) {
        if let TimePoint(time_point) = time_point {
            self.lowest_time_point = min_opt(self.lowest_time_point, time_point);
            self.highest_time_point = max_opt(self.highest_time_point, time_point);
        }
    }

    pub fn update_beta(&mut self, valuation: Valuation, old_vals: (usize, usize, usize), new_vals: (usize, usize, usize)) {
        let (sub_range, _) = self.state_aggregators.get_mut(&valuation).unwrap();
        sub_range.update_range(old_vals.0 as f64, old_vals.1 as f64, new_vals.0 as f64, new_vals.1 as f64, old_vals.2, new_vals.2)
    }

    /*pub fn register_remove(&mut self) { self.state_aggregator.register_remove() }
    pub fn register_modified(&mut self) { self.state_aggregator.register_modified() }
    pub fn register_nothing(&mut self) { self.state_aggregator.register_nothing() }*/

    pub fn highest_tp_to_clean_up_past(self: &mut Self, frontier: Vec<Option<&TDataTime>>) -> Option<(usize, Vec<Valuation>)> {
        fn _inner(nu: Option<usize>, new: usize) -> bool { match nu { None => false, Some(old) => new <= old } }

        let new_high = if let Some(val) = get_new_highest_special(frontier, self.highest_time_point) { val } else { return None };
        return if _inner(self.notified_until, new_high) { None } else {
            self.notified_until = Some(new_high);
            if let Some(to_reset) = verdict_general(self, new_high) {
                reset_general(self, to_reset.clone());
                Some((new_high, to_reset))
            } else { None }
        }
    }

    pub fn highest_tp_to_clean_up_future(self: &mut Self, frontier: Vec<Option<&TDataTime>>, upper_bound: usize, obs_seq: &mut ObservationSequence) -> Option<(usize, Vec<Valuation>)> {
        fn _inner(nu: Option<usize>, new: usize) -> bool { match nu { None => false, Some(old) => new <= old } }

        if frontier.is_empty() { return None }
        let new_high = if let Some(val) = get_new_highest_special(frontier, self.highest_time_point) { val } else { return None };

        return if _inner(self.notified_until, new_high) { None } else {
            if let Some(safe_tp) = safe_cut_off(new_high, upper_bound, obs_seq) {
                self.notified_until = Some(safe_tp);
                if let Some(to_reset) = verdict_general(self, new_high) {
                    reset_general(self, to_reset.clone());
                    Some((new_high, to_reset))
                } else { None }
            } else { None }
        }
    }
}

fn verdict_general(tsc: &mut TemporalStateCleanerGeneral, cut_off: usize) -> Option<Vec<Valuation>> {
    let mut to_remove = Vec::new();
    for (a_valuation, (range_stats, pseq_stats)) in tsc.state_aggregators.iter_mut() {
        let (has_gap, gap_pct) = pseq_stats.has_gap_below(cut_off, range_stats.mean_min(), range_stats.mean_max());
        let seqs_verdict = has_gap && gap_pct > range_stats.get_minimal_percentage();

        let range_verdict = verdict_range_stats(range_stats, cut_off);
        if range_verdict || seqs_verdict { to_remove.push(a_valuation.clone()) }
    }

    if tsc.state_aggregators.len() > 0 && (to_remove.len() / tsc.state_aggregators.len()) as f64 > tsc.clean_up_threshold { Some(to_remove) } else { None }
}

fn reset_general(tsc: &mut TemporalStateCleanerGeneral, to_reset: Vec<Valuation>) {
    for key in to_reset.iter() {
        let (lhs, rhs) = tsc.state_aggregators.get_mut(key).unwrap();
        lhs.reset();
        rhs.reset();
    }
}