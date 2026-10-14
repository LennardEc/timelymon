use crate::building_blocks::shared::{max_opt, min_opt};
use crate::building_blocks::stats_data_structures::range_stats::RangeStats;
use std::collections::hash_map::Entry;
use crate::building_blocks::fast_hash::FastMap as HashMap;

use crate::operators::data_structures::observation_sequence::ObservationSequence;
use crate::operators::future_temporal::future_shared_functionalities::safe_cut_off;
use crate::parser::formula_syntax_tree::Constant;
use crate::types::{TDataTime, Valuation};

/// Where a clean-up rule reports what it did: the statistics trigger of the
/// operators that still use it, or nowhere on the due-point path.
pub trait CleanUpReport {
    fn register_remove(&mut self);
    fn register_modified(&mut self);
    fn register_nothing(&mut self);
    fn insert_range(&mut self, new_min: usize, new_max: usize, n: usize);
}

impl CleanUpReport for TemporalStateCleanerSpecial {
    fn register_remove(&mut self) {
        TemporalStateCleanerSpecial::register_remove(self)
    }
    fn register_modified(&mut self) {
        TemporalStateCleanerSpecial::register_modified(self)
    }
    fn register_nothing(&mut self) {
        TemporalStateCleanerSpecial::register_nothing(self)
    }
    fn insert_range(&mut self, new_min: usize, new_max: usize, n: usize) {
        TemporalStateCleanerSpecial::insert_range(self, new_min, new_max, n)
    }
}

/// No statistics: rules applied at due points report nothing.
pub struct NoReport;

impl CleanUpReport for NoReport {
    fn register_remove(&mut self) {}
    fn register_modified(&mut self) {}
    fn register_nothing(&mut self) {}
    fn insert_range(&mut self, _new_min: usize, _new_max: usize, _n: usize) {}
}

pub struct TemporalStateCleanerSpecial {
    notified_until: Option<usize>,
    lowest_time_point: Option<usize>,
    highest_time_point: Option<usize>,
    state_aggregator: RangeStats,
    adaptation_threshold: f64,
}

impl TemporalStateCleanerSpecial {
    pub fn init(minimal_percentage_of_outdated: f64, update_step: f64) -> Self {
        Self {
            notified_until: None,
            lowest_time_point: None,
            highest_time_point: None,
            state_aggregator: RangeStats::init(minimal_percentage_of_outdated, update_step),
            adaptation_threshold: 0.75,
        }
    }

    pub fn set_adaptation_threshold(&mut self, threshold: f64) {
        self.adaptation_threshold = threshold;
    }

    pub fn register_remove(&mut self) {
        self.state_aggregator.register_remove()
    }
    pub fn register_modified(&mut self) {
        self.state_aggregator.register_modified()
    }
    pub fn register_nothing(&mut self) {
        self.state_aggregator.register_nothing()
    }

    pub fn dynamic_adapting(&mut self) {
        let use_ful_work = self.state_aggregator.modified() + self.state_aggregator.removed();
        let use_less_work = self.state_aggregator.nothing();
        let total_num_operations = use_less_work + use_ful_work;

        if total_num_operations == 0 {
            return;
        }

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
            if ratio_use_less > self.adaptation_threshold {
                self.state_aggregator.increment_minimal_percentage();
            }
            if ratio_use_ful > self.adaptation_threshold {
                self.state_aggregator.decrement_minimal_percentage();
            }
        }
    }

    pub fn insert_range(&mut self, new_min: usize, new_max: usize, n: usize) {
        self.state_aggregator
            .add_range(new_min as f64, new_max as f64, n)
    }

    /// True iff the aggregator is fresh/reset (RangeStats' num_ranges == 0
    /// seeding branch). Consumed by once_finite's seed-repair; keep the two
    /// cross-referenced.
    pub fn is_reset(&self) -> bool {
        self.state_aggregator.is_empty()
    }

    pub fn update_range(
        &mut self,
        old_min: usize,
        old_max: usize,
        new_min: usize,
        new_max: usize,
        old_n: usize,
        new_n: usize,
    ) {
        self.state_aggregator.update_range(
            old_min as f64,
            old_max as f64,
            new_min as f64,
            new_max as f64,
            old_n,
            new_n,
        )
    }

    pub fn register_time(self: &mut Self, time_point: TDataTime) {
        // By bounds, not by variant: a covering stamp `Interval(lo, hi)` bounds
        // its payload, so `lo` feeds the low watermark and `hi` the high one.
        // For today's exact stamps lo == hi and this is the old behaviour; a
        // variant match would silently stop tracking the moment producers emit
        // covers, stalling the GC trigger and staling the EOS cut.
        if let Some((lo, hi)) = time_point.bounds() {
            self.lowest_time_point = min_opt(self.lowest_time_point, lo);
            self.highest_time_point = max_opt(self.highest_time_point, hi);
        }
    }

    pub fn highest_tp_to_clean_up_future(
        self: &mut Self,
        frontier: Vec<Option<TDataTime>>,
        upper_bound: usize,
        obs_seq: &mut ObservationSequence,
    ) -> Option<usize> {
        fn _inner(nu: Option<usize>, new: usize) -> bool {
            match nu {
                None => false,
                Some(old) => new <= old,
            }
        }

        if frontier.is_empty() {
            return None;
        }
        let new_high = if let Some(val) = get_new_highest_special(frontier, self.highest_time_point)
        {
            val
        } else {
            return None;
        };

        if _inner(self.notified_until, new_high) {
            None
        } else {
            if let Some(safe_tp) = safe_cut_off(new_high, upper_bound, obs_seq) {
                // Dedup marker is the FRONTIER (new_high) -- the guard compares
                // against new_high, and the past path stores new_high too. safe_tp
                // is the safe cleanup bound, which trails the frontier by the
                // window; storing it here made new_high > notified_until always
                // hold, so the skip never fired and the future cleaner re-scanned
                // on every activation. safe_tp is still used below as the actual
                // cleanup bound. GC-frequency only; no verdict change.
                self.notified_until = Some(new_high);
                if !verdict_range_stats(&mut self.state_aggregator, safe_tp) {
                    None
                } else {
                    reset_special(self);
                    Some(safe_tp)
                }
            } else {
                None
            }
        }
    }

    pub fn highest_tp_to_clean_up_past(
        self: &mut Self,
        frontier: Vec<Option<TDataTime>>,
    ) -> Option<usize> {
        fn _inner(nu: Option<usize>, new: usize) -> bool {
            match nu {
                None => false,
                Some(old) => new <= old,
            }
        }

        let new_high = if let Some(val) = get_new_highest_special(frontier, self.highest_time_point)
        {
            val
        } else {
            return None;
        };

        if _inner(self.notified_until, new_high) {
            None
        } else {
            self.notified_until = Some(new_high);
            if !verdict_range_stats(&mut self.state_aggregator, new_high) {
                None
            } else {
                reset_special(self);
                Some(new_high)
            }
        }
    }
}

fn get_new_highest_special(
    frontier: Vec<Option<TDataTime>>,
    highest_time_point: Option<usize>,
) -> Option<usize> {
    if frontier.iter().all(|x| x.is_none()) {
        highest_time_point
    } else {
        let tps = frontier
            .iter()
            .filter(|opt| opt.is_some())
            .map(|front| front.as_ref().unwrap().unwrap())
            .collect::<Vec<usize>>();
        let new_min = *tps.iter().min().unwrap();
        if new_min == 0 {
            return None;
        }
        Some(new_min - 1)
    }
}

fn reset_special(stc: &mut TemporalStateCleanerSpecial) {
    stc.state_aggregator = RangeStats::init(
        stc.state_aggregator.get_minimal_percentage(),
        stc.state_aggregator.get_update_step(),
    );
}

/// Adaptive GC trigger: fire when the fraction of the tracked mean state range
/// that already lies at-or-below the elapsed frontier exceeds the (adaptive)
/// `minimal_percentage_of_outdated` threshold:
///
///   outdated_fraction = (highest_elapsed - mean_min) / (mean_max - mean_min)
///
/// clamped to [0, 1]. Trigger-only: `true` merely ATTEMPTS a clean-up whose
/// safety comes from the frontier / safe_cut_off bounds computed by the caller,
/// so this function can never cause spurious verdicts; `false` only delays
/// reclamation.
fn verdict_range_stats(state_aggregator: &mut RangeStats, highest_elapsed: usize) -> bool {
    let (Some(mean_min_val), Some(mean_max_val)) =
        (state_aggregator.mean_min(), state_aggregator.mean_max())
    else {
        // No ranges tracked yet: nothing to reclaim.
        return false;
    };
    let highest_elapsed = highest_elapsed as f64;
    if mean_min_val > highest_elapsed {
        // Even the average range start is still live.
        return false;
    }

    if mean_max_val <= mean_min_val {
        // Degenerate (point-like) mean range with mean_min <= highest_elapsed:
        // on average the whole range is at or below the frontier, so treat it
        // as fully outdated instead of never firing (liveness: all-singleton
        // state would otherwise never be collected).
        return true;
    }

    let outdated_fraction =
        ((highest_elapsed - mean_min_val) / (mean_max_val - mean_min_val)).clamp(0.0, 1.0);
    outdated_fraction > state_aggregator.get_minimal_percentage()
}

pub struct TemporalStateCleanerGeneral {
    notified_until: Option<usize>,
    lowest_time_point: Option<usize>,
    highest_time_point: Option<usize>,
    state_aggregators: HashMap<Valuation, RangeStats>,
    minimal_percentage_of_outdated: f64,
    clean_up_threshold: f64,
    update_step: f64,
    adaptation_threshold: f64,
}

impl TemporalStateCleanerGeneral {
    pub fn init(minimal_percentage_of_outdated: f64, update_step: f64, threshold: f64) -> Self {
        Self {
            notified_until: None,
            lowest_time_point: None,
            highest_time_point: None,
            state_aggregators: HashMap::default(),
            minimal_percentage_of_outdated,
            clean_up_threshold: threshold,
            update_step,
            adaptation_threshold: 0.75,
        }
    }

    pub fn register_data(&mut self, valuation: Valuation) {
        if let Entry::Vacant(entry) = self.state_aggregators.entry(valuation) {
            let _ = entry.insert(RangeStats::init(
                self.minimal_percentage_of_outdated,
                self.update_step,
            ));
        }
    }

    pub fn remove_data(&mut self, valuation: &Valuation) {
        let _ = self.state_aggregators.remove(valuation);
    }

    pub fn dynamic_adapting(&mut self, key: Valuation) {
        println!("Dynamic adapting");
        let state_aggregator = self.state_aggregators.get_mut(&key).unwrap();

        let use_ful_work = state_aggregator.modified() + state_aggregator.removed();
        let use_less_work = state_aggregator.nothing();
        let total_num_operations = use_less_work + use_ful_work;

        if total_num_operations == 0 {
            return;
        }

        if use_ful_work == total_num_operations {
            // all useful ==> reduce threshold
            state_aggregator.decrement_minimal_percentage();
        } else if use_less_work == total_num_operations {
            // all useless ==> increase threshold
            state_aggregator.increment_minimal_percentage();
        } else {
            // mixed decide increase or decrease
            let ratio_use_less = use_less_work as f64 / total_num_operations as f64;
            let ratio_use_ful = use_ful_work as f64 / total_num_operations as f64;

            // dynamically adapt the adaptation threshold itself based on the moving average of ratios
            self.adaptation_threshold = (self.adaptation_threshold * 0.9) + (ratio_use_ful * 0.1);

            // bound the threshold to reasonable limits (e.g., between 0.5 and 0.95)
            self.adaptation_threshold = self.adaptation_threshold.clamp(0.5, 0.95);

            // only update the threshold if
            if ratio_use_less > self.adaptation_threshold {
                state_aggregator.increment_minimal_percentage();
            }
            if ratio_use_ful > self.adaptation_threshold {
                state_aggregator.decrement_minimal_percentage();
            }
        }
    }

    pub fn get_mut(&mut self, valuation: &Valuation) -> &mut RangeStats {
        if self.state_aggregators.contains_key(valuation) {
            self.state_aggregators.get_mut(valuation).unwrap()
        } else {
            self.register_data(valuation.clone());
            self.state_aggregators.get_mut(valuation).unwrap()
        }
    }

    pub fn update_information(
        &mut self,
        valuation: Vec<Constant>,
        old_vals: Vec<(usize, usize, usize)>,
        new_vals: Vec<(usize, usize, usize)>,
    ) {
        let sub_range = self.state_aggregators.get_mut(&valuation).unwrap();
        for i in 0..old_vals.len() {
            let (old_min, old_max, old_len) = old_vals[i];
            let (new_min, new_max, new_len) = new_vals[i];
            sub_range.update_range(
                old_min as f64,
                old_max as f64,
                new_min as f64,
                new_max as f64,
                old_len,
                new_len,
            );
        }
    }

    pub fn register_time(self: &mut Self, time_point: TDataTime) {
        // By bounds, not by variant: a covering stamp `Interval(lo, hi)` bounds
        // its payload, so `lo` feeds the low watermark and `hi` the high one.
        // For today's exact stamps lo == hi and this is the old behaviour; a
        // variant match would silently stop tracking the moment producers emit
        // covers, stalling the GC trigger and staling the EOS cut.
        if let Some((lo, hi)) = time_point.bounds() {
            self.lowest_time_point = min_opt(self.lowest_time_point, lo);
            self.highest_time_point = max_opt(self.highest_time_point, hi);
        }
    }

    pub fn highest_tp_to_clean_up_past(
        self: &mut Self,
        frontier: Vec<Option<TDataTime>>,
    ) -> Option<(usize, Vec<Valuation>)> {
        fn _inner(nu: Option<usize>, new: usize) -> bool {
            match nu {
                None => false,
                Some(old) => new <= old,
            }
        }

        let new_high = if let Some(val) = get_new_highest_special(frontier, self.highest_time_point)
        {
            val
        } else {
            return None;
        };
        if _inner(self.notified_until, new_high) {
            None
        } else {
            self.notified_until = Some(new_high);
            if let Some(to_reset) = verdict_general(self, new_high) {
                reset_general(self, to_reset.clone());
                Some((new_high, to_reset))
            } else {
                None
            }
        }
    }

    pub fn highest_tp_to_clean_up_future(
        self: &mut Self,
        frontier: Vec<Option<TDataTime>>,
        upper_bound: usize,
        obs_seq: &mut ObservationSequence,
    ) -> Option<(usize, Vec<Valuation>)> {
        fn _inner(nu: Option<usize>, new: usize) -> bool {
            match nu {
                None => false,
                Some(old) => new <= old,
            }
        }

        if frontier.is_empty() { return None; }
        let new_high = if let Some(val) =
            get_new_highest_special(frontier, self.highest_time_point) { val } else { return None; };

        if _inner(self.notified_until, new_high) {
            None
        } else {
            if let Some(safe_tp) = safe_cut_off(new_high, upper_bound, obs_seq) {
                // Dedup marker is the FRONTIER (new_high) -- the guard compares
                // against new_high, and the past path stores new_high too. safe_tp
                // is the safe cleanup bound, which trails the frontier by the
                // window; storing it here made new_high > notified_until always
                // hold, so the skip never fired and the future cleaner re-scanned
                // on every activation. safe_tp is still used below as the actual
                // cleanup bound. GC-frequency only; no verdict change.
                self.notified_until = Some(new_high);
                if let Some(to_reset) = verdict_general(self, safe_tp) {
                    reset_general(self, to_reset.clone());
                    Some((safe_tp, to_reset))
                } else {
                    None
                }
            } else {
                None
            }
        }
    }
}

fn verdict_general(
    tsc: &mut TemporalStateCleanerGeneral,
    cut_off: usize,
) -> Option<Vec<Valuation>> {
    let mut to_remove = Vec::new();
    for (a_valuation, range_stats) in tsc.state_aggregators.iter_mut() {
        if verdict_range_stats(range_stats, cut_off) {
            to_remove.push(a_valuation.clone())
        }
    }

    if tsc.state_aggregators.len() > 0 && to_remove.len() as f64 / tsc.state_aggregators.len() as f64 > tsc.clean_up_threshold
    { Some(to_remove) } else { None }
}

fn reset_general(tsc: &mut TemporalStateCleanerGeneral, to_reset: Vec<Valuation>) {
    for key in to_reset.iter() {
        tsc.state_aggregators.get_mut(key).unwrap().reset();
    }
}
