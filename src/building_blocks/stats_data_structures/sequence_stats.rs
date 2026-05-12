pub struct SequenceStats {
    has_gap: Option<usize>,
}

impl SequenceStats {
    pub fn init() -> Self {
        SequenceStats { has_gap: None }
    }

    pub fn update_sequence(&mut self, new_gap: Option<usize>) {
        self.has_gap = new_gap;
    }

    pub fn has_gap_below(&mut self, cut_off: usize, mean_min: f64, mean_max: f64) -> (bool, f64) {
        if let Some(gap) = self.has_gap {
            if mean_min - mean_max == 0.0 {
                return (false, 0.0);
            };
            let percentage = ((cut_off as f64 - mean_min) / (mean_max - mean_min)) * 100.0;
            (gap < cut_off, percentage)
        } else {
            (false, 0.0)
        }
    }

    pub fn reset(&mut self) {
        self.has_gap = None;
    }
}
