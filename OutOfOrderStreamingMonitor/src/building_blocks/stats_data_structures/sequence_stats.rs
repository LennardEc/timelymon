pub struct SequenceStats { has_gap: Option<usize> }

impl SequenceStats {
    pub fn init() -> Self { SequenceStats { has_gap: None } }

    pub fn update_sequence(&mut self, new_gap: Option<usize>) { self.has_gap = new_gap; }
}