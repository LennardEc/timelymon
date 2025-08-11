// used to decide if the PartialSequence invalidates some subscribers and further bolsters or reduces clean-up
pub struct SequenceStats {
    seqs_len: usize,
    min_elem: usize,
    max_elem: usize
}

impl SequenceStats {
    pub fn init() -> Self { SequenceStats { seqs_len: 0, min_elem: 0, max_elem: 0 } }

    pub fn update_sequence(&mut self, new_min: usize, new_max: usize, new_len: usize) {
        self.min_elem = new_min;
        self.max_elem = new_max;
        self.seqs_len = new_len;
    }
}