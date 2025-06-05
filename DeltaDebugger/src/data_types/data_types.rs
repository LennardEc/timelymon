use ooomonitor::tools::shared_types::InputMode;

#[derive(Clone)]
pub struct DeltaSetting {
    pub(crate) formula_origin: String,
    pub(crate) formula_current: String,

    pub(crate) signature_origin: String,
    pub(crate) signature_current: String,

    pub(crate) data_file_origin: String,
    pub(crate) data_file_current: String,

    pub(crate) evaluation_reps: usize,
}

impl DeltaSetting {
    pub(crate) fn print(self) {
        println!("   Data file origin       {:?}\n   Formula file origin    {:?}\n   Signature file origin  {:?}",
                 self.data_file_origin, self.formula_origin, self.signature_origin);
    }
}

#[derive(Clone)]
pub struct TimelySetting {
    pub(crate) worker: usize,
    pub(crate) input: InputMode
}

impl TimelySetting {
    pub(crate) fn print(self) {
        println!("   Worker  {:?}\n   Input   {:?}", self.worker, self.input);
    }
}

pub struct History {
    pub(crate) undo: Vec<(Cut, String)>,
    pub(crate) redo: Vec<Cut>
}

#[derive(Copy, Clone)]
pub enum Cut { Take(usize), Half, Filter}