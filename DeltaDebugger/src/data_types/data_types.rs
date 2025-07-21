use ooomonitor::tools::shared_types::InputMode;

#[derive(Clone)]
pub struct DeltaSetting {
    pub(crate) formula_current: String,
    pub(crate) signature_current: String,
    pub(crate) data_file_current: String,
    pub(crate) evaluation_reps: usize,
}

#[derive(Clone, Copy)]
pub struct TimelySetting {
    pub(crate) worker: usize,
    pub(crate) input: InputMode
}

pub struct History {
    pub(crate) name: String,
    pub(crate) undo_counter: usize,
    pub(crate) redo_counter: usize,
}

impl History {
    pub fn init(name: String) -> History {
        History {
            name,
            undo_counter: 0,
            redo_counter: 0,
        }
    }
}

#[derive(Copy, Clone)]
#[allow(unused)]
pub enum Cut { Take(usize), Half, Filter}