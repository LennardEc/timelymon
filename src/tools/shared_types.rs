use serde::{Deserialize, Serialize};
use std::fmt;

#[derive(Ord, PartialOrd, Clone, Copy, PartialEq, Debug, Eq, Hash, Serialize, Deserialize)]
pub enum InputMode {
    InOrder,
    OooTuple,
    OooEpoch,
    Delay,
    Reverse,
    /// The file's own order (an arrival-order trace as it was recorded).
    AsIs,
}

pub fn output_mode_to_file_suffix(mode: InputMode) -> String {
    match mode {
        InputMode::InOrder => format!(".csv"),
        InputMode::OooTuple => format!("_ooo_tuple"),
        InputMode::OooEpoch => format!("_ooo_epoch"),
        InputMode::Delay => format!("_delay"),
        InputMode::Reverse => format!("_reverse"),
        InputMode::AsIs => format!("_as_is"),
    }
}

impl fmt::Display for InputMode {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            InputMode::InOrder => write!(f, "InOrder"),
            InputMode::OooTuple => write!(f, "OooTuple"),
            InputMode::OooEpoch => write!(f, "OooEpoch"),
            InputMode::Delay => write!(f, "Delay"),
            InputMode::Reverse => write!(f, "Reverse"),
            InputMode::AsIs => write!(f, "AsIs"),
        }
    }
}
