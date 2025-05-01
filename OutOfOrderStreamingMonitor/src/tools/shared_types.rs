use std::fmt;
use serde::{Deserialize, Serialize};

#[derive(Ord, PartialOrd, Clone, Copy, PartialEq, Debug, Eq, Hash, Serialize, Deserialize)]
pub enum InputMode {
    InOrder, OooTuple, OooEpoch, Delay, Reverse
}

impl fmt::Display for InputMode {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            InputMode::InOrder => write!(f, "InOrder"),
            InputMode::OooTuple => write!(f, "OooTuple"),
            InputMode::OooEpoch => write!(f, "OooEpoch"),
            InputMode::Delay => write!(f, "Delay"),
            InputMode::Reverse => write!(f, "Reverse"),
        }
    }
}