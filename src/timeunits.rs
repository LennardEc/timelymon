use crate::timeunits::TS::*;
use serde::{Deserialize, Serialize};
use std::fmt;

#[derive(Copy, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct TimeInterval {
    pub start: usize,
    pub end: TS,
}

impl fmt::Debug for TimeInterval {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.is_infinite() {
            f.write_str(&*format!("Interval [{:?},*)", self.start))
        } else {
            f.write_str(&*format!("Interval [{:?},{:?}]", self.start, self.end))
        }
    }
}

impl TimeInterval {
    pub fn new(start: usize, end: TS) -> TimeInterval {
        match end {
            FINITE(b) => {
                if b >= start {
                    TimeInterval { start, end }
                } else {
                    panic!(
                        "Lower bound of the interval is higher than upper bound [{:?}, {:?})",
                        start, b
                    )
                }
            }
            INFINITY => TimeInterval { start, end },
        }
    }

    pub fn get_end(self) -> Option<usize> {
        match self {
            TimeInterval { start: _, end } => match end {
                FINITE(x) => Some(x),
                INFINITY => None,
            },
        }
    }

    pub fn get_start(self) -> usize {
        self.start
    }

    pub fn get_raw_end(self) -> usize {
        match self {
            TimeInterval { start: _, end } => match end {
                FINITE(x) => x,
                INFINITY => 0,
            },
        }
    }

    pub fn is_infinite(self) -> bool {
        match self {
            TimeInterval { start: _, end } => match end {
                FINITE(_) => false,
                INFINITY => true,
            },
        }
    }
}

#[derive(Copy, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub enum TS {
    FINITE(usize),
    INFINITY,
}

impl TS {
    pub fn new(ts: usize) -> TS {
        FINITE(ts)
    }

    pub fn infinity() -> TS {
        INFINITY
    }
}

impl fmt::Display for TS {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "{}",
            match self {
                FINITE(n) => n.to_string(),
                INFINITY => "*".into(),
            }
        )
    }
}

impl fmt::Debug for TS {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(
            f,
            "{}",
            match self {
                FINITE(n) => n.to_string(),
                INFINITY => "*".into(),
            }
        )
    }
}
