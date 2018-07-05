use std::ops::Add;
use std::ops::AddAssign;
use std::ops::Sub;
use std::ops::SubAssign;

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub struct TimeUnit {
    pub tp: i32, // timepoint
    pub ts: i32  // timestamp
}

impl TimeUnit {
    pub fn new(tp: i32, ts: i32) -> TimeUnit {
        TimeUnit {tp, ts}
    }
}

impl Add for TimeUnit {
    type Output = TimeUnit;

    fn add(self, other: TimeUnit) -> TimeUnit {
        TimeUnit {
            tp: self.tp + other.tp,
            ts: self.ts + other.ts
        }
    }
}

impl AddAssign for TimeUnit {
    fn add_assign(&mut self, other: TimeUnit) {
        *self = TimeUnit {
            tp: self.tp + other.tp,
            ts: self.ts + other.ts,
        };
    }
}

impl Sub for TimeUnit {
    type Output = TimeUnit;

    fn sub(self, other: TimeUnit) -> TimeUnit {
        TimeUnit {
            tp: self.tp - other.tp,
            ts: self.ts - other.ts,
        }
    }
}

impl SubAssign for TimeUnit {
    fn sub_assign(&mut self, other: TimeUnit) {
        *self = TimeUnit {
            tp: self.tp - other.tp,
            ts: self.ts - other.ts,
        };
    }
}
