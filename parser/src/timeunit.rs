use std::ops::Add;
use std::ops::AddAssign;
use std::ops::Sub;
use std::ops::SubAssign;
use std::fmt;
use timeunit::TS::*;
use timeunit::TP::*;

#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash, PartialOrd)]
pub struct TimeInterval {
    pub start: TS,
    pub end: TS
}

impl TimeInterval {
    pub fn new(start: TS, end: TS) -> TimeInterval {
        TimeInterval {start, end}
    }

    pub fn is_at_bottom(i: &TimeInterval) -> bool {
        i.start == TS::new(0) && (i.end == TS::new(0) || i.end == TS::infinity())
    }
}

impl Add<i32> for TimeInterval {
    type Output = TimeInterval;

    fn add(self, other: i32) -> TimeInterval {
        TimeInterval::new(self.start + other, self.end + other)
    }
}

impl AddAssign<i32> for TimeInterval {
    fn add_assign(&mut self, other: i32) {
        *self = self.add(other)
    }
}

impl Sub<i32> for TimeInterval {
    type Output = TimeInterval;

    fn sub(self, other: i32) -> TimeInterval {
        TimeInterval::new(self.start - other, self.end - other)
    }
}

impl SubAssign<i32> for TimeInterval {
    fn sub_assign(&mut self, other: i32) {
        *self = self.sub(other)
    }
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash, PartialOrd)]
pub enum TP {
    CURR,
    PREV
}

impl fmt::Display for TP {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{}", match self {
            CURR => String::from("current"),
            PREV => String::from("previous")
        })
    }
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash, PartialOrd)]
pub enum TS {
    FINITE(i32),
    INFINITY
}

impl TS {
    pub fn new(ts: i32) -> TS {
        TS::FINITE(ts)
    }

    pub fn infinity() -> TS {
        TS::INFINITY
    }
}

impl fmt::Display for TS {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "{}", match self {
            FINITE(n) => n.to_string(),
            INFINITY => "INFINITY".into()
        })
    }
}

impl Add for TS {
    type Output = TS;

    fn add(self, other: TS) -> TS {
        match (self, other) {
            (FINITE(ts1), FINITE(ts2)) => TS::FINITE(ts1+ts2),
            (TS::INFINITY, _) => TS::INFINITY,
            (_, TS::INFINITY) => TS::INFINITY
        }
    }
}

impl Add<i32> for TS {
    type Output = TS;

    fn add(self, n: i32) -> TS {
        match self {
            FINITE(ts) => { FINITE(ts + n) },
            INFINITY => INFINITY
        }
    }
}

impl AddAssign for TS {
    fn add_assign(&mut self, other: TS) {
        *self = self.add(other);
    }
}

impl AddAssign<i32> for TS {
    fn add_assign(&mut self, other: i32) {
        *self = self.add(other);
    }
}

impl Sub for TS {
    type Output = TS;

    fn sub(self, other: TS) -> TS {
        match (self, other) {
            (FINITE(0), _) => FINITE(0),
            (INFINITY, _) => INFINITY,
            (FINITE(_), INFINITY) => FINITE(0),
            (FINITE(lhs), FINITE(rhs)) => {
                let mut res = lhs - rhs;
                if res < 0 {
                    res = 0;
                }
                FINITE(res)
            }
        }
    }
}

impl Sub<i32> for TS {
    type Output = TS;

    fn sub(self, n: i32) -> TS {
        match self {
            FINITE(ts) => { FINITE(if n >= ts {0} else {ts - n})},
            INFINITY => INFINITY
        }
    }
}

impl SubAssign for TS {
    fn sub_assign(&mut self, other: TS) {
        *self = self.sub(other);
    }
}

impl SubAssign<i32> for TS {
    fn sub_assign(&mut self, other: i32) {
        *self = self.sub(other);
    }
}



#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub struct TimeUnit {
    pub tp: i32, // timepoint
    pub ts: TS  // timestamp
}

impl TimeUnit {
    pub fn new(tp: i32, ts: i32) -> TimeUnit {
        TimeUnit {tp, ts: TS::new(ts)}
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
        *self = self.add(other);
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
        *self = self.sub(other);
    }
}

impl fmt::Display for TimeUnit {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "(tp: {:?}, ts: {:?})", self.tp, self.ts)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::TS::*;

    #[test]
    fn timestamp_add() {
        let mut ts1 = FINITE(1);
        let mut ts2 = FINITE(2);

        let mut expected = FINITE(3);
        let mut actual = ts1 + ts2;

        assert_eq!(expected, actual);

        ts1 = INFINITY;

        expected = INFINITY;
        actual = ts1 + ts2;

        assert_eq!(expected, actual);
        
        ts2 = INFINITY;

        expected = INFINITY;
        actual = ts1 + ts2;

        assert_eq!(expected, actual);
    }

    #[test]
    fn timestamp_add_assign() {
        let mut ts1 = FINITE(1);
        let mut ts2 = FINITE(2);

        let mut expected = FINITE(3);
        ts1 += ts2;

        assert_eq!(expected, ts1);

        ts1 = INFINITY;

        expected = INFINITY;
        ts1 += ts2;

        assert_eq!(expected, ts1);
        
        ts2 = INFINITY;

        expected = INFINITY;
        ts1 += ts2;

        assert_eq!(expected, ts1);
    }

    #[test]
    fn timestamp_sub() {
        let mut ts1 = FINITE(2);
        let mut ts2 = FINITE(1);

        let mut expected = FINITE(1);
        let mut actual = ts1 - ts2;

        assert_eq!(expected, actual);

        ts1 = INFINITY;

        expected = INFINITY;
        actual = ts1 - ts2;

        assert_eq!(expected, actual);
        
        ts2 = INFINITY;

        expected = INFINITY;
        actual = ts1 - ts2;

        assert_eq!(expected, actual);
    }
    
    #[test]
    fn timestamp_sub_assign() {
        let mut ts1 = FINITE(2);
        let mut ts2 = FINITE(1);

        let mut expected = FINITE(1);
        ts1 -= ts2;

        assert_eq!(expected, ts1);

        ts1 = INFINITY;

        expected = INFINITY;
        ts1 -= ts2;

        assert_eq!(expected, ts1);
        
        ts2 = INFINITY;

        expected = INFINITY;
        ts1 -= ts2;

        assert_eq!(expected, ts1);
    }

    #[test]
    fn time_interval_sub() {
        let mut interval = TimeInterval::new(TS::new(1), TS::new(2));

        let mut expected = TimeInterval::new(TS::new(0), TS::new(1));
        interval -= 1;

        assert_eq!(expected, interval);

        expected = TimeInterval::new(TS::new(0), TS::new(0));
        interval -= 1;

        assert_eq!(expected, interval);

        interval = TimeInterval::new(TS::new(2), TS::infinity());

        expected = TimeInterval::new(TS::new(0), TS::infinity());
        interval -= 2;

        assert_eq!(expected, interval);
    }
}
