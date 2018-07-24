use std::collections::HashSet;
use std::iter::FromIterator;
use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};

macro_rules! DEFAULT_START_TIME {
    () => {TS::new(0)}
}

macro_rules! DEFAULT_END_TIME {
    () => {TS::infinity()}
}

macro_rules! START_TIME {
    () => {TS::new(0)}
}

macro_rules! END_TIME {
    () => {TS::new(1)}
}

macro_rules! TEST_FORMULA { 
    () => {Fact("p".into(), vec![Arg::Str("foo".into())])};
    (x => $e:expr) => {build_fact_int("x", vec![$e])}
}

pub fn get_diff<T: Eq+Hash+Clone>(fst: Vec<T>, snd: Vec<T>) -> usize {
    let expected: HashSet<T> = HashSet::from_iter(fst.iter().cloned());
    let actual: HashSet<T> = HashSet::from_iter(snd.iter().cloned());
    expected.symmetric_difference(&actual).count()
}

pub fn calculate_hash<T: Hash>(t: &T) -> u64 {
    let mut s = DefaultHasher::new();
    t.hash(&mut s);
    s.finish()
}

pub const PING_STREAM_FLAG: u64 = 0;

pub const TEST_FACT: &'static str = "p(\'foo\')";
   
pub const CONJ_NEG_ERROR: &str = 
          "Negation on left hand side of conjunction is not allowed";
pub const TYPES_PRINT_ERROR: &str = 
          "Error while trying to print string for formula";
pub const PARSE_FORMULA_ERROR: &str =
          "Unable to parse formula";
