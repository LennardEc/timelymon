//! The order of the measured processes: per lane, `warmup` discarded processes
//! per arm, then `reps` pairs, each pair in the order AB or BA drawn from a coin
//! seeded by `(seed, lane id)`. Interleaving the arms per pair spreads slow
//! drifts of the machine over both arms.

use std::fmt::Write as _;
use std::path::{Path, PathBuf};

use rand::rngs::StdRng;
use rand::{RngExt, SeedableRng};

use super::lanes::Lane;
use crate::tools::stable_hash::Fnv1a;

/// The two binaries compared.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Arm {
    Baseline,
    Candidate,
}

impl Arm {
    pub fn name(self) -> &'static str {
        match self {
            Arm::Baseline => "baseline",
            Arm::Candidate => "candidate",
        }
    }
}

/// The binaries of the two arms and their labels (`A`/`B`, or `A`/`A'` for an
/// A/A run, where both arms run the baseline binary).
#[derive(Clone, Debug)]
pub struct Arms {
    baseline: PathBuf,
    candidate: PathBuf,
    aa: bool,
}

impl Arms {
    pub fn new(baseline: PathBuf, candidate: Option<PathBuf>) -> Arms {
        match candidate {
            Some(candidate) => Arms { baseline, candidate, aa: false },
            None => Arms { candidate: baseline.clone(), baseline, aa: true },
        }
    }

    pub fn is_aa(&self) -> bool {
        self.aa
    }

    pub fn binary(&self, arm: Arm) -> &Path {
        match arm {
            Arm::Baseline => &self.baseline,
            Arm::Candidate => &self.candidate,
        }
    }

    pub fn label(&self, arm: Arm) -> &'static str {
        match (arm, self.aa) {
            (Arm::Baseline, _) => "A",
            (Arm::Candidate, false) => "B",
            (Arm::Candidate, true) => "A'",
        }
    }
}

/// The order of one pair.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PairOrder {
    BaselineFirst,
    CandidateFirst,
}

impl PairOrder {
    pub fn arms(self) -> [Arm; 2] {
        match self {
            PairOrder::BaselineFirst => [Arm::Baseline, Arm::Candidate],
            PairOrder::CandidateFirst => [Arm::Candidate, Arm::Baseline],
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            PairOrder::BaselineFirst => "AB",
            PairOrder::CandidateFirst => "BA",
        }
    }
}

/// One process of the plan.
#[derive(Clone, Copy, Debug)]
pub struct PlannedProcess {
    /// Position in the whole plan, from 0.
    pub index: usize,
    pub lane: &'static Lane,
    pub arm: Arm,
    /// 1-based; warm-up processes count their own reps.
    pub rep: usize,
    pub warmup: bool,
    pub order: PairOrder,
}

impl PlannedProcess {
    /// `<index>_<lane>_<arm>`: the name of the process's files.
    pub fn file_stem(&self) -> String {
        format!("{:04}_{}_{}", self.index, self.lane.id, self.arm.name())
    }
}

#[derive(Clone, Debug)]
pub struct Plan {
    items: Vec<PlannedProcess>,
    seed: u64,
}

impl Plan {
    pub fn build(lanes: &[&'static Lane], warmup: usize, reps: usize, seed: u64) -> Plan {
        let mut plan = Plan { items: Vec::new(), seed };
        for &lane in lanes {
            let mut coin = StdRng::seed_from_u64(Fnv1a::seed_for(seed, lane.id));
            for rep in 1..=warmup {
                plan.push_pair(lane, rep, true, PairOrder::BaselineFirst);
            }
            for rep in 1..=reps {
                let order =
                    if coin.random_bool(0.5) { PairOrder::BaselineFirst } else { PairOrder::CandidateFirst };
                plan.push_pair(lane, rep, false, order);
            }
        }
        plan
    }

    fn push_pair(&mut self, lane: &'static Lane, rep: usize, warmup: bool, order: PairOrder) {
        for arm in order.arms() {
            let index = self.items.len();
            self.items.push(PlannedProcess { index, lane, arm, rep, warmup, order });
        }
    }

    pub fn items(&self) -> &[PlannedProcess] {
        &self.items
    }

    pub fn seed(&self) -> u64 {
        self.seed
    }

    /// One line per process: index, lane, arm label, rep, warm-up mark, pair order.
    pub fn render(&self, arms: &Arms) -> String {
        let mut out = String::new();
        for p in &self.items {
            let _ = writeln!(
                out,
                "{:>4}  {:<8} {:<2} rep {}{}  {}",
                p.index,
                p.lane.id,
                arms.label(p.arm),
                p.rep,
                if p.warmup { " (warm-up)" } else { "" },
                if p.warmup { "-" } else { p.order.name() }
            );
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tools::scale::lanes::lanes_by_id;

    #[test]
    fn warmups_then_pairs_per_lane() {
        let lanes = lanes_by_id(&["R2", "N1"]).unwrap();
        let plan = Plan::build(&lanes, 1, 3, 1);
        assert_eq!(plan.items().len(), 2 * (2 + 6));
        for (i, p) in plan.items().iter().enumerate() {
            assert_eq!(p.index, i);
        }
        let r2: Vec<_> = plan.items().iter().filter(|p| p.lane.id == "R2").collect();
        assert!(r2[0].warmup && r2[1].warmup && !r2[2].warmup);
        assert_eq!((r2[0].arm, r2[1].arm), (Arm::Baseline, Arm::Candidate));
        for pair in r2[2..].chunks(2) {
            assert_eq!(pair[0].rep, pair[1].rep);
            assert_eq!([pair[0].arm, pair[1].arm], pair[0].order.arms());
        }
    }

    #[test]
    fn the_coin_is_seeded_per_lane() {
        let lanes = lanes_by_id(&["R1", "R2"]).unwrap();
        let orders = |seed| -> Vec<&'static str> {
            Plan::build(&lanes, 0, 16, seed).items().iter().step_by(2).map(|p| p.order.name()).collect()
        };
        assert_eq!(orders(1), orders(1));
        assert_ne!(orders(1), orders(2));
        let one_lane = Plan::build(&lanes[1..], 0, 16, 1);
        let r2_alone: Vec<_> = one_lane.items().iter().step_by(2).map(|p| p.order.name()).collect();
        assert_eq!(r2_alone, orders(1)[16..].to_vec(), "a lane's coin does not depend on the other lanes");
        let both = orders(1);
        assert!(both.contains(&"AB") && both.contains(&"BA"));
    }

    #[test]
    fn aa_labels_and_binaries() {
        let aa = Arms::new(PathBuf::from("/x/a"), None);
        assert!(aa.is_aa());
        assert_eq!((aa.label(Arm::Baseline), aa.label(Arm::Candidate)), ("A", "A'"));
        assert_eq!(aa.binary(Arm::Candidate), Path::new("/x/a"));
        let ab = Arms::new(PathBuf::from("/x/a"), Some(PathBuf::from("/x/b")));
        assert_eq!((ab.label(Arm::Candidate), ab.binary(Arm::Candidate)), ("B", Path::new("/x/b")));
    }
}
