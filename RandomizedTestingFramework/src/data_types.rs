use serde::{Deserialize, Serialize};

#[derive(Copy, Clone, Debug, Eq, Hash, PartialEq, Serialize, Deserialize)]
pub enum Tools { TimelyMon, VeriMon, MonPoly }

pub const SEED: [u8; 32] = [1; 32];