use std::fmt::{Formatter, Write};
use serde::{Deserialize, Serialize};

#[derive(Ord, PartialOrd, Copy, Clone, Debug, Eq, Hash, PartialEq, Serialize, Deserialize)]
pub enum Tools { TimelyMon, VeriMon, MonPoly }

impl std::fmt::Display for Tools {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        match self {
            Tools::TimelyMon => f.write_str("TimelyMon"),
            Tools::VeriMon => f.write_str("VeriMon"),
            Tools::MonPoly => f.write_str("MonPoly")
        }
    }
}

pub const SEED: [u8; 32] = [1; 32];