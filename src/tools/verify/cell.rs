//! A verify cell: how the facts are ordered, where the timestamps go and
//! which completeness claims the monitor gets. One cell plus one seed is one
//! [`Schedule`](super::schedule::Schedule).

pub use crate::tools::shared_types::InputMode;

/// Where a time point's timestamp reaches the monitor.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum TsPlacement {
    /// Every timestamp before any fact (verify's historical pre-feed).
    First,
    /// With the facts, as the lines of a stream carry them.
    WithFacts,
    /// On its own, up to `ts_lag_max` deliveries after the point's last fact.
    Late,
    /// On its own, anywhere in the stream.
    Shuffled,
    /// Only with the point's ELAPSED claim.
    WithClaim,
}

/// Which completeness claims the monitor gets.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum ClaimMode {
    None,
    /// The file's own claims.
    Epoch,
    /// A WATERMARK whenever the complete prefix grows.
    Watermark,
    /// An ELAPSED claim once a point is complete.
    Elapsed,
    /// ELAPSED claims, then WATERMARKs.
    Both,
    /// ELAPSED claims after holding some points back, so claims of later
    /// points leave islands below them.
    Islands,
}

/// One dimension of a cell: its values and their spelling in cell keys.
pub trait Dimension: Copy + Eq + 'static {
    const ALL: &'static [Self];
    fn key(self) -> &'static str;

    /// Every key, comma-separated (the default of a dimension's flag).
    fn all_keys() -> String {
        Self::ALL.iter().map(|d| d.key()).collect::<Vec<_>>().join(",")
    }

    /// Case- and hyphen-insensitive (`in-order`, `inorder`, `InOrder`).
    fn parse(s: &str) -> Option<Self> {
        let norm = |x: &str| x.trim().to_ascii_lowercase().replace('-', "");
        let want = norm(s);
        Self::ALL.iter().copied().find(|d| norm(d.key()) == want)
    }
}

impl Dimension for InputMode {
    const ALL: &'static [InputMode] = &[
        InputMode::InOrder,
        InputMode::Reverse,
        InputMode::OooEpoch,
        InputMode::OooTuple,
        InputMode::Delay,
        InputMode::AsIs,
    ];
    fn key(self) -> &'static str {
        match self {
            InputMode::InOrder => "in-order",
            InputMode::Reverse => "reverse",
            InputMode::OooEpoch => "ooo-epoch",
            InputMode::OooTuple => "ooo-tuple",
            InputMode::Delay => "delay",
            InputMode::AsIs => "as-is",
        }
    }
}

impl Dimension for TsPlacement {
    const ALL: &'static [TsPlacement] = &[
        TsPlacement::First,
        TsPlacement::WithFacts,
        TsPlacement::Late,
        TsPlacement::Shuffled,
        TsPlacement::WithClaim,
    ];
    fn key(self) -> &'static str {
        match self {
            TsPlacement::First => "first",
            TsPlacement::WithFacts => "with-facts",
            TsPlacement::Late => "late",
            TsPlacement::Shuffled => "shuffled",
            TsPlacement::WithClaim => "with-claim",
        }
    }
}

impl Dimension for ClaimMode {
    const ALL: &'static [ClaimMode] = &[
        ClaimMode::None,
        ClaimMode::Epoch,
        ClaimMode::Watermark,
        ClaimMode::Elapsed,
        ClaimMode::Both,
        ClaimMode::Islands,
    ];
    fn key(self) -> &'static str {
        match self {
            ClaimMode::None => "none",
            ClaimMode::Epoch => "epoch",
            ClaimMode::Watermark => "watermark",
            ClaimMode::Elapsed => "elapsed",
            ClaimMode::Both => "both",
            ClaimMode::Islands => "islands",
        }
    }
}

/// Parses a comma-separated list of one dimension's keys.
pub fn parse_list<D: Dimension>(list: &str) -> Result<Vec<D>, String> {
    list.split(',')
        .filter(|s| !s.trim().is_empty())
        .map(|s| {
            D::parse(s).ok_or_else(|| {
                let known: Vec<&str> = D::ALL.iter().map(|d| d.key()).collect();
                format!("unknown value `{}`; known: {}", s.trim(), known.join(", "))
            })
        })
        .collect()
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Cell {
    pub order: InputMode,
    pub placement: TsPlacement,
    pub claims: ClaimMode,
}

impl Cell {
    /// `order/placement/claims`, e.g. `ooo-tuple/late/elapsed`.
    pub fn key(&self) -> String {
        format!("{}/{}/{}", self.order.key(), self.placement.key(), self.claims.key())
    }

    pub fn parse(key: &str) -> Result<Cell, String> {
        let parts: Vec<&str> = key.trim().split('/').collect();
        let [o, p, c] = parts[..] else {
            return Err(format!("cell `{key}` is not order/timestamps/claims"));
        };
        let cell = Cell {
            order: InputMode::parse(o).ok_or_else(|| format!("cell `{key}`: unknown order `{o}`"))?,
            placement: TsPlacement::parse(p).ok_or_else(|| format!("cell `{key}`: unknown timestamps `{p}`"))?,
            claims: ClaimMode::parse(c).ok_or_else(|| format!("cell `{key}`: unknown claims `{c}`"))?,
        };
        if cell.is_valid() {
            Ok(cell)
        } else {
            Err(format!("cell `{key}` is invalid: with-claim needs elapsed, both or islands claims"))
        }
    }

    /// `with-claim` timestamps travel only with ELAPSED claims.
    pub fn is_valid(&self) -> bool {
        self.placement != TsPlacement::WithClaim
            || matches!(self.claims, ClaimMode::Elapsed | ClaimMode::Both | ClaimMode::Islands)
    }

    /// The schedule depends on the seed.
    pub fn is_randomized(&self) -> bool {
        matches!(self.order, InputMode::OooEpoch | InputMode::OooTuple | InputMode::Delay)
            || matches!(self.placement, TsPlacement::Late | TsPlacement::Shuffled)
            || self.claims == ClaimMode::Islands
    }

    /// The only randomness is the fact order, which a `.order` file replays.
    pub fn is_order_only_randomized(&self) -> bool {
        matches!(self.order, InputMode::OooEpoch | InputMode::OooTuple | InputMode::Delay)
            && !matches!(self.placement, TsPlacement::Late | TsPlacement::Shuffled)
            && self.claims != ClaimMode::Islands
    }

    /// verify's historical feed: every timestamp first, the file's claims.
    pub fn is_legacy(&self) -> bool {
        self.placement == TsPlacement::First && self.claims == ClaimMode::Epoch
    }

    /// Every valid cell, orders outermost.
    pub fn all_valid() -> Vec<Cell> {
        let mut out = Vec::new();
        for &order in InputMode::ALL {
            for &placement in TsPlacement::ALL {
                for &claims in ClaimMode::ALL {
                    let cell = Cell { order, placement, claims };
                    if cell.is_valid() {
                        out.push(cell);
                    }
                }
            }
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keys_round_trip_and_count() {
        let all = Cell::all_valid();
        assert_eq!(all.len(), 162);
        assert_eq!(all.iter().filter(|c| c.is_randomized()).count(), 126);
        for c in &all {
            assert_eq!(Cell::parse(&c.key()), Ok(*c));
        }
        assert_eq!(
            Cell::parse("OooTuple/Late/Elapsed").unwrap().key(),
            "ooo-tuple/late/elapsed"
        );
        assert!(Cell::parse("in-order/with-claim/epoch").is_err());
        assert!(Cell::parse("in-order/first").is_err());
        assert_eq!(parse_list::<InputMode>("inorder, as-is").unwrap(), vec![InputMode::InOrder, InputMode::AsIs]);
        assert!(parse_list::<ClaimMode>("epoch,nope").is_err());
    }
}
