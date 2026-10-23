//! Diagnostic probes switched on by environment variables, read once per
//! process. Every probe writes to stderr only and never changes what
//! the monitor computes or prints on stdout.

use std::sync::OnceLock;

/// Which diagnostic probes are on.
#[derive(Debug)]
pub struct Diag {
    /// `TIMELYMON_CLAMPHIT`: report a live stretch lying above another
    /// input's tail, whose gap below would reach past that tail if a reader
    /// did not clip it there (`SettledView::reread`).
    pub clamp_hit: bool,
    /// `TIMELYMON_COVERPROBE`: report a covering emission whose payload is
    /// relabelled up to the floor of the lowest open element (`[CLAMP]
    /// payload`, `cover_target`), a min-stamped batch relabelled up to the
    /// floor of the held capability (`[CLAMP] min stamp`,
    /// `min_stamp_clamped`), and, in a partitioned emission, a span that no
    /// held capability covers (`[WAIVER]`) and a span for which no cover can
    /// be minted at all (`[DROPPED]`).
    pub cover_probe: bool,
    /// `TIMELYMON_PARKPROBE`: report an aggregate of the EVENTUALLY
    /// aggregation that is still parked below the floor the operator
    /// publishes.
    pub park_probe: bool,
    /// `TIMELYMON_NUCAP`: report a NOT UNTIL that still holds its capability
    /// once all three of its inputs are drained.
    pub nucap: bool,
}

/// The probes of this process, read from the environment on first use.
pub fn diag() -> &'static Diag {
    static DIAG: OnceLock<Diag> = OnceLock::new();
    DIAG.get_or_init(|| {
        let on = |name: &str| std::env::var_os(name).is_some();
        Diag {
            clamp_hit: on("TIMELYMON_CLAMPHIT"),
            cover_probe: on("TIMELYMON_COVERPROBE"),
            park_probe: on("TIMELYMON_PARKPROBE"),
            nucap: on("TIMELYMON_NUCAP"),
        }
    })
}
