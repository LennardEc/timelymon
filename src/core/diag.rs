//! Diagnostic probes switched on by environment variables, read once per
//! process (D37). Every probe writes to stderr only and never changes what
//! the monitor computes or prints on stdout.

use std::sync::OnceLock;

/// Which diagnostic probes are on.
#[derive(Debug)]
pub struct Diag {
    /// `TIMELYMON_CLAMPHIT`: report a live stretch lying above another
    /// input's tail, whose gap below would reach past that tail if a reader
    /// did not clip it there (`SettledView::reread`).
    pub clamp_hit: bool,
}

/// The probes of this process, read from the environment on first use.
pub fn diag() -> &'static Diag {
    static DIAG: OnceLock<Diag> = OnceLock::new();
    DIAG.get_or_init(|| Diag { clamp_hit: std::env::var_os("TIMELYMON_CLAMPHIT").is_some() })
}
