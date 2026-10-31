//! The timely configuration every run of the monitor uses.

use timely::worker::ProgressMode;

/// `workers` threads in one process, with eager progress transmission.
///
/// Timely's default, demand mode, holds a worker's progress updates back for
/// as long as a capability dominates them, and sends them in one batch once
/// that capability goes. Under the interval order of `TDataTime` distinct time
/// points are incomparable. Without claims the input holds the minimum for the
/// whole run, so every message between workers stays unacknowledged until the
/// input ends; then each worker's tracker takes in one incomparable frontier
/// element per time point and rebuilds its antichain for each of them, which
/// is cubic in the number of time points. Eager mode sends the updates after
/// every step, so only the time points actually in flight are outstanding.
///
/// The mode decides only when progress updates are sent, not what they say:
/// every frontier stays conservative in both modes, so verdicts and settled
/// time points are the same. With one worker there is nobody to tell, and
/// the two modes do the same work.
pub fn timely_config(workers: usize) -> timely::Config {
    let mut config = timely::Config::process(workers);
    config.worker = std::mem::take(&mut config.worker).progress_mode(ProgressMode::Eager);
    config
}
