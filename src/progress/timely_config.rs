//! The timely configuration every run of the monitor uses.

use timely::worker::ProgressMode;

/// `workers` threads in one process, with eager progress transmission.
///
/// Timely's default, demand mode, holds a worker's progress updates, message
/// counts and capability changes alike, until one of them could move a
/// frontier, and then sends them in one batch. Under the interval order of
/// `TDataTime` distinct time points are incomparable, and without claims the
/// input holds the minimum for the whole run, so no update can move a frontier
/// before the input ends. Above one worker a message is counted on the worker
/// that sends it and again on the one that receives it, and the two counts
/// cannot cancel inside either worker's batch. When the input ends, each
/// worker's tracker therefore takes in one incomparable frontier element per
/// time point and rebuilds its antichain for each of them, which is cubic in
/// the number of time points. Eager mode sends the updates after every step,
/// so only the time points actually in flight are outstanding.
///
/// The mode decides only when progress updates are sent, not what they say:
/// every frontier stays conservative in both modes, so verdicts and settled
/// time points are the same. With one worker both counts of a message cancel
/// inside the one batch, and the two modes do the same work.
pub fn timely_config(workers: usize) -> timely::Config {
    let mut config = timely::Config::process(workers);
    config.worker = std::mem::take(&mut config.worker).progress_mode(ProgressMode::Eager);
    config
}
