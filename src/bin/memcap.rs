//! memcap: run a command under a memory and a time limit (see
//! `tools::memcap`). Every process of the run is killed when one of them has
//! a physical footprint above the per-process limit, when their footprints
//! sum to more than the total limit, or when the time limit passes; and when
//! memcap itself receives SIGHUP, SIGINT or SIGTERM.
//!
//! usage: memcap <per-process MB> <total MB> <seconds> [--peak FILE] -- command [args...]
//!
//! Exit code: the command's own (128 + n when signal n ended it); 123 when a
//! memory limit stopped the run, 124 when the time limit did, 128 + n when
//! memcap received signal n; 2 for a usage error, 127 when the command cannot
//! be started. `--peak FILE` writes the highest footprints seen,
//! `peak_process_mb=P peak_total_mb=T`.

use std::process::Command;
use std::sync::atomic::{AtomicI32, Ordering};
use std::time::Duration;

use ooomonitor::tools::memcap::{measures_memory, run, Ending, Limits, MB};

const USAGE: &str = "usage: memcap <per-process MB> <total MB> <seconds> [--peak FILE] -- command [args...]";

/// How often the footprints are measured.
const POLL: Duration = Duration::from_millis(50);

/// The signal memcap received, 0 for none.
static RECEIVED: AtomicI32 = AtomicI32::new(0);

extern "C" fn on_signal(sig: libc::c_int) {
    RECEIVED.store(sig, Ordering::SeqCst);
}

struct Args {
    limits: Limits,
    peak: Option<String>,
    command: Vec<String>,
}

fn parse(args: &[String]) -> Result<Args, String> {
    let sep = args.iter().position(|a| a == "--").ok_or("no `--` before the command")?;
    let (head, command) = (&args[..sep], &args[sep + 1..]);
    if command.is_empty() {
        return Err("no command after `--`".into());
    }
    let number = |i: usize, what: &str| -> Result<u64, String> {
        let s = head.get(i).ok_or(format!("missing {what}"))?;
        s.parse().map_err(|_| format!("{what} `{s}` is not a whole number"))
    };
    let (per_mb, total_mb, secs) = (number(0, "per-process MB")?, number(1, "total MB")?, number(2, "seconds")?);
    let peak = match &head[3..] {
        [] => None,
        [flag, file] if flag == "--peak" => Some(file.clone()),
        other => return Err(format!("unexpected arguments {other:?}")),
    };
    Ok(Args {
        limits: Limits { per_process: per_mb * MB, total: total_mb * MB, time: Duration::from_secs(secs) },
        peak,
        command: command.to_vec(),
    })
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args = parse(&args).unwrap_or_else(|why| {
        eprintln!("memcap: {why}\n{USAGE}");
        std::process::exit(2)
    });
    if !measures_memory() {
        eprintln!("memcap: this system's memory is not measured; only the time limit holds");
    }
    for sig in [libc::SIGHUP, libc::SIGINT, libc::SIGTERM] {
        // SAFETY: the handler only stores into an atomic.
        unsafe {
            libc::signal(sig, on_signal as extern "C" fn(libc::c_int) as libc::sighandler_t);
        }
    }
    let mut command = Command::new(&args.command[0]);
    command.args(&args.command[1..]);
    let received = || Some(RECEIVED.load(Ordering::SeqCst)).filter(|&sig| sig != 0);
    let outcome = run(command, args.limits, POLL, received).unwrap_or_else(|e| {
        eprintln!("memcap: cannot run {}: {e}", args.command[0]);
        std::process::exit(127)
    });
    if let Some(file) = &args.peak {
        let line = format!("peak_process_mb={} peak_total_mb={}\n", outcome.peak.process / MB, outcome.peak.total / MB);
        if let Err(e) = std::fs::write(file, line) {
            eprintln!("memcap: cannot write {file}: {e}");
        }
    }
    match &outcome.ending {
        Ending::Exited(_) => {}
        Ending::Memory(why) => eprintln!("memcap: killed: {why}"),
        Ending::Time => eprintln!("memcap: killed: time limit {} s", args.limits.time.as_secs()),
        Ending::Signal(sig) => eprintln!("memcap: killed: signal {sig}"),
    }
    std::process::exit(outcome.ending.exit_code());
}

#[cfg(test)]
mod tests {
    use super::parse;

    fn args(s: &str) -> Vec<String> {
        s.split_whitespace().map(String::from).collect()
    }

    #[test]
    fn the_command_line_reads_limits_peak_file_and_command() {
        let a = parse(&args("8192 9000 60 --peak p.txt -- timelymon A(x) -w 1")).unwrap();
        assert_eq!((a.limits.per_process, a.limits.total, a.limits.time.as_secs()), (8192 << 20, 9000 << 20, 60));
        assert_eq!(a.peak.as_deref(), Some("p.txt"));
        assert_eq!(a.command, args("timelymon A(x) -w 1"));
        assert!(parse(&args("1 2 3 -- x")).unwrap().peak.is_none());
        for bad in ["1 2 3 x", "1 2 3 --", "1 two 3 -- x", "1 2 -- x", "1 2 3 --peak -- x", "1 2 3 extra -- x"] {
            assert!(parse(&args(bad)).is_err(), "{bad}");
        }
    }
}
