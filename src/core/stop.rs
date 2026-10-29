//! The stop of a run on an input the monitor cannot go on with.

use std::io::Write;

/// Stops the run with exit code 2 and `error: <message>` on stderr. Any
/// thread may call it, a timely worker's included. Going on would report on
/// other input than the one given, as after a line the parser refuses, or
/// print a wrong verdict, as for a SUM beyond the integer range. What was
/// printed before stays printed.
pub fn stop_run(message: &str) -> ! {
    let _ = std::io::stdout().flush();
    eprintln!("error: {message}");
    std::process::exit(2);
}
