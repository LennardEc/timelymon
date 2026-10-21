//! The memcap binary: the command's exit code passes through; the time
//! limit, the per-process and the total memory limit each stop the run with
//! their exit code and kill every process of it, also a descendant that leads
//! a process group of its own; a signal to memcap stops the run too; `--peak`
//! writes the highest footprints. The memory a test uses comes from this test
//! binary itself, run as a helper (`hog`) that holds a given number of MB.

use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::time::{Duration, Instant};

use ooomonitor::tools::memcap::measures_memory;

/// The helper: with `MEMCAP_TEST_HOG_MB` set, holds that many MB (every page
/// written) for `MEMCAP_TEST_HOG_SECS` seconds; without it, returns at once.
#[test]
#[ignore]
fn hog() {
    let var = |key: &str| std::env::var(key).ok().and_then(|v| v.parse::<usize>().ok());
    let (Some(mb), Some(secs)) = (var("MEMCAP_TEST_HOG_MB"), var("MEMCAP_TEST_HOG_SECS")) else {
        return;
    };
    let held = vec![1u8; mb << 20];
    std::thread::sleep(Duration::from_secs(secs as u64));
    assert_eq!(held[held.len() - 1], 1);
}

/// A shell command line that runs the helper holding `mb` MB for `secs` s.
fn hog_command(mb: usize, secs: u64) -> String {
    let exe = std::env::current_exe().unwrap();
    format!("MEMCAP_TEST_HOG_MB={mb} MEMCAP_TEST_HOG_SECS={secs} '{}' --ignored --exact hog --quiet", exe.display())
}

/// memcap over `/bin/sh -c script`, in a session of its own: with a
/// controlling terminal, a script's `set -m` in memcap's background group
/// would be stopped by SIGTTOU.
fn memcap(limits: &str, script: &str) -> Output {
    let mut args: Vec<String> = limits.split_whitespace().map(String::from).collect();
    args.extend(["--".into(), "/bin/sh".into(), "-c".into(), script.into()]);
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_memcap"));
    // SAFETY: setsid is async-signal-safe and touches no memory of the parent.
    unsafe {
        cmd.pre_exec(|| {
            libc::setsid();
            Ok(())
        });
    }
    cmd.args(&args).stdout(Stdio::null()).output().expect("memcap")
}

fn stderr(out: &Output) -> String {
    String::from_utf8_lossy(&out.stderr).into_owned()
}

/// A fresh directory for one test's files.
fn scratch(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("memcap_{name}_{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// The pid a script wrote to `file`.
fn pid_in(file: &Path) -> i32 {
    std::fs::read_to_string(file).unwrap().trim().parse().unwrap()
}

/// Whether `pid` is gone, waiting up to two seconds for it to go.
fn gone(pid: i32) -> bool {
    let until = Instant::now() + Duration::from_secs(2);
    loop {
        // SAFETY: signal 0 only checks that the process exists.
        let exists = unsafe { libc::kill(pid, 0) == 0 };
        if !exists || ooomonitor::tools::memcap::footprint(pid).is_none() && measures_memory() {
            return true;
        }
        if Instant::now() > until {
            return false;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn the_command_exit_code_passes_through() {
    let out = memcap("1000 1000 30", "exit 3");
    assert_eq!(out.status.code(), Some(3), "{}", stderr(&out));
    assert!(stderr(&out).is_empty(), "{}", stderr(&out));
}

/// The time limit kills the whole run, a background process in a process
/// group of its own included.
#[test]
fn the_time_limit_kills_every_process_of_the_run() {
    let dir = scratch("time");
    let file = dir.join("pid");
    let started = Instant::now();
    let out = memcap("1000 1000 1", &format!("set -m; sleep 60 & echo $! > '{}'; sleep 60", file.display()));
    assert_eq!(out.status.code(), Some(124), "{}", stderr(&out));
    assert!(stderr(&out).contains("time limit 1 s"), "{}", stderr(&out));
    assert!(started.elapsed() < Duration::from_secs(20));
    assert!(gone(pid_in(&file)), "the background sleep survived");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn one_process_over_its_limit_stops_the_run() {
    if !measures_memory() {
        return;
    }
    let out = memcap("64 100000 60", &hog_command(300, 30));
    assert_eq!(out.status.code(), Some(123), "{}", stderr(&out));
    assert!(stderr(&out).contains("footprint") && stderr(&out).contains("> 64 MB"), "{}", stderr(&out));
}

/// Two processes, each under the per-process limit, over the total one; one
/// of them leads a process group of its own.
#[test]
fn the_sum_over_the_total_limit_stops_the_run() {
    if !measures_memory() {
        return;
    }
    let script = format!("{} & set -m; {} & wait", hog_command(120, 30), hog_command(120, 30));
    let out = memcap("1000 180 60", &script);
    assert_eq!(out.status.code(), Some(123), "{}", stderr(&out));
    assert!(stderr(&out).contains("total footprint") && stderr(&out).contains("> 180 MB"), "{}", stderr(&out));
}

/// SIGTERM to memcap kills the run, and memcap exits with 128 + 15.
#[test]
fn a_signal_to_memcap_stops_the_run() {
    let dir = scratch("signal");
    let file = dir.join("pid");
    let child = Command::new(env!("CARGO_BIN_EXE_memcap"))
        .args(["1000", "1000", "60", "--", "/bin/sh", "-c"])
        .arg(format!("sleep 60 & echo $! > '{}'; wait", file.display()))
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let started = Instant::now();
    while std::fs::read_to_string(&file).map_or(true, |s| !s.ends_with('\n')) {
        assert!(started.elapsed() < Duration::from_secs(10), "the script did not start");
        std::thread::sleep(Duration::from_millis(20));
    }
    // SAFETY: sends SIGTERM to the memcap child.
    unsafe {
        libc::kill(child.id() as i32, libc::SIGTERM);
    }
    let out = child.wait_with_output().unwrap();
    assert_eq!(out.status.code(), Some(128 + libc::SIGTERM), "{}", stderr(&out));
    assert!(stderr(&out).contains("signal"), "{}", stderr(&out));
    assert!(gone(pid_in(&file)), "the background sleep survived");
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn the_peak_file_holds_the_highest_footprints() {
    let dir = scratch("peak");
    let file = dir.join("peak");
    let out = Command::new(env!("CARGO_BIN_EXE_memcap"))
        .args(["1000", "1000", "60", "--peak"])
        .arg(&file)
        .args(["--", "/bin/sh", "-c"])
        .arg(format!("{}; exit 0", hog_command(40, 1)))
        .output()
        .unwrap();
    let peak = std::fs::read_to_string(&file).unwrap();
    let mb = |key: &str| -> u64 {
        peak.split_whitespace().find_map(|f| f.strip_prefix(key)).and_then(|v| v.parse().ok()).unwrap()
    };
    assert!(peak.ends_with('\n'), "{peak}");
    if measures_memory() {
        assert!(mb("peak_process_mb=") >= 40 && mb("peak_total_mb=") >= mb("peak_process_mb="), "{peak}");
    }
    assert_eq!(out.status.code(), Some(0), "{}", stderr(&out));
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn a_usage_error_exits_2() {
    let out = Command::new(env!("CARGO_BIN_EXE_memcap")).args(["1", "2", "--", "true"]).output().unwrap();
    assert_eq!(out.status.code(), Some(2));
    assert!(stderr(&out).contains("usage: memcap"), "{}", stderr(&out));
}
