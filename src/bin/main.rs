#![allow(dead_code)]

extern crate nom;
extern crate ooomonitor;
extern crate rand;
extern crate structopt;
extern crate timely;

use std::collections::HashMap;
use std::fs::File;
use std::io;
use std::io::{BufRead, BufReader, BufWriter, Read, Write};
use std::println;
use std::time::Duration;

use ooomonitor::dataflow_constructor::evaluation_plan_generator::{
    optimize_evaluation_plan, route_merged, variable_ordering,
};
use ooomonitor::operators::support::support_operators::format_record_ref;
use ooomonitor::types::{flatten_transmission_ranges, OperatorOptions, TDataTime, Valuation};
use ooomonitor::{check_monitorable, create_dataflow, generate_evaluation_plan, parse_formula, Formula};
use ooomonitor::dataflow_constructor::type_system::TypeSystem;
use ooomonitor::types::extract_base_blue_prints;
use ooomonitor::building_blocks::fast_hash::FastMap;
use rand::RngExt;
use std::path::PathBuf;
use structopt::StructOpt;
use timely::dataflow::operators::capture::Capture;
use timely::dataflow::operators::capture::Event;
use timely::dataflow::operators::vec::UnorderedInput;
use timely::dataflow::operators::Probe;
use timely::worker::Worker;

use ooomonitor::parser::csv_parser::{
    apply_signature_to_segments, parse_file_to_segments, parser_extended_wrapper, ParserReturn,
    Segment,
};
use ooomonitor::parser::signature_parser::parse_signature;
use ooomonitor::progress::{release_drain, warm_up_timestamps, InputFeeder, Timestamps};

#[derive(Debug, StructOpt)]
#[structopt(
    name = "Timelymon",
    about = "Timelymon is a First-Order Monitoring tool which transparently supports parallel workers."
)]
pub struct ProgArgs {
    /// Policy string. Example: "((ONCE [0, 7] A(x,y)) AND B(y,z)) AND (NOT EVENTUALLY [0, 7] C(z, x))"
    policy: String,

    /// Data set file. Example: data/50K50TS.csv. If not set TimelyMon will expect a data stream from stdin
    file: Option<PathBuf>,

    ///Number of parallel worker
    #[structopt(short = "w", long, default_value = "1")]
    workers: usize,

    /// check the formula and return
    #[structopt(short = "c", long)]
    check: bool,

    /// Signature file, e.g. data/Linear/sig.sig (short flag is `-s`; the
    /// step size is `-S`, capital)
    #[structopt(short = "s", long)]
    sig_file: Option<String>,

    /// Save output to file
    #[structopt(short = "o", long)]
    output_file: Option<String>,

    /// write to file, or stdout when no --output-file is given (0), print to
    /// stdout (1), batched print to stdout (2) or disregard output (3)
    #[structopt(short = "m", long, default_value = "0")]
    mode_out_put: usize,

    /// Number of events that cause a computation step
    #[structopt(short = "S", long, default_value = "1000")]
    step: usize,

    /// Batched output: number of outputs grouped together when -m 2 is set
    #[structopt(short = "b", long, default_value = "1")]
    batch_output: usize,

    /// initial clean up threshold Future (NEXT and the merged connectives): GC
    /// is attempted once the fraction of the tracked mean state range lying
    /// at-or-below the elapsed frontier exceeds this value in [0, 1) (0.0 =
    /// eager, near 1.0 = lazy); the threshold then self-tunes by
    /// --clean-up-step. EVENTUALLY and UNTIL clean each key once its due window
    /// is settled and take no threshold
    #[structopt(long, default_value = "0.1")]
    future_temporal_clean_up: f64,

    /// initial clean up threshold Past (PREVIOUS, the LETPAST ONCE aggregation
    /// and the merged connectives): same fraction-outdated semantics as
    /// --future-temporal-clean-up. ONCE and SINCE clean each key once its due
    /// window is settled and take no threshold
    #[structopt(long, default_value = "0.1")]
    past_temporal_clean_up: f64,

    /// initial clean up threshold Relational: same fraction-outdated semantics
    /// as --future-temporal-clean-up
    #[structopt(long, default_value = "0.1")]
    relational_clean_up: f64,

    /// dynamic update of the clean-up threshold: step by which the
    /// fraction-outdated threshold self-adjusts after useful/useless clean-up
    /// passes (adaptive threshold is capped at 0.95)
    #[structopt(long = "clean-up-step", default_value = "0.025")]
    clean_up_step: f64,

    /// inject latency markers (online experiments only)
    #[structopt(short = "l", long)]
    latency_marker: bool,

    /// stdin input: step as soon as no further input is waiting, instead of
    /// after -S facts or a claim. While the monitor keeps up, each line is
    /// processed when it arrives; what arrives while it is busy goes into the
    /// next step, at most -S facts. Not with -l, which steps after every line
    /// itself; a file always has input waiting, so file input is unchanged
    #[structopt(long = "eager-steps")]
    eager_steps: bool,

    /// Stdin input, not with -l: after every step that took input, finish
    /// processing it (step until no operator is pending, at most 64 steps)
    /// and print `#progress N` on stdout, N = input lines read so far (claims,
    /// skipped and malformed lines included). For online replays that pace
    /// the input without waiting for an answer per line: the line tells when
    /// the input up to line N has been processed. Exact with one worker; with
    /// more it covers worker 0's share
    #[structopt(long)]
    progress: bool,

    #[structopt(short = "B", long)]
    batch_delimiter: Option<String>,

    /// Number of random tp->ts pairs pre-fed to the dataflow before the
    /// segment loop in file mode (timestamp warm-up), drawn from the
    /// timestamps the file's lines give; defaults to 1000, capped at the
    /// number of those; 0 disables the warm-up
    #[structopt(short = "t", long)]
    tssamples: Option<usize>,

    /// EXPERIMENTAL: route eligible AND / OR / AND-NOT shapes whose sides are
    /// unary temporal operators (ONCE / EVENTUALLY) to the merged
    /// TemporalConnective operators (fused evaluation: the temporal side's
    /// satisfactions are probed in place instead of being transmitted).
    /// Default off; off is guaranteed plan-identical to previous behavior.
    #[structopt(long = "merged-connectives")]
    merged_connectives: bool,

    /// The input promises tp = ts: a time point's number is its timestamp and
    /// every timestamp unit is a time point (a feed numbered by the second with
    /// every second populated). The trace then runs from the lowest time point
    /// that a fact or timestamp line, an ELAPSED claim or a WATERMARK names
    /// (WATERMARK w names w - 1, the highest it settles) to the highest one
    /// named, and every time point in between has its number as its
    /// timestamp, also one that only a claim settles and an empty one that no
    /// line names: verdicts there are given even where the run without the
    /// flag cannot decide them. Time
    /// points below the lowest one named are not part of the trace and get no
    /// verdict, except inside a LETPAST definition, whose operators know only
    /// the time points the input named: they can give verdicts below the trace
    /// (an EVENTUALLY or a NOT UNTIL with an unbounded interval, for example),
    /// and through the recursion those can change verdicts inside the trace.
    /// On B(1,1) at 10 and A(1,1) at 14, LETPAST r(x0) = (EVENTUALLY [2,*)
    /// A(x0,x0)) OR (PREVIOUS [1,1] r(x0)) IN (B(x0,x0) AND ((NOT C(x0,x0))
    /// SINCE [2,5] r(x0))) gives (1) at 10, from r below the trace. Outside
    /// LETPAST definitions SINCE, UNTIL, their negations and aggregations,
    /// EVENTUALLY and NEXT answer timestamps by arithmetic, without waiting for
    /// them; a bounded ONCE over facts does too where the formula meets its
    /// verdicts with facts (joined with them, or negated under them); ONCE
    /// otherwise and PREVIOUS know the timestamps
    /// of the time points the input named. A fact without a timestamp gets its
    /// tp; a fact or timestamp line whose timestamp differs from its tp breaks
    /// the promise and is dropped, with a warning. An ELAPSED claim itself
    /// gives no timestamp. The time points that join the trace together go to
    /// the operators as one
    /// message, however many they are: a claim ten billion time points away
    /// costs what a near one costs. Not with --merged-connectives
    #[structopt(long = "tp-eq-ts")]
    tp_eq_ts: bool,
    /// Evaluate `B AND ((NOT A) SINCE C)` as a negated SINCE joined with B
    /// (every verdict of the SINCE is computed) instead of the default lazy
    /// join, where each fact of B asks the SINCE at its own time point. For
    /// comparing the two; verdicts are the same
    #[structopt(long = "eager-neg-since")]
    eager_neg_since: bool,

}

/// Main-thread pre-flight type check. Runs the same parse + plan + type
/// resolution the dataflow builder would, on the main thread, capturing any
/// panic. Recognized build-time errors (unknown predicate, SUM/AVG/MED over a
/// string column, a variable of two types, malformed signature) become a clean
/// `Err(reason)` -> exit 2;
/// any other panic (an operator `infer_type` does not cover, or a top-level
/// None) is a pre-flight COVERAGE gap, not a formula error, so it returns Ok
/// and the normal build proceeds unchanged -- a valid formula is never rejected
/// here. Uses the non-merged optimized plan (infer_type does not type the
/// merged-connective nodes, and the types are identical either way).
fn preflight_type_check(policy: &str, options: &OperatorOptions) -> Result<(), String> {
    let captured = std::sync::Arc::new(std::sync::Mutex::new(String::new()));
    let sink = captured.clone();
    let saved_hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        let msg = info
            .payload()
            .downcast_ref::<&str>()
            .map(|s| (*s).to_string())
            .or_else(|| info.payload().downcast_ref::<String>().cloned())
            .unwrap_or_default();
        *sink.lock().unwrap() = msg;
    }));
    let pol = policy.to_string();
    let sig_file = options.get_signature_file();
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
        let plan = generate_evaluation_plan(&parse_formula(&pol));
        let optimized = optimize_evaluation_plan(plan);
        let blue_prints = extract_base_blue_prints(optimized.clone());
        let mut type_system = TypeSystem::build_type_system(sig_file);
        let base = type_system.infuse_signature(blue_prints);
        let base_map: FastMap<_, _> = base.into_iter().map(|(s, e)| (e, s)).collect();
        // Recurse the whole plan so every aggregation arm is visited.
        let _ = type_system.infer_type(String::new(), vec![], optimized, base_map);
    }));
    std::panic::set_hook(saved_hook);
    match result {
        Ok(()) => Ok(()),
        Err(_) => {
            let msg = captured.lock().unwrap().clone();
            let genuine = msg.contains("undefined on the string column")
                || msg.contains("Predicate not in Signature")
                || msg.contains("No signature known")
                || msg.contains("on one side and")
                || msg.contains("Cst survived");
            if genuine {
                Err(msg)
            } else {
                Ok(())
            }
        }
    }
}

fn main() {
    // A panicking timely worker thread leaves its capabilities held forever:
    // the surviving workers park waiting for progress that never comes and
    // the process hangs at 0% CPU instead of failing (Bug 8 wedge). Escalate
    // worker-thread panics to an abort so harnesses see a crash, not a
    // timeout. The default hook still prints the panic message first.
    let default_hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        default_hook(info);
        let is_worker = std::thread::current()
            .name()
            .map_or(false, |n| n.starts_with("timely:work"));
        if is_worker {
            std::process::abort();
        }
    }));

    let args = ProgArgs::from_args();
    let mut options = OperatorOptions::new();

    let policy = args.policy;
    let some_path_data = args.file;
    let sig_file = args.sig_file;

    // C3 guard: older docs showed `-s` as the step flag, but `-s` is the
    // signature file (step is `-S`), so `-s 1` silently set a bogus
    // signature path that parse_signature then silently failed on. A
    // non-existent signature path is far more likely a flag mix-up than a
    // real input — warn on stderr (non-fatal, behavior unchanged).
    if let Some(p) = &sig_file {
        if !std::path::Path::new(p).exists() {
            eprintln!(
                "warning: signature file `{p}` does not exist (note: -s/--sig-file is the signature file; the step size is -S/--step)"
            );
        }
    }

    options.set_signature_file(sig_file);
    options.set_workers(args.workers);
    options.set_output_file(args.output_file);
    options.set_step(args.step);
    options.set_output_batch(args.batch_output);
    options.set_samples(args.tssamples);

    match args.batch_delimiter {
        None => options.set_batch_delimiter("#".to_string()),
        Some(delimiter) => options.set_batch_delimiter(delimiter),
    }

    options.set_future_temporal_clean_up(args.future_temporal_clean_up);
    options.set_past_temporal_clean_up(args.past_temporal_clean_up);
    options.set_relational_clean_up(args.relational_clean_up);
    options.set_clean_up_step(args.clean_up_step);
    if args.merged_connectives && args.tp_eq_ts {
        eprintln!(
            "error: --merged-connectives cannot be combined with --tp-eq-ts: the merged connectives read one \
             time point per time message, and under --tp-eq-ts a time message names a range of them"
        );
        std::process::exit(2);
    }
    options.set_merged_connectives(args.merged_connectives);
    options.set_tp_eq_ts(args.tp_eq_ts);
    options.set_lazy_neg_since(!args.eager_neg_since);

    let out_put_mode = match args.mode_out_put {
        // 3 (disregard output) is documented in the README and legal.
        0..=3 => args.mode_out_put,
        _ => {
            // stderr, not stdout: the stdout stream is the verdict contract.
            eprintln!(
                "warning: output mode {} is invalid, disregarding output",
                args.mode_out_put
            );
            3
        }
    };
    options.set_output_mode(out_put_mode);

    // Check if policy is a file
    let new_policy = if let Ok(mut f) = File::open(policy.clone()) {
        let mut res = String::with_capacity(8);
        let _ = f.read_to_string(&mut res);
        res
    } else {
        policy
    };

    // P6 gate: reject unmonitorable formulas up front with a readable reason
    // and exit code 2, instead of a timely-worker panic (which pre-fix even
    // exited with code 0) deep inside dataflow construction.
    if let Err(reason) = check_monitorable(&parse_formula(&new_policy)) {
        eprintln!("error: formula is not monitorable: {reason}");
        std::process::exit(2);
    }

    // Type/build pre-flight (main thread): resolve the plan's types and convert
    // the recognized build-time rejections -- unknown predicate, aggregation
    // over a string column, malformed signature -- into a clean exit-2
    // diagnostic, instead of a timely-worker abort deep inside dataflow
    // construction. It deliberately rejects ONLY those known cases; any other
    // panic (an operator infer_type does not type, a top-level None) is treated
    // as a coverage gap and falls through to the normal build unchanged, so a
    // valid formula is never rejected here.
    if let Err(reason) = preflight_type_check(&new_policy, &options) {
        eprintln!("error: {reason}");
        std::process::exit(2);
    }

    if args.check {
        let expr = generate_evaluation_plan(&parse_formula(&new_policy.clone()));
        let vars = variable_ordering(expr.clone());
        if vars.is_empty() {
            println!("Order of free variables: ()")
        } else {
            let s = vars.join(", ");
            println!("Order of free variables: ({})", s);
        }
        // The plan create_dataflow will actually lower: post-optimize, post
        // merged-connective routing (route_merged is a pure no-op unless
        // --merged-connectives is set, so without the flag this is exactly
        // today's optimized plan). Debug formatting on purpose:
        // print_expression_as_mfotl has no arms for the merged nodes and
        // panics on them via its catch-all.
        let routed = route_merged(optimize_evaluation_plan(expr), &options);
        println!("Routed plan: {:?}", routed);
        return;
    }

    // (monitorability checked above)

    let (res, timestamps) = if let Some(path_data) = some_path_data {
        if args.progress {
            eprintln!("error: --progress reports stdin input; file input runs without it");
            std::process::exit(2);
        }
        let (r, tpts) = execute_from_file(new_policy.clone(), path_data.clone(), options.clone());
        (r, tpts)
    } else {
        if args.latency_marker && args.eager_steps {
            eprintln!("error: --eager-steps steps on stdin input; -l steps after every line itself");
            std::process::exit(2);
        }
        if args.latency_marker && args.progress {
            eprintln!("error: --progress reports stdin input; -l answers every line itself");
            std::process::exit(2);
        }
        let (r, tpts) = if args.latency_marker {
            execute_with_latency_markers(new_policy.clone(), options.clone())
        } else {
            execute_from_stdin(new_policy.clone(), options.clone(), args.eager_steps, args.progress)
        };
        (r, tpts)
    };

    if res.is_empty() {
        return;
    }

    // C2: deterministic output — the collected result map iterates in
    // HashMap order, which changes from run to run; emit verdicts sorted by
    // time point (the README documents mode-0 output as sorted).
    let mut res = res;
    res.sort_unstable_by_key(|(tp, _)| *tp);

    let mut rendered = String::with_capacity(res.len() * 32);
    for (tp, flow) in &res {
        let out = flow
            .iter()
            .flat_map(|val| {
                if val.is_empty() {
                    None
                } else {
                    Some(format_record_ref(val))
                }
            })
            .collect::<Vec<String>>()
            .join(" ");

        let ts = timestamps
            .get(*tp)
            .map(|v| v.to_string())
            .unwrap_or_else(|| "?".to_string());
        rendered.push_str(&format!("@{ts} (time point {tp}): {}\n", out));
    }

    let write_result = match options.get_output_file() {
        // C2: `-m 0` without `-o` used to compute everything and print
        // NOTHING, silently; fall back to stdout (with a note on stderr) so
        // the default invocation is not a silent no-op.
        None => {
            eprintln!(
                "note: output mode 0 without --output-file: writing verdicts to stdout"
            );
            let mut out = io::stdout();
            out.write_all(rendered.as_bytes()).and_then(|()| out.flush())
        }
        // C2: write_all instead of write (which may write only a prefix) and
        // surfaced IO errors instead of `let _ =` swallowing them.
        Some(file_name) => File::create(&file_name).and_then(|file| {
            let mut buff = BufWriter::new(file);
            buff.write_all(rendered.as_bytes()).and_then(|()| buff.flush())
        }),
    };
    if let Err(e) = write_result {
        eprintln!("error: cannot write verdict output: {e}");
        std::process::exit(1);
    }
}

/// A line the parser refuses (`>ELAPSED tp @ ts<`) stops the run with exit
/// code 2: going on without its claim would report on other input than the
/// one given. What was printed before stays printed.
fn stop_at_refused_line(message: &str) -> ! {
    let _ = io::stdout().flush();
    eprintln!("error: {message}");
    std::process::exit(2);
}

fn execute_with_latency_markers(
    policy: String,
    options: OperatorOptions,
) -> (Vec<(usize, Vec<Valuation>)>, Timestamps) {
    let (send, recv) = std::sync::mpsc::channel();
    let send = std::sync::Arc::new(std::sync::Mutex::new(send));

    let (tp_send, tp_recv) = std::sync::mpsc::channel();
    let tp_send = std::sync::Arc::new(std::sync::Mutex::new(tp_send));

    let output_mode = options.get_output_mode();
    let batch_delimiter = options.get_batch_delimiter();
    let tp_eq_ts = options.tp_eq_ts();
    // P8: if a signature is loaded, its column types govern parsed values.
    let sig_preds = options
        .get_signature_file()
        .and_then(parse_signature)
        .unwrap_or_default();

    let x = timely::execute(
        timely::Config::process(options.get_workers()),
        move |worker| {
            let mut event_count = 0usize;
            let send = send.lock().unwrap().clone();
            let tp_send = tp_send.lock().unwrap().clone();
            let (input, cap, time_input, time_cap, _probe) = worker
                .dataflow::<TDataTime, _, _>(|scope| {
                    let ((time_input, time_cap), time_stream) = scope.new_unordered_input();
                    let ((input, input_cap), stream) = scope.new_unordered_input();

                    let (_attrs, output) = create_dataflow::<TDataTime>(
                        parse_formula(&policy),
                        stream,
                        time_stream,
                        options.clone(),
                    );

                    let (probe, output) = output.probe();
                    output.capture_into(send);

                    (input, input_cap, time_input, time_cap, probe)
                });

            if worker.index() == 0 {
                let mut feeder =
                    InputFeeder::new(input, cap, time_input, time_cap, tp_eq_ts, sig_preds.clone());
                for (line_no, line_res) in io::stdin().lines().enumerate() {
                    if let Ok(lines) = line_res {
                        // A fact that gives a new time point its timestamp can
                        // close future windows on its own (the next time
                        // point's timestamp is all a window needs), so such a
                        // line is drained like a claim.
                        let mut new_ts = false;
                        // split lines separated by # here and then call a step after
                        for line in lines.split(&batch_delimiter) {
                            match parser_extended_wrapper(line) {
                                ParserReturn::Data(tp, ts, val) => {
                                    if feeder.fact(tp, ts, val).gave_ts {
                                        new_ts = true;
                                    }
                                    event_count += 1;
                                }
                                ParserReturn::Timestamp(tp, ts) => {
                                    if feeder.timestamp_line(tp, ts).gave_ts {
                                        new_ts = true;
                                    }
                                    event_count += 1;
                                }
                                ParserReturn::Watermark(wm) => {
                                    // Propagate to RELEASE on this line, not
                                    // the next (see release_drain).
                                    if feeder.watermark(wm) {
                                        release_drain(worker);
                                    }
                                    event_count += 1;
                                }
                                ParserReturn::Elapsed(tp) => {
                                    feeder.elapsed(tp);
                                    // Same release drain as the watermark arm:
                                    // an elapse settles this point now, and its
                                    // verdicts must not wait for later input.
                                    release_drain(worker);
                                    event_count += 1;
                                }
                                ParserReturn::Refused(why) => {
                                    stop_at_refused_line(&format!("cannot read input line {}: `{line}`: {why}", line_no + 1))
                                }
                                ParserReturn::Error(_s) => {
                                    // P9/P10: report instead of silently skipping
                                    if !line.trim().is_empty() {
                                        eprintln!("warning: cannot parse input line: `{}`", line);
                                    }
                                    event_count += 1;
                                }
                            }
                        }

                        if new_ts {
                            // Same bounded drain as the claim arms.
                            release_drain(worker);
                        }
                        worker.step();
                        println!("Event count {event_count}");
                    }
                }
                let (timestamps, _) = feeder.finish();

                if output_mode == 0 {
                    let _ = tp_send.send(timestamps);
                }
            }
        },
    );

    if output_mode == 0 {
        x.unwrap();
        // Worker 0 sends the timestamps it gave, once.
        let timestamps = tp_recv.recv().unwrap_or(Timestamps::Map(HashMap::new()));

        let mut tmp_res: HashMap<usize, Vec<Valuation>> = HashMap::new();
        for event in recv {
            if let Event::Messages(_time, data) = event {
                for (val, tps) in data {
                    for tp in flatten_transmission_ranges(tps) {
                        tmp_res
                            .entry(tp)
                            .or_insert_with(|| Vec::new())
                            .push(val.clone());
                    }
                }
            }
        }

        let res = tmp_res.into_iter().collect();
        return (res, timestamps);
    }

    (vec![], Timestamps::Map(HashMap::new()))
}

/// Stdin is read in chunks of this many bytes, larger than `Stdin`'s own
/// buffer, so those reads bypass it and nothing read hides there:
/// `reader.buffer()` and `stdin_has_input` together tell whether a further line
/// has arrived (--eager-steps).
const STDIN_READ_BUFFER: usize = 64 * 1024;

/// --eager-steps: whether stdin has input waiting (or has reached its end),
/// without blocking. On an error the input counts as waiting: no eager step,
/// as without the flag.
fn stdin_has_input() -> bool {
    let mut fd = libc::pollfd {
        fd: libc::STDIN_FILENO,
        events: libc::POLLIN,
        revents: 0,
    };
    // SAFETY: one valid pollfd and a zero timeout, so poll returns at once.
    unsafe { libc::poll(&mut fd, 1, 0) != 0 }
}

/// Step the worker until its local activation queue is empty, bounded. A
/// message crosses one operator per scheduling pass, so the verdicts a
/// claim releases need a few passes to reach the sink; without this they
/// would wait for the next input line. `empty_for()` reports `Some(0)` while an
/// activation is pending. Entries scheduled by a pass stay listed until the next
/// pass drains them, so the loop ends one idle pass after the wave settles
/// (the fixed 64-step loop never ends early: `step()` only reports whether
/// dataflows remain).
fn settle(worker: &mut Worker, max_steps: usize) {
    for _ in 0..max_steps {
        worker.step();
        let pending =
            worker.activations().borrow().empty_for() == Some(Duration::from_secs(0));
        if !pending {
            break;
        }
    }
}

fn execute_from_stdin(
    policy: String,
    options: OperatorOptions,
    eager: bool,
    progress: bool,
) -> (Vec<(usize, Vec<Valuation>)>, Timestamps) {
    let (send, recv) = std::sync::mpsc::channel();
    let send = std::sync::Arc::new(std::sync::Mutex::new(send));

    let (tp_send, tp_recv) = std::sync::mpsc::channel();
    let tp_send = std::sync::Arc::new(std::sync::Mutex::new(tp_send));

    let output_mode = options.get_output_mode();
    let tp_eq_ts = options.tp_eq_ts();
    // P8: if a signature is loaded, its column types govern parsed values.
    let sig_preds = options
        .get_signature_file()
        .and_then(parse_signature)
        .unwrap_or_default();

    let x = timely::execute(
        timely::Config::process(options.get_workers()),
        move |worker| {
            let mut threshold = 0;
            let send = send.lock().unwrap().clone();
            let tp_send = tp_send.lock().unwrap().clone();
            let (input, cap, time_input, time_cap, _probe) = worker
                .dataflow::<TDataTime, _, _>(|scope| {
                    let ((time_input, time_cap), time_stream) =
                        scope.new_unordered_input::<usize>();
                    let ((input, input_cap), stream) = scope.new_unordered_input::<Formula>();

                    let (_attrs, output) = create_dataflow::<TDataTime>(
                        parse_formula(&policy),
                        stream,
                        time_stream,
                        options.clone(),
                    );

                    let (probe, output) = output.probe();
                    output.capture_into(send);

                    (input, input_cap, time_input, time_cap, probe)
                });

            if worker.index() == 0 {
                let mut feeder =
                    InputFeeder::new(input, cap, time_input, time_cap, tp_eq_ts, sig_preds.clone());
                let mut reader = BufReader::with_capacity(STDIN_READ_BUFFER, io::stdin());
                let mut raw = Vec::new();
                // --eager-steps: facts were given since the last release drain.
                let mut unstepped = false;
                // --progress: the input lines read (a line is given to the
                // dataflow as it is read) and the last count printed.
                let mut lines_read = 0usize;
                let mut printed_upto = 0usize;
                // --progress: finish what was given (settle), then report how
                // far the given input reaches.
                macro_rules! report {
                    () => {
                        settle(worker, 64);
                        if lines_read > printed_upto {
                            println!("#progress {lines_read}");
                            printed_upto = lines_read;
                        }
                    };
                }
                // A work step after -S facts; a reported one under --progress.
                macro_rules! step {
                    () => {
                        if progress {
                            report!();
                        } else {
                            worker.step();
                        }
                    };
                }
                // One bounded release drain, as on a claim: step until the
                // dataflow is quiet (two idle steps in a row), at most 64 steps.
                // Under --progress a reported step instead.
                macro_rules! drain {
                    () => {
                        if progress {
                            report!();
                        } else {
                            release_drain(worker);
                        }
                    };
                }
                // A fact or timestamp line was given: a work step at once
                // under -S 1, else after -S such lines.
                macro_rules! given {
                    () => {
                        if options.get_step() == 1 {
                            step!();
                        } else {
                            threshold += 1;
                            unstepped = true;
                        }
                    };
                }
                loop {
                    raw.clear();
                    match reader.read_until(b'\n', &mut raw) {
                        Ok(0) | Err(_) => break,
                        Ok(_) => lines_read += 1,
                    }
                    // As `lines()` did: without the line break, and a line that
                    // is not UTF-8 is skipped.
                    if raw.last() == Some(&b'\n') {
                        raw.pop();
                        if raw.last() == Some(&b'\r') {
                            raw.pop();
                        }
                    }
                    if let Ok(line) = std::str::from_utf8(&raw) {
                        match parser_extended_wrapper(line) {
                            ParserReturn::Data(tp, ts, val) => {
                                feeder.fact(tp, ts, val);
                                given!();
                            }
                            ParserReturn::Timestamp(tp, ts) => {
                                feeder.timestamp_line(tp, ts);
                                given!();
                            }
                            ParserReturn::Watermark(wm) => {
                                feeder.watermark(wm);
                                // Same as the elapse below: propagate to release.
                                drain!();
                                if eager {
                                    unstepped = false;
                                    threshold = 0;
                                }
                            }
                            ParserReturn::Elapsed(tp) => {
                                feeder.elapsed(tp);
                                // Propagate the completeness signal far enough
                                // to actually RELEASE, not just one hop: a lone
                                // elapse otherwise sits until a higher point or
                                // EOF advances the frontier. Bounded so a cyclic
                                // (LETPAST) or self-activating dataflow can never
                                // spin; breaks early once the wave is quiescent.
                                drain!();
                                if eager {
                                    unstepped = false;
                                    threshold = 0;
                                }
                            }
                            ParserReturn::Refused(why) => {
                                stop_at_refused_line(&format!("cannot read input line {lines_read}: `{line}`: {why}"))
                            }
                            ParserReturn::Error(s) => {
                                // stderr, not stdout: the stdout stream is the
                                // verdict contract (WhyMyMon consumes it).
                                eprintln!("Parser Error: {}", s);
                            }
                        }
                    }

                    if threshold >= options.get_step() {
                        step!();
                        threshold = 0;
                    }
                    // --eager-steps: everything that has arrived is given and no
                    // further line waits, so release it now instead of waiting
                    // for -S facts or the next claim. Under --progress lines that
                    // gave nothing (malformed, skipped) are reported this way too.
                    let unreported = progress && lines_read > printed_upto;
                    if eager
                        && (unstepped || unreported)
                        && !reader.buffer().contains(&b'\n')
                        && !stdin_has_input()
                    {
                        drain!();
                        unstepped = false;
                        threshold = 0;
                    }
                }
                if progress {
                    settle(worker, 64);
                    // The whole input is read, trailing skipped lines included.
                    if lines_read > printed_upto {
                        println!("#progress {lines_read}");
                    }
                } else {
                    worker.step();
                }
                let (timestamps, _) = feeder.finish();

                if output_mode == 0 {
                    let _ = tp_send.send(timestamps);
                }
            }
        },
    );

    if output_mode == 0 {
        x.unwrap();
        // Worker 0 sends the timestamps it gave, once.
        let timestamps = tp_recv.recv().unwrap_or(Timestamps::Map(HashMap::new()));

        let mut tmp_res: HashMap<usize, Vec<Valuation>> = HashMap::new();
        for event in recv {
            if let Event::Messages(_time, data) = event {
                for (val, tps) in data {
                    for tp in flatten_transmission_ranges(tps) {
                        tmp_res
                            .entry(tp)
                            .or_insert_with(|| Vec::new())
                            .push(val.clone());
                    }
                }
            }
        }

        let res = tmp_res.into_iter().collect();
        return (res, timestamps);
    }

    (vec![], Timestamps::Map(HashMap::new()))
}

fn execute_from_file(
    policy: String,
    path_data: PathBuf,
    options: OperatorOptions,
) -> (Vec<(usize, Vec<Valuation>)>, Timestamps) {
    let (send, recv) = std::sync::mpsc::channel();
    let send = std::sync::Arc::new(std::sync::Mutex::new(send));

    let (tp_send, tp_recv) = std::sync::mpsc::channel();
    let tp_send = std::sync::Arc::new(std::sync::Mutex::new(tp_send));
    let output_mode = options.get_output_mode();
    let tp_eq_ts = options.tp_eq_ts();

    let x = timely::execute(
        timely::Config::process(options.get_workers()),
        move |worker| {
            let mut threshold = 0;
            let send = send.lock().unwrap().clone();
            let tp_send = tp_send.lock().unwrap().clone();

            let (input, cap, time_input, time_cap, _probe) = worker
                .dataflow::<TDataTime, _, _>(|scope| {
                    let ((time_input, time_cap), time_stream) = scope.new_unordered_input();
                    let ((input, input_cap), stream) = scope.new_unordered_input();

                    let (_attrs, output) = create_dataflow::<TDataTime>(
                        parse_formula(&policy),
                        stream,
                        time_stream,
                        options.clone(),
                    );

                    let (probe, output) = output.probe();
                    output.capture_into(send);

                    (input, input_cap, time_input, time_cap, probe)
                });

            // Send data and step the workers
            if worker.index() == 0 {
                let mut segments = match parse_file_to_segments(path_data.clone()) {
                    Ok(segments) => segments,
                    Err(e) => stop_at_refused_line(&format!("cannot read {e}")),
                };
                // P8: reconcile per-record type inference with the declared
                // signature before feeding the dataflow.
                if let Some(sig_path) = options.get_signature_file() {
                    if let Some(sig_preds) = parse_signature(sig_path) {
                        apply_signature_to_segments(&mut segments, &sig_preds);
                    }
                }
                // The warm-up samples the timestamps the feed below gives,
                // and no other.
                let warm_up = warm_up_timestamps(&segments, tp_eq_ts);
                let n = options.get_samples().min(warm_up.len());
                let sampled: Vec<(usize, usize)> = {
                    let mut rng = rand::rng();
                    (0..n).map(|_| warm_up[rng.random_range(0..warm_up.len())]).collect()
                };

                // The signature is applied to the segments above.
                let mut feeder =
                    InputFeeder::new(input, cap, time_input, time_cap, tp_eq_ts, Vec::new());
                for (tp, ts) in sampled {
                    feeder.prefeed_timestamp(tp, ts);
                }

                for segs in segments {
                    match segs {
                        Segment::Epoch(wm) => {
                            feeder.watermark(wm);
                            worker.step();
                        }
                        Segment::Seg(tp, ts, val) => {
                            // parse_file_to_segments emits an empty carrier
                            // segment before each Epoch when no data arrived
                            // since the last watermark — nothing to feed (its
                            // ts is always a duplicate of the non-empty
                            // segment that introduced it), and warning about
                            // it as a dropped fact would mislead.
                            if val.is_empty() {
                                continue;
                            }
                            let n = val.len();
                            if feeder.segment(tp, ts, val).admitted {
                                threshold += n;
                            }
                        }
                        Segment::Timestamp(tp, ts) => {
                            // Counts towards -S as one fact line does.
                            if feeder.timestamp_line(tp, ts).admitted {
                                threshold += 1;
                            }
                        }
                    }

                    if threshold >= options.get_step() {
                        worker.step();
                        threshold = 0;
                    }
                }

                worker.step();
                let (timestamps, _) = feeder.finish();

                if output_mode == 0 {
                    let _ = tp_send.send(timestamps);
                }
            }
        },
    );

    if output_mode == 0 {
        x.unwrap();
        // Worker 0 sends the timestamps it gave, once.
        let timestamps = tp_recv.recv().unwrap_or(Timestamps::Map(HashMap::new()));

        let mut tmp_res: HashMap<usize, Vec<Valuation>> = HashMap::new();
        for event in recv {
            if let Event::Messages(_, data) = event {
                for (val, tps) in data {
                    for tp in flatten_transmission_ranges(tps) {
                        tmp_res
                            .entry(tp)
                            .or_insert_with(|| Vec::new())
                            .push(val.clone());
                    }
                }
            }
        }

        let res = tmp_res.into_iter().collect();
        return (res, timestamps);
    }

    (vec![], Timestamps::Map(HashMap::new()))
}
