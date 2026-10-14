#![allow(dead_code)]

extern crate nom;
extern crate ooomonitor;
extern crate rand;
extern crate structopt;
extern crate timely;

use std::collections::BTreeMap;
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
use ooomonitor::types::TDataTime::TimePoint;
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
    apply_signature_to_fact, apply_signature_to_segments, parse_file_to_segments,
    parser_extended_wrapper, ParserReturn, Segment,
};
use ooomonitor::parser::signature_parser::parse_signature;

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
    /// segment loop in file mode (timestamp warm-up); defaults to 1000,
    /// capped at the number of segments; 0 disables the warm-up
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
    /// every second populated). A bounded ONCE or EVENTUALLY over facts then
    /// knows each time point's timestamp before it arrives and answers window
    /// queries by arithmetic, wherever the formula meets its verdicts with facts
    /// (joined with them, or negated under them). Arithmetic also dates the
    /// time points the input does not date, before the first, after the last
    /// and in a gap, and only such a meeting discards the verdicts there; every
    /// other window (also one over a window) and operator stays dated, but for
    /// the lazy negated SINCE join, whose window is arithmetic where B and C
    /// hold at delivered time points only. The verdicts are those without the
    /// flag: the time domain still ends at the last time point the input
    /// dated. A fact without a timestamp is dated with its tp; a fact or
    /// ELAPSED claim whose timestamp differs from its tp breaks the promise:
    /// the fact is dropped and the claim's timestamp is not used, with a
    /// warning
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
/// string column, malformed signature) become a clean `Err(reason)` -> exit 2;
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

    let (res, tp_to_ts) = if let Some(path_data) = some_path_data {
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

        let ts = tp_to_ts
            .get(tp)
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

fn execute_with_latency_markers(
    policy: String,
    options: OperatorOptions,
) -> (Vec<(usize, Vec<Valuation>)>, HashMap<usize, usize>) {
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
            let mut tp_to_ts: HashMap<usize, usize> = HashMap::with_capacity(8);
            let send = send.lock().unwrap().clone();
            let tp_send = tp_send.lock().unwrap().clone();
            let (mut input, cap, mut time_input, time_cap, _probe) = worker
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
                let mut guard = SourceGuard::new(tp_eq_ts);
                let mut islands = IslandInputs::new(cap, time_cap);
                for line_res in io::stdin().lines() {
                    if let Ok(lines) = line_res {
                        // A fact that dates a new time-point can close future
                        // windows on its own (the next time-point's timestamp
                        // is all a window needs), so such a line is drained
                        // like a claim.
                        let mut dated = false;
                        // split lines separated by # here and then call a step after
                        for line in lines.split(&batch_delimiter) {
                            match parser_extended_wrapper(line) {
                                ParserReturn::Data(tp, ts, mut val) => {
                                    if guard.admit_fact(tp) && guard.admit_tp_eq_ts(tp, ts) {
                                        let ts = if tp_eq_ts { Some(tp) } else { ts };
                                        if ts.is_some() {
                                            // ts-monotonicity check (see SourceGuard). Idempotent
                                            // per tp; driven by this ordered loop so it also covers any
                                            // tps the file-mode warm-up pre-fed. The ts belongs to the
                                            // tp, so it is fed even if this record is later dropped.
                                            guard.check_ts(tp, ts.unwrap());
                                            if !tp_to_ts.contains_key(&tp) {
                                                if let Some(tc) = islands.mint_time(tp) {
                                                    time_input
                                                        .activate()
                                                        .session(&tc)
                                                        .give(ts.unwrap());
                                                    tp_to_ts.entry(tp).or_insert(ts.unwrap());
                                                    dated = true;
                                                }
                                            }
                                        }
                                        match apply_signature_to_fact(&mut val, &sig_preds, tp) {
                                            Ok(()) => {
                                                if let Some(dc) = islands.mint_data(tp) {
                                                    input.activate().session(&dc).give(val);
                                                } else {
                                                    guard.reject_elapsed(tp);
                                                }
                                            }
                                            Err(reason) => guard.warn_malformed(&reason),
                                        }
                                    }
                                    event_count += 1;
                                }
                                ParserReturn::Watermark(wm) => {
                                    let t = if wm < 0 { 0 } else { wm as usize };
                                    if guard.admit_watermark(t) {
                                        islands.watermark(t);
                                        // Propagate to RELEASE on this line, not
                                        // the next: one step is one hop, and a
                                        // momentarily idle scheduler can still
                                        // have a progress update in flight, so
                                        // tolerate brief idles instead of
                                        // breaking on the first. Bounded: a
                                        // cyclic dataflow cannot spin here.
                                        let mut idle = 0;
                                        for _ in 0..64 {
                                            if worker.step() {
                                                idle = 0;
                                            } else {
                                                idle += 1;
                                                if idle >= 2 {
                                                    break;
                                                }
                                            }
                                        }
                                    }
                                    event_count += 1;
                                }
                                ParserReturn::Elapsed(tp, ts) => {
                                    // Date the tp first: the elapse may be the
                                    // only line carrying its timestamp, and the
                                    // mint must happen BEFORE the island retires.
                                    if !tp_to_ts.contains_key(&tp) && guard.admit_claim_tp_eq_ts(tp, ts) {
                                        guard.check_ts(tp, ts);
                                        if let Some(tc) = islands.mint_time(tp) {
                                            time_input.activate().session(&tc).give(ts);
                                            tp_to_ts.insert(tp, ts);
                                        }
                                    }
                                    islands.elapse(tp, tp);
                                    // Same release drain as the watermark arm:
                                    // an elapse settles this point now, and its
                                    // verdicts must not wait for later input.
                                    let mut idle = 0;
                                    for _ in 0..64 {
                                        if worker.step() {
                                            idle = 0;
                                        } else {
                                            idle += 1;
                                            if idle >= 2 {
                                                break;
                                            }
                                        }
                                    }
                                    event_count += 1;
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

                        if dated {
                            // Same bounded drain as the claim arms.
                            let mut idle = 0;
                            for _ in 0..64 {
                                if worker.step() {
                                    idle = 0;
                                } else {
                                    idle += 1;
                                    if idle >= 2 {
                                        break;
                                    }
                                }
                            }
                        }
                        worker.step();
                        println!("Event count {event_count}");
                    }
                }
                guard.report();

                if output_mode == 0 {
                    for tp_ts in tp_to_ts {
                        let _ = tp_send.send(tp_ts);
                    }
                }
            }
        },
    );

    if output_mode == 0 {
        x.unwrap();
        let mut tp_to_ts = HashMap::with_capacity(8);
        for (tp, ts) in tp_recv.iter() {
            tp_to_ts.entry(tp).or_insert(ts);
        }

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
        return (res, tp_to_ts.clone());
    }

    (vec![], HashMap::new())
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
) -> (Vec<(usize, Vec<Valuation>)>, HashMap<usize, usize>) {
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
            let mut tp_to_ts: HashMap<usize, usize> = HashMap::with_capacity(8);
            let send = send.lock().unwrap().clone();
            let tp_send = tp_send.lock().unwrap().clone();
            let (mut input, cap, mut time_input, time_cap, _probe) = worker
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
                let mut guard = SourceGuard::new(tp_eq_ts);
                let mut islands = IslandInputs::new(cap, time_cap);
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
                            let mut idle = 0;
                            for _ in 0..64 {
                                if worker.step() {
                                    idle = 0;
                                } else {
                                    idle += 1;
                                    if idle >= 2 {
                                        break;
                                    }
                                }
                            }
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
                            ParserReturn::Data(tp, ts, mut val) => {
                                if guard.admit_fact(tp) && guard.admit_tp_eq_ts(tp, ts) {
                                    let ts = if tp_eq_ts { Some(tp) } else { ts };
                                    if ts.is_some() {
                                        // ts-monotonicity check (see SourceGuard). Idempotent
                                        // per tp; driven by this ordered loop so it also covers any
                                        // tps the file-mode warm-up pre-fed. The ts belongs to the
                                        // tp, so it is fed even if this record is later dropped.
                                        guard.check_ts(tp, ts.unwrap());
                                        if !tp_to_ts.contains_key(&tp) {
                                            if let Some(tc) = islands.mint_time(tp) {
                                                time_input
                                                    .activate()
                                                    .session(&tc)
                                                    .give(ts.unwrap());
                                                tp_to_ts.entry(tp).or_insert(ts.unwrap());
                                            }
                                        }
                                    }
                                    match apply_signature_to_fact(&mut val, &sig_preds, tp) {
                                        Ok(()) => {
                                            if let Some(dc) = islands.mint_data(tp) {
                                                input.activate().session(&dc).give(val);
                                            } else {
                                                guard.reject_elapsed(tp);
                                            }
                                        }
                                        Err(reason) => guard.warn_malformed(&reason),
                                    }
                                }
                                if options.get_step() == 1 {
                                    step!();
                                } else {
                                    threshold += 1;
                                    unstepped = true;
                                }
                            }
                            ParserReturn::Watermark(wm) => {
                                let t = if wm < 0 { 0 } else { wm as usize };
                                if guard.admit_watermark(t) {
                                    islands.watermark(t);
                                }
                                // Same as the elapse below: propagate to release.
                                drain!();
                                if eager {
                                    unstepped = false;
                                    threshold = 0;
                                }
                            }
                            ParserReturn::Elapsed(tp, ts) => {
                                // Date the tp first: the elapse may be the only
                                // line carrying its timestamp, and the mint must
                                // happen BEFORE the island retires.
                                if !tp_to_ts.contains_key(&tp) && guard.admit_claim_tp_eq_ts(tp, ts) {
                                    guard.check_ts(tp, ts);
                                    if let Some(tc) = islands.mint_time(tp) {
                                        time_input.activate().session(&tc).give(ts);
                                        tp_to_ts.insert(tp, ts);
                                    }
                                }
                                islands.elapse(tp, tp);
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
                guard.report();

                if output_mode == 0 {
                    for tp_ts in tp_to_ts {
                        let _ = tp_send.send(tp_ts);
                    }
                }
            }
        },
    );

    if output_mode == 0 {
        x.unwrap();
        let mut tp_to_ts = HashMap::with_capacity(8);
        for (tp, ts) in tp_recv.iter() {
            tp_to_ts.entry(tp).or_insert(ts);
        }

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
        return (res, tp_to_ts.clone());
    }

    (vec![], HashMap::new())
}

fn execute_from_file(
    policy: String,
    path_data: PathBuf,
    options: OperatorOptions,
) -> (Vec<(usize, Vec<Valuation>)>, HashMap<usize, usize>) {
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
            let mut tp_to_ts: HashMap<usize, usize> = HashMap::with_capacity(8);
            let send = send.lock().unwrap().clone();
            let tp_send = tp_send.lock().unwrap().clone();

            let (mut input, cap, mut time_input, time_cap, _probe) = worker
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
                let mut segments = parse_file_to_segments(path_data.clone());
                // P8: reconcile per-record type inference with the declared
                // signature before feeding the dataflow.
                if let Some(sig_path) = options.get_signature_file() {
                    if let Some(sig_preds) = parse_signature(sig_path) {
                        apply_signature_to_segments(&mut segments, &sig_preds);
                    }
                }
                let total_length = segments.len();

                let n = options.get_samples().min(total_length); // Specify the number of random indices you want
                let random_indices: Vec<usize> = {
                    let mut rng = rand::rng();
                    (0..n).map(|_| rng.random_range(0..total_length)).collect()
                };

                for ind in random_indices {
                    match segments[ind] {
                        Segment::Seg(tp, Some(ts), _) => {
                            if !tp_to_ts.contains_key(&tp) {
                                time_input
                                    .activate()
                                    .session(&time_cap.delayed(&TimePoint(tp)))
                                    .give(ts);
                                tp_to_ts.entry(tp).or_insert(ts);
                            }
                        }
                        _ => {}
                    }
                }

                let mut guard = SourceGuard::new(tp_eq_ts);
                let mut islands = IslandInputs::new(cap, time_cap);
                for segs in segments {
                    match segs {
                        Segment::Epoch(wm) => {
                            let t = if wm < 0 { 0 } else { wm as usize };
                            if guard.admit_watermark(t) {
                                islands.watermark(t);
                            }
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
                            if guard.admit_fact(tp) && guard.admit_tp_eq_ts(tp, ts) {
                                let ts = if tp_eq_ts { Some(tp) } else { ts };
                                if ts.is_some() {
                                    // ts-monotonicity check (see SourceGuard). Idempotent
                                    // per tp; driven by this ordered loop so it also covers any
                                    // tps the file-mode warm-up pre-fed.
                                    guard.check_ts(tp, ts.unwrap());
                                }
                                if ts.is_some() {
                                    if !tp_to_ts.contains_key(&tp) {
                                        if let Some(tc) = islands.mint_time(tp) {
                                            time_input
                                                .activate()
                                                .session(&tc)
                                                .give(ts.unwrap());
                                            tp_to_ts.entry(tp).or_insert(ts.unwrap());
                                        }
                                    }
                                }
                                threshold += val.len();
                                if let Some(dc) = islands.mint_data(tp) {
                                    input.activate().session(&dc).give_iterator(val.into_iter());
                                } else {
                                    guard.reject_elapsed(tp);
                                }
                            }
                        }
                    }

                    if threshold >= options.get_step() {
                        worker.step();
                        threshold = 0;
                    }
                }

                worker.step();
                guard.report();

                if output_mode == 0 {
                    for tp_ts in tp_to_ts {
                        let _ = tp_send.send(tp_ts);
                    }
                }
            }
        },
    );

    if output_mode == 0 {
        x.unwrap();
        let mut tp_to_ts = HashMap::with_capacity(8);
        for (tp, ts) in tp_recv.iter() {
            tp_to_ts.entry(tp).or_insert(ts);
        }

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
        return (res, tp_to_ts.clone());
    }

    (vec![], HashMap::new())
}

/// C1: input-side monotonicity guard. A timely capability can neither be
/// downgraded backward nor open a session below its time, so a regressing
/// `>WATERMARK n<` line or a fact at a tp below the last watermark would
/// panic the whole monitor from inside the source loop. The stream contract
/// leaves exactly one lossless-impossible choice: monotonize regressing
/// watermarks and drop late facts, each with a stderr warning.
///
/// It also CHECKS (but does not enforce) timestamp-monotonicity: ts
/// non-decreasing in tp. Unlike a regressing watermark this cannot panic, so
/// the guard warns and counts rather than dropping — dropping or clamping
/// would fabricate a missing or wrong verdict on input the monitor might
/// otherwise handle. The check matters because the expiry-agenda GC lemmas
/// (frozen-window emission-neutrality, `clean_up_ts` safety) assume ts
/// monotone in tp; this converts that silent precondition into a loud signal
/// when a producer violates it. The comparison is out-of-order-aware: a tp
/// is checked against the ts of its nearest committed tp on each side, so a
/// legitimately reordered feed (tp 5 before tp 3, both monotone in the tp/ts
/// relation) is not flagged.
use timely::order::PartialOrder as _;

/// The gap-carrying input protocol: both input handles' capabilities held as an
/// ISLAND LIST, the antichain complement of the elapsed set.
///
/// A watermark settles a prefix; an `>ELAPSED tp @ ts<` line settles one
/// time-point. The held islands are what PUBLISH gaps: every downstream
/// operator sees an input frontier with holes exactly where the trace has
/// elapsed, which is what a settled-set reader (--settled-set-antijoin)
/// releases through. On a watermark-only trace the list is always the single
/// open tail and behaviour is identical to the previous single capability.
struct IslandInputs {
    data: Vec<timely::dataflow::operators::ActivateCapability<TDataTime>>,
    time: Vec<timely::dataflow::operators::ActivateCapability<TDataTime>>,
    /// sorted, merged, disjoint elapsed runs
    elapsed: Vec<(usize, usize)>,
}

/// The live antichain: the complement of the elapsed runs, interior gaps as
/// bounded covers plus the open tail above the last run. Pure for testability.
fn live_islands(elapsed: &[(usize, usize)]) -> Vec<TDataTime> {
    let mut live = Vec::with_capacity(elapsed.len() + 1);
    let mut next = 0usize;
    for &(lo, hi) in elapsed {
        if lo > next {
            live.push(TDataTime::covering(next, lo - 1));
        }
        next = next.max(hi + 1);
    }
    live.push(TDataTime::open(next));
    live
}

/// Standard disjoint-interval merge, coalescing adjacent runs.
fn merge_elapsed(elapsed: &mut Vec<(usize, usize)>, lo: usize, hi: usize) {
    elapsed.push((lo, hi));
    elapsed.sort_unstable();
    let mut merged: Vec<(usize, usize)> = Vec::with_capacity(elapsed.len());
    for &(a, b) in elapsed.iter() {
        match merged.last_mut() {
            Some((_, mb)) if a <= mb.saturating_add(1) => *mb = (*mb).max(b),
            _ => merged.push((a, b)),
        }
    }
    *elapsed = merged;
}

impl IslandInputs {
    fn new(
        data: timely::dataflow::operators::ActivateCapability<TDataTime>,
        time: timely::dataflow::operators::ActivateCapability<TDataTime>,
    ) -> Self {
        IslandInputs {
            data: vec![data],
            time: vec![time],
            elapsed: Vec::new(),
        }
    }

    fn mint(
        held: &[timely::dataflow::operators::ActivateCapability<TDataTime>],
        tp: usize,
    ) -> Option<timely::dataflow::operators::ActivateCapability<TDataTime>> {
        held.iter()
            .find(|c| c.time().less_equal(&TimePoint(tp)))
            .map(|c| c.delayed(&TimePoint(tp)))
    }

    fn mint_data(
        &self,
        tp: usize,
    ) -> Option<timely::dataflow::operators::ActivateCapability<TDataTime>> {
        Self::mint(&self.data, tp)
    }

    fn mint_time(
        &self,
        tp: usize,
    ) -> Option<timely::dataflow::operators::ActivateCapability<TDataTime>> {
        Self::mint(&self.time, tp)
    }

    /// Retire the held lists to the new live antichain. Every new island is
    /// contained in exactly one old island (the elapsed set only grows), so the
    /// `delayed` mints are always legal.
    fn elapse(&mut self, lo: usize, hi: usize) {
        merge_elapsed(&mut self.elapsed, lo, hi);
        let live = live_islands(&self.elapsed);
        for held in [&mut self.data, &mut self.time] {
            let old = std::mem::take(held);
            for isl in &live {
                let src = old.iter().find(|c| c.time().less_equal(isl));
                debug_assert!(src.is_some(), "live island {isl:?} lost its parent");
                if let Some(c) = src {
                    held.push(c.delayed(isl));
                }
            }
        }
    }

    /// The legacy prefix form: a watermark at `t` elapses `[0, t-1]`.
    fn watermark(&mut self, t: usize) {
        if t > 0 {
            self.elapse(0, t - 1);
        }
    }
}

#[cfg(test)]
mod island_inputs {
    use super::{live_islands, merge_elapsed};
    use crate::TDataTime::{self, TimePoint};

    /// Interior gaps become bounded covers; the tail stays open; a
    /// watermark-only history is the single open tail.
    #[test]
    fn complement_shapes() {
        assert_eq!(live_islands(&[]), vec![TDataTime::open(0)]);
        assert_eq!(live_islands(&[(0, 4)]), vec![TDataTime::open(5)]);
        assert_eq!(
            live_islands(&[(1, 3), (7, 9)]),
            vec![TimePoint(0), TDataTime::covering(4, 6), TDataTime::open(10)]
        );
    }

    /// The straggler shape the whole design targets: everything elapsed except
    /// one point pins a bounded island there plus the open tail.
    #[test]
    fn straggler_pins_one_island() {
        let mut e = Vec::new();
        for tp in 1..=299usize {
            merge_elapsed(&mut e, tp, tp);
        }
        assert_eq!(e, vec![(1, 299)]);
        assert_eq!(
            live_islands(&e),
            vec![TimePoint(0), TDataTime::open(300)]
        );
    }

    #[test]
    fn merge_coalesces_adjacent_runs() {
        let mut e = Vec::new();
        merge_elapsed(&mut e, 5, 5);
        merge_elapsed(&mut e, 3, 3);
        merge_elapsed(&mut e, 4, 4);
        assert_eq!(e, vec![(3, 5)]);
    }
}

struct SourceGuard {
    watermark: usize,
    ignored_watermarks: usize,
    dropped_facts: usize,
    malformed_facts: usize,
    ts_violations: usize,
    /// --tp-eq-ts: facts and ELAPSED claims are checked for ts = tp, and these
    /// many facts and claims were not.
    tp_eq_ts: bool,
    tp_ts_mismatches: usize,
    tp_ts_claim_mismatches: usize,
    /// tp -> ts for the still-open region (tp >= watermark). Pruned below the
    /// watermark on advance so the map stays bounded to the live window,
    /// mirroring obs_seq's own GC; the finalized prefix is summarized by a
    /// single `committed_max_ts` lower bound.
    open_ts: BTreeMap<usize, usize>,
    committed_max_ts: Option<usize>,
}

/// Per-kind cap on individual warnings; violations keep being counted and the
/// end-of-source summary reports totals (a broken producer can emit millions
/// of bad lines — one unbuffered stderr write per line is a DoS on ourselves).
const SOURCE_GUARD_WARN_CAP: usize = 20;

impl SourceGuard {
    fn new(tp_eq_ts: bool) -> Self {
        SourceGuard {
            watermark: 0,
            ignored_watermarks: 0,
            dropped_facts: 0,
            malformed_facts: 0,
            ts_violations: 0,
            tp_eq_ts,
            tp_ts_mismatches: 0,
            tp_ts_claim_mismatches: 0,
            open_ts: BTreeMap::new(),
            committed_max_ts: None,
        }
    }

    /// Watermark line (already clamped to usize): true = safe to downgrade to.
    fn admit_watermark(&mut self, t: usize) -> bool {
        if t < self.watermark {
            self.ignored_watermarks += 1;
            if self.ignored_watermarks <= SOURCE_GUARD_WARN_CAP {
                eprintln!(
                    "warning: regressing watermark {t} (current watermark {}) — ignored",
                    self.watermark
                );
                if self.ignored_watermarks == SOURCE_GUARD_WARN_CAP {
                    eprintln!(
                        "warning: further regressing watermarks will be counted silently"
                    );
                }
            }
            false
        } else {
            self.watermark = t;
            // Finalize every tp now below the watermark: fold its ts into the
            // committed lower bound and drop the per-tp entry, keeping open_ts
            // bounded to the live region.
            while let Some((&tp0, _)) = self.open_ts.iter().next() {
                if tp0 < t {
                    let (_, ts0) = self.open_ts.pop_first().unwrap();
                    self.committed_max_ts =
                        Some(self.committed_max_ts.map_or(ts0, |m| m.max(ts0)));
                } else {
                    break;
                }
            }
            true
        }
    }

    /// Record `tp -> ts` and check ts is monotone in tp against the nearest
    /// committed tp on each side. Idempotent per tp (first-seen wins, matching
    /// the tp_to_ts feed) and a no-op below the watermark. Warns + counts on a
    /// violation but never alters the value fed downstream (see the type doc).
    fn check_ts(&mut self, tp: usize, ts: usize) {
        if tp < self.watermark || self.open_ts.contains_key(&tp) {
            return;
        }
        // Largest ts among committed tps with a SMALLER tp (open region plus
        // the finalized-prefix summary), and smallest ts with a LARGER tp.
        let lower = self
            .open_ts
            .range(..tp)
            .next_back()
            .map(|(_, &t)| t)
            .into_iter()
            .chain(self.committed_max_ts)
            .max();
        let upper = self.open_ts.range(tp + 1..).next().map(|(_, &t)| t);

        let below = lower.is_some_and(|lb| ts < lb);
        let above = upper.is_some_and(|ub| ts > ub);
        if below || above {
            self.ts_violations += 1;
            if self.ts_violations <= SOURCE_GUARD_WARN_CAP {
                let mut expected = String::new();
                if let Some(lb) = lower {
                    expected.push_str(&format!(">= {lb}"));
                }
                if let Some(ub) = upper {
                    if !expected.is_empty() {
                        expected.push_str(" and ");
                    }
                    expected.push_str(&format!("<= {ub}"));
                }
                eprintln!(
                    "warning: non-monotone timestamp at tp {tp}: ts {ts} (expected \
                     {expected}) — ts is not monotone in tp; the expiry-agenda GC \
                     preconditions may not hold for this input"
                );
                if self.ts_violations == SOURCE_GUARD_WARN_CAP {
                    eprintln!(
                        "warning: further non-monotone timestamps will be counted silently"
                    );
                }
            }
        }
        self.open_ts.insert(tp, ts);
    }

    /// A fact whose arity/type is incompatible with the signature: warn (capped)
    /// and count. The caller drops it rather than feeding it downstream, so one
    /// malformed record cannot abort the monitor (crash-robustness; mirrors the
    /// late-fact and regressing-watermark handling).
    fn warn_malformed(&mut self, reason: &str) {
        self.malformed_facts += 1;
        if self.malformed_facts <= SOURCE_GUARD_WARN_CAP {
            eprintln!("warning: {reason} — dropped");
            if self.malformed_facts == SOURCE_GUARD_WARN_CAP {
                eprintln!("warning: further signature-incompatible records will be counted silently");
            }
        }
    }

    /// A fact at a tp an elapse already settled (its claim's grace was too
    /// short): late, like a fact below the watermark, so it is counted with
    /// those. The caller drops it.
    fn reject_elapsed(&mut self, tp: usize) {
        self.dropped_facts += 1;
        if self.dropped_facts <= SOURCE_GUARD_WARN_CAP {
            eprintln!("warning: fact at already-elapsed tp {tp} — dropped");
            if self.dropped_facts == SOURCE_GUARD_WARN_CAP {
                eprintln!("warning: further late facts will be counted silently");
            }
        }
    }

    /// Fact at `tp`: true = safe to feed; false = below the watermark, drop.
    fn admit_fact(&mut self, tp: usize) -> bool {
        if tp < self.watermark {
            self.dropped_facts += 1;
            if self.dropped_facts <= SOURCE_GUARD_WARN_CAP {
                eprintln!(
                    "warning: fact at tp {tp} arrived below watermark {} — dropped",
                    self.watermark
                );
                if self.dropped_facts == SOURCE_GUARD_WARN_CAP {
                    eprintln!("warning: further late facts will be counted silently");
                }
            }
            false
        } else {
            true
        }
    }

    /// --tp-eq-ts: true = the fact keeps the promise (its timestamp is its tp,
    /// or it has none). A fact that breaks it is dropped: its tp would be dated
    /// with the wrong timestamp, so no verdict could be trusted.
    fn admit_tp_eq_ts(&mut self, tp: usize, ts: Option<usize>) -> bool {
        match ts {
            Some(ts) if self.tp_eq_ts && ts != tp => {
                self.tp_ts_mismatches += 1;
                if self.tp_ts_mismatches <= SOURCE_GUARD_WARN_CAP {
                    eprintln!("warning: fact at tp {tp} has ts {ts}, but --tp-eq-ts promises ts = tp — dropped");
                    if self.tp_ts_mismatches == SOURCE_GUARD_WARN_CAP {
                        eprintln!("warning: further facts with ts != tp will be counted silently");
                    }
                }
                false
            }
            _ => true,
        }
    }

    /// --tp-eq-ts: true = the timestamp of an `>ELAPSED tp @ ts<` claim keeps
    /// the promise and may date its tp. A claim that breaks it still elapses
    /// its tp (the elapse says nothing about timestamps), but its timestamp is
    /// not used, as for a fact that breaks it.
    fn admit_claim_tp_eq_ts(&mut self, tp: usize, ts: usize) -> bool {
        if self.tp_eq_ts && ts != tp {
            self.tp_ts_claim_mismatches += 1;
            if self.tp_ts_claim_mismatches <= SOURCE_GUARD_WARN_CAP {
                eprintln!(
                    "warning: ELAPSED claim for tp {tp} has ts {ts}, but --tp-eq-ts promises ts = tp \
                     — its timestamp is not used"
                );
                if self.tp_ts_claim_mismatches == SOURCE_GUARD_WARN_CAP {
                    eprintln!("warning: further claims with ts != tp will be counted silently");
                }
            }
            false
        } else {
            true
        }
    }

    /// End-of-source summary; silent when nothing was refused.
    fn report(&self) {
        if self.tp_ts_mismatches > 0 {
            eprintln!(
                "source guard: {} fact(s) with ts != tp dropped (--tp-eq-ts)",
                self.tp_ts_mismatches
            );
        }
        if self.tp_ts_claim_mismatches > 0 {
            eprintln!(
                "source guard: {} ELAPSED claim(s) with ts != tp, their timestamps not used (--tp-eq-ts)",
                self.tp_ts_claim_mismatches
            );
        }
        if self.ignored_watermarks > 0
            || self.dropped_facts > 0
            || self.malformed_facts > 0
            || self.ts_violations > 0
        {
            eprintln!(
                "source guard: {} regressing watermark(s) ignored, {} late fact(s) dropped, \
                 {} signature-incompatible record(s) dropped, {} non-monotone timestamp(s)",
                self.ignored_watermarks,
                self.dropped_facts,
                self.malformed_facts,
                self.ts_violations
            );
        }
    }
}

#[cfg(test)]
mod source_guard_tests {
    use super::SourceGuard;

    #[test]
    fn regressing_watermark_is_ignored_and_state_keeps_max() {
        let mut g = SourceGuard::new(false);
        assert!(g.admit_watermark(5));
        assert!(!g.admit_watermark(3), "regression must be refused");
        assert!(g.admit_watermark(5), "equal watermark is a legal no-op downgrade");
        assert!(g.admit_watermark(8));
        assert_eq!(g.ignored_watermarks, 1);
        // the refused 3 must not have lowered the guard
        assert!(!g.admit_fact(7));
    }

    #[test]
    fn facts_below_watermark_drop_at_or_above_pass() {
        let mut g = SourceGuard::new(false);
        assert!(g.admit_fact(0), "no watermark yet: everything passes");
        assert!(g.admit_watermark(4));
        assert!(!g.admit_fact(3), "below the watermark would panic delayed()");
        assert!(g.admit_fact(4), "equal to the watermark is legal");
        assert!(g.admit_fact(9));
        assert_eq!(g.dropped_facts, 1);
    }

    #[test]
    fn facts_at_elapsed_tps_count_as_late_not_malformed() {
        let mut g = SourceGuard::new(false);
        assert!(g.admit_watermark(2));
        assert!(!g.admit_fact(1));
        g.reject_elapsed(7);
        assert_eq!((g.dropped_facts, g.malformed_facts), (2, 0));
    }

    #[test]
    fn monotone_ts_in_tp_order_is_clean() {
        let mut g = SourceGuard::new(false);
        for (tp, ts) in [(0, 0), (1, 5), (2, 5), (3, 9)] {
            g.check_ts(tp, ts);
        }
        assert_eq!(g.ts_violations, 0);
    }

    #[test]
    fn out_of_order_arrival_of_monotone_relation_is_not_flagged() {
        // The relation (tp -> ts) is monotone; only the ARRIVAL order is
        // shuffled. An OOO-aware check must not flag this.
        let mut g = SourceGuard::new(false);
        for (tp, ts) in [(5, 50), (3, 30), (4, 40), (1, 10), (2, 20)] {
            g.check_ts(tp, ts);
        }
        assert_eq!(g.ts_violations, 0, "reordered feed of a monotone relation");
    }

    #[test]
    fn later_tp_with_earlier_ts_is_flagged() {
        let mut g = SourceGuard::new(false);
        g.check_ts(1, 10);
        g.check_ts(2, 5); // tp 2 > tp 1 but ts 5 < 10: a genuine violation
        assert_eq!(g.ts_violations, 1);
    }

    #[test]
    fn earlier_tp_exceeding_a_later_committed_ts_is_flagged() {
        // tp 4 already committed at ts 40; a late tp 2 must have ts <= 40.
        let mut g = SourceGuard::new(false);
        g.check_ts(4, 40);
        g.check_ts(2, 99); // between nothing-below and tp4=40, 99 > 40
        assert_eq!(g.ts_violations, 1);
    }

    #[test]
    fn check_ts_is_idempotent_per_tp() {
        let mut g = SourceGuard::new(false);
        g.check_ts(2, 20);
        g.check_ts(2, 20); // re-fed (file-mode warm-up + guarded loop)
        g.check_ts(1, 10); // legitimately earlier tp, earlier ts
        assert_eq!(g.ts_violations, 0);
    }

    #[test]
    fn watermark_prunes_open_map_but_keeps_the_lower_bound() {
        let mut g = SourceGuard::new(false);
        g.check_ts(0, 0);
        g.check_ts(1, 10);
        assert!(g.admit_watermark(2)); // finalizes tp 0 and 1
        assert!(g.open_ts.is_empty(), "finalized tps pruned from the open map");
        assert_eq!(g.committed_max_ts, Some(10));
        // a new tp above the watermark must still respect the committed max
        g.check_ts(3, 5); // 5 < committed_max_ts 10: violation
        assert_eq!(g.ts_violations, 1);
        g.check_ts(4, 12); // fine
        assert_eq!(g.ts_violations, 1);
    }

    #[test]
    fn tp_eq_ts_drops_facts_whose_ts_is_not_their_tp() {
        let mut g = SourceGuard::new(true);
        assert!(g.admit_tp_eq_ts(4, Some(4)));
        assert!(g.admit_tp_eq_ts(5, None), "no timestamp: dated with the tp");
        assert!(!g.admit_tp_eq_ts(6, Some(7)));
        assert_eq!(g.tp_ts_mismatches, 1);
        assert!(g.admit_claim_tp_eq_ts(8, 8));
        assert!(!g.admit_claim_tp_eq_ts(9, 10), "the claim's timestamp is not used");
        assert_eq!((g.tp_ts_mismatches, g.tp_ts_claim_mismatches), (1, 1));
        let mut off = SourceGuard::new(false);
        assert!(off.admit_tp_eq_ts(6, Some(7)), "without the flag nothing is checked");
        assert!(off.admit_claim_tp_eq_ts(9, 10));
        assert_eq!((off.tp_ts_mismatches, off.tp_ts_claim_mismatches), (0, 0));
    }

    #[test]
    fn violations_below_watermark_are_ignored() {
        let mut g = SourceGuard::new(false);
        assert!(g.admit_watermark(5));
        g.check_ts(3, 999); // tp < watermark: admit_fact already dropped it
        assert_eq!(g.ts_violations, 0);
        assert!(g.open_ts.is_empty());
    }
}
