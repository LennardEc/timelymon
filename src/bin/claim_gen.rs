//! claim_gen — input-completeness claims for traces whose source announces
//! none (evaluation tool; see `ooomonitor::tools::claims`).
//!
//! Input is a monitor trace in ingestion order plus its `.rx` sidecar (one
//! receipt time in ms per trace line), as written by
//! tools/wikimedia_merge_traces.py.
//!
//!   claim_gen measure  --trace t.csv --window-start S --window-end E --out m.json
//!       delay, reorder depth, intra-tp spread, gaps; violation count per grace
//!   claim_gen generate --trace t.csv --window-start S --window-end E \
//!       --arrival-grace 10 --frontier-grace 600 --format elapsed \
//!       --claims-out t.y10.claims --trace-out t.y10.csv --manifest t.y10.json
//!       claims for the per-tp branches (elapsed) or development (watermark)
//!   claim_gen audit    --trace claimed.csv
//!       facts received at already-settled time points in any claimed trace
//!
//! The claims file is positional: `pos<TAB>utter_ms<TAB>claim`, where the
//! claim goes after the first `pos` trace lines and `utter_ms` is the recorded
//! time at which the rule settled it. Replaying the trace at any speed with
//! the claims zipped in by position gives the same verdicts.

extern crate ooomonitor;
extern crate structopt;

use ooomonitor::tools::claims::{
    default_rx_path, paired_input, parse_claims_record, run_audit, run_generate, run_measure,
    scan_universe_pairs, zip_claims, Claim, GenConfig, GenSink, Thresholds, Universe, UniverseMode,
    ViolationRec,
};
use std::fs::File;
use std::io::{self, BufRead, BufReader, BufWriter, Write};
use std::path::{Path, PathBuf};
use structopt::StructOpt;

#[derive(Debug, StructOpt)]
#[structopt(
    name = "claim_gen",
    about = "Assumption-derived input-completeness claims (grace rules on the recorded clocks)"
)]
enum Cmd {
    /// Measure delay, reorder depth, intra-tp spread and gaps; predict violations per grace
    Measure(MeasureArgs),
    /// Generate claims with the arrival, frontier and/or publication rule
    Generate(GenerateArgs),
    /// Count facts received at already-settled time points of a claimed trace
    Audit(AuditArgs),
    /// Write a trace with the claims of a positional claims file in place
    Zip(ZipArgs),
}

#[derive(Debug, StructOpt)]
struct ZipArgs {
    /// The unclaimed trace the claims were generated from
    #[structopt(long, parse(from_os_str))]
    trace: PathBuf,
    /// Positional claims file written by `generate --claims-out`
    #[structopt(long, parse(from_os_str))]
    claims: PathBuf,
    /// Output trace
    #[structopt(long, parse(from_os_str))]
    out: PathBuf,
}

#[derive(Debug, StructOpt)]
struct InputArgs {
    /// Monitor trace (`pred, tp=<n>, ts=<n>, ...`) in ingestion order
    #[structopt(long, parse(from_os_str))]
    trace: PathBuf,
    /// Receipt-time sidecar, one ms value per trace line [default: trace with .rx]
    #[structopt(long, parse(from_os_str))]
    rx: Option<PathBuf>,
    /// First second of the claimable window (unix s, inclusive)
    #[structopt(long)]
    window_start: usize,
    /// End of the claimable window (unix s, exclusive)
    #[structopt(long)]
    window_end: usize,
    /// Seconds `a-b` (half-open [a, b)) that are never claimed, e.g. a stretch
    /// the stream lost. Repeatable.
    #[structopt(long = "exclude", parse(try_from_str = parse_range), number_of_values = 1)]
    exclude: Vec<(usize, usize)>,
    /// `seconds`: every second of the window is a time point (tp = ts);
    /// `trace`: the time points occurring in the trace (dense numbering)
    #[structopt(long, default_value = "seconds")]
    universe: UniverseMode,
}

#[derive(Debug, StructOpt)]
struct MeasureArgs {
    #[structopt(flatten)]
    input: InputArgs,
    /// Arrival graces (s) to predict violations for
    #[structopt(long, default_value = "0,1,10,60,600")]
    arrival_graces: String,
    /// Frontier graces (s) to predict violations for
    #[structopt(long, default_value = "0,1,10,60,600")]
    frontier_graces: String,
    /// Publication graces (s) to predict violations for
    #[structopt(long, default_value = "0,1,10,60,150,600")]
    publication_graces: String,
    /// Manifest output [default: stdout]
    #[structopt(long, parse(from_os_str))]
    out: Option<PathBuf>,
}

#[derive(Debug, StructOpt)]
struct GenerateArgs {
    #[structopt(flatten)]
    input: InputArgs,
    /// Arrival rule: settle a time point this many seconds after its first fact was received
    #[structopt(long)]
    arrival_grace: Option<f64>,
    /// Frontier rule: settle once the largest received ts exceeds the time point's ts by more than this (s)
    #[structopt(long)]
    frontier_grace: Option<u64>,
    /// Publication rule: settle once the receipt clock's second exceeds ts by more than this (s)
    #[structopt(long)]
    publication_grace: Option<u64>,
    /// Settle every remaining claimable time point at the end of the trace
    #[structopt(long)]
    flush: bool,
    /// Claim shape: `elapsed` (per-tp branches), `watermark` (development) or `both`
    #[structopt(long, default_value = "elapsed")]
    format: String,
    /// Positional claims file (pos, utter_ms, claim)
    #[structopt(long, parse(from_os_str))]
    claims_out: Option<PathBuf>,
    /// The trace with the claims in place
    #[structopt(long, parse(from_os_str))]
    trace_out: Option<PathBuf>,
    /// Every violating fact (line, tp, ts, pred, rule, rx_ms, claim_utter_ms)
    #[structopt(long, parse(from_os_str))]
    violations_out: Option<PathBuf>,
    /// Manifest output [default: stdout]
    #[structopt(long, parse(from_os_str))]
    manifest: Option<PathBuf>,
}

#[derive(Debug, StructOpt)]
struct AuditArgs {
    /// Claimed trace (watermark / elapsed lines interleaved with facts)
    #[structopt(long, parse(from_os_str))]
    trace: PathBuf,
    /// Report output [default: stdout]
    #[structopt(long, parse(from_os_str))]
    out: Option<PathBuf>,
}

fn parse_range(s: &str) -> Result<(usize, usize), String> {
    let (a, b) = s.split_once('-').ok_or_else(|| format!("range `{s}` is not `a-b`"))?;
    let a: usize = a.trim().parse().map_err(|_| format!("bad range start in `{s}`"))?;
    let b: usize = b.trim().parse().map_err(|_| format!("bad range end in `{s}`"))?;
    if b <= a {
        return Err(format!("empty range `{s}`"));
    }
    Ok((a, b))
}

fn parse_list(s: &str) -> Result<Vec<f64>, String> {
    s.split(',')
        .filter(|x| !x.trim().is_empty())
        .map(|x| x.trim().parse::<f64>().map_err(|_| format!("bad number `{x}`")))
        .collect()
}

fn secs_to_ms(s: f64) -> Result<u64, String> {
    if !(s >= 0.0) || !s.is_finite() {
        return Err(format!("grace {s} s is not a non-negative number"));
    }
    Ok((s * 1000.0).round() as u64)
}

fn whole_secs(s: f64) -> Result<u64, String> {
    if !(s >= 0.0) || s.fract() != 0.0 {
        return Err(format!("grace {s} s must be a whole number of seconds"));
    }
    Ok(s as u64)
}

fn create(p: &Path) -> Result<BufWriter<File>, String> {
    File::create(p)
        .map(|f| BufWriter::with_capacity(1 << 20, f))
        .map_err(|e| format!("cannot create {}: {e}", p.display()))
}

fn emit(out: &Option<PathBuf>, text: &str) -> Result<(), String> {
    match out {
        None => {
            print!("{text}");
            Ok(())
        }
        Some(p) => {
            let mut w = create(p)?;
            w.write_all(text.as_bytes()).and_then(|_| w.flush()).map_err(|e| format!("{}: {e}", p.display()))
        }
    }
}

fn build_universe(a: &InputArgs) -> Result<Universe, String> {
    match a.universe {
        UniverseMode::Seconds => Universe::seconds(a.window_start, a.window_end, &a.exclude),
        UniverseMode::Trace => {
            eprintln!("claim_gen: scanning the trace for its time points");
            let pairs = scan_universe_pairs(&a.trace)?;
            Universe::from_trace_pairs(&pairs, a.window_start, a.window_end, &a.exclude)
        }
    }
}

fn rx_path(a: &InputArgs) -> PathBuf {
    a.rx.clone().unwrap_or_else(|| default_rx_path(&a.trace))
}

fn input_desc(a: &InputArgs) -> Vec<(&'static str, String)> {
    let mut v = vec![
        ("trace", a.trace.display().to_string()),
        ("rx", rx_path(a).display().to_string()),
        ("window", format!("[{}, {})", a.window_start, a.window_end)),
        ("universe", format!("{:?}", a.universe).to_lowercase()),
    ];
    let ex: Vec<String> = a.exclude.iter().map(|(x, y)| format!("[{x}, {y})")).collect();
    v.push(("exclude", ex.join(" ")));
    v
}

/// Logs progress on stderr every 5M lines.
fn progress<I: Iterator<Item = Result<(String, u64), String>>>(
    it: I,
) -> impl Iterator<Item = Result<(String, u64), String>> {
    it.enumerate().map(|(i, x)| {
        if i > 0 && i % 5_000_000 == 0 {
            eprintln!("claim_gen: {} M lines", i / 1_000_000);
        }
        x
    })
}

fn measure(a: MeasureArgs) -> Result<(), String> {
    let thresholds = Thresholds {
        arrival_ms: parse_list(&a.arrival_graces)?.into_iter().map(secs_to_ms).collect::<Result<_, _>>()?,
        frontier_s: parse_list(&a.frontier_graces)?.into_iter().map(whole_secs).collect::<Result<_, _>>()?,
        publication_s: parse_list(&a.publication_graces)?.into_iter().map(whole_secs).collect::<Result<_, _>>()?,
    };
    let universe = build_universe(&a.input)?;
    let input = paired_input(&a.input.trace, &rx_path(&a.input))?;
    let r = run_measure(progress(input), universe, Some(thresholds))?;
    if r.claim_lines_in_input > 0 {
        eprintln!("claim_gen: warning: the input already carries {} claim lines", r.claim_lines_in_input);
    }
    let (za, zf, zp) = r.zero_violation();
    eprintln!(
        "claim_gen measure: {} facts at claimable time points; zero-violation graces: \
         arrival {za} ms, frontier {zf} s, publication {zp} s",
        r.delay_ms.len()
    );
    emit(&a.out, &r.to_json(&input_desc(&a.input)))
}

struct FileSink {
    trace_out: Option<BufWriter<File>>,
    claims_out: Option<BufWriter<File>>,
    violations_out: Option<BufWriter<File>>,
}

impl GenSink for FileSink {
    fn line(&mut self, line: &str) -> io::Result<()> {
        if let Some(w) = &mut self.trace_out {
            w.write_all(line.as_bytes())?;
            w.write_all(b"\n")?;
        }
        Ok(())
    }
    fn claim(&mut self, c: &Claim) -> io::Result<()> {
        if let Some(w) = &mut self.trace_out {
            writeln!(w, "{}", c.text)?;
        }
        if let Some(w) = &mut self.claims_out {
            writeln!(w, "{}\t{}\t{}", c.pos, c.utter_ms, c.text)?;
        }
        Ok(())
    }
    fn violation(&mut self, v: &ViolationRec) -> io::Result<()> {
        if let Some(w) = &mut self.violations_out {
            writeln!(w, "{}\t{}\t{}\t{}\t{}\t{}\t{}", v.pos + 1, v.tp, v.ts, v.pred, v.rule.name(), v.rx_ms, v.claim_utter_ms)?;
        }
        Ok(())
    }
}

fn generate(a: GenerateArgs) -> Result<(), String> {
    let (emit_elapsed, emit_watermark) = match a.format.as_str() {
        "elapsed" => (true, false),
        "watermark" => (false, true),
        "both" => (true, true),
        other => return Err(format!("unknown format `{other}` (elapsed | watermark | both)")),
    };
    let cfg = GenConfig {
        arrival_grace_ms: a.arrival_grace.map(secs_to_ms).transpose()?,
        frontier_grace_s: a.frontier_grace,
        publication_grace_s: a.publication_grace,
        flush: a.flush,
        emit_elapsed,
        emit_watermark,
    };
    if let Some(out) = &a.trace_out {
        if out == &a.input.trace {
            return Err("--trace-out must differ from --trace".into());
        }
    }
    let universe = build_universe(&a.input)?;
    let mut sink = FileSink {
        trace_out: a.trace_out.as_deref().map(create).transpose()?,
        claims_out: a.claims_out.as_deref().map(create).transpose()?,
        violations_out: a.violations_out.as_deref().map(create).transpose()?,
    };
    if let Some(w) = &mut sink.claims_out {
        writeln!(
            w,
            "# claim_gen claims v1\ttrace={}\tarrival_grace_ms={:?}\tfrontier_grace_s={:?}\tpublication_grace_s={:?}\tflush={}\tformat={}",
            a.input.trace.display(),
            cfg.arrival_grace_ms,
            cfg.frontier_grace_s,
            cfg.publication_grace_s,
            cfg.flush,
            a.format
        )
        .map_err(|e| e.to_string())?;
        writeln!(w, "# pos\tutter_ms\tclaim").map_err(|e| e.to_string())?;
    }
    let input = paired_input(&a.input.trace, &rx_path(&a.input))?;
    let r = run_generate(progress(input), universe, &cfg, &mut sink)?;
    for w in [&mut sink.trace_out, &mut sink.claims_out, &mut sink.violations_out].into_iter().flatten() {
        w.flush().map_err(|e| format!("write error: {e}"))?;
    }
    if r.claim_lines_in_input > 0 {
        eprintln!("claim_gen: warning: the input already carries {} claim lines (passed through)", r.claim_lines_in_input);
    }
    if r.outside_window > 0 {
        eprintln!("claim_gen: warning: {} facts lie outside the window and are never claimed", r.outside_window);
    }
    eprintln!(
        "claim_gen generate: {} claims ({} watermark lines), {} violations, {} time points open at the end",
        r.total_claims(),
        r.watermarks,
        r.total_violations(),
        r.open_at_eof
    );
    emit(&a.manifest, &r.to_json(&cfg, &input_desc(&a.input)))
}

fn audit(a: AuditArgs) -> Result<(), String> {
    let f = File::open(&a.trace).map_err(|e| format!("cannot open {}: {e}", a.trace.display()))?;
    let lines = BufReader::with_capacity(1 << 20, f).lines().map(|l| l.map_err(|e| e.to_string()));
    let r = run_audit(lines)?;
    eprintln!(
        "claim_gen audit: {} facts, {} watermarks, {} elapsed, {} violations",
        r.data_lines,
        r.watermarks,
        r.elapsed,
        r.total_violations()
    );
    emit(&a.out, &r.to_json(&[("trace", a.trace.display().to_string())]))
}

fn zip(a: ZipArgs) -> Result<(), String> {
    let open = |p: &Path| {
        File::open(p)
            .map(|f| BufReader::with_capacity(1 << 20, f).lines())
            .map_err(|e| format!("cannot open {}: {e}", p.display()))
    };
    let trace = open(&a.trace)?.map(|l| l.map_err(|e| e.to_string()));
    let claims = open(&a.claims)?.filter_map(|l| match l {
        Ok(l) => parse_claims_record(&l),
        Err(e) => Some(Err(e.to_string())),
    });
    let mut out = create(&a.out)?;
    let (lines, n) = zip_claims(trace, claims, &mut out)?;
    out.flush().map_err(|e| format!("write error: {e}"))?;
    eprintln!("claim_gen zip: {lines} trace lines, {n} claims -> {}", a.out.display());
    Ok(())
}

fn main() {
    let res = match Cmd::from_args() {
        Cmd::Measure(a) => measure(a),
        Cmd::Generate(a) => generate(a),
        Cmd::Audit(a) => audit(a),
        Cmd::Zip(a) => zip(a),
    };
    if let Err(e) = res {
        eprintln!("claim_gen: {e}");
        std::process::exit(2);
    }
}
