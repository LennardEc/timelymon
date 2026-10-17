//! The lanes manifest: which formula runs on which excerpt, with which flags and
//! how its input reaches the monitor. Wikimedia R1-R7 follow
//! `TR/harness/tpi_port_scripts/measure.sh` (thesis R5/R6/R7 are the artifact's
//! R6_block_evasion/R7_patrol_latency/R8_mass_deletion; `--tp-eq-ts -w 1 -m 1` on
//! all seven); Nokia N1-N8 follow the TACAS artifact's unpaced lockstep run
//! (`scripts/nokia/run.py`: `-w 1 -m 1 -l`, one line per answer) on the
//! artifact's stream with its claims spelled `>ELAPSED tp<`
//! (`NOKIA_STREAM_ELAPSED_NO_TS`, made from `NOKIA_STREAM` sha256 a0bc0508...;
//! copy sha256 00cbef0a...). Every input is named with its SHA-256
//! (`InputRef`), so a run proves which bytes it read.

use std::ffi::OsString;

use crate::tools::external_inputs::agreed::{
    NOKIA_N1, NOKIA_N2, NOKIA_N3, NOKIA_N4, NOKIA_N5, NOKIA_N6, NOKIA_N7, NOKIA_N8, NOKIA_SIG, NOKIA_STREAM_ELAPSED_NO_TS,
    RC_1M, RC_A600_1M, RC_SIG, WM_R1, WM_R2, WM_R3, WM_R4, WM_R5, WM_R6, WM_R7,
};
use crate::tools::external_inputs::InputRef;

/// How a lane's input reaches the monitor's stdin.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Feed {
    /// stdin = the file (measure.sh's `< $in`), no copy.
    File,
    /// A writer thread streams the file line by line through `strip_due_prefix`.
    StripPrefix,
    /// `-l`: write one stripped line, read stdout until a line containing
    /// "event count" (driver's EventCountResponseCollection), then the next line.
    Lockstep,
}

impl Feed {
    pub fn name(self) -> &'static str {
        match self {
            Feed::File => "file",
            Feed::StripPrefix => "strip-prefix",
            Feed::Lockstep => "lockstep",
        }
    }

    /// Whether the monitor gets the input without its due prefixes.
    pub fn strips_prefix(self) -> bool {
        self != Feed::File
    }
}

/// The case study a lane belongs to; the lane sets are made of these.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum LaneGroup {
    /// Thesis R1-R7 on the Wikimedia 1M-line excerpts.
    Wikimedia,
    /// N1-N8 on the permuted Nokia excerpt, lockstep (the default Nokia set).
    Nokia,
    /// N1-N8 on the permuted Nokia excerpt, streamed in one go (`nokia-bulk`,
    /// not in `all`).
    NokiaBulk,
}

#[derive(Clone, Copy, Debug)]
pub struct Lane {
    pub id: &'static str,
    pub artifact: &'static str,
    pub group: LaneGroup,
    pub formula: InputRef,
    pub sig: InputRef,
    pub input: InputRef,
    pub feed: Feed,
    /// The flags that change what the monitor computes (`--tp-eq-ts`): the
    /// timed processes and the byte pass (`bytes`) both pass them.
    pub semantic_flags: &'static [&'static str],
    /// The timed processes' flags after the semantic ones (`-w 1 -m 1`, and
    /// `-l` for a lockstep feed); the byte pass has its own modes instead.
    pub run_flags: &'static [&'static str],
    pub timeout_s: u64,
    /// `TR/harness/base_canon/<id>_a`, optional reference.
    pub dev_a: Option<&'static str>,
}

impl Lane {
    /// The timed processes' arguments after the binary: `<formula> --sig-file
    /// <sig> <semantic flags> <run flags>` (measure.sh's `"$BIN" "$f" --sig-file
    /// "$SIG" "${FLAGS[@]}"`, run.py's order).
    pub fn monitor_args(&self) -> Vec<OsString> {
        let mut args = vec![self.formula.path().into_os_string(), "--sig-file".into()];
        args.push(self.sig.path().into_os_string());
        args.extend(self.flags().map(OsString::from));
        args
    }

    /// The timed processes' flags: the semantic flags, then the run flags.
    pub fn flags(&self) -> impl Iterator<Item = &'static str> {
        self.semantic_flags.iter().chain(self.run_flags).copied()
    }

    /// The three agreed files the lane reads.
    pub fn inputs(&self) -> [InputRef; 3] {
        [self.formula, self.sig, self.input]
    }
}

/// measure.sh's flags for all seven Wikimedia lanes are `--tp-eq-ts -w 1 -m 1`:
/// this semantic flag, then `WIKIMEDIA_RUN_FLAGS`.
const WIKIMEDIA_SEMANTIC_FLAGS: &[&str] = &["--tp-eq-ts"];
const WIKIMEDIA_RUN_FLAGS: &[&str] = &["-w", "1", "-m", "1"];
/// run.py's TimelyMon lockstep flags (no semantic flags on the Nokia lanes).
const NOKIA_LOCKSTEP_FLAGS: &[&str] = &["-w", "1", "-m", "1", "-l"];
/// The bulk Nokia run: the lockstep flags without `-l`. The artifact's open-loop
/// `--eager-steps` is paced there; unpaced its step points depend on timing.
const NOKIA_BULK_FLAGS: &[&str] = &["-w", "1", "-m", "1"];

const WIKIMEDIA_TIMEOUT_S: u64 = 1500;
const NOKIA_TIMEOUT_S: u64 = 600;

const fn wikimedia(id: &'static str, artifact: &'static str, formula: InputRef, input: InputRef, dev_a: &'static str) -> Lane {
    Lane {
        id,
        artifact,
        group: LaneGroup::Wikimedia,
        formula,
        sig: RC_SIG,
        input,
        feed: Feed::File,
        semantic_flags: WIKIMEDIA_SEMANTIC_FLAGS,
        run_flags: WIKIMEDIA_RUN_FLAGS,
        timeout_s: WIKIMEDIA_TIMEOUT_S,
        dev_a: Some(dev_a),
    }
}

const fn nokia(id: &'static str, artifact: &'static str, formula: InputRef, group: LaneGroup) -> Lane {
    let (feed, run_flags) = match group {
        LaneGroup::NokiaBulk => (Feed::StripPrefix, NOKIA_BULK_FLAGS),
        _ => (Feed::Lockstep, NOKIA_LOCKSTEP_FLAGS),
    };
    Lane {
        id,
        artifact,
        group,
        formula,
        sig: NOKIA_SIG,
        input: NOKIA_STREAM_ELAPSED_NO_TS,
        feed,
        semantic_flags: &[],
        run_flags,
        timeout_s: NOKIA_TIMEOUT_S,
        dev_a: None,
    }
}

pub const LANES: &[Lane] = &[
    wikimedia("R1", "R1_bot_like_editing", WM_R1, RC_1M, "R1_a"),
    wikimedia("R2", "R2_move_war", WM_R2, RC_1M, "R2_a"),
    wikimedia("R3", "R3_delete_recreate", WM_R3, RC_1M, "R3_a"),
    wikimedia("R4", "R4_crosswiki_burst", WM_R4, RC_1M, "R4_a"),
    wikimedia("R5", "R6_block_evasion", WM_R5, RC_A600_1M, "R5_a"),
    wikimedia("R6", "R7_patrol_latency", WM_R6, RC_A600_1M, "R6_a"),
    wikimedia("R7", "R8_mass_deletion", WM_R7, RC_A600_1M, "R7_a"),
    nokia("N1", "N1_copy", NOKIA_N1, LaneGroup::Nokia),
    nokia("N2", "N2_participant_returns", NOKIA_N2, LaneGroup::Nokia),
    nokia("N3", "N3_first_copy", NOKIA_N3, LaneGroup::Nokia),
    nokia("N4", "N4_no_recopy", NOKIA_N4, LaneGroup::Nokia),
    nokia("N5", "N5_provenance", NOKIA_N5, LaneGroup::Nokia),
    nokia("N6", "N6_participant_burst", NOKIA_N6, LaneGroup::Nokia),
    nokia("N7", "N7_fresh_insert", NOKIA_N7, LaneGroup::Nokia),
    nokia("N8", "N8_fresh_copy", NOKIA_N8, LaneGroup::Nokia),
    nokia("N1-bulk", "N1_copy", NOKIA_N1, LaneGroup::NokiaBulk),
    nokia("N2-bulk", "N2_participant_returns", NOKIA_N2, LaneGroup::NokiaBulk),
    nokia("N3-bulk", "N3_first_copy", NOKIA_N3, LaneGroup::NokiaBulk),
    nokia("N4-bulk", "N4_no_recopy", NOKIA_N4, LaneGroup::NokiaBulk),
    nokia("N5-bulk", "N5_provenance", NOKIA_N5, LaneGroup::NokiaBulk),
    nokia("N6-bulk", "N6_participant_burst", NOKIA_N6, LaneGroup::NokiaBulk),
    nokia("N7-bulk", "N7_fresh_insert", NOKIA_N7, LaneGroup::NokiaBulk),
    nokia("N8-bulk", "N8_fresh_copy", NOKIA_N8, LaneGroup::NokiaBulk),
];

/// The names `lane_set` accepts.
pub const LANE_SET_NAMES: &[&str] = &["wikimedia", "nokia", "nokia-bulk", "all"];

/// `wikimedia` (R1-R7) | `nokia` (N1-N8, lockstep) | `nokia-bulk` (N1-N8 streamed)
/// | `all` (wikimedia and nokia: the default set, without nokia-bulk).
pub fn lane_set(name: &str) -> Option<Vec<&'static Lane>> {
    let wanted: &[LaneGroup] = match name {
        "wikimedia" => &[LaneGroup::Wikimedia],
        "nokia" => &[LaneGroup::Nokia],
        "nokia-bulk" => &[LaneGroup::NokiaBulk],
        "all" => &[LaneGroup::Wikimedia, LaneGroup::Nokia],
        _ => return None,
    };
    Some(LANES.iter().filter(|l| wanted.contains(&l.group)).collect())
}

/// The lanes with the given ids, in the given order.
pub fn lanes_by_id(ids: &[&str]) -> Result<Vec<&'static Lane>, String> {
    ids.iter()
        .map(|id| {
            LANES.iter().find(|l| l.id == *id).ok_or_else(|| {
                let known: Vec<&str> = LANES.iter().map(|l| l.id).collect();
                format!("unknown lane `{id}` (known: {})", known.join(","))
            })
        })
        .collect()
}

/// Every distinct agreed file the lanes read, in manifest order.
pub fn distinct_inputs(lanes: &[&Lane]) -> Vec<InputRef> {
    let mut out: Vec<InputRef> = Vec::new();
    for input in lanes.iter().flat_map(|l| l.inputs()) {
        if !out.iter().any(|seen| seen.root == input.root && seen.rel == input.rel) {
            out.push(input);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::tools::external_inputs::is_sha256_hex;

    #[test]
    fn ids_are_unique() {
        let ids: std::collections::HashSet<&str> = LANES.iter().map(|l| l.id).collect();
        assert_eq!(ids.len(), LANES.len());
    }

    #[test]
    fn digests_are_64_hex_and_one_per_file() {
        let all: Vec<&Lane> = LANES.iter().collect();
        for input in distinct_inputs(&all) {
            assert!(is_sha256_hex(input.sha256), "{}", input.rel);
            let same_file_other_digest = all
                .iter()
                .flat_map(|l| l.inputs())
                .any(|i| i.root == input.root && i.rel == input.rel && i.sha256 != input.sha256);
            assert!(!same_file_other_digest, "{} has two digests", input.rel);
        }
        // R1-R7 + N1-N8 formulas, two Wikimedia excerpts, the Nokia stream, two signatures.
        assert_eq!(distinct_inputs(&all).len(), 20);
    }

    #[test]
    fn every_lane_has_a_signature_and_consistent_flags() {
        for lane in LANES {
            assert!(lane.sig.rel.ends_with(".sig"), "{}", lane.id);
            assert!(lane.formula.rel.ends_with(".mfotl"), "{}", lane.id);
            let latency = lane.run_flags.contains(&"-l");
            assert_eq!(latency, lane.feed == Feed::Lockstep, "{}: -l iff lockstep", lane.id);
            assert!(lane.run_flags.windows(2).any(|w| w == ["-w", "1"]), "{}", lane.id);
            assert!(lane.run_flags.windows(2).any(|w| w == ["-m", "1"]), "{}", lane.id);
            assert!(!lane.flags().any(|f| f == "--eager-steps"), "{}", lane.id);
            // The semantic flags are the ones the byte pass keeps: no run flag among them.
            for run_flag in ["-w", "-m", "-l", "-S", "-t", "--progress"] {
                assert!(!lane.semantic_flags.contains(&run_flag), "{}: {run_flag}", lane.id);
            }
            assert_eq!(lane.semantic_flags.contains(&"--tp-eq-ts"), lane.group == LaneGroup::Wikimedia, "{}", lane.id);
            let args = lane.monitor_args();
            assert_eq!(args[1], "--sig-file", "{}", lane.id);
            assert_eq!(args.len(), 3 + lane.semantic_flags.len() + lane.run_flags.len());
            assert_eq!(lane.dev_a.is_some(), lane.group == LaneGroup::Wikimedia, "{}", lane.id);
        }
    }

    #[test]
    fn sets_cover_the_groups() {
        let ids = |name| lane_set(name).unwrap().iter().map(|l| l.id).collect::<Vec<_>>();
        assert_eq!(ids("wikimedia"), ["R1", "R2", "R3", "R4", "R5", "R6", "R7"]);
        assert_eq!(ids("nokia"), ["N1", "N2", "N3", "N4", "N5", "N6", "N7", "N8"]);
        assert_eq!(ids("all").len(), 15);
        assert_eq!(ids("nokia-bulk").len(), 8);
        assert!(lane_set("nope").is_none());
        for name in LANE_SET_NAMES {
            assert!(lane_set(name).is_some(), "{name}");
        }
        assert_eq!(lanes_by_id(&["N1", "R2"]).unwrap()[1].id, "R2");
        assert!(lanes_by_id(&["R9"]).is_err());
    }

    #[test]
    fn roots_resolve_and_present_files_exist() {
        for lane in LANES {
            for input in lane.inputs() {
                let path = input.path();
                assert!(path.is_absolute(), "{}", path.display());
                assert!(path.ends_with(input.rel), "{}", path.display());
                // Existence is checked only where the root is present on this machine.
                if input.root.dir().is_dir() && !input.exists() {
                    panic!("{}: root present, file missing", path.display());
                }
            }
        }
    }
}
