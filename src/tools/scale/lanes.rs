//! The lanes manifest: which formula runs on which excerpt, with which flags and
//! how its input reaches the monitor. Wikimedia R1-R7 follow
//! `TR/harness/tpi_port_scripts/measure.sh` (thesis R5/R6/R7 are the artifact's
//! R6_block_evasion/R7_patrol_latency/R8_mass_deletion; `--tp-eq-ts -w 1 -m 1` on
//! all seven); Nokia N1-N8 follow the TACAS artifact's unpaced lockstep run
//! (`scripts/nokia/run.py`: `-w 1 -m 1 -l`, one line per answer). Every input is
//! named with its SHA-256 (`InputRef`), so a run proves which bytes it read.

use std::ffi::OsString;

use crate::tools::external_inputs::{InputRef, Root};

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
    pub flags: &'static [&'static str],
    pub timeout_s: u64,
    /// `TR/harness/base_canon/<id>_a`, optional reference.
    pub dev_a: Option<&'static str>,
}

impl Lane {
    /// The monitor's arguments after the binary: `<formula> --sig-file <sig> <flags>`
    /// (measure.sh's `"$BIN" "$f" --sig-file "$SIG" "${FLAGS[@]}"`, run.py's order).
    pub fn monitor_args(&self) -> Vec<OsString> {
        let mut args = vec![self.formula.path().into_os_string(), "--sig-file".into()];
        args.push(self.sig.path().into_os_string());
        args.extend(self.flags.iter().map(OsString::from));
        args
    }

    /// The three agreed files the lane reads.
    pub fn inputs(&self) -> [InputRef; 3] {
        [self.formula, self.sig, self.input]
    }
}

const RC_1M: InputRef = InputRef {
    root: Root::RcExcerpts,
    rel: "rc_1M.log",
    sha256: "5b7cffb63297ad6fc8e7f9293599023dc4626af6e5842a250540edb89cc9cab2",
};
const RC_A600_1M: InputRef = InputRef {
    root: Root::RcExcerpts,
    rel: "rc_a600_1M.log",
    sha256: "2f800395559b433ffb152249d6e8d2a8c7dbdaa7cbf79f490409cb4e26984dec",
};
const RC_SIG: InputRef = InputRef {
    root: Root::WikimediaLive,
    rel: "recentchange.sig",
    sha256: "261ac0f1e9848632f52bcd59f14a4d0f521f6bfc979ec633b17f3a90bdf601d8",
};
const NOKIA_STREAM: InputRef = InputRef {
    root: Root::NokiaSynthetic,
    rel: "stream.prefixed",
    sha256: "a0bc0508d6e32addb0e2b4e2abaa0be94e28eed11ef087b349b70697dc46ab98",
};
const NOKIA_SIG: InputRef = InputRef {
    root: Root::NokiaSynthetic,
    rel: "nokia.sig",
    sha256: "3072014afb0029e9c5c0a6beeedfa823f450a399f172be7465d48467fe2a9624",
};

/// measure.sh's default flags, for all seven Wikimedia lanes.
const WIKIMEDIA_FLAGS: &[&str] = &["--tp-eq-ts", "-w", "1", "-m", "1"];
/// run.py's TimelyMon lockstep flags.
const NOKIA_LOCKSTEP_FLAGS: &[&str] = &["-w", "1", "-m", "1", "-l"];
/// The bulk Nokia run: the lockstep flags without `-l`. The artifact's open-loop
/// `--eager-steps` is paced there; unpaced its step points depend on timing.
const NOKIA_BULK_FLAGS: &[&str] = &["-w", "1", "-m", "1"];

const WIKIMEDIA_TIMEOUT_S: u64 = 1500;
const NOKIA_TIMEOUT_S: u64 = 600;

const fn wikimedia(
    id: &'static str,
    artifact: &'static str,
    formula_rel: &'static str,
    formula_sha256: &'static str,
    input: InputRef,
    dev_a: &'static str,
) -> Lane {
    Lane {
        id,
        artifact,
        group: LaneGroup::Wikimedia,
        formula: InputRef { root: Root::WikimediaLive, rel: formula_rel, sha256: formula_sha256 },
        sig: RC_SIG,
        input,
        feed: Feed::File,
        flags: WIKIMEDIA_FLAGS,
        timeout_s: WIKIMEDIA_TIMEOUT_S,
        dev_a: Some(dev_a),
    }
}

const fn nokia(
    id: &'static str,
    artifact: &'static str,
    formula_rel: &'static str,
    formula_sha256: &'static str,
    group: LaneGroup,
) -> Lane {
    let (feed, flags) = match group {
        LaneGroup::NokiaBulk => (Feed::StripPrefix, NOKIA_BULK_FLAGS),
        _ => (Feed::Lockstep, NOKIA_LOCKSTEP_FLAGS),
    };
    Lane {
        id,
        artifact,
        group,
        formula: InputRef { root: Root::NokiaSynthetic, rel: formula_rel, sha256: formula_sha256 },
        sig: NOKIA_SIG,
        input: NOKIA_STREAM,
        feed,
        flags,
        timeout_s: NOKIA_TIMEOUT_S,
        dev_a: None,
    }
}

const R1_SHA: &str = "08bbe414f60071b80eb94913469f0a98f4e097be3bf7c5768ec0a216127f8374";
const R2_SHA: &str = "a73cbb6b545fe44e83bf4b76605e0800f6a0d50034d84821a50232ede6ee63cb";
const R3_SHA: &str = "cdf16604f87c6924e960e2a997922666ce69ecc0e5a958a883adfee62a4694bb";
const R4_SHA: &str = "97f503c3ae94ca3065846dc40d9731415a71775e148961fda8b2fd4e39b5fa8f";
const R5_SHA: &str = "3e28d8df2aacf2de42afbf628c1a2713cbf2e837842e386c1f209fe53b7ab351";
const R6_SHA: &str = "e3e6a031635f0b03ac19085a43db29c0b5f5e1a47581bd988adbd2a12a012fb8";
const R7_SHA: &str = "c5c9e0c0e6789ae4a9d3c0820d7e240c94a54b7b563e751cd75f50d7177d914d";
const N1_SHA: &str = "af8150a407022472fa847326b95150677db64c02fa28fb73384336f38e04813c";
const N2_SHA: &str = "4c35d5cd694963c776bac5240ee9e46f8f75e692d5083a333149bf3b9e0aadc0";
const N3_SHA: &str = "d4ed3fe5c79d8fd5fa8c15387e3c0f6aa4dc9efe06f02fdb663866552f1aca69";
const N4_SHA: &str = "cbc6ae4d81f6771431fa68b814c997ee8d916fa0f07d33980786cb2f583192e8";
const N5_SHA: &str = "66c10ccb7ad8514b23bb70d5c19b5ec3419766c159cead69b918b9ece37fd660";
const N6_SHA: &str = "b944b155357210d855d9eda1a2e85f41699404ddb3dc3c4edaaf2b12ef1fc534";
const N7_SHA: &str = "16e06637b7ff136da533bcc909fc6d9b6b2af061c11bea129b76b9a874372662";
const N8_SHA: &str = "2e6002d03137a80b7e703e6e83dfe53861af7414cca81f8de384e633c8c971e1";

pub const LANES: &[Lane] = &[
    wikimedia("R1", "R1_bot_like_editing", "progress_free_week/formulas/R1_bot_like_editing.mfotl", R1_SHA, RC_1M, "R1_a"),
    wikimedia("R2", "R2_move_war", "progress_free_week/formulas/R2_move_war.mfotl", R2_SHA, RC_1M, "R2_a"),
    wikimedia("R3", "R3_delete_recreate", "progress_free_week/formulas/R3_delete_recreate.mfotl", R3_SHA, RC_1M, "R3_a"),
    wikimedia("R4", "R4_crosswiki_burst", "progress_free_week/formulas/R4_crosswiki_burst.mfotl", R4_SHA, RC_1M, "R4_a"),
    wikimedia("R5", "R6_block_evasion", "open_loop_both_week/formulas/R6_block_evasion.mfotl", R5_SHA, RC_A600_1M, "R5_a"),
    wikimedia("R6", "R7_patrol_latency", "open_loop_both_week/formulas/R7_patrol_latency.mfotl", R6_SHA, RC_A600_1M, "R6_a"),
    wikimedia("R7", "R8_mass_deletion", "open_loop_both_week/formulas/R8_mass_deletion.mfotl", R7_SHA, RC_A600_1M, "R7_a"),
    nokia("N1", "N1_copy", "policies/N1_copy.mfotl", N1_SHA, LaneGroup::Nokia),
    nokia("N2", "N2_participant_returns", "policies/N2_participant_returns.mfotl", N2_SHA, LaneGroup::Nokia),
    nokia("N3", "N3_first_copy", "policies/N3_first_copy.mfotl", N3_SHA, LaneGroup::Nokia),
    nokia("N4", "N4_no_recopy", "policies/N4_no_recopy.mfotl", N4_SHA, LaneGroup::Nokia),
    nokia("N5", "N5_provenance", "policies/N5_provenance.mfotl", N5_SHA, LaneGroup::Nokia),
    nokia("N6", "N6_participant_burst", "policies/N6_participant_burst.mfotl", N6_SHA, LaneGroup::Nokia),
    nokia("N7", "N7_fresh_insert", "policies/N7_fresh_insert.mfotl", N7_SHA, LaneGroup::Nokia),
    nokia("N8", "N8_fresh_copy", "policies/N8_fresh_copy.mfotl", N8_SHA, LaneGroup::Nokia),
    nokia("N1-bulk", "N1_copy", "policies/N1_copy.mfotl", N1_SHA, LaneGroup::NokiaBulk),
    nokia("N2-bulk", "N2_participant_returns", "policies/N2_participant_returns.mfotl", N2_SHA, LaneGroup::NokiaBulk),
    nokia("N3-bulk", "N3_first_copy", "policies/N3_first_copy.mfotl", N3_SHA, LaneGroup::NokiaBulk),
    nokia("N4-bulk", "N4_no_recopy", "policies/N4_no_recopy.mfotl", N4_SHA, LaneGroup::NokiaBulk),
    nokia("N5-bulk", "N5_provenance", "policies/N5_provenance.mfotl", N5_SHA, LaneGroup::NokiaBulk),
    nokia("N6-bulk", "N6_participant_burst", "policies/N6_participant_burst.mfotl", N6_SHA, LaneGroup::NokiaBulk),
    nokia("N7-bulk", "N7_fresh_insert", "policies/N7_fresh_insert.mfotl", N7_SHA, LaneGroup::NokiaBulk),
    nokia("N8-bulk", "N8_fresh_copy", "policies/N8_fresh_copy.mfotl", N8_SHA, LaneGroup::NokiaBulk),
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
            let latency = lane.flags.contains(&"-l");
            assert_eq!(latency, lane.feed == Feed::Lockstep, "{}: -l iff lockstep", lane.id);
            assert!(lane.flags.windows(2).any(|w| w == ["-w", "1"]), "{}", lane.id);
            assert!(lane.flags.windows(2).any(|w| w == ["-m", "1"]), "{}", lane.id);
            assert!(!lane.flags.contains(&"--eager-steps"), "{}", lane.id);
            let args = lane.monitor_args();
            assert_eq!(args[1], "--sig-file", "{}", lane.id);
            assert_eq!(args.len(), 3 + lane.flags.len());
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
